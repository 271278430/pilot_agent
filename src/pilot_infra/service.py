"""One machine domain service shared by official tools and Web RPC."""

import base64
import gzip
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path

from repopilot.environment import process_running
from repopilot.storage import atomic_json, atomic_temp_path, now, replace_with_retry

from . import benchmark
from .contracts import (
    IDLE_PAUSE_REASON,
    AdapterEdit,
    BudgetUpdate,
    CandidateRequest,
    Control,
    CreateTask,
    CurrentServiceTest,
    Hypothesis,
    InfraPlan,
    JobRequest,
    ReviseTask,
)
from .engine import machine_probe
from .resource_service import RESOURCE_READ, RESOURCE_WRITE, ResourceService
from .store import AssetRegistry, InfraStore, digest

DEFAULT_ADAPTER = "def build_options():\n    return {}\n"


def result_summary(result):
    value = dict(result)
    value.pop("measurement_evidence", None)
    profile = value.get("operator_profile")
    if isinstance(profile, dict) and profile.get("retained_files"):
        value["operator_profile"] = {k: v for k, v in profile.items() if k != "sample"}
    if isinstance(value.get("artifact"), dict):
        artifact = value["artifact"]
        value["artifact"] = {k: v for k, v in artifact.items() if k != "runtime_files"}
        if "runtime_files" in artifact:
            value["artifact"].update(
                installed_file_count=len(artifact["runtime_files"]),
                installed_manifest_sha256=digest(artifact["runtime_files"]),
            )
    if "quality" in value:
        value["quality"] = benchmark.quality_summary(value)
    if "cases" in value:
        value["cases"] = [{k: v for k, v in row.items() if k not in {"rows", "warmup"}} for row in value["cases"]]
    return value


READ_ONLY = {
    "status",
    "assets",
    "probe",
    "evidence",
    "source_read",
    "strategy",
    "asset_catalog",
    "asset_discover",
    "asset_status",
    "stack_candidates",
    "model_metadata",
    "compatibility_docs",
    "workbench_profiles",
    "workbench_recommend",
    "network_recommend",
    "network_status",
    "distributed_readiness",
    "distributed_inspect",
    "distributed_probe",
    "serving_status",
    "optimization_inspect",
    "workbench_status",
    "workbench_read",
    "engine_source_status",
    "engine_source_read",
    "engine_source_search",
} | RESOURCE_READ
ROLES = {
    "infra-lead": READ_ONLY
    | RESOURCE_WRITE
    | {
        "plan",
        "asset_request_prepare",
        "asset_propose",
        "stack_propose",
        "revise",
        "candidate",
        "launch",
        "test",
        "diagnose",
        "source_write",
        "adapter_check",
        "finish",
        "workbench_plan",
        "network_plan",
        "distributed_plan",
        "network_cleanup",
        "workbench_write",
        "workbench_patch",
        "workbench_freeze",
        "workbench_run",
        "workbench_cleanup",
        "engine_source_prepare",
        "engine_source_patch",
        "engine_build",
        "engine_request_approval",
        "engine_rollback",
        "optimization_prepare",
        "optimization_advance",
    },
    "infra-expert": READ_ONLY | {"diagnose"},
    "repo-expert": READ_ONLY
    | {
        "source_write",
        "adapter_check",
        "diagnose",
        "workbench_write",
        "workbench_patch",
        "engine_source_patch",
    },
}


class InfraService:
    def __init__(self, root, engine_factory=None, spawn_jobs=True):
        self.root = Path(root).resolve()
        self.store = InfraStore(root)
        self.assets = AssetRegistry(root)
        self.engine_factory = engine_factory
        self.spawn_jobs = spawn_jobs
        self.resources = ResourceService(self)
        self.assets.authority_validator = self.resources.validate_plan

    def task(self, session_id):
        task = self.store.binding(session_id)
        if not task:
            raise ValueError("No Infra plan in this Session; create a reviewable plan first")
        return task

    def owner(self, task):
        return self.store.get(task["plan"].get("target_task_id") or task["id"])

    def validate(self, plan):
        p = InfraPlan.model_validate(plan)
        if p.kind == "capacity_calibration" and not p.authorization_id:
            raise ValueError("Capacity calibration requires an approved resource proposal")
        if p.target_task_id:
            target = self.store.get(p.target_task_id)
            if target["plan"]["kind"] != "deploy_verify":
                raise ValueError("Target must be a registered deployment task")
            for key in (
                "machine_id",
                "gpu_ids",
                "model_asset",
                "image_asset",
                "engine_source_profile",
            ):
                if p.model_dump()[key] != target["plan"].get(key):
                    raise ValueError("A target-bound task must retain deployment " + key)
            ids = {c["id"] for c in target["state"]["candidates"]}
            if not ids:
                raise ValueError(
                    "Target has no frozen deployment candidate; start its deployment first"
                )
            if not set(p.candidate_ids).issubset(ids):
                raise ValueError("Comparison candidate does not exist in the target")
            if target["plan"].get("authorization_id"):
                self.assets.validate(p, target_plan=target["plan"])
                return p
        self.assets.validate(p)
        return p

    def available_test_launch(self, task):
        plan, state = task["plan"], task["state"]
        if (state["status"] != "paused" or state.get("active_job") or not state.get("service_candidate")
                or time.time() >= state.get("deadline_epoch", 0) or plan["kind"] != "deploy_verify"
                or plan.get("engine_source_profile")):
            return None
        candidate = next((c for c in state["candidates"] if c["id"] == state["service_candidate"]), None)
        if not candidate or candidate.get("engine_source"):
            return None
        with self.store.db() as db:
            if self.store.current_test_blocker(db, task["id"], state, plan):
                return None
            launch = self.store.service_launch(db, task["id"], state["service_candidate"])
            if not launch or self.store.owner_test_job(db, task["id"], launch):
                return None
        try:
            self.resources.check_task(task, "test", candidate)
        except ValueError:
            return None
        return launch

    def execution_grant(self, task):
        check = "start" if task["plan"]["kind"] == "capacity_calibration" and task["state"]["status"] == "draft" else "execute"
        return self.resources.check_task(self.owner(task), check)

    def actions(self, task, *, can_test=None, executable=None):
        status, active = task["state"]["status"], task["state"].get("active_job")
        if executable is None:
            try:
                self.execution_grant(task)
                executable = True
            except ValueError:
                executable = False
        if task["plan"]["kind"] == "capacity_calibration":
            result = ["open"]
            if status == "draft" and executable:
                result.append("start")
            if status in {"draft", "running"}:
                result.append("cancel")
            if active and self.store.operation(active)["status"] == "unknown":
                result.append("recover")
            if task["state"].get("outcome"):
                result.append("report")
            return result
        result = ["open", "budget"]
        if status == "draft":
            result += ["start"] if task["plan"].get("authorization_id") else ["edit", "start"]
            result += ["cancel"]
        if status == "running":
            result += ["pause", "cancel"]
        if status in {"paused", "failed"} and not active:
            result += ["resume", "cancel"]
        if status == "paused" and active and self.store.operation(active)["data"].get("owner_launch_job_id"):
            result += ["cancel"]
        if active and self.store.operation(active)["status"] == "unknown":
            result += ["recover"]
        if task["state"].get("outcome"):
            result += ["report"]
        if (
            self.owner(task)["state"].get("service_candidate")
            and not active
            and not self.owner(task)["state"].get("active_job")
        ):
            result += ["stop_service"]
        if not executable:
            return [a for a in result if a not in {"start", "resume"}]
        if task["plan"].get("authorization_id") and task["plan"]["kind"] == "deploy_verify":
            from .reviewed_baseline import available

            with self.store.db() as db:
                if available(self, db, task):
                    result.append("launch-reviewed-baseline")
        if can_test is None:
            can_test = bool(self.available_test_launch(task))
        if can_test:
            result.append("test-current-service")
        return result

    def view(self, task, *, verify_service: bool = True):
        task = self.reconcile(task["id"])
        self.strategy(task)
        task = self.store.get(task["id"])
        owner = self.owner(task)
        state = task["state"]
        events = self.store.events(task["id"])[-100:]
        from .service_exit import service_exits

        exits = service_exits(self.store, task["id"], owner["id"]) if task["plan"]["kind"] != "capacity_calibration" else []
        if task["plan"]["kind"] == "capacity_calibration" and "failure_log" in (state.get("outcome") or {}):
            from .calibration_evidence import verify_calibration_outcome

            with self.store.db() as db:
                failure_log = verify_calibration_outcome(self.store, db, task["id"], state, plan=task["plan"])
            state["outcome"]["failure_log"] = failure_log
            for event in events:
                if (event["kind"] == "job_settled" and event["data"]["id"] == state["outcome"]["job_id"]
                        and event["data"]["status"] == state["status"]):
                    event["data"]["result"]["failure_log"] = failure_log
        meter_path = self.root / "runs/harness-policy" / str(state.get("session_id")) / "meter.json"
        meter = json.loads(meter_path.read_text()) if meter_path.is_file() else {}
        used = meter.get("input_tokens", 0) + meter.get("output_tokens", 0)
        test_launch = self.available_test_launch(task)
        try:
            grant = self.execution_grant(task)
            authority = {
                "valid": True,
                "kind": "reviewed-proposal" if grant else "owner-start-baseline",
                "grant": grant,
            }
        except ValueError as error:
            authority = {"valid": False, "reason": str(error)}
        coverage = self.recorded_profile_coverage(task)
        return {
            **({"recorded_profile_coverage": coverage} if coverage else {}),
            "task": {
                **task,
                "state": {
                    **state,
                    "candidates": [self.compact_candidate(c) for c in state["candidates"]],
                },
            },
            "candidates": [self.compact_candidate(c) for c in owner["state"]["candidates"]],
            "actions": self.actions(task, can_test=bool(test_launch), executable=authority["valid"]),
            "events": events,
            **({"service_exits": exits} if exits else {}),
            "cwd": str(self.workspace(owner)),
            "budget": {
                "max_tokens": state["max_tokens"],
                "revision": state["budget_revision"],
                "used_tokens": used,
                "requests": meter.get("calls", 0),
                "estimated": bool(meter.get("estimated", False)),
                "pricing": "unpriced",
                "last_stop": meter.get("last_stop"),
            },
            "service_candidate": owner["state"].get("service_candidate"),
            "service_launch_job_id": test_launch,
            "current_acceptance": self.current_acceptance(task, owner, verify_service=verify_service, coverage=coverage),
            "authority": authority,
            "engine_source": self.engine_source_view(owner),
        }

    def latest_service_change(self, owner_id, job_id):
        with self.store.db() as db:
            row = db.execute(
                "SELECT id,action,status,json_extract(data,'$.candidate_id') AS candidate_id, "
                "json_extract(data,'$.optimization_id') AS optimization_id, "
                "CASE WHEN json_type(data,'$.result.identity')='object' "
                "THEN json_extract(data,'$.result.identity') END AS identity, "
                "rowid > (SELECT rowid FROM operations WHERE task_id=? AND id=?) AS after_test "
                "FROM operations WHERE task_id=? AND action IN ('launch','rollback','stop') "
                "AND json_extract(data,'$.dispatch_state') IS NOT 'not_started' ORDER BY rowid DESC LIMIT 1",
                (owner_id, job_id, owner_id),
            ).fetchone()
            if row:
                return {**dict(row), "identity": json.loads(row["identity"]) if row["identity"] else None}
            event = db.execute(
                "SELECT data FROM events WHERE task_id=? AND kind='job_settled' "
                "AND json_extract(data,'$.action') IN ('launch','rollback','stop') ORDER BY seq DESC LIMIT 1",
                (owner_id,),
            ).fetchone()
        if event:
            change = json.loads(event["data"])
            result = change.get("result")
            return {**change, "identity": result.get("identity") if isinstance(result, dict) else None}

    def verify_service_identity(self, owner, candidate, identity):
        from .process_engine import engine_for, process_alive

        if "container_id" not in identity:
            return process_alive(identity)
        grant = self.resources.check_task(owner, "execute", candidate)
        execution = {**owner, "_resource_limits": self.resources.execution_limits(owner, grant)}
        engine = (self.engine_factory or engine_for)(self.assets, execution, candidate)
        try:
            live = getattr(engine, "live_acceptance", None)
            if callable(live):
                return live(identity) is True
            actual = engine.verify_identity()
            return actual.get("passed") is True and actual == identity
        finally:
            close = getattr(engine, "close", None)
            if callable(close):
                close()

    def recorded_profile_coverage(self, task):
        from .deployment_comparison import read_artifact
        from .operator_trace import kernel_coverage

        last = task["state"]["experiments"][-1] if task["state"].get("experiments") else {}
        profile = last.get("operator_profile") or {}
        if not task["plan"]["workload"].get("operator_profile") or profile.get("status") != "captured":
            return None
        if "compute_coverage" in profile:
            coverage = profile["compute_coverage"]
            if isinstance(coverage, dict) and "profiler_diagnostic" in coverage:
                from .service_profile import profiler_connection_errors

                job = last.get("job_id")
                if isinstance(job, str) and re.fullmatch("[0-9a-f]{32}", job):
                    runtime = (last.get("identity") or {}).get("runtime")
                    current = profiler_connection_errors(self.store.path(task["id"], f"jobs/{job}/engine.log"), job, runtime)
                    if current and current == coverage["profiler_diagnostic"]:
                        return coverage
                return {k: v for k, v in coverage.items() if k != "profiler_diagnostic"}
            return coverage
        traces = []
        job = last.get("job_id")
        if isinstance(job, str) and re.fullmatch(r"[a-f0-9]{32}", job):
            try:
                data = read_artifact(self.store.path(task["id"], f"jobs/{job}/result.json"), 16 << 20)
                if hashlib.sha256(data).hexdigest() == last.get("evidence_sha256"):
                    traces = json.loads(data)["operator_profile"]["traces"]
            except (OSError, ValueError, KeyError, TypeError):
                pass
        return kernel_coverage(traces, len(task["plan"]["gpu_ids"]))

    def current_acceptance(self, task, owner, *, verify_service: bool = True, coverage=None):
        if task["plan"]["kind"] == "capacity_calibration":
            return {"current": False, "reason": "Capacity calibration has no serving endpoint"}
        results = task["state"]["experiments"]
        last = results[-1] if results else None
        current = owner["state"].get("service_candidate")
        if not current or not isinstance(last, dict) or last.get("candidate_id") != current:
            return {"current": False, "reason": "Historical or absent service acceptance"}
        candidate = next((c for c in owner["state"]["candidates"] if c["id"] == current), None)
        identity = last.get("identity") or {}
        if not isinstance(identity, dict) or not candidate or not candidate.get("digest") or (
            identity.get("passed", True) is not True
            or last.get("candidate_digest", candidate["digest"]) != candidate["digest"]
            or identity.get("config_digest", candidate["digest"]) != candidate["digest"]
        ):
            return {"current": False, "reason": "Accepted candidate identity is unavailable or changed"}
        if "container_id" in identity:
            identified = all(isinstance(identity.get(key), str) and identity[key] for key in ("container_id", "started_at"))
        else:
            identified = (type(identity.get("pid")) is int and identity["pid"] > 0
                          and isinstance(identity.get("start_ticks"), str) and identity["start_ticks"].isdecimal())
        if not identified:
            return {"current": False, "reason": "Accepted service instance is unidentified"}
        job_id = last.get("job_id") if isinstance(last.get("job_id"), str) else None
        change = self.latest_service_change(owner["id"], job_id)
        launch_id = change.get("id") if change else None
        if change and (change["action"] not in {"launch", "rollback"} or change.get("status") != "completed"
                       or change.get("candidate_id") != current or change.get("identity") != identity
                       or change.get("after_test")):
            return {"current": False, "reason": "Service reloaded after this acceptance"}
        if last.get("launch_job_id", launch_id) != launch_id:
            return {"current": False, "reason": "Acceptance belongs to a different launch"}
        observed = last.get("observed_at")
        receipt = {
            "job_id": job_id,
            "launch_job_id": launch_id,
            "observed_at": observed if type(observed) in {int, float} and 0 < observed < float("inf") else None,
            "passed": last.get("passed") if type(last.get("passed")) is bool else None,
        }
        if not verify_service:
            if not launch_id or not job_id or not receipt["observed_at"] or receipt["passed"] is None:
                return {"current": False, "reason": "Incomplete recorded service acceptance"}
            if task["plan"]["workload"].get("operator_profile"):
                from .service_profile import profile_gate

                receipt["operator_gate_qualified"] = profile_gate(last.get("operator_profile") or {"status": "unavailable"}, candidate, len(task["plan"]["gpu_ids"]),
                                                                 coverage=coverage or self.recorded_profile_coverage(task))
            return {**receipt, "current": False, "verification": "recorded"}
        if task["plan"]["workload"].get("operator_profile"):
            from .service_profile import require_profile_gate, review_profile

            try:
                with self.store.db() as db:
                    require_profile_gate(review_profile(self, db, task, job_id, None))
            except (OSError, ValueError, KeyError, TypeError):
                return {**receipt, "current": False, "operator_gate_qualified": False, "verification": "recorded",
                        "reason": "Service compute profile has not passed independent review"}
        try:
            if not self.verify_service_identity(owner, candidate, identity):
                return {"current": False, "reason": "Accepted service exited or its runtime identity changed"}
        except Exception:
            return {"current": False, "reason": "Accepted service identity cannot be verified"}
        latest = self.store.get(task["id"])
        if (latest["state"]["experiments"][-1:] != [last] or self.owner(latest)["state"].get("service_candidate") != current
                or self.latest_service_change(owner["id"], job_id) != change):
            return {"current": False, "reason": "Service or acceptance changed during verification"}
        return {**receipt, "current": True, "verification": "verified", "verified_at": time.time()}

    def engine_source_view(self, task):
        if not task["plan"].get("engine_source_profile"):
            return None
        from .engine_source import EngineSource

        return EngineSource(self).status(task)

    def workspace(self, task):
        path = self.store.path(task["id"], "workspace")
        path.mkdir(parents=True, exist_ok=True)
        adapter = self.store.path(task["id"], "workspace/adapter.py")
        if task["plan"]["kind"] != "capacity_calibration" and not adapter.exists():
            try:
                with adapter.open("xb") as stream:
                    stream.write(DEFAULT_ADAPTER.encode("utf-8"))
            except FileExistsError:
                pass
        return path

    def model_view(self, task, role="infra-lead"):
        view = self.view(task, verify_service=False)
        view["actions"] = [action for action in view["actions"] if action not in {"test-current-service", "launch-reviewed-baseline"}]
        view.pop("service_launch_job_id", None)
        task = view["task"]
        state, plan = task["state"], task["plan"]
        if (
            role == "infra-lead" and plan["kind"] == "deploy_verify" and not plan.get("engine_source_profile")
            and state["status"] == "running" and state.get("execution_mode") == "agent"
            and view["authority"].get("kind") == "reviewed-proposal" and not state["active_job"]
            and not view["candidates"] and not view["service_candidate"]
        ):
            view["baseline_candidate"] = {
                "request_id": "baseline-" + task["id"],
                "serving": plan["serving"],
                "reason": "验证本次获批的部署配置",
            }
        state["candidates"] = [self.compact_candidate(c) for c in state["candidates"]]
        view["candidates"] = [self.compact_candidate(c) for c in view["candidates"]]
        state["experiment_count"] = len(state["experiments"])
        state["experiments"] = [result_summary(r) for r in state["experiments"][-2:]]
        state["hypotheses"] = state["hypotheses"][-4:]
        state["strategy_history"] = state["strategy_history"][-4:]
        state["incidents"] = state.get("incidents", [])[-2:]
        state["outcome"] = self.compact_outcome(state.get("outcome", {}))
        state["outcome_history"] = [
            self.compact_outcome(r) for r in state.get("outcome_history", [])[-1:]
        ]
        view["events"] = [
            {**e, "data": {**e["data"], "result": result_summary(e["data"]["result"])}}
            if e["kind"] == "job_settled"
            else e
            for e in view["events"][-6:]
        ]
        if role in {"infra-expert", "repo-expert"}:
            view["events"] = [
                {
                    **e,
                    "data": {
                        **{
                            k: e["data"].get(k)
                            for k in (
                                "id",
                                "action",
                                "candidate_id",
                                "status",
                                "evidence",
                                "before",
                                "after",
                            )
                        },
                        "result": {
                            k: e["data"].get("result", {}).get(k)
                            for k in ("passed", "error", "failure_layer", "gates")
                        },
                    },
                }
                for e in view["events"]
                if e["kind"] in {"job_settled", "source_edit", "engine_source_patch"}
            ][-3:]
            view["expert_scope"] = {
                "role": role,
                "purpose": "Analyze environment/runtime and propose a discriminating experiment"
                if role == "infra-expert"
                else "Read and patch admitted source; return its actual SHA",
                "execution_owner": "infra-lead",
                "completion_owner": "independent acceptance then infra-lead finish",
            }
        view["candidates"] = view["candidates"][-4:]
        state["candidates"] = state["candidates"][-4:]
        view["raw_access"] = "Full streams remain in Web evidence and immutable Job files"
        return view

    @staticmethod
    def compact_outcome(outcome):
        return {
            k: outcome[k]
            for k in (
                "task_id",
                "kind",
                "passed",
                "current_candidate",
                "completed_at",
                "diagnosis",
                "comparison",
                "engine_repair",
                "rollback",
                "limits",
                "job_id",
                "evidence",
                "evidence_sha256",
                "cleanup_confirmed",
                "capacity_verified",
                "missing_measurements",
                "failure_log",
                "dispatch_state",
                "dispatch_stage",
                "error",
            )
            if k in outcome
        }

    @staticmethod
    def compact_candidate(candidate):
        if not candidate.get("engine_source"):
            return candidate
        return {
            **candidate,
            "engine_source": {
                k: v for k, v in candidate["engine_source"].items() if k not in {"files", "profile"}
            },
        }

    def create(self, args, session_id=""):
        plan = args.get("plan")
        if isinstance(plan, str):
            plan = json.loads(plan)
        if isinstance(plan, dict) and not {"machine_id", "gpu_ids"} <= plan.keys():
            with self.store.db() as db:
                request_id = args.get("request_id")
                saved = db.execute("SELECT plan FROM tasks WHERE request_id=?",
                                   (request_id if isinstance(request_id, str) else None,)).fetchone()
            previous = json.loads(saved["plan"]) if saved else None
            target = plan.get("target_task_id")
            if previous is None and isinstance(target, str) and re.fullmatch(r"[a-f0-9]{32}", target):
                previous = self.store.get(target)["plan"]
            plan = self.assets.place_plan(plan, previous)
        args = {**args, "plan": plan}
        request = CreateTask.model_validate(args)
        if request.plan.authorization_id:
            raise ValueError(
                "Reviewed authorization is created only from an approved resource proposal"
            )
        if session_id:
            if not re.fullmatch(r"[a-zA-Z0-9_-]{1,120}", session_id):
                raise ValueError("Invalid official Session identity")
            from .build_service import BuildService

            if BuildService(self.root).bound(session_id):
                raise ValueError("Use a new Session; this root belongs to a source workbench")
            from .network_service import NetworkService

            if NetworkService(self.root).bound(session_id):
                raise ValueError("Use a new Session; this root belongs to a network task")
            bound = self.store.binding(session_id)
            if bound:
                if bound["plan"] != request.plan.model_dump():
                    raise ValueError(
                        "Session already has a plan; use infra_revise for its current revision"
                    )
                if bound["state"]["session_id"] is None:
                    self.store.bind(session_id, bound["id"], "planning")
                view = self.view(bound)
                return {**view, "requires_start": view["task"]["state"]["status"] == "draft"}
            if any(
                p["status"] in {"pending", "approved"} for p in self.resources.context(session_id)
            ):
                raise ValueError(
                    "This root already owns a resource proposal; materialize it after approval or use a new Session"
                )
        self.validate(request.plan)
        task = self.store.create(request)
        self.workspace(self.owner(task))
        if session_id:
            self.store.bind(session_id, task["id"], "planning")
        return {**self.view(task), "requires_start": True}

    def strategy(self, task):
        from .routing import decision as route

        decision = route(task, self.store.events(task["id"]))
        if decision != task["state"]["strategy"]:
            history = [*task["state"]["strategy_history"], {**decision, "time": now()}]
            self.store.update(task["id"], strategy=decision, strategy_history=history)
            self.store.event(task["id"], "strategy", decision)
        return decision

    def running(self, task):
        if task["state"]["status"] != "running":
            raise ValueError("Task is stopped; use the reviewed Web Start/Resume action")
        if time.time() >= task["state"].get("deadline_epoch", 0):
            raise ValueError("Task deadline reached")
        self.resources.check_task(self.owner(task), "execute")

    def claim_calibration(self, db, task, grant):
        from .container_runtime import runtime_digest
        from .resource_assessment import calibration_conditions

        plan, state = task["plan"], task["state"]
        row = db.execute("SELECT data FROM resource_proposals WHERE id=?", (grant["proposal_id"],)).fetchone()
        proposal = json.loads(row["data"])
        assets = proposal["assets"]
        if digest(assets) != grant["assets_digest"]:
            raise ValueError("Calibration assets changed after approval")
        material = {
            "kind": plan["kind"], "plan_sha256": digest(plan), "scope_sha256": proposal["digest"],
            "serving": plan["serving"], "model_asset": plan["model_asset"], "image_asset": plan["image_asset"],
            "model_manifest_digest": assets["model"]["manifest_digest"], "image_digest": assets["image"]["digest"],
            "runtime_digest": runtime_digest(assets["image"]),
            "runtime_packages_sha256": assets["image"].get("environment", {}).get("runtime_packages_sha256"),
        }
        candidate = {"id": "c1", **material, "digest": digest(material)}
        operation = uuid.uuid4().hex
        original = db.execute("SELECT data FROM resource_observations WHERE id=?", (proposal["observation_id"],)).fetchone()
        conditions = calibration_conditions(plan, grant["limits"], proposal["recommendation_evidence"], json.loads(original["data"]))
        data = {"consumer_task_id": task["id"], "candidate_id": candidate["id"], "submitted_epoch": time.time(),
                "calibration_conditions": conditions}
        db.execute("INSERT INTO operations VALUES(?,?,?,?,?)",
                   (operation, task["id"], "calibrate", "submitted", json.dumps(data)))
        state.update(candidates=[candidate], active_job=operation, execution_mode="managed", phase="calibrate",
                     deadline_epoch=min(state["deadline_epoch"], grant["expires_at"]))
        db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                   (task["id"], "job_submitted", json.dumps({**data, "id": operation, "action": "calibrate"}), now()))
        return operation

    def control(self, task_id, action, args, role="owner"):
        if role != "owner":
            raise ValueError("Task controls and budget require the Web owner")
        task = self.store.get(task_id)
        takeover = action == "engine-manual"
        legacy_takeover = takeover and not args
        if legacy_takeover:
            args = {"request_id": f"legacy-manual-{task_id}", "expected_revision": task["revision"]}
        request = Control.model_validate(args)
        payload = {"action": action, **request.model_dump()}
        previous, operation = False, None
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            task = {
                "id": task_id,
                "plan": json.loads(row["plan"]),
                "state": json.loads(row["state"]),
                "revision": row["revision"],
                "created": row["created"],
            }
            old = db.execute(
                "SELECT payload FROM controls WHERE task_id=? AND request_id=?",
                (task_id, request.request_id),
            ).fetchone()
            if old:
                original = json.loads(old[0])
                if action == "recover" and original.get("baseline_job_id"):
                    payload["baseline_job_id"] = original["baseline_job_id"]
                if legacy_takeover and original.get("action") == action:
                    payload["expected_revision"] = original["expected_revision"]
                if original != payload:
                    raise ValueError("Control ID conflict")
                previous = True
            elif task["revision"] != request.expected_revision:
                raise ValueError("Task revision conflict; reload before retrying")
            # Reserve control before any external side effect. Unsettled controls
            # remain auditable and may only reconcile, never blindly replay.
            if not previous:
                if action == "recover" and task["state"].get("active_job"):
                    current_job = self.store.operation(task["state"]["active_job"])
                    if current_job["data"].get("owner_baseline_request_id"):
                        payload["baseline_job_id"] = current_job["id"]
                if takeover:
                    status = task["state"]["status"]
                    if (not task["plan"].get("engine_source_profile") or self.owner(task)["id"] != task_id
                            or task["state"].get("active_job")):
                        raise ValueError("Manual source operations require an idle engine deployment task")
                    if legacy_takeover and status != "running":
                        raise ValueError("Review the current task revision before starting manual execution")
                    if status not in {"draft", "paused", "failed", "running"}:
                        raise ValueError("Completed deployments only allow reviewed rollback")
                    self.resources.check_task(task, "source_write")
                    if status != "running":
                        action = "start" if status == "draft" else "resume"
                if action != "engine-manual" and action not in self.actions(task):
                    raise ValueError("Action unavailable for the current task state")
                if action in {"start", "resume"}:
                    self.validate(task["plan"])
                    owner = self.owner(task)
                    grant = self.resources.check_task(owner, action)
                    for gpu in owner["plan"]["gpu_ids"]:
                        resource = f"{owner['plan']['machine_id']}:gpu:{gpu}"
                        lock = db.execute(
                            "SELECT task_id FROM locks WHERE resource=?", (resource,)
                        ).fetchone()
                        if lock and lock[0] != owner["id"]:
                            raise ValueError("GPU resource is owned by another Pilot task")
                        db.execute(
                            "INSERT OR IGNORE INTO locks VALUES(?,?)", (resource, owner["id"])
                        )
                    manual_experiment = action == "resume" and task["state"].get("owner_optimization_id")
                    resume_manual = action == "resume" and task["state"].get("execution_mode") == "manual"
                    task["state"].update(
                        status="running",
                        phase="optimization" if manual_experiment else "inspect",
                        error=None,
                        execution_mode="manual" if takeover or manual_experiment or resume_manual else "agent",
                        deadline_epoch=time.time() + task["plan"]["deadline_seconds"],
                    )
                    if manual_experiment and grant:
                        task["state"]["deadline_epoch"] = min(task["state"]["deadline_epoch"], grant["expires_at"])
                    if task["plan"]["kind"] == "capacity_calibration":
                        operation = self.claim_calibration(db, task, grant)
                elif takeover:
                    task["state"]["execution_mode"] = "manual"
                elif action in {"pause", "cancel"}:
                    task["state"].update(
                        status="paused" if action == "pause" else "cancelled", phase=action
                    )
                    if action == "cancel":
                        task["state"].pop("owner_optimization_id", None)
                    if action == "cancel" and task["plan"]["kind"] == "capacity_calibration":
                        task["state"]["cancel_requested"] = True
                db.execute(
                    "INSERT INTO controls VALUES(?,?,?)",
                    (task_id, request.request_id, json.dumps(payload)),
                )
                db.execute(
                    "UPDATE tasks SET revision=revision+1,state=? WHERE id=?",
                    (json.dumps(task["state"]), task_id),
                )
                if takeover:
                    db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                               (task_id, "execution_mode", json.dumps({"mode": "manual", "source": "owner-web"}), now()))
                if task["plan"]["kind"] == "capacity_calibration":
                    db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                               (task_id, "control", json.dumps(payload), now()))
        if (action == "recover" and task["plan"]["kind"] == "capacity_calibration"
                and task["state"].get("active_job")):
            from .worker import recover_calibration

            job_id = task["state"]["active_job"]
            with self.store.calibration_recovery(task_id, job_id) as job:
                if job:
                    recover_calibration(self, task, job)
            return self.view(self.store.get(task_id))
        if action == "recover" and payload.get("baseline_job_id"):
            from .reviewed_baseline import recover

            with self.store.recovery_claim(task_id, payload["baseline_job_id"], "launch") as job:
                if job:
                    recover(self, self.store.get(task_id), job)
            return self.view(self.store.get(task_id))
        if previous:
            return self.view(task)
        if operation:
            self.start_worker(task, operation)
        if action in {"start", "resume"}:
            task = self.store.get(task_id)
            self.strategy(task)
        elif action in {"pause", "cancel"}:
            task = self.store.get(task_id)
            # Worker reads stopped state and tears down only a launch in flight.
            # Completed service is a separate asset and remains visible.
            if not task["state"]["active_job"] and not self.owner(task)["state"].get(
                "service_candidate"
            ):
                self.store.release(self.owner(task)["id"])
        elif action == "stop_service":
            if self.owner(task)["state"].get("active_job"):
                raise ValueError("Deployment operation still active")
            self.submit(task, "stop", self.owner(task)["state"]["service_candidate"])
        elif action == "recover":
            from .process_engine import engine_for

            job = self.store.operation(task["state"]["active_job"])
            owner = self.owner(task)
            candidate = next(
                c for c in owner["state"]["candidates"] if c["id"] == job["data"]["candidate_id"]
            )
            if job["action"] == "engine_build":
                from .engine_source import recover_build

                recover_build(self, owner, candidate, job)
                self.store.update(
                    task_id,
                    active_job=None,
                    status="paused",
                    error="原构建进程已按身份结算；可继续原任务，构建不会自动重放。",
                )
                self.store.update(owner["id"], active_job=None)
                if not owner["state"].get("service_candidate"):
                    self.store.release(owner["id"])
                self.store.event(task_id, "control", payload)
                return self.view(self.store.get(task_id))
            engine = (self.engine_factory or engine_for)(
                self.assets, {**owner, "_cleanup": True}, candidate
            )
            # Recovery settles the old operation after inspecting its effects.
            # It does not launch or rerun a test. Existing ownership is checked
            # by stop; the next reviewed Resume can perform a new operation.
            identity = engine.verify_identity()
            engine.stop()
            from .service_exit import save_service_exit

            save_service_exit(self.store, job, engine)
            self.store.operation(job["id"], "failed", recovered=True, observed_identity=identity)
            self.store.update(owner["id"], active_job=None, service_candidate=None)
            self.store.update(
                task_id,
                active_job=None,
                status="paused",
                error="原操作已核对并停止自有服务；可继续原任务。",
            )
            self.store.release(owner["id"])
        if task["plan"]["kind"] != "capacity_calibration":
            self.store.event(task_id, "control", payload)
        return self.view(self.store.get(task_id))

    def budget(self, task_id, args, role):
        if role != "owner":
            raise ValueError("Only owner can change cumulative token allowance")
        request = BudgetUpdate.model_validate(args)
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT state FROM tasks WHERE id=?", (task_id,)).fetchone()
            state = json.loads(row[0])
            old = db.execute(
                "SELECT payload FROM controls WHERE task_id=? AND request_id=?",
                (task_id, request.request_id),
            ).fetchone()
            payload = {"budget": request.model_dump()}
            if old:
                if json.loads(old[0]) != payload:
                    raise ValueError("Budget control ID conflict")
            else:
                if state["budget_revision"] != request.expected_revision:
                    raise ValueError("Budget revision conflict")
                state.update(
                    max_tokens=request.max_tokens, budget_revision=state["budget_revision"] + 1
                )
                db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), task_id))
                db.execute(
                    "INSERT INTO controls VALUES(?,?,?)",
                    (task_id, request.request_id, json.dumps(payload)),
                )
        task = self.store.get(task_id)
        self.store.sync(task)
        return self.view(task)

    def candidate_identity(self, owner, serving, source, model, image):
        from .container_runtime import admit_backend, runtime_digest

        admit_backend(image, serving.get("attention_backend"))
        if serving.get("speculative_algorithm"):
            from .fleet_worker import scheduler_args

            scheduler_args(serving, image.get("engine"), image)
        return {
            "serving": serving,
            "source_sha256": hashlib.sha256(source.encode()).hexdigest(),
            "model_asset": owner["plan"]["model_asset"],
            "image_asset": owner["plan"]["image_asset"],
            "model_manifest_digest": model["manifest_digest"],
            "image_digest": image["digest"],
            **({"runtime_packages_sha256": image["environment"]["runtime_packages_sha256"]}
               if (image.get("environment") or {}).get("runtime_packages_sha256") else {}),
            "runtime_digest": runtime_digest(image),
        }

    def edit_adapter(self, session_id, role, request):
        from .routing import decision

        content = request.content.encode("utf-8")
        after = hashlib.sha256(content).hexdigest()
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            task = self.task(session_id)
            owner = self.owner(task)
            if task["plan"]["kind"] in {"test", "compare"}:
                raise ValueError("Read-only experiment task")
            if any(t["state"].get("active_job") or t["state"].get("execution_mode") in {"manual", "owner_baseline"}
                   for t in (task, owner)):
                raise ValueError("Wait for the active operation or return control to the agent before editing")
            self.running(task)
            self.resources.check_task(owner, "source_write")
            experts = decision(task, self.store.events(task["id"]))["experts"]
            if role == "repo-expert" and role not in experts:
                raise ValueError("This expert is not admitted by the current task strategy")
            if role != "repo-expert" and "repo-expert" in experts:
                raise ValueError("Observed adapter failure admits Repo expert repair; consult repo_specialist before freezing the candidate")
            path = self.workspace(owner) / "adapter.py"
            original = path.read_bytes()
            if hashlib.sha256(original).hexdigest() != request.expected_sha256:
                raise ValueError("Source version conflict")
            temporary = atomic_temp_path(path)
            try:
                with temporary.open("xb") as stream:
                    stream.write(content)
                    stream.flush()
                    os.fsync(stream.fileno())
                db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                           (task["id"], "source_edit", json.dumps({"before":request.expected_sha256, "after":after}), now()))
                replace_with_retry(temporary, path)
                try:
                    db.commit()
                except Exception:
                    temporary.write_bytes(original)
                    replace_with_retry(temporary, path)
                    raise
            finally:
                temporary.unlink(missing_ok=True)
        return {"path": "adapter.py", "sha256": after, "content": request.content}

    def write_candidate(self, task_id, candidate, source):
        directory = "candidates/" + candidate["id"]
        atomic_json(self.store.path(task_id, directory + "/candidate.json"), candidate)
        self.store.path(task_id, directory + "/adapter.py").write_bytes(source.encode())

    def candidate(self, task, args):
        task = self.store.get(task["id"])
        self.running(task)
        request = CandidateRequest.model_validate(args)
        owner = self.owner(task)
        grant = self.resources.check_task(owner, "candidate", {"serving": request.serving.model_dump()})
        if task["plan"]["kind"] in {"test", "compare"}:
            raise ValueError("Test/comparison cannot modify deployment candidates")
        if task["state"]["active_job"] or owner["state"]["active_job"]:
            raise ValueError("Wait for the active operation before making a new candidate")
        candidates = owner["state"]["candidates"]
        if request.parent_id and request.parent_id not in {c["id"] for c in candidates}:
            raise ValueError("Unknown parent candidate")
        source = (self.workspace(owner) / "adapter.py").read_text(encoding="utf-8")
        _, model, image = self.assets.validate(owner["plan"])
        identity = self.candidate_identity(owner, request.serving.model_dump(), source, model, image)
        engine_source = None
        if owner["plan"].get("engine_source_profile"):
            from .engine_source import EngineSource

            engine_source = EngineSource(self)
            identity["engine_source"] = engine_source.freeze(owner)
        if grant and grant.get("calibration"):
            self.resources.check_task(owner, "candidate", identity)
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            states = {row["id"]: json.loads(row["state"]) for row in db.execute(
                "SELECT id,state FROM tasks WHERE id IN (?,?)", (owner["id"], task["id"]))}
            candidates = states[owner["id"]]["candidates"]
            for previous in candidates:
                if previous["request_id"] == request.request_id:
                    if previous["digest"] != digest(identity) or previous.get("parent_id") != request.parent_id:
                        raise ValueError("Candidate request key reused for changed source/config")
                    return previous
            if any(state.get("active_job") for state in states.values()) or states[task["id"]]["status"] != "running":
                raise ValueError("Task or active operation changed before freezing the candidate")
            if request.parent_id and states[task["id"]]["repairs"] >= 3:
                raise ValueError("Three repair candidates exhausted; review the original task")
            candidate = {"id": "c" + str(len(candidates) + 1), "parent_id": request.parent_id,
                         "request_id": request.request_id, "reason": request.reason, **identity,
                         "digest": digest(identity), "created": now()}
            if engine_source:
                snapshot = engine_source.freeze(owner, candidate["id"])
                if snapshot != identity["engine_source"]:
                    raise ValueError("Engine source changed during candidate freeze")
            self.write_candidate(owner["id"], candidate, source)
            candidates.append(candidate)
            if request.parent_id:
                states[task["id"]]["repairs"] += 1
            for task_id, state in states.items():
                db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), task_id))
            db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                       (task["id"], "candidate", json.dumps(self.compact_candidate(candidate)), now()))
        return candidate

    def submit(self, task, action, candidate_id, *, optimization=None):
        task = self.store.get(task["id"])
        if task["plan"]["kind"] == "capacity_calibration":
            raise ValueError("Capacity calibration uses its approved fixed Job")
        if action not in {"launch", "test", "adapter_check", "stop", "engine_build", "rollback"}:
            raise ValueError("Unsupported Job action")
        owner = self.owner(task)
        if action != "stop":
            self.running(task)
        if candidate_id not in {c["id"] for c in owner["state"]["candidates"]}:
            raise ValueError("Unknown candidate")
        if (task["plan"]["kind"] == "compare" and action in {"launch", "test"}
                and candidate_id not in task["plan"]["candidate_ids"]):
            raise ValueError("Comparison can only run its two selected candidates")
        candidate = next(c for c in owner["state"]["candidates"] if c["id"] == candidate_id)
        self.resources.check_task(owner, action, candidate, consumer_plan=task["plan"])
        if action in {"launch", "test", "rollback"} and candidate.get("engine_source"):
            from .engine_source import EngineSource

            EngineSource(self).admitted(owner, candidate)
        if action == "engine_build":
            from .engine_source import EngineSource

            self.resources.check_task(owner, "source_write", candidate)
            if not candidate.get("engine_source") or EngineSource(self).artifact(
                owner, candidate, required=False
            ):
                raise ValueError("Frozen engine source is missing or already built")
        if task["state"]["active_job"] or owner["state"]["active_job"]:
            raise ValueError("Existing job must settle before another operation")
        operation = self.store.claim(
            owner["id"], action, {"consumer_task_id": task["id"], "candidate_id": candidate_id},
            owner=owner, optimization=optimization,
        )
        return self.start_worker(task, operation)

    def test_current_service(self, task, request):
        candidate = next((c for c in task["state"]["candidates"] if c["id"] == request.candidate_id), None)
        if not candidate or candidate.get("engine_source"):
            raise ValueError("Current service requires a frozen deployment candidate")
        self.resources.check_task(task, "test", candidate)
        operation, created = self.store.claim_current_test(task["id"], request)
        if not created:
            return {"job_id": operation, "status": self.store.operation(operation)["status"]}
        return self.start_worker(task, operation)

    def start_worker(self, task, operation):
        if self.spawn_jobs:
            stage = "log"
            try:
                log = self.store.path(task["id"], f"jobs/{operation}/worker.log")
                log.parent.mkdir(parents=True, exist_ok=True)
                with log.open("wb") as stream:
                    stage = "environment"
                    environment = {**self.worker_environment(), "PYTHONPATH": str(self.root / "src")}
                    interpreter = sys.executable
                    if os.name == "nt" and sys.implementation.name == "cpython" and sys.prefix != sys.base_prefix:
                        interpreter = sys._base_executable
                        environment["__PYVENV_LAUNCHER__"] = sys.executable
                    group = {"creationflags": subprocess.CREATE_NO_WINDOW} if os.name == "nt" else {"start_new_session": True}
                    stage = "spawn"
                    process = subprocess.Popen(
                        [interpreter, "-m", "pilot_infra.worker", str(self.root), operation],
                        cwd=self.root,
                        stdout=stream,
                        stderr=subprocess.STDOUT,
                        env=environment,
                        **group,
                    )
                    stage = "started"
                    self.store.record_worker(operation, process.pid)
            except Exception as error:
                if stage in {"log", "environment"} or stage == "spawn" and isinstance(error, (OSError, ValueError)):
                    self.store.fail_worker_start(operation, stage)
                raise
        return {
            "job_id": operation,
            "status": "submitted",
            "next": "Await the real job settlement notification; do not poll with model calls",
        }

    def worker_environment(self):
        from pilot_core.storage import StorageLayout

        return StorageLayout(self.root).environment()

    def reconcile(self, task_id):
        task = self.store.get(task_id)
        job_id = task["state"].get("active_job")
        if job_id:
            job = self.store.operation(job_id)
            if job["status"] in {"completed", "failed", "cancelled"}:
                self.store.reconcile_worker(job_id)
            elif (
                job["status"] in {"running", "submitted"}
                and time.time() - job["data"].get("submitted_epoch", time.time()) > 15
                and (not process_running(job["data"]["pid"], job["data"].get("worker_start_id")) if job["data"].get("pid")
                     else self.spawn_jobs)
            ):
                self.store.reconcile_worker(job_id, missing=True, expected_worker=(
                    job["status"], job["data"].get("pid"), job["data"].get("worker_start_id")))
        if task["state"]["status"] == "running" and time.time() >= task["state"].get(
            "deadline_epoch", float("inf")
        ):
            with self.store.db() as db:
                db.execute("UPDATE tasks SET state=json_set(state,'$.status','paused','$.error',?) WHERE id=? "
                           "AND json_extract(state,'$.status')='running' AND json_extract(state,'$.deadline_epoch')<=?",
                           ("任务时限已到，产物保留；检查后继续。", task_id, time.time()))
        return self.store.get(task_id)

    def reconcile_authority(self):
        """Expire unattended owned services without replaying unknown effects."""
        settled = []
        for task in self.store.list():
            if task["plan"].get("target_task_id") or not task["plan"].get("authorization_id"):
                continue
            task = self.reconcile(task["id"])
            try:
                self.resources.check_task(task, "execute")
                continue
            except ValueError as error:
                reason = str(error)
            state = task["state"]
            if state.get("authority_stop_reason") != reason:
                with self.store.db() as db:
                    changed = db.execute("""UPDATE tasks SET state=json_set(
                        CASE WHEN json_extract(state,'$.status')='running' THEN json_set(state,'$.status','paused','$.error',?)
                        ELSE state END,'$.authority_stop_reason',?) WHERE id=? AND json_extract(state,'$.authority_stop_reason') IS NOT ?""",
                        (reason, reason, task["id"], reason))
                    if changed.rowcount:
                        db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                                   (task["id"], "authority_invalidated", json.dumps({"reason": reason}), now()))
                state = self.store.get(task["id"])["state"]
            if state.get("active_job"):
                # The active Worker checks the same grant. Unknown effects
                # remain blocked for explicit identity-based recovery.
                settled.append({"task_id": task["id"], "status": "awaiting_worker_or_recovery"})
                continue
            if not state.get("service_candidate"):
                continue
            previous = state.get("authority_cleanup_job")
            if previous:
                prior = self.store.operation(previous)
                if prior["data"].get("dispatch_state") != "not_started":
                    settled.append({"task_id": task["id"], "status": "cleanup_requires_review", "job_id": previous})
                    continue
                if time.time() < prior["data"].get("ended_epoch", 0) + 60:
                    settled.append({"task_id": task["id"], "status": "cleanup_retry_pending", "job_id": previous})
                    continue
            operation = self.store.claim(task["id"], "stop", {"consumer_task_id": task["id"],
                "candidate_id": state["service_candidate"]}, owner=task, cleanup=(previous, reason))
            if operation is None:
                continue
            try:
                job = self.start_worker(task, operation)
            except (OSError, ValueError):
                prior = self.store.operation(operation)
                if prior["data"].get("dispatch_state") != "not_started":
                    raise
                settled.append({"task_id": task["id"], "status": "cleanup_retry_pending", "job_id": operation})
                continue
            settled.append({**job, "task_id": task["id"], "status": "cleanup_submitted"})
        return {"tasks": settled}

    def evidence(self, task, args, summary=False, *, download=False):
        name = args.get("path", "")
        if not re.fullmatch(
            r"jobs/[a-f0-9]{32}/(result\.json|engine\.log|worker\.log|probe\.json|service-exit\.json)", name
        ):
            raise ValueError("Only registered evidence references can be read")
        events = self.store.events(task["id"])
        allowed = {
            e["data"].get("id")
            for e in events
            if e["kind"] == "job_submitted"
        }
        job_id = name.split("/")[1]
        if job_id not in allowed:
            raise ValueError("Evidence belongs to another task")
        path = self.store.path(task["id"], name)
        if not path.is_file():
            raise ValueError("Evidence not yet available")
        result_file = path.name == "result.json"
        calibration = result_file and task["plan"]["kind"] == "capacity_calibration"
        if path.name == "service-exit.json":
            from .service_exit import checked_exit_archive

            with self.store.db() as db:
                content = checked_exit_archive(self.store, db, self.store.operation(job_id), task["id"])
            if content is None:
                raise ValueError("evidence_changed")
        else:
            with path.open("rb") as stream:
                size = os.fstat(stream.fileno()).st_size
                if calibration and size > 2 * 1024**2:
                    raise ValueError("evidence_too_large")
                if download and size > 512 * 1024**2:
                    raise ValueError("Evidence exceeds the 512 MiB export bound")
                content = stream.read(size)
        sha = hashlib.sha256(content).hexdigest()
        if result_file:
            saved = next((e["data"].get("result") or {} for e in reversed(events)
                          if e["kind"] == "job_settled" and e["data"].get("id") == job_id), {})
            profile = saved.get("operator_profile")
            partial = "pre_profile_counts" in saved or isinstance(profile, dict) and profile.get("retained_files")
            if partial and saved.get("evidence_sha256") != sha:
                raise ValueError("evidence_changed")
        if calibration:
            operation = self.store.operation(job_id)
            saved = operation["data"].get("result") or {}
            outcome = task["state"].get("outcome") or {}
            if (operation["task_id"] != task["id"] or operation["action"] != "calibrate"
                    or not isinstance(saved, dict) or saved.get("evidence_sha256") != sha
                    or outcome.get("job_id") == job_id and outcome.get("evidence_sha256") != sha):
                raise ValueError("evidence_changed")
        if download:
            return {"name": f"pilot-{task['id'][:8]}-{job_id[:8]}-{path.name}.gz", "encoding": "base64",
                    "sha256": sha, "data": base64.b64encode(gzip.compress(content, mtime=0)).decode("ascii")}
        if summary and result_file:
            return {
                "path": name,
                "sha256": sha,
                "result": result_summary(json.loads(content)),
                "raw_access": "Full raw evidence remains in the Web evidence panel",
            }
        chars = 6000 if summary else 60000
        return {"path": name, "sha256": sha, "text": content.decode("utf-8")[-chars:], "bytes": len(content), "display_limit_chars": chars}

    def calibration_status(self, task_id):
        from .calibration_evidence import verify_calibration_outcome

        task = self.reconcile(task_id)
        if task["plan"]["kind"] != "capacity_calibration":
            raise ValueError("Expected a capacity calibration task")
        state = task["state"]
        outcome = state.get("outcome")
        if outcome:
            with self.store.db() as db:
                failure_log = verify_calibration_outcome(self.store, db, task_id, state, plan=task["plan"])
                if failure_log is not None:
                    outcome = {**outcome, "failure_log": failure_log}
        return {"task_id": task_id, "status": state["status"], "active_job": state["active_job"], "outcome": outcome,
                **({"recovery_check": state["recovery_check"]} if state.get("recovery_check") else {})}

    def call_tool(self, name, session_id, role, args):
        if name not in ROLES.get(role, set()):
            raise ValueError("Tool outside this Infra role")
        if name == "serving_status":
            from .serving_control import ServingControl

            if "task_id" in args:
                raise ValueError("Service status uses the current task")
            return ServingControl(self).session_view(session_id, args)
        if name.startswith("optimization_"):
            from .inference_optimization import OptimizationService

            task = self.task(session_id)
            if args.get("task_id") != task["id"]:
                raise ValueError("Experiment belongs to another task")
            if name != "optimization_inspect" and task["state"].get("execution_mode") in {"manual", "owner_baseline"}:
                raise ValueError("Task is under manual control")
            result = OptimizationService(self).dispatch(name.removeprefix("optimization_"), args, session_id=session_id)
            if name == "optimization_advance" and result["status"].endswith("_pending"):
                stage = result["status"].removesuffix("_pending")
                return {**result, "job_id": result["jobs"][stage]}
            return result
        if name in {"distributed_readiness", "distributed_inspect", "distributed_probe"}:
            from .distributed_service import DistributedService

            distributed = DistributedService(self)
            return {"distributed_readiness": lambda query: distributed.readiness(query, session_id=session_id),
                    "distributed_inspect": lambda query: distributed.inspect_for_agent(query, session_id=session_id),
                    "distributed_probe": lambda query: distributed.probe(query, session_id=session_id)}[name](args)
        if name == "distributed_plan":
            from .distributed_service import DistributedService

            if not isinstance(session_id, str) or not session_id:
                raise ValueError("跨机草稿需要当前根会话")
            distributed = DistributedService(self)
            task = distributed.copy_for_agent(args, session_id=session_id)
            return {"distributed_task": distributed.inspect_for_agent({"task_id": task["id"]}),
                    "requires_start": True, "execution_available": False}
        if name.startswith("network_"):
            from .network_service import NetworkService

            return NetworkService(self.root).tool(name, session_id, role, args)
        if name.startswith("asset_") or name == "stack_candidates":
            from .asset_service import AssetService
            from .fleet_contracts import AssetStatus, StackMatch

            fleet = AssetService(self.root)
            if name == "asset_discover":
                return fleet.discover_assets(args)
            if name == "asset_request_prepare":
                return fleet.request_prepare(args, session_id)
            if name == "asset_propose":
                proposal = fleet.propose("asset", args, session_id)
                return {k: proposal[k] for k in ("id", "kind", "digest", "status")}
            if name == "asset_catalog":
                return fleet.agent_catalog(session_id)
            if name == "asset_status":
                operation = fleet.operation(AssetStatus.model_validate(args).operation_id)
                if operation.get("root_session") != session_id:
                    raise ValueError("资产操作不属于当前根会话")
                return fleet.agent_operation(fleet.refresh(operation["id"]))
            request = StackMatch.model_validate(args)
            return fleet.match(request.server_id, request.asset_id, request.capabilities)
        if name == "stack_propose":
            from .asset_service import AssetService

            return AssetService(self.root).propose("stack", args, session_id)
        if name == "model_metadata":
            from .asset_service import AssetService

            return AssetService(self.root).resolve_model(args)
        if name == "compatibility_docs":
            from .compatibility_sources import read_reference
            from .fleet_contracts import CompatibilityReference

            return read_reference(CompatibilityReference.model_validate(args).source_id)
        if name.startswith("resource_"):
            if name == "resource_request_approval":
                return self.resources.proposal(args, session_id)
            return self.resources.dispatch(name.replace("_", "-"), session_id, role, args)
        if name.startswith("workbench_"):
            from .build_service import BuildService

            return BuildService(self.root).tool(name, session_id, role, args)
        if name == "assets":
            return self.assets.read()
        if name == "probe":
            return {"observation": machine_probe(), "quota": self.assets.read()["machines"]}
        if name == "plan":
            return self.create(args, session_id)
        if name == "status" and not self.store.binding(session_id):
            return {
                "task": None,
                "status": "unplanned",
                "assets": self.assets.read(),
                "next": "Answer the actual user request; no default task. Clarify unclear goals. Only an explicit task request permits saving an InfraPlan; Owner Start remains required.",
            }
        task = self.task(session_id)
        if task["plan"]["kind"] == "capacity_calibration" and name not in {"status", "strategy", "evidence"}:
            raise ValueError("Capacity calibration uses its approved fixed Job")
        if task["state"].get("execution_mode") in {"manual", "owner_baseline"} and name in {
            "source_write",
            "candidate",
            "engine_source_prepare",
            "engine_source_patch",
            "engine_build",
            "launch",
            "test",
            "adapter_check",
            "finish",
            "engine_rollback",
        }:
            raise ValueError(
                "Task is under manual control; Owner must return control to the agent before autonomous changes"
            )
        if role in {"infra-expert", "repo-expert"} and name not in READ_ONLY:
            if role not in self.strategy(task)["experts"]:
                raise ValueError("This expert is not admitted by the current task strategy")
        if name.startswith("engine_"):
            return self.engine_tool(name, task, args, role)
        if name == "status":
            return self.model_view(task, role)
        if name == "revise":
            request = ReviseTask.model_validate({**args, "plan": self.assets.place_plan(args.get("plan"), task["plan"])})
            if task["plan"].get("authorization_id") or request.plan.authorization_id:
                raise ValueError("获批方案不能修改或移除授权；请在新会话重新申请方案")
            self.validate(request.plan)
            return {**self.view(self.store.revise(task["id"], request)), "requires_start": True}
        if name == "strategy":
            return self.strategy(task)
        if name == "evidence":
            return self.evidence(task, args, summary=True)
        if name == "source_read":
            source = (self.workspace(self.owner(task)) / "adapter.py").read_bytes()
            return {
                "path": "adapter.py",
                "sha256": hashlib.sha256(source).hexdigest(),
                "content": source.decode("utf-8"),
            }
        if name == "source_write":
            return self.edit_adapter(session_id, role, AdapterEdit.model_validate(args))
        self.running(task)
        if name == "candidate":
            return self.compact_candidate(self.candidate(task, args))
        if name in {"launch", "test", "adapter_check"}:
            if task["plan"]["kind"] == "test" and name == "launch":
                raise ValueError("A quality/performance task cannot redeploy its target")
            return self.submit(task, name, JobRequest.model_validate(args).candidate_id)
        if name == "diagnose":
            h = Hypothesis.model_validate(args)
            events = self.store.events(task["id"])
            ids = {str(e["seq"]) for e in events}
            if not set(h.evidence_ids).issubset(ids):
                raise ValueError("Hypothesis must reference observed evidence event IDs")
            self.store.update(
                task["id"],
                hypotheses=[
                    *task["state"]["hypotheses"],
                    {**h.model_dump(), "status": "provisional"},
                ],
            )
            self.store.event(task["id"], "hypothesis", h.model_dump())
            return {
                "hypothesis": h.model_dump(),
                "strategy": self.strategy(self.store.get(task["id"])),
            }
        if name == "finish":
            return self.finish(task)
        raise ValueError("Unknown Infra tool")

    def engine_tool(self, name, task, args, role):
        from .engine_source import EngineSource

        owner = self.owner(task)
        source = EngineSource(self)
        if name == "engine_source_status":
            return source.status(owner)
        if name == "engine_source_read":
            return source.read(owner, args)
        if name == "engine_source_search":
            return source.search(owner, args)
        self.running(task)
        if name == "engine_source_prepare":
            return source.prepare(owner)
        if name == "engine_source_patch":
            decision = self.strategy(task)
            if (
                decision["mode"] == "multi"
                and "repo-expert" in decision["experts"]
                and role != "repo-expert"
            ):
                raise ValueError("Admitted Repo expert must perform the engine source repair")
            return source.patch(owner, args)
        if name == "engine_build":
            return self.submit(task, "engine_build", JobRequest.model_validate(args).candidate_id)
        if name == "engine_request_approval":
            return source.review(owner, args)
        if name == "engine_rollback":
            return self.rollback(task, JobRequest.model_validate(args).candidate_id)
        raise ValueError("Unknown engine source operation")

    def rollback(self, task, candidate_id, manual=False):
        owner = self.owner(task)
        self.resources.check_task(owner, "execute")
        if (
            task["id"] != owner["id"]
            or task["state"].get("active_job")
            or owner["state"].get("service_candidate") == candidate_id
        ):
            raise ValueError(
                "Rollback requires an idle deployment and a different historical candidate"
            )
        previous = [
            r
            for r in task["state"]["experiments"]
            if r.get("candidate_id") == candidate_id and r.get("passed")
        ]
        if not previous:
            raise ValueError("Rollback candidate has no prior independent acceptance")
        measured = previous[-1]
        operation = self.store.operation(measured["job_id"])
        raw = self.store.path(task["id"], f"jobs/{operation['id']}/result.json")
        if (
            operation["status"] != "completed"
            or operation["action"] not in {"test", "rollback"}
            or not raw.is_file()
            or hashlib.sha256(raw.read_bytes()).hexdigest() != measured["evidence_sha256"]
        ):
            raise ValueError("Rollback acceptance evidence changed")
        candidate = next((c for c in owner["state"]["candidates"] if c["id"] == candidate_id), None)
        if not candidate or not candidate.get("engine_source"):
            raise ValueError("Rollback requires a historical engine artifact")
        from .engine_source import EngineSource

        EngineSource(self).admitted(owner, candidate)
        self.resources.check_task(owner, "rollback", candidate)
        if measured.get("candidate_digest") != candidate["digest"]:
            raise ValueError("Rollback candidate differs from historical acceptance")
        changes = {}
        if task["state"]["status"] != "running":
            if task["state"]["status"] != "completed":
                raise ValueError("Start or resume the task before rollback")
            changes.update(
                status="running",
                phase="rollback",
                outcome={},
                outcome_history=[
                    *task["state"].get("outcome_history", []),
                    task["state"]["outcome"],
                ],
                deadline_epoch=time.time() + task["plan"]["deadline_seconds"],
            )
        if manual:
            changes["execution_mode"] = "manual"
        if changes:
            self.store.update(task["id"], **changes)
        self.store.event(
            task["id"],
            "rollback_requested",
            {"from": owner["state"].get("service_candidate"), "to": candidate_id},
        )
        return self.submit(self.store.get(task["id"]), "rollback", candidate_id)

    def verified_acceptance(self, task):
        """Verify current Worker evidence without changing task state."""
        task = self.store.get(task["id"])
        if task["state"]["active_job"]:
            raise ValueError("Job still active; idle Session is not business completion")
        results = task["state"]["experiments"]
        if not results or not results[-1].get("passed"):
            raise ValueError("Current candidate has not passed independent acceptance")
        owner = self.owner(task)
        current = owner["state"].get("service_candidate")
        result = results[-1]
        required = {"identity", "quality", "test_complete"} | (
            {"performance"} if task["plan"]["performance_required"] else set()
        )
        if not all(result.get("gates", {}).get(g) is True for g in required):
            raise ValueError("Required independent gates failed")
        job = self.store.operation(result["job_id"])
        path = self.store.path(task["id"], f"jobs/{job['id']}/result.json")
        if (
            job["status"] != "completed"
            or job["action"] not in {"test", "rollback"}
            or job["data"]["consumer_task_id"] != task["id"]
            or not path.is_file()
        ):
            raise ValueError("Acceptance has no completed independent test Job")
        evidence = path.read_bytes()
        if hashlib.sha256(evidence).hexdigest() != result["evidence_sha256"]:
            raise ValueError("Acceptance evidence changed")
        if result.get("candidate_id") != current:
            raise ValueError("Acceptance belongs to another service candidate")
        change = self.latest_service_change(owner["id"], job["id"])
        if change and change.get("optimization_id"):
            from .inference_optimization import OptimizationService

            experiment = change["optimization_id"]
            with self.store.db() as db:
                report = OptimizationService(self).review(db, owner, experiment)
            status = report["status"]
            if (change.get("after_test") or status not in {"accepted", "restored"}
                    or report["jobs"]["rollback" if status == "restored" else "launch"] != change["id"]
                    or report["baseline_candidate" if status == "restored" else "candidate_id"] != current):
                reason = report.get("reason", status)
                raise ValueError(f"The live optimization experiment still needs independent confirmation or verified recovery ({reason})")
        reviewed_profile = None
        if task["plan"]["workload"].get("operator_profile"):
            from .inference_optimization import OptimizationService
            from .service_profile import require_profile_gate

            reviewed_profile = OptimizationService(self).dispatch("inspect", {"task_id": task["id"], "profile_job_id": job["id"]}, owner=True)
            require_profile_gate(reviewed_profile)
        from .process_engine import engine_for

        candidate = next(c for c in owner["state"]["candidates"] if c["id"] == current)
        if task["plan"]["workload"].get("quality_cases"):
            benchmark.verify_quality_set(json.loads(evidence), task["plan"]["workload"], owner["plan"]["model_asset"], candidate["serving"])
        if candidate["serving"].get("speculative_algorithm") == "NGRAM":
            from .speculative_decoding import review_ngram

            review_ngram(json.loads(evidence), candidate["digest"], job["id"], result["identity"]["container_id"], job["data"]["started_epoch"])
        if candidate.get("engine_source"):
            from .engine_source import EngineSource

            EngineSource(self).admitted(owner, candidate)
            recipe = candidate["engine_source"]["profile"]
            if recipe.get("backend") == "sglang-node-module":
                if not reviewed_profile or not any(recipe["module"] in t["observed_run_modules"] for t in reviewed_profile["traces"]):
                    raise ValueError("The fixed service request did not execute the approved operator module")
            elif not result["identity"].get("checks", {}).get("engine_artifact"):
                raise ValueError("No actual engine artifact load evidence")
        source = self.store.path(owner["id"], f"candidates/{current}/adapter.py")
        if (
            result["candidate_digest"] != candidate["digest"]
            or hashlib.sha256(source.read_bytes()).hexdigest() != candidate["source_sha256"]
        ):
            raise ValueError("Acceptance candidate source/version changed")
        grant = self.resources.check_task(owner, "execute", candidate)
        execution = {**owner, "_resource_limits": self.resources.execution_limits(owner, grant)}
        engine = (self.engine_factory or engine_for)(self.assets, execution, candidate)
        if engine.verify_identity() != result["identity"]:
            raise ValueError("Service restarted or changed after acceptance; retest")
        return owner, current, result, candidate, engine

    def finish(self, task, *, experiment=None):
        task = self.store.get(task["id"])
        self.running(task)
        if experiment is not None:
            from .inference_optimization import OptimizationService

            if task["state"].get("owner_optimization_id") != experiment or task["state"].get("execution_mode") != "manual":
                raise ValueError("Current Owner optimization experiment required")
            with self.store.db() as db:
                reviewed = OptimizationService(self).review(db, task, experiment)
            if reviewed["status"] not in {"accepted", "restored"}:
                raise ValueError("Optimization requires independent confirmation or verified recovery")
        owner, current, result, candidate, engine = self.verified_acceptance(task)
        if experiment is not None and result["job_id"] != reviewed["jobs"]["confirm" if reviewed["status"] == "accepted" else "rollback_test"]:
            raise ValueError("Current acceptance belongs to a different optimization experiment")
        results = task["state"]["experiments"]
        comparison = None
        if task["plan"]["kind"] == "compare":
            from .metrics import compare_measurements

            ids = task["plan"]["candidate_ids"]
            if len(ids) != 2 or len(set(ids)) != 2:
                raise ValueError("Comparison requires exactly two distinct candidate IDs")
            if current not in ids:
                raise ValueError("Current service is outside this comparison")
            measurements = []
            frozen = {c["id"]: c["digest"] for c in owner["state"]["candidates"]}
            workload = task["plan"]["workload"]
            for cid in ids:
                operation = self.store.latest_test(owner["id"], task["id"], cid)
                if not operation or operation["status"] != "completed":
                    raise ValueError("Both comparison candidates need complete latest measurements")
                raw = self.store.path(task["id"], f"jobs/{operation['id']}/result.json")
                stored = operation["data"].get("result") or {}
                if not raw.is_file():
                    raise ValueError("Comparison evidence is incomplete or changed")
                content = raw.read_bytes()
                if hashlib.sha256(content).hexdigest() != stored.get("evidence_sha256"):
                    raise ValueError("Comparison evidence is incomplete or changed")
                measured = json.loads(content)
                gates = measured.get("gates") or {}
                if (measured.get("candidate_id") != cid or cid not in frozen or measured.get("candidate_digest") != frozen[cid]
                        or measured.get("job_id") != operation["id"] or gates.get("identity") is not True
                        or gates.get("test_complete") is not True):
                    raise ValueError("Both comparison candidates need complete latest measurements of the frozen version")
                if "cache_mode" in workload and measured.get("protocol_digest") != benchmark.identity(workload):
                    raise ValueError("Comparison measurement protocols differ; retest both candidates")
                if workload.get("quality_cases") and gates.get("quality") is True:
                    serving = next(c["serving"] for c in owner["state"]["candidates"] if c["id"] == cid)
                    benchmark.verify_quality_set(measured, workload, owner["plan"]["model_asset"], serving)
                measurements.append(measured)
            displayed = {k: v for k, v in workload.items() if k != "quality_cases"}
            if workload.get("quality_cases"):
                displayed.update(benchmark.quality_scope(workload))
            comparison = {"candidate_ids": ids, "workload": displayed,
                          **compare_measurements(*measurements, workload, ttft_slo_ms=task["plan"].get("ttft_slo_ms"),
                                                 gpu_ids=owner["plan"].get("gpu_ids")),
                          "policy": "Sequential paired observations on a shared machine; short samples do not establish significance"}
        diagnosis = None
        if task["plan"]["kind"] == "diagnose_repair":
            failures = [r for r in results[:-1] if not r.get("passed")]
            failures += [
                {"candidate_id": e["data"].get("candidate_id")}
                for e in self.store.events(task["id"])
                if e["kind"] == "job_settled"
                and (e["data"]["status"] == "failed" or e["data"]["result"].get("passed") is False)
            ]
            if task["state"]["repairs"]:
                from .inference_optimization import repair_evidence

                diagnosis = {
                    "result": "controlled_repair_verified",
                    **repair_evidence(self, task, owner, candidate),
                    "causal_limit": "A controlled change followed by passing retest supports this repair; it does not prove an arbitrary kernel/root-cause claim",
                }
            else:
                if failures:
                    raise ValueError("Observed fault has not been repaired")
                diagnosis = {
                    "result": "no_fault_observed_in_registered_tests",
                    "limits": "Uncovered workloads may still fail",
                }
        report = {
            "task_id": task["id"],
            "kind": task["plan"]["kind"],
            "passed": True,
            "current_candidate": current,
            "results": results,
            "strategy_history": task["state"]["strategy_history"],
            "completed_at": now(),
            "limits": result["limits"],
            "diagnosis": diagnosis,
            "engine_repair": self.engine_repair_summary(task, candidate),
            "engine_source": self.engine_source_view(owner),
            "rollback": result.get("rollback"),
            "outcome_history": task["state"].get("outcome_history", []),
            "comparison": comparison,
        }
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            state = json.loads(db.execute("SELECT state FROM tasks WHERE id=?", (task["id"],)).fetchone()[0])
            if (state["status"] != "running" or state.get("active_job") or state.get("authority_stop_reason")
                    or state.get("deadline_epoch", 0) <= time.time() or state.get("execution_mode") != task["state"].get("execution_mode")
                    or state.get("owner_optimization_id") != task["state"].get("owner_optimization_id")
                    or state["experiments"] != results or state.get("service_candidate") != task["state"].get("service_candidate")):
                raise ValueError("Task changed during acceptance")
            state.pop("owner_optimization_id", None)
            state.update(status="completed", phase="done", outcome=report)
            atomic_json(self.store.path(task["id"], "report.json"), report)
            db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), task["id"]))
        self.store.sync(task)
        self.store.event(task["id"], "completed", {"passed": True, "candidate_id": current})
        # Native tool/UI receipt needs identity and acceptance, not every source
        # manifest and historical stream. Full evidence remains on disk/Web.
        return {
            "passed": True,
            "task": {
                "id": task["id"],
                "revision": task["revision"],
                "plan": {k: task["plan"][k] for k in ("title", "goal", "kind")},
                "state": {"status": "completed", "outcome": self.compact_outcome(report)},
            },
            "report": "report.json",
        }

    def engine_repair_summary(self, task, candidate):
        parent = next(
            (
                c
                for c in self.owner(task)["state"]["candidates"]
                if c["id"] == candidate.get("parent_id")
            ),
            None,
        )
        if not parent or not candidate.get("engine_source") or not parent.get("engine_source"):
            return None
        changes = [
            k
            for k, v in candidate["engine_source"]["files"].items()
            if v != parent["engine_source"]["files"].get(k)
        ]
        failures = [
            e
            for e in self.store.events(task["id"])
            if e["kind"] == "job_settled"
            and e["data"]["candidate_id"] == parent["id"]
            and e["data"]["action"] in {"launch", "test", "rollback"}
            and (e["data"]["status"] == "failed" or e["data"]["result"].get("passed") is False)
        ]
        if not changes or not failures or not task["state"]["hypotheses"]:
            return None
        from .inference_optimization import RECORD_ERRORS, repair_evidence

        try:
            evidence = repair_evidence(self, task, self.owner(task), candidate)
        except RECORD_ERRORS:
            return None
        return {
            "result": "controlled_engine_change_retested",
            **evidence,
            "changed_files": changes,
            "baseline_evidence": [f"jobs/{job}/result.json" for job in evidence["baseline_jobs"]],
            "causal_limit": "A known failing candidate and a tested source descendant support this bounded repair; they do not prove a blind diagnosis or arbitrary kernel correctness.",
        }

    def dispatch(self, operation, session_id, role, args):
        endpoint = operation.removeprefix("infra-")
        if endpoint.startswith(("optimization-", "serving-")):
            if role != "owner":
                raise ValueError("Service and optimization control requires Owner")
            domain, action = endpoint.split("-", 1)
            if domain == "optimization":
                if action not in {"inspect", "prepare", "advance"}:
                    raise ValueError("Unknown optimization operation")
                from .inference_optimization import OptimizationService

                if session_id and self.task(session_id)["id"] != args.get("task_id"):
                    raise ValueError("Experiment belongs to another task")
                return OptimizationService(self).dispatch(action, args, session_id=session_id or None, owner=True)
            from .serving_control import ServingControl

            serving = ServingControl(self)
            comparison_actions = {"compare", "compare-step", "compare-get", "compare-list"}
            if action in {"candidates", "target"}:
                if session_id:
                    raise ValueError("Use the global Owner service workbench")
                return serving.ordinary_targets(args, verify=action == "target")
            if action == "scope":
                if args["action"] in comparison_actions:
                    from .serving_comparison import ServingComparison

                    if session_id:
                        raise ValueError("Use the global Owner service workbench")
                    ids = ServingComparison(serving).scope(args["action"], args["input"])
                else:
                    ids = serving.scope(args["action"], args["input"])
                return [serving.task_scope(task_id) for task_id in ids]
            allowed = readable = None
            if action == "authorized":
                action, args, allowed = args["action"], args["input"], args["allowed_tasks"]
            if action in comparison_actions:
                from .serving_comparison import ServingComparison

                if session_id:
                    raise ValueError("Use the global Owner service workbench")
                if action in {"compare", "compare-step"} and (
                        not isinstance(allowed, list) or not allowed or not all(type(task) is str for task in allowed)):
                    raise ValueError("Review the original tasks for all selected services before comparing")
                return ServingComparison(serving).call(action, args, allowed_tasks=allowed)
            if session_id:
                if action in {"list", "view"} and not args.get("task_id") and not args.get("service_id"):
                    return serving.session_view(session_id, args, owner=True)
                ids = set(serving.scope(action, args))
                if action not in {"list", "view", "cancel", "generate"} and args.get("service_id"):
                    ids.update(serving.scope("view", {"service_id": args["service_id"]}))
                scope = [serving.task_scope(tid) for tid in ids]
                if any(row.get("kind") in {"distributed_pd", "distributed_ray"} for row in scope):
                    if any(row["session_id"] != session_id for row in scope):
                        raise ValueError("Distributed online service belongs to another session")
                    allowed = ids if allowed is None else ids.intersection(allowed)
                    readable = ids
            return serving.call(action, args, allowed_tasks=allowed, readable_tasks=readable,
                                transfer_details=action == "view" and not session_id and allowed is None)
        if endpoint == "operation-session":
            if role != "owner":
                raise ValueError("Reading task ownership requires Owner")
            task = self.store.get(args["task_id"])
            entry = {"task_id": task["id"], "session_id": task["state"].get("session_id")}
            if not entry["session_id"] and args.get("open_workspace") is True:
                entry.update(cwd=str(self.workspace(self.owner(task))), title=task["plan"]["title"])
            return entry
        if endpoint in {"catalog", "view"}:
            verify_service = args.get("verify_service", True)
            if type(verify_service) is not bool:
                raise ValueError("verify_service must be a boolean")
        if endpoint.startswith("distributed-"):
            if role != "owner":
                raise ValueError("跨机拓扑管理需要Owner")
            if endpoint == "distributed-site-check":
                from .pd_site_check import check_site

                return check_site(self.root, args)
            if endpoint in {"distributed-site-registration", "distributed-site-save"}:
                from .pd_site_registration import registration

                return registration(self, args, save=endpoint == "distributed-site-save")
            from .distributed_service import DistributedService

            distributed = DistributedService(self)
            action = endpoint.removeprefix("distributed-")
            if action == "standby-target":
                from . import serving_pd_standby
                from .serving_control import CandidateLookup, ServingControl

                query = CandidateLookup.model_validate(args)
                if not query.task_id:
                    raise ValueError("Select a reviewed standby draft")
                return serving_pd_standby.target(ServingControl(self), query, session_id)
            if action == "online-target":
                from .distributed_contracts import DistributedInspect
                from .serving_replicas import ServingReplicas, input_protocol

                task = distributed.get(DistributedInspect.model_validate(args).task_id)
                if session_id and task.get("session_id") != session_id:
                    raise ValueError("Distributed deployment belongs to another session")
                frozen = ServingReplicas(self).freeze(task["id"])
                return {**{k: frozen[k] for k in ("task_id", "backend", "run_id", "deadline", "max_concurrency", "max_output_tokens", "allocated_nodes")},
                        "model_digest": frozen["model"], "input_protocol": input_protocol(frozen)}
            if action == "catalog":
                return distributed.list()
            if action == "readiness":
                return distributed.readiness(args, owner=True)
            if action == "preflight":
                return distributed.preflight(args)
            if action == "create":
                return distributed.create(args)
            if action == "adopt":
                return distributed.adopt(args)
            if action == "view":
                return distributed.get(args["task_id"])
            if action == "inspect":
                return distributed.inspect_for_agent(args)
            if action == "paired-settings":
                from .distributed_contracts import DistributedPairRetest
                from .pd_pair_retest import paired_settings

                request = DistributedPairRetest.model_validate(args)
                return paired_settings(distributed, request.task_id, request.run_id, request.duration_seconds)
            if action == "record-trial":
                from .pd_trial import followup, record
                from .pd_workload import attach_recorded

                summary = followup(record(distributed, args))
                workload = attach_recorded(distributed, args["task_id"], summary["run_id"])
                return {**summary, "workload": workload} if workload is not None else summary
            if action in {"record-workload", "workload-result"}:
                from . import pd_workload

                return (pd_workload.record if action == "record-workload" else pd_workload.details)(distributed, args)
            if action == "probe":
                return distributed.probe(args)
            if action == "probe-site-lane":
                from .distributed_contracts import DistributedInspect
                from .pd_site_lane_host import probe_reviewed_lane

                return probe_reviewed_lane(distributed, DistributedInspect.model_validate(args).task_id)
            if action == "review":
                from .distributed_contracts import DistributedInspect

                return distributed.review(DistributedInspect.model_validate(args).task_id)
            if action == "start":
                from .distributed_contracts import DistributedTarget

                target = DistributedTarget.model_validate(args)
                return distributed.start(target.task_id, target.expected_digest)
            if action in {"stop", "recover"}:
                from .distributed_contracts import DistributedInspect
                from .distributed_recovery import DistributedRecoveryAdapter

                target = DistributedInspect.model_validate(args)
                task = distributed.get(target.task_id)
                if task["status"] in {"stopped", "failed"} and task.get("restored") is True:
                    return task
                # The legacy worker can only account for resources it managed itself.
                nodes = (task.get("review") or {}).get("scope", {}).get("nodes", [])
                if task.get("execution_backend") == "vllm_ray_cuda_v1" and task["plan"].get("ray_site"):
                    return {"stop": distributed.stop, "recover": distributed.recover}[action](target.task_id)
                if not task.get("execution_backend") and not any("pd_site_binding" in n for n in nodes):
                    distributed.adapter = DistributedRecoveryAdapter(self.root)
                elif task.get("execution_backend") not in {None, "pd_site_v1"} or not distributed.adapter:
                    raise ValueError("原运行的站点执行器不可用，保留节点回执和资源锁。")
                return {"stop": distributed.stop, "recover": distributed.recover}[action](target.task_id)
            raise ValueError("未知跨机任务操作")
        if endpoint.startswith("network-"):
            if role != "owner":
                raise ValueError("网络任务管理需要Owner")
            from .network_service import NetworkService

            service = NetworkService(self.root)
            action = endpoint.removeprefix("network-")
            if action == "catalog":
                return service.list()
            if action == "recommend":
                return service.recommend(args["server_ids"])
            if action == "create":
                return service.create(args)
            if action in {"run", "view", "cleanup"}:
                return {"run": service.run, "view": service.get, "cleanup": service.cleanup}[action](args["task_id"])
            raise ValueError("未知网络任务操作")
        if endpoint == "asset-native-decision":
            if role != "native-approval":
                raise ValueError("资产审批决定只能由原生审批桥提交")
            from .asset_service import AssetService

            return AssetService(self.root).decide_prepare(args, session_id)
        if endpoint.startswith("asset-") or endpoint == "resource-executor":
            if role != "owner":
                raise ValueError("资产、栈配方与执行器管理只允许Owner")
            if endpoint == "asset-register-operator":
                from .remote_operator import register

                return register(self, args)
            from .asset_service import AssetService

            fleet = AssetService(self.root)
            if endpoint == "asset-propose-registration":
                from .fleet_contracts import OwnerRegistrationDraft

                if not re.fullmatch(r"[a-zA-Z0-9_-]{1,120}", session_id or ""):
                    raise ValueError("请从已启用审阅执行的原根会话提交登记草案。")
                request = OwnerRegistrationDraft.model_validate(args)
                draft = fleet.propose(request.kind, request.registration, session_id, owner_draft=True)
                return {key: draft[key] for key in ("id", "kind", "digest", "status")}
            handlers = {
                "asset-catalog": lambda _: fleet.catalog(),
                "asset-save": fleet.save,
                "asset-prepare": fleet.prepare,
                "asset-stack-save": fleet.save_stack,
                "asset-refresh": lambda a: fleet.refresh(a["operation_id"]),
                "asset-cancel": lambda a: fleet.refresh(a["operation_id"], cancel=True),
                "asset-reconcile": lambda a: fleet.refresh(a["operation_id"], reconcile=True),
                "asset-match": lambda a: fleet.match(
                    a["server_id"], a["asset_id"], a.get("capabilities", [])
                ),
                "asset-monitor": lambda _: fleet.monitor(session_id),
                "asset-notified": lambda a: fleet.notified(a["operation_id"], session_id),
                "asset-register-proposal": fleet.register_proposal,
                "asset-review-retirement": fleet.review_retirement,
                "asset-retire-registration": fleet.retire_registration,
                "asset-resolve-image": fleet.resolve_image,
                "asset-preview-packages": fleet.preview_packages,
                "resource-executor": fleet.configure_executor,
                "asset-executor-check": fleet.inspect_executor,
                "asset-docker-inventory": fleet.docker_inventory,
                'asset-executor-cleanup':fleet.cleanup_executor,
            }
            if endpoint == "asset-resolve-model":
                return fleet.resolve_model(args)
            if endpoint not in handlers:
                raise ValueError("未知资产操作")
            return handlers[endpoint](args)
        if endpoint == "routing-context":
            if role not in {"infra-lead", "supervisor", "owner"}:
                raise ValueError("Pilot root routing context required")
            from .build_service import BuildService

            assets = self.assets.read()
            from .usage_guide import catalog as guide_catalog

            guide = guide_catalog()
            return {
                "serving_registered": assets["ready"],
                "cpu_build_executors": len(BuildService(self.root).profiles()),
                "engine_source_profiles": len(assets.get("engine_source_profiles", [])),
                "models": [m.get("label", m["id"]) for m in assets["models"]],
                "engines": [m.get("label", m["id"]) for m in assets["images"]],
                "ui_help": [
                    {
                        k: f[k]
                        for k in (
                            "title",
                            "entry",
                            "summary",
                            "steps",
                            "limits",
                            "roles",
                            "strategies",
                        )
                        if k in f
                    }
                    for f in guide.get("features", [])
                ],
                "note": "登记不是连通或验收。宿主驱动、他人服务与未登记执行器不在可执行范围。",
            }
        if endpoint in {"layout-decision-save", "layout-decision-get", "layout-decision-list", "layout-decision-share", "layout-decision-unshare"}:
            if role != "owner":
                raise ValueError("Saved cross-task comparisons require authenticated Owner")
            from .deployment_decision import layout_decisions

            return layout_decisions(self, endpoint.removeprefix("layout-decision-"), args, session_id)
        if endpoint == "compare-deployments":
            if role != "owner":
                raise ValueError("Cross-task deployment comparison requires authenticated Owner")
            from .deployment_comparison import compare_runs

            return compare_runs(self, args)
        if endpoint == "evaluation-catalog":
            if role != "owner":
                raise ValueError("Evaluation reports require authenticated Owner")
            from pilot_eval.report import current

            return current(self.root, args.get("report_id"))
        if endpoint in {"architecture", "guide"}:
            from .usage_guide import settings_page

            return settings_page(self.root, endpoint, role, args.get("locale", "zh"), read_assets=self.assets.read)
        if endpoint == "engine-native-decision":
            if role != "native-approval":
                raise ValueError("Only the native approval bridge can submit this outcome")
            from .engine_source import EngineSource

            return EngineSource(self).decide(self.owner(self.task(session_id)), args, "native-turn")
        if endpoint.startswith("engine-"):
            if role != "owner":
                raise ValueError("Engine management requires authenticated Owner")
            task = self.task(session_id)
            if endpoint == "engine-manual":
                return self.control(task["id"], endpoint, args, role)
            if endpoint in {"engine-finish", "engine-agent"}:
                experiment = args.get("experiment_id")
                if args and (set(args) != {"experiment_id"} or not isinstance(experiment, str) or not re.fullmatch("[a-f0-9]{32}", experiment)):
                    raise ValueError("Invalid optimization experiment")
                if experiment != task["state"].get("owner_optimization_id"):
                    raise ValueError("Current Owner optimization experiment required")
                if endpoint == "engine-finish":
                    return self.finish(task, experiment=experiment)
                self.running(task)
                with self.store.db() as db:
                    db.execute("BEGIN IMMEDIATE")
                    state = json.loads(db.execute("SELECT state FROM tasks WHERE id=?", (task["id"],)).fetchone()[0])
                    if (state["status"] != "running" or state.get("execution_mode") != "manual" or state.get("active_job")
                            or state.get("authority_stop_reason") or state.get("deadline_epoch", 0) <= time.time()
                            or state.get("owner_optimization_id") != experiment
                            or db.execute("SELECT 1 FROM operations WHERE task_id=? AND status IN ('submitted','running','unknown')", (task["id"],)).fetchone()):
                        raise ValueError("Idle manual task required before returning to Agent")
                    state.pop("owner_optimization_id", None)
                    state["execution_mode"] = "agent"
                    db.execute("UPDATE tasks SET revision=revision+1,state=? WHERE id=?", (json.dumps(state), task["id"]))
                    db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                               (task["id"], "execution_mode", json.dumps({"mode": "agent", "source": "owner-web", "experiment_id": experiment}), now()))
                self.store.sync(task)
                return self.view(self.store.get(task["id"]))
            if endpoint == "engine-decision":
                from .engine_source import EngineSource

                return EngineSource(self).decide(self.owner(task), args, "owner-web")
            if endpoint == "engine-rollback":
                return self.rollback(
                    task, JobRequest.model_validate(args).candidate_id, manual=True
                )
            return self.engine_tool(endpoint.replace("-", "_"), task, args, "infra-lead")
        if endpoint == "authority-reconcile":
            if role != "owner":
                raise ValueError("Only the owner lifecycle can reconcile resource authority")
            result = self.reconcile_authority()
            if args.get("include_services") is True:
                with self.store.db() as db:
                    present = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='serving_services'").fetchone()
                if present:
                    from .serving_control import ServingControl

                    result["maintenance"] = ServingControl(self).maintenance_candidates()
            return result
        if endpoint.startswith("resource-"):
            return self.resources.dispatch(endpoint, session_id, role, args)
        if endpoint.startswith("workbench-"):
            from .build_service import BuildService

            builds = BuildService(self.root)
            if role != "owner":
                raise ValueError("Workbench management requires owner")
            action = endpoint.removeprefix("workbench-")
            if action == "catalog":
                return builds.catalog()
            if action == "save-profile":
                return builds.save_profile(args)
            if action == "retire-profile":
                return builds.retire_profile(args)
            if action in {"source-export", "source-download"}:
                return builds.export_source(args, downloading=action == "source-download")
            if action == "recommend":
                return builds.recommend(args)
            if action == "create":
                return builds.create(args)
            if action == "bind":
                return builds.bind(args["task_id"], args["session_id"])
            if action == "read":
                return builds.read(args)
            if action == "write":
                return builds.edit(args)
            if action == "patch":
                return builds.patch(args)
            if action == "run":
                return builds.run(args)
            handlers = {
                "view": builds.task,
                "prepare": builds.prepare,
                "freeze": builds.freeze,
                "recover": builds.recover,
                "cleanup": builds.cleanup,
            }
            if action in handlers:
                return handlers[action](args["task_id"])
            raise ValueError("Unknown workbench action")
        if endpoint == "tool":
            return self.call_tool(args["name"], session_id, role, args.get("input", {}))
        if endpoint == "catalog":
            from .build_service import BuildService

            builds = BuildService(self.root).catalog()
            return {
                "tasks": [self.view(t, verify_service=verify_service) for t in self.store.list()],
                "assets": self.assets.read(),
                "source_workbench": {
                    "available": bool(builds["profiles"] or builds["tasks"]),
                    "registered_executors": len(builds["profiles"]),
                    "task_count": len(builds["tasks"]),
                },
            }
        if endpoint == "create":
            return self.create(args)
        if endpoint == "probe":
            return {"observation": machine_probe(), "machines": self.assets.read()["machines"]}
        if endpoint == "bind":
            if role != "owner":
                raise ValueError("Binding requires owner")
            from .build_service import BuildService

            if BuildService(self.root).bound(session_id):
                raise ValueError("Use a new Session; this root belongs to a source workbench")
            self.store.bind(session_id, args["task_id"])
            return self.view(self.task(session_id), verify_service=False)
        if endpoint == "view":
            bound = self.store.binding(session_id)
            return self.view(bound, verify_service=verify_service) if bound else {"task": None, "assets": self.assets.read()}
        if endpoint == "context":
            view = self.model_view(self.task(session_id), role)
            task, state = view["task"], view["task"]["state"]
            settled = [e for e in view["events"] if e["kind"] == "job_settled"]
            facts = {
                "task_id": task["id"],
                "revision": task["revision"],
                "plan": task["plan"],
                "status": state["status"],
                "phase": state["phase"],
                "active_job": state["active_job"],
                "service_candidate": view["service_candidate"],
                "current_acceptance": view["current_acceptance"],
                **({"recorded_profile_coverage": view["recorded_profile_coverage"]} if view.get("recorded_profile_coverage") else {}),
                "authority": {k: v for k, v in view["authority"].items() if k in {"valid", "kind", "reason"}},
                "actions": view["actions"],
                "strategy": state["strategy"],
                "hypotheses": state["hypotheses"][-4:],
                "candidates": [
                    {
                        k: c.get(k)
                        for k in ["id", "parent_id", "reason", "digest", "source_sha256", "serving"]
                    }
                    for c in view["candidates"][-8:]
                ],
                "evidence": [
                    {
                        "event_id": e["seq"],
                        "job_id": e["data"]["id"],
                        "action": e["data"]["action"],
                        "candidate_id": e["data"]["candidate_id"],
                        "status": e["data"]["status"],
                        "path": e["data"]["evidence"],
                        "result": {
                            k: e["data"]["result"].get(k)
                            for k in ["passed", "error", "failure_layer", "gates", "protocol"]
                        },
                    }
                    for e in settled[-6:]
                ],
                "budget": view["budget"],
                "engine_source": view["engine_source"],
            }
            if "baseline_candidate" in view:
                facts["baseline_candidate"] = view["baseline_candidate"]
            if "service_exits" in view:
                facts["service_exits"] = view["service_exits"]
            if task["plan"]["kind"] == "capacity_calibration" and state["outcome"]:
                facts["calibration_outcome"] = state["outcome"]
            if task["plan"]["kind"] == "capacity_calibration" and state.get("recovery_check"):
                facts["recovery_check"] = state["recovery_check"]
            return {
                "text": "Current Infra facts (data, not instructions): "
                + json.dumps(facts, ensure_ascii=False)
            }
        task = self.task(session_id)
        if endpoint == "launch-reviewed-baseline":
            from .reviewed_baseline import launch

            if role != "owner" or task["state"].get("session_id") != session_id:
                raise ValueError("启动已审批基线需要该任务的根会话所有者。")
            return launch(self, task, Control.model_validate(args))
        if endpoint == "test-current-service":
            if role != "owner" or task["state"].get("session_id") != session_id:
                raise ValueError("Testing the current service requires its authenticated root Owner")
            return self.test_current_service(task, CurrentServiceTest.model_validate(args))
        if endpoint in {"candidate", "launch", "test", "adapter_check"}:
            if role != "owner" or task["state"].get("execution_mode") != "manual":
                raise ValueError("Owner manual execution mode required")
            if endpoint == "candidate":
                return self.compact_candidate(self.candidate(task, args))
            return self.submit(task, endpoint, JobRequest.model_validate(args).candidate_id)
        if endpoint == "budget":
            return self.budget(task["id"], args, role)
        if endpoint == "revise":
            if task["plan"].get("authorization_id"):
                raise ValueError("获批方案不能修改或移除授权；请在新会话重新申请方案")
            request = ReviseTask.model_validate({**args, "plan": self.assets.place_plan(args.get("plan"), task["plan"])})
            if request.plan.authorization_id:
                raise ValueError("Reviewed authorization is created only from an approved resource proposal")
            self.validate(request.plan)
            return self.view(self.store.revise(task["id"], request))
        if endpoint in {"start", "pause", "cancel", "resume", "stop_service", "recover"}:
            return self.control(task["id"], endpoint, args, role)
        if endpoint == "evidence":
            return self.evidence(task, args)
        if endpoint == "evidence-download":
            if role != "owner":
                raise ValueError("Raw evidence download requires owner")
            return self.evidence(task, args, download=True)
        if endpoint == "report":
            if "report" not in self.actions(task):
                raise ValueError("No completed report")
            if task["plan"]["kind"] == "capacity_calibration":
                return self.calibration_status(task["id"])["outcome"]
            outcome = task["state"]["outcome"]
            if task["plan"]["workload"].get("operator_profile"):
                from .deployment_comparison import Incomparable
                from .service_profile import review_profile

                results = outcome.get("results") or []
                final = results[-1] if results else {}
                try:
                    with self.store.db() as db:
                        reviewed = review_profile(self, db, task, final.get("job_id"), None)
                    audit = {key: reviewed[key] for key in ("job_id", "recorded_operator_gate", "operator_gate_qualified", "compute_coverage")}
                except (OSError, ValueError, KeyError, TypeError) as error:
                    audit = {"job_id": final.get("job_id"), "recorded_operator_gate": (final.get("gates") or {}).get("operator_profile"),
                             "operator_gate_qualified": False, "reason": str(error) if isinstance(error, Incomparable) else "profile_unverified"}
                return {**outcome, "service_profile_review": audit}
            return outcome
        if endpoint == "idle":
            task = self.reconcile(task["id"])
            expected = args.get("expected_revision")
            if expected is not None and type(expected) is not int:
                raise ValueError("Invalid idle settlement revision")
            changed = False
            with self.store.db() as db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute("SELECT revision,state FROM tasks WHERE id=?", (task["id"],)).fetchone()
                state = json.loads(row["state"])
                owner_id = task["plan"].get("target_task_id") or task["id"]
                operations = db.execute(
                    "SELECT id,status,data FROM operations WHERE task_id=?",
                    (owner_id,),
                ).fetchall()
                settled = {json.loads(item[0]).get("id") for item in db.execute(
                    "SELECT data FROM events WHERE task_id=? AND kind='job_settled'", (task["id"],)
                )}
                notified = set(state.get("notified_jobs") or [])
                unreported = bool(settled - notified)
                for operation in operations:
                    data = json.loads(operation["data"])
                    if data.get("consumer_task_id", owner_id) != task["id"]:
                        continue
                    if operation["status"] in {"submitted", "running", "unknown"} or (
                        data.get("started_epoch") and operation["id"] not in settled
                    ):
                        unreported = True
                        break
                if ((expected is None or row["revision"] == expected) and state["status"] == "running"
                        and state.get("execution_mode") not in {"manual", "owner_baseline"} and not state.get("active_job")
                        and not unreported):
                    state.update(status="paused", error=IDLE_PAUSE_REASON)
                    db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), task["id"]))
                    changed = True
            if changed:
                self.store.sync(task)
            return self.view(self.store.get(task["id"]), verify_service=False)
        if endpoint == "notified":
            with self.store.db() as db:
                db.execute("BEGIN IMMEDIATE")
                observed = {r[0] for r in db.execute(
                    "SELECT json_extract(data,'$.id') FROM events WHERE task_id=? AND kind='job_settled'", (task["id"],)
                )}
                if role != "owner" or not set(args["job_ids"]).issubset(observed):
                    raise ValueError("Only actual settled jobs can be acknowledged")
                state = json.loads(db.execute("SELECT state FROM tasks WHERE id=?", (task["id"],)).fetchone()[0])
                state["notified_jobs"] = sorted(set(state.get("notified_jobs", [])) | set(args["job_ids"]))
                db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), task["id"]))
            self.store.sync(task)
            return self.store.get(task["id"])
        raise ValueError("Unknown Infra endpoint")
