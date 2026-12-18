import ast
import hashlib
import json
import os
import stat
import time
import uuid
from contextlib import contextmanager

from repopilot.storage import now

from . import serving_pd, serving_ray
from .fleet_worker import validate_adapter_options
from .process_engine import engine_for
from .store import digest


def acceptance_bytes(store, task_id, test_id, expected, max_bytes):
    path = store.path(task_id, f"jobs/{test_id}/result.json")
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_NOFOLLOW", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > max_bytes:
            raise ValueError("Invalid serving acceptance evidence file")
        raw = stream.read(max_bytes + 1)
    if len(raw) > max_bytes or hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("The original chat acceptance evidence changed")
    return raw


def close(engine):
    if callable(getattr(engine, "close", None)):
        engine.close()


def distributed_target(frozen):
    return frozen.get("backend") in {"pd_site_v1", serving_ray.BACKEND}


def input_protocol(frozen):
    if frozen.get("backend") == serving_ray.BACKEND:
        value = frozen.get("input_protocol", "openai_text_completion_v1")
        if value in ("openai_chat_messages_v1", "openai_text_completion_v1"):
            return value
        raise ValueError("Unknown Ray serving input protocol")
    if frozen.get("backend") in (None, "pd_site_v1"):
        return "openai_chat_messages_v1"
    raise ValueError("Unknown serving input protocol")


class ServingReplicas:
    def __init__(self, infra):
        self.infra = infra
        self._distributed = None

    @property
    def distributed(self):
        if self._distributed is None:
            from .distributed_service import DistributedService

            self._distributed = DistributedService(self.infra)
        return self._distributed

    @staticmethod
    def snapshot(task, candidate):
        return {"task_id": task["id"], "candidate_id": candidate["id"], "digest": candidate["digest"],
                "model": candidate["model_manifest_digest"], "machine_id": task["plan"]["machine_id"],
                "gpus": len(task["plan"]["gpu_ids"]), "gpu_ids": task["plan"]["gpu_ids"],
                "max_output_tokens": candidate["serving"]["max_new_tokens"]}

    def freeze(self, task_id, *, allow_cold=False):
        with self.infra.store.db() as db:
            pd = serving_pd.registered(db, task_id)
        if pd:
            task = self.distributed.get(task_id)
            frozen = serving_pd.snapshot(task)
            with self.engine(frozen):
                return frozen
        task = self.infra.store.get(task_id)
        if task["plan"]["kind"] != "deploy_verify" or task["state"].get("active_job"):
            raise ValueError("An idle registered deployment task is required")
        if not task["state"].get("service_candidate") and allow_cold:
            self.infra.running(task)
            candidates = task["state"]["candidates"]
            if not candidates:
                raise ValueError("A cold replica needs a frozen candidate and an approved running task")
            candidate = candidates[-1]
            self.infra.resources.check_task(task, "launch", candidate)
            self.infra.resources.check_task(task, "test", candidate)
            if candidate.get("engine_source"):
                raise ValueError("Deploy and accept a custom engine before attaching it")
            return self.snapshot(task, candidate)
        owner, _, result, candidate, engine = self.infra.verified_acceptance(task)
        try:
            identity = result["identity"]
            launch = self.infra.latest_service_change(owner["id"], result["job_id"])
            if (not identity.get("passed") or not identity.get("container_id") or not identity.get("started_at")
                    or not launch or not launch.get("id") or launch["status"] != "completed"
                    or launch["action"] not in {"launch", "rollback"} or launch.get("after_test")
                    or launch.get("candidate_id") != candidate["id"] or launch.get("identity") != identity
                    or identity.get("model_manifest") != candidate["model_manifest_digest"]
                    or identity.get("config_digest") != candidate["digest"]):
                raise ValueError("Live acceptance does not identify this managed container generation")
            frozen = {**self.snapshot(owner, candidate), "launch_id": launch["id"], "test_id": result["job_id"],
                      "container_id": identity["container_id"], "started_at": identity["started_at"]}
            if task["plan"]["workload"].get("operator_profile"):
                frozen["compute_profile_v1"] = result["evidence_sha256"]
            return {**frozen, "chat_generation": self.accepted_chat(frozen, engine)}
        finally:
            close(engine)

    def accepted_chat(self, frozen, engine):
        model, candidate = engine.model["id"], engine.candidate
        material = {k: v for k, v in candidate.items() if k not in {"digest", "created", "id", "parent_id", "request_id", "reason"}}
        if digest(material) != frozen["digest"]:
            raise ValueError("The serving recipe differs from its accepted candidate")
        stored = frozen.get("chat_generation")
        if stored is not None:
            if stored["model"] != model or digest(validate_adapter_options(stored["adapter_options"])) != stored["adapter_sha256"]:
                raise ValueError("The replica chat protocol differs from its accepted generation")
            return stored
        job = self.infra.store.operation(frozen["test_id"])
        if (job["task_id"] != frozen["task_id"] or job["action"] not in {"test", "rollback"} or job["status"] != "completed"
                or job["data"]["candidate_id"] != candidate["id"]):
            raise ValueError("Cannot locate the original chat acceptance")
        original = acceptance_bytes(self.infra.store, job["data"]["consumer_task_id"], job["id"], job["data"]["result"]["evidence_sha256"], 16 << 20)
        receipt = json.loads(original)
        if (receipt.get("passed") is not True or receipt.get("candidate_digest") != frozen["digest"]
                or any(receipt["identity"].get(k) != frozen[k] for k in ("container_id", "started_at"))):
            raise ValueError("Chat acceptance belongs to another candidate or container")
        expected = receipt.get("adapter_digest")
        settings = receipt.get("chat_generation")
        if settings is None:
            options = self.legacy_options(frozen["task_id"], candidate, expected)
            if options.get("max_tokens", 0) > candidate["serving"]["max_new_tokens"]:
                raise ValueError("Retest the original candidate within its accepted output budget")
        else:
            if set(settings) != {"model", "adapter_options"} or settings["model"] != model:
                raise ValueError("Chat acceptance names a different served model")
            options = validate_adapter_options(settings["adapter_options"])
            if digest(options) != expected:
                raise ValueError("Accepted chat adapter options have changed")
        return {"model": model, "adapter_options": options, "adapter_sha256": digest(options)}

    def legacy_options(self, task_id, candidate, expected):
        from .service import DEFAULT_ADAPTER

        default_source = hashlib.sha256(DEFAULT_ADAPTER.encode()).hexdigest()
        if expected == digest({}) or expected is None and candidate["source_sha256"] == default_source:
            return {}
        with self.infra.store.db() as db:
            checked = db.execute("SELECT DISTINCT json_extract(data,'$.result.options') FROM operations WHERE task_id=? "
                                 "AND action='adapter_check' AND status='completed' AND json_extract(data,'$.candidate_id')=? "
                                 "AND json_extract(data,'$.result.source_sha256')=? AND json_type(data,'$.result.options')='object'",
                                 (task_id, candidate["id"], candidate["source_sha256"]))
            for row in checked:
                options = json.loads(row[0])
                if digest(options) == expected:
                    return validate_adapter_options(options)
        path = self.infra.store.path(task_id, f"candidates/{candidate['id']}/adapter.py")
        with path.open("rb") as stream:
            source = stream.read(65537)
        if len(source) <= 65536 and hashlib.sha256(source).hexdigest() == candidate["source_sha256"]:
            try:
                match ast.parse(source).body:
                    case [ast.FunctionDef(name="build_options", body=[ast.Return(value=literal)])]:
                        options = ast.literal_eval(literal)
                        if digest(options) == expected:
                            return validate_adapter_options(options)
            except (SyntaxError, TypeError, ValueError, RecursionError):
                pass
        raise ValueError("Retest the original candidate to recover its accepted adapter options")

    def candidate(self, task, frozen):
        candidate = next((c for c in task["state"]["candidates"] if c["id"] == frozen["candidate_id"]), None)
        binding = self.snapshot(task, candidate) if candidate else {}
        if "gpu_ids" not in frozen:
            binding.pop("gpu_ids", None)
        if not candidate or any(frozen.get(k) != v for k, v in binding.items()):
            raise ValueError("Replica candidate or resource binding changed")
        return candidate

    def authority(self, frozen):
        if frozen.get("backend") == serving_ray.BACKEND:
            engine = serving_ray.RayReplica(self.distributed, frozen)
            engine.authority()
            return engine
        if frozen.get("backend") == "pd_site_v1":
            engine = serving_pd.PDReplica(self.distributed, None, frozen)
            engine.authority()
            return engine
        task = self.infra.store.get(frozen["task_id"])
        if (task["state"].get("service_candidate") != frozen["candidate_id"] or task["state"].get("active_job")
                or task["state"]["status"] in {"cancelled", "failed"} or task["state"].get("authority_stop_reason")
                or time.time() >= task["state"].get("deadline_epoch", 0)):
            raise ValueError("Replica is no longer eligible for inference")
        candidate = self.candidate(task, frozen)
        grant = self.infra.resources.check_task(task, "execute", candidate)
        return task, candidate, grant

    @contextmanager
    def engine(self, frozen, *, verify_pd=True):
        if distributed_target(frozen):
            engine = self.authority(frozen)
            if verify_pd:
                engine.identity()
            yield engine
            return
        task, candidate, grant = self.authority(frozen)
        change = self.infra.latest_service_change(task["id"], frozen["test_id"])
        if not change or change["id"] != frozen["launch_id"] or change.get("after_test"):
            raise ValueError("Deployment generation changed")
        execution = {**task, "_resource_limits": self.infra.resources.execution_limits(task, grant)}
        engine = (self.infra.engine_factory or engine_for)(self.infra.assets, execution, candidate)
        try:
            self.identity(engine, frozen)
            yield engine
        finally:
            close(engine)

    @staticmethod
    def identity(engine, frozen):
        if distributed_target(frozen):
            engine.identity()
            return
        live = engine.verify_identity(ready=False)
        if (live.get("passed") is not True or live.get("container_id") != frozen["container_id"]
                or live.get("started_at") != frozen["started_at"] or live.get("config_digest") != frozen["digest"]
                or live.get("model_manifest") != frozen["model"]):
            raise ValueError("The accepted container identity changed")

    def dispatch(self, service_id, member, action):
        frozen = json.loads(member["snapshot"])
        task = self.infra.store.get(member["task_id"])
        candidate = self.candidate(task, frozen)
        if action != "stop":
            self.infra.running(task)
        elif member["phase"] == "uncertain":
            engine = (self.infra.engine_factory or engine_for)(self.infra.assets, {**task, "_cleanup": True}, candidate)
            try:
                live = engine.verify_identity(ready=False)
                if not live.get("passed") or any(live.get(k) != frozen.get(k) for k in ("container_id", "started_at")):
                    raise ValueError("Original replica no longer matches the owned generation")
            finally:
                close(engine)
        self.infra.resources.check_task(task, action, candidate, consumer_plan=task["plan"])
        job_id = uuid.uuid4().hex
        data = {"consumer_task_id": task["id"], "candidate_id": candidate["id"], "submitted_epoch": time.time(),
                "serving_service_id": service_id}
        with self.infra.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            current = db.execute("SELECT * FROM serving_members WHERE service_id=? AND task_id=?",
                                 (service_id, task["id"])).fetchone()
            state = json.loads(db.execute("SELECT state FROM tasks WHERE id=?", (task["id"],)).fetchone()[0])
            if (not current or dict(current) != dict(member) or state != task["state"] or state.get("active_job")
                    or db.execute("SELECT 1 FROM operations WHERE task_id=? AND status IN ('submitted','running','unknown')",
                                  (task["id"],)).fetchone()):
                return
            if action == "launch":
                if state.get("service_candidate") or member["phase"] != "cold":
                    raise ValueError("Cold start cannot replace an existing deployment")
                for gpu in task["plan"]["gpu_ids"]:
                    resource = f"{task['plan']['machine_id']}:gpu:{gpu}"
                    row = db.execute("SELECT task_id FROM locks WHERE resource=?", (resource,)).fetchone()
                    if row and row[0] != task["id"]:
                        raise ValueError("Target device is already reserved")
                    db.execute("INSERT OR IGNORE INTO locks VALUES(?,?)", (resource, task["id"]))
            else:
                latest = db.execute("SELECT id,action,status,data FROM operations WHERE task_id=? "
                                    "AND action IN ('launch','rollback','stop') AND json_extract(data,'$.dispatch_state') "
                                    "IS NOT 'not_started' ORDER BY rowid DESC LIMIT 1", (task["id"],)).fetchone()
                if (not latest or latest["id"] != frozen.get("launch_id") or latest["status"] != "completed"
                        or latest["action"] not in {"launch", "rollback"} or state.get("service_candidate") != candidate["id"]):
                    raise ValueError("Original service generation changed before replica operation")
                original = json.loads(latest["data"]).get("result", {}).get("identity", {})
                if any(original.get(key) != frozen.get(key) for key in ("container_id", "started_at")):
                    raise ValueError("Original launch receipt differs")
                if action == "stop" and db.execute(
                    "SELECT 1 FROM serving_requests WHERE service_id=? AND task_id=? AND status='running'",
                    (service_id, task["id"])
                ).fetchone():
                    return
                if action == "stop":
                    data["serving_generation"] = {key: frozen[key] for key in ("container_id", "started_at")}
            phase = {"launch": "launching", "test": "testing", "stop": "stopping"}[action]
            db.execute("INSERT INTO operations VALUES(?,?,?,?,?)",
                       (job_id, task["id"], action, "submitted", json.dumps(data)))
            db.execute("UPDATE tasks SET state=json_set(state,'$.active_job',?) WHERE id=?", (job_id, task["id"]))
            db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                       (task["id"], "job_submitted", json.dumps({**data, "id": job_id, "action": action}), now()))
            db.execute("UPDATE serving_members SET phase=?,job_id=?,reason=NULL,"
                       "activated=CASE WHEN ?='launch' THEN ? ELSE activated END WHERE service_id=? AND task_id=?",
                       (phase, job_id, action, data["submitted_epoch"], service_id, task["id"]))
        self.infra.start_worker(task, job_id)
