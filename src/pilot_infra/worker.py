"""Bounded domain Job runner; never invokes an LLM or writes Session history."""

import hashlib
import json
import os
import subprocess
import sys
import time
from contextlib import suppress

from pilot_core.docker import docker
from repopilot.storage import atomic_json, atomic_temp_path, replace_with_retry

from .benchmark import observed_request_counts, quality_summary
from .engine import machine_probe
from .fleet_worker import ADAPTER_RUNNER, validate_adapter_options
from .process_engine import engine_for
from .resource_service import observed_pcp_placement
from .service import InfraService
from .service_profile import ProfileRecoveryRequired, record_profiler_diagnostic
from .stack_catalog import check_selected_devices


def compact(result):
    if not isinstance(result, dict):
        return result
    value = dict(result)
    value.pop("measurement_evidence", None)
    value.pop("speculative_probe", None)
    if "artifact" in value:
        value["artifact"] = {k: v for k, v in value["artifact"].items() if k != "runtime_files"}
    if "quality" in value:
        value["quality"] = quality_summary(value)
    if "cases" in value:
        value["cases"] = [
            {k: v for k, v in c.items() if k not in {"rows", "warmup"}} for c in value["cases"]
        ]
    if "operator_profile" in value:
        value["operator_profile"] = {k: v for k, v in value["operator_profile"].items() if k not in {"sample", "traces"}}
    if value.get("parallel_measurement"):
        report = value["parallel_measurement"]
        value["parallel_measurement"] = {k: v for k, v in report.items() if k not in {"raw", "sample", "proposal_template"}}
        if request_id := (report.get("sample") or {}).get("client_request_id"):
            value["parallel_measurement"]["request_id"] = request_id
    return value


def adapter_options(service, owner, candidate):
    path = service.store.path(owner["id"], f"candidates/{candidate['id']}/adapter.py")
    source = path.read_bytes()
    if len(source) > 65536 or hashlib.sha256(source).hexdigest() != candidate["source_sha256"]:
        raise ValueError("Candidate source changed after freeze")
    assets = service.assets.read()
    machine = next((m for m in assets["machines"] if m["id"] == owner["plan"]["machine_id"]), None)
    if machine and machine.get("transport", "local") != "local":
        from .remote_engine import RemoteEngine

        remote = RemoteEngine(service.assets, owner, candidate)
        try:
            return remote.check_adapter(source)
        finally:
            remote.close()
    image = assets.get("adapter_image")
    if not image or not image.startswith("sha256:"):
        raise ValueError("Pinned CPU adapter sandbox image missing")
    result = docker(
        [
            "run",
            "--rm",
            "--network",
            "none",
            "--read-only",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "--memory",
            "256m",
            "--cpus",
            "1",
            "--pids-limit",
            "32",
            "--user",
            "65534:65534",
            "--tmpfs",
            "/tmp:size=8m",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-v",
            str(path.parent) + ":/source:ro",
            image,
            "python",
            "-I",
            "-c",
            ADAPTER_RUNNER,
        ],
        timeout=20,
    )
    if len(result.stdout) > 16000:
        raise ValueError("Adapter output exceeded budget")
    # Revalidate output outside the untrusted sandbox. A module could bypass
    # sandbox-side asserts or print its own JSON; trusted client stays bounded.
    options = json.loads(result.stdout)
    return validate_adapter_options(options)


def save_engine_log(directory, engine, failure_action=None, *, final=False):
    path = directory / "engine.log"
    if engine is None or path.is_file():
        return
    try:
        archived = getattr(engine, "failure_logs", None)
        text = (archived(failure_action) if callable(archived) and failure_action in {"launch", "rollback", "stop"}
                else engine.logs())
    except Exception:
        text = None
    if not isinstance(text, str) or failure_action and not text:
        if not final:
            return
        text = "Original engine log unavailable"
    temporary = atomic_temp_path(path)
    with suppress(OSError, UnicodeError):
        try:
            temporary.write_bytes(text.encode("utf-8"))
            replace_with_retry(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


class CalibrationConnectionError(RuntimeError):
    def __init__(self, job_id, action, error):
        reason = "timeout" if isinstance(error, (TimeoutError, subprocess.TimeoutExpired)) else "connection_lost"
        self.check = {"job_id": job_id, "action": action, "reason": reason, "checked_at": time.time()}
        super().__init__("原校准节点连接检查超时" if reason == "timeout" else "原校准节点连接中断")


def calibration_outcome(service, task, job):
    from .asset_service import AssetService
    from .calibration_evidence import (
        calibration_scope,
        checked_calibration,
        checked_calibration_request,
        failure_log_summary,
        read_failure_archive,
    )
    from .remote_engine import node_operation_id
    from .store import digest

    binding = job["data"].get("calibration_binding")
    failed = {"passed": False, "capacity_verified": False, "cleanup_confirmed": True, "failure_layer": "calibration",
              "failure_log": {"status": "unavailable"}}
    if not binding:
        return "failed", {**failed, "error": "Calibration ended before node dispatch"}
    op = node_operation_id(job["id"], "calibrate")
    candidate = next(c for c in task["state"]["candidates"] if c["id"] == job["data"]["candidate_id"])
    if (binding["operation_id"] != op or binding["task_id"] != task["id"]
            or binding["candidate_digest"] != candidate["digest"] or job["task_id"] != task["id"]):
        raise ValueError("Original calibration binding changed")
    assets = AssetService(service.store.root)
    executor = assets.executor(task["plan"]["machine_id"], cleanup=True)
    server = executor["server_snapshot"]

    def original(action, payload):
        try:
            return assets.transport.call(server, executor, action, payload)
        except (TimeoutError, subprocess.TimeoutExpired, ConnectionError) as exc:
            raise CalibrationConnectionError(job["id"], action, exc) from exc

    probe = original("probe", {})
    current = calibration_scope(executor, probe, recovering=True)
    if binding["scope"] != {**current, "boot_id": binding["scope"]["boot_id"]}:
        raise ValueError("Original calibration executor unavailable")
    target = {"operation_id": op, "request_sha256": binding["request_sha256"]}
    row = original("recover_calibration", target)
    if row.get("operation_id") != op or row.get("request_digest") != binding["request_sha256"]:
        raise ValueError("Calibration recovery receipt changed")
    if row["status"] == "completed":
        return "completed", checked_calibration(row, binding)
    if (row.get("cleanup_confirmed") is not True or row["status"] not in {"absent", "cancelled", "failed"}
            or row["status"] != "absent" and digest(row.get("request")) != binding["request_sha256"]):
        raise ValueError("Original calibration cleanup unconfirmed")
    descriptor = row.get("failure_log")
    if (row["status"] != "absent" and isinstance(descriptor, dict) and set(descriptor) == {"status", "sha256"}
            and descriptor["status"] == "captured" and isinstance(descriptor["sha256"], str) and len(descriptor["sha256"]) == 64):
        try:
            checked_calibration_request(row, binding)
            recovered = assets.transport.call(server, executor, "recover_calibration", {**target, "include_failure_log": True})
            if (any(recovered[k] != row[k] for k in ("operation_id", "status", "request_digest", "failure_log"))
                    or row.get("boot_id") != binding["scope"]["boot_id"] or recovered.get("boot_id") != row["boot_id"]
                    or recovered.get("cleanup_confirmed") is not True or digest(recovered["request"]) != binding["request_sha256"]):
                raise ValueError("Calibration diagnostic receipt changed")
            archive = recovered["failure_archive"]
            summary = failure_log_summary(archive, binding, descriptor["sha256"])
            path = service.store.path(task["id"], f"jobs/{job['id']}/calibration-failure.json")
            if path.exists():
                if read_failure_archive(path) != archive:
                    raise ValueError("Local calibration diagnostic differs from the original")
            else:
                atomic_json(path, archive, private=True)
            failed["failure_log"] = summary
        except Exception:
            pass
    status = "cancelled" if row["status"] == "cancelled" else "failed"
    return status, {**failed, "node_operation_id": op, "node_request_sha256": binding["request_sha256"],
                    "error": "Calibration ended before node dispatch" if row["status"] == "absent" else f"Original calibration node operation {status}"}


def recover_calibration(service, task, job):
    if task["plan"]["kind"] != "capacity_calibration" or job["action"] != "calibrate" or job["task_id"] != task["id"]:
        raise ValueError("Recovery requires the original calibration job")
    try:
        state, result = calibration_outcome(service, task, job)
    except CalibrationConnectionError as exc:
        with service.store.db() as db:
            db.execute("UPDATE tasks SET state=json_set(state,'$.recovery_check',json(?)) WHERE id=? "
                       "AND json_extract(state,'$.active_job')=? AND EXISTS (SELECT 1 FROM operations "
                       "WHERE id=? AND task_id=tasks.id AND status='unknown')",
                       (json.dumps(exc.check), task["id"], job["id"], job["id"]))
        raise
    path = service.store.path(task["id"], f"jobs/{job['id']}/result.json")
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_json(path, result)
    summary = {**compact(result), "evidence_sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    service.store.settle_operation(job["id"], task["id"], task["id"], state, summary, "calibrate", job["data"]["candidate_id"], recovering=True)
    return result


def run(root, operation_id, engine_factory=engine_for, adapter_loader=adapter_options, *, worker_pid=None):
    service = InfraService(root, spawn_jobs=False)
    store = service.store
    job = store.operation(operation_id)
    if job["status"] != "submitted":
        raise ValueError("Worker cannot replay an already claimed operation")
    task = store.get(job["data"]["consumer_task_id"])
    owner = store.get(job["task_id"])
    owner = {**owner, "_operation_id": operation_id,
             "_execution_deadline_epoch": task["state"].get("deadline_epoch")}
    candidate = next(
        c for c in owner["state"]["candidates"] if c["id"] == job["data"]["candidate_id"]
    )
    engine = None
    if worker_pid and (job["action"] == "calibrate" or job["data"].get("owner_baseline_request_id")):
        store.start_operation(operation_id, worker_pid=worker_pid)
    else:
        store.start_operation(operation_id)
    directory = store.path(task["id"], f"jobs/{operation_id}")
    directory.mkdir(parents=True, exist_ok=True)

    authority_lost = False
    owner_launch = job["data"].get("owner_launch_job_id")

    def cancelled():
        nonlocal authority_lost
        current = store.get(task["id"])["state"]
        try:
            grant = service.resources.check_task(store.get(owner["id"]), job["action"], candidate)
            service.resources.check_usage(
                owner, grant or {"limits": service.resources.execution_limits(owner)}, engine
            )
        except ValueError:
            authority_lost = True
            return True
        if owner_launch:
            if (current["status"] != "paused" or current.get("service_candidate") != candidate["id"]
                    or current.get("active_job") != operation_id):
                return True
        elif current["status"] != "running":
            return True
        return time.time() >= current.get("deadline_epoch", 0)

    def bind_calibration(value):
        if cancelled():
            raise InterruptedError("Calibration permission expired before dispatch")
        store.operation(operation_id, "running", calibration_binding=value)

    result, state, failure_layer = None, "failed", "runtime"
    launch_attempted = False
    try:
        grant = service.resources.check_task(owner, job["action"], candidate, consumer_plan=task["plan"])
        engine = engine_factory(
            service.assets,
            {
                **owner,
                "_cleanup": job["action"] == "stop",
                "_resource_limits": service.resources.execution_limits(owner, grant),
                **({"_bind_calibration": bind_calibration} if job["action"] == "calibrate" else {}),
                "_operation_id": operation_id,
                "_baseline_executor_binding": owner["state"].get("baseline_executor_binding"),
                "_execution_deadline_epoch": task["state"].get("deadline_epoch"),
            },
            candidate,
        )
        action = job["action"]
        image = getattr(engine, "image", {})
        driver_check = action in {"launch", "rollback"} and (image.get("stack_recipe") or {}).get("minimum_driver")
        probe_options = {}
        pid_binding = (grant or {}).get("deployment_pid_binding") if action in {"launch", "rollback", "calibrate"} else None
        if pid_binding:
            probe_options["pid_target"] = {"docker_parent": pid_binding["docker_parent"]}
        elif action == "calibrate" and grant and grant.get("pid_limit_failure_task_id"):
            source = service.resources.pid_comparison_source(owner["plan"]["machine_id"], grant["pid_limit_failure_task_id"])
            probe_options["pid_target"] = source["pid_target"]
        probe = (
            service.resources.transport.observe(
                service.resources.registry.get(owner["plan"]["machine_id"]), **probe_options
            )
            if image.get("server_id") or driver_check
            else machine_probe()
        )
        atomic_json(directory / "probe.json", probe)
        if pid_binding:
            from .fleet_worker import deployment_pid_binding

            if deployment_pid_binding(probe.get("pid_headroom"), grant["limits"]["pid_limit"],
                                      (probe.get("identity") or {}).get("machine_fingerprint")) != pid_binding:
                raise ValueError("执行前无法核验宿主机与获批 Docker 父级的 PID 余量")
            engine.task["_deployment_pid_binding"] = pid_binding
        if grant and "mla_pcp_placement" in grant:
            if observed_pcp_placement(probe, owner["plan"]) != grant["mla_pcp_placement"]:
                raise ValueError("MLA PCP 执行前观测的物理 GPU 或算力与审批不符")
            engine.task["_mla_pcp_placement"] = grant["mla_pcp_placement"]
            engine.task["_mla_pcp_min_instance_mib"] = grant["mla_pcp_min_instance_mib"]
        if driver_check:
            check_selected_devices(probe, owner["plan"]["gpu_ids"], image)
        if action == "stop":
            if job["data"].get("serving_generation"):
                observed = engine.verify_identity(ready=False)
                expected = job["data"]["serving_generation"]
                if not observed.get("passed") or any(observed.get(key) != expected[key] for key in ("container_id", "started_at")):
                    raise ValueError("Replica generation changed before stopping")
            engine.stop()
            store.update(owner["id"], service_candidate=None)
            result = {"passed": True, "stopped": candidate["id"]}
        else:
            if cancelled():
                raise InterruptedError("Task stopped before operation")
            if action == "engine_build":
                failure_layer = "engine_build"
                from .engine_source import build_artifact

                service.resources.check_task(owner, "source_write", candidate)
                result = build_artifact(
                    service,
                    {**owner, "_resource_limits": service.resources.execution_limits(owner, grant)},
                    candidate,
                    operation_id,
                    cancelled,
                )
            elif action == "calibrate":
                failure_layer = "calibration"
                minimum = service.resources.check_calibration_capacity(
                    engine.server, owner["plan"], grant["limits"], service.resources.snapshot_assets(owner["plan"]), probe, engine.executor,
                    task_id=owner["id"])
                devices = {gpu["index"]: gpu for gpu in probe["gpus"]}
                selected = [devices[i] for i in owner["plan"]["gpu_ids"]]
                result = engine.calibrate(cancelled, gpu_uuids=[gpu["uuid"] for gpu in selected],
                                          gpu_total_mib=[gpu["total_mib"] for gpu in selected], min_free_mib=minimum)
            elif action in {"launch", "rollback"}:
                failure_layer = "engine" if candidate.get("engine_source") else "runtime"
                if grant and grant.get("calibration"):
                    engine.task["_trial_devices"] = service.resources.trial_launch_devices(owner, grant, probe, engine.executor)
                previous = owner["state"].get("service_candidate")
                launch_attempted = True
                if previous and previous != candidate["id"]:
                    old = next(c for c in owner["state"]["candidates"] if c["id"] == previous)
                    engine_factory(service.assets, owner, old).stop()
                    store.update(owner["id"], service_candidate=None)
                result = engine.launch(cancelled)
                store.update(owner["id"], service_candidate=candidate["id"])
                if action == "rollback":
                    restored_identity = result["identity"]
                    options = adapter_loader(service, owner, candidate)
                    result = engine.test(options, cancelled, task["plan"])
                    result.update(
                        job_id=operation_id,
                        observed_at=time.time(),
                        rollback={"from": previous, "to": candidate["id"], "retested": True},
                        restored_launch_identity=restored_identity,
                    )
            elif action == "adapter_check":
                failure_layer = "adapter"
                result = {
                    "passed": True,
                    "options": adapter_loader(service, owner, candidate),
                    "source_sha256": candidate["source_sha256"],
                }
            elif action == "test":
                if owner["state"].get("service_candidate") != candidate["id"]:
                    raise ValueError("Requested candidate is not the active target service")
                if owner_launch:
                    failure_layer = "identity"
                    expected_identity = store.operation(owner_launch)["data"]["result"]["identity"]
                    if engine.verify_identity() != expected_identity:
                        raise ValueError("Live container differs from the reviewed launch")
                failure_layer = "adapter"
                options = adapter_loader(service, owner, candidate)
                failure_layer = "inference"
                result = engine.test(options, cancelled, task["plan"])
                if owner_launch:
                    if result.get("identity") != expected_identity:
                        failure_layer = "identity"
                        raise ValueError("Test result belongs to a different service instance")
                    result["launch_job_id"] = owner_launch
                result.update(job_id=operation_id, observed_at=time.time())
            else:
                raise ValueError("Unknown bounded worker action")
        if action != "stop" and cancelled():
            raise InterruptedError("Task stopped before result commit")
        state = "completed"
    except ProfileRecoveryRequired as exc:
        state, result = "unknown", {"passed": False, "error": str(exc), "failure_layer": "operator_profile"}
        if exc.diagnostic:
            result["diagnostic"] = exc.diagnostic
        if exc.prior_requests is not None:
            rows = exc.prior_requests
            result["pre_profile_counts"] = observed_request_counts(rows["quality"], rows["cases"])
            result["measurement_evidence"] = rows
        store.update(task["id"], status="paused", error=str(exc))
    except InterruptedError as exc:
        if (job["action"] in {"launch", "rollback"} or authority_lost and job["action"] != "calibrate") and engine is not None:
            save_engine_log(directory, engine, job["action"])
            current = store.get(owner["id"])["state"].get("service_candidate")
            cleanup = engine
            if current and current != candidate["id"]:
                prior = next(c for c in owner["state"]["candidates"] if c["id"] == current)
                cleanup = engine_factory(service.assets, {**owner, "_cleanup": True}, prior)
            try:
                cleanup.stop()
                store.update(owner["id"], service_candidate=None)
            except Exception as failure:
                state, result = (
                    "unknown",
                    {"passed": False, "error": str(exc), "cleanup_error": str(failure)},
                )
                store.update(
                    task["id"], status="paused", error="撤销后的自有进程未结算，需恢复核对。"
                )
        if state != "unknown":
            state, result = "cancelled", {"passed": False, "error": str(exc)}
    except Exception as exc:
        result = {"passed": False, "error": str(exc)[:3000], "failure_layer": failure_layer}
        if job["action"] == "engine_build":
            build = store.operation(operation_id)["data"]
            if build.get("build_container_name"):
                from .container_runtime import stop_owned

                try:
                    stop_owned(
                        build["build_container_name"],
                        build["build_labels"],
                        build.get("build_container_id"),
                    )
                except Exception as cleanup:
                    state = "unknown"
                    result["cleanup_error"] = str(cleanup)[:1000]
                    store.update(
                        task["id"],
                        status="paused",
                        error="构建容器副作用尚未结算；核对原Job后再继续。",
                    )
        if launch_attempted and engine is not None:
            save_engine_log(directory, engine, job["action"])
            try:
                engine.stop()
                store.update(owner["id"], service_candidate=None)
            except Exception as cleanup:
                state = "unknown"
                result["cleanup_error"] = str(cleanup)[:1000]
                store.update(
                    task["id"],
                    status="paused",
                    error="启动失败且副作用尚未结算；核对原 Job 后再继续。",
                )
    finally:
        if job["action"] == "calibrate" and state != "completed":
            try:
                terminal, receipt = calibration_outcome(service, owner, store.operation(operation_id))
                if terminal == "completed":
                    if state != "cancelled" and not cancelled():
                        state, result = terminal, receipt
                    else:
                        state = "cancelled"
                        result = {"passed": False, "capacity_verified": False, "cleanup_confirmed": True,
                                  "node_operation_id": receipt["node_operation_id"], "error": "Calibration cancelled before result commit"}
                else:
                    if not receipt.get("node_operation_id"):
                        receipt["error"] = result.get("error") or receipt["error"]
                    result = receipt
                    if state != "cancelled":
                        state = terminal
            except Exception as cleanup:
                state = "unknown"
                if store.operation(operation_id)["data"].get("calibration_binding"):
                    result = {"passed": False, "failure_layer": "calibration", "error": "Original calibration requires recovery",
                              "cleanup_error": "Original calibration cleanup unconfirmed", "failure_log": {"status": "unavailable"}}
                else:
                    result["cleanup_error"] = str(cleanup)[:1000]
                result.update(capacity_verified=False, cleanup_confirmed=False)
                if isinstance(cleanup, CalibrationConnectionError):
                    result["recovery_check"] = cleanup.check
                store.update(task["id"], status="paused", error="校准容器回收待核对，请恢复原作业。")
        if job["action"] not in {"engine_build", "calibrate"}:
            save_engine_log(directory, engine, job["action"] if state != "completed" else None, final=True)
        if state == "completed" and job["action"] in {"test", "rollback"}:
            record_profiler_diagnostic(directory, result, getattr(engine, "image", None))
        if state in {"failed", "unknown"} and job["action"] in {"launch", "rollback", "engine_build"}:
            from .deployment_comparison import read_artifact
            from .inference_optimization import LOG_LIMIT

            with suppress(OSError, ValueError):
                content = read_artifact(store.path(task["id"], f"jobs/{operation_id}/engine.log"), LOG_LIMIT)
                result["engine_log_sha256"] = hashlib.sha256(content).hexdigest()
        if job["action"] in {"launch", "rollback"} and hasattr(engine, "startup_cgroup_v2"):
            result["startup_cgroup_v2"] = engine.startup_cgroup_v2
        if state != "completed" or job["action"] == "stop":
            from .service_exit import save_service_exit

            save_service_exit(store, job, engine, show_unknown=state != "completed")
        if engine is not None and hasattr(engine, "close"):
            engine.close()
        atomic_json(directory / "result.json", result)
        summary = compact(result)
        summary["evidence_sha256"] = hashlib.sha256(
            (directory / "result.json").read_bytes()
        ).hexdigest()
        measured = store.settle_operation(operation_id, owner["id"], task["id"], state, summary,
                                          job["action"], candidate["id"])
        if measured and getattr(engine, "image", {}).get("server_id") and result.get("passed"):
            from .asset_service import AssetService

            try:
                AssetService(root).record_runtime(owner, candidate, result, summary["evidence_sha256"])
            except ValueError as exc:
                store.event(task["id"], "stack_evidence_index_failed", {"error": str(exc)})
    return result


if __name__ == "__main__":
    run(sys.argv[1], sys.argv[2], worker_pid=os.getpid())
