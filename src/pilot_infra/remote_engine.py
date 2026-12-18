"""Remote lifecycle with local independent protocol tests through a scoped tunnel."""

import base64
import contextlib
import os
import re
import select
import socketserver
import threading
import time
import uuid
from pathlib import Path

from .asset_service import AssetService
from .engine import SGLangEngine, VLLMEngine
from .fleet_worker import (
    checked_page_size,
    layout_observer_available,
    musa_allocator_profile,
    node_engine_command,
    uses_mla_pcp,
)
from .resource_registry import ResourceRegistry
from .store import digest


def node_operation_id(host_job, action):
    return uuid.uuid5(uuid.NAMESPACE_URL, "pilot:" + host_job + ":" + action).hex


def timing_origin(root, transport):
    try:
        if os.name == "nt":
            import winreg

            with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"SOFTWARE\Microsoft\Cryptography") as key:
                identity = winreg.QueryValueEx(key, "MachineGuid")[0]
        else:
            identity = Path("/etc/machine-id").read_text(encoding="ascii").strip()
        machine = uuid.UUID(identity)
    except (AttributeError, OSError, ValueError):
        return None
    if not machine.int or transport not in {"local", "ssh", "ssh_chain", "existing_tunnel"}:
        return None
    return {"method": "host_perf_counter_httpx_sse_v1", "client_sha256": digest([str(machine), str(Path(root).resolve())]),
            "transport": transport}


def startup_observation(sample):
    if not isinstance(sample, dict) or type(sample.get("observed_at")) not in (int, float) or not 0 < sample["observed_at"] < 1e12:
        return None
    counters = sample.get("counters")
    if not isinstance(counters, dict):
        return None
    result = {}
    for key in ("pids.current", "pids.max", "pids.peak", "pids.events", "pids.events.local", "memory.events", "memory.events.local"):
        value = counters.get(key)
        if value is not None:
            if ".events" in key:
                if not isinstance(value, dict):
                    return None
                fields = ("max",) if key.startswith("pids.") else ("low", "high", "max", "oom", "oom_kill", "oom_group_kill", "sock_throttled")
                events = {name: value[name] for name in fields if name in value}
                if any(type(count) is not int or not 0 <= count < 10**20 for count in events.values()):
                    return None
                value = events or None
            elif not (type(value) is int and 0 <= value < 10**20 or key == "pids.max" and value == "max"):
                return None
        result[key] = value
    if any(value is not None for value in result.values()):
        return {"observed_at": sample["observed_at"], "counters": result}


def cgroup_window(archive, labels, boot):
    if not isinstance(archive, dict) or not boot or archive.get("boot_id") != boot or archive.get("labels") != labels:
        return None
    binding = archive.get("binding")
    if not isinstance(binding, dict):
        return None
    container = binding.get("container_id")
    started = binding.get("started_at")
    path = binding.get("path")
    if (not isinstance(container, str) or not re.fullmatch(r"[0-9a-f]{64}", container)
            or not isinstance(started, str) or not 1 <= len(started) <= 128
            or not isinstance(path, str) or not path.startswith("/") or len(path) > 4096 or "\\" in path
            or any(part in {"", ".", ".."} for part in path[1:].split("/"))
            or path.rsplit("/", 1)[-1] not in {container, f"docker-{container}.scope"}
            or not all(type(binding.get(k)) is int and minimum <= binding[k] < 10**20
                       for k, minimum in (("init_pid", 1), ("init_start_ticks", 0), ("device", 0), ("inode", 1)))):
        return None
    count = archive.get("sample_count")
    first, latest = (startup_observation(archive.get(k)) for k in ("first", "latest"))
    if (type(count) is not int or not 1 <= count < 10**20 or not first or not latest
            or latest["observed_at"] < first["observed_at"] or count == 1 and first != latest):
        return None
    return {"sample_count": count, "first": first, "latest": latest}


def launch_cgroup_receipt(row, operation, request, root):
    archive = row.get("startup_cgroup_v2")
    if not isinstance(root, str) or not root:
        return None
    labels = {"pilot.node.root": digest(root), "pilot.infra.task": request["task_id"],
              "pilot.infra.candidate": request["candidate"]["digest"], "pilot.infra.launch": operation}
    recorded = row.get("request")
    if (not isinstance(recorded, dict) or row.get("request_digest") != digest(recorded)
            or not same_node_request(row, request) or request.get("action") != "launch" or row.get("operation_id") != operation
            or row.get("status") not in {"completed", "failed", "cancelled", "unknown"} or row.get("boot_id") != request.get("boot_id")):
        return None
    window = cgroup_window(archive, labels, request.get("boot_id"))
    if not window:
        return None
    if row["status"] == "completed":
        result = row.get("result")
        identity = result.get("identity") if isinstance(result, dict) else None
        binding = archive["binding"]
        if (not isinstance(identity, dict) or identity.get("passed") is not True or identity.get("container_id") != binding["container_id"]
                or identity.get("started_at") != binding["started_at"]
                or identity.get("launch_operation") != operation or identity.get("config_digest") != request["candidate"]["digest"]
                or identity.get("machine_identity") != request.get("machine_identity") or identity.get("boot_id") != request["boot_id"]):
            return None
    return {"node_operation_id": operation, "node_request_sha256": row.get("original_request_sha256", row["request_digest"]), **window}


def same_node_request(row, request):
    archived = row.get("request")
    if "original_request_sha256" not in row:
        return archived == request
    artifact = request.get("operator_artifact")
    return (isinstance(artifact, dict) and "source" in artifact and row["original_request_sha256"] == digest(request)
            and archived == {**request, "operator_artifact": {k: v for k, v in artifact.items() if k != "source"}}
            and digest(archived) == row.get("request_digest"))


class RemoteEngine(SGLangEngine):
    def __init__(self, registry, task, candidate):
        super().__init__(registry, task, candidate)
        self.assets = AssetService(registry.root)
        self.startup_cgroup_v2 = None
        self.server = ResourceRegistry(registry.root).get(task["plan"]["machine_id"])
        self.executor = self.assets.executor(self.server["id"], cleanup=task.get("_cleanup", False))
        if self.image.get("image_store_sha256") != (self.executor.get("image_store") or {}).get("sha256"):
            raise ValueError("Registered deployment image belongs to another image store")
        if task.get("_cleanup"):
            self.server = self.executor["server_snapshot"]
        self.tunnel = None
        self.local_endpoint = None
        self.stack = contextlib.ExitStack()

    def call(self, action, payload):
        return self.assets.transport.call(self.server, self.executor, action, payload)

    def supports_bound_stop(self, probe):
        from .fleet_transport import worker_current

        if not worker_current(self.executor):
            # Existing older workers remain usable for cleanup; they cannot
            # enforce the new launch binding until reconfigured while idle.
            return False
        if probe.get("worker_sha256") != self.executor.get("probe", {}).get("worker_sha256"):
            raise ValueError("节点执行器身份变化，不能清理原服务")
        return True

    def operation(self, action, cancelled=lambda: False, extra=None):
        if action == "launch":
            self.startup_cgroup_v2 = None
            self._launch_request = None
        probe = self.call("probe", {})
        self.check_baseline_executor(probe)
        if (action == "launch" and self.candidate.get("serving", {}).get("speculative_algorithm")
                and (type(probe.get("sglang_ngram")) is not int or probe["sglang_ngram"] != 1)):
            raise ValueError("Node executor lacks the SGLang NGRAM launch recipe")
        if action == "launch" and any(self.candidate.get("serving", {}).get(key) is not None for key in
                ("max_running_requests", "chunked_prefill_size", "disable_radix_cache")) and probe.get("sglang_scheduler") != 1:
            raise ValueError("Node executor lacks the requested SGLang scheduler recipe")
        if (action in {"launch", "calibrate"} and self.candidate.get("runtime_packages_sha256")
                and probe.get("fixed_runtime_packages") != 1):
            raise ValueError("节点执行器不能挂载此候选绑定的运行依赖")
        if action == "stop":
            if self.supports_bound_stop(probe) and (not isinstance(extra, dict) or "expected_launch" not in extra):
                raise ValueError("Stop must identify the original launch")
        if self.executor.get("node_identity") and probe.get("node_identity") != self.executor["node_identity"]:
            raise ValueError("Registered node hardware identity changed")
        # A compensating stop is a different effect from the launch it cleans.
        # Its ID is stable across recovery, without reusing the launch journal.
        original = self.task.get("_operation_id")
        operation = (
            node_operation_id(original, action)
            if original
            else uuid.uuid4().hex
        )
        request = {
            "action": action,
            "task_id": self.task["id"],
            "candidate": self.candidate,
            "gpu_ids": self.task["plan"]["gpu_ids"],
            "model": self.model,
            "image": self.image,
            "recipe": self.image["stack_recipe"],
            "limits": self.limits(),
            "machine_identity": self.executor["machine_identity"],
            "boot_id": probe["boot_id"],
            "deadline": time.time() + 120
            if action == "stop"
            else self.task["state"].get("deadline_epoch", time.time() + 120),
        }
        request.update(extra or {})
        if self.candidate.get("engine_source"):
            frozen = self.candidate["engine_source"]
            request["candidate"] = {**self.candidate, "engine_source": {k: frozen[k] for k in ("profile_digest", "source_digest")}}
            if action == "launch":
                from .remote_operator import launch_artifact

                if (type(probe.get("sglang_operator_module")) is not int or probe["sglang_operator_module"] != 1
                        or not self.task["plan"].get("authorization_id") or not self.task["plan"]["workload"].get("operator_profile")):
                    raise ValueError("Remote operator module needs a source-capable approved SGLang deployment")
                request["operator_artifact"] = launch_artifact(self)
        if action == "launch" and self.task["plan"].get("workload", {}).get("operator_profile"):
            marker = probe.get("sglang_service_profile")
            if self.image.get("engine") != "sglang" or type(marker) is not int or marker != 1 or not self.task["plan"].get("authorization_id"):
                raise ValueError("Remote service profile was not approved or supported")
            request["profile_grant_id"] = self.task["plan"]["authorization_id"]
        if action == "launch" and self.task.get("_trial_devices"):
            reviewed = self.task["_trial_devices"]
            if probe["boot_id"] != reviewed["boot_id"]:
                raise ValueError("Calibrated trial node restarted before launch")
            request["trial_devices"] = reviewed
        if action == "launch" and uses_mla_pcp(self.image, self.candidate.get("serving", {})):
            reviewed = self.task.get("_mla_pcp_placement")
            if not reviewed or reviewed["machine_fingerprint"] != self.executor["machine_identity"] or not self.task["plan"].get("authorization_id"):
                raise ValueError("MLA PCP launch requires the reviewed GPU placement on this node")
            request["reviewed_mla_pcp_placement"] = reviewed
            request["mla_pcp_grant_id"] = self.task["plan"]["authorization_id"]
            request["mla_pcp_min_instance_mib"] = self.task["_mla_pcp_min_instance_mib"]
        if action in {"launch", "calibrate"}:
            if action == "launch" and self.image.get("engine") == "vllm" and self.image.get("platform") == "cuda":
                request["vllm_uuid_compat"] = Path(__file__).with_name("vllm_compat.py").read_text(encoding="utf-8")
            mode = self.candidate.get("serving", {}).get("weight_load_mode")
            if mode != self.task["plan"].get("serving", {}).get("weight_load_mode"):
                raise ValueError("Weight loading mode differs from the reviewed task")
            if mode is not None:
                if mode != "sequential" or self.image.get("engine") != "sglang" or probe.get("sglang_sequential_weight_load") != 1:
                    raise ValueError("Node executor lacks the reviewed SGLang weight loader")
                request["reviewed_weight_load_mode"] = mode
            layout = self.task["plan"].get("serving", {}).get("parallel")
            if self.candidate.get("serving", {}).get("parallel") != layout:
                raise ValueError("Candidate parallel layout differs from reviewed deployment")
            if layout is not None:
                request["reviewed_parallel"] = layout
            budget = self.candidate.get("serving", {}).get("prefill_token_budget")
            if budget != self.task["plan"].get("serving", {}).get("prefill_token_budget"):
                raise ValueError("Prefill token budget differs from reviewed deployment")
            if budget is not None:
                if type(probe.get("vllm_prefill_budget")) is not int or probe["vllm_prefill_budget"] != 1:
                    raise ValueError("Node executor lacks the reviewed vLLM prefill budget recipe")
                request["reviewed_prefill_token_budget"] = budget
            if layout_observer_available(self.image, self.candidate.get("serving", {})):
                from .parallel_measurement import observer_source

                request["layout_observer"] = observer_source(self.candidate["serving"])
            planned = self.task["plan"].get("serving", {}).get("page_size")
            size = checked_page_size(self.candidate.get("serving", {}), planned, self.image.get("engine", "sglang"))
            if size is not None:
                request["reviewed_page_size"] = size
            if request["limits"].get("pid_limit") is not None:
                request["pid_limit_grant_id"] = self.task["plan"]["authorization_id"]
                if self.task.get("_deployment_pid_binding"):
                    request["deployment_pid_binding"] = self.task["_deployment_pid_binding"]
        if action in {"launch", "calibrate"} and self.executor.get("cuda_runtime"):
            request["cuda_runtime"] = self.executor["cuda_runtime"]
        previous = self.call("lookup", {"operation_id": operation})
        if previous:
            request.update({k: previous["request"][k] for k in ("deadline", "boot_id") if k in previous["request"]})
            if action == "calibrate":
                original_schema = previous["request"].get("calibration_schema")
                if (request.get("calibration_schema") in {4, 5, 6} and original_schema == 3
                        or request.get("calibration_schema") == 6 and original_schema == 4):
                    request["calibration_schema"] = original_schema
                    request.pop("allocator_profile", None)
            if not same_node_request(previous, request):
                raise ValueError("Original remote operation has different effects")
        if action == "launch":
            self._launch_request = request
        if not previous and action in {"launch", "calibrate"}:
            from .fleet_transport import worker_current

            if not worker_current(self.executor):
                raise ValueError("节点执行器版本需更新；先在空闲状态重新核验并准备")
        if action == "calibrate":
            from .calibration_evidence import calibration_scope

            binding = {"scope": calibration_scope(self.executor, probe), "operation_id": operation,
                       "request_sha256": digest(request), "task_id": self.task["id"], "candidate_digest": self.candidate["digest"]}
            self.task["_bind_calibration"](binding)
        if not previous:
            self.call("submit", {"operation_id": operation, "request": request})
        cancel_sent = False
        while True:
            row = self.call("status", {"operation_id": operation})
            if action == "launch" and row["status"] not in {"submitted", "running"}:
                self.startup_cgroup_v2 = launch_cgroup_receipt(row, operation, self._launch_request, self.executor.get("root"))
            if row["status"] == "completed":
                if action == "calibrate":
                    from .calibration_evidence import checked_calibration

                    return checked_calibration(row, binding)
                return row["result"]
            if row["status"] not in {"submitted", "running"}:
                raise ValueError(
                    row.get("error", "Original node operation requires reconciliation")
                )
            if action != "stop" and not cancel_sent and cancelled():
                self.call("cancel", {"operation_id": operation})
                cancel_sent = True
            time.sleep(0.3)

    def check_adapter(self, source):
        result = self.operation("adapter_check", extra={"adapter_source": base64.b64encode(source).decode()})
        if result.get("source_sha256") != self.candidate["source_sha256"] or result.get("image") != self.image["digest"]:
            raise ValueError("Remote adapter receipt differs from frozen candidate")
        from .fleet_worker import validate_adapter_options

        return validate_adapter_options(result["options"])

    def launch(self, cancelled=lambda: False):
        if not self.registered_identity():
            raise ValueError("Frozen remote assets changed")
        result = self.operation("launch", cancelled)
        if not self.operator_mount_matches(result.get("identity", {})):
            raise ValueError("Remote launch returned a different operator module")
        if not self.page_size_matches(result.get("identity", {})):
            raise ValueError("Remote launch returned a different effective page_size")
        if not self.pid_limit_matches(result.get("identity", {})):
            raise ValueError("Remote launch returned a different effective pid_limit")
        return result

    def operator_mount_matches(self, value):
        if not self.candidate.get("engine_source"):
            return "operator_mount" not in value and "operator_mount" not in (value.get("checks") or {})
        from .remote_operator import mount_matches

        return (value.get("passed") is True and bool(value.get("launch_operation"))
                and mount_matches(self.task, self.candidate, value, self.artifact()))

    def calibrate(self, cancelled, *, gpu_uuids, min_free_mib, gpu_total_mib=None):
        if (self.task["plan"]["kind"] != "capacity_calibration" or not self.registered_identity()
                or self.image.get("backend") != "docker" or self.image.get("engine") != "sglang"):
            raise ValueError("Calibration requires the reviewed SGLang Docker assets")
        load = self.task["plan"]["workload"]
        inputs, concurrency = load["input_lengths"], load["concurrency"]
        if len(inputs) != 1 or len(concurrency) != 1 or load["requests_per_case"] != concurrency[0] or load["timeout_seconds"] != 90:
            raise ValueError("Calibration requires one reviewed request batch")
        request = {"gpu_uuids": gpu_uuids, "min_free_mib": min_free_mib,
                   "workload": {"input_tokens": inputs[0], "concurrency": concurrency[0], "output_tokens": load["max_new_tokens"]}}
        if gpu_total_mib is not None:
            versions = (self.image.get("environment") or {}).get("packages") or {}
            inspect_allocator = self.image.get("stack_recipe", {}).get("platform") == "cuda" and versions.get("sglang") == "0.5.17"
            request.update(gpu_total_mib=gpu_total_mib, calibration_schema=6 if inspect_allocator else 3)
            if self.image.get("stack_recipe", {}).get("platform") == "musa" and (profile := musa_allocator_profile(versions)):
                request.update(calibration_schema=5, allocator_profile=profile)
        return self.operation("calibrate", cancelled, request)

    def verify_identity(self, ready=True):
        try:
            value = self.call("identity", {"task_id": self.task["id"]})
            if value.get("passed"):
                reviewed_cpus = self.limits().get("cpu_ids")
                observed_cpus = value.get("effective_cpu_ids")
                observed_jobs = value.get("jit_compile_jobs")
                value["passed"] = bool(
                    value["config_digest"] == self.candidate["digest"]
                    and value["image"] == self.image["digest"]
                    and value.get("image_store_sha256") == self.image.get("image_store_sha256")
                    and value["model_manifest"] == self.model["manifest_digest"]
                    and (observed_jobs is None or type(observed_jobs) is int)
                    and observed_jobs == self.candidate.get("serving", {}).get("jit_compile_jobs")
                    and self.page_size_matches(value)
                    and self.operator_mount_matches(value)
                    and self.pid_limit_matches(value)
                    and observed_cpus == reviewed_cpus
                    and (reviewed_cpus is None or isinstance(observed_cpus, list) and all(type(i) is int for i in observed_cpus)
                         and (value.get("checks") or {}).get("cpu_set") is True)
                    and self.registered_identity()
                )
                if ready:
                    value["passed"] = bool(
                        value["passed"]
                        and self.call("manifest", {"path": self.model["path"]})["digest"]
                        == self.model["manifest_digest"]
                    )
            return value
        except (ValueError, OSError, RuntimeError):
            return {"passed": False, "error": "Remote identity cannot be verified"}

    def live_acceptance(self, accepted):
        if not self.page_size_matches(accepted) or not self.pid_limit_matches(accepted):
            return False
        value = self.verify_identity()
        return value.get("passed") and value == accepted

    def endpoint(self):
        if self.local_endpoint:
            return self.local_endpoint
        if self.tunnel:
            return "http://127.0.0.1:" + str(self.tunnel.server_address[1])
        value = self.verify_identity(ready=False)
        if not value.get("passed"):
            raise ValueError("Remote container identity unavailable")
        if self.server["connection"]["transport"] == "local":
            self.local_endpoint = "http://" + value["address"] + ":" + str(value["port"])
            return self.local_endpoint
        if self.tunnel is None:
            transport = self.stack.enter_context(
                self.assets.transport.transport.connect(self.server)
            )
            remote_port = value["port"]
            remote_address = value["address"]

            class Handler(socketserver.BaseRequestHandler):
                def handle(handler):
                    channel = transport.open_channel(
                        "direct-tcpip",
                        (remote_address, remote_port),
                        handler.request.getpeername(),
                        timeout=10,
                    )
                    try:
                        while True:
                            ready, _, _ = select.select([handler.request, channel], [], [], 15)
                            if not ready:
                                continue
                            for source in ready:
                                data = source.recv(65536)
                                if not data:
                                    return
                                (channel if source is handler.request else handler.request).sendall(
                                    data
                                )
                    finally:
                        channel.close()

            class Tunnel(socketserver.ThreadingTCPServer):
                daemon_threads = True
                allow_reuse_address = False

            self.tunnel = Tunnel(("127.0.0.1", 0), Handler)
            threading.Thread(target=self.tunnel.serve_forever, daemon=True).start()
        return "http://127.0.0.1:" + str(self.tunnel.server_address[1])

    def check_baseline_executor(self, probe):
        from .calibration_evidence import calibration_scope
        from .deployment_advice import calibration_binding

        expected = self.task.get("_baseline_executor_binding")
        if expected:
            if calibration_binding(self.executor) != expected:
                raise ValueError("基线所在节点或执行器登记已变化。")
            try:
                calibration_scope(self.executor, probe)
            except ValueError:
                raise ValueError("基线所在节点或执行器登记已变化。") from None

    def stop(self):
        probe = self.call("probe", {})
        self.check_baseline_executor(probe)
        self.supports_bound_stop(probe)
        value = self.call("identity", {"task_id": self.task["id"]})
        original = value.get("launch_operation") or value.get("receipt", {}).get("labels", {}).get(
            "pilot.infra.launch"
        )
        if original:
            self.call("cancel", {"operation_id": original})
        return self.operation("stop", extra={"expected_launch": original or ""})

    def recover_reviewed_launch(self):
        original = node_operation_id(self.task["_operation_id"], "launch")
        if not self.task.get("_baseline_executor_binding"):
            raise ValueError("原节点执行器无法按启动代次回收此基线。")
        self.check_baseline_executor(self.call("probe", {}))
        row = self.call("lookup", {"operation_id": original})
        if row:
            scope = row.get("request") or {}
            if (scope.get("task_id") != self.task["id"] or scope.get("action") != "launch"
                    or (scope.get("candidate") or {}).get("digest") != self.candidate["digest"]):
                raise ValueError("此基线恢复操作必须与原启动作业一致。")
            self.call("cancel", {"operation_id": original})
        elif time.time() < self.task["_execution_deadline_epoch"]:
            raise ValueError("节点尚无原启动记录，请在原租期结束后再次核对。")
        return self.operation("stop", extra={"expected_launch": original})

    def logs(self):
        return self.call("logs", {"task_id": self.task["id"]})["text"]

    def service_exit(self, launch):
        request = {"task_id": self.task["id"], "launch_operation": launch, "candidate_digest": self.candidate["digest"]}
        response = self.call("service_exit", request)
        receipt = response.get("receipt") if isinstance(response, dict) else None
        if (isinstance(receipt, dict) and receipt.get("machine_identity") == self.executor["machine_identity"]
                and receipt.get("boot_id") == (getattr(self, "_launch_request", None) or self.executor["probe"]).get("boot_id")):
            return receipt
        return None

    def layout_trace(self, nonce, identity):
        return self.call("layout_trace", {"task_id": self.task["id"], "candidate_digest": self.candidate["digest"],
                                         "container_id": identity["container_id"], "request_id": nonce})

    def failure_logs(self, action):
        host_job, task_id = self.task.get("_operation_id"), self.task["id"]
        candidate_digest = self.candidate.get("digest")
        if (action not in {"launch", "rollback", "stop"}
                or not all(isinstance(i, str) and re.fullmatch("[0-9a-f]{32}", i) for i in (host_job, task_id))
                or not isinstance(candidate_digest, str) or not re.fullmatch("[0-9a-f]{64}", candidate_digest)):
            raise ValueError("Original failure log identity is incomplete")
        action = "launch" if action == "rollback" else action
        operation = node_operation_id(host_job, action)
        try:
            row = self.call("lookup", {"operation_id": operation})
        except ValueError as error:
            if str(error) not in {"Unsupported node request", "Invalid node protocol action"}:
                raise
            row = None
        expected_launch = operation if action == "launch" else None
        if row is not None:
            request = row.get("request") if isinstance(row, dict) else None
            if (not isinstance(request, dict) or row.get("operation_id") != operation or request.get("action") != action
                    or request.get("task_id") != task_id or not isinstance(request.get("candidate"), dict)
                    or request["candidate"].get("digest") != candidate_digest
                    or request["candidate"].get("id") != self.candidate.get("id")
                    or "request_digest" in row and row["request_digest"] != digest(request)):
                raise ValueError("Failure journal belongs to a different operation")
            if action == "stop":
                expected_launch = request.get("expected_launch")
            elif getattr(self, "_launch_request", None) and self.startup_cgroup_v2 is None:
                self.startup_cgroup_v2 = launch_cgroup_receipt(row, operation, self._launch_request, self.executor.get("root"))
            archived = row.get("engine_log")
            if archived is not None and not isinstance(archived, str):
                raise ValueError("Invalid archived failure log")
            if archived:
                if row.get("status") not in {"failed", "cancelled", "unknown"}:
                    raise ValueError("Invalid archived failure log")
                return archived[-20000:]
        if not isinstance(expected_launch, str) or not re.fullmatch("[0-9a-f]{32}", expected_launch):
            return None

        def instance():
            live = self.call("identity", {"task_id": task_id})
            if (live.get("launch_operation") == expected_launch and live.get("config_digest") == candidate_digest
                    and all((live.get("checks") or {}).get(k) is True for k in ("labels", "container", "node"))
                    and isinstance(live.get("container_id"), str) and re.fullmatch("[0-9a-f]{64}", live["container_id"])
                    and isinstance(live.get("started_at"), str) and live["started_at"]):
                return live["container_id"], live["started_at"]

        before = instance()
        if not before:
            return None
        text = self.logs()
        if not isinstance(text, str) or instance() != before:
            raise ValueError("Original container changed during log recovery")
        return text[-20000:]

    def performance_payload(self, length, workload):
        if self.image["engine"] == "vllm":
            return VLLMEngine.performance_payload(self, length, workload)
        return super().performance_payload(length, workload)

    def close(self):
        self.local_endpoint = None
        if self.tunnel:
            self.tunnel.shutdown()
            self.tunnel.server_close()
            self.tunnel = None
        self.stack.close()

    def test(self, adapter, cancelled=lambda: False, plan=None):
        self.endpoint()
        result = super().test(adapter, cancelled, plan)
        origin = timing_origin(self.registry.root, self.server["connection"]["transport"])
        if origin and (result.get("identity") or {}).get("checks", {}).get("command") is True:
            command = node_engine_command({"recipe": self.image["stack_recipe"], "image": self.image, "model": self.model,
                                           "candidate": self.candidate, "gpu_ids": self.task["plan"]["gpu_ids"]}, None,
                                          self.candidate["serving"].get("page_size"))
            result["measurement_origin"] = {**origin, "dtype": command[command.index("--dtype") + 1]}
        result["limits"].append("Client timings include the request path over " + self.server["connection"]["transport"])
        return result
