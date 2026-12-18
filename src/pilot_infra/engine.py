"""Trusted SGLang recipes and independent tests. No agent supplied shell code."""

import concurrent.futures
import hashlib
import json
import subprocess
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit

import httpx

from pilot_core.docker import docker

from . import benchmark
from .fleet_worker import (
    checked_page_size,
    container_pid_limit,
    layout_observer_available,
    observed_layout_command,
    parallel_args,
    parallel_environment,
    pid_budget,
    pid_limit_matches,
    read_effective_page_size,
    scheduler_args,
    sglang_page_size,
    waiting_for_page_size,
)
from .inference_http import RequestGuard, chat_payload
from .inference_http import request as inference_request
from .metrics import allocated_gpu_count, gpu_seconds_per_success, summarize, target_assessment
from .metrics import percentile as percentile
from .store import digest

QUALITY = [
    ("Reply with only the capital letter A.", lambda s: s.strip() == "A"),
    ("Calculate 2+2. Only output the answer.", lambda s: s.strip() in {"4", "2 + 2 = 4", "2+2=4"}),
    (
        "Translate cat to Chinese. Reply with only the Chinese word.",
        lambda s: "猫" in s and len(s.strip()) < 20,
    ),
    ('Return only this JSON object, without markdown: {"ok":true}', lambda s: parse_ok(s)),
]


def parse_ok(text):
    try:
        return json.loads(text.strip()) == {"ok": True}
    except (ValueError, TypeError):
        return False


def model_manifest(path):
    from .fleet_worker import model_file_signature, model_tree_snapshot

    base = Path(path)
    if base.is_symlink() or not base.is_dir():
        raise ValueError("Model directory unavailable")
    base = base.resolve()
    initial = model_tree_snapshot(base)
    files = []
    for p in sorted(base / name for name in initial if name != "."):
        if p.is_symlink() or not p.resolve().is_relative_to(base):
            raise ValueError("Model symlink outside registered asset")
        if p.is_dir():
            continue
        if not p.is_file():
            raise ValueError("Model contains a non-regular file")
        before = p.stat()
        if model_file_signature(before) != initial.get(p.relative_to(base).as_posix()):
            raise ValueError("Model changed while computing its manifest")
        h = hashlib.sha256()
        with p.open("rb") as f:
            for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
                h.update(chunk)
        after = p.stat()
        if model_file_signature(before) != model_file_signature(after):
            raise ValueError("Model changed while computing its manifest")
        files.append({"path": p.relative_to(base).as_posix(), "bytes": after.st_size, "sha256": h.hexdigest()})
    if not any(f["path"].endswith(".safetensors") for f in files):
        raise ValueError("No full model weights in registered model asset")
    if model_tree_snapshot(base) != initial:
        raise ValueError("Model changed while computing its manifest")
    return {"files": files, "digest": digest(files)}


def machine_probe():
    def read(argv):
        try:
            p = subprocess.run(argv, capture_output=True, text=True, timeout=15, check=False)
            return {"exit_code": p.returncode, "stdout": p.stdout[:30000], "stderr": p.stderr[:500]}
        except (OSError, subprocess.TimeoutExpired) as exc:
            return {"exit_code": -1, "stdout": "", "stderr": str(exc)[:500]}

    return {
        "time": time.time(),
        "scope": "whole-machine",
        "gpu": read(
            [
                "nvidia-smi",
                "--query-gpu=index,uuid,name,driver_version,memory.total,memory.free,utilization.gpu",
                "--format=csv,noheader,nounits",
            ]
        ),
        "gpu_processes": read(
            [
                "nvidia-smi",
                "--query-compute-apps=gpu_uuid,pid,process_name,used_gpu_memory",
                "--format=csv,noheader,nounits",
            ]
        ),
        "cpu": read(["lscpu"]),
        "memory": read(["free", "-m"]),
        "disk": read(["df", "-h", "/data"]),
    }


class SGLangEngine:
    def __init__(self, registry, task, candidate):
        self.registry, self.task, self.candidate = registry, task, candidate
        self.machine, self.model, self.image = registry.validate(
            task["plan"], cleanup=task.get("_cleanup", False)
        )
        self.name = f"pilot-infra-{task['id'][:16]}-{candidate['id']}"

    def registered_identity(self):
        from .container_runtime import runtime_digest

        return (
            self.candidate.get("image_digest") == self.image["digest"]
            and self.candidate.get("model_manifest_digest") == self.model["manifest_digest"]
            and self.candidate.get("runtime_digest") == runtime_digest(self.image)
        )

    def command(self):
        s = self.candidate["serving"]
        if s.get("weight_load_mode") != self.task["plan"].get("serving", {}).get("weight_load_mode"):
            raise ValueError("Weight loading mode differs from the reviewed task")
        page = checked_page_size(s, self.task["plan"].get("serving", {}).get("page_size"), "sglang")
        args = [
            "python3",
            "-m",
            "sglang.launch_server",
            "--model-path",
            "/model",
            "--host",
            "0.0.0.0",
            "--port",
            "30000",
            "--dtype",
            "bfloat16",
            *parallel_args(s.get("parallel"), len(self.task["plan"]["gpu_ids"]), "sglang"),
            "--context-length",
            str(s["context_length"]),
            "--mem-fraction-static",
            str(s["mem_fraction_static"]),
            "--attention-backend",
            s["attention_backend"],
            "--served-model-name",
            self.model["id"],
        ]
        if page is not None:
            args.extend(["--page-size", str(page)])
        if s["disable_cuda_graph"]:
            args.append("--disable-cuda-graph")
        return args + scheduler_args(s, "sglang", getattr(self, "image", None))

    def labels(self):
        return {
            "pilot.infra.task": self.task["id"],
            "pilot.infra.candidate": self.candidate["digest"],
        }

    def limits(self):
        limits = self.task.get("_resource_limits", {})
        if limits.get("pid_limit") is not None and not self.task["plan"].get("authorization_id"):
            raise ValueError("Explicit pid_limit requires an ordinary deployment grant")
        return limits

    def paths(self):
        from .store import InfraStore

        base = InfraStore(self.registry.root).path(
            self.task["id"], f"candidates/{self.candidate['id']}"
        )
        state, auth = base / "container-state", base / "container-authorization"
        for path in (state, auth):
            if path.is_symlink():
                raise ValueError("Container state path is symlinked")
            path.mkdir(exist_ok=True)
        return base, state, auth

    def artifact(self):
        from .engine_source import EngineSource
        from .service import InfraService

        return EngineSource(InfraService(self.registry.root, spawn_jobs=False)).admitted(
            self.task, self.candidate
        )

    def layout(self, nonce):
        from .container_runtime import gpu_spec
        from .engine_source import file_sha
        from .fleet_worker import jit_compile_jobs

        base, state, auth = self.paths()
        devices, drivers, env = gpu_spec(self.image, self.task["plan"]["gpu_ids"])
        env.update(parallel_environment(self.candidate["serving"].get("parallel")))
        jobs = jit_compile_jobs(self.candidate["serving"], self.limits().get("cpu_cores", 8))
        if jobs is not None:
            env["MAX_JOBS"] = str(jobs)
        env.update(
            HOME="/state",
            TMPDIR="/tmp",
            HF_HOME="/state/hf",
            HF_HUB_OFFLINE="1",
            TRANSFORMERS_OFFLINE="1",
            TORCHINDUCTOR_CACHE_DIR="/state/inductor",
            TRITON_CACHE_DIR="/state/triton",
            PILOT_GPU_IDS=",".join(map(str, self.task["plan"]["gpu_ids"])),
        )
        mounts = [
            (str(Path(self.model["path"]).resolve()), "/model", True),
            (str(state), "/state", False),
            *drivers,
        ]
        command = self.command()
        if layout_observer_available(self.image, self.candidate["serving"]):
            from .parallel_measurement import observer_source

            command = observed_layout_command(command, self.candidate, self.image, observer_source(self.candidate["serving"]))
        if self.image.get("engine") == "vllm":
            from .fleet_worker import vllm_uuid_command

            command = vllm_uuid_command(command, Path(__file__).with_name("vllm_compat.py").read_text(encoding="utf-8"))
        if (
            self.image.get("engine") == "vllm"
            and self.candidate["serving"]["attention_backend"] == "torch_native"
        ):
            env["VLLM_ATTENTION_BACKEND"] = "TORCH_SDPA"
        elif (
            self.image.get("engine") == "vllm"
            and self.candidate["serving"]["attention_backend"] == "flash_attn"
        ):
            env["VLLM_ATTENTION_BACKEND"] = "FLASH_ATTN"
        if self.candidate.get("engine_source"):
            artifact = self.artifact()
            launcher = Path(__file__).with_name("engine_launch.py")
            admission = launcher.with_name("engine_admission.py")
            expected = {
                "version": artifact["version"],
                "candidate_digest": self.candidate["digest"],
                "source_digest": artifact["source_digest"],
                "wheel_sha256": artifact["wheel_sha256"],
                "launcher_sha256": file_sha(launcher),
                "admission_sha256": file_sha(admission),
                "launch_nonce": nonce,
                "launch_authorization": "/auth/allow.json",
            }
            mounts += [
                (str(base / artifact["runtime"]), "/engine", True),
                (str(launcher), "/pilot/engine_launch.py", True),
                (str(admission), "/pilot/engine_admission.py", True),
                (str(auth), "/auth", True),
            ]
            command = [
                "python3",
                "-s",
                "/pilot/engine_launch.py",
                "/engine",
                "/state/engine-loaded.json",
                json.dumps(expected, sort_keys=True),
                *command[3:],
            ]
        return devices, mounts, command, env

    def network_name(self):
        return "pilot-infra-net-" + self.task["id"][:16]

    def network(self, create=False):
        result = docker(["network", "inspect", self.network_name()], check=False)
        if result.returncode:
            if not create or not any(v in result.stderr for v in ("No such", "not found")):
                raise ValueError("Cannot verify task private network")
            docker(
                [
                    "network",
                    "create",
                    "--internal",
                    "--label",
                    "pilot.infra.task=" + self.task["id"],
                    self.network_name(),
                ]
            )
            return self.network()
        obj = json.loads(result.stdout)[0]
        if (
            not obj["Internal"]
            or (obj.get("Labels") or {}).get("pilot.infra.task") != self.task["id"]
        ):
            raise ValueError("Task network identity differs")
        return obj

    def inspect(self):
        from .container_runtime import inspect

        return inspect(self.name)

    def receipt(self, obj):
        from .store import InfraStore

        path = InfraStore(self.registry.root).path(
            self.task["id"], f"candidates/{self.candidate['id']}/container.json"
        )
        if not path.is_file() or path.is_symlink():
            raise ValueError("Container has no durable task launch receipt")
        receipt = json.loads(path.read_text())
        labels = obj.get("Config", {}).get("Labels") or {}
        if (
            (receipt.get("container_id") and receipt["container_id"] != obj["Id"])
            or not receipt.get("launch_nonce")
            or labels.get("pilot.infra.launch") != receipt["launch_nonce"]
            or receipt.get("candidate_digest") != self.candidate["digest"]
        ):
            raise ValueError("Container launch receipt differs; do not replay")
        return receipt

    def verify_identity(self, ready=True):
        try:
            return self._verify_identity(ready)
        except (ValueError, OSError, KeyError, TypeError, RuntimeError) as error:
            return {"passed": False, "error": str(error)}

    def _verify_identity(self, ready=True, *, initializing=False):
        from .container_runtime import contract_checks
        from .fleet_worker import container_cpu_ids

        obj = self.inspect()
        if not obj:
            return {"passed": False, "error": "Task container absent"}
        receipt = self.receipt(obj)
        nonce = receipt["launch_nonce"]
        devices, mounts, command, env = self.layout(nonce)
        checks = contract_checks(
            obj,
            self.image,
            {**self.labels(), "pilot.infra.launch": nonce},
            self.limits(),
            mounts,
            command,
            env,
            self.network_name(),
            True,
        )
        checks.update(
            frozen_assets=self.registered_identity(),
            running=obj["State"]["Running"],
            private_network=bool(self.network()),
        )
        if self.image.get("gpu_mode", "nvidia") == "nvidia":
            requests = obj["HostConfig"].get("DeviceRequests") or []
            ids = [i for req in requests for i in req.get("DeviceIDs") or []]
            checks["devices"] = (
                sorted(ids)
                == sorted(env.get("PILOT_GPU_UUIDS", env["CUDA_VISIBLE_DEVICES"]).split(","))
                and len(requests) == 1
                and requests[0].get("Count") != -1
                and not obj["HostConfig"].get("Devices")
            )
        else:
            expected = [devices[i + 1].split(":")[0] for i in range(0, len(devices), 2)]
            actual = obj["HostConfig"].get("Devices") or []
            checks["devices"] = (
                sorted(d["PathOnHost"] for d in actual) == sorted(expected)
                and all(
                    d["PathOnHost"] == d["PathInContainer"] and d["CgroupPermissions"] == "rw"
                    for d in actual
                )
                and not obj["HostConfig"].get("DeviceRequests")
            )
        checks["weights"] = (
            model_manifest(self.model["path"])["digest"] == self.model["manifest_digest"]
            if ready
            else True
        )
        result = {
            "passed": False,
            "checks": checks,
            "container_id": obj["Id"],
            "started_at": obj["State"]["StartedAt"],
            "image": obj["Image"],
            "model_manifest": self.model["manifest_digest"],
            "config_digest": self.candidate["digest"],
            "runtime": "docker",
            "engine": self.image.get("engine", "sglang"),
            **({"device_uuid_digest": digest(env["PILOT_GPU_UUIDS"].split(","))} if receipt.get("device_binding_schema") == 1 else {}),
        }
        if self.limits().get("cpu_ids") is not None:
            result["effective_cpu_ids"] = container_cpu_ids(obj)
            checks["cpu_set"] = result["effective_cpu_ids"] == self.limits()["cpu_ids"]
        limit = self.limits().get("pid_limit")
        if limit is not None or "pid_limit" in receipt:
            effective = None
            if (limit is not None and type(receipt.get("pid_limit")) is int and receipt["pid_limit"] == pid_budget(limit)
                    and all(checks.values()) and receipt.get("container_id") == obj["Id"]):
                effective = container_pid_limit(obj, self.inspect)
            result["effective_pid_limit"] = effective
            checks["pid_limit"] = limit is not None and type(effective) is int and effective == pid_budget(limit)
        page = self.candidate["serving"].get("page_size")
        if page is not None and not initializing:
            observed = None
            if all(checks.values()) and receipt.get("container_id") == obj["Id"]:
                endpoint = urlsplit(self.endpoint())
                observed = read_effective_page_size(endpoint.hostname, endpoint.port, obj, self.inspect)
            result["effective_page_size"] = observed
            checks["page_size"] = observed == sglang_page_size(page, self.image.get("engine", "sglang"))
        if ready and self.candidate.get("engine_source"):
            artifact = self.artifact()
            loaded = json.loads((self.paths()[1] / "engine-loaded.json").read_text())
            expected = json.loads(command[5])
            checks["engine_loaded"] = (
                all(loaded.get(k) == v for k, v in expected.items())
                and loaded["module"] == "/engine/sglang/__init__.py"
                and loaded["module_sha256"] == artifact["runtime_files"]["sglang/__init__.py"]
                and loaded["distribution_version"] == artifact["version"]
                and loaded["cuda_visible_devices"] == env["CUDA_VISIBLE_DEVICES"]
                and loaded["gpu_ids"] == env["PILOT_GPU_IDS"]
            )
            result["engine_loaded"] = loaded
            checks["engine_artifact"] = checks["engine_loaded"]
        result["passed"] = all(checks.values())
        return result

    def endpoint(self):
        import ipaddress

        obj = self.inspect()
        if not obj:
            raise ValueError("Container unavailable")
        self.receipt(obj)
        ports = obj["NetworkSettings"]["Ports"].get("30000/tcp") or []
        if ports:
            if len(ports) != 1 or ports[0]["HostIp"] != "127.0.0.1":
                raise ValueError("Endpoint must be localhost-only")
            return "http://127.0.0.1:" + ports[0]["HostPort"]
        # Docker disables port publishing on an internal network. The Host
        # reaches the private bridge directly, with no external egress/port.
        network = self.network()
        binding = obj["NetworkSettings"].get("Networks", {}).get(self.network_name(), {})
        address = ipaddress.ip_address(binding.get("IPAddress", ""))
        if (
            binding.get("NetworkID") != network["Id"]
            or not address.is_private
            or address.version != 4
        ):
            raise ValueError("Endpoint must be localhost-only")
        return f"http://{address}:30000"

    def page_size_matches(self, identity):
        if not isinstance(identity, dict):
            return False
        expected = self.candidate.get("serving", {}).get("page_size")
        checks = identity.get("checks") or {}
        if not isinstance(checks, dict):
            return False
        if expected is None:
            return "effective_page_size" not in identity and "page_size" not in checks
        observed = identity.get("effective_page_size")
        return (self.image.get("engine", "sglang") == "sglang" and type(expected) is int and expected == 1
                and type(observed) is int and observed == expected and checks.get("page_size") is True)

    def pid_limit_matches(self, identity):
        return pid_limit_matches(identity, self.limits().get("pid_limit"))

    def live_acceptance(self, accepted):
        if not self.page_size_matches(accepted) or not self.pid_limit_matches(accepted):
            return False
        current = self.verify_identity(ready=False)
        return current.get("passed", False) and self.pid_limit_matches(current) and all(
            current.get(k) == accepted.get(k)
            for k in ("container_id", "started_at", "image", "config_digest")
        )

    def launch(self, cancelled=lambda: False):
        from repopilot.storage import atomic_json

        from .container_runtime import base_args, image_admitted

        if cancelled():
            raise InterruptedError("Cancelled before container create")
        image_admitted(self.image)
        if not self.registered_identity():
            raise ValueError("Frozen runtime/model/image changed; freeze a new candidate")
        obj = self.inspect()
        if obj:
            if not self.receipt(obj).get("container_id"):
                raise ValueError(
                    "Unsettled container creation; reconcile original job before another launch"
                )
            existing = self.verify_identity()
            if not existing["passed"] and not waiting_for_page_size(existing):
                raise ValueError("Existing container identity differs; do not replay")
        else:
            from .resource_assessment import check_gpu_occupancy
            from .resource_probe import probe_machine
            from .resource_registry import ResourceRegistry

            server = ResourceRegistry(self.registry.root).get(self.task["plan"]["machine_id"])
            check_gpu_occupancy(
                probe_machine(), self.task["plan"]["gpu_ids"],
                allow_shared=server["policy"].get("gpu_sharing") == "shared",
            )
            nonce = uuid.uuid4().hex
            self.network(create=True)
            devices, mounts, command, env = self.layout(nonce)
            base, state, auth = self.paths()
            (auth / "allow.json").unlink(missing_ok=True)
            record = base / "container.json"
            limits = self.limits()
            intent = {"name": self.name, "launch_nonce": nonce, "candidate_digest": self.candidate["digest"], "device_binding_schema": 1}
            if limits.get("pid_limit") is not None:
                intent["pid_limit"] = pid_budget(limits["pid_limit"])
            atomic_json(record, intent)
            args = base_args(
                self.name,
                self.image,
                {**self.labels(), "pilot.infra.launch": nonce},
                limits,
                mounts,
                command,
                env,
                self.network_name(),
                True,
            )
            # Device flags must precede the immutable image and command.
            args[-len(command) :] = [*devices, *args[-len(command) :]]
            created = docker(args, timeout=60).stdout.strip()
            atomic_json(record, {**intent, "container_id": created})
            if cancelled():
                raise InterruptedError("Cancelled before container start")
            docker(["start", created], timeout=30)
            obj = self.inspect()
            if not obj or obj["Id"] != created or not self._verify_identity(ready=False, initializing=True)["passed"]:
                raise ValueError("Created container contract differs")
            if self.candidate.get("engine_source"):
                expected = json.loads(command[5])
                pid = obj["State"]["Pid"]
                expected.update(
                    pid=pid,
                    start_ticks=Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19],
                    container_id=created,
                )
                if cancelled():
                    raise InterruptedError("Cancelled before editable import authorization")
                atomic_json(auth / "allow.json", expected)
        until = time.monotonic() + 600
        while time.monotonic() < until:
            if cancelled():
                raise InterruptedError("Task stopped during container launch")
            obj = self.inspect()
            if not obj or not obj["State"]["Running"]:
                raise RuntimeError("Container exited before readiness: " + self.logs()[-2000:])
            try:
                if httpx.get(self.endpoint() + "/health", timeout=3).status_code == 200:
                    identity = self.verify_identity()
                    if waiting_for_page_size(identity):
                        time.sleep(2)
                        continue
                    if not identity["passed"]:
                        raise ValueError("Container readiness identity failed")
                    return {"endpoint": self.endpoint(), "identity": identity}
            except httpx.HTTPError:
                pass
            except ValueError:
                current = self.inspect()
                if not current or not current["State"]["Running"]:
                    raise RuntimeError(
                        "Container exited during readiness: " + self.logs()[-3000:]
                    ) from None
                raise
            time.sleep(2)
        raise TimeoutError("Container not ready in 600 seconds")

    def stop(self):
        from .container_runtime import stop_owned

        base, _, _ = self.paths()
        record = base / "container.json"
        expected = json.loads(record.read_text()).get("container_id") if record.is_file() else None
        obj = self.inspect()
        if obj:
            receipt = self.receipt(obj)
            stop_owned(
                self.name,
                {**self.labels(), "pilot.infra.launch": receipt["launch_nonce"]},
                expected or obj["Id"],
            )
        net = docker(["network", "inspect", self.network_name()], check=False)
        if not net.returncode:
            obj = self.network()
            if not obj.get("Containers"):
                docker(["network", "rm", obj["Id"]])

    def logs(self):
        obj = self.inspect()
        if not obj:
            return "Container absent"
        self.receipt(obj)
        if any((obj["Config"].get("Labels") or {}).get(k) != v for k, v in self.labels().items()):
            raise ValueError("Unowned container logs")
        result = docker(["logs", "--tail", "1000", obj["Id"]], check=False)
        return result.stdout[-150000:] + result.stderr[-150000:]

    def layout_trace(self, nonce, identity):
        from .fleet_worker import LAYOUT_READ

        obj = self.inspect()
        if not obj or not obj["State"]["Running"] or obj["Id"] != identity["container_id"]:
            raise ValueError("Parallel trace container generation changed")
        self.receipt(obj)
        rows = json.loads(docker(["exec", obj["Id"], "python3", "-I", "-B", "-c", LAYOUT_READ, nonce]).stdout)
        visible = next(item.split("=", 1)[1] for item in obj["Config"]["Env"] if item.startswith("CUDA_VISIBLE_DEVICES="))
        return {"workers": rows, "gpu_uuids": visible.split(",")}

    def performance_payload(self, length, workload):
        return {
            "input_ids": [1024] * length,
            "sampling_params": {
                "max_new_tokens": workload["max_new_tokens"],
                "temperature": 0,
                "ignore_eos": True,
            },
        }

    def request(self, payload, *, native=False, timeout=90, guard=None):
        path = (("/v1/completions" if self.image.get("engine") == "vllm" else "/generate")
                if native else "/v1/chat/completions")
        return inference_request(self.endpoint() + path, payload,
                                 sglang_native=native and self.image.get("engine") != "vllm",
                                 timeout=timeout, guard=guard)

    def test(self, adapter, cancelled=lambda: False, plan=None):
        deadline = self.task.get("_execution_deadline_epoch", self.task.get("state", {}).get("deadline_epoch"))
        with RequestGuard(cancelled, deadline, measurement_id=uuid.uuid4().hex) as guard:
            return self._test(adapter, guard, plan or self.task["plan"])

    def _test(self, adapter, guard, plan):
        cancelled = guard.interrupted
        before = self.verify_identity()
        if not before["passed"]:
            raise ValueError("Cannot test wrong or stopped model identity")
        vocabulary = benchmark.model_vocabulary(self.model)
        quality, workload = [], plan["workload"]
        custom = workload.get("quality_cases")
        prompts = [case["prompt"] for case in custom] if custom else [prompt for prompt, _ in QUALITY]
        for index, prompt in enumerate(prompts):
            if cancelled():
                raise InterruptedError("Quality test stopped")
            p = chat_payload(self.model["id"], self.candidate["serving"], adapter, prompt)
            guard.check()
            if custom:
                row = self.request(p, guard=guard, timeout=workload["timeout_seconds"])
                row["passed"] = benchmark.exact_chat_passed(row, p, custom[index]["expected_sha256"])
            else:
                row = self.request(p, guard=guard)
                row.update(prompt=prompt, passed=bool(row["ok"] and QUALITY[index][1](row.get("output", ""))))
            quality.append(row)
        cases = []
        for length in workload["input_lengths"]:
            for concurrency in workload["concurrency"]:
                if cancelled():
                    raise InterruptedError("Performance test stopped")
                base = self.performance_payload(length, workload)
                batch_id = digest([guard.measurement_id, self.task.get("_operation_id"), length, concurrency])
                def prepared(sample, base=base, length=length, concurrency=concurrency):
                    return benchmark.payload(base, length, workload, f"{concurrency}:{sample}", vocabulary)
                def send(payload, length=length, batch_id=batch_id):
                    guard.check()
                    row = self.request(payload, native=True, timeout=workload["timeout_seconds"], guard=guard)
                    row["batch_id"] = batch_id
                    if row["ok"] and (row.get("input_tokens") != length or row.get("output_tokens") != workload["max_new_tokens"]):
                        row.update(ok=False, token_count_mismatch=True, error="Token counts differ from the frozen workload")
                    return row
                warmup_payloads = [prepared(f"warmup-{n}") for n in range(2)]
                warmup = [send(payload) for payload in warmup_payloads]
                payloads = [prepared(f"sample-{n}") for n in range(workload["requests_per_case"])]
                begin_ns = time.perf_counter_ns()
                executor = concurrent.futures.ThreadPoolExecutor(max_workers=concurrency)
                try:
                    interval = workload.get("burst_interval_ms")
                    rows = []
                    batch_size = concurrency if interval is not None else len(payloads)
                    for start in range(0, len(payloads), batch_size):
                        if start and guard.stopped.wait(interval / 1000):
                            guard.check()
                        rows.extend(executor.map(send, payloads[start:start + batch_size]))
                except BaseException:
                    guard.cancel()
                    raise
                finally:
                    executor.shutdown(wait=True, cancel_futures=True)
                end_ns = time.perf_counter_ns()
                elapsed = (end_ns - begin_ns) / 1_000_000_000
                mismatches = {}
                for phase, samples in (("warmup", warmup), ("measured", rows)):
                    counts = benchmark.token_count_mismatches(samples)
                    if counts:
                        mismatches[phase] = counts
                cases.append(
                    {
                        "input_length": length,
                        "expected_output_tokens": workload["max_new_tokens"],
                        "warmup_attempted": len(warmup),
                        **({"token_count_mismatches": mismatches} if mismatches else {}),
                        "concurrency": concurrency,
                        "batch_id": batch_id, "batch_start_ns": begin_ns, "batch_end_ns": end_ns,
                        "cache_mode": workload.get("cache_mode", "legacy_repeated"),
                        "input_payload_digests": [digest(p) for p in payloads],
                        "warmup_payload_digests": [digest(p) for p in warmup_payloads],
                        "cached_input_tokens": [r.get("cached_input_tokens") for r in rows],
                        "warmup": warmup,
                        "rows": rows,
                        **summarize(rows, elapsed, ttft_slo_ms=plan.get("ttft_slo_ms")),
                    }
                )
        runtime_settings = {}
        if before.get("runtime") in {"docker", "remote-docker"} and before.get("engine") == "sglang":
            from .inference_optimization import read_runtime_settings

            runtime_settings = read_runtime_settings(self.endpoint(), self.image, self.candidate["serving"])
        ngram_requested = self.candidate["serving"].get("speculative_algorithm") == "NGRAM"
        speculative_probe, ngram_verified = None, False
        if ngram_requested and runtime_settings.get("speculative_algorithm") == "NGRAM":
            from .speculative_decoding import measure_ngram, measured_drafts, verified_ngram

            started = time.time()
            speculative_probe = measure_ngram(self, before, guard)
            try:
                verified_ngram(speculative_probe, self.candidate["digest"], self.task.get("_operation_id"), before["container_id"], set(),
                               started, time.time())
                measured_drafts(cases)
                ngram_verified = True
            except ValueError:
                pass
        profile = None
        if workload.get("operator_profile"):
            from .service_profile import ProfileRecoveryRequired, profile_gate, profile_service

            try:
                profile = profile_service(self, before, guard, workload, vocabulary)
            except ProfileRecoveryRequired as exc:
                exc.prior_requests = {
                    "job_id": self.task["_operation_id"], "service_task_id": self.task["id"],
                    "candidate_id": self.candidate["id"], "candidate_digest": self.candidate["digest"],
                    "initial_identity": before, "client_clock_id": guard.measurement_id,
                    "protocol": benchmark.quality_protocol(workload, self.image.get("engine")),
                    "protocol_digest": benchmark.identity(workload), "quality_set": benchmark.quality_scope(workload),
                    "adapter_options": adapter, "quality": quality, "cases": cases,
                }
                raise
        parallel = None
        if self.candidate["serving"].get("parallel"):
            from .parallel_measurement import measure_layout

            parallel = measure_layout(self, before, guard, vocabulary, plan)
        after = self.verify_identity()
        identity = before["passed"] and after["passed"] and before == after
        count = allocated_gpu_count(after, (self.task.get("plan") or {}).get("gpu_ids")) if identity else None
        if count is not None:
            for case in cases:
                case.update(allocated_gpu_count=count, gpu_seconds_per_success=gpu_seconds_per_success(case, count))
        complete = all(
            c["successful"] == c["attempted"] and all(w["ok"] for w in c["warmup"]) for c in cases
        )
        slo = plan.get("ttft_slo_ms")
        target = target_assessment(cases, complete, slo)
        perf = complete and (slo is None or target["status"] == "passed")
        profile_passed = bool(profile and profile_gate(profile, self.candidate, len(plan["gpu_ids"])))
        return {
            "protocol": benchmark.quality_protocol(workload, self.image.get("engine")),
            **({"quality_set": benchmark.quality_scope(workload)} if custom else {}),
            "candidate_id": self.candidate["id"],
            "candidate_digest": self.candidate["digest"],
            "protocol_digest": benchmark.identity(workload),
            "cache_policy": {"mode": workload.get("cache_mode", "legacy_repeated"),
                             "seed": workload.get("seed"), "server_prefix_cache": "not_queried"},
            "adapter_digest": digest(adapter),
            "chat_generation": {"model": self.model["id"], "adapter_options": adapter},
            **({"runtime_settings": runtime_settings} if runtime_settings and identity else {}),
            **({"speculative_probe": speculative_probe} if speculative_probe and identity else {}),
            **({"operator_profile": profile} if profile and identity else {}),
            **({"parallel_measurement": parallel} if parallel and identity else {}),
            "identity": after,
            "quality": quality,
            "cases": cases,
            "metrics_protocol": benchmark.PRECISE_METRICS, "client_clock_id": guard.measurement_id,
            "performance_target": target,
            "gates": {
                "identity": identity,
                **({"speculative_decoding": identity and ngram_verified} if ngram_requested else {}),
                **({"operator_profile": profile_passed} if profile else {}),
                **({"parallel_layout": parallel["status"] == "captured"} if parallel else {}),
                "quality": all(q["passed"] for q in quality),
                "test_complete": complete,
                "performance": perf,
            },
            "passed": identity
            and (not ngram_requested or ngram_verified)
            and (not profile or profile_passed)
            and (not parallel or parallel["status"] == "captured")
            and all(q["passed"] for q in quality)
            and (perf if plan["performance_required"] else complete),
            "limits": [
                "Quality applies to the frozen exact-answer prompts" if custom else "Four protocol smoke probes, not a general accuracy benchmark",
                "Shared machine load is observable but not controlled",
                "Short performance samples; no significance claim",
            ],
        }


class VLLMEngine(SGLangEngine):
    def command(self):
        s = self.candidate["serving"]
        sglang_page_size(s.get("page_size"), "vllm")
        args = [
            "python3",
            "-m",
            "vllm.entrypoints.openai.api_server",
            "--model",
            "/model",
            "--host",
            "0.0.0.0",
            "--port",
            "30000",
            "--dtype",
            "bfloat16",
            *parallel_args(s.get("parallel"), len(self.task["plan"]["gpu_ids"]), "vllm", getattr(self, "image", None)),
            "--max-model-len",
            str(s["context_length"]),
            "--gpu-memory-utilization",
            str(s["mem_fraction_static"]),
            "--served-model-name",
            self.model["id"],
        ]
        if s["disable_cuda_graph"]:
            args.append("--enforce-eager")
        if s.get("prefill_token_budget") != self.task["plan"].get("serving", {}).get("prefill_token_budget"):
            raise ValueError("Prefill token budget differs from reviewed deployment")
        return args + scheduler_args(s, "vllm", getattr(self, "image", None))

    def performance_payload(self, length, workload):
        return {
            "model": self.model["id"],
            "prompt": [1024] * length,
            "max_tokens": workload["max_new_tokens"],
            "temperature": 0,
            "ignore_eos": True,
            "stream_options": {"include_usage": True},
        }
