"""Fixed SGLang SSH/TCP exercise commands inside a task-owned, network-isolated container."""

from __future__ import annotations

import hashlib
import hmac
import http.client
import io
import json
import os
import re
import signal
import socket
import stat
import subprocess
import sys
import sysconfig
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True)
class ContainerRecipe:
    task_id: str
    plan_digest: str
    run_id: str
    probe_id: str
    role: str
    model: str
    tp_size: int
    context_length: int
    max_requests: int
    prefill_port: int
    decode_port: int
    bootstrap_port: int
    router_port: int
    deadline: int
    memory_fraction: float
    attention_backend: str
    chunked_prefill_size: int
    disable_cuda_graph: bool
    trust_remote_code: bool
    mini_lb: bool
    request_timeout: int
    startup_timeout: int
    loader_threads: int | None = None
    pid_limit: int | None = None
    workload_requests: int = 0
    workload_concurrency: int = 1
    sampler_sha256: str | None = None
    baseline_role: str | None = None
    gemv_autotune_max_tokens: int | None = None
    transfer_batch_blocks: int | None = None
    transfer_source_sha256: str | None = None
    transfer_native_sha256: str | None = None
    transfer_fixture_protocol: int | None = None
    state_batch_worker_sha256: str | None = None
    relay_window_frames: int | None = None
    relay_source_sha256: str | None = None
    model_port_source_sha256: str | None = None
    model_port_probe_sha256: str | None = None
    model_rank_evidence_sha256: str | None = None
    data_path: str | None = None
    data_path_source_sha256: str | None = None

    def __post_init__(self):
        def bounded(value, low, high):
            return type(value) is int and low <= value <= high

        if (any(not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{32}", value)
                for value in (self.task_id, self.run_id, self.probe_id))
                or not isinstance(self.plan_digest, str) or not re.fullmatch(r"[a-f0-9]{64}", self.plan_digest)
                or self.role not in ("prefill", "decode") or self.baseline_role not in (None, self.role)
                or not isinstance(self.model, str)
                or not re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", self.model)
                or not bounded(self.tp_size, 1, 8) or not bounded(self.context_length, 512, 262144)
                or not bounded(self.max_requests, 1, 8)
                or any(not bounded(p, 1024, 65535) for p in self.ports)
                or not bounded(self.deadline, 1, 2**40)
                or type(self.memory_fraction) not in (float, int) or not 0 < self.memory_fraction < 1
                or self.attention_backend not in ("fa3", "flashinfer", "triton", "torch_native")
                or not bounded(self.chunked_prefill_size, -1, 131072) or self.chunked_prefill_size == 0
                or any(type(v) is not bool for v in (self.disable_cuda_graph, self.trust_remote_code, self.mini_lb))
                or (self.loader_threads is not None and not bounded(self.loader_threads, 0, 8))
                or (self.pid_limit is not None and not bounded(self.pid_limit, 64, 65536))
                or (self.gemv_autotune_max_tokens is not None and not bounded(self.gemv_autotune_max_tokens, 1, 32))
                or (self.transfer_batch_blocks is None) != (self.transfer_source_sha256 is None)
                or (self.transfer_native_sha256 is not None and (self.baseline_role is not None
                    or not isinstance(self.transfer_native_sha256, str) or not re.fullmatch(r"[a-f0-9]{64}", self.transfer_native_sha256)))
                or (self.relay_window_frames is None) != (self.relay_source_sha256 is None)
                or (self.relay_window_frames is not None and
                    (self.baseline_role or not self.transfer_native_sha256 or not bounded(self.relay_window_frames, 1, 16)
                     or not isinstance(self.relay_source_sha256, str)
                     or not re.fullmatch(r"[a-f0-9]{64}", self.relay_source_sha256)))
                or (self.model_port_source_sha256 is None) != (self.model_port_probe_sha256 is None)
                or (self.model_rank_evidence_sha256 is not None and
                    (self.data_path != "peer_ssh_stdio" or not self.model_port_probe_sha256
                     or not isinstance(self.model_rank_evidence_sha256, str)
                     or not re.fullmatch("[a-f0-9]{64}", self.model_rank_evidence_sha256)))
                or (self.data_path is None) != (self.data_path_source_sha256 is None)
                or (self.data_path is not None and
                    (self.data_path != "peer_ssh_stdio" or self.baseline_role or not self.transfer_native_sha256
                     or not (self.state_batch_worker_sha256 or self.model_port_source_sha256)
                     or self.relay_window_frames not in (None, 1) or not isinstance(self.data_path_source_sha256, str)
                     or not re.fullmatch("[a-f0-9]{64}", self.data_path_source_sha256)))
                or (self.model_port_source_sha256 is not None and
                    (self.baseline_role or self.state_batch_worker_sha256 or not self.transfer_native_sha256
                     or any(not isinstance(v, str) or not re.fullmatch(r"[a-f0-9]{64}", v)
                            for v in (self.model_port_source_sha256, self.model_port_probe_sha256))))
                or (self.state_batch_worker_sha256 is not None and
                    (self.baseline_role or self.workload_requests or not self.transfer_native_sha256
                     or not isinstance(self.state_batch_worker_sha256, str)
                     or not re.fullmatch(r"[a-f0-9]{64}", self.state_batch_worker_sha256)))
                or (self.transfer_fixture_protocol is not None and
                    (not self.transfer_native_sha256 or type(self.transfer_fixture_protocol) is not int or self.transfer_fixture_protocol not in (1, 2)))
                or (self.transfer_batch_blocks is not None and (self.baseline_role is not None
                    or not bounded(self.transfer_batch_blocks, 1, 32)
                    or not isinstance(self.transfer_source_sha256, str) or not re.fullmatch("[0-9a-f]{64}", self.transfer_source_sha256)))
                or not bounded(self.workload_requests, 0, 8)
                or not bounded(self.workload_concurrency, 1, min(4, self.max_requests, max(1, self.workload_requests)))
                or (self.workload_requests > 0 and (not isinstance(self.sampler_sha256, str)
                    or not re.fullmatch("[0-9a-f]{64}", self.sampler_sha256)))
                or (not self.workload_requests and self.sampler_sha256 is not None)
                or not bounded(self.request_timeout, 1, 600) or not bounded(self.startup_timeout, 1, 900)):
            raise ValueError("Invalid isolated SGLang rehearsal recipe")
        if len({self.prefill_port, self.bootstrap_port, self.router_port}) != 3:
            raise ValueError("Prefill API, bootstrap and router ports must be distinct")

    @property
    def ports(self):
        return (self.prefill_port, self.decode_port, self.bootstrap_port, self.router_port)

    @property
    def frozen(self):
        value = asdict(self)
        for key in ("loader_threads", "pid_limit", "sampler_sha256", "baseline_role", "gemv_autotune_max_tokens",
                    "transfer_batch_blocks", "transfer_source_sha256", "transfer_native_sha256", "transfer_fixture_protocol",
                    "state_batch_worker_sha256", "relay_window_frames", "relay_source_sha256",
                    "model_port_source_sha256", "model_port_probe_sha256", "data_path", "data_path_source_sha256",
                    "model_rank_evidence_sha256"):
            if value[key] is None:
                del value[key]
        if self.workload_requests == 0:
            del value["workload_requests"], value["workload_concurrency"]
        return value

    @property
    def sha256(self):
        material = {"schema": 1, "recipe": self.frozen, "commands": {s: self.argv(s) for s in self.services},
                    "environment": {s: self.environment(s) for s in self.services}}
        raw = json.dumps(material, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("ascii")
        return hashlib.sha256(raw).hexdigest()

    @property
    def host(self):
        if self.baseline_role:
            return "127.0.0.1"
        return "127.0.0.2" if self.role == "prefill" else "127.0.0.3"

    @property
    def services(self):
        if self.state_batch_worker_sha256:
            return ("state_batch",)
        return ("engine", "router") if self.role == "prefill" and not self.baseline_role else ("engine",)

    @property
    def api_port(self):
        return self.prefill_port if self.role == "prefill" else self.decode_port

    @property
    def probe_port(self):
        return self.api_port if self.baseline_role else self.router_port

    def environment(self, service):
        if service == "state_batch" and self.state_batch_worker_sha256:
            service = "engine"
        no_proxy = "127.0.0.1,127.0.0.2,127.0.0.3,localhost"
        result = {"NO_PROXY": no_proxy, "no_proxy": no_proxy}
        if service == "engine" and not self.baseline_role:
            result.update(MC_FORCE_TCP="1", MOONCAKE_PROTOCOL="tcp", SGLANG_HOST_IP=self.host)
        if service == "engine" and self.gemv_autotune_max_tokens is not None:
            result["SGLANG_MUSA_GEMV_AUTOTUNE_MAX_TOKENS"] = str(self.gemv_autotune_max_tokens)
        if service == "engine" and self.transfer_batch_blocks is not None:
            result.update(PILOT_PD_TRANSFER_BATCH_BLOCKS=str(self.transfer_batch_blocks), PYTHONPYCACHEPREFIX="/__pilot_no_pyc__")
        if service == "engine" and self.transfer_native_sha256:
            result.update(PILOT_NATIVE_TRANSFER_SHA256=self.transfer_native_sha256, PYTHONPYCACHEPREFIX="/__pilot_no_pyc__",
                          MC_TCP_PROTO=str(self.transfer_fixture_protocol or 2))
        return result

    def argv(self, service):
        if self.state_batch_worker_sha256:
            if service != "state_batch":
                raise ValueError("Model services are outside this transport diagnostic")
            return ("/usr/bin/python3", "-B", "/code/transport_load_worker.py")
        if service == "router" and service in self.services:
            return ("python3", "-B", "-m", "sglang_router.launch_router", "--pd-disaggregation",
                    "--prefill", f"http://127.0.0.2:{self.prefill_port}", str(self.bootstrap_port),
                    "--decode", f"http://127.0.0.3:{self.decode_port}", "--host", "127.0.0.1",
                    "--port", str(self.router_port), *(("--mini-lb",) if self.mini_lb else ()),
                    "--request-timeout-secs", str(self.request_timeout), "--worker-startup-timeout-secs", str(self.startup_timeout))
        if service != "engine":
            raise ValueError("Service unavailable on this role")
        loader = ()
        if self.loader_threads is not None:
            config = {"enable_multithread_load": self.loader_threads > 0}
            if self.loader_threads:
                config["num_threads"] = self.loader_threads
            loader = ("--model-loader-extra-config", json.dumps(config, separators=(",", ":")))
        disaggregation = () if self.baseline_role else ("--disaggregation-mode", self.role, "--disaggregation-transfer-backend",
                                                       "mooncake", "--disaggregation-bootstrap-port", str(self.bootstrap_port))
        return ("python3", "-B", "-m", "sglang.launch_server", "--model-path", "/model", "--served-model-name", self.model,
                "--host", self.host, "--port", str(self.api_port), "--tp-size", str(self.tp_size), "--context-length", str(self.context_length),
                "--mem-fraction-static", str(self.memory_fraction), "--attention-backend", self.attention_backend,
                "--max-running-requests", str(self.max_requests), "--chunked-prefill-size", str(self.chunked_prefill_size),
                *loader,
                *(("--disable-cuda-graph",) if self.disable_cuda_graph else ()),
                *(("--trust-remote-code",) if self.trust_remote_code else ()), *disaggregation)


def _task_directory():
    """Require a non-root Docker task with a dedicated /task mount and loopback-only networking."""
    if (sys.platform != "linux" or os.geteuid() == 0 or not Path("/.dockerenv").is_file()
            or {name for _, name in socket.if_nameindex()} != {"lo"}
            or not Path("/task").is_dir() or Path("/task").resolve() != Path("/task")
            or not any(line.split()[4] == "/task" for line in Path("/proc/self/mountinfo").read_text().splitlines())):
        raise RuntimeError("A non-root, network-isolated Docker task with its own /task mount is required")
    return Path("/task")


def verify_transfer_candidate(expected_sha256, code, environment):
    """Bind the final instrumented transfer module to the first mounted Python package before starting SGLang."""
    source = code / "sglang/srt/disaggregation/mooncake/conn.py"
    if (environment.get("PYTHONPATH", "").split(os.pathsep)[0] != str(code)
            or source.resolve(strict=True) != source or not source.is_file()
            or not (code / "sglang/__init__.py").is_file()
            or os.path.lexists(environment["PYTHONPYCACHEPREFIX"])):
        raise ValueError("Cannot verify the staged SGLang transfer candidate")
    with source.open("rb") as stream:
        raw = stream.read(2_000_001)
    if len(raw) > 2_000_000 or hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError("Staged SGLang transfer source differs from its frozen digest")


_ROUTER_ERROR_CODES = {
    "bootstrap_timeout", "waiting_timeout", "prefill_timeout", "decode_timeout", "kv_transfer_timeout",
    "request_timeout", "upstream_timeout", "internal_server_error", "server_error", "service_unavailable",
}


def checked_http_error(value):
    if (not isinstance(value, dict) or set(value) != {"sha256", "observed_bytes", "truncated", "reported_code"}
            or not isinstance(value["sha256"], str) or not re.fullmatch(r"[a-f0-9]{64}", value["sha256"])
            or type(value["observed_bytes"]) is not int or not 0 <= value["observed_bytes"] <= 65536
            or type(value["truncated"]) is not bool or value["truncated"] and value["observed_bytes"] != 65536
            or value["reported_code"] is not None and (not isinstance(value["reported_code"], str)
            or value["reported_code"] not in _ROUTER_ERROR_CODES)):
        raise ValueError("Invalid bounded router error evidence")
    return dict(value)


def _error_body(raw):
    prefix = raw[:65536]
    code = None
    if len(prefix) == len(raw):
        try:
            payload = json.loads(prefix)
        except (UnicodeError, ValueError, RecursionError):
            payload = None
        detail = payload.get("error") if isinstance(payload, dict) else None
        if isinstance(detail, dict):
            for key in ("code", "type"):
                token = detail.get(key)
                if isinstance(token, str) and token.lower() in _ROUTER_ERROR_CODES:
                    code = token.lower()
                    break
    return {"sha256": hashlib.sha256(prefix).hexdigest(), "observed_bytes": len(prefix),
            "truncated": len(raw) > len(prefix), "reported_code": code}


def verify_model_port_observer(recipe, code):
    """Verify the frozen model observation files on the read-only code mount before import."""
    for name, expected, limit in (
        ("sglang/srt/distributed/device_communicators/mooncake_transfer_engine.py", recipe.model_port_source_sha256, 1024**2),
        ("pd_model_transport_ports.py", recipe.model_port_probe_sha256, 65536),
    ):
        path = code / name
        if path.resolve(strict=True) != path or not path.is_file():
            raise ValueError("Model observer differs from its reviewed path")
        with path.open("rb") as stream:
            data = stream.read(limit + 1)
        if not data or len(data) > limit or hashlib.sha256(data).hexdigest() != expected:
            raise ValueError("Model observer differs from its frozen digest")


def _http(host, port, path, timeout, payload=None, marker=None):
    # The only callers use the role loopback or router loopback. HTTPConnection never follows redirects or proxies.
    connection = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        headers = {"Content-Type": "application/json"} if payload else {}
        if payload and marker is not None:
            headers["X-Request-ID"] = marker
        connection.request("POST" if payload else "GET", path, body=json.dumps(payload).encode() if payload else None,
                           headers=headers)
        response = connection.getresponse()
        raw = response.read(65537)
        if payload and not 200 <= response.status < 300:
            return response.status, {"http_error": _error_body(raw)}
        if len(raw) > 65536:
            raise ValueError("Response exceeded the exercise limit")
        value = json.loads(raw) if response.status == 200 and path != "/health" else {}
        return response.status, value if isinstance(value, dict) else {}
    finally:
        connection.close()


_POOL_LOG_LIMIT = 1024 * 1024
_POOL_GB = rb"(\d{1,6}\.\d{2})GB"
_POOL_ALLOCATION = re.compile(
    rb"\[\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d{3})?( DP0)?(?: TP([0-7]))?\] "
    rb"Mamba Cache is allocated\. max_mamba_cache_size: (\d{1,10}), conv_state size: " + _POOL_GB +
    rb", ssm_state size: " + _POOL_GB +
    rb"(?: intermediate_ssm_state_cache size: " + _POOL_GB + rb" intermediate_conv_window_cache size: " + _POOL_GB + rb")?"
)
_POOL_AMOUNTS = ("conv_gb_x100", "ssm_gb_x100")
_POOL_INTERMEDIATE = ("intermediate_ssm_gb_x100", "intermediate_conv_window_gb_x100")


def checked_state_pool_log(value, tp_size):
    def integer(n, low, high):
        return type(n) is int and low <= n <= high

    if (not integer(tp_size, 1, 8) or type(value) is not dict
            or set(value) != {"schema", "source", "log_bytes", "log_sha256", "rows"}
            or not integer(value["schema"], 1, 1) or value["source"] != "sglang_mamba_allocation_log"
            or not integer(value["log_bytes"], 1, _POOL_LOG_LIMIT) or not isinstance(value["log_sha256"], str)
            or not re.fullmatch(r"[a-f0-9]{64}", value["log_sha256"])):
        return None
    rows = value["rows"]
    if type(rows) is not list or len(rows) != tp_size or type(rows[0]) is not dict:
        return None
    amounts = _POOL_AMOUNTS + (_POOL_INTERMEDIATE if _POOL_INTERMEDIATE[0] in rows[0] else ())
    for rank, row in enumerate(rows):
        if (type(row) is not dict or set(row) != {"tp_label", "slots", *amounts}
                or not integer(row["slots"], 1, 2**31 - 1)
                or not all(integer(row[key], 0, 99_999_999) for key in amounts)):
            return None
        label = row["tp_label"]
        if not (integer(label, rank, rank) or tp_size == 1 and label is None):
            return None
    return value


def _pin_engine_log(log):
    def open_regular(path, flags):
        return os.open(path, flags | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))

    reader = None
    try:
        reader = open(log.name, "rb", opener=open_regular)
        snapshot = os.fstat(reader.fileno())
        if (os.path.samestat(snapshot, os.fstat(log.fileno())) and stat.S_ISREG(snapshot.st_mode)
                and snapshot.st_size == 0 and snapshot.st_nlink == 1):
            return reader
    except OSError:
        pass
    if reader is not None:
        reader.close()
    return None


def _state_pool_at_ready(reader, tp_size):
    if reader is None:
        return None
    try:
        snapshot = os.fstat(reader.fileno())
        if not 0 < snapshot.st_size <= _POOL_LOG_LIMIT:
            return None
        data = reader.read(snapshot.st_size)
        named = os.stat(reader.name, follow_symlinks=False)
        if (not os.path.samestat(snapshot, named) or named.st_nlink != 1 or not stat.S_ISREG(named.st_mode)
                or (snapshot.st_size, snapshot.st_mtime_ns) != (named.st_size, named.st_mtime_ns)
                or len(data) != snapshot.st_size or not data.endswith(b"\n")):
            return None
    except (OSError, ValueError):
        return None
    return parse_state_pool_log(data, tp_size)


def parse_state_pool_log(data, tp_size):
    if not 0 < len(data) <= _POOL_LOG_LIMIT or not data.endswith(b"\n") or b"Mamba Cache is allocated" not in data:
        return None
    rows = []
    prefixes = set()
    for line in io.BytesIO(data):
        if len(line) > 8192:
            return None
        if b"Mamba Cache is allocated" not in line:
            continue
        match = _POOL_ALLOCATION.fullmatch(line.rstrip(b" \r\n"))
        if not match or len(rows) >= tp_size:
            return None
        prefix, label, slots, conv, ssm, intermediate, window = match.groups()
        prefixes.add(prefix)
        if len(prefixes) != 1 or (label is None and tp_size != 1):
            return None
        row = {"tp_label": int(label) if label is not None else None, "slots": int(slots)}
        for key, amount in zip(_POOL_AMOUNTS + _POOL_INTERMEDIATE, (conv, ssm, intermediate, window), strict=True):
            if amount is not None:
                row[key] = int(amount.replace(b".", b""))
        rows.append(row)
    rows.sort(key=lambda row: row["tp_label"] or 0)
    return checked_state_pool_log({"schema": 1, "source": "sglang_mamba_allocation_log", "log_bytes": len(data),
                                   "log_sha256": hashlib.sha256(data).hexdigest(), "rows": rows}, tp_size)


def _exit_status(process):
    # Leave the owned group leader waitable until shutdown so its PID cannot be reused.
    info = os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
    return info.si_status if info else None


def _pid_namespace():
    return os.stat("/proc/self/ns/pid").st_ino


def _kill_group(process):
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


class ContainerSGLang:
    """The owning gateway supplies the separately pinned digest and calls close on channel loss."""

    def __init__(self, frozen, expected_sha256, *, event):
        self.recipe = ContainerRecipe(**frozen)
        if not isinstance(expected_sha256, str) or not hmac.compare_digest(self.recipe.sha256, expected_sha256):
            raise ValueError("Container recipe differs from the reviewed material")
        remaining = self.recipe.deadline - time.time()
        if not 0 < remaining <= 14400 or not callable(event):
            raise ValueError("Invalid rehearsal lease or gateway")
        self.directory = _task_directory()
        self.event = event
        self.until = time.monotonic() + remaining
        self.closed = threading.Event()
        self.lock = threading.RLock()
        self.children, self.ready, self.submitted = {}, set(), False
        self.engine_log = None
        self.generated = self.workload_started = False
        self._thread(self._watch_lease)

    @staticmethod
    def _thread(target, *args):
        threading.Thread(target=target, args=args, daemon=True).start()

    def _remaining(self):
        return min(self.until - time.monotonic(), self.recipe.deadline - time.time())

    def _watch_lease(self):
        while not self.closed.wait(max(0, min(0.5, self._remaining()))):
            if self._remaining() <= 0:
                self.close()
                return

    def handle(self, frame):
        with self.lock:
            if self.closed.is_set() or self._remaining() <= 0:
                raise TimeoutError("Container rehearsal lease expired")
            if not isinstance(frame, dict):
                raise ValueError("Invalid container control frame")
            kind = frame.get("type")
            if kind == "rehearsal_identify" and set(frame) == {"type", "challenge"}:
                challenge = frame["challenge"]
                if not isinstance(challenge, str) or not re.fullmatch("[a-f0-9]{32}", challenge):
                    raise ValueError("Invalid channel challenge")
                self.event("rehearsal_identity", role=self.recipe.role, run_id=self.recipe.run_id,
                           recipe_sha256=self.recipe.sha256, hostname=socket.gethostname(), challenge=challenge,
                           pid_namespace=_pid_namespace())
                return
            if self.recipe.state_batch_worker_sha256 is not None:
                raise ValueError("The transport diagnostic permits container identification only")
            if "recipe_sha256" in frame:
                if frame["recipe_sha256"] != self.recipe.sha256:
                    raise ValueError("Control frame belongs to another rehearsal")
                frame = {k: v for k, v in frame.items() if k != "recipe_sha256"}
            if kind == "workload" and set(frame) == {"type", "challenge"}:
                challenge = frame["challenge"]
                if (not self.recipe.workload_requests or (not self.recipe.baseline_role and self.recipe.role != "prefill") or not self.generated
                        or self.workload_started or not isinstance(challenge, str) or not re.fullmatch("[0-9a-f]{32}", challenge)):
                    raise ValueError("Workload requires a frozen budget, a verified probe and a fresh challenge")
                self.workload_started = True
                self._thread(self._workload, challenge)
                return
            if kind == "probe" and set(frame) == {"type", "probe_id"} and frame["probe_id"] == self.recipe.probe_id:
                endpoint = "engine" if self.recipe.baseline_role else "router"
                if self.submitted or endpoint not in self.ready:
                    raise ValueError("Probe requires a ready endpoint and a fresh request")
                self.submitted = True
                self._thread(self._probe)
                return
            if kind not in ("start_engine", "start_router") or set(frame) != {"type"}:
                raise ValueError("Unknown or unexpected container control fields")
            service = "engine" if kind == "start_engine" else "router"
            argv = self.recipe.argv(service)
            if service in self.children or (service == "router" and "engine" not in self.ready):
                raise ValueError("Service already started or its engine is not ready")
            env = {**os.environ, **self.recipe.environment(service)}
            if service == "engine" and self.recipe.transfer_native_sha256:
                _, self.native_files = native_transfer_bundle(Path("/code"), self.recipe.transfer_native_sha256)
                if (env.get("PYTHONPATH", "").split(os.pathsep)[0] != "/code" or os.path.lexists(env["PYTHONPYCACHEPREFIX"])
                        or "engine" + sysconfig.get_config_var("EXT_SUFFIX") not in self.native_files):
                    raise ValueError("Native transfer candidate must use the reviewed code mount first")
                env["LD_LIBRARY_PATH"] = os.pathsep.join(filter(None, ("/code/mooncake", env.get("LD_LIBRARY_PATH"))))
            if self.recipe.transfer_batch_blocks is not None and service == "engine":
                verify_transfer_candidate(self.recipe.transfer_source_sha256, Path("/code"), env)
            if service == "engine" and self.recipe.model_port_source_sha256:
                verify_model_port_observer(self.recipe, Path("/code"))
            with (self.directory / (service + ".log")).open("xb") as log:
                if service == "engine" and self.recipe.baseline_role:
                    self.engine_log = _pin_engine_log(log)
                process = subprocess.Popen([sys.executable, *argv[1:]], env=env, stdin=subprocess.DEVNULL,
                                           stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            self.children[service] = process
            self.event(service + "_started", role=self.recipe.role, pid=process.pid)
            self._thread(self._monitor, service, process)

    def _monitor(self, service, process):
        endpoint = ((self.recipe.host, self.recipe.api_port,
                     "/v1/models") if service == "engine" else ("127.0.0.1", self.recipe.router_port, "/health"))
        while not self.closed.is_set() and self._remaining() > 0:
            with self.lock:
                if self.closed.is_set():
                    return
                code = _exit_status(process)
                if code is not None:
                    self.event(service + "_exited", role=self.recipe.role, code=code)
                    return
            if service not in self.ready:
                try:
                    status, value = _http(*endpoint, min(3, self._remaining()))
                    healthy = status == 200 and (service == "router" or any(
                        isinstance(row, dict) and row.get("id") == self.recipe.model for row in value.get("data", [])))
                except (OSError, ValueError, TypeError, http.client.HTTPException):
                    healthy = False
                if healthy:
                    native = {}
                    if service == "engine" and self.recipe.transfer_native_sha256:
                        try:
                            mapped = mapped_transfer_processes(process.pid, self.native_files)
                        except (ValueError, OSError) as error:
                            self.event("gateway_error", role=self.recipe.role, error_type=type(error).__name__)
                            return
                        if not mapped:
                            self.closed.wait(0.5)
                            continue
                        native = {"native_transfer_sha256": self.recipe.transfer_native_sha256, "mapped_processes": mapped}
                    with self.lock:
                        if self.closed.is_set() or self._remaining() <= 0:
                            continue
                        if service == "engine" and self.engine_log is not None:
                            with self.engine_log as reader:
                                pool = _state_pool_at_ready(reader, self.recipe.tp_size)
                            self.engine_log = None
                            if pool is not None:
                                native.update(state_pool_log=pool, run_id=self.recipe.run_id, recipe_sha256=self.recipe.sha256)
                        if self._remaining() <= 0 or _exit_status(process) is not None:
                            continue
                        self.ready.add(service)
                    self.event(service + "_ready", role=self.recipe.role, **native)
            self.closed.wait(0.5)

    def _probe(self):
        marker = self.recipe.probe_id
        result = {"probe_id": marker, "passed": False, "status": None, "model": None, "output": ""}
        payload = {"model": self.recipe.model, "messages": [{"role": "user", "content": "Reply with exactly the word OK."}],
                   "user": marker, "max_tokens": 8, "temperature": 0, "chat_template_kwargs": {"enable_thinking": False}}
        try:
            status, value = _http("127.0.0.1", self.recipe.probe_port, "/v1/chat/completions",
                                  min(self.recipe.request_timeout, self._remaining()), payload, marker)
            result["status"] = status
            if "http_error" in value:
                result["http_error"] = checked_http_error(value["http_error"])
            choices = value.get("choices")
            if isinstance(choices, list) and choices and isinstance(choices[0], dict):
                message = choices[0].get("message")
                if isinstance(message, dict) and isinstance(message.get("content"), str):
                    result["output"] = message["content"][:300]
            if isinstance(value.get("model"), str):
                result["model"] = value["model"][:100]
            result["passed"] = (status == 200 and result["model"] == self.recipe.model
                                and result["output"].strip().rstrip(".!").upper() == "OK")
        except (ValueError, OSError, TypeError, http.client.HTTPException) as exc:
            result["error_type"] = type(exc).__name__
        if not self.closed.is_set() and self._remaining() > 0:
            with self.lock:
                self.generated = result["passed"]
            self.event("probe_finished", result=result)

    def _workload(self, challenge):
        facts = {"run_id": self.recipe.run_id, "challenge": challenge, "recipe_sha256": self.recipe.sha256}
        try:
            sampler = Path(__file__).with_name("pd_workload_probe.py")
            if sampler.is_symlink() or not sampler.is_file() or sampler.stat().st_size > 128 * 1024:
                raise ValueError("Frozen sampler source is unavailable")
            source = sampler.read_text(encoding="utf-8")
            if hashlib.sha256(source.encode()).hexdigest() != self.recipe.sampler_sha256:
                raise ValueError("The workload sampler differs from the frozen source")
            # The Owner freezes this fixed product file. Execute those exact bytes, including on hosts with stale .pyc files.
            namespace = {"__name__": "pilot_frozen_pd_sampler"}
            exec(compile(source, str(sampler), "exec"), namespace)
            facts["batches"] = namespace["collect_verified_workload"](self.recipe.probe_port, self.recipe.model,
                requests=self.recipe.workload_requests, concurrency=self.recipe.workload_concurrency,
                timeout=min(300, self.recipe.request_timeout), deadline=time.time() + self._remaining())
        except Exception as exc:
            facts["error_type"] = type(exc).__name__
        if not self.closed.is_set() and self._remaining() > 0:
            self.event("workload_finished", **facts)

    def close(self):
        with self.lock:
            self.closed.set()
            if self.engine_log is not None:
                self.engine_log.close()
                self.engine_log = None
            children = list(reversed(self.children.values()))
            for process in children:
                _kill_group(process)
            for process in children:
                process.wait(timeout=5)
            self.children.clear()


def serve_baseline(frozen, expected_sha256, *, incoming=None, outgoing=None):
    """Serve one authenticated stdin/stdout channel inside the admitted single-node container."""
    if frozen.get("baseline_role") not in ("prefill", "decode"):
        raise ValueError("Single-node channel requires a frozen baseline")
    incoming = sys.stdin.buffer if incoming is None else incoming
    outgoing = sys.stdout if outgoing is None else outgoing
    lock = threading.Lock()

    def emit(name, **facts):
        raw = json.dumps({"type": "event", "name": name, **facts}, separators=(",", ":"), allow_nan=False)
        with lock:
            outgoing.write(raw + "\n")
            outgoing.flush()

    runtime = ContainerSGLang(frozen, expected_sha256, event=emit)
    try:
        emit("ready", role=runtime.recipe.role)
        while not runtime.closed.is_set():
            line = incoming.readline(8193)
            if not line:
                break
            if len(line) > 8192 or not line.endswith(b"\n"):
                raise ValueError("Invalid single-node control frame")
            frame = json.loads(line)
            if frame == {"type": "stop"}:
                break
            if not isinstance(frame, dict) or (
                frame.get("type") != "rehearsal_identify" and frame.get("recipe_sha256") != expected_sha256
            ):
                raise ValueError("Unbound single-node control frame")
            runtime.handle(frame)
    except Exception as exc:
        emit("gateway_error", error_type=type(exc).__name__)
        raise
    finally:
        runtime.close()


def native_transfer_bundle(code, expected=None):
    """Hash the three served files so the Owner and container can freeze the same overlay."""
    folder = code / "mooncake"
    if folder.resolve(strict=True) != folder or not folder.is_dir():
        raise ValueError("Native transfer package is not a dedicated directory")
    names = sorted(path.name for path in folder.iterdir())
    if (len(names) != 3 or "__init__.py" not in names or "libasio.so" not in names
            or not any(re.fullmatch(r"engine\.cpython-310-[a-zA-Z0-9_-]{3,48}\.so", name) for name in names)):
        raise ValueError("Expected a CPython 3.10 engine, libasio and package initializer")
    hashes, identities = {}, {}
    for name in names:
        path = folder / name
        stat = path.stat()
        limit = 65536 if name == "__init__.py" else 96 * 1024**2
        if path.is_symlink() or not path.is_file() or not 0 < stat.st_size <= limit:
            raise ValueError("Invalid native transfer package member")
        h = hashlib.sha256()
        with path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            seen = 0
            for block in iter(lambda: stream.read(1024**2), b""):
                seen += len(block)
                if seen > limit:
                    raise ValueError("Native transfer package exceeds its reviewed size")
                h.update(block)
            after = os.fstat(stream.fileno())
        current = path.stat()
        keys = ("st_dev", "st_ino", "st_size", "st_mtime_ns", "st_ctime_ns")
        if (not os.path.samestat(stat, opened) or seen != stat.st_size
                or any(getattr(opened, k) != getattr(after, k) or getattr(stat, k) != getattr(current, k) for k in keys)):
            raise ValueError("Native transfer package changed during review")
        hashes[name] = h.hexdigest()
        if name.endswith(".so"):
            identities[name] = (stat.st_dev, stat.st_ino)
    checksum = hashlib.sha256(json.dumps(hashes, separators=(",", ":"), sort_keys=True).encode("ascii")).hexdigest()
    if expected is not None and checksum != expected:
        raise ValueError("Native transfer package differs from the frozen digest")
    return checksum, identities


def mapped_transfer_processes(engine_pid, identities, proc=Path("/proc")):
    """Count actual engine descendants with both reviewed ELF objects mapped executable."""
    by_parent = {}
    for entry in proc.iterdir():
        if not entry.name.isdecimal():
            continue
        try:
            parent = re.search(r"^PPid:\s+(\d+)\s*$", (entry / "status").read_text(), re.MULTILINE)
        except FileNotFoundError:
            continue
        if parent:
            by_parent.setdefault(int(parent[1]), []).append(int(entry.name))
    pending, seen, verified = [engine_pid], set(), 0
    while pending:
        pid = pending.pop()
        if pid in seen or len(seen) >= 1024:
            raise ValueError("Ambiguous or excessive engine process tree")
        seen.add(pid)
        pending.extend(by_parent.get(pid, []))
        try:
            with (proc / str(pid) / "maps").open("rb") as stream:
                content = stream.read(8 * 1024**2 + 1)
        except (FileNotFoundError, ProcessLookupError):
            continue
        if len(content) > 8 * 1024**2:
            raise ValueError("Engine map inventory exceeds the inspection limit")
        mapped = set()
        for line in content.decode("utf-8", errors="replace").splitlines():
            fields = line.split(maxsplit=5)
            if len(fields) != 6 or "x" not in fields[1]:
                continue
            path = fields[5].removesuffix(" (deleted)")
            name = path.rsplit("/", 1)[-1]
            if not (name in identities or "/mooncake/" in path and re.match(r"(?:engine(?:\.cpython-[\w-]+)?|libasio)\.so\b", name)):
                continue
            major, minor = (int(n, 16) for n in fields[3].split(":"))
            if path != fields[5] or identities.get(name) != (os.makedev(major, minor), int(fields[4])):
                raise ValueError("An engine process mapped a different native transfer library")
            mapped.add(name)
        if mapped == set(identities):
            verified += 1
    return verified
