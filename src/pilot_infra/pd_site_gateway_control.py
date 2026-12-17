"""Run and identify the fixed gateway in the same enrolled holder as a DP2 engine."""

import hashlib
import inspect
import json
import os
import re
import select
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

from . import fleet_worker, pd_relay, pd_site_gateway_guest
from .pd_attention_dp_native import native_listener_identity
from .pd_model_transport_ports import ROLES, _identity
from .pd_site_gateway import GatewayMeasurements, gateway_socket_pair
from .pd_site_runtime import _read, observe_runtime, runtime_watch

PROTOCOL = "pilot-pd-gateway-stream-v1"
HOLDER_FIELDS = {"profile_sha256", "holder_id", "holder_runtime_sha256", "netns"}


def guest_program():
    source = inspect.getsource(pd_site_gateway_guest)
    return source.replace("from .pd_relay import WindowedRelay", inspect.getsource(pd_relay)) + "\ngateway_guest()\n"


def gateway_profile_sha256(scope, profile):
    fields = {k: scope[k] for k in ("task_id", "plan_digest", "server_id", "role", "node_identity", "executor_epoch")}
    return fleet_worker.digest({**fields, "protocol": PROTOCOL, "holder_id": profile["relay_container_id"],
                                "holder_image": profile["relay_image_digest"], "holder_command": profile["relay_command_digest"],
                                "fixed_gateway": profile["dp_fixed_gateway"],
                                "program_sha256": hashlib.sha256(guest_program().encode()).hexdigest()})


def live_holder(backend, scope, profile, deadline):
    from .pd_site_docker import _holder, _inspect
    from .pd_site_gateway_enrollment import check_live

    holder = _holder(backend.docker, profile, scope, deadline)
    check_live(backend, scope, profile, holder)
    pid = _inspect(backend.docker, "container", holder)["State"]["Pid"]
    ns = (Path("/proc") / str(pid) / "ns/net").stat()
    netns = [ns.st_dev, ns.st_ino]
    ident = observe_runtime({"init_pid": pid, "role_pids": [pid]}, netns)
    if ident["container_id"] != holder:
        raise ValueError("Model gateway holder changed")
    return {"profile_sha256": gateway_profile_sha256(scope, profile), "holder_id": holder,
            "holder_runtime_sha256": ident["runtime_sha256"], "netns": netns}, pid


def route_binding(scope, body):
    expected = {"request_id", "holders", "ranks"}
    if (type(body) is not dict or set(body) != expected or type(body["request_id"]) is not str
            or not re.fullmatch("[0-9a-f]{32}", body["request_id"])
            or any(type(body[k]) is not dict or set(body[k]) != set(ROLES) for k in ("holders", "ranks"))):
        raise ValueError("Incomplete reviewed model gateway route")
    ports = {}
    for role in ROLES:
        holder, ranks = body["holders"][role], body["ranks"][role]
        if (type(holder) is not dict or set(holder) != HOLDER_FIELDS
                or any(type(holder[k]) is not str or not re.fullmatch("[0-9a-f]{64}", holder[k]) for k in HOLDER_FIELDS - {"netns"})
                or type(holder["netns"]) is not list or len(holder["netns"]) != 2 or any(type(i) is not int or i <= 0 for i in holder["netns"])
                or type(ranks) is not list or len(ranks) != 2):
            raise ValueError("Invalid role gateway holder or rank inventory")
        targets = []
        for i, rank in enumerate(ranks):
            if (type(rank) is not dict or type(rank.get("rank")) is not int or rank["rank"] != i
                    or rank["native_init"]["gpu_id"] != i or rank["native_init"]["net_ns"] != holder["netns"][1]
                    or native_listener_identity(rank["native_init"], role, rank) != rank["native_listeners"]):
                raise ValueError("Gateway route differs from the enrolled native listeners")
            targets.append({k: [ROLES[role], v["port"]] for k, v in rank["native_listeners"].items() if k in ("manager", "rpc", "data")})
        if len({ep[1] for row in targets for ep in row.values()}) != 6:
            raise ValueError("Gateway route has an ambiguous role listener")
        ports[role] = targets
    if body["holders"]["prefill"]["holder_id"] == body["holders"]["decode"]["holder_id"]:
        raise ValueError("Each node must have its own gateway holder")
    return fleet_worker.digest({**{k: scope[k] for k in ("task_id", "run_id", "plan_digest", "review_digest")}, **body}), ports


def _guest_pid(backend, holder, inner_pid):
    raw = backend.docker(["container", "top", holder, "-eo", "pid"])
    rows = raw.strip().splitlines()
    if not rows or rows[0].strip() != "PID" or len(rows) > 33:
        raise ValueError("Unbounded gateway holder process inventory")
    found = []
    for line in rows[1:]:
        pid = int(line.strip())
        nspid = re.search(r"^NSpid:\s*([0-9\t ]+)$", _read(Path("/proc")/str(pid)/"status"), re.M)
        if nspid and int(nspid[1].split()[-1]) == inner_pid:
            found.append(pid)
    if len(found) != 1:
        raise ValueError("Isolated gateway host PID could not be identified")
    return found[0]


def recover_guest(backend, record):
    from .pd_site_docker import _inspect

    claim = record.get("dp_gateway_claim")
    if not claim:
        return
    holder = record["dp_gateway_holder"]["holder_id"]
    init = _inspect(backend.docker, "container", holder)["State"]["Pid"]
    raw = backend.docker(["container", "top", holder, "-eo", "pid"]).strip().splitlines()
    if not raw or raw[0].strip() != "PID" or len(raw) > 33:
        raise ValueError("Could not verify the original gateway process inventory")
    matches = []
    for line in raw[1:]:
        pid = int(line.strip())
        try:
            with (Path("/proc")/str(pid)/"cmdline").open("rb") as stream:
                argv = stream.read(131073)
            if len(argv) > 131072 or hashlib.sha256(argv).hexdigest() != claim["command_sha256"]:
                continue
            process = _identity(Path("/proc")/str(pid))
            if (observe_runtime({"init_pid": init, "role_pids": [pid]}, record["dp_gateway_holder"]["netns"])["container_id"] != holder
                    or "dp_gateway_process" in record and (pid != record["dp_gateway_process"]["host_pid"] or process != record["dp_gateway_process"]["process"])):
                raise ValueError("Original gateway process identity changed before recovery")
            matches.append(process)
        except FileNotFoundError:
            continue
    if len(matches) > 1:
        raise ValueError("Ambiguous original gateway processes")
    if matches:
        proc = matches[0]
        stop = ("import hashlib,os,select,signal,sys;from pathlib import Path;"
                "p=int(sys.argv[1]);h=os.pidfd_open(p);base=Path('/proc')/str(p);"
                "sha=hashlib.sha256((base/'cmdline').read_bytes()).hexdigest();"
                "ticks=(base/'stat').read_bytes().rsplit(b')',1)[1].split()[19];"
                "assert sha==sys.argv[2] and int(ticks)==int(sys.argv[3]);"
                "signal.pidfd_send_signal(h,signal.SIGTERM);poll=select.poll();poll.register(h,select.POLLIN);assert poll.poll(4000)")
        backend.docker(["container", "exec", "--user", "65534:65534", holder, "python3", "-I", "-S", "-B", "-c", stop,
                        str(proc["pid"]), claim["command_sha256"], str(proc["start_ticks"])])
    path = Path("/proc")/str(init)/"root/dev/shm"/("pilot-gw-"+claim["request_id"])
    if os.path.lexists(path):
        raise ValueError("Original gateway socket has not been reclaimed")


def verify_program(pid, spec):
    path = Path("/proc") / str(pid) / "cmdline"
    expected = [b"python3", b"-I", b"-S", b"-B", b"-c", guest_program().encode(), json.dumps(spec, sort_keys=True, separators=(",", ":")).encode()]
    with path.open("rb") as stream:
        args = stream.read(131073)
    if len(args) > 131072 or args != b"\x00".join(expected) + b"\x00":
        raise ValueError("Running model gateway differs from its frozen program and route")


def guest_spec(scope, body, route, ports, deadline, uid):
    return {"role": scope["role"], "route_sha256": route, "ports": ports, "request_id": body["request_id"],
            "deadline": deadline, "observer_uid": uid}


def guest_arguments(spec):
    return ["python3", "-I", "-S", "-B", "-c", guest_program(), json.dumps(spec, sort_keys=True, separators=(",", ":"))]


def observed_flow(event, gateway, role, ranks, ports):
    if (set(event) != {"kind", "id", "origin", "destination_rank", "service", "local", "peer"}
            or event["kind"] != "connection" or type(event["destination_rank"]) is not int or event["destination_rank"] not in (0, 1)
            or event["origin"] not in ROLES or event["service"] not in ("manager", "rpc", "data")):
        raise ValueError("Invalid gateway socket enrollment")
    destination = "decode" if event["origin"] == "prefill" else "prefill"
    endpoint = event["local"] if role == event["origin"] else event["peer"]
    if endpoint != ports[destination][event["destination_rank"]][event["service"]]:
        raise ValueError("Gateway socket does not match its enrolled listener")
    proof = gateway_socket_pair(gateway["host_pid"], [r["host_pid"] for r in ranks], event["local"], event["peer"])
    process = proof["engine_process"]
    if (proof["gateway_process"] != gateway["process"] or any(ranks[proof["rank"]]["native_init"][k] != v for k, v in process.items())):
        raise ValueError("Gateway TCP stream belongs to another process generation")
    return proof


def _read_report(proc, deadline):
    raw = bytearray()
    while len(raw) <= 65536:
        left = min(deadline-time.monotonic(), 4)
        if left <= 0 or not select.select([proc.stdout], [], [], left)[0]:
            raise TimeoutError("Isolated gateway reply expired")
        chunk = os.read(proc.stdout.fileno(), 65537-len(raw))
        if not chunk:
            raise ValueError("Isolated model gateway closed")
        raw.extend(chunk)
        if b"\n" in raw:
            if raw.count(b"\n") != 1 or not raw.endswith(b"\n"):
                raise ValueError("Unframed gateway reply")
            return json.loads(raw)
    raise ValueError("Oversized model gateway reply")


class GatewayControl:
    def __init__(self, backend, scope, body, record, profile):
        self.scope, self.request = dict(scope), body
        self.route, ports = route_binding(scope, body)
        self.ports = ports
        self.deadline = record["deadline"]
        self.sequence, self.previous, self.closed_receipt = 0, None, None
        role = scope["role"]
        self.ranks = body["ranks"][role]
        self.measured = GatewayMeasurements(role)
        self.resources = ExitStack()
        self.stopped = False
        holder, init = live_holder(backend, scope, profile, self.deadline)
        if holder != record.get("dp_gateway_holder") or holder != body["holders"][role]:
            raise ValueError("Gateway holder differs from this run's launch")
        engine = backend._owned(record, role, record["components"][role]["id"])
        self.pids = [r["host_pid"] for r in self.ranks]
        self.role = role
        spec = guest_spec(scope, body, self.route, ports, self.deadline, profile["capture"]["observer_uid"])
        try:
            self.engine = self.resources.enter_context(runtime_watch({"init_pid": engine["State"]["Pid"], "role_pids": self.pids}, holder["netns"]))
            if self.engine()["container_id"] != engine["Id"]:
                raise ValueError("Gateway model processes differ from the launched engine")
            self.proc = subprocess.Popen(["docker", "--host", "unix:///var/run/docker.sock", "container", "exec", "--interactive",
                                          "--user", "65534:65534", holder["holder_id"], *guest_arguments(spec)],
                                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0)
            self.resources.callback(self._stop_guest)
            intro = _read_report(self.proc, time.monotonic()+4)
            pid = _guest_pid(backend, holder["holder_id"], intro["pid"])
            self.holder = self.resources.enter_context(runtime_watch({"init_pid": init, "role_pids": [pid]}, holder["netns"]))
            if self.holder()["container_id"] != holder["holder_id"]:
                raise ValueError("Gateway left its registered holder")
            verify_program(pid, spec)
            self.gateway = {**holder, "holder_init_pid": init, "host_pid": pid, "process": _identity(Path("/proc")/str(pid)),
                            "program_sha256": hashlib.sha256(guest_program().encode()).hexdigest()}
        except BaseException:
            self.abort()
            raise

    def _stop_guest(self):
        self.proc.stdin.close()
        try:
            self.proc.wait(timeout=1)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=3)
        finally:
            self.proc.stdout.close()

    def abort(self):
        self.stopped = True
        self.resources.close()

    def check(self):
        if (self.stopped or time.time() >= self.deadline or self.proc.poll() is not None
                or self.holder()["container_id"] != self.gateway["holder_id"]
                or self.engine()["container_id"] == self.gateway["holder_id"]):
            raise ValueError("Model gateway scope is no longer live")

    def rpc(self, command):
        self.check()
        self.proc.stdin.write(json.dumps(command, separators=(",", ":"), allow_nan=False).encode()+b"\n")
        return _read_report(self.proc, time.monotonic()+4)

    def exchange(self, body):
        if (set(body) != {"request_id", "route_sha256", "sequence", "frame"} or body["request_id"] != self.request["request_id"]
                or body["route_sha256"] != self.route or type(body["sequence"]) is not int or self.stopped):
            raise ValueError("Foreign gateway exchange")
        sequence = body["sequence"]
        if sequence == self.sequence-1 and self.previous and self.previous[0] == body:
            return self.previous[1]
        if sequence != self.sequence or sequence >= 200000:
            raise ValueError("Missing or repeated gateway exchange")
        try:
            frame = body["frame"]
            if frame is not None and frame["type"] not in ("open", "ready"):
                self.measured.observe(frame, outbound=False)
            reply = self.rpc({"frame": frame})
            while "claim" in reply:
                e = reply["claim"]
                pair = observed_flow(e, self.gateway, self.role, self.ranks, self.ports)
                self.measured.register(e["id"], e["origin"], e["destination_rank"], e["service"], pair)
                reply = self.rpc({"confirmed": e["id"]})
            output = reply["frame"]
            if output is not None and output["type"] not in ("open", "ready"):
                self.measured.observe(output, outbound=True)
            answer = {**body, "frame": output}
            self.previous = body, answer
            self.sequence += 1
            return answer
        except BaseException:
            self.abort()
            raise

    def close(self, body):
        if body != {"request_id": self.request["request_id"], "route_sha256": self.route}:
            raise ValueError("Foreign gateway seal")
        if self.closed_receipt:
            return self.closed_receipt
        try:
            if self.rpc({"seal": True}) != {"sealed": True}:
                raise ValueError("Guest failed to seal its original streams")
            receipt = {"protocol": PROTOCOL, "scope": self.scope, **body, "gateway": self.gateway, "streams": self.measured.streams()}
            self.closed_receipt = {**body, "closed": True, "gateway_receipt": receipt}
            return self.closed_receipt
        finally:
            self.abort()
