"""One fixed CPU request and response inside the original, isolated PD carriers."""

import base64
import hashlib
import inspect
import json
import os
import re
import select
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

from . import fleet_worker as worker
from .pd_lanes import RelayLanePolicy
from .pd_relay import FRAME_BYTES

PACKET_BYTES = FRAME_BYTES // 8
PHASE_ROLE = {"offer": "prefill", "reply": "decode", "confirm": "prefill"}


def binding(scope, challenge):
    return hashlib.sha256(
        (
            "pilot-pd-carrier-v1/"
            + "/".join(scope[k] for k in ("task_id", "plan_digest", "review_digest"))
            + "/"
            + challenge
        ).encode("ascii")
    ).hexdigest()


def packet(kind, bound, seed, original):
    if kind not in ("offer", "reply") or len(seed) != 16:
        raise ValueError("Invalid fixed carrier payload")
    prefix = b"pilot-pd-cpu-v1/" + kind.encode() + bytes.fromhex(bound) + seed + original
    return seed + hashlib.shake_256(prefix).digest(PACKET_BYTES - len(seed))


def unpack(encoded):
    if not isinstance(encoded, str) or len(encoded) != 4 * ((PACKET_BYTES + 2) // 3):
        raise ValueError("Invalid fixed carrier frame length")
    data = base64.b64decode(encoded, validate=True)
    if len(data) != PACKET_BYTES or base64.b64encode(data).decode("ascii") != encoded:
        raise ValueError("Invalid fixed carrier frame encoding")
    return data


def validate_step(scope, body, now):
    if type(scope) is not dict or type(body) is not dict:
        raise ValueError("Invalid scoped carrier operation")
    step, challenge, end = (body.get(k) for k in ("step", "challenge", "deadline"))
    if (
        not isinstance(step, str)
        or step not in PHASE_ROLE
        or PHASE_ROLE[step] != scope.get("role")
        or not isinstance(challenge, str)
        or not re.fullmatch("[0-9a-f]{32}", challenge)
        or type(end) is not int
        or not 0 < end - now <= 90
        or set(body) != ({"step", "challenge", "deadline"} | (set() if step == "offer" else {"packet"}))
    ):
        raise ValueError("Invalid scoped carrier operation")
    if step != "offer":
        unpack(body["packet"])
    return step, challenge, end


def read_packet(stream):
    raw = stream.readline(6001)
    if not raw.endswith(b"\n") or len(raw) > 6000:
        raise ValueError("Incomplete fixed carrier packet")
    return unpack(raw[:-1].decode("ascii"))


def receive(sock):
    raw = bytearray()
    while len(raw) < PACKET_BYTES:
        part = sock.recv(PACKET_BYTES - len(raw))
        if not part:
            raise ValueError("CPU test workload closed before receipt")
        raw.extend(part)
    return bytes(raw)


def guest():
    role, bound, port_text, end_text = sys.argv[1:]
    port, end = int(port_text), int(end_text)
    if (
        role not in ("prefill", "decode")
        or re.fullmatch("[0-9a-f]{64}", bound) is None
        or not 1024 <= port <= 65535
        or not 0 < end - time.time() <= 90
        or os.geteuid() != 65534
        or {n for _, n in socket.if_nameindex()} != {"lo"}
        or not os.path.isfile("/.dockerenv")
        or not os.path.samestat(os.stat("/proc/1/ns/net"), os.stat("/proc/self/ns/net"))
    ):
        raise ValueError("An active, private CPU carrier is required")
    signal.alarm(max(1, int(end - time.time()) + 1))
    address = ("127.0.0.2" if role == "prefill" else "127.0.0.3", port)

    def report(step, sent, received, forward):
        info = os.stat("/proc/self/ns/net")
        result = {
            "step": step,
            "binding": bound,
            "port": port,
            "bytes": PACKET_BYTES,
            "netns": [info.st_dev, info.st_ino],
            "sent": hashlib.sha256(sent).hexdigest() if sent else None,
            "received": hashlib.sha256(received).hexdigest() if received else None,
        }
        if forward is not None:
            result["packet"] = base64.b64encode(forward).decode("ascii")
        print(json.dumps(result, separators=(",", ":")), flush=True)

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.settimeout(max(0.1, end - time.time()))
        listener.bind(address)
        listener.listen(1)
        with socket.create_connection(address, timeout=max(0.1, end - time.time())) as client:
            server, source = listener.accept()
            with server:
                if source != client.getsockname() or server.getsockname() != address:
                    raise ValueError("Unexpected fixed carrier TCP connection")
                server.settimeout(max(0.1, end - time.time()))
                if role == "prefill":
                    request = packet("offer", bound, os.urandom(16), b"")
                    client.sendall(request)
                    sent = receive(server)
                    report("offer", request, None, sent)
                    response = read_packet(sys.stdin.buffer)
                    if response != packet(
                        "reply", bound, response[:16], hashlib.sha256(request).digest()
                    ):
                        raise ValueError("Response belongs to another carrier request")
                    server.sendall(response)
                    actual = receive(client)
                    if actual != response:
                        raise ValueError("Prefill TCP workload received a different response")
                    report("confirm", request, actual, None)
                else:
                    relay_input = read_packet(sys.stdin.buffer)
                    if relay_input != packet("offer", bound, relay_input[:16], b""):
                        raise ValueError("Request belongs to another carrier probe")
                    client.sendall(relay_input)
                    actual = receive(server)
                    if actual != relay_input:
                        raise ValueError("Decode TCP workload received a different request")
                    reply = packet("reply", bound, os.urandom(16), hashlib.sha256(actual).digest())
                    server.sendall(reply)
                    report("reply", reply, actual, receive(client))


def _program():
    imports = "import base64,hashlib,json,os,re,signal,socket,sys,time\n"
    parts = [inspect.getsource(fn) for fn in (packet, unpack, read_packet, receive, guest)]
    return imports + "PACKET_BYTES=" + str(PACKET_BYTES) + "\n" + "\n".join(parts) + "\nguest()"


def _stop(proc):
    try:
        proc.stdin.close()
    except (OSError, ValueError):
        pass
    try:
        proc.wait(timeout=1)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=2)
    finally:
        proc.stdout.close()


def _report(proc, until):
    data = bytearray()
    while len(data) <= 8192:
        left = until - time.time()
        if left <= 0 or not select.select([proc.stdout], [], [], left)[0]:
            raise TimeoutError("Original carrier did not produce a receipt")
        block = os.read(proc.stdout.fileno(), 8193 - len(data))
        if not block:
            raise ValueError("Original carrier process closed")
        data.extend(block)
        if b"\n" in data:
            if data.count(b"\n") != 1 or data[-1:] != b"\n" or len(data) > 8192:
                raise ValueError("Unexpected carrier output")
            return json.loads(data)
    raise ValueError("Carrier receipt exceeds the fixed budget")


def active(state, task_id):
    from .pd_site_docker import _read

    path = Path(state) / "lane-probes" / (task_id + ".json")
    if not path.exists():
        return False
    record = _read(path)
    return record["phase"] in {"executing", "offered"} and time.time() <= record["deadline"] + 2


def _check_output(report, step, bound, port):
    fields = {"step", "binding", "port", "bytes", "netns", "sent", "received"} | (
        {"packet"} if step != "confirm" else set()
    )
    if (
        not isinstance(report, dict)
        or set(report) != fields
        or report["step"] != step
        or report["binding"] != bound
        or type(report["port"]) is not int
        or report["port"] != port
        or type(report["bytes"]) is not int
        or report["bytes"] != PACKET_BYTES
        or not isinstance(report["netns"], list)
        or len(report["netns"]) != 2
        or any(type(n) is not int or n <= 0 for n in report["netns"])
        or not isinstance(report["sent"], str)
        or re.fullmatch("[0-9a-f]{64}", report["sent"]) is None
        or (
            report["received"] is not None
            if step == "offer"
            else not isinstance(report["received"], str) or re.fullmatch("[0-9a-f]{64}", report["received"]) is None
        )
    ):
        raise ValueError("Invalid fixed carrier receipt")
    if (
        "packet" in report
        and hashlib.sha256(unpack(report["packet"])).hexdigest() != report["sent"]
    ):
        raise ValueError("Forwarded carrier packet differs from the sender receipt")


class CarrierProbe:
    """Each transaction has one bounded challenge and no selectable destination or guest command."""

    def __init__(self, backend):
        self.backend = backend
        self.waiting = {}
        self.lock = threading.Lock()

    def _release(self, key):
        with self.lock:
            item = self.waiting.pop(key, None)
        if item:
            process, timer = item
            timer.cancel()
            _stop(process)

    def run(self, scope, body, until):
        from .pd_site_docker import (
            _holder,
            _local_path,
            _node_lock,
            _private,
            _read,
            _relay_lock,
            _unused_namespace,
        )

        step, challenge, end = validate_step(scope, body, time.time())
        limit = min(until, end)
        bound = binding(scope, challenge)
        payload = unpack(body["packet"]) if step != "offer" else None
        if step == "reply" and payload != packet("offer", bound, payload[:16], b""):
            raise ValueError("Foreign request packet")
        backend = self.backend
        task = scope["task_id"]
        path = backend._relay_path(task)
        with _relay_lock(path.with_suffix(".lock")):
            record = _read(path)
            if (
                record["phase"] != "running"
                or any(record.get(k) != v for k, v in scope.items())
                or record["deadline"] < end
            ):
                raise ValueError("CPU probe requires its original reviewed carrier")
            approved = backend.state / "docker-approved" / (task + ".json")
            profile = _read(approved, root_owned=True)
            _, _, recipe = backend._approval(scope, profile["recipe"])
            with _node_lock(_local_path(record["root"]), scope["executor_epoch"]):
                backend._daemon(record["daemon"])
                ident = _holder(backend.docker, profile, scope, end)
                if ident != record["id"] or backend._relay_find(record)["Id"] != ident:
                    raise ValueError("CPU probe carrier was replaced")
                _unused_namespace(backend.docker, record)
                peers = {n["role"]: n for n in recipe["peers"]}
                port = peers["prefill"]["ports"]["bootstrap"]
                control = {
                    p for n in peers.values() for k, p in n["ports"].items() if k != "bootstrap"
                }
                if (
                    RelayLanePolicy(control_ports=control, data_ports=[port]).lane_for(port)
                    != "data"
                ):
                    raise ValueError("CPU probe endpoint overlaps an engine port")
                folder = backend.state / "lane-probes"
                folder.mkdir(mode=0o700, exist_ok=True)
                _private(folder, directory=True)
                journal = folder / (task + ".json")
                original = _read(journal) if journal.exists() else None
                key = (task, challenge)
                recent = [v for v in (original or {}).get("recent", []) if v[1] + 2 >= time.time()]
                if step != "confirm":
                    if (
                        active(backend.state, task)
                        or any(v[0] == challenge for v in recent)
                        or len(recent) >= 8
                    ):
                        raise ValueError(
                            "Another CPU probe holds the carrier or this challenge was consumed"
                        )
                    recent.append([challenge, end])
                if step == "confirm" and (
                    not original
                    or original["challenge"] != challenge
                    or original["phase"] != "offered"
                    or original["deadline"] != end
                    or original["carrier_id"] != ident
                    or payload
                    != packet("reply", bound, payload[:16], bytes.fromhex(original["sent"]))
                ):
                    raise ValueError("CPU response differs from the original Prefill session")
                receipt = {
                    "challenge": challenge,
                    "deadline": end,
                    "carrier_id": ident,
                    "phase": "executing",
                    "recent": recent,
                }
                worker.atomic(journal, receipt)
                if step == "confirm":
                    with self.lock:
                        item = self.waiting.pop(key, None)
                    if not item:
                        raise ValueError("Original Prefill CPU session is unavailable")
                    proc, timer = item
                    timer.cancel()
                else:
                    if limit <= time.time():
                        raise TimeoutError("CPU probe RPC expired")
                    argv = [
                        "docker",
                        "--host",
                        "unix:///var/run/docker.sock",
                        "container",
                        "exec",
                        "--interactive",
                        "--user",
                        "65534:65534",
                        ident,
                        "python3",
                        "-I",
                        "-S",
                        "-B",
                        "-c",
                        _program(),
                        scope["role"],
                        bound,
                        str(port),
                        str(end),
                    ]
                    proc = subprocess.Popen(
                        argv,
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.DEVNULL,
                    )
                try:
                    if payload is not None:
                        proc.stdin.write(body["packet"].encode("ascii") + b"\n")
                        proc.stdin.flush()
                    report = _report(proc, limit)
                    _check_output(report, step, bound, port)
                    if (
                        payload is not None
                        and report["received"] != hashlib.sha256(payload).hexdigest()
                    ):
                        raise ValueError("Received bytes differ from the forwarded payload")
                    if step == "confirm" and (
                        report["netns"] != original["netns"] or report["sent"] != original["sent"]
                    ):
                        raise ValueError("CPU response came from a different Prefill session")
                    receipt.update(
                        phase="offered" if step == "offer" else "complete",
                        **{k: report[k] for k in ("sent", "received", "netns")},
                    )
                    if step == "offer":
                        timer = threading.Timer(
                            max(0.1, end - time.time() + 1), self._release, args=(key,)
                        )
                        timer.daemon = True
                        with self.lock:
                            if len(self.waiting) >= 8:
                                raise ValueError("Concurrent carrier CPU probe limit reached")
                            self.waiting[key] = (proc, timer)
                        try:
                            timer.start()
                        except BaseException:
                            self._release(key)
                            raise
                        proc = None
                    worker.atomic(journal, receipt)
                    return {**report, "carrier_id": ident}
                finally:
                    if proc is not None:
                        _stop(proc)
