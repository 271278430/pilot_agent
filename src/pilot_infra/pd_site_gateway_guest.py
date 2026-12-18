"""Forward reviewed TCP listeners inside one task's isolated Docker holder."""

import json
import os
import queue
import re
import select
import signal
import socket
import struct
import sys
import threading
import time
import uuid

from .pd_relay import WindowedRelay


class SocketGateway:
    def __init__(self, role, ports, capture, *, clock=time.time):
        self.role = role
        self.peer = "decode" if role == "prefill" else "prefill"
        self.ports = ports
        self.capture = capture
        self.clock = clock
        self.events = queue.Queue(512)
        self.waiting = {}
        self.ids = set()
        self.listeners = []
        self.accept_threads = []
        self.closed = threading.Event()
        self.failed = False
        self.lock = threading.RLock()
        self.relay = WindowedRelay(self.emit, max_connections=32, max_streams=256, window_frames=1)

    def emit(self, frame):
        with self.lock:
            if self.closed.is_set():
                return
            try:
                if frame["type"] not in ("open", "ready"):
                    self.capture({"kind": "traffic", "outbound": True, "frame": frame})
                self.events.put_nowait({"frame": frame})
            except Exception:
                self.failed = True
                raise

    def listen(self):
        try:
            with self.lock:
                if self.closed.is_set():
                    raise ValueError("Gateway is closed")
                for rank, ports in enumerate(self.ports[self.peer]):
                    for service, endpoint in ports.items():
                        sock = socket.socket()
                        self.listeners.append(sock)
                        sock.bind(tuple(endpoint))
                        sock.listen(8)
                        sock.settimeout(0.1)
                        thread = threading.Thread(target=self.accept, args=(sock, rank, service), daemon=True)
                        thread.start()
                        self.accept_threads.append(thread)
        except Exception:
            self.close()
            raise

    def accept(self, listener, rank, service):
        while not self.closed.is_set():
            try:
                conn, _ = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                if not self.closed.is_set():
                    self.failed = True
                return
            try:
                self.claim(uuid.uuid4().hex, self.role, rank, service, conn)
            except Exception:
                conn.close()
                if not self.closed.is_set():
                    self.failed = True
                return

    def claim(self, ident, origin, rank, service, conn):
        with self.lock:
            if self.closed.is_set() or ident in self.ids or len(self.ids) >= 256 or len(self.waiting) >= 32:
                raise ValueError("Inactive or repeated gateway stream")
            self.ids.add(ident)
            local, peer = list(conn.getsockname()), list(conn.getpeername())
            event = {"kind": "connection", "id": ident, "origin": origin, "destination_rank": rank, "service": service,
                     "local": local, "peer": peer}
            self.capture(event)
            self.waiting[ident] = (conn, event, False)
            self.events.put_nowait({"claim": event})

    def confirm(self, ident):
        with self.lock:
            conn, claim, confirmed = self.waiting[ident]
            if confirmed:
                raise ValueError("Gateway flow was already confirmed")
            if claim["origin"] == self.role:
                self.waiting[ident] = (conn, claim, True)
                self.emit({"type": "open", "id": ident, "rank": claim["destination_rank"], "service": claim["service"]})
            else:
                self.relay.attach(ident, conn, on_registered=lambda: self.emit({"type": "ready", "id": ident}))
                del self.waiting[ident]

    def incoming(self, frame):
        if type(frame) is not dict or not isinstance(frame.get("id"), str) or not re.fullmatch("[0-9a-f]{32}", frame["id"]):
            raise ValueError("Unrecognized authenticated gateway frame")
        kind, ident = frame["type"], frame["id"]
        if kind == "open":
            if (set(frame) != {"type", "id", "rank", "service"} or type(frame["rank"]) is not int or frame["rank"] not in (0, 1)
                    or frame["service"] not in ("manager", "rpc", "data") or ident in self.ids):
                raise ValueError("Invalid destination for model gateway stream")
            endpoint = self.ports[self.role][frame["rank"]][frame["service"]]
            conn = socket.create_connection(tuple(endpoint), timeout=2)
            try:
                conn.settimeout(None)
                self.claim(ident, self.peer, frame["rank"], frame["service"], conn)
            except Exception:
                conn.close()
                raise
        elif kind == "ready":
            with self.lock:
                conn, claim, confirmed = self.waiting[ident]
                if set(frame) != {"type", "id"} or not confirmed or claim["origin"] != self.role:
                    raise ValueError("Unexpected peer connection admission")
                self.relay.attach(ident, conn)
                del self.waiting[ident]
        else:
            with self.lock:
                if self.closed.is_set() or ident not in self.relay.used_ids or kind == "close":
                    raise ValueError("Aborted or unknown gateway stream")
                self.capture({"kind": "traffic", "outbound": False, "frame": frame})
            self.relay.receive(frame)

    def exchange(self, command):
        if self.failed or self.closed.is_set():
            raise ValueError("Original gateway interval is unavailable")
        if set(command) == {"confirmed"}:
            self.confirm(command["confirmed"])
        elif set(command) != {"frame"}:
            raise ValueError("Invalid internal gateway command")
        elif command["frame"] is not None:
            self.incoming(command["frame"])
        try:
            return self.events.get_nowait()
        except queue.Empty:
            return {"frame": None}

    def seal(self):
        with self.lock, self.relay.lock:
            if (self.failed or self.closed.is_set() or self.waiting or not self.events.empty()
                    or any(s["pending"] or s["incoming"] or s["delivering"] for s in self.relay.connections.values())):
                raise ValueError("Gateway has pending traffic")
            for info in self.relay.connections.values():
                conn = info["socket"]
                if not info["local_eof"] and select.select([conn], [], [], 0)[0]:
                    raise ValueError("Gateway has unobserved TCP data or closure")
            self.closed.set()
        self.close()
        self.capture({"kind": "seal"})

    def close(self):
        with self.lock:
            self.closed.set()
            for sock in self.listeners:
                sock.close()
            for sock, _, _ in self.waiting.values():
                sock.close()
            self.waiting.clear()
            self.relay.close()
        for thread in self.accept_threads:
            thread.join()


def gateway_guest():
    spec = json.loads(sys.argv[1])
    if (os.geteuid() != 65534 or {n for _, n in socket.if_nameindex()} != {"lo"}
            or not os.path.isfile("/.dockerenv") or not 0 < spec["deadline"] - time.time() <= 14400):
        raise ValueError("A live isolated model gateway holder is required")
    path = "/dev/shm/pilot-gw-" + spec["request_id"]
    stop_at = time.monotonic() + spec["deadline"] - time.time()
    timer = threading.Timer(max(0, stop_at-time.monotonic()), lambda: os.kill(os.getpid(), signal.SIGTERM))
    timer.daemon = True
    timer.start()
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(path)
    identity = os.stat(path)
    os.chmod(path, 0o666)
    listener.listen(1)
    audit = stream = gateway = None

    def report(value):
        print(json.dumps(value, separators=(",", ":")), flush=True)

    def capture(event):
        if time.monotonic() >= stop_at or time.time() >= spec["deadline"]:
            raise TimeoutError("Expired model gateway")
        audit.sendall(json.dumps(event, separators=(",", ":")).encode("ascii")+b"\n")
        if stream.readline(4) != b"ok\n":
            raise ValueError("Independent gateway observation was lost")

    try:
        def terminate(*_):
            raise SystemExit(1)
        signal.signal(signal.SIGTERM, terminate)
        report({"pid": os.getpid()})
        channel = select.poll()
        channel.register(sys.stdin.fileno(), select.POLLHUP | select.POLLERR)
        while not select.select([listener], [], [], 0.2)[0]:
            if channel.poll(0) or time.monotonic() >= stop_at:
                raise ValueError("Gateway owner disconnected before observer attachment")
        audit, _ = listener.accept()
        _, uid, _ = struct.unpack("3i", audit.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i")))
        if uid != spec["observer_uid"]:
            raise ValueError("Gateway observer credential differs from registration")
        audit.settimeout(4)
        stream = audit.makefile("rb")
        capture({"kind": "attach", "route_sha256": spec["route_sha256"]})
        gateway = SocketGateway(spec["role"], spec["ports"], capture)
        gateway.listen()
        while True:
            raw = sys.stdin.buffer.readline(65537)
            if not raw.endswith(b"\n") or len(raw) > 65536:
                raise ValueError("Incomplete authenticated gateway command")
            command = json.loads(raw)
            if command == {"seal": True}:
                gateway.seal()
                report({"sealed": True})
                break
            report(gateway.exchange(command))
    finally:
        if gateway:
            gateway.close()
        if stream:
            stream.close()
        if audit:
            audit.close()
        listener.close()
        if os.path.samestat(identity, os.stat(path)):
            os.unlink(path)
        timer.cancel()
