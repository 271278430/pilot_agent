"""Independently read the fixed holder gateway's flow events in the enrolled Linux process generation."""

import hashlib
import json
import os
import socket
import struct
import threading
import time
from contextlib import ExitStack
from pathlib import Path

from .pd_model_transport_ports import _identity
from .pd_site_capture import _write_once
from .pd_site_gateway import GatewayMeasurements
from .pd_site_gateway_control import (
    PROTOCOL,
    guest_program,
    guest_spec,
    observed_flow,
    route_binding,
    verify_program,
)
from .pd_site_runtime import runtime_watch

GATEWAY_UID = 65534


class GatewayObservation:
    def __init__(self, capture, body):
        self.capture = capture
        self.scope = capture.scope
        self.finished = threading.Event()
        self.attached = threading.Event()
        self.receipt = None
        self.sealed = False
        self.resources = ExitStack()
        self.body = body
        role = self.scope["role"]
        material = {k: body[k] for k in ("request_id", "holders", "ranks")}
        if (set(body) != {"request_id", "holders", "ranks", "route_sha256", "gateway"} or body["request_id"] != capture.marker
                or not capture.frozen or capture.frozen["pd_dp_protocol"] != "attention_dp2_gateway_v1" or capture.closed
                or body["ranks"][role] != capture.before["ranks"]):
            raise ValueError("Gateway observer requires its own original request and native ranks")
        self.route, self.ports = route_binding(self.scope, material)
        gateway, holder = body["gateway"], body["holders"][role]
        if (self.route != body["route_sha256"] or type(gateway) is not dict
                or set(gateway) != {*holder, "host_pid", "holder_init_pid", "process", "program_sha256"}
                or any(gateway[k] != v for k, v in holder.items())
                or gateway["program_sha256"] != hashlib.sha256(guest_program().encode()).hexdigest()
                or holder["profile_sha256"] != capture.frozen["dp_gateway_profile_sha256"]
                or holder["netns"] != capture.frozen["engine_netns"] or holder["holder_id"] == capture.frozen["engine_identity"]["container_id"]):
            raise ValueError("Gateway differs from the reviewed holder or deployed program")
        self.gateway = gateway
        self.ranks = capture.before["ranks"]
        self.measured = GatewayMeasurements(role)
        self.spec = guest_spec(self.scope, material, self.route, self.ports, capture.lease, os.geteuid())
        self.socket = self.resources.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM))
        try:
            init, pid = gateway["holder_init_pid"], gateway["host_pid"]
            self.original = self.resources.enter_context(runtime_watch({"init_pid": init, "role_pids": [init]}, holder["netns"]))
            self.generation = self.resources.enter_context(runtime_watch({"init_pid": init, "role_pids": [pid]}, holder["netns"]))
            self.check()
            self.socket.settimeout(3)
            self.socket.connect(str(Path("/proc")/str(pid)/"root/dev/shm"/("pilot-gw-"+capture.marker)))
            actual, uid, _ = struct.unpack("3i", self.socket.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i")))
            if (actual, uid) != (pid, GATEWAY_UID):
                raise ValueError("Gateway Unix peer differs from the original holder process")
            self.socket.settimeout(max(0.1, capture.lease-time.time()))
            self.stream = self.resources.enter_context(self.socket.makefile("rb"))
            self.thread = threading.Thread(target=self.observe, daemon=True)
            self.thread.start()
            if not self.attached.wait(4) or self.finished.is_set():
                raise ValueError("Missing credentialed gateway attachment")
        except BaseException:
            self.close()
            raise

    def check(self):
        g = self.gateway
        if (time.time() >= self.capture.lease or self.capture.generation() != self.capture.frozen["engine_identity"]
                or self.original() != {"container_id": g["holder_id"], "runtime_sha256": g["holder_runtime_sha256"]}
                or self.generation()["container_id"] != g["holder_id"] or _identity(Path("/proc")/str(g["host_pid"])) != g["process"]):
            raise ValueError("Gateway or models left the originally reviewed process generation")
        verify_program(g["host_pid"], self.spec)

    def observe(self):
        try:
            while time.time() < self.capture.lease:
                raw = self.stream.readline(65537)
                if not raw.endswith(b"\n") or len(raw) > 65536:
                    raise ValueError("Incomplete gateway observation")
                event = json.loads(raw)
                kind = event["kind"]
                if not self.attached.is_set():
                    if event != {"kind": "attach", "route_sha256": self.route}:
                        raise ValueError("Gateway tap belongs to another route")
                    self.check()
                    self.attached.set()
                elif kind == "connection":
                    self.check()
                    pair = observed_flow(event, self.gateway, self.scope["role"], self.ranks, self.ports)
                    self.measured.register(event["id"], event["origin"], event["destination_rank"], event["service"], pair)
                elif kind == "traffic" and set(event) == {"kind", "outbound", "frame"} and type(event["outbound"]) is bool:
                    self.measured.observe(event["frame"], outbound=event["outbound"])
                elif event == {"kind": "seal"}:
                    self.check()
                    self.receipt = {"protocol": PROTOCOL, "scope": self.scope, "request_id": self.capture.marker,
                                    "route_sha256": self.route, "gateway": self.gateway, "streams": self.measured.streams()}
                    _write_once(self.capture.folder, "dp-gateway-window.json", self.receipt)
                    self.socket.sendall(b"ok\n")
                    self.sealed = True
                    return
                else:
                    raise ValueError("Unrecognized gateway observation")
                self.socket.sendall(b"ok\n")
        except (OSError, ValueError, KeyError, TypeError, RuntimeError):
            self.receipt = None
            try:
                self.socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        finally:
            self.finished.set()

    def close(self):
        try:
            self.socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        if hasattr(self, "thread") and self.thread is not threading.current_thread():
            self.thread.join(timeout=3)
        self.resources.close()
