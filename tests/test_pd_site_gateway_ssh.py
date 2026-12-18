import base64
import hashlib
import json
import socket
import threading
import time
from collections import deque
from contextlib import ExitStack

import paramiko
import pytest

from pilot_infra import pd_site_gateway_control as control
from pilot_infra.pd_site_gateway import GatewayMeasurements
from pilot_infra.pd_site_gateway_guest import SocketGateway
from pilot_infra.pd_transfer_probe import OK
from tests.test_pd_site_gateway import write


class LocalSSH(paramiko.ServerInterface):
    def __init__(self, key):
        self.key = key

    def check_auth_publickey(self, username, key):
        return paramiko.AUTH_SUCCESSFUL if username == "site-test" and key == self.key else paramiko.AUTH_FAILED

    def check_channel_request(self, kind, chanid):
        return paramiko.OPEN_SUCCEEDED if kind == "session" else paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED


def service_channel(stack, host_key, client_key, handle, cleanup):
    peer, client = socket.socketpair()
    server = stack.enter_context(paramiko.Transport(peer))
    server.add_server_key(host_key)
    owner = stack.enter_context(paramiko.Transport(client))
    done = threading.Event()
    errors = []
    def service():
        try:
            server.start_server(server=LocalSSH(client_key))
            channel = server.accept(5)
            if channel is None:
                raise ValueError("Missing authenticated test SSH channel")
            with channel, channel.makefile("rb") as stream:
                for raw in stream:
                    response = handle(json.loads(raw))
                    channel.sendall(json.dumps(response).encode()+b"\n")
        except (OSError, EOFError, paramiko.SSHException):
            pass
        except Exception as error:
            errors.append(error)
        finally:
            cleanup()
            done.set()
    thread = threading.Thread(target=service, daemon=True)
    thread.start()
    owner.connect(hostkey=host_key, username="site-test", pkey=client_key)
    channel = stack.enter_context(owner.open_session(timeout=5))
    stream = stack.enter_context(channel.makefile("rb"))
    channel.settimeout(5)
    def call(message):
        channel.sendall(json.dumps(message).encode()+b"\n")
        data = stream.readline(131073)
        if not data:
            raise ValueError(f"Local gateway SSH closed: {errors}")
        return json.loads(data)
    return call, channel, done, errors


def reserve_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.mark.parametrize("disconnect", [False, True])
def test_two_authenticated_ssh_services_forward_and_fence_the_original_tcp_stream(monkeypatch, disconnect):
    client_key = paramiko.RSAKey.generate(2048)
    with ExitStack() as stack:
        engines = {}
        for role in ("prefill", "decode"):
            sock = stack.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            sock.listen()
            sock.settimeout(5)
            engines[role] = sock
        proxies = {role: reserve_port() for role in engines}

        def cpu_connection(event, _gateway, role, _ranks, _ports):
            return {"rank": 0, "gateway_endpoint": event["local"], "engine_endpoint": event["peer"]}

        monkeypatch.setattr(control, "observed_flow", cpu_connection)
        owners, channel, finished, failures, observers = {}, {}, {}, {}, {}
        marker, route = "c"*32, "d"*64
        for role, peer in (("prefill", "decode"), ("decode", "prefill")):
            ports = {role: [{"data": list(engines[role].getsockname())}], peer: [{"data": ["127.0.0.1", proxies[role]]}]}
            independent = observers[role] = GatewayMeasurements(role)
            def observe(event, role=role, measurement=independent):
                if event["kind"] == "connection":
                    measurement.register(event["id"], event["origin"], event["destination_rank"], event["service"],
                                         cpu_connection(event, None, role, None, None))
                elif event["kind"] == "traffic":
                    measurement.observe(event["frame"], outbound=event["outbound"])
            node = SocketGateway(role, ports, observe)
            gate = control.GatewayControl.__new__(control.GatewayControl)
            gate.role, gate.scope, gate.gateway = role, {"role": role}, {"host_pid": 1}
            gate.request, gate.route, gate.ranks, gate.ports = {"request_id": marker}, route, [], ports
            gate.sequence, gate.previous, gate.closed_receipt, gate.stopped = 0, None, None, False
            gate.measured, gate.resources = GatewayMeasurements(role), ExitStack()
            gate.resources.callback(node.close)
            def rpc(command, guest=node):
                if command == {"seal": True}:
                    guest.seal()
                    return {"sealed": True}
                return guest.exchange(command)
            gate.rpc = rpc
            def action(request, gate=gate, guest=node):
                if request["action"] == "dp_gateway_prepare":
                    guest.listen()
                    return {"request_id": marker, "route_sha256": route}
                if request["action"] == "dp_gateway_close":
                    return gate.close(request["body"])
                return gate.exchange(request["body"])
            owners[role], channel[role], finished[role], failures[role] = service_channel(
                stack, paramiko.RSAKey.generate(2048), client_key, action, gate.abort)
            assert owners[role]({"action": "dp_gateway_prepare"})["route_sha256"] == route
        source = stack.enter_context(socket.create_connection(("127.0.0.1", proxies["prefill"]), timeout=5))
        target_result = []
        message = write(0x1010, bytes(range(127))) + write(0x2220, b"second-buffer")
        def engine():
            try:
                with engines["decode"].accept()[0] as target:
                    target.settimeout(5)
                    actual = bytearray()
                    while len(actual) < len(message):
                        part = target.recv(len(message)-len(actual))
                        if not part:
                            return
                        actual.extend(part)
                    target_result.append(bytes(actual))
                    target.sendall(OK*2)
                    target.shutdown(socket.SHUT_WR)
            except OSError:
                pass
        worker = threading.Thread(target=engine, daemon=True)
        worker.start()
        source.sendall(message)
        source.shutdown(socket.SHUT_WR)
        queue = {r: deque() for r in engines}
        seq = dict.fromkeys(engines, 0)
        eofs = set()
        end = time.monotonic()+12
        interrupted = False
        while time.monotonic() < end:
            for role, other in (("prefill", "decode"), ("decode", "prefill")):
                body = {"request_id": marker, "route_sha256": route, "sequence": seq[role], "frame": queue[role].popleft() if queue[role] else None}
                envelope = {"action": "dp_gateway_exchange", "body": body}
                result = owners[role](envelope)
                if seq[role] == 0:
                    assert owners[role](envelope) == result
                seq[role] += 1
                frame = result["frame"]
                if frame:
                    if disconnect and frame["type"] == "data":
                        assert base64.b64decode(frame["data"]) == message
                        interrupted = True
                        break
                    queue[other].append(frame)
                    if frame["type"] == "eof":
                        eofs.add(role)
            if interrupted or eofs == set(engines) and not any(queue.values()):
                break
        if disconnect:
            assert interrupted
            for stream in channel.values():
                stream.close()
        else:
            assert eofs == set(engines) and source.recv(4096) == OK*2 and target_result == [message]
            closes = {}
            for role in engines:
                req = {"action": "dp_gateway_close", "body": {"request_id": marker, "route_sha256": route}}
                closed = owners[role](req)
                assert owners[role](req) == closed and closed["closed"]
                streams = closed["gateway_receipt"]["streams"]
                assert streams == observers[role].streams()
                assert streams[0]["reverse"]["bytes"] == 16 and streams[0]["forward"]["sha256"] == hashlib.sha256(message).hexdigest()
                closes[role] = streams[0]
                channel[role].close()
            assert {k: v for k, v in closes["prefill"].items() if k != "connection"} == {k: v for k, v in closes["decode"].items() if k != "connection"}
        for role in engines:
            assert finished[role].wait(5) and not failures[role]
            with pytest.raises(OSError):
                socket.create_connection(("127.0.0.1", proxies[role]), timeout=0.5)
        worker.join(5)


def test_gateway_releases_the_listener_before_the_observer_receives_the_seal():
    observed = []

    def observe(event):
        with socket.socket() as replacement:
            replacement.bind(endpoint)
            replacement.listen()
        observed.append(event)

    ports = {"decode": [{"data": ("127.0.0.1", 0)}]}
    gateway = SocketGateway("prefill", ports, observe)
    try:
        gateway.listen()
        endpoint = gateway.listeners[0].getsockname()
        gateway.seal()
        assert observed == [{"kind": "seal"}]
    finally:
        gateway.close()
