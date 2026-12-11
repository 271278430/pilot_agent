"""Owner PD site diagnostics, fixed filesystem checks, peer identity and redacted responses."""

import io
import json
import os
import socket
import stat
import struct
import sys
import time
from types import SimpleNamespace

import pytest

from pilot_host.business_cli import main as business
from pilot_infra.fleet_transport import FleetTransport
from pilot_infra.pd_site_adapter import _exchange_frame
from pilot_infra.pd_site_check import check_site
from pilot_infra.pd_site_decode import read_engine_packet
from pilot_infra.resource_registry import ResourceRegistry
from pilot_infra.resource_transport import ConnectionFailure
from pilot_infra.service import InfraService
from tests.test_pd_site_adapter import write_config

UIDS = {"control_uid": 111, "observer_uid": 222}


def registered():
    target = {"host": "private-host.invalid", "fingerprint": "SHA256:" + "a" * 43}
    return {"id": "node", "enabled": True, "revision": 1, "policy": {"mode": "observe"},
            "connection": {"transport": "ssh_chain", "target": target, "jumps": [dict(target)]}}


@pytest.mark.parametrize(("pins", "defect", "expected"), [
    (UIDS, None, "verified"),
    (None, None, "unpinned"),
    ({"control_uid": 111, "observer_uid": 111}, None, "unpinned"),
    (None, "missing", "missing"),
    (UIDS, "denied", "unavailable"),
    (UIDS, "root_owner", "untrusted"),
    (UIDS, "writable_parent", "untrusted"),
    (UIDS, "symlink", "untrusted"),
    (UIDS, "directory_uid", "untrusted"),
    (UIDS, "not_socket", "untrusted"),
    (None, "socket_uid", "untrusted"),
    (UIDS, "world_writable", "untrusted"),
    (UIDS, "dead_socket", "unavailable"),
    (UIDS, "peer_uid", "untrusted"),
])
def test_observe_mode_checks_only_fixed_paths_and_never_sends_a_frame(tmp_path, monkeypatch, pins, defect, expected):
    if pins:
        write_config(tmp_path, {"node": pins})
    server = registered()
    paths, connected = [], []

    def lookup(path):
        paths.append(path)
        if path == "/run":
            return SimpleNamespace(st_mode=stat.S_IFDIR | 0o755, st_uid=int(defect == "root_owner"))
        if path == "/run/pilot-pd":
            if defect == "missing":
                raise FileNotFoundError
            if defect == "denied":
                raise PermissionError
            return SimpleNamespace(st_mode=stat.S_IFDIR | (0o777 if defect == "writable_parent" else 0o755), st_uid=0)
        for role in ("control", "observer"):
            directory = "/run/pilot-pd/" + role
            uid = UIDS[role + "_uid"]
            if path == directory:
                return SimpleNamespace(st_mode=(stat.S_IFLNK if defect == "symlink" else stat.S_IFDIR) | 0o750,
                                       st_uid=0 if defect == "directory_uid" else uid)
            if path == directory + "/agent.sock":
                return SimpleNamespace(st_mode=(stat.S_IFREG if defect == "not_socket" else stat.S_IFSOCK)
                                       | (0o666 if defect == "world_writable" else 0o660),
                                       st_uid=0 if defect == "socket_uid" else uid)
        pytest.fail("Unexpected path")

    class Peer:
        def __init__(self, family, kind):
            assert (family, kind) == (socket.AF_UNIX, socket.SOCK_STREAM)

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def settimeout(self, seconds):
            assert 0 < seconds < 10

        def connect(self, path):
            connected.append(path)
            if defect == "dead_socket":
                raise ConnectionRefusedError
            self.uid = UIDS[path.split("/")[-2] + "_uid"]

        def getsockopt(self, level, option, size):
            assert (level, option, size) == (socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
            return struct.pack("iII", 100, 33 if defect == "peer_uid" else self.uid, 100)

    def observe(row, command, payload, timeout):
        assert row is server and command[:4] == ["python3", "-I", "-B", "-c"] and timeout <= 15
        assert set(payload) == {"pins", "nonce"}
        output = io.StringIO()
        with monkeypatch.context() as scope:
            scope.setattr(os, "lstat", lookup)
            scope.setattr(socket, "AF_UNIX", 1, raising=False)
            scope.setattr(socket, "SO_PEERCRED", 17, raising=False)
            scope.setattr(socket, "socket", Peer)
            scope.setattr(sys, "stdin", io.StringIO(json.dumps(payload)))
            scope.setattr(sys, "stdout", output)
            exec(command[4], {})
        return json.loads(output.getvalue())

    result = check_site(tmp_path, {"server_id": "node"}, registry=SimpleNamespace(get=lambda _: server),
                        transport=SimpleNamespace(observe_files=observe))
    assert result["ssh"] == "verified" and result["ready"] is (expected == "verified")
    assert result["pins"] == ("missing" if pins is None else "configured" if pins == UIDS else "invalid")
    for role in ("control", "observer"):
        assert result["endpoints"][role] == {"path": "/run/pilot-pd/" + role + "/agent.sock", "status": expected}
    assert len(connected) == (2 if defect in {"peer_uid", "dead_socket"} or expected == "verified" else 0)
    if defect in {"root_owner", "writable_parent", "denied", "symlink"}:
        assert not any(path.endswith("agent.sock") for path in paths)


@pytest.mark.parametrize(("case", "expected"), [
    ("disabled", "disabled"), ("local", "unsupported"), ("manual", "unsupported"),
    ("missing_hop_pin", "unverified"), ("missing_target_pin", "unverified"),
    ("changed_key", "unverified"), ("stderr", "unavailable"), ("replay", "unavailable"),
    ("extra_field", "unavailable"), ("wrong_state", "unavailable"),
    ("no_pins_verified", "unavailable"), ("repinned_route", "unverified"), ("repinned_site", "verified"),
])
def test_no_untrusted_connections_and_no_private_details(tmp_path, case, expected):
    node = registered()
    before = dict(node)
    if case == "disabled":
        node["enabled"] = False
    elif case in {"local", "manual"}:
        node["connection"]["transport"] = case
    elif case == "missing_hop_pin":
        node["connection"]["jumps"][0].pop("fingerprint")
    elif case == "missing_target_pin":
        node["connection"]["target"]["fingerprint"] = "private-host.invalid"
    if case != "no_pins_verified":
        write_config(tmp_path, {"node": UIDS})
    calls = []
    def remote(server, command, payload, timeout):
        assert case not in {"disabled", "local", "manual", "missing_hop_pin", "missing_target_pin"}
        calls.append(1)
        if case == "changed_key":
            raise ConnectionFailure({"stage": "host_identity", "message": "private-host.invalid"})
        if case == "stderr":
            raise ValueError("private-host.invalid raw stderr")
        if case == "repinned_route":
            before["revision"] += 1
        if case == "repinned_site":
            write_config(tmp_path, {"node": {"control_uid": 333, "observer_uid": 222}})
        receipt = {"nonce": "old" if case == "replay" else payload["nonce"],
                   "endpoints": dict.fromkeys(("control", "observer"), "verified")}
        if case == "extra_field":
            receipt["detail"] = "private-host.invalid"
        if case == "wrong_state":
            receipt["endpoints"]["observer"] = {"private-host.invalid": True}
        return receipt

    result = check_site(tmp_path, {"server_id": "node"}, registry=SimpleNamespace(get=lambda _: before if calls else node),
                        transport=SimpleNamespace(observe_files=remote))
    assert result["ssh"] == expected and not result["ready"]
    assert {v["status"] for v in result["endpoints"].values()} == {"unchecked"}
    assert not any(k in json.dumps(result) for k in ("private-host.invalid", "fingerprint", "control_uid"))


def test_owner_cli_and_dispatch_only_accept_a_registered_node(tmp_path, monkeypatch, capsys):
    service = InfraService(tmp_path)
    node = registered()
    node["enabled"] = False
    monkeypatch.setattr(ResourceRegistry, "get", lambda _, node_id: node if node_id == "node" else pytest.fail("wrong node"))
    monkeypatch.setattr(FleetTransport, "observe_files", lambda *_: pytest.fail("disabled node contacted"))
    with pytest.raises(ValueError, match="Owner"):
        service.dispatch("infra-distributed-site-check", "session", "infra", {"server_id": "node"})
    for payload in ({"server_id": "node", "path": "private"}, {"server_id": "../private"}):
        with pytest.raises(ValueError, match="ID") as caught:
            service.dispatch("infra-distributed-site-check", "", "owner", payload)
        assert "private" not in str(caught.value)
    argv = ["--root", str(tmp_path), "distributed", "site-check"]
    for extra in ([], ["--server-id", "node", "--file", "unreadable"]):
        with pytest.raises(SystemExit):
            business(argv + extra)
    business(argv + ["--server-id", "node"])
    result = json.loads(capsys.readouterr().out)
    assert result["server_id"] == "node" and result["ssh"] == "disabled" and not result["ready"]


def test_owner_registers_rotates_and_removes_pd_service_identities_offline(tmp_path, monkeypatch, capsys):
    from pilot_infra.pd_site_adapter import _site_nodes

    node = registered()
    monkeypatch.setattr(ResourceRegistry, "get", lambda _, sid: node if sid == "node" else pytest.fail("wrong node"))
    monkeypatch.setattr(FleetTransport, "observe_files", lambda *_: pytest.fail("contacted a real node"))
    infra = InfraService(tmp_path, spawn_jobs=False)
    def write(args):
        return infra.dispatch("distributed-site-save", "", "owner", args)
    def read():
        business(["--root", str(tmp_path), "distributed", "site-registration", "--server-id", "node"])
        return json.loads(capsys.readouterr().out)
    def change(view, **fields):
        return {"server_id": "node", "server_revision": view["server_revision"], "expected_version": view["version"], **fields}

    blank = read()
    command = change(blank, **UIDS)
    for op in ("distributed-site-registration", "distributed-site-save"):
        with pytest.raises(ValueError, match="Owner"):
            infra.dispatch(op, "other-session", "infra", {"server_id": "node"})
    private = tmp_path / "input.json"
    private.write_text(json.dumps(command))
    business(["--root", str(tmp_path), "distributed", "site-save", "--file", str(private)])
    enrolled = json.loads(capsys.readouterr().out)
    assert enrolled == read() == write(command)
    assert enrolled["version"] != blank["version"] and _site_nodes(tmp_path) == {"node": UIDS}
    assert "private-host" not in json.dumps(enrolled) and not enrolled["route_changed"]
    assert "private-host" not in (tmp_path / ".local/pd-site.json").read_text()
    pins = {"name": "assigned-roce", "boot_id": "12345678-1111-2222-3333-123456789abc", "device": 4, "inode": 9001,
            "hcas": {"mlx5_0": {"pci": "0000:41:01.0", "port": 1}}}
    update = change(enrolled, **UIDS, rdma_namespace=pins)
    bound = write(update)
    assert bound == write(update) == read() and bound["rdma_namespace"] == pins and bound["has_rdma"]
    assert _site_nodes(tmp_path, rdma=True) == {"node": pins}
    assert write(change(bound, **UIDS)) == bound
    for invalid in ({**pins, "boot_id": "../host"}, {**pins, "inode": 2**64}, {**pins, "hcas": {"mlx5_0": {"pci": "bad", "port": 1}}}):
        with pytest.raises(ValueError, match="Invalid RDMA"):
            write(change(bound, **UIDS, rdma_namespace=invalid))
    assert read() == bound
    with pytest.raises(ValueError, match="重新读取"):
        write(change(enrolled, **UIDS, rdma_namespace=None))
    enrolled = write(change(bound, **UIDS, rdma_namespace=None))
    assert not enrolled["has_rdma"] and _site_nodes(tmp_path, rdma=True) == {}
    with pytest.raises(ValueError, match="重新读取"):
        write({**command, "observer_uid": 333})
    for replacement in ({"observer_uid": 0}, {"observer_uid": 111}, {"control_uid": True}, {"control_uid": "111"}):
        with pytest.raises(ValueError):
            write(change(enrolled, **{**UIDS, **replacement}))
    with infra.store.db() as db:
        db.execute("CREATE TABLE IF NOT EXISTS pd_tasks(id TEXT PRIMARY KEY,request_id TEXT UNIQUE,data TEXT)")
        task = {"plan": {"mode": "sglang_pd", "nodes": [{"server_id": "node"}]}, "status": "running"}
        db.execute("INSERT INTO pd_tasks VALUES(?,?,?)", ("active", "one", json.dumps(task)))
    with pytest.raises(ValueError, match="待结算"):
        write(change(enrolled, remove=True))
    with infra.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=json_set(data,'$.status','failed')")
        db.execute("INSERT INTO locks VALUES('node:gpu:0','active')")
    with pytest.raises(ValueError, match="待结算"):
        write(change(enrolled, remove=True))
    with infra.store.db() as db:
        db.execute("DELETE FROM locks")
    node["revision"] += 1
    node["connection"]["target"]["fingerprint"] = "SHA256:" + "b" * 43
    assert _site_nodes(tmp_path) == {} and read()["route_changed"]
    with pytest.raises(ValueError, match="服务器登记"):
        write(change(enrolled, remove=True))
    rotated = write(change(read(), control_uid=333, observer_uid=444))
    assert not rotated["route_changed"] and _site_nodes(tmp_path)["node"]["control_uid"] == 333
    removed = write(change(rotated, remove=True))
    assert removed == read() and removed["control_uid"] is None and not (tmp_path / ".local/pd-site.json").exists()


def exercise_anonymous_site_transport():
    """Linux kernel acceptance without opening a listener or creating a socket file."""
    checks = []
    sender, receiver = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
    with sender, receiver:
        receiver.settimeout(2)
        try:
            read_engine_packet(receiver)
        except ValueError:
            checks.append("requires_credentials")
        receiver.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        # A complete 2048-byte JSON datagram is in range. The next one is one byte over.
        payload = b'{"sequence":1,"event":{}}'.ljust(2048)
        sender.send(payload)
        packet = read_engine_packet(receiver)
        assert packet == {"pid": os.getpid(), "uid": os.getuid(), "sequence": 1, "event": {}}
        checks.append("kernel_sender_and_limit")
        sender.send(payload + b" ")
        sender.send(b'{"sequence":2,"event":{"next":1}}')
        try:
            read_engine_packet(receiver)
        except ValueError as error:
            assert "truncated" in str(error)
            checks.append("oversize_datagram")
        assert read_engine_packet(receiver)["event"] == {"next": 1}
        checks.append("next_datagram")
    assert sender.fileno() == receiver.fileno() == -1
    checks.append("closed_datagram")

    request = {"check": True}
    expected = b'{"check":true}'
    for scenario in ("stream", "wrong_uid", "long_request", "long_reply", "closed_early"):
        client, peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        with peer:
            peer.settimeout(2)
            with client:
                if scenario not in {"wrong_uid", "long_request"}:
                    length = 2 * 1024**2 + 1 if scenario == "long_reply" else 2
                    body = {"stream": b"{}", "closed_early": b"{", "long_reply": b""}[scenario]
                    peer.sendall(struct.pack("!I", length) + body)
                peer.shutdown(socket.SHUT_WR)
                try:
                    reply = _exchange_frame(client, os.geteuid() + int(scenario == "wrong_uid"),
                                            "x" * (128 * 1024) if scenario == "long_request" else request,
                                            time.monotonic() + 2)
                except ValueError:
                    assert scenario in {"wrong_uid", "long_request", "long_reply"}
                except EOFError:
                    assert scenario == "closed_early"
                else:
                    assert scenario == "stream" and reply == {}
            captured = bytearray()
            while block := peer.recv(1024):
                captured.extend(block)
            assert captured == (b"" if scenario in {"wrong_uid", "long_request"}
                                else struct.pack("!I", len(expected)) + expected)
        assert client.fileno() == peer.fileno() == -1
        checks.append(scenario)
    assert len(checks) == 10
    return checks


@pytest.mark.skipif(sys.platform != "linux", reason="Linux Unix stream and datagram credential checks")
def test_anonymous_linux_site_transport():
    assert len(exercise_anonymous_site_transport()) == 10
