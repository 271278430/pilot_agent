import copy
import hashlib
import os
import socket
import sys

import pytest

from pilot_infra import pd_model_transport_ports as ports


def evidence(role="prefill", rank_count=2):
    binding = {
        "run_id": "a"*32, "role": role, "recipe_sha256": ("1" if role == "prefill" else "2")*64,
        "engine_sha256": "3"*64, "probe_sha256": "4"*64, "native_sha256": "5"*64,
        "container_id": ("a" if role == "prefill" else "b")*64, "node_identity": ("c" if role == "prefill" else "d")*64,
        "image_id": "sha256:" + "e"*64, "boot_id": ("11" if role == "prefill" else "22")+"000000-0000-0000-0000-000000000000",
        "started_at": "2026-12-07T01:05:07.123456789Z", "container_init_pid": 455, "server_revision": 6,
        "policy_revision": 7, "gpu_ids": [5, 2][:rank_count], "control_ports": [31001, 32002, 33001], "issued_at": 10, "deadline": 999,
    }
    claims, observations = [], []
    for rank in range(rank_count):
        process = {"pid": 30+rank, "pid_ns": 123456, "net_ns": 76543, "start_ticks": 32768+rank}
        rpc = {"port": 4400+2*rank, "address": "0.0.0.0", "inode": 12000+2*rank}
        data = {"port": 4401+2*rank, "address": ports.ROLES[role], "inode": 12001+2*rank}
        claim = {**{k: binding[k] for k in ports.SCOPE_KEYS}, **process, "tid": 75+rank, "at": 15,
                 "rank": rank, "local_gpu": rank, "rpc": rpc, "data": data}
        record = {"binding": copy.deepcopy(binding), **process, "host_pid": 555+rank, "container_init_pid": 455,
                  "physical_gpu_ids": [binding["gpu_ids"][rank]], "at": 19, "listeners": [rpc.copy(), data.copy()],
                  "native_lines": [f"I1207 01:06:55.123456 {75+rank} tcp_transport.cpp:432] TcpTransport: listen on port {data['port']}"]}
        claims.append(claim)
        observations.append(record)
    return claims, observations, binding


def test_both_registered_nodes_digest_is_order_independent_and_inodes_are_local():
    pair = {role: evidence(role) for role in ports.ROLES}
    markers, records, bindings = ({r: v[i] for r, v in pair.items()} for i in range(3))
    verified = ports.verify_model_port_pair(markers, records, bindings, now=20)
    assert verified["prefill"]["data_ports"] == verified["decode"]["data_ports"] == [4401, 4403]
    assert verified["prefill"]["ranks"][0]["physical_gpu"] == 5
    assert verified["prefill"]["evidence_sha256"] != verified["decode"]["evidence_sha256"]
    for values in (*markers.values(), *records.values()):
        values.reverse()
    assert ports.verify_model_port_pair(markers, records, bindings, now=20) == verified


@pytest.mark.parametrize("fault", [None, "wrong_image", "missing_role", "wrong_ack", "wrong_recipe"])
def test_model_route_uses_fresh_registered_host_evidence_and_both_control_acks(fault):
    import time

    from pilot_infra.pd_model_peer_admission import activate_model_peers

    now = int(time.time())
    pair = {role: evidence(role) for role in ports.ROLES}
    markers, records, bindings = ({role: items[i] for role,items in pair.items()} for i in range(3))
    for role, binding in bindings.items():
        binding.update(issued_at=now-10, deadline=now+60)
        for marker, observed in zip(markers[role], records[role], strict=True):
            marker["at"] = now-2
            observed.update(at=now-1, binding=copy.deepcopy(binding))
    expected = {r:{k:v for k,v in b.items() if k not in ("started_at", "container_init_pid")} for r,b in bindings.items()}
    result = {"markers":markers, "observations":records, "bindings":bindings}
    if fault == "wrong_image":
        bindings["decode"]["image_id"] = "sha256:" + "1"*64
    if fault == "missing_role":
        records.pop("prefill")

    class Channel:
        def __init__(self):
            self.calls = []

        def review_peer_path(self, challenge, role_digests):
            assert challenge == "9"*32 and len(set(role_digests.values())) == 2
            self.calls.append("review")
            return "3"*64

        def send(self, node, frame):
            assert frame["type"] == "peer_data_prepare" and len(frame["ranks"][node]) == 2
            self.calls.append(node)

        def wait_for(self, expected_events, timeout):
            assert 0 < timeout <= 30 and len(expected_events) == 2
            return {(n,e):{"review_sha256":"5"*64 if fault == "wrong_ack" else "3"*64, "run_id":bindings[n]["run_id"],
                           "recipe_sha256":"0"*64 if fault == "wrong_recipe" else bindings[n]["recipe_sha256"]}
                    for n,e in expected_events}

    channel = Channel()
    args = (channel, {role:role for role in ports.ROLES}, expected, lambda _:result, "9"*32, now+60)
    if fault:
        with pytest.raises(ValueError):
            activate_model_peers(*args)
        assert bool(channel.calls) is (fault in ("wrong_ack", "wrong_recipe"))
    else:
        committed = activate_model_peers(*args)
        assert channel.calls == ["review", "prefill", "decode"]
        assert committed["verified_ranks"] == {"prefill":2, "decode":2}
        assert len(set(committed["host_observation_sha256"].values())) == 2


@pytest.mark.parametrize(("scope", "key", "value"), [
    ("claim", "pid", 1), ("claim", "tid", 77), ("claim", "start_ticks", 2), ("claim", "local_gpu", 1),
    ("claim", "rank", False), ("claim", "net_ns", 999), ("claim", "pid_ns", 4326), ("claim", "run_id", "f"*32),
    ("claim", "at", 9), ("claim", "recipe_sha256", "8"*64), ("claim", "engine_sha256", "8"*64),
    ("claim", "probe_sha256", "8"*64), ("claim", "native_sha256", "8"*64), ("owner", "physical_gpu_ids", [0]),
    ("owner", "physical_gpu_ids", [5,7]), ("owner", "at", 2), ("owner", "at", 300), ("owner", "container_init_pid", 454),
    ("owner", "host_pid", 455), ("owner", "native_lines", []), ("owner", "native_lines", ["TcpTransport: listen on port 4401"]),
    ("binding", "server_revision", 8), ("binding", "container_id", "f"*64), ("binding", "policy_revision", True),
    ("binding", "started_at", ""), ("binding", "deadline", 20), ("binding", "gpu_ids", [2, 2]),
])
def test_cannot_select_a_port_with_changed_evidence(scope, key, value):
    claims, rows, binding = evidence()
    {"claim": claims[0], "owner": rows[0], "binding": binding}[scope][key] = value
    with pytest.raises(ValueError):
        ports.verify_role_ports(claims, rows, binding, now=20)


@pytest.mark.parametrize("change", ["duplicate_pid", "duplicate_rank", "duplicate_endpoint", "same_rpc_data", "wrong_loopback",
                                    "missing_rank", "ambiguous_fd", "reused_socket", "reserved", "replayed_native_log", "foreign_log", "too_old"])
def test_reject_incomplete_or_ambiguous_role(change):
    claims, rows, binding = evidence()
    if change == "duplicate_pid":
        claims[1]["pid"] = claims[0]["pid"]
    elif change == "duplicate_rank":
        claims[1]["rank"] = 0
    elif change == "duplicate_endpoint":
        claims[1]["rpc"].update(claims[0]["rpc"])
        rows[1]["listeners"][0].update(claims[0]["rpc"])
    elif change == "same_rpc_data":
        claims[0]["rpc"] = claims[0]["data"].copy()
    elif change == "wrong_loopback":
        claims[0]["data"]["address"] = ports.ROLES["decode"]
    elif change == "missing_rank":
        rows.pop()
    elif change == "ambiguous_fd":
        rows[0]["listeners"].append({**claims[0]["data"], "inode": 500})
    elif change == "reused_socket":
        rows[0]["listeners"][1]["inode"] += 20
    elif change == "reserved":
        claims[0]["data"]["port"] = 32002
    elif change == "foreign_log":
        rows[0]["native_lines"] = rows[1]["native_lines"]
    elif change == "replayed_native_log":
        rows[0]["native_lines"] *= 2
    with pytest.raises(ValueError):
        ports.verify_role_ports(claims, rows, binding, now=80 if change == "too_old" else 20)


@pytest.mark.parametrize("change", ["disappeared", "rebound", "third", "duplicate", "rpc_before", "no_rpc", "restarted", "other_address"])
def test_initialization_diff_checks_every_listener_identity(change):
    claims, _, _ = evidence()
    claim = claims[0]
    stable = {"port": 8888, "inode": 100, "address": "127.0.0.1"}
    before = {**{k: claim[k] for k in ports.PROCESS_KEYS}, "listeners": [stable]}
    after = {**before, "listeners": [stable.copy(), claim["rpc"], claim["data"]]}
    expected = ports.identify_listeners(before, after, claim["rpc"]["port"], "prefill")
    assert expected == {"rpc": claim["rpc"], "data": claim["data"]}
    rpc = claim["rpc"]["port"]
    if change == "disappeared":
        after["listeners"].pop(0)
    if change == "rebound":
        after["listeners"][0]["inode"] += 1
    if change == "third":
        after["listeners"].append({**stable, "port": 9999, "inode": 5})
    if change == "duplicate":
        after["listeners"].append(claim["data"].copy())
    if change == "rpc_before":
        before["listeners"].append(claim["rpc"])
    if change == "no_rpc":
        rpc = 9999
    if change == "restarted":
        after["start_ticks"] += 1
    if change == "other_address":
        after["listeners"][-1]["address"] = "192.0.2.1"
    with pytest.raises(ValueError):
        ports.identify_listeners(before, after, rpc, "prefill")


def test_different_engine_sources_cannot_be_instrumented():
    fake = "class MooncakeTransferEngine: pass"
    with pytest.raises(ValueError):
        ports.instrument_engine_source(fake, hashlib.sha256(fake.encode()).hexdigest())


def test_port_recheck_fails_after_restart_or_listener_replacement(monkeypatch):
    claims, rows, binding = evidence()
    rank = ports.attest_rank(claims[0], rows[0], binding, now=20)
    monkeypatch.setattr(ports, "listen_snapshot", lambda pid, proc_root: rows[0])
    assert ports.revalidate_listener(rank, binding["role"])
    rows[0]["listeners"][1]["inode"] += 10
    assert not ports.revalidate_listener(rank, binding["role"])
    rows[0]["listeners"][1]["inode"] -= 10
    rows[0]["start_ticks"] += 1
    assert not ports.revalidate_listener(rank, binding["role"])


@pytest.mark.parametrize("fault", ["none", "wrong_ns", "foreign_pid", "wrong_elf", "foreign_elf", "absent_elf",
                                  "unlisted", "shared_socket", "changed_ticks", "deleted_elf", "deleted_expected_inode"])
def test_host_pid_native_maps_and_shared_descriptor_scope(tmp_path, monkeypatch, fault):
    fake_pid, init_pid, other_pid = 4527, 4200, 4540
    process = {"pid": 38, "pid_ns": 411, "net_ns": 512, "start_ticks": 577}
    end = {"port": 42111, "inode": 670, "address": "127.0.0.2"}
    immutable = {"libasio.so": (12, 90), "engine.cpython-310-x86_64-linux-gnu.so": (12, 91)}
    node = tmp_path / str(fake_pid)
    node.mkdir()
    (node / "status").write_bytes(f"NSpid:\t{fake_pid if fault != 'foreign_pid' else 5000}\t38\n".encode())
    lines = [f"1000-1100 r-xp 0000 00:0c {ino} /code/mooncake/{name}\n" for name, (_,ino) in immutable.items()]
    if fault == "wrong_elf":
        lines[0] = lines[0].replace(" 90 ", " 98 ")
    if fault == "absent_elf":
        lines.pop()
    if fault == "foreign_elf":
        lines.append("1000-1100 r-xp 0000 00:0c 99 /tmp/mooncake/engine.so\n")
    if fault in {"deleted_elf", "deleted_expected_inode"}:
        inode = 99 if fault == "deleted_elf" else immutable["libasio.so"][1]
        lines.append(f"1000-1100 r-xp 0000 00:0c {inode} /previous/libasio.so (deleted)\n")
    (node / "maps").write_bytes("".join(lines).encode())
    def ident(path):
        if path.name == str(fake_pid):
            return {**process, "start_ticks": 999 if fault == "changed_ticks" else 577}
        if path.name == str(init_pid):
            return {**process, "pid": 1, "pid_ns": 900 if fault == "wrong_ns" else 411}
        return {**process, "pid": 41}
    monkeypatch.setattr(ports, "_identity", ident)
    monkeypatch.setattr(ports, "listen_snapshot", lambda pid, root: {**process, "listeners": [end]})
    monkeypatch.setattr(ports.os, "makedev", lambda major, minor: minor, raising=False)
    monkeypatch.setattr(ports, "_socket_inodes", lambda path: {670} if fault == "shared_socket" and path.name == str(other_pid) else set())
    listed = [init_pid, other_pid] if fault == "unlisted" else [fake_pid, init_pid, other_pid]
    if fault in ("none", "shared_socket"):
        result = ports.observe_rank(fake_pid, init_pid, immutable, listed, proc_root=tmp_path)
        assert result["listeners"] == ([end] if fault == "none" else [])
        assert result["host_pid"] == fake_pid and result["pid"] == 38
    else:
        with pytest.raises(ValueError):
            ports.observe_rank(fake_pid, init_pid, immutable, listed, proc_root=tmp_path)


@pytest.mark.parametrize("fault", ["none", "mapped_v6", "duplicate_tuple", "wrong_owner", "restarted", "wrong_peer", "not_established"])
def test_established_reverse_tuple_must_be_held_by_that_rank(tmp_path, monkeypatch, fault):
    rank = {"pid": 37, "start_ticks": 410, "pid_ns": 412, "net_ns": 414}
    node = tmp_path / "37/net"
    node.mkdir(parents=True)
    src, dst = "0200007F:AB01", "0300007F:BB02"
    row = f"0: {src} {dst} {'0A' if fault == 'not_established' else '01'} 0 0 0 0 0 990\n"
    header = "sl local_address remote_address st tx_queue rx tr when uid timeout inode\n"
    (node / "tcp").write_bytes((header + ("" if fault == "mapped_v6" else row)).encode())
    if fault in ("mapped_v6", "duplicate_tuple"):
        prefix = "0000000000000000FFFF0000"
        (node / "tcp6").write_bytes((header + row.replace(src,prefix+src).replace(dst,prefix+dst)).encode())
    monkeypatch.setattr(ports, "revalidate_listener", lambda *args, **kw: True)
    monkeypatch.setattr(ports, "_identity", lambda path: {**rank, "start_ticks": 999 if fault == "restarted" else 410})
    monkeypatch.setattr(ports, "_socket_inodes", lambda path: {991 if fault == "wrong_owner" else 990})
    assert ports.owns_model_connection(rank, "prefill", ("127.0.0.2", 0xAB01),
                                       ("127.0.0.1" if fault == "wrong_peer" else "127.0.0.3", 0xBB02),
                                       proc_root=tmp_path) == (fault in ("none", "mapped_v6"))


def test_proc_fd_ownership_kernel_address_and_reuseport(tmp_path, monkeypatch):
    path = tmp_path / "412"
    (path / "net").mkdir(parents=True)
    (path / "ns").mkdir()
    for namespace in ("pid", "net"):
        (path / "ns" / namespace).touch()
    (path / "stat").write_text("412 (process ) with spaces) S " + "0 "*18 + "871 0\n")
    (path / "status").write_bytes(b"NSpid:\t412\t32\n")
    monkeypatch.setattr(ports, "_socket_inodes", lambda path: {12, 16, 90})
    cols = "sl local_address remote_address st tx_queue rx tr when uid timeout inode\n"
    row = "0: 0200007F:1001 00000000:0000 0A 0 0 0 0 0 12\n"
    ignored = "1: 0300007F:1001 00000000:0000 0A 0 0 0 0 0 17\n"
    (path / "net/tcp").write_text(cols+row+ignored)
    (path / "net/tcp6").write_text(cols+"1: " + "0"*32 + ":1010 0000:0000 0A 0 0 0 0 0 16\n")
    result = ports.listen_snapshot(412, proc_root=tmp_path)
    assert result["pid"] == 32 and result["start_ticks"] == 871
    assert result["listeners"] == [{"address": "127.0.0.2", "port": 4097, "inode": 12},
                                   {"address": "::", "port": 4112, "inode": 16}]
    (path / "net/tcp").write_text(cols+row+ignored.replace("0300007F", "00000000"))
    with pytest.raises(ValueError, match="Ambiguous"):
        ports.listen_snapshot(412, proc_root=tmp_path)


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux procfs")
def test_linux_loopback_real_socket_identity():
    before = ports.listen_snapshot(os.getpid())
    with socket.socket() as sock:
        sock.bind(("127.0.0.2", 0))
        sock.listen(1)
        port = sock.getsockname()[1]
        after = ports.listen_snapshot(os.getpid())
        actual = next(item for item in after["listeners"] if item["port"] == port)
        assert actual["address"] == "127.0.0.2" and actual["inode"] == os.fstat(sock.fileno()).st_ino
        assert actual not in before["listeners"]
    assert actual not in ports.listen_snapshot(os.getpid())["listeners"]
