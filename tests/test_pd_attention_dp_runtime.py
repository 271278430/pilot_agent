import copy
import ctypes
import inspect
import json
import os
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import pd_attention_dp_runtime as runtime
from pilot_infra import pd_site_mtml as mtml
from pilot_infra import pd_site_runtime
from pilot_infra.pd_attention_dp_sources import attention_dp_candidate_sources
from pilot_infra.pd_site_decode import _pilot_emit_site_decode


def facts(role, pids=(100, 201, 202), endpoints=None):
    group = int(role == "prefill")
    other = 1-group
    endpoints = endpoints or [["127.0.0.1", 41000+i+100*group] for i in range(2)]
    peer = ["127.0.0.1", 41000+other+100*other]
    marker, room = "e"*32, 2**63+5
    local = endpoints[group]
    common = {"group": group, "room": room, "logical_gpu": group, "engine_rank": group if group else 0,
              "attention_tp_rank": 0, "endpoint": local}
    req = {"rid": role+"-rid", "tp_rank": group, "pages_sha256": str(group)*64}
    contents = {"kv_bytes": 4, "pages": 1, "kv_buffers": 2, "segments": 2, "state_bytes": 0, "state_buffers": 0,
                "layout_sha256": "2"*64, "payload_sha256": "3"*64}
    transfer = {"session": "mooncake-session", "target_sha256": "4"*64, "peer": peer}
    aux = {"aux": 7, "index": 0, "count": 1, "bytes": 4, "sha256": "5"*64}
    if role == "prefill":
        events = [{"kind": "prefill_bound", **req, "fake": False, "scheduler_group": group},
                  {"kind": "send_content", **req, "content": contents, "final": True, "start": 0, "stop": 1},
                  {"kind": "kv_written", **transfer, "pages_sha256": req["pages_sha256"], "bytes": 4},
                  {"kind": "aux_sent", **aux, "peer": peer}]
    else:
        commit = {"rid": req["rid"], "tp_rank": group, "prefill_group": other, "aux": 7, "session": transfer["session"]}
        events = [{"kind": "receive_before", **transfer, **req, "content": {**contents, "payload_sha256": "9"*64}},
                  {"kind": "metadata_sent", **transfer, "prefill_group": other},
                  {"kind": "aux_received", **aux}, {"kind": "decode_committed", **commit},
                  {"kind": "received_content", **transfer, **req, **commit, "content": contents}]
    route = {"kind": "route", "marker": marker, "path": "/v1/chat/completions", "room": room, "routed_group": group, "prefill_group": 1}
    uid = max(1, os.getuid()) if hasattr(os, "getuid") else 900
    packets = [{"pid": pids[0], "uid": uid, "sequence": 1, "event": route},
               *[{"pid": pids[group+1], "uid": uid, "sequence": i, "event": {**common, **e}} for i, e in enumerate(events, 1)]]
    scope = {"task_id": "a"*32, "run_id": "b"*32, "review_digest": "c"*64, "plan_digest": "d"*64,
             "role": role, "server_id": role, "node_identity": str(group)*64}
    identity = {"container_id": "1"*64, "runtime_sha256": "2"*64}
    ranks = [{"rank": i, "gpu_id": 5-i, "pci_sbdf": f"00000000:0{5-i}:00.0", "gpu_uuid": f"{group:08x}-1234-5678-9012-{i+1:012x}",
              "host_pid": pids[i+1],
              "endpoint": endpoints[i], "socket_inode": 1800+i} for i in range(2)]
    snapshot = {"engine_identity": identity, "ranks": ranks, "mtml_version": "2.4.0", "request_transport_verified": False}
    marks = {slot: {"attempts": sum(p["pid"] == pid for p in packets), "lost": False, "busy": False}
             for slot, pid in zip(("route", "rank-0", "rank-1"), pids, strict=True)}
    return {"scope": scope, "request_id": marker, "packets": packets, "watermarks": marks, "complete": True,
            "engine_identity": identity, "before": snapshot, "after": copy.deepcopy(snapshot), "route_pid": pids[0], "engine_uid": uid,
            "source_sha256": attention_dp_candidate_sources(role), "pd_dp_protocol": "attention_dp2_tcp_v1", "active_group": group, "formal_acceptance": False}


@pytest.mark.parametrize("defect", ["none", "unused_rank", "source", "stale_inode", "room", "generation", "missing_send", "stale_target",
                                    "wrong_endpoint", "lost_watermark", "unverified_source", "stale_commit", "content", "aux",
                                    "pci_in_uuid", "quiet_replaced", "duplicate_uuid", "duplicate_pci", "cross_node_uuid"])
def test_join_only_complete_physical_groups(defect):
    prefill, decode = facts("prefill"), facts("decode")
    packets = decode["packets"]
    if defect == "unused_rank":
        packets[2]["pid"] = decode["before"]["ranks"][1]["host_pid"]
    elif defect == "source":
        packets[2]["event"]["prefill_group"] = 0
    elif defect == "stale_inode":
        decode["after"]["ranks"][1]["socket_inode"] += 1
    elif defect == "room":
        packets[0]["event"]["room"] -= 1
    elif defect == "generation":
        decode["scope"]["run_id"] = "0"*32
    elif defect == "missing_send":
        prefill["packets"].pop(3)
    elif defect == "stale_target":
        packets[1]["event"]["target_sha256"] = "9"*64
    elif defect == "wrong_endpoint":
        packets[2]["event"]["peer"][1] += 1
    elif defect == "lost_watermark":
        decode["watermarks"]["rank-1"]["lost"] = True
    elif defect == "unverified_source":
        decode["source_sha256"]["srt/disaggregation/decode.py"] = "1"*64
    elif defect == "stale_commit":
        packets[4]["event"]["rid"] = "other"
    elif defect == "content":
        packets[5]["event"]["content"]["payload_sha256"] = "0"*64
    elif defect == "aux":
        packets[3]["event"]["bytes"] = 1
    elif defect == "quiet_replaced":
        decode["after"]["ranks"][1]["gpu_uuid"] = "12345678-1234-5678-9012-0123456789ab"
    elif defect in ("pci_in_uuid", "duplicate_uuid", "duplicate_pci", "cross_node_uuid"):
        for snapshot in (decode["before"], decode["after"]):
            active, quiet = snapshot["ranks"]
            if defect == "pci_in_uuid":
                quiet["gpu_uuid"] = "musa-" + quiet["pci_sbdf"]
            elif defect == "duplicate_pci":
                quiet["pci_sbdf"] = active["pci_sbdf"]
            elif defect == "duplicate_uuid":
                quiet["gpu_uuid"] = active["gpu_uuid"]
            else:
                quiet["gpu_uuid"] = prefill["before"]["ranks"][0]["gpu_uuid"]
    result = runtime.compare_attention_dp_windows(prefill, decode)
    assert result["formal_acceptance"] is False
    assert result["status"] == ("matched" if defect == "none" else "unconfirmed")


@pytest.mark.parametrize("defect", ["none", "missing_active_call", "another_native_call", "quiet_wrong_rpc", "quiet_unenrolled", "wrong_session"])
def test_native_request_window_matches_the_enrolled_manager_rpc_and_data_listeners(defect):
    decode = facts("decode", endpoints=[["127.0.0.3", 41000], ["127.0.0.3", 41001]])
    def listener(rank, port, inode):
        return {"address": "127.0.0.3", "port": port + rank, "inode": inode + rank}

    for row in decode["before"]["ranks"]:
        rank = row["rank"]
        rpc, data = listener(rank, 42000, 2000), listener(rank, 43000, 3000)
        init = {"role": "decode", "gpu_id": rank, "session_id": f"127.0.0.3:{rpc['port']}", "initializer_tid": 500+rank,
                "pid": 55+rank, "start_ticks": 66+rank, "pid_ns": 77, "net_ns": 88, "rpc": rpc, "data_candidate": data}
        row["native_init"] = init
        row["native_listeners"] = {"session_id": init["session_id"], "rpc": rpc, "data": data,
                                   "manager": listener(rank, 41000, 1800)}
    active, quiet = decode["before"]["ranks"]
    for packet in decode["packets"]:
        event = packet["event"]
        if "session" in event:
            event["session"] = active["native_init"]["session_id"] if defect != "wrong_session" else quiet["native_init"]["session_id"]
        if event["kind"] == "metadata_sent" and defect != "missing_active_call":
            event["native_init"] = quiet["native_init"] if defect == "another_native_call" else active["native_init"]
    if defect == "quiet_wrong_rpc":
        quiet["native_listeners"]["rpc"] = active["native_init"]["rpc"]
    if defect == "quiet_unenrolled":
        del quiet["native_listeners"], quiet["native_init"]
    decode["after"] = copy.deepcopy(decode["before"])
    if defect == "none":
        assert runtime._role_events(decode, "decode")[2]["native_init"] == active["native_init"]
    else:
        with pytest.raises(ValueError):
            runtime._role_events(decode, "decode")


def test_listener_requires_one_exact_bound_inode(tmp_path):
    folder = tmp_path/"401"/"net"
    folder.mkdir(parents=True)
    address = f"{int.from_bytes(bytes([127, 0, 0, 1]), sys.byteorder):08X}:2345"
    line = f"0: {address} 00000000:0000 0A 0 0 0 0 0 1201\n"
    table = folder/"tcp"
    head = "sl local_address rem_address st tx_queue tr tm retr uid timeout inode\n"
    table.write_text(head+line)
    assert runtime._listener(tmp_path, 401, ["127.0.0.1", 0x2345]) == "1201"
    for text in (line+line, line.replace("0A", "01"), line.replace(":2345", ":2344")):
        table.write_text(head+text)
        with pytest.raises(ValueError):
            runtime._listener(tmp_path, 401, ["127.0.0.1", 0x2345])


@pytest.mark.parametrize("change", ["none", "replacement", "aliased_pci", "missing_uuid"])
def test_driver_process_residency_joins_uuid_by_pci_on_each_read(monkeypatch, change):
    raw = facts("decode")
    rows = raw["before"]["ranks"]
    selected = [row["pci_sbdf"] for row in rows]
    uuids = [row["gpu_uuid"] for row in rows]
    devices = {row["gpu_id"]: "musa-" + row["pci_sbdf"] for row in rows}
    memory = {row["host_pid"]: {devices[row["gpu_id"]]: 32} for row in rows}
    if change == "aliased_pci":
        devices[6] = "musa-0000:05:00.0"
    samples = iter([uuids, [uuids[0], "ffffffff-1234-5678-9012-0123456789ab"] if change == "replacement" else uuids])

    def read_uuids(addresses):
        assert addresses == selected
        if change == "missing_uuid":
            raise ValueError("Physical UUIDs unavailable")
        return next(samples)

    monkeypatch.setattr(runtime, "calibration_process_memory", lambda platform: (devices, memory))
    monkeypatch.setattr(runtime, "physical_device_uuids", read_uuids)
    monkeypatch.setattr(runtime, "_listener", lambda proc, pid, ep: str(1800+pid-201))
    monkeypatch.setattr(runtime, "_role_holds_socket", lambda proc, pids, inode: int(inode)-1800 == pids[0]-201)
    monkeypatch.setattr(runtime, "runtime_watch", lambda *_: nullcontext(lambda: raw["engine_identity"]))
    binding = {"engine_watch": {"init_pid": 100, "role_pids": [100, 201, 202]}, "engine_identity": raw["engine_identity"],
               "engine_netns": [1, 2], "rank_pids": [201, 202], "gpu_ids": [5, 4], "route_pid": 100, "lease_deadline": time.time()+20}
    endpoints = [row["endpoint"] for row in rows]
    if change != "none":
        with pytest.raises(ValueError):
            runtime.observe_attention_dp_processes(binding, endpoints)
        return
    assert runtime.observe_attention_dp_processes(binding, endpoints) == raw["before"]


@pytest.mark.parametrize("defect", ["none", "old_version", "missing_driver", "missing_device", "no_uuid", "malformed", "duplicate", "no_terminator"])
def test_mtml_240_reads_both_uuids_by_bus_and_releases_each_opened_handle(monkeypatch, defect):
    rows = facts("decode")["before"]["ranks"]
    pci = [row["pci_sbdf"] for row in rows]
    uuids = [row["gpu_uuid"] for row in rows]
    freed = []
    opened = []

    def set_handle(target, value):
        ctypes.cast(target, ctypes.POINTER(ctypes.c_void_p))[0] = value
        return 0

    def version(library, buffer, size):
        assert library.value == 31 and size == 32
        buffer.value = b"2.3.0" if defect == "old_version" else b"2.4.0"
        return 0

    def open_device(library, address, target):
        assert library.value == 31 and address.decode() == pci[len(opened)]
        if defect == "missing_device":
            return 7
        value = 41 + len(opened)
        opened.append(value)
        return set_handle(target, value)

    def uuid(device, buffer, size):
        assert size == 48
        if defect == "no_uuid":
            return 4
        if defect == "no_terminator":
            buffer.raw = b"1"*48
        else:
            value = "musa-" + pci[0] if defect == "malformed" else uuids[0 if defect == "duplicate" else device.value-41]
            buffer.value = value.upper().encode()
        return 0

    def release(handle):
        freed.append(handle.value)
        return 0

    def load(name):
        assert name == "libmtml.so"
        if defect == "missing_driver":
            raise OSError("MTML unavailable")
        return SimpleNamespace(mtmlLibraryInit=lambda p: set_handle(p, 31), mtmlLibraryGetVersion=version,
                               mtmlLibraryInitDeviceByPciSbdf=open_device, mtmlDeviceGetUUID=uuid,
                               mtmlLibraryFreeDevice=release, mtmlLibraryShutDown=release)

    monkeypatch.setattr(ctypes, "CDLL", load)
    if defect == "none":
        assert mtml._read_mtml_uuids(pci) == uuids
    else:
        with pytest.raises((OSError, ValueError)):
            mtml._read_mtml_uuids(pci)
    assert freed == ([] if defect == "missing_driver" else [*opened, 31])


@pytest.mark.parametrize("failure", ["timeout", "unavailable", "oversized", "truncated", "duplicate"])
def test_bounded_mtml_subprocess_reports_uuid_unavailability(monkeypatch, failure):
    def run(argv, **kwargs):
        assert argv[-2:] == ["00000000:05:00.0", "00000000:04:00.0"] and kwargs["timeout"] == 4 and kwargs["check"] is True
        if failure == "timeout":
            raise subprocess.TimeoutExpired(argv, 4)
        if failure == "unavailable":
            raise subprocess.CalledProcessError(1, argv)
        uid = "12345678-1234-5678-9012-0123456789ab"
        return SimpleNamespace(stdout={"oversized": bytes(129), "truncated": b"[", "duplicate": json.dumps([uid, uid]).encode()}[failure])

    monkeypatch.setattr(mtml.subprocess, "run", run)
    with pytest.raises(ValueError, match="Physical UUIDs unavailable"):
        mtml.physical_device_uuids(["00000000:05:00.0", "00000000:04:00.0"])


@pytest.mark.skipif(not sys.platform.startswith("linux") or os.getuid() == 0, reason="requires non-root Linux worker sockets")
@pytest.mark.parametrize("change", ["none", "quiet_gpu", "quiet_replaced", "swapped_listeners", "quiet_exit"])
def test_capture_checks_real_listeners_credentials_and_pidfds_for_both_ranks(monkeypatch, change):
    base = facts("decode")
    identity = base["engine_identity"]
    monkeypatch.setattr(pd_site_runtime, "_inspect", lambda *_: identity)
    with tempfile.TemporaryDirectory(prefix="dp2-") as folder, ExitStack() as stack:
        recorder = stack.enter_context(runtime.AttentionDPDiagnosticCapture(folder, base["scope"], base["request_id"], time.time()+20))
        worker = ("import socket,sys,json\n_pilot_site_pages={}\n_pilot_site_loss=set()\n"
                  + inspect.getsource(_pilot_emit_site_decode).replace("/run/pilot-pd-evidence/", str(recorder.channel_dir)+"/")
                  + "\ns=socket.socket();s.bind(('127.0.0.1',0));s.listen();print(s.getsockname()[1],flush=True)\n"
                    "for line in sys.stdin:\n _pilot_emit_site_decode(sys.argv[1],json.loads(line));print('ok',flush=True)")
        processes = [stack.enter_context(subprocess.Popen([sys.executable, "-c", worker, slot], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True))
                     for slot in ("route", "rank-0", "rank-1")]
        for process in processes:
            stack.callback(process.kill)
        pids = [p.pid for p in processes]
        endpoints = [["127.0.0.1", int(p.stdout.readline())] for p in processes][1:]
        raw = facts("decode", pids, endpoints)
        rows = raw["before"]["ranks"]
        devices = {r["gpu_id"]: "musa-" + r["pci_sbdf"] for r in rows}
        uuids = {r["pci_sbdf"]: r["gpu_uuid"] for r in rows}
        memory = {pids[1]: {devices[5]: 10}, pids[2]: {devices[4]: 24}}
        monkeypatch.setattr(runtime, "calibration_process_memory", lambda _: (devices, memory))
        monkeypatch.setattr(runtime, "physical_device_uuids", lambda addresses: [uuids[address] for address in addresses])
        ns = Path("/proc/self/ns/net").stat()
        frozen = {"scope": raw["scope"], "engine_identity": identity, "engine_watch": {"init_pid": pids[0], "role_pids": pids},
                  "gpu_ids": [5, 4], "engine_netns": [ns.st_dev, ns.st_ino], "route_pid": pids[0], "rank_pids": pids[1:],
                  "engine_uid": os.getuid(), "lease_deadline": recorder.lease, "loaded_sources": raw["source_sha256"],
                  "pd_dp_protocol": raw["pd_dp_protocol"], "acceptance_probe_id": raw["request_id"], "rank_endpoints": endpoints}
        if change == "swapped_listeners":
            with pytest.raises(ValueError):
                recorder.arm({**frozen, "rank_endpoints": list(reversed(endpoints))})
            return
        recorder.arm(frozen)
        for packet in raw["packets"]:
            proc = processes[pids.index(packet["pid"])]
            proc.stdin.write(json.dumps(packet["event"])+"\n")
            proc.stdin.flush()
            assert proc.stdout.readline().strip() == "ok"
        if change == "quiet_gpu":
            memory[pids[2]] = {devices[5]: 24}
        if change == "quiet_replaced":
            uuids[rows[1]["pci_sbdf"]] = "12345678-1234-5678-9012-0123456789ab"
        if change == "quiet_exit":
            processes[2].kill()
            processes[2].wait(timeout=2)
        envelope = {"protocol": "pilot-pd-site-v1", "scope": raw["scope"], "action": "collect", "nonce": "9"*32,
                    "expires_at": recorder.lease, "body": {"request_id": raw["request_id"], "engine_identity": identity}}
        if change != "none":
            with pytest.raises((ValueError, OSError)):
                recorder.collect(envelope)
            return
        result = recorder.collect(envelope)
        assert result["watermarks"]["rank-1"]["attempts"] == 0 and result["active_group"] == 0
        assert result["before"] == result["after"] and result["packets"] == raw["packets"]
        assert [r["host_pid"] for r in result["after"]["ranks"]] == pids[1:]
        assert len({r["socket_inode"] for r in result["before"]["ranks"]}) == 2
        assert json.loads((recorder.folder/"dp2-window.json").read_text()) == result
