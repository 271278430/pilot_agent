import copy
import inspect
import json
import os
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

import pytest

from pilot_infra import pd_attention_dp_runtime as runtime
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
    ranks = [{"rank": i, "gpu_id": 5-i, "gpu_uuid": f"musa-{5-i}", "host_pid": pids[i+1],
              "endpoint": endpoints[i], "socket_inode": 1800+i} for i in range(2)]
    snapshot = {"engine_identity": identity, "ranks": ranks, "request_transport_verified": False}
    marks = {slot: {"attempts": sum(p["pid"] == pid for p in packets), "lost": False, "busy": False}
             for slot, pid in zip(("route", "rank-0", "rank-1"), pids, strict=True)}
    return {"scope": scope, "request_id": marker, "packets": packets, "watermarks": marks, "complete": True,
            "engine_identity": identity, "before": snapshot, "after": copy.deepcopy(snapshot), "route_pid": pids[0], "engine_uid": uid,
            "source_sha256": attention_dp_candidate_sources(role), "pd_dp_protocol": "attention_dp2_tcp_v1", "active_group": group, "formal_acceptance": False}


@pytest.mark.parametrize("defect", ["none", "unused_rank", "source", "stale_inode", "room", "generation", "missing_send", "stale_target",
                                    "wrong_endpoint", "lost_watermark", "unverified_source", "stale_commit", "content", "aux"])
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
    result = runtime.compare_attention_dp_windows(prefill, decode)
    assert result["formal_acceptance"] is False
    assert result["status"] == ("matched" if defect == "none" else "unconfirmed")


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


@pytest.mark.skipif(not sys.platform.startswith("linux") or os.getuid() == 0, reason="requires non-root Linux worker sockets")
@pytest.mark.parametrize("change", ["none", "quiet_gpu", "swapped_listeners", "quiet_exit"])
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
        devices = {5: "musa-5", 4: "musa-4"}
        memory = {pids[1]: {"musa-5": 10}, pids[2]: {"musa-4": 24}}
        monkeypatch.setattr(runtime, "calibration_process_memory", lambda _: (devices, memory))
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
            memory[pids[2]] = {"musa-5": 24}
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
