"""CPU coverage for the dedicated Decode capture and host process-generation binding."""

import copy
import hashlib
import inspect
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import pd_site_decode as decode
from pilot_infra.pd_site_runtime import _inspect


def test_capture_budget_matches_all_registered_sender_windows_without_weakening_the_per_sender_limit():
    from pilot_infra.pd_site_capture import _SiteCapture

    frozen = {"gpu_ids": list(range(8)), "route_pid": 50, "rank_pids": list(range(51, 59)), "engine_uid": 300}
    slots = {"route": 50, **{f"rank-{i}": pid for i, pid in enumerate(frozen["rank_pids"])}}
    packets = [{"pid": pid, "uid": 300, "sequence": i} for pid in slots.values() for i in range(1, 513)]
    pending = iter(packets)

    def packet():
        try:
            return next(pending)
        except StopIteration:
            raise BlockingIOError from None

    capture = SimpleNamespace(frozen=frozen, _left=lambda: 1, _packet=packet, count=0, packets=[])
    _SiteCapture._drain(capture)
    assert len(capture.packets) == 4608
    marks = {name: {"attempts": 512, "lost": False, "busy": False} for name in slots}
    decode.verify_sender_watermarks(frozen, capture.packets, marks)
    pending = iter([packets[0]])
    with pytest.raises(ValueError, match="budget"):
        _SiteCapture._drain(capture)
    with pytest.raises(ValueError, match="sequence"):
        decode.verify_sender_watermarks(frozen, packets[:512] + [{**packets[0], "sequence": 513}], marks)


@pytest.fixture
def capture(monkeypatch):
    scope = {"server_id": "fixture", "role": "decode", "run_id": "a"*32, "task_id": "b"*32,
             "review_digest": "c"*64, "node_identity": "d"*64, "plan_digest": "d"*64,
             "model_digest": "e"*64, "image_digest": "sha256:"+"e"*64, "executor_epoch": "f"*32}
    marker = "0"*32
    identity = {"container_id": "a"*64, "runtime_sha256": "b"*64}
    request = {"protocol": "pilot-pd-site-v1", "action": "collect", "nonce": "d"*32,
               "expires_at": time.time()+60, "scope": scope, "body": {"request_id": marker, "engine_identity": identity}}
    frozen = {"scope": copy.deepcopy(scope), "acceptance_probe_id": marker, "engine_identity": dict(identity),
              "engine_watch": {"init_pid": 200, "role_pids": [201, 202, 203]}, "engine_netns": [4,200],
              "route_pid": 201, "rank_pids": [202,203], "gpu_ids": [7,5], "engine_uid": 1003,
              "parallel": {"tp": 2,"dp": 1,"pp": 1}, "loaded_sources": dict(decode.CANDIDATE),
              "lease_deadline": time.time()+61}
    packets = [{"pid": 201, "uid": 1003, "sequence": 1,
                "event": {"kind": "route", "marker": marker, "room": 12, "path": "/v1/chat/completions"}}]
    for rank, pid in enumerate(frozen["rank_pids"]):
        packets.append({"pid": pid, "uid": 1003, "sequence": 1,
                        "event": {"kind": "committed", "room": 12, "metadata_room": 12, "rank": rank,
                                  "logical_gpu": rank, "rid": "engine-received", "output_committed": True,
                                  "replayed": False, "fake": False, "aborted": False}})
    window = {"scope": copy.deepcopy(scope), "engine_identity": dict(identity), "request_id": marker,
              "complete": True, "packets": packets,
              "watermarks": {slot: {"attempts":1, "lost":False, "busy":False} for slot in ("route","rank-0","rank-1")}}
    monkeypatch.setattr(decode, "observe_runtime", lambda watch, netns: identity)
    def collect():
        return decode.collect_site_decode(request, lambda task, run: frozen, lambda row, probe: window)
    return request, frozen, window, collect


def test_authenticated_decode_window_uses_physical_order_and_actual_request(capture):
    request, frozen, window, collect = capture
    window["packets"].append({**window["packets"][0], "sequence": 2, "event": {"kind": "route", "marker": None,
                                                   "room": 66, "path": "/v1/chat/completions"}})
    window["watermarks"]["route"]["attempts"] = 2
    result = collect()
    assert result["engine_identity"] == frozen["engine_identity"]
    assert result["route"]["observed_marker"] == request["body"]["request_id"]
    assert [r["gpu_id"] for r in result["ranks"]] == [7, 5]
    assert all(r["engine_request_id"] == "engine-received" and r["bootstrap_room"] == 12 for r in result["ranks"])


@pytest.mark.parametrize("defect", ["none", "partial", "unchanged", "wrong_room", "wrong_request", "wrong_location",
                                    "before_missing", "double_after", "post_commit", "reverse", "bad_count", "wrong_metadata",
                                    "wrong_rank", "bad_tokens", "late_aux", "foreign_aux", "legacy", "legacy_aux"])
def test_decode_receipt_requires_each_segment_changed_in_the_bound_interval(capture, monkeypatch, defect):
    from test_pd_site_content import decode_content_packets

    _, frozen, window, collect = capture
    packets, expected, locations = decode_content_packets(monkeypatch, frozen, 12, "engine-received", hybrid=True)
    before, after, commit = packets[1:4]
    if defect == "partial":
        after["event"]["changed_segments"] -= 1
    elif defect == "unchanged":
        after["event"]["content"] = dict(before["event"]["content"])
    elif defect == "wrong_room":
        after["event"].update(room=99, metadata_room=99)
    elif defect == "wrong_request":
        after["event"]["rid"] = "another"
    elif defect == "wrong_location":
        after["event"]["location_sha256"] = "a"*64
    elif defect == "before_missing":
        packets.remove(before)
    elif defect == "double_after":
        packets.insert(3, copy.deepcopy(after))
    elif defect == "post_commit":
        packets[2:4] = [commit, after]
    elif defect == "reverse":
        packets[1:3] = [after, before]
    elif defect == "bad_count":
        after["event"]["changed_segments"] = True
    elif defect == "wrong_metadata":
        after["event"]["metadata_room"] = 99
    elif defect == "wrong_rank":
        after["event"]["rank"] = 1
    elif defect == "bad_tokens":
        after["event"]["input_tokens"] = 25
    elif defect in ("late_aux", "foreign_aux"):
        frozen["loaded_sources"] = decode.AUX_SOURCES
        aux = {**commit, "event": {"kind": "aux_tcp_written", "room": 12, "rank": 0, "aux_index":
               before["event"]["aux_index"] if defect == "late_aux" else before["event"]["aux_index"] + 1,
               "buffer_index": 0, "buffer_count": 1, "payload_bytes": 4, "payload_sha256": "a"*64}}
        packets.insert(4 if defect == "late_aux" else 2, aux)
    elif defect in ("legacy", "legacy_aux"):
        frozen["loaded_sources"] = decode.LEGACY_CANDIDATE if defect == "legacy" else decode.LEGACY_AUX_SOURCES
    window["packets"] = packets
    for i, pid in enumerate(frozen["rank_pids"]):
        group = [p for p in packets if p["pid"] == pid]
        for seq, packet in enumerate(group, 1):
            packet["sequence"] = seq
        window["watermarks"][f"rank-{i}"]["attempts"] = len(group)
    if defect in ("bad_count", "wrong_metadata", "wrong_rank", "bad_tokens", "legacy", "legacy_aux"):
        with pytest.raises(ValueError):
            collect()
        return
    result = collect()
    assert result["ranks"][1]["received_content"] == expected[1]
    assert result["ranks"][1]["received_location_sha256"] == locations[1]
    assert ("received_content" in result["ranks"][0]) == (defect == "none")
    assert ("received_location_sha256" in result["ranks"][0]) == (defect == "none")


@pytest.mark.parametrize("pins", [decode.LEGACY_CANDIDATE, decode.LEGACY_AUX_SOURCES])
def test_previous_receive_pins_stay_readable_without_content(capture, pins):
    _, frozen, _, collect = capture
    frozen["loaded_sources"] = pins
    assert all("received_content" not in row for row in collect()["ranks"])


@pytest.mark.parametrize("defect", ["none", "generation", "range", "partial", "foreign_source", "invalid", "state", "legacy_state"])
def test_bound_receiver_registration_at_advertisement_and_commit(capture, monkeypatch, defect):
    from tests.test_pd_site_content import decode_content_packets

    _, frozen, window, collect = capture
    frozen["loaded_sources"] = decode.CANDIDATE if defect == "foreign_source" else decode.RDMA_SOURCES
    hybrid = defect in {"state", "legacy_state"}
    if hybrid:
        frozen["loaded_sources"] = decode.RDMA_STATE_SOURCES if defect == "state" else decode.RDMA_PAIR_SOURCES
    packets, _, _ = decode_content_packets(monkeypatch, frozen, 12, "engine-received", hybrid=hybrid)
    for packet in packets:
        event = packet["event"]
        if event["kind"] not in ("receive_before", "receive_after"):
            continue
        mr = {"coverage_sha256": "a" * 64, "generation_sha256": "b" * 64, "bytes": event["content"]["kv_bytes"]}
        if hybrid:
            mr["state"] = {"coverage_sha256": "c" * 64, "generation_sha256": "d" * 64, "bytes": event["content"]["state_bytes"]}
        if event["kind"] == "receive_after" and event["rank"] == 0:
            if defect == "partial":
                continue
            if defect == "generation":
                mr["generation_sha256"] = "c" * 64
            if defect == "range":
                mr["coverage_sha256"] = "d" * 64
            if defect == "invalid":
                mr["bytes"] += 1
        event["receiver_mr"] = mr
    window["packets"] = packets
    for index, pid in enumerate(frozen["rank_pids"]):
        window["watermarks"][f"rank-{index}"]["attempts"] = sum(p["pid"] == pid for p in packets)
    if defect in ("foreign_source", "invalid", "legacy_state"):
        with pytest.raises(ValueError):
            collect()
        return
    ranks = collect()["ranks"]
    assert "receiver_mr" in ranks[1] and all("received_content" in row for row in ranks)
    assert ("receiver_mr" in ranks[0]) == (defect in {"none", "state"})


@pytest.mark.parametrize("case", ["warm", "packed", "bad_wire", "cold", "cold_reconnected", "cold_partial", "missing_before", "missing_after",
                                  "new_connection", "peer_changed", "namespace_changed", "mr_changed", "mixed_generation",
                                  "contradiction", "older_connector"])
def test_receiver_queue_pairing_requires_the_same_live_memory_and_connection(capture, monkeypatch, case):
    from tests.test_pd_site_content import decode_content_packets

    _, frozen, window, collect = capture
    frozen["loaded_sources"] = decode.RDMA_SOURCES if case == "older_connector" else decode.RDMA_PAIR_SOURCES
    packets, _, _ = decode_content_packets(monkeypatch, frozen, 12, "engine-received")
    for packet in packets:
        e = packet["event"]
        if e["kind"] not in ("receive_before", "receive_after"):
            continue
        e["receiver_mr"] = {"coverage_sha256": "a" * 64, "generation_sha256": "b" * 64, "bytes": e["content"]["kv_bytes"]}
        before, first = e["kind"] == "receive_before", e["rank"] == 0
        if first and before and case.startswith("cold"):
            e["receiver_route_pristine"] = True
            continue
        if first and ((before and case == "missing_before") or (not before and case == "missing_after")):
            continue
        generation = 2 if first and case.startswith("cold") else 71
        queues = {"path": {"netns": [4, 200], "major_minor": "231:48", "port": 1},
                  "peers": [["1" * 64, "2" * 64, generation], ["3" * 64, "4" * 64, generation]]}
        if first and not before:
            if case in {"new_connection", "cold_reconnected"}:
                for peer in queues["peers"]:
                    peer[2] += 1
            elif case == "cold_partial":
                queues["peers"].pop()
            elif case == "mixed_generation":
                queues["peers"][1][2] += 1
            elif case == "peer_changed":
                queues["peers"][1][1] = "5" * 64
            elif case == "namespace_changed":
                queues["path"]["netns"][1] += 1
            elif case == "mr_changed":
                e["receiver_mr"]["generation_sha256"] = "d" * 64
            elif case == "contradiction":
                e["receiver_route_pristine"] = True
        if case in {"packed", "bad_wire"} and first:
            from pilot_infra.pd_rdma_targets import _pilot_pack_queues

            wire = _pilot_pack_queues(queues)
            if case == "bad_wire":
                wire[2] = wire[2][:-4]
            e["receiver_queues"] = wire
        else:
            e["receiver_queues"] = queues
    window["packets"] = packets
    for rank, pid in enumerate(frozen["rank_pids"]):
        window["watermarks"][f"rank-{rank}"]["attempts"] = sum(p["pid"] == pid for p in packets)
    if case in {"mixed_generation", "contradiction", "older_connector", "bad_wire"}:
        with pytest.raises(ValueError):
            collect()
        return
    ranks = collect()["ranks"]
    assert "receiver_queues" in ranks[1] and all("received_content" in row for row in ranks)
    assert ("receiver_queues" in ranks[0]) == (case in {"warm", "cold", "packed"})
    assert ("receiver_mr" in ranks[0]) == (case != "mr_changed")


@pytest.mark.parametrize("defect", [
    "archive", "unsealed", "generation", "before_generation", "after_generation", "unreviewed_source",
    "foreign_window", "foreign_uid", "foreign_pid", "wrong_rank_process", "extra_dp", "duplicate_room",
    "foreign_path", "truncated", "duplicate_commit", "wrong_room", "fake", "abort", "missing_abort",
    "replayed", "not_applied", "foreign_id", "rank_bool", "expired", "final_drop", "no_watermark",
    "producer_loss", "producer_busy", "seq_gap",
])
def test_decode_rejects_unproven_observations(capture, monkeypatch, defect):
    request, frozen, window, collect = capture
    packets = window["packets"]
    event = packets[1]["event"]
    if defect == "archive":
        packets[1]["event"] = {"event":"decode_commit","rid":"engine-received","rank":0,"room":12,
                                "metadata_valid":True,"fake":False}
    elif defect == "unsealed":
        window["complete"] = False
    elif defect == "generation":
        window["engine_identity"]["runtime_sha256"] = "c"*64
    elif defect in ("before_generation","after_generation"):
        results = iter([{}] if defect == "before_generation" else [frozen["engine_identity"], {}])
        monkeypatch.setattr(decode, "observe_runtime", lambda *_: next(results))
    elif defect == "unreviewed_source":
        frozen["loaded_sources"][decode.DECODE] = "0"*64
    elif defect == "foreign_window":
        window["scope"]["run_id"] = "c"*32
    elif defect == "foreign_uid":
        packets[1]["uid"] = 1004
    elif defect == "foreign_pid":
        packets[0]["pid"] = 204
    elif defect == "wrong_rank_process":
        packets[1]["pid"] = packets[2]["pid"]
    elif defect == "extra_dp":
        frozen["parallel"]["dp"] = 2
    elif defect == "duplicate_room":
        packets.append({**packets[0], "event": {**packets[0]["event"], "marker": None}})
    elif defect == "foreign_path":
        packets[0]["event"]["path"] = "/generate"
    elif defect == "truncated":
        packets.pop()
    elif defect == "duplicate_commit":
        packets.append(packets[1])
    elif defect == "wrong_room":
        event["metadata_room"] = 13
    elif defect == "missing_abort":
        del event["aborted"]
    elif defect == "expired":
        request["expires_at"] = time.time()-1
    elif defect == "no_watermark":
        window.pop("watermarks")
    elif defect == "final_drop":
        window["watermarks"]["rank-1"]["attempts"] += 1
    elif defect in {"producer_loss","producer_busy"}:
        window["watermarks"]["route"]["lost" if defect == "producer_loss" else "busy"] = True
    elif defect == "seq_gap":
        packets[0]["sequence"] = 2
    else:
        key, bad = {"fake": ("fake", True), "abort": ("aborted", True), "replayed": ("replayed", True),
                    "not_applied": ("output_committed", False), "foreign_id": ("rid","other"),
                    "rank_bool": ("rank", False)}[defect]
        event[key] = bad
    with pytest.raises(ValueError):
        collect()


def test_engine_packaging_refuses_arbitrary_sources_and_does_not_edit_input():
    sources = dict.fromkeys(decode.ORIGINAL, "print('unrelated')\n")
    before = dict(sources)
    with pytest.raises(ValueError, match="Unsupported"):
        decode.build_site_decode_sources(sources)
    assert sources == before


@pytest.mark.skipif(sys.platform != "linux", reason="Linux SCM_CREDENTIALS")
def test_actual_local_datagram_supplies_kernel_sender_credentials():
    with tempfile.TemporaryDirectory(prefix="pd-rank-") as root:
        path = str(Path(root) / "observer.sock")
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
            receiver.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
            receiver.bind(path)
            receiver.settimeout(2)
            sender.sendto(json.dumps({"sequence":1,"event":{"kind":"route"}}).encode(), path)
            assert decode.read_engine_packet(receiver) == {"pid": os.getpid(), "uid": os.getuid(),
                                                          "sequence":1, "event":{"kind":"route"}}
            sender.sendto(b"x"*2049, path)
            with pytest.raises(ValueError, match="truncated"):
                decode.read_engine_packet(receiver)


def test_generation_changes_after_restart_and_wrong_container_is_refused(tmp_path):
    container = "a"*64
    namespace = tmp_path / "net-ns"
    namespace.touch()
    stat = namespace.stat()
    netns = [stat.st_dev, stat.st_ino]
    boot = tmp_path / "sys/kernel/random/boot_id"
    boot.parent.mkdir(parents=True)
    boot.write_text("00000000-0000-0000-0000-111111111111")
    def process(pid, ticks):
        base = tmp_path / str(pid)
        (base / "ns").mkdir(parents=True, exist_ok=True)
        if not (base / "ns/net").exists():
            os.link(namespace, base / "ns/net")
        (base / "stat").write_text(f"{pid} (python (router)) S " + "0 "*18 + str(ticks))
        (base / "status").write_text(f"NSpid:\t{pid}\t{1 if pid==800 else 3}\n")
        (base / "cgroup").write_text(f"0::/system.slice/docker-{container}.scope")
    process(800, 2200)
    process(801, 2300)
    watch = {"init_pid":800, "role_pids":[801]}
    before = _inspect(tmp_path, watch, netns)
    assert before["container_id"] == container
    process(801, 2400)
    assert _inspect(tmp_path, watch, netns)["runtime_sha256"] != before["runtime_sha256"]
    (tmp_path / "801/cgroup").write_text("0::/docker/" + "b"*64)
    with pytest.raises(ValueError, match="init identity"):
        _inspect(tmp_path, watch, netns)


@pytest.fixture
def capture_transport(capture, monkeypatch):
    from pilot_infra import pd_site_capture as site

    _, frozen, _, _ = capture
    monkeypatch.setattr(site, "_private_root", lambda root: root)
    monkeypatch.setattr(site, "_sync_directory", lambda _: None)
    monkeypatch.setattr(site, "observe_runtime", lambda *_: frozen["engine_identity"])
    # Windows coverage uses real datagram scheduling and storage. The independently
    # exercised Linux-specific sender credentials are injected at the receive boundary.
    def bind(path, _):
        receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiver.bind(("127.0.0.1", 0))
        receiver.setblocking(False)
        path.touch()
        return receiver
    monkeypatch.setattr(site, "_bind", bind)
    monkeypatch.setattr(site, "read_engine_packet", lambda r: json.loads(r.recv(4096)))
    return site


@pytest.mark.parametrize("case", ["ok", "lost", "overflow", "earlier_room", "foreign_early", "expired", "tail_drop"])
def test_capture_thread_seals_only_the_original_window(tmp_path, capture, capture_transport, monkeypatch, case):
    site = capture_transport
    request, frozen, window, _ = capture
    if case == "overflow":
        monkeypatch.setattr(site, "MAX_PACKETS", 2)
    def reserve():
        return site.SiteDecodeCapture(tmp_path, frozen["scope"], frozen["acceptance_probe_id"], frozen["lease_deadline"])
    with reserve() as recording, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
        dest = recording.receiver.getsockname()
        if case == "earlier_room":
            first = window["packets"][0]
            sender.sendto(json.dumps({**first, "event": {**first["event"], "marker": None}}).encode(), dest)
        recording.arm(frozen)
        if case == "lost":
            recording.close()
        else:
            for packet in window["packets"]:
                event = packet["event"]
                slot = "route" if event["kind"] == "route" else f"rank-{event['rank']}"
                recording.pages[slot][8:16] = packet["sequence"].to_bytes(8, "big")
                sender.sendto(json.dumps(packet).encode(), dest)
            if case == "tail_drop":
                recording.pages["route"][8:16] = (2).to_bytes(8, "big")
        if case == "expired":
            monkeypatch.setattr(recording, "_left", lambda: -1)
        if case == "foreign_early":
            with pytest.raises(ValueError, match="Foreign"):
                recording.collect({**request, "nonce": "invalid"})
        if case in {"ok", "foreign_early"}:
            result = recording.collect(request)
            assert json.loads((recording.folder / "result.json").read_text()) == result
            admitted = json.loads((recording.folder / "capture.json").read_text())
            assert admitted["received_events"] == 3 and admitted["watermarks"] == window["watermarks"]
            assert [row["gpu_id"] for row in result["ranks"]] == [7,5]
        else:
            with pytest.raises(ValueError):
                recording.collect(request)
            assert not (recording.folder / "result.json").exists()
    assert (recording.folder / "claim.json").is_file() and not recording.socket_path.exists()
    with pytest.raises(FileExistsError):
        reserve()


@pytest.mark.parametrize("case", ["complete", "cancel", "shared_room", "predates", "before_acceptance", "between_periods",
                                  "lost", "missing_tail", "expired", "quota"])
def test_concurrent_capture_preserves_original_sequences_and_own_seals(tmp_path, capture, capture_transport, monkeypatch, case):
    from pilot_infra.pd_site_observer import PDSiteObserver

    request, frozen, original, _ = capture
    key_a = frozen["scope"]["run_id"], "service", "first", "1" * 32
    key_b = key_a[0], "service", "second", "2" * 32
    high_room = 2**64 - 1
    emitted = []
    def envelope(key):
        return {**request, "body": {**request["body"], "request_id": key[-1]}}
    with capture_transport.SiteDecodeCapture(tmp_path, frozen["scope"], frozen["acceptance_probe_id"], frozen["lease_deadline"]) as recorder:
        recorder.concurrent_limit = 2
        recorder.keep_channel = True
        def publish_old_room():
            packet = original["packets"][0]
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
                sender.sendto(json.dumps({**packet, "event": {**packet["event"], "room": 14, "marker": None}}).encode(),
                              recorder.receiver.getsockname())
        if case == "before_acceptance":
            publish_old_room()
        recorder.arm(frozen)
        deadline = frozen["lease_deadline"] - 1
        def emit(index, key, room):
            original_packet = original["packets"][index]
            event = {**original_packet["event"], "room": room}
            if index == 0:
                event["marker"] = key[-1]
                slot = "route"
            else:
                event.update(metadata_room=room, rid=key[2])
                slot = f"rank-{index - 1}"
            watermark = recorder.pages[slot]
            watermark[2] = 1
            seq = int.from_bytes(watermark[8:16], "big") + 1
            watermark[8:16] = seq.to_bytes(8, "big")
            packet = {**original_packet, "event": event, "sequence": seq}
            emitted.append(packet)
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
                sender.sendto(json.dumps(packet).encode(), recorder.receiver.getsockname())
            watermark[2] = 0
        for index in range(3):
            emit(index, (None, None, "deployment", frozen["acceptance_probe_id"]), 12)
        recorder.collect(request)
        emitted.clear()
        if case == "between_periods":
            publish_old_room()
            with pytest.raises(ValueError, match="did not end cleanly"):
                recorder.arm_attempt((key_a[0], "service", "unused", "3" * 32), deadline)
        recorder.arm_attempt(key_a, deadline)
        recorder.arm_attempt(key_a, deadline)
        emit(0, key_a, high_room)
        if case == "predates":
            emit(0, key_b, 14)
        recorder.arm_attempt(key_b, deadline)
        room_b = high_room if case == "shared_room" else 14
        if case != "predates":
            emit(0, key_b, room_b)
        for index in (1, 2):
            emit(index, key_b, room_b)
            emit(index, key_a, high_room)
        if case == "lost":
            recorder.pages["rank-1"][1] = 1
        elif case == "missing_tail":
            recorder.pages["rank-1"][8:16] = (3).to_bytes(8, "big")
        elif case == "expired":
            recorder.attempts[key_b]["end"] = time.monotonic() - 1
        if case == "cancel":
            recorder.cancel_attempt(key_b)
            recorder.cancel_attempt(key_b)
            with pytest.raises(FileExistsError):
                recorder.arm_attempt(key_b, deadline)
        elif case == "quota":
            with monkeypatch.context() as limited:
                limited.setattr(capture_transport, "MAX_ONLINE_ARCHIVE_BYTES", recorder.online_archive_bytes + 1)
                with pytest.raises(ValueError, match="byte limit"):
                    recorder.collect_attempt(key_b, envelope(key_b))
        elif case != "complete":
            with pytest.raises(ValueError):
                recorder.collect_attempt(key_b, envelope(key_b))
        else:
            recorder.collect_attempt(key_b, envelope(key_b))
        assert key_a in recorder.attempts and recorder.pages["route"][0] == 1
        if case in ("lost", "missing_tail", "shared_room"):
            with pytest.raises(ValueError):
                recorder.collect_attempt(key_a, envelope(key_a))
        else:
            recorder.collect_attempt(key_a, envelope(key_a))
        assert sum(f.stat().st_size for folder in recorder.folder.glob("online-*") for f in folder.iterdir()) == recorder.online_archive_bytes
        for key, room in ((key_a, high_room), (key_b, 14)):
            folder = recorder.folder / ("online-" + key[-1])
            if case != "complete" and (key == key_b or case in ("lost", "missing_tail", "shared_room")):
                assert not (folder / "window.json").exists()
                continue
            result = json.loads((folder / "result.json").read_bytes())
            reader = SimpleNamespace(_original_capture=lambda *_, source=folder: (source, [7, 5]))
            seal = PDSiteObserver._sealed_online_window(reader, frozen["scope"], envelope(key)["body"], frozen, key, result)
            trace = json.dumps(emitted, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
            assert seal["trace_sha256"] == hashlib.sha256(trace).hexdigest()
            assert seal["room"] == str(room) and seal["attempt"] == key[-1] and seal["end"] == [2, 2, 2]
            assert seal["start"] == ([0, 0, 0] if key == key_a else [1, 0, 0])
            assert all(row["engine_request_id"] == key[2] and row["bootstrap_room"] == room for row in result["ranks"])
            (folder / "window.json").write_text(json.dumps({**seal, "start": seal["end"]}))
            with pytest.raises(ValueError):
                PDSiteObserver._sealed_online_window(reader, frozen["scope"], envelope(key)["body"], frozen, key, result)


@pytest.mark.skipif(sys.platform != "linux", reason="Linux pathname socket and kernel sender PIDs")
def test_real_capture_seals_datagrams_from_distinct_processes(capture, monkeypatch):
    from pilot_infra import pd_site_capture as site

    request, frozen, window, _ = capture
    monkeypatch.setattr(site, "observe_runtime", lambda *_: frozen["engine_identity"])
    with tempfile.TemporaryDirectory(prefix="pd-rec-") as tmp, site.SiteDecodeCapture(
            tmp, frozen["scope"], frozen["acceptance_probe_id"], frozen["lease_deadline"]) as recording:
        writer = ("import json, sys\n_pilot_site_pages = {}\n_pilot_site_loss = set()\n"
                  + inspect.getsource(decode._pilot_emit_site_decode).replace("/run/pilot-pd-evidence/",
                                                                            str(recording.channel_dir) + "/")
                  + "\nfor line in sys.stdin:\n _pilot_emit_site_decode(sys.argv[1],json.loads(line));print('ok',flush=True)")
        workers = []
        try:
            for slot in ("route","rank-0","rank-1"):
                workers.append(subprocess.Popen([sys.executable,"-c",writer,slot],
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True))
            pids = [worker.pid for worker in workers]
            frozen.update(route_pid=pids[0], rank_pids=pids[1:], engine_uid=os.getuid(),
                          engine_watch={"init_pid":pids[0], "role_pids":pids})
            recording.arm(frozen)
            for worker, packet in zip(workers, window["packets"], strict=True):
                worker.stdin.write(json.dumps(packet["event"]) + "\n")
                worker.stdin.flush()
                assert worker.stdout.readline().strip() == "ok"
            result = recording.collect(request)
            assert len(result["ranks"]) == 2 and result["route"]["observed_marker"] == frozen["acceptance_probe_id"]
            for worker, packet in zip(workers, window["packets"], strict=True):
                worker.stdin.write(json.dumps(packet["event"]) + "\n")
                worker.stdin.flush()
                assert worker.stdout.readline().strip() == "ok"
        finally:
            for worker in workers:
                worker.stdin.close()
                try:
                    worker.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    worker.kill()
                    worker.wait(timeout=2)
                worker.stdout.close()


@pytest.mark.parametrize("failure", ["mapping", "lease_timer", "reader_thread"])
def test_partial_capture_releases_open_handles_and_keeps_run_claim(tmp_path, capture, monkeypatch, failure):
    from pilot_infra import pd_site_capture as site

    _, frozen, _, _ = capture
    monkeypatch.setattr(site, "_private_root", lambda root: root)
    monkeypatch.setattr(site, "_sync_directory", lambda _: None)
    monkeypatch.setattr(site, "observe_runtime", lambda *_: frozen["engine_identity"])
    maps, sockets = [], []
    actual_map = site.mmap.mmap
    def allocate(fd, size):
        if failure == "mapping" and len(maps) == 2:
            raise OSError("injected allocation failure")
        page = actual_map(fd, size)
        maps.append(page)
        return page
    def bind(path, _):
        receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiver.bind(("127.0.0.1", 0))
        receiver.setblocking(False)
        sockets.append(receiver)
        path.touch()
        return receiver
    def fail_start(_):
        raise RuntimeError("injected thread startup failure")
    monkeypatch.setattr(site.mmap, "mmap", allocate)
    monkeypatch.setattr(site, "_bind", bind)
    monkeypatch.setattr(site, "read_engine_packet", lambda receiver: receiver.recv(4096))
    if failure == "lease_timer":
        monkeypatch.setattr(threading.Timer, "start", fail_start)
    scope, marker, lease = frozen["scope"], frozen["acceptance_probe_id"], frozen["lease_deadline"]
    with pytest.raises((OSError, RuntimeError), match="injected"):
        recording = site.SiteDecodeCapture(tmp_path, scope, marker, lease)
        if failure == "reader_thread":
            monkeypatch.setattr(threading.Thread, "start", fail_start)
            recording.arm(frozen)
    assert maps and all(page.closed for page in maps)
    assert len(sockets) == (0 if failure == "mapping" else 1)
    assert all(receiver.fileno() == -1 for receiver in sockets)
    folder = tmp_path / scope["run_id"]
    assert not (folder / "channel/events.sock").exists() and not (folder / "result.json").exists()
    assert (folder / "claim.json").is_file()
    with pytest.raises(FileExistsError):
        site.SiteDecodeCapture(tmp_path, scope, marker, lease)


@pytest.mark.parametrize("failure", ["closed", "full"])
def test_engine_returns_normally_and_loss_prevents_acceptance(monkeypatch, capture, failure):
    _, _, window, collect = capture
    page = bytearray(16)
    page[0] = 1
    monkeypatch.setattr(decode, "_pilot_site_pages", {(os.getpid(), "route"): (page, threading.Lock())})
    monkeypatch.setattr(decode, "_pilot_site_loss", set())
    def unavailable(*_):
        raise FileNotFoundError if failure == "closed" else BlockingIOError
    monkeypatch.setattr(socket, "AF_UNIX", 1, raising=False)
    monkeypatch.setattr(socket, "socket", unavailable)
    def business():
        decode._pilot_emit_site_decode("route", window["packets"][0]["event"])
        return "normal response"
    assert business() == "normal response"
    assert page[1] == 1 and page[2] == 0
    # Even when an otherwise complete set of events exists, a missed final
    # duplicate/negative event cannot silently pass the independent comparison.
    window["watermarks"]["route"]["lost"] = bool(page[1])
    with pytest.raises(ValueError, match="failed delivery"):
        collect()
    page[0] = 2
    assert business() == "normal response" and int.from_bytes(page[8:16], "big") == 1


@pytest.mark.parametrize("content", [None, [], "invalid", {}, {"pages":2}])
def test_paged_receive_event_rejects_malformed_content(content):
    with pytest.raises(ValueError, match="Decode request token content"):
        decode._receive_event({"kind":"receive_after", "page_size":4, "request_payload_sha256":"a" * 64, "content":content}, 0)
