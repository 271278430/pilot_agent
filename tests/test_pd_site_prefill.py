"""KV connector diagnostics, loss handling and offline replay of the pinned Prefill source."""

import ast
import copy
import dataclasses
import hashlib
import json
import os
import socket
import sqlite3
import struct
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import MethodType, SimpleNamespace

import pytest

from pilot_infra import pd_site_decode
from pilot_infra import pd_site_prefill as pd
from pilot_infra.store import digest
from tests.pd_prefill_cpu_scenario import (
    direct_layout_cases,
    prefill_content_packets,
    run_cpu_scenario,
)


@pytest.mark.skipif(sys.platform != "linux", reason="Linux SCM_CREDENTIALS")
def test_raw_connector_packet_reaches_prefill_observer():
    event = {"seq": 0, "room": 123, "kind": "batch_return", "return_code": -13}
    sender, receiver = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
    with sender, receiver:
        receiver.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        sender.send(json.dumps(event).encode("ascii"))
        assert pd.read_prefill_packet(receiver) == {"pid": os.getpid(), "uid": os.getuid(), "event": event}
        sender.send(b'{"sequence":1,"event":{}}')
        with pytest.raises(ValueError, match="Prefill"):
            pd.read_prefill_packet(receiver)


@pytest.fixture
def capture(monkeypatch):
    scope = {"role": "prefill", "run_id": "b" * 32}
    identity = {"container_id": "a" * 64, "runtime_sha256": "c" * 64}
    frozen = {"scope": scope, "engine_identity": identity, "engine_netns": [4, 102],
              "engine_watch": {"init_pid": 7, "role_pids": [31, 32]}, "rank_pids": [31, 32],
              "gpu_ids": [3, 1], "engine_uid": 501, "loaded_connector_sha256": pd.CANDIDATE_SHA256,
              "lease_deadline": time.time() + 30}
    packets = []
    shapes = [("schedule", {"should_skip": False}), ("peer", {"dummy": False}),
              ("batch_return", {"block_count": 2, "submitted_bytes": 128, "return_code": 0, "registered_kv_mapping": True}),
              ("direct_return", {"return_code": 0})]
    for rank, pid in enumerate(frozen["rank_pids"]):
        for part in (0, 1):
            for index, (kind, values) in enumerate(shapes):
                packets.append({"pid": pid, "uid": 501, "event": {
                    "room": 71, "seq": 4 * part + index + 2, "rank": rank, "logical_gpu": rank,
                    "tp": 2, "pp": 1, "cp": 1, "dp_rank": 0, "start": part * 3, "stop": part * 3 + 3,
                    "step": None, "final": part == 1, "kind": kind, **values}})
    window = {"scope": dict(scope), "engine_identity": dict(identity), "room": 71, "complete": True, "packets": packets}
    monkeypatch.setattr(pd, "observe_runtime", lambda *_: dict(identity))
    return frozen, window, lambda: pd.inspect_site_prefill(frozen, 71, lambda *_: window)


def test_two_ranks_and_chunk_lengths_never_imply_formal_delivery(capture):
    _, _, inspect = capture
    result = inspect()
    rows = result["rank_diagnostics"]
    assert [r["gpu_id"] for r in rows] == [3, 1] and all(r["complete_direct_kv"] for r in rows)
    assert rows[0]["chunks"][-1]["final"] and not rows[0]["chunks"][0]["final"]
    assert rows[0]["chunks"][0]["batches"] == [
        {"block_count": 2, "submitted_bytes": 128, "acknowledged_bytes": 128, "return_code": 0}]
    assert result["formal_acceptance"] is False and "ranks" not in result and "route" not in result
    assert {"typed_additional_state", "auxiliary_transfer"} <= set(result["missing_evidence"])


@pytest.mark.parametrize("defect", ["none", "foreign_pid", "wrong_rank", "missing_tail", "replayed_part", "wrong_source", "other_room"])
def test_fixed_native_batches_reassemble_only_inside_enrolled_rank_socket(capture, defect):
    from pilot_infra.pd_rdma_events import sender_writes
    from tests.test_pd_rdma_candidate import native_call

    frozen, window, observe = capture
    frozen.update(loaded_sources=pd.RDMA_SOURCES, loaded_connector_sha256=pd.RDMA_SOURCES[pd.CONNECTOR])
    if defect == "wrong_source":
        frozen.update(loaded_sources=pd.PREFILL_CANDIDATE, loaded_connector_sha256=pd.CANDIDATE_SHA256)
    original, window["packets"] = window["packets"], []
    for rank, pid in enumerate(frozen["rank_pids"]):
        rank_packets = []
        for packet in (p for p in original if p["pid"] == pid):
            batch = packet["event"]
            if batch["kind"] == "batch_return":
                batch.update(block_count=1, submitted_bytes=64)
                room = 72 if defect == "other_room" else 71
                call = 1 + int(batch["final"])
                rows = native_call(rank=rank, room=room, call=call, chain=6+call)
                for part, values in enumerate((rows[:8], rows[8:])):
                    if defect == "missing_tail" and part:
                        continue
                    event = {**batch, "kind": "native_writes", "room": room, "call": call,
                             "part": 0 if defect == "replayed_part" else part, "parts": 2, "rows": values}
                    if defect == "wrong_rank":
                        event["rank"] ^= 1
                    rank_packets.append({**packet, "pid": 999 if defect == "foreign_pid" else pid, "event": event})
            rank_packets.append(packet)
        for seq, packet in enumerate(rank_packets, start=1):
            packet["event"]["seq"] = seq
        window["packets"].extend(rank_packets)
    if defect in ("none", "other_room"):
        info = observe()
        for rank, row in enumerate(info["rank_diagnostics"]):
            if defect == "other_room":
                assert row["rdma_calls"] == []
            else:
                assert sender_writes(row["rdma_calls"], 71, rank)["kv_bytes"] == 128
            assert row["sequence_contiguous"] and info["formal_acceptance"] is False
    else:
        with pytest.raises(ValueError):
            observe()


@pytest.mark.parametrize("defect", ["none", "short_request", "changed_source", "missing_target", "changed_state_slot",
                                    "changed_state_count", "state_bytes", "missing_tail", "early_state", "changed_rid",
                                    "duplicate_expected", "old_pin", "unreviewed", "extra_summary_field", "head_slice"])
def test_source_receipt_binds_independent_request_buffers_to_the_acknowledged_final_batch(capture, defect):
    from pilot_infra.pd_site_prefill_capture import _observed_request, diagnostic_receipt

    frozen, window, inspect = capture
    marker, rid = "1" * 32, "engine-test-rid"
    pins = {"image_digest": "sha256:" + "a" * 64, "model_digest": "c" * 64, "node_identity": "e" * 64}
    frozen["scope"].update(pins)
    window["scope"].update(pins)
    frozen.update(loaded_sources=pd.PREFILL_CANDIDATE, route_pid=33, acceptance_probe_id=marker,
                  pd_state_manifest={**pins, "schema_version": 1, "inspection_complete": True, "ranks": [
                      {"rank": i, "gpu_id": gpu, "required_types": ["mamba"] if i == 0 else []}
                      for i, gpu in enumerate(frozen["gpu_ids"])]})
    summaries = [{"pages": 2, "kv_buffers": 4, "kv_bytes": 96, "state_buffers": n, "state_bytes": n * 8,
                  "segments": 8 + n, "layout_sha256": "4" * 64, "payload_sha256": "5" * 64} for n in (2, 0)]
    locations = ["a" * 64, "b" * 64]
    packets = prefill_content_packets(frozen, 71, rid, summaries, locations)
    rank = [p for p in packets if p["pid"] == frozen["rank_pids"][0]]
    def get(kind):
        return next(p["event"] for p in rank if p["event"]["kind"] == kind)
    if defect == "short_request":
        for p in rank:
            if p["event"]["final"]:
                p["event"]["stop"] = 1
    elif defect == "changed_source":
        get("batch_return")["source_location_sha256"] = "9" * 64
    elif defect == "head_slice":
        get("batch_return")["kind"] = "slice"
        packets.remove(next(p for p in rank if p["event"]["kind"] == "direct_return"))
        for seq, packet in enumerate((p for p in packets if p["pid"] == frozen["rank_pids"][0]), 1):
            packet["sequence"] = seq
    elif defect == "missing_target":
        del get("batch_return")["destination_location_sha256"]
    elif defect == "changed_state_slot":
        get("state_mapping")["source_state_sha256"] = "f" * 64
    elif defect == "changed_state_count":
        get("state_mapping").update(source_count=1, destination_count=1)
        get("state_batch")["block_count"] = 1
    elif defect == "state_bytes":
        get("state_mapping")["expected_bytes"] = get("state_batch")["submitted_bytes"] = 15
    elif defect == "missing_tail":
        packets.remove(rank[-1])
    elif defect == "changed_rid":
        get("expected_content")["rid"] += "-other"
    elif defect == "early_state":
        rank[5]["event"], rank[6]["event"] = rank[6]["event"], rank[5]["event"]
    elif defect == "duplicate_expected":
        packets.append({**rank[1], "sequence": rank[-1]["sequence"] + 1})
    elif defect == "old_pin":
        frozen.update(loaded_sources=pd.PRE_CONTENT_SOURCES, loaded_connector_sha256=pd.PRE_CONTENT_SOURCES[pd.CONNECTOR])
    elif defect == "unreviewed":
        del frozen["pd_state_manifest"]
    elif defect == "extra_summary_field":
        get("expected_content")["summary"]["addr"] = 1
    room, actual_rid, window["packets"] = _observed_request(frozen, packets)
    assert room == 71 and actual_rid == rid
    result = inspect()
    record = {"source_sha256": frozen["loaded_sources"], "producer_tail_verified": True, "scope": frozen["scope"],
              "request_id": marker, "engine_request_id": actual_rid, "engine_identity": frozen["engine_identity"],
              "diagnostic": result, "status": "observed"}
    rows = diagnostic_receipt(record)["diagnostic"]["ranks"]
    if defect == "head_slice":
        assert rows[0]["head_slice_calls"] == 1 and all(not rows[0].get(k) for k in ("transfer_source", "complete_direct_kv"))
        assert "head_slice_calls" not in rows[1]
        assert "head_slice_calls" not in diagnostic_receipt({**record, "producer_tail_verified": False})["diagnostic"]["ranks"][0]
    assert not result["formal_acceptance"]
    assert ("model_required_kv_layer_inventory" not in result["missing_evidence"]) == (defect == "none")
    for i, row in enumerate(rows):
        expected = defect == "none" or (i == 1 and defect not in ("old_pin", "unreviewed"))
        assert ("transfer_source" in row) == expected
        assert ("destination_location_sha256" in row) == expected
        assert ("transfer_blocker" in row) == (not expected and defect != "old_pin")
        if expected:
            assert row["transfer_source"] == summaries[i] and row["destination_location_sha256"] == locations[i]
        elif defect != "old_pin":
            assert row["transfer_blocker"] == "prefill_content_unverified"
        assert "source_location_sha256" not in row
    record["source_sha256"] = pd.PRE_CONTENT_SOURCES
    assert all("transfer_source" not in r for r in diagnostic_receipt(record)["diagnostic"]["ranks"])


@pytest.mark.parametrize("defect", ["source", "destination", "byte_count", "peer_changed", "scope_missing", "gap",
                                    "duplicate_schedule", "short_tail", "early_terminal", "missing_binding",
                                    "premature_sample", "overlapped_ack", "old_single_chunk_pin"])
def test_chunked_source_requires_every_page_mapping_and_one_peer(capture, monkeypatch, defect):
    from tests.test_pd_site_content import chunked_prefill_packets, decode_content_packets

    frozen, window, inspect = capture
    pins = {"image_digest": "sha256:" + "a" * 64, "model_digest": "c" * 64, "node_identity": "e" * 64}
    frozen["scope"].update(pins)
    window["scope"].update(pins)
    frozen.update(loaded_sources=pd.PREFILL_CANDIDATE, route_pid=33, acceptance_probe_id="1" * 32,
                  pd_state_manifest={**pins, "schema_version": 1, "inspection_complete": True, "ranks": [
                      {"rank": i, "gpu_id": gpu, "required_types": ["mamba"]} for i, gpu in enumerate(frozen["gpu_ids"])]})
    _, summaries, locations = decode_content_packets(monkeypatch, frozen, 71, "decode", hybrid=True)
    packets = chunked_prefill_packets(monkeypatch, frozen, 71, "prefill", summaries, locations, hybrid=True)
    window["packets"] = [{**p, "event": {**p["event"], "seq": p["sequence"]}} for p in packets if p["pid"] != 33]
    assert [r["chunk_count"] for r in inspect()["rank_diagnostics"]] == [2, 2]
    events = [p["event"] for p in window["packets"] if p["pid"] == frozen["rank_pids"][0]]
    first = next(e for e in events if e["kind"] == "batch_return")
    if defect == "old_single_chunk_pin":
        from pilot_infra.pd_site_prefill_capture import diagnostic_receipt

        record = {"source_sha256": pd.SINGLE_CHUNK_SOURCES, "producer_tail_verified": True, "scope": frozen["scope"],
                  "request_id": frozen["acceptance_probe_id"], "engine_request_id": "prefill", "engine_identity": frozen["engine_identity"],
                  "diagnostic": inspect(), "status": "observed"}
        assert all(row.get("transfer_blocker") and "transfer_source" not in row for row in diagnostic_receipt(record)["diagnostic"]["ranks"])
        frozen.update(loaded_sources=pd.SINGLE_CHUNK_SOURCES, loaded_connector_sha256=pd.SINGLE_CHUNK_SOURCES[pd.CONNECTOR])
        assert all(row.get("transfer_blocker") and "transfer_source" not in row for row in inspect()["rank_diagnostics"])
        return
    if defect == "overlapped_ack":
        ack = next(e for e in events if e["kind"] == "direct_return" and not e["final"])
        for item in events:
            if item["seq"] > ack["seq"]:
                item["seq"] -= 1
        ack["seq"] = len(events)
        assert [r["chunk_count"] for r in inspect()["rank_diagnostics"]] == [2, 2]
        return
    if defect == "premature_sample":
        sample = next(e for e in events if e["kind"] == "expected_content")
        schedule = next(e for e in events if e["kind"] == "schedule")
        for item in events:
            if schedule["seq"] <= item["seq"] < sample["seq"]:
                item["seq"] += 1
        sample["seq"] = 2
    elif defect in ("source", "destination"):
        first[defect + "_location_sha256"] = "3" * 64
    elif defect == "byte_count":
        first["submitted_bytes"] += 1
    elif defect == "peer_changed":
        first["peer_session_sha256"] = "7" * 64
    elif defect == "scope_missing":
        del next(e for e in events if e["kind"] == "expected_content")["chunk_locations_sha256"]
    elif defect in ("gap", "short_tail"):
        for e in events:
            if e["final"]:
                e["start" if defect == "gap" else "stop"] += 1
    elif defect == "duplicate_schedule":
        e = next(e for e in events if e["kind"] == "schedule")
        window["packets"].append({"pid": frozen["rank_pids"][0], "uid": frozen["engine_uid"], "event": {**e, "seq": len(events)+1}})
    elif defect == "missing_binding":
        window["packets"].pop(0)
    else:
        ack = next(e for e in events if e["kind"] == "direct_return" and e["final"])
        terminal = next(e for e in events if e["kind"] == "state_layout")
        ack["seq"], terminal["seq"] = terminal["seq"], ack["seq"]
    rejected, valid = inspect()["rank_diagnostics"]
    assert rejected["transfer_blocker"] == "prefill_content_unverified" and "chunk_count" not in rejected
    assert valid["chunk_count"] == 2


@pytest.mark.parametrize("case", ["match", "unknown_layout", "wrong_model", "wrong_gpu", "missing_type",
                                  "partial_map", "byte_count", "missing_observation", "extra_slot", "legacy"])
def test_reviewed_state_coverage_requires_matching_inventory_full_mapping_and_sync_bytes(capture, case):
    frozen, window, inspect = capture
    pins = {"image_digest": "sha256:" + "0" * 64, "model_digest": "b" * 64, "node_identity": "f" * 64}
    frozen["scope"].update(pins)
    window["scope"].update(pins)
    manifest = {**pins, "schema_version": 1, "inspection_complete": True, "ranks": [
        {"rank": 0, "gpu_id": 3, "required_types": ["mamba"]}, {"rank": 1, "gpu_id": 1, "required_types": []}]}
    frozen["pd_state_manifest"] = manifest
    if case == "legacy":
        frozen["loaded_connector_sha256"] = pd.SLOT_ONLY_SHA256
    elif case == "wrong_model":
        manifest["model_digest"] = "0" * 64
    elif case == "wrong_gpu":
        manifest["ranks"][0]["gpu_id"] = 1
    elif case == "missing_type":
        manifest["ranks"][0]["required_types"].append("swa")
    slot = {"state_type": "mamba", "state_index": 0}
    mapped = {"kind": "state_mapping", **slot, "source_count": 2, "destination_count": 2,
              "complete": case != "partial_map", "expected_bytes": None if case == "partial_map" else 48}
    events = [{"kind": "state_layout", "types": ["unknown" if case == "unknown_layout" else "mamba"]},
              {"kind": "state_begin"}, {"kind": "state_slot", **slot, "has_indices": True}, mapped,
              {"kind": "state_batch", **slot, "submitted_bytes": 24 if case == "byte_count" else 48,
               "block_count": 2, "return_code": 0}, {"kind": "state_return", "return_code": 0}]
    empty = [{"kind": "state_layout", "types": []}, {"kind": "state_skipped", "skip_state": False}]
    if case == "extra_slot":
        events.insert(3, dict(events[2]))
    elif case == "missing_observation":
        empty.pop(0)
    for pid, rows in zip(frozen["rank_pids"], (events, empty), strict=True):
        last = next(p["event"] for p in window["packets"] if p["pid"] == pid and p["event"]["seq"] == 9)
        for seq, row in enumerate(rows, start=10):
            window["packets"].append({"pid": pid, "uid": frozen["engine_uid"], "event": {**last, **row, "seq": seq}})
    if case in {"wrong_model", "wrong_gpu"}:
        with pytest.raises(ValueError):
            inspect()
    else:
        result = inspect()
        assert not result["formal_acceptance"] and "sealed_producer_watermarks" in result["missing_evidence"]
        assert ("model_required_state_coverage" not in result["missing_evidence"]) == (case == "match")


@pytest.mark.parametrize("defect", ["none", "state_error", "aux_error", "tcp", "skipped_slot", "wrong_slot",
                                    "lost_state_return", "missed_slot", "redispatched_aux", "unknown_slot"])
def test_terminal_transfers_remain_separate_from_direct_kv_and_each_other(capture, defect):
    frozen, window, inspect = capture
    slot = {"state_index": 0, "state_type": "mamba"}
    batch = {"block_count": 2, "submitted_bytes": 120, "return_code": 0}
    for pid in frozen["rank_pids"]:
        last = next(p["event"] for p in window["packets"] if p["pid"] == pid and p["event"]["seq"] == 9)
        rows = [{"kind": "state_begin"}, {"kind": "state_slot", **slot, "has_indices": True},
                {"kind": "state_batch", **slot, **batch}, {"kind": "state_return", "return_code": 0},
                {"kind": "aux_begin"}, {"kind": "aux_batch", **batch}, {"kind": "aux_return", "return_code": 0}]
        if pid == frozen["rank_pids"][0]:
            if defect == "state_error":
                rows[2]["return_code"] = rows[3]["return_code"] = -13
            elif defect == "aux_error":
                rows[5]["return_code"] = rows[6]["return_code"] = -7
            elif defect == "tcp":
                rows[5] = {"kind": "aux_tcp"}
            elif defect == "wrong_slot":
                rows[2]["state_index"] = 1
            elif defect == "skipped_slot":
                rows[1]["has_indices"] = False
                rows.pop(2)
            elif defect == "missed_slot":
                rows[1]["state_index"] = rows[2]["state_index"] = 1
            elif defect == "lost_state_return":
                rows.pop(3)
            elif defect == "redispatched_aux":
                rows.extend(rows[-3:])
            elif defect == "unknown_slot":
                rows[1]["state_type"] = rows[2]["state_type"] = "unknown"
        for seq, facts in enumerate(rows, start=10):
            window["packets"].append({"pid": pid, "uid": frozen["engine_uid"], "event": {**last, **facts, "seq": seq}})
    result = inspect()
    first, second = result["rank_diagnostics"]
    assert result["formal_acceptance"] is False and "model_required_state_coverage" in result["missing_evidence"]
    assert first["complete_direct_kv"] and second["observed_sync_state_slots"] and second["observed_sync_aux"]
    assert first["observed_sync_state_slots"] == (defect in {"none", "aux_error", "tcp", "redispatched_aux"})
    assert first["observed_sync_aux"] == (defect not in {"aux_error", "tcp", "redispatched_aux"})
    assert ("typed_additional_state" in result["missing_evidence"]) != first["observed_sync_state_slots"]
    assert ("auxiliary_transfer" in result["missing_evidence"]) != first["observed_sync_aux"]
    if defect == "state_error":
        event = first["chunks"][-1]["terminal_transfers"][2]
        assert event["submitted_bytes"] == 120 and event["acknowledged_bytes"] is None
    assert first["chunks"][-1]["batches"][0]["submitted_bytes"] == 128


@pytest.mark.parametrize("peer", ["owned", "dummy"])
def test_tcp_send_is_reported_independently_of_an_earlier_failed_kv_chunk(capture, peer):
    frozen, window, inspect = capture
    for pid in frozen["rank_pids"]:
        events = [p["event"] for p in window["packets"] if p["pid"] == pid]
        events[2]["return_code"] = -13
        events[5]["dummy"] = peer == "dummy"
        sends = [{"kind": "aux_begin"}, {"kind": "aux_tcp"}, {"kind": "aux_tcp_send", "buffer_index": 0, "buffer_count": 1,
                 "aux_index": 5, "payload_bytes": 7, "payload_sha256": "a" * 64}, {"kind": "aux_return", "return_code": 0}]
        for seq, sample in enumerate(sends, 10):
            window["packets"].append({"pid": pid, "uid": frozen["engine_uid"], "event": {**events[-1], **sample, "seq": seq}})
    diagnostic = inspect()
    assert not diagnostic["formal_acceptance"]
    for rank, row in enumerate(diagnostic["rank_diagnostics"]):
        assert not row["complete_direct_kv"] and not row["observed_sync_aux"]
        expected = [{"room": 71, "rank": rank, "buffer_index": 0, "buffer_count": 1, "aux_index": 5,
                     "payload_bytes": 7, "payload_sha256": "a" * 64}]
        assert row["aux_tcp_sends"] == (expected if peer == "owned" else [])


@pytest.mark.parametrize("defect", ["failed", "unknown", "skipped", "duplicate_seq", "lost", "missing_terminal",
                                    "missing_first_page", "dummy", "staging", "custom_pool", "slice", "room_failed",
                                    "queue_failed", "short_destination", "dead_peer", "direct_exception", "no_peer"])
def test_incomplete_transfers_preserve_observed_failures_and_gaps(capture, defect):
    _, window, inspect = capture
    packets = window["packets"]
    if defect in ("failed", "unknown"):
        packets[2]["event"]["return_code"] = -7 if defect == "failed" else None
    elif defect == "skipped":
        packets[2]["event"] = {**packets[2]["event"], "kind": "skipped_kv", "empty": False, "skip_kv": True}
    elif defect == "duplicate_seq":
        packets[1]["event"]["seq"] = packets[0]["event"]["seq"]
    elif defect == "lost":
        packets.pop(1)
    elif defect == "missing_first_page":
        for p in packets[:4]:
            p["event"]["start"] = 2
    elif defect == "missing_terminal":
        for p in packets[4:8]:
            p["event"]["final"] = False
    elif defect == "dummy":
        packets[1]["event"]["dummy"] = True
    else:
        packets[3]["event"]["kind"] = defect
    row = inspect()["rank_diagnostics"][0]
    assert not row["complete_direct_kv"]
    if defect in ("failed", "unknown"):
        assert row["chunks"][0]["batches"][0]["acknowledged_bytes"] is None
    if defect in ("lost", "duplicate_seq"):
        assert not row["sequence_contiguous"]
    if defect == "skipped":
        assert row["chunks"][0]["skip_kv"] is True and not row["chunks"][0]["batches"]


@pytest.mark.parametrize("defect", ["uid", "pid", "rank", "generation", "scope", "source", "window", "parallel"])
def test_foreign_sources_or_events_do_not_create_prefill_evidence(capture, defect):
    frozen, window, inspect = capture
    packet = window["packets"][0]
    if defect in ("uid", "pid"):
        packet[defect] += 7
    elif defect == "rank":
        packet["event"]["rank"] = 1
    elif defect == "generation":
        window["engine_identity"] = {}
    elif defect == "scope":
        window["scope"] = {"role": "prefill", "run_id": "0" * 32}
    elif defect == "source":
        frozen["loaded_connector_sha256"] = pd.ORIGINAL_SHA256
    elif defect == "parallel":
        packet["event"]["cp"] = 2
    else:
        window["complete"] = False
    with pytest.raises(ValueError):
        inspect()


@pytest.mark.parametrize("error", [BlockingIOError, FileNotFoundError])
def test_missing_or_full_datagram_socket_preserves_the_real_engine_return(monkeypatch, error):
    attempts, delivered = [], []

    class Channel:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def setblocking(self, blocking):
            assert blocking is False

        def sendto(self, data, target):
            assert target == "/run/pilot-pd-evidence/events.sock"
            packet = json.loads(data)
            event = {**packet["event"], "seq": packet["sequence"]}
            attempts.append(event)
            if len(attempts) == 2:
                raise error("diagnostic receiver unavailable")
            delivered.append(event)
            return len(data)

    page = bytearray(16)
    page[0] = 1
    monkeypatch.setattr(pd_site_decode, "_pilot_site_pages", {(os.getpid(), "rank-0"): (page, threading.Lock())})
    monkeypatch.setattr(pd_site_decode, "_pilot_site_loss", set())
    monkeypatch.setattr(socket, "AF_UNIX", 1, raising=False)
    monkeypatch.setattr(socket, "socket", lambda *_: Channel())
    manager = SimpleNamespace(enable_custom_mem_pool=False, attn_tp_rank=0, attn_tp_size=1, attn_dp_rank=0,
                              pp_size=1, attn_cp_size=1, kv_args=SimpleNamespace(gpu_id=0))
    chunk = SimpleNamespace(room=765, index_slice=slice(0, 2), is_last_chunk=True)

    def send():
        pd._pilot_batch_return([12, 20], -9)
        return -9

    manager.send_kvcache = send
    assert pd._pilot_direct(manager, chunk) == -9

    def failed():
        raise TimeoutError("original transfer expired")

    manager.send_kvcache = failed
    with pytest.raises(TimeoutError, match="original transfer expired"):
        pd._pilot_direct(manager, chunk)
    assert pd._pilot_batch_scope.get() is None
    assert [e["kind"] for e in attempts] == ["batch_return", "direct_return", "direct_exception"]
    assert [e["kind"] for e in delivered] == ["batch_return", "direct_exception"]
    assert pd._sequence_contiguous(attempts) and not pd._sequence_contiguous(delivered)
    assert page[1] == 1 and page[2] == 0 and int.from_bytes(page[8:16], "big") == 3


def test_builder_refuses_unbound_sources():
    with pytest.raises(ValueError, match="Unsupported original"):
        pd.build_site_prefill_source("class Other: pass")


@pytest.mark.parametrize("case", ["plain", "mamba", "inactive", "not_terminal", "cached", "short", "gap", "unaligned",
                                  "duplicate_page", "wrong_pool", "wrong_state_owner", "unsupported"])
def test_scheduler_reads_request_page_table_only_for_supported_final_observations(monkeypatch, case):
    class Manager:
        attn_tp_rank = 0

    class Row:
        def __getitem__(self, key):
            assert key == (12, slice(None, 5))
            reads.append(key)
            return SimpleNamespace(detach=lambda: SimpleNamespace(cpu=lambda: SimpleNamespace(tolist=lambda: tokens)))

    reads, samples, events = [], [], []
    tokens = [8, 9, 20, 21, 32]
    if case in ("gap", "unaligned", "duplicate_page"):
        tokens[{"gap": 1, "unaligned": 0, "duplicate_page": 4}[case]] = {"gap": 3, "unaligned": 9, "duplicate_page": 8}[case]
    manager, mamba = Manager(), object()
    manager.kv_args = SimpleNamespace(page_size=2, state_types=["mamba"] if case in ("mamba", "wrong_state_owner") else [])
    pool = SimpleNamespace(mamba_pool=mamba)
    scheduler = SimpleNamespace(
        disagg_prefill_bootstrap_queue=SimpleNamespace(kv_manager=manager, token_to_kv_pool=pool),
        token_to_kv_pool_allocator=SimpleNamespace(page_size=2, get_kvcache=lambda: object() if case == "wrong_pool" else pool),
        req_to_token_pool=SimpleNamespace(req_to_token=Row(), mamba_pool=object() if case == "wrong_state_owner" else mamba,
                                          req_index_to_mamba_index_mapping={12: SimpleNamespace(item=lambda: 7)}),
        model_config=SimpleNamespace(num_hidden_layers=3))
    req = SimpleNamespace(rid="rid", bootstrap_room=71, req_pool_idx=12, start_send_idx=0, origin_input_ids=list(range(5)),
                          extend_range=SimpleNamespace(end=5), prefix_indices=[0] if case == "cached" else [])
    def content(*args):
        samples.append(args)
        if case in ("unsupported", "duplicate_page"):
            raise ValueError("unsupported layout")
        return {"pages": 3}, "c" * 64, []
    monkeypatch.setattr("pilot_infra.pd_site_content._pilot_pd_content", content)
    monkeypatch.setattr(pd, "_pilot_prefill_measured", set())
    monkeypatch.setitem(sys.modules, "sglang.srt.disaggregation.mooncake.conn", SimpleNamespace(
        MooncakeKVManager=Manager, _pilot_site_pages={(os.getpid(), "rank-0"): (bytes([case != "inactive"]), None)},
        _pilot_chunk_event=lambda *args, **kw: events.append((args, kw))))
    pd._pilot_prefill_expected(scheduler, req, case != "not_terminal", 4 if case == "short" else 5)
    pd._pilot_prefill_expected(scheduler, req, case != "not_terminal", 4 if case == "short" else 5)
    if case in ("plain", "mamba"):
        assert samples == [(pool, manager.kv_args, [4, 10, 16], 7 if case == "mamba" else None, 3)]
        assert events == [((manager, 71, None, False, "expected_content"), {"rid": "rid", "summary": {"pages": 3}, "location_sha256": "c" * 64})]
    else:
        assert not events
    assert bool(reads) == (case not in ("inactive", "not_terminal", "cached", "short", "wrong_pool"))


def test_final_batch_hashes_exact_source_and_peer_registration(monkeypatch):
    args = SimpleNamespace(state_data_ptrs=[[2000]], state_item_lens=[[5]])
    manager = SimpleNamespace(kv_args=args, attn_tp_rank=0, attn_tp_size=1, pp_size=1)
    chunk = SimpleNamespace(room=71, index_slice=slice(0, 2), is_last_chunk=True, state_indices=[[6]])
    peer = SimpleNamespace(room=71, dst_kv_indices=[0, 3], dst_state_indices=[[8]])
    registration = SimpleNamespace(dst_kv_ptrs=[4000, 5000], dst_tp_rank=0, dst_attn_tp_size=1, dst_kv_item_len=4,
                                   dst_state_data_ptrs=[[6000]], dst_state_item_lens=[[5]])
    monkeypatch.setattr(pd, "_pilot_site_pages", {(os.getpid(), "rank-0"): (bytes([1]), None)})
    src, dst, sizes = [500, 900], [4000, 5000], [4, 4]
    first, target = [1, 4], [0, 3]
    groups = ([[i] for i in first], [[i] for i in target])
    layers = list(zip(src, dst, sizes, strict=True))
    exact = [(p + a * n, q + b * n, n) for p, q, n in layers for a, b in zip(first, target, strict=True)]
    def fingerprint(value):
        return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()
    def measure(blocks):
        facts = {}
        token = pd._pilot_batch_scope.set((manager, chunk, facts, peer, registration))
        try:
            pd._pilot_kv_mapping(src, dst, sizes, [], [], first, target, *groups, layers, blocks)
        finally:
            pd._pilot_batch_scope.reset(token)
        return facts
    good = measure(exact)
    assert good == {"registered_kv_mapping": True,
                    "source_location_sha256": fingerprint([first, 6, src, sizes, [[2000]], [[5]]]),
                    "destination_location_sha256": fingerprint([target, 8, dst, sizes, [[6000]], [[5]]]),
                    "source_state_sha256": fingerprint([6, [2000], [5]]), "destination_state_sha256": fingerprint([8, [6000], [5]])}
    wrong = [(p + 1, q, n) for p, q, n in exact]
    assert measure(wrong) == {"registered_kv_mapping": False}
    registration.dst_kv_item_len = 3
    assert measure(exact) == {"registered_kv_mapping": True}


@pytest.mark.parametrize("defect", ["none", "wrong_source_slot", "wrong_target_address", "short_write", "omitted_block", "other_registration"])
def test_mamba_source_and_target_hashes_require_the_original_registered_blocks(monkeypatch, defect):
    src, target, sizes = [100, 200], [300, 400], [8, 16]
    manager = SimpleNamespace(attn_tp_rank=0, pp_size=1,
                              kv_args=SimpleNamespace(state_data_ptrs=[src.copy()], state_item_lens=[sizes.copy()]))
    chunk = SimpleNamespace(state_indices=[[2]])
    blocks = [(116, 340, 8), (232, 480, 16)]
    if defect == "wrong_source_slot":
        chunk.state_indices = [[3]]
    elif defect == "wrong_target_address":
        blocks[1] = (232, 464, 16)
    elif defect == "short_write":
        blocks[0] = (116, 340, 7)
    elif defect == "omitted_block":
        blocks.pop()
    elif defect == "other_registration":
        manager.kv_args.state_data_ptrs = [[110, 200]]
    events = []
    monkeypatch.setattr(pd, "_pilot_site_pages", {(os.getpid(), "rank-0"): (bytes([1]), None)})
    monkeypatch.setattr(pd, "_pilot_worker_event", lambda _manager, _chunk, kind, **facts: events.append({"kind": kind, **facts}))
    token = pd._pilot_component_scope.set((manager, chunk, "state", {"state_index": 0, "state_type": "mamba"}))
    try:
        pd._pilot_mamba_mapping([(0, 0), (1, 1)], src, target, sizes, sizes, [2], [5], [0, 0], [0, 0], blocks)
    finally:
        pd._pilot_component_scope.reset(token)
    fields = pd._component_event(events[0])
    assert fields["complete"] == (defect == "none") and fields["expected_bytes"] == (24 if defect == "none" else None)
    if defect == "none":
        assert fields["source_state_sha256"] == hashlib.sha256(b"[2,[100,200],[8,16]]").hexdigest()
        assert fields["destination_state_sha256"] == hashlib.sha256(b"[5,[300,400],[8,16]]").hexdigest()
    else:
        assert "source_state_sha256" not in fields and "destination_state_sha256" not in fields


def test_unreadable_terminal_metadata_preserves_result_exception_and_worker_context():
    def fail():
        raise OSError("engine failure")
    assert pd._pilot_component(object(), object(), "aux", lambda: -13) == -13
    with pytest.raises(OSError, match="engine failure"):
        pd._pilot_component(object(), object(), "state", fail)
    assert pd._pilot_component_scope.get() is None


def read_archived_sources(pins):
    if root := os.environ.get("PILOT_TEST_SGLANG_SOURCE_ROOT"):
        from pilot_infra.pd_site_candidates import _local_path, _original

        return {name: _original(_local_path(root), name, pin) for name, pin in pins.items()}
    archive = Path(__file__).resolve().parents[1] / "runs/pilot-infra/infra.sqlite3"
    if not archive.is_file():
        pytest.skip("Set PILOT_TEST_SGLANG_SOURCE_ROOT to the sglang package from the pinned site image or use its local source archive")
    with sqlite3.connect(archive.as_uri() + "?mode=ro", uri=True) as db:
        material = "7dec068c7ab13f2164bcaeff25d8a0613ccd7bf206064408d6b88cc15ab97da6"
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='pd_batch_contents'").fetchone():
            pytest.skip("No archived SGLang source materials in this local store")
        row = db.execute("SELECT raw FROM pd_batch_contents WHERE sha256=?", (material,)).fetchone()
        if not row:
            pytest.skip("No matching original source archive in this store")
    sources = json.loads(row[0])
    assert digest(sources) == material
    return {name: sources[name] for name in pins}


@pytest.fixture(scope="module")
def archived_site_sources():
    return read_archived_sources({**pd.PREFILL_ORIGINAL, **pd_site_decode.ORIGINAL})


@pytest.fixture(scope="module")
def archived_prefill_sources(archived_site_sources):
    return {name: archived_site_sources[name] for name in pd.PREFILL_ORIGINAL}


@pytest.fixture(scope="module")
def paged_content(archived_site_sources):
    original = {name:archived_site_sources[name] for name in pd_site_decode.ORIGINAL}
    source = pd_site_decode.build_site_decode_sources(original, paged=True)[pd_site_decode.DECODE]
    hooks = {}
    names = {"_pilot_pd_content", "_pilot_pd_ranges", "_pilot_slice_leaf", "_pilot_slice_received"}
    exec("\n".join(ast.unparse(fn) for fn in ast.parse(source).body if isinstance(fn, ast.FunctionDef) and fn.name in names), hooks)
    return hooks["_pilot_slice_received"]


@pytest.fixture(scope="module")
def paged_scheduler(archived_prefill_sources):
    source = pd.build_slice_sources(archived_prefill_sources)[pd.SCHEDULER]
    names = {"_pilot_prefill_expected", "_pilot_pd_content", "_pilot_pd_ranges", "head_slice_geometry", "_pilot_slice_payloads"}
    hooks = {"_pilot_prefill_measured":set()}
    exec("\n".join(ast.unparse(fn) for fn in ast.parse(source).body if isinstance(fn, ast.FunctionDef) and fn.name in names), hooks)
    return hooks


def capture_paged_source(hooks, manager, pool, slots, monkeypatch):
    tokens = list(range(len(slots)))
    class Row:
        def __getitem__(self, key):
            assert key == (3, slice(None, len(tokens)))
            return SimpleNamespace(detach=lambda:SimpleNamespace(cpu=lambda:SimpleNamespace(tolist=lambda:slots)))
    request = SimpleNamespace(start_send_idx=0, extend_range=SimpleNamespace(end=len(tokens)), origin_input_ids=tokens,
                              rid="r"*128, bootstrap_room=71, req_pool_idx=3)
    scheduler = SimpleNamespace(disagg_prefill_bootstrap_queue=SimpleNamespace(kv_manager=manager, token_to_kv_pool=pool),
                                token_to_kv_pool_allocator=SimpleNamespace(page_size=pool.page_size, get_kvcache=lambda:pool),
                                req_to_token_pool=SimpleNamespace(req_to_token=Row()), model_config=SimpleNamespace(num_hidden_layers=2))
    connector = SimpleNamespace(MooncakeKVManager=type(manager), _pilot_site_pages=pd._pilot_site_pages, _pilot_chunk_event=pd._pilot_chunk_event)
    events = []
    with monkeypatch.context() as patch:
        patch.setitem(sys.modules, "sglang.srt.disaggregation.mooncake.conn", connector)
        patch.setattr(pd, "_pilot_emit_rank", lambda mgr,event:events.append(event))
        hooks["_pilot_prefill_measured"].clear()
        hooks["_pilot_prefill_expected"](scheduler, request, True, len(tokens))
    event, = events
    assert event["kind"] == "expected_content" and event["rid"] == request.rid
    assert len(json.dumps({"sequence":512,"event":event}, separators=(",", ":")).encode()) <= 2048
    return event


@pytest.fixture(scope="module")
def pinned_manager(archived_prefill_sources):
    candidate = pd.build_site_prefill_source(archived_prefill_sources[pd.CONNECTOR])
    assert hashlib.sha256(candidate.encode()).hexdigest() == pd.CANDIDATE_SHA256
    tree = ast.parse(candidate)
    return next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "MooncakeKVManager")


def test_original_tcp_auxiliary_writes_from_two_prefill_ranks_have_no_receiver_visible_source(archived_prefill_sources):
    import struct
    import textwrap

    source = archived_prefill_sources[pd.CONNECTOR]
    assert hashlib.sha256(source.encode()).hexdigest() == pd.ORIGINAL_SHA256
    names = {"send_aux_data_to_endpoint", "sync_status_to_decode_endpoint", "_handle_aux_data"}
    methods = [n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.FunctionDef) and n.name in names]
    assert {n.name for n in methods} == names
    frames, writes = [], []
    namespace = {"struct":struct, "NetworkAddress":lambda *_: SimpleNamespace(to_tcp=lambda:"test", is_ipv6=False),
                 "MooncakeKVManager":SimpleNamespace(AUX_DATA_HEADER=b"AUX_DATA"), "logger":SimpleNamespace(debug=lambda *_:None),
                 "AuxDataCodec":SimpleNamespace(deserialize_data_to_buffer=lambda *args:writes.append(args))}
    for method in methods:
        exec("from __future__ import annotations\n" + textwrap.dedent(ast.get_source_segment(source, method)), namespace)
    receiver = SimpleNamespace(kv_args=object())
    for rank in (0, 1):
        sender = SimpleNamespace(attn_tp_rank=rank, _connect=lambda *args, **kwargs:SimpleNamespace(send_multipart=frames.append))
        namespace["send_aux_data_to_endpoint"](sender, "decode", 1, 23, 0, 4, b"same")
        namespace["_handle_aux_data"](receiver, frames[-1])
        namespace["sync_status_to_decode_endpoint"](sender, "decode", 1, 23, 1, rank)
    assert frames[0] == frames[2] == [b"AUX_DATA", b"23", b"0", b"4", struct.pack(">I", 4), b"same"]
    assert writes == [(receiver.kv_args, 0, 4, b"same")] * 2
    assert frames[1] == [b"23", b"1", b"0"] and frames[3] == [b"23", b"1", b"1"]


def test_ranked_candidates_copy_four_registered_head_slices_and_attribute_every_aux_write(
        archived_site_sources, archived_prefill_sources, monkeypatch):
    decode = pd_site_decode.build_site_decode_sources({k: archived_site_sources[k] for k in pd_site_decode.ORIGINAL}, ranked=True)
    prefill = pd.build_ranked_slice_sources(archived_prefill_sources)
    receiver, scheduler = {}, {"_pilot_prefill_measured": set()}
    for source, names, scope in (
            (decode[pd_site_decode.DECODE], {"_pilot_pd_content", "_pilot_ranked_leaf", "_pilot_ranked_received"}, receiver),
            (prefill[pd.SCHEDULER], {"_pilot_prefill_expected", "_pilot_pd_content", "_pilot_pd_ranges",
                                     "_pilot_ranked_aux_target", "_pilot_ranked_slice_payloads"}, scheduler)):
        exec("\n".join(ast.unparse(fn) for fn in ast.parse(source).body if isinstance(fn, ast.FunctionDef) and fn.name in names), scope)
    test_original_head_slice_connector_copies_the_planned_heads_and_preserves_neighbor_slots(
        archived_prefill_sources, receiver["_pilot_ranked_received"], scheduler, 4, 2, 8, False, 1, 0, "ranked", monkeypatch)


def test_ranked_receiver_rejects_old_frames_invalid_sources_and_out_of_bounds_slots_before_copy(
        archived_prefill_sources, monkeypatch):
    from pilot_infra import pd_site_aux as aux

    source = aux.build_receiver(archived_prefill_sources[aux.CONNECTOR], ranked=True)
    methods = {"_handle_aux_data", "_pilot_ranked_aux_fields", "_pilot_aux_written"}
    written, events = [], []
    scope = {"AuxDataCodec": SimpleNamespace(deserialize_data_to_buffer=lambda *args: written.append(args)),
             "logger": SimpleNamespace(debug=lambda *_: None)}
    exec("from __future__ import annotations\n" + "\n".join(ast.unparse(n) for n in ast.walk(ast.parse(source))
        if isinstance(n, ast.FunctionDef) and n.name in methods), scope)
    monkeypatch.setitem(sys.modules, "sglang.srt.disaggregation.decode", SimpleNamespace(_pilot_emit_site_decode=lambda _, event: events.append(event)))
    args = SimpleNamespace(gpu_id=1, aux_data_ptrs=[50], aux_data_lens=[8], aux_item_lens=[4])
    manager = SimpleNamespace(attn_tp_rank=1, attn_tp_size=2, kv_args=args)
    frame = [b"AUX_DATA", b"71", b"0", b"1", struct.pack(">I", 4), b"data", bytes([1, 2])]
    for fields in (frame[:-1], [*frame, b"extra"], [*frame[:-1], bytes([2, 2])], [*frame[:-1], bytes([1, 1])],
                   [*frame[:-1], bytes([1, 4])], [*frame[:3], b"2", *frame[4:]], [*frame[:2], b"-1", *frame[3:]],
                   [*frame[:4], struct.pack(">I", 1), *frame[5:]], [*frame[:5], b"abc", frame[6]]):
        scope["_handle_aux_data"](manager, fields)
        assert not written and events.pop() is None
    for source_rank in (3, 2):
        scope["_handle_aux_data"](manager, [*frame[:-1], bytes([1, source_rank])])
        assert aux.received_buffer(events[-1], 1, ranked=True)["source_rank"] == source_rank
        with pytest.raises(ValueError):
            aux.received_buffer(events[-1], 1)
    assert written == [(args, 0, 1, b"data")] * 2
    scope["AuxDataCodec"].deserialize_data_to_buffer = lambda *args: (_ for _ in ()).throw(ValueError("copy failed"))
    with pytest.raises(ValueError, match="copy failed"):
        scope["_handle_aux_data"](manager, frame)
    assert len(events) == 2


@pytest.mark.parametrize("p,d,heads,disagree,page_size,padding", [(p, d, 2*d, False, 1, 0) for d in range(2, 9) for p in range(1, d) if d % p == 0]
                         + [(p, d, h, False, 1, 0) for d in range(2, 9) for h in range(1, d) if d % h == 0
                            for p in range(1, h + 1) if h % p == 0]
                         + [(p, d, h, False, 1, 0) for d in range(2, 9) for p in range(2, d) if d % p == 0
                            for h in range(1, p) if p % h == 0]
                         + [(4, 2, 8, False, 1, 0), (2, 3, 12, False, 1, 0), (3, 2, 12, False, 1, 0),
                            pytest.param(2, 4, 1, True, 1, 0, id="different-source-replica")]
                         + [pytest.param(p, d, heads, False, page, padding, id=f"paged-{p}-{d}-{heads}-{page}-{padding}")
                            for p, d, heads, page, padding in ((2,4,8,2,0), (2,4,2,2,1), (2,4,1,4,3), (2,4,8,4,1), (2,4,1,4,0), (1,8,4,4,1))])
@pytest.mark.parametrize("observed", [False, True], ids=["original", "site-candidate"])
def test_original_head_slice_connector_copies_the_planned_heads_and_preserves_neighbor_slots(archived_prefill_sources, paged_content, paged_scheduler, p, d, heads, disagree, page_size, padding, observed, monkeypatch):
    import concurrent.futures

    from pilot_infra import pd_site_aux
    from pilot_infra.pd_capacity import connector_head_slices
    from pilot_infra.pd_site_collection import _unequal_result
    from pilot_infra.pd_site_content import _pilot_pd_content
    from tests.test_pd_site_content import Buffer

    class Slots(list):
        def reshape(self, *shape):
            assert shape in ((-1, 1), (1, -1), (-1,))
            return Column(self) if shape == (-1, 1) else Slots(self)
        def astype(self, dtype):
            return self
        def tolist(self):
            return list(self)
        def tobytes(self):
            return struct.pack(f"{len(self)}i", *self)
        def __add__(self, other):
            if isinstance(other, Slots):
                assert isinstance(self, Column)
                return Slots(value + offset for value in self for offset in other)
            return type(self)(value + other for value in self)
        __radd__ = __add__
        def __mul__(self, other):
            return type(self)(value * other for value in self)
        __rmul__ = __mul__

    class Column(Slots):
        pass

    original = archived_prefill_sources[pd.CONNECTOR]
    assert hashlib.sha256(original.encode()).hexdigest() == pd.ORIGINAL_SHA256
    ranked = observed == "ranked"
    build = pd.build_ranked_slice_sources if ranked else pd.build_slice_sources
    material = build(archived_prefill_sources)[pd.CONNECTOR] if observed else original
    wanted_methods = {"send_kvcache_slice", "_register_kv_args", "send_metadata", "send_aux_tcp", "send_aux_data_to_endpoint", "_pilot_tcp_send"}
    if ranked:
        wanted_methods.update({"_pilot_slice_trace", "_pilot_ranked_aux_target"})
    nodes = [n for n in ast.walk(ast.parse(material)) if isinstance(n, ast.FunctionDef) and n.name in wanted_methods
             or isinstance(n, ast.ClassDef) and n.name in {"KVArgsRegisterInfo", "TransferInfo"}]
    namespace = {"concurrent": concurrent, "np": SimpleNamespace(arange=lambda n, dtype: Slots(range(n)), int64=int, int32=int,
                 frombuffer=lambda raw, dtype: Slots(struct.unpack(f"{len(raw)//4}i", raw))),
                 "struct": struct, "time": time, "dataclasses": dataclasses, "pack_int_lists": lambda values, code: b"" if not values else pytest.fail(),
                 "head_slice_geometry": pd.head_slice_geometry, "_pilot_aux_target": pd._pilot_aux_target,
                 "_pilot_component_scope": pd._pilot_component_scope, "_pilot_site_pages": pd._pilot_site_pages,
                 "NetworkAddress": lambda addr, port: SimpleNamespace(to_tcp=lambda:(addr,port), is_ipv6=False),
                 "MooncakeKVManager":SimpleNamespace(AUX_DATA_HEADER=b"AUX_DATA"),
                 "unpack_int_lists": lambda raw, code: [] if not raw else pytest.fail(),
                 "StagingRegisterInfo": SimpleNamespace(from_zmq_fields=lambda *_: None),
                 "_pilot_slice_layer": pd._pilot_slice_layer, "_pilot_slice_done": pd._pilot_slice_done, "_pilot_slice_trace": pd._pilot_slice_trace}
    exec("from __future__ import annotations\n" + "\n".join(ast.unparse(n) for n in nodes), namespace)
    send = namespace["send_kvcache_slice"]
    roles = {key: {"gpu_ids": list(range(n))} for key, n in (("prefill", p), ("decode", d))}
    src_heads, dst_heads, head_bytes = max(1, heads // p), max(1, heads // d), 4
    source_first = [rank * heads // p for rank in range(p)]
    target_first = [rank * heads // d if heads >= d else rank // (d // heads) for rank in range(d)]
    src_width, dst_width = src_heads * head_bytes, dst_heads * head_bytes
    memory = bytearray([255]) * 200000
    expected = bytearray(memory)
    def pointers(rank, base):
        return [base + (4 * rank + i) * 512 for i in range(4)]
    src_pages, dst_pages = Slots([2, 0]), Slots([3, 1])
    src_slots, dst_slots = ([pg * page_size + slot for pg in pages for slot in range(page_size)] for pages in (src_pages, dst_pages))
    input_tokens = len(src_slots) - padding
    def content(buffer, first, count, token, source):
        if token >= input_tokens:
            return bytes([200 + source]) * (count * head_bytes)
        return bytes((32 * buffer + head + 31 * token) % 251 for head in range(first, first + count) for _ in range(head_bytes))
    for src in range(p):
        for i, ptr in enumerate(pointers(src, 10000)):
            for token, page in enumerate(src_slots):
                memory[ptr + page*src_width:ptr + (page+1)*src_width] = content(i, source_first[src], src_heads, token, src)
    if disagree:
        memory[pointers(1, 10000)[0] + src_pages[0]*src_width] ^= 1
    expected[:] = memory
    for dst in range(d):
        for i, ptr in enumerate(pointers(dst, 100000)):
            for token, page in enumerate(dst_slots):
                expected[ptr + page*dst_width:ptr + (page+1)*dst_width] = content(i, target_first[dst], dst_heads, token, dst // (d // p) if d >= p else 0)
        if disagree and dst // (d // p) == 1:
            expected[pointers(dst, 100000)[0] + dst_pages[0]*dst_width] ^= 1
    calls, routes = [], []
    selected = [[] for _ in range(p)]
    windows = [[] for _ in range(p)]
    receivers = {}
    writes = []
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(is_tensor=lambda x: isinstance(x, Buffer), uint8=Buffer.dtype, strided=Buffer.layout))
    def request_pool(rank, source):
        width, base = (src_width, 10000) if source else (dst_width, 100000)
        ptrs = pointers(rank, base)
        tensors = [Buffer((5*page_size, width // head_bytes, head_bytes//2), ptr, rank, memoryview(memory)[ptr:ptr + 5*page_size*width],
                          dtype="torch.bfloat16", element_bytes=2) for ptr in ptrs]
        return SimpleNamespace(page_size=page_size, k_buffer=tensors[:2], v_buffer=tensors[2:]), SimpleNamespace(
            pp_rank=0, gpu_id=rank, page_size=page_size, engine_rank=rank, total_kv_head_num=heads, kv_head_num=width // head_bytes,
            kv_data_ptrs=ptrs, kv_data_lens=[5*width*page_size]*4, kv_item_lens=[width*page_size]*4, kv_layer_ids=[], num_draft_entries=0,
            aux_data_ptrs=[ptrs[-1]+340], aux_item_lens=[4], aux_data_lens=[128], state_types=[], state_data_lens=[], state_item_lens=[], state_data_ptrs=[], state_layer_ids=[])
    def record(manager, chunk, kind, **facts):
        assert kind == "slice_complete" and chunk.room == 71
        selected[manager.attn_tp_rank].append(facts["transfer"])
    monkeypatch.setattr(pd, "_pilot_worker_event", record)
    def transfer(session, source, target, lengths):
        assert len(source) == len(target) == len(lengths) == len(src_slots)
        for a, b, size in zip(source, target, lengths, strict=True):
            calls.append((((a - 10000) // 512 // 4, int(session.removeprefix("decode-"))), a, b, size))
            memory[b:b+size] = memory[a:a+size]
        return 0
    registrations, pending = [{} for _ in range(p)], [{} for _ in range(p)]
    for dst in range(d):
        _, args = request_pool(dst, False)
        targets = ([dst // (d // p)] if p < d and d % p == 0 else
                   [rank for rank in range(p) if max(rank*src_heads,target_first[dst]) < min((rank+1)*src_heads,target_first[dst]+dst_heads)])
        session = f"decode-{dst}"
        def connect(info):
            def push(fields):
                if fields[0] == b"None":
                    entry = namespace["KVArgsRegisterInfo"].from_zmq(fields)
                    registrations[info["rank"]][entry.mooncake_session_id] = entry
                else:
                    entry = namespace["TransferInfo"].from_zmq(fields)
                    pending[info["rank"]][entry.mooncake_session_id] = entry
            return SimpleNamespace(send_multipart=push), threading.Lock()
        receiver = SimpleNamespace(kv_mgr=SimpleNamespace(kv_args=args, enable_staging=False, attn_tp_size=d, rank_port=9000+dst, local_ip="fixture"),
                                   bootstrap_room=71, bootstrap_infos=[{"is_dummy":False, "rank":rank} for rank in targets], session_id=session,
                                   required_dst_info_num=max(1,d//p), _connect_to_bootstrap_server=connect)
        namespace["_register_kv_args"](receiver)
        namespace["send_metadata"](receiver, dst_pages, 23, [])
    sink_tree = ast.parse(pd_site_aux.build_receiver(original, ranked=ranked))
    handlers = [n for n in ast.walk(sink_tree) if isinstance(n, ast.FunctionDef) and n.name in {"_handle_aux_data", "_pilot_aux_written", "_pilot_ranked_aux_fields"}]
    sink = {"struct":struct, "logger":SimpleNamespace(debug=lambda *_:None)}
    exec("from __future__ import annotations\n" + "\n".join(ast.unparse(n) for n in handlers), sink)
    def capture_aux(manager, peer, chunk, target_args):
        pending_events, copied = [], []
        port = peer.dst_port
        rank = target_args.engine_rank
        payload = bytes([rank if ranked else manager.attn_tp_rank, 42, 218, 0])
        source_address = manager.kv_args.aux_data_ptrs[0] + 4
        def post(address, is_ipv6):
            assert address == (peer.endpoint, 9000+rank) and address[1] == port and not is_ipv6
            return SimpleNamespace(send_multipart=lambda frame: sink["_handle_aux_data"](SimpleNamespace(kv_args=target_args, attn_tp_rank=rank, attn_tp_size=d), frame))
        def copy_aux(args, index, slot, data):
            assert args is target_args and index == 0 and slot == 23
            address = args.aux_data_ptrs[index] + slot * args.aux_item_lens[index]
            memory[address:address+len(data)] = data
            expected[address:address+len(data)] = payload
            copied.append(address)
        manager._connect = post
        manager.send_aux_data_to_endpoint = MethodType(namespace["send_aux_data_to_endpoint"], manager)
        namespace["AuxDataCodec"] = SimpleNamespace(serialize_data_from_buffer=lambda a,n: payload if (a,n)==(source_address,4) else pytest.fail())
        namespace["_pilot_worker_event"] = lambda mgr, ch, k, **facts: pending_events.append({"kind":k, "rank":mgr.attn_tp_rank, "room":ch.room, **facts})
        sink["AuxDataCodec"] = SimpleNamespace(deserialize_data_to_buffer=copy_aux)
        channel = SimpleNamespace(_pilot_emit_site_decode=lambda slot,e: writes.append(pd_site_aux.received_buffer(e, rank, ranked=ranked)))
        with monkeypatch.context() as patch:
            patch.setitem(sys.modules, "sglang.srt.disaggregation.decode", channel)
            token = pd._pilot_component_scope.set((manager, chunk, "aux", {}))
            try:
                assert namespace["send_aux_tcp"](manager, peer, 1, target_args.aux_data_ptrs) == 0
            finally:
                pd._pilot_component_scope.reset(token)
        assert len(pending_events) == len(copied) == 1 and pending_events[0]["target_rank"] == rank
        return pending_events[0]
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        for dst in range(d):
            target_pool, target_args = request_pool(dst, False)
            before, before_location, before_leaves = _pilot_pd_content(target_pool, target_args, list(dst_pages), None, 2)
            before_projections = {}
            if ranked:
                _, before_projections = paged_content(target_pool, target_args, list(dst_pages), None, 2, 0, list(range(input_tokens)))
            for src in range(p):
                start, end = max(source_first[src], target_first[dst]), min(source_first[src]+src_heads, target_first[dst]+dst_heads)
                if start >= end or heads < p < d and src != dst // (d // p):
                    continue
                owners = [rank for rank in range(p) if source_first[rank] == source_first[src]]
                routes.append({"prefill_ranks": owners, "decode_rank": dst, "head_start": start, "head_end": end})
                source_pool, args = request_pool(src, True)
                peer = pending[src][f"decode-{dst}"]
                registration = registrations[src][peer.mooncake_session_id]
                manager = SimpleNamespace(kv_args=args, attn_tp_rank=src, attn_tp_size=p, attn_dp_rank=0, attn_cp_size=1, pp_size=1, engine=SimpleNamespace(batch_transfer_sync=transfer),
                                          transfer_infos={71: pending[src]}, decode_kv_args_table=registrations[src],
                                          get_mha_kv_ptrs_with_pp=lambda a, b: (a[:2], a[2:], b[:2], b[2:], 2))
                chunk = SimpleNamespace(room=71, index_slice=slice(0,len(src_pages)), is_last_chunk=True, prefill_kv_indices=src_pages)
                monkeypatch.setitem(pd._pilot_site_pages, (os.getpid(),"rank-"+str(src)), ([1],))
                details = {"pilot_scope": (chunk, peer)} if observed else {}
                assert send(manager, peer.mooncake_session_id, src_pages, registration.dst_kv_ptrs, peer.dst_kv_indices, registration.dst_tp_rank,
                            registration.dst_attn_tp_size, registration.dst_kv_item_len, pool, registration.dst_kv_layer_ids, **details) == 0
                if observed and max(p,d) % min(p,d) == 0:
                    src_content, src_location, _ = _pilot_pd_content(source_pool, args, list(src_pages), None, 2)
                    def sample_heads(manager=manager, source_pool=source_pool, args=args):
                        return pd._pilot_slice_payloads(manager, source_pool, SimpleNamespace(bootstrap_room=71, origin_input_ids=list(range(input_tokens))), args, list(src_pages), 2)
                    sample = sample_heads()
                    if page_size > 1:
                        event = capture_paged_source(paged_scheduler, manager, source_pool, src_slots[:input_tokens], monkeypatch)
                        assert event["summary"] == src_content and event["location_sha256"] == src_location and sample == event["head_slices"]
                    edge = selected[src][-1]
                    assert pd.valid_head_transfer(edge, src, p) and edge["completed_bytes"] == len(src_slots) * 4 * (end - start) * head_bytes
                    stamp = {"room":71, "rid":"request", "start":0, "stop":len(src_pages), "step":None, "final":True}
                    events = [{**stamp, "kind":kind, "seq":i, **facts} for i,(kind,facts) in enumerate((
                        ("request_binding", {}), ("expected_content", {"head_slices":sample, "summary":src_content, "location_sha256":src_location}),
                        ("schedule", {"should_skip":False}), ("peer", {"dummy":False}), ("slice", {}), ("slice_complete", {"transfer":edge})))]
                    assert not pd._completed_slices(events[:-1], 71, src, p, set())
                    if ranked:
                        captured = capture_paged_source(paged_scheduler, manager, source_pool, src_slots, monkeypatch)
                        events[1].update(head_slices=captured["head_slices"])
                        aux = capture_aux(manager, peer, chunk, target_args)
                        for kind, facts in (("state_layout", {"types": []}), ("state_skipped", {"skip_state": False}),
                                            ("aux_begin", {}), ("aux_tcp", {}), ("aux_tcp_send", aux), ("aux_return", {"return_code": 0})):
                            events.append({**stamp, "kind": kind, "seq": len(events), **facts})
                        edge, = pd._completed_slices(events, 71, src, p, set(), ranked=True)
                        assert edge["aux_sends"] == [writes[-1]] and writes[-1]["source_rank"] == src
                        assert edge["payload_sha256"] == src_content["payload_sha256"] and edge["target_layout_sha256"] == src_content["layout_sha256"]
                        for mutate in ("source_rank", "target_rank", "target_tp"):
                            wrong = copy.deepcopy(events)
                            wrong[-2][mutate] = 8
                            wrong_edge, = pd._completed_slices(wrong, 71, src, p, set(), ranked=True)
                            assert "aux_sends" not in wrong_edge and "target_layout_sha256" not in wrong_edge
                        selected[src][-1] = edge
                        continue
                    if p < d:
                        with monkeypatch.context() as change:
                            change.delitem(pending[src], peer.mooncake_session_id)
                            assert not sample_heads()
                        with monkeypatch.context() as change:
                            change.setattr(registration, "dst_kv_item_len", dst_width * page_size + 1)
                            assert "target_layout_sha256" not in sample_heads()
                            assert pd._pilot_slice_trace(manager, chunk, peer, peer.mooncake_session_id, src_pages, dst_pages, registration.dst_kv_ptrs, dst, d, dst_width * page_size, []) is None
                        assert pd._pilot_slice_trace(manager, chunk, peer, "foreign", src_pages, dst_pages, registration.dst_kv_ptrs, dst, d, dst_width * page_size, []) is None
                        if (src, dst) == (0, 0):
                            if heads < p:
                                with monkeypatch.context() as change:
                                    change.setattr(args, "kv_head_num", 2)
                                    assert not sample_heads()
                                    assert pd._pilot_slice_trace(manager, chunk, peer, peer.mooncake_session_id, src_pages, dst_pages,
                                                                 registration.dst_kv_ptrs, dst, d, dst_width * page_size, []) is None
                            with monkeypatch.context() as change:
                                change.setattr(registration, "dst_tp_rank", 1)
                                assert not sample_heads()
                            with monkeypatch.context() as change:
                                change.setattr(peer, "required_dst_info_num", 1 + len(pending[src]))
                                assert not sample_heads()
                        binding = pd._pilot_aux_target(manager, peer)
                        assert binding == {"target_rank":dst, "target_tp":d} and not pd._pilot_aux_target(manager, copy.copy(peer))
                        aux = capture_aux(manager, peer, chunk, target_args)
                        for kind, facts in (("state_layout",{"types":[]}), ("state_skipped",{"skip_state":False}),
                                            ("aux_begin",{}), ("aux_tcp",{}), ("aux_tcp_send",aux), ("aux_return",{"return_code":0})):
                            events.append({**stamp, "kind":kind, "seq":len(events), **facts})
                        wrong = copy.deepcopy(events)
                        wrong[-2]["target_rank"] = d
                        assert "aux_sends" not in pd._completed_slices(wrong, 71, src, p, set())[0]
                        ambiguous = [*events[:3], {**stamp, "kind":"room_failed"}, *events[3:]]
                        ambiguous = [{**event, "seq":i} for i,event in enumerate(ambiguous)]
                        assert "target_layout_sha256" not in pd._completed_slices(ambiguous, 71, src, p, set())[0]
                        windows[src].extend(events[3:] if windows[src] else events)
                    selected[src][-1], = pd._completed_slices(events, 71, src, p, set())
                elif observed:
                    assert not selected[src]
            summary, location, after_leaves = _pilot_pd_content(target_pool, target_args, list(dst_pages), None, 2)
            common = {"room":71, "rank":dst, "rid":"decode-request", "input_tokens":input_tokens, "page_size":page_size, "aux_index":23}
            measured = {}
            if page_size > 1 or ranked:
                (captured, _, _), measured = paged_content(target_pool, target_args, list(dst_pages), None, 2, 0, list(range(input_tokens)))
                assert captured == (summary, location, after_leaves)
            frames = [(3, {**common, **before_projections, "kind":"receive_before", "content":before, "location_sha256":before_location}),
                      (5, {**common, **measured, "kind":"receive_after", "content":summary, "location_sha256":location,
                           "changed_segments":sum(a != b for a,b in zip(before_leaves, after_leaves, strict=True))})]
            receivers[dst] = {"rank":dst, **pd_site_decode._received_content(frames, 6, common, [(4, common)])}
    report = connector_head_slices(heads, roles, routes, {"head_dim": 2, "hidden_size": 48, "num_attention_heads": 24, "dtype": "bfloat16"})
    assert (memory == expected) == (report["status"] in ("aligned", "replicated")) == (max(p,d) % min(p,d) == 0)
    if report["status"] in ("aligned", "replicated"):
        assert (report["status"] == "replicated") == (heads < d)
        wanted = {(s["prefill_rank"], s["decode_rank"]): s for s in report["slices"]}
        for pair, a, b, size in calls:
            row = wanted[pair]
            token = src_slots.index(((a-10000)%512)//src_width)
            assert (a-10000)%512 == src_slots[token]*src_width + row["source_offset_elements"]*2
            assert (b-100000)%512 == dst_slots[token]*dst_width + row["destination_offset_elements"]*2
            assert size == row["elements"]*report["declared_element_bytes"]
        if observed:
            source = {"ranks":[{"rank":i, "head_slice_calls":len(edges), "completed_slices":edges} for i, edges in enumerate(selected)]}
            if ranked:
                assert len(writes) == 4
                for dst, receiver in receivers.items():
                    projections = receiver["received_head_slices"]
                    assert pd_site_decode.valid_received_head_slices(projections, dst)
                    for projection in projections:
                        src = projection["source_rank"]
                        edge, = selected[src]
                        assert all(projection[k] == edge[k] for k in ("head_start", "head_end", "payload_sha256"))
                        assert projection["layout_sha256"] == edge["target_layout_sha256"]
                        assert receiver["received_location_sha256"] == edge["destination_location_sha256"]
                return
            if disagree:
                layout = {"kv_heads":heads, "layer_end":2, "connector":{"head_dim":head_bytes//2, "source_rank_by_target":[0, 0, 1, 1]}, "routes":routes}
                decision = _unequal_result(source, {"ranks":list(receivers.values()), "aux_tcp_writes":writes}, layout)
                assert decision["status"] == "unconfirmed" and decision["missing_evidence"] == ["replica_content_mismatch"]
                assert all(edge["content_matched"] and edge["destination_matched"] for edge in decision["completed_slices"])
                assert receivers[0]["received_content"] == receivers[1]["received_content"]
                assert receivers[2]["received_content"] == receivers[3]["received_content"] != receivers[0]["received_content"]
                return
            decision = _unequal_result(source, {"ranks":list(receivers.values())})
            assert decision["status"] == "unconfirmed"
            assert decision["missing_evidence"] == (["auxiliary_target_writes"] if p < d else ["received_slice_content"])
            assert all(e["destination_matched"] and e["content_matched"] is (p < d) for e in decision["completed_slices"])
            if p < d:
                for rank, window in enumerate(windows):
                    stream = [{**event, "seq":i} for i,event in enumerate(window)]
                    assert pd._completed_slices(stream, 71, rank, p, set()) == selected[rank]
                assert len(writes) == d and {w["rank"] for w in writes} == set(range(d))
                checked = _unequal_result(source, {"ranks":list(receivers.values()), "aux_tcp_writes":writes})
                assert checked["status"] == "unconfirmed" and checked["auxiliary_matched_ranks"] == list(range(d))
                assert checked["missing_evidence"] == ["reviewed_head_layout"]
                layout = {"kv_heads":heads, "page_size":page_size, "layer_end":2, "connector":{"head_dim":head_bytes//2}, "routes":routes}
                if heads < p:
                    assert _unequal_result(source, {"ranks":list(receivers.values()), "aux_tcp_writes":writes}, layout)["missing_evidence"] == ["reviewed_head_layout"]
                    layout["connector"]["source_rank_by_target"] = [target // (d // p) for target in range(d)]
                result = _unequal_result(source, {"ranks":list(receivers.values()), "aux_tcp_writes":writes}, layout)
                assert result["status"] == "verified" and result["target_layout_matched_ranks"] == list(range(d))
                if page_size > 1:
                    assert (result["page_size"], result["input_tokens"], result["padding_slots"]) == (page_size, input_tokens, padding)
                    saved = receivers[0]["received_tokens"]
                    for altered in ({**saved, "input_tokens": input_tokens - 1}, {**saved, "request_payload_sha256": "0"*64}, None):
                        receivers[0]["received_tokens"] = altered
                        assert "received_slice_content" in _unequal_result(source, {"ranks":list(receivers.values()), "aux_tcp_writes":writes}, layout)["missing_evidence"]
                    receivers[0]["received_tokens"] = saved
                    if heads < p and padding:
                        assert receivers[0]["received_content"]["payload_sha256"] != receivers[2]["received_content"]["payload_sha256"]
                        assert receivers[0]["received_tokens"] == receivers[2]["received_tokens"]
                    if padding:
                        target_pool, target_args = request_pool(0, False)
                        for token in (input_tokens - 1, input_tokens):
                            address = target_args.kv_data_ptrs[0] + dst_slots[token] * dst_width
                            memory[address] ^= 1
                            ((damaged, _, _), _, _), measured = paged_content(target_pool, target_args, list(dst_pages), None, 2, 0, list(range(input_tokens)))
                            assert damaged["payload_sha256"] != receivers[0]["received_content"]["payload_sha256"]
                            assert (measured["request_payload_sha256"] != saved["request_payload_sha256"]) == (token < input_tokens)
                            memory[address] ^= 1
                if heads < p:
                    assert result["prefill_head_replicas"] == p // heads
                    assert [(edge["prefill_rank"], edge["decode_rank"]) for edge in result["completed_slices"]] == [
                        (target // (d // p), target) for target in range(d)]
                    wrong = copy.deepcopy(layout)
                    wrong["connector"]["source_rank_by_target"][0] = 1
                    assert _unequal_result(source, {"ranks":list(receivers.values()), "aux_tcp_writes":writes}, wrong)["missing_evidence"] == ["reviewed_head_layout"]
                if heads < d:
                    assert result["decode_head_replicas"] == d // heads
                    assert receivers[0]["received_content"] == receivers[1]["received_content"]
                    assert receivers[0]["received_location_sha256"] != receivers[1]["received_location_sha256"]
                    if heads > 1:
                        assert receivers[0]["received_content"]["payload_sha256"] != receivers[d//heads]["received_content"]["payload_sha256"]
                changed_pool, changed_args = request_pool(0, False)
                for tensor in [*changed_pool.k_buffer, *changed_pool.v_buffer]:
                    tensor.dtype = "torch.float16"
                reinterpreted, _, _ = _pilot_pd_content(changed_pool, changed_args, list(dst_pages), None, 2)
                assert reinterpreted["payload_sha256"] == receivers[0]["received_content"]["payload_sha256"]
                assert reinterpreted["layout_sha256"] != receivers[0]["received_content"]["layout_sha256"]
                receivers[0]["received_content"] = reinterpreted
                assert _unequal_result(source, {"ranks":list(receivers.values()), "aux_tcp_writes":writes}, layout)["missing_evidence"] == ["target_tensor_layout"]
                wrong_aux = [*writes[:-1], {**writes[-1], "aux_index":42}]
                assert _unequal_result(source, {"ranks":list(receivers.values()), "aux_tcp_writes":wrong_aux})["missing_evidence"] == ["auxiliary_target_writes"]
                receivers[0]["received_content"]["payload_sha256"] = "f"*64
                assert _unequal_result(source, {"ranks":list(receivers.values())})["missing_evidence"] == ["received_slice_content"]
            trace = pd._pilot_slice_trace(manager, chunk, peer, peer.mooncake_session_id, src_pages, dst_pages, pointers(dst, 100000), dst, d, dst_width * page_size, [])
            assert trace is not None
            faults = ["failed", "wrong_source", "wrong_target", "short", "duplicate", "missing"]
            if padding:
                faults += ["missing_tail", "wrong_tail"]
            if p < d:
                faults.append("reassigned")
            for fault in faults:
                trace[-2].clear()
                total = len(selected[src])
                last = [(a, b, length) for pair, a, b, length in calls if pair == (src, dst)]
                for j, (sp, dp) in enumerate(zip(pointers(src, 10000), pointers(dst, 100000), strict=True)):
                    if fault == "missing" and j == 0:
                        continue
                    layer = [(a, b, n) for a,b,n in last if sp <= a < sp + 512]
                    if fault == "missing_tail":
                        layer = layer[:-1]
                    elif fault == "wrong_tail":
                        a, b, n = layer[-1]
                        layer[-1] = a, b + dst_width, n
                    batch = (trace, sp, dp, [a+int(fault == "wrong_source") for a,b,n in layer], [b+int(fault == "wrong_target") for a,b,n in layer],
                             [n-int(fault == "short") for a,b,n in layer], -1 if fault == "failed" else 0)
                    pd._pilot_slice_layer(*batch)
                    if fault == "duplicate" and j == 0:
                        pd._pilot_slice_layer(*batch)
                with monkeypatch.context() as change:
                    if fault == "reassigned":
                        change.setitem(manager.decode_kv_args_table, peer.mooncake_session_id, copy.copy(registration))
                    pd._pilot_slice_done(manager, chunk, trace)
                assert len(selected[src]) == total


@pytest.mark.skipif(sys.platform != "linux" or getattr(os, "geteuid", lambda: 0)() == 0,
                    reason="Uses three ordinary Linux userspace processes, kernel sender IDs and local pathname sockets")
def test_pinned_sources_correlate_real_cpu_producers_and_release_temporary_channels(archived_prefill_sources):
    sources = pd.build_site_prefill_sources(archived_prefill_sources)
    with tempfile.TemporaryDirectory(prefix="pfc-") as root:
        assert run_cpu_scenario(root, sources) == {
            "marker_room_and_two_rids": 1, "conflicting_rid_rejected": 1, "missing_datagram_rejected": 1,
            "final_route_send_rejected": 1, "silent_final_rank_loss_rejected": 1, "thread_contention_rejected": 1,
            "verified_mount_sources": 6, "verified_diagnostic_seals": 6, "channels_reclaimed": 6,
            "child_processes_reaped": 18, "false_formal_acceptance": 0,
            "successful_partial_mamba_rejected": 1, "direct_kv_mapping_cases": 6}
    assert not Path(root).exists()


def test_pinned_direct_worker_can_return_success_while_omitting_registered_kv_layers_or_pages(archived_prefill_sources):
    candidate = pd.build_site_prefill_source(archived_prefill_sources[pd.CONNECTOR])
    assert direct_layout_cases(candidate) == 6


def test_original_scheduler_calls_observation_at_the_successful_send_boundary(archived_prefill_sources):
    import __future__

    sources = pd.build_site_prefill_sources(archived_prefill_sources)
    scheduler = ast.parse(sources[pd.SCHEDULER])
    bootstrap, = [n for n in ast.walk(scheduler) if isinstance(n, ast.FunctionDef) and n.name == "finalize_bootstrap"]
    calls = []
    request = SimpleNamespace(pending_bootstrap=True, metadata_buffer_index=7, origin_input_ids=[1, 2, 3],
        time_stats=SimpleNamespace(set_bootstrap_done_time=lambda: None), disagg_kv_sender=SimpleNamespace(
            pop_decode_prefix_len=lambda: calls.append("read") or 2, init=lambda pages, slot: calls.append((pages, slot))))
    scope = {"kv_to_page_num": lambda length, size: (length + size - 1) // size}
    exec(compile(ast.Module(body=[bootstrap], type_ignores=[]), pd.SCHEDULER, "exec", flags=__future__.annotations.compiler_flag), scope)
    assert scope["finalize_bootstrap"](SimpleNamespace(ensure_metadata_buffer=lambda req: True, token_to_kv_pool=SimpleNamespace(page_size=2)), request)
    assert calls == ["read", (1, 7)] and request._pilot_decode_prefix_len == request.start_send_idx == 2
    method, = [node for node in ast.walk(scheduler) if isinstance(node, ast.FunctionDef) and node.name == "send_kv_chunk"]
    seen = []
    req = SimpleNamespace(start_send_idx=0, origin_input_ids=[9, 4], extend_range=SimpleNamespace(end=2), req_pool_idx=10,
                          disagg_kv_sender=SimpleNamespace(should_send_kv_chunk=lambda *args: True,
                                                          send=lambda *args: seen.append(("send", args))))
    def observe(engine, bound, final, stop):
        assert bound is req and bound.start_send_idx == 0 and final and stop == 2
        seen.append(("observe", engine))
    namespace = {"_pilot_prefill_expected": observe, "kv_to_page_indices": lambda *_: [6, 7]}
    exec(compile(ast.Module(body=[method], type_ignores=[]), pd.SCHEDULER, "exec", flags=__future__.annotations.compiler_flag), namespace)
    class Row:
        def __getitem__(self, key):
            assert key == (10, slice(0, 2))
            return [6, 7]
    engine = SimpleNamespace(token_to_kv_pool_allocator=SimpleNamespace(page_size=1), req_to_token_pool=SimpleNamespace(req_to_token=Row()),
                             disagg_prefill_bootstrap_queue=SimpleNamespace(kv_manager=SimpleNamespace(kv_args=SimpleNamespace(state_types=[]))),
                             disagg_metadata_buffers=SimpleNamespace(set_buf=lambda obj: None))
    namespace["send_kv_chunk"](engine, req, True)
    assert seen == [("observe", engine), ("send", ([6, 7], []))] and req.start_send_idx == 2
    seen.clear()
    req.start_send_idx = 0
    req.disagg_kv_sender.should_send_kv_chunk = lambda *_: False
    namespace["send_kv_chunk"](engine, req, True)
    assert not seen and req.start_send_idx == 0


@pytest.mark.parametrize("case", ["absent", "false", "non_boolean", "old_binary"])
def test_direct_kv_requires_checked_registration_and_actual_batch(capture, case):
    frozen, window, inspect = capture
    packet = window["packets"][2]["event"]
    if case == "non_boolean":
        packet["registered_kv_mapping"] = 1
        with pytest.raises(ValueError, match="mapping"):
            inspect()
        return
    if case == "old_binary":
        frozen["loaded_connector_sha256"] = pd.TCP_ONLY_SHA256
    elif case == "absent":
        packet.pop("registered_kv_mapping")
    else:
        packet["registered_kv_mapping"] = False
    assert not inspect()["rank_diagnostics"][0]["complete_direct_kv"]


def test_rebuild_archived_connector_and_run_its_pinned_transfer_method(pinned_manager, monkeypatch):
    method = next(n for n in pinned_manager.body if isinstance(n, ast.FunctionDef) and n.name == "_transfer_data")
    # Execute only this reviewed method with an in-memory engine. Neither engine package nor weights are imported.
    namespace = {"time": time, "logger": SimpleNamespace(info=lambda *_: None), "_pilot_batch_return": pd._pilot_batch_return}
    exec(compile(ast.Module(body=[copy.deepcopy(method)], type_ignores=[]), pd.CONNECTOR, "exec"), namespace)
    received = []
    monkeypatch.setattr(pd, "_pilot_worker_event", lambda mgr, chunk, kind, **facts: received.append((kind, facts)))
    tested = []
    def transfer(session, src, dst, lens):
        tested.append((session, src, dst, lens))
        return -13
    manager = SimpleNamespace(enable_custom_mem_pool=False, engine=SimpleNamespace(batch_transfer_sync=transfer))
    manager.send_kvcache = lambda: namespace["_transfer_data"](manager, "fixture", [(1, 3, 20), (2, 4, 12)])
    assert pd._pilot_direct(manager, object()) == -13
    assert tested == [("fixture", [1, 2], [3, 4], [20, 12])]
    assert received == [("batch_return", {"block_count": 2, "submitted_bytes": 32, "return_code": -13}),
                       ("direct_return", {"return_code": -13})]


@pytest.mark.parametrize("defect", ["none", "second_send_fails", "duplicate", "changed_slot", "wrong_room"])
def test_pinned_auxiliary_sender_observes_only_returned_payloads_and_validates_buffer_order(pinned_manager, monkeypatch, defect):
    import __future__

    actual = next(n for n in pinned_manager.body if isinstance(n, ast.FunctionDef) and n.name == "send_aux_tcp")
    payloads = {104: b"abcd", 203: b"XYZ"}
    context = {"_pilot_tcp_send": pd._pilot_tcp_send,
               "AuxDataCodec": SimpleNamespace(serialize_data_from_buffer=lambda address, size: payloads[address][:size])}
    exec(compile(ast.Module(body=[actual], type_ignores=[]), pd.CONNECTOR, "exec", flags=__future__.annotations.compiler_flag), context)
    observed, returned = [], []
    def send(**fields):
        if fields["buffer_index"] == 1 and defect == "second_send_fails":
            raise OSError("injected transport failure")
        returned.append(fields["data"])
    manager = SimpleNamespace(attn_tp_rank=0, kv_args=SimpleNamespace(aux_data_ptrs=[100, 200], aux_item_lens=[4, 3]),
                              send_aux_data_to_endpoint=send)
    req = SimpleNamespace(endpoint="fixture", dst_port=1, room=71, dst_aux_index=5)
    chunk = SimpleNamespace(room=71)
    monkeypatch.setattr(pd, "_pilot_worker_event",
                        lambda mgr, chunk, kind, **facts: observed.append({"kind": kind, "room": chunk.room, "rank": 0, **facts}))
    def call():
        return context["send_aux_tcp"](manager, req, 1, [])
    if defect == "second_send_fails":
        with pytest.raises(OSError):
            pd._pilot_component(manager, chunk, "aux", call)
    else:
        assert pd._pilot_component(manager, chunk, "aux", call) == 0
    records = [pd._component_event(e) for e in observed]
    records.insert(1, {"kind": "aux_tcp"})  # Outer send_aux selects this transport in the actual captured path.
    samples = [record for record in records if record["kind"] == "aux_tcp_send"]
    assert len(samples) == len(returned)
    for i, (sample, data) in enumerate(zip(samples, returned, strict=True)):
        assert sample == {"kind": "aux_tcp_send", "room": 71, "rank": 0, "buffer_count": 2, "buffer_index": i,
                          "aux_index": 5, "payload_bytes": len(data), "payload_sha256": hashlib.sha256(data).hexdigest()}
    if defect == "duplicate":
        records.insert(3, records[2])
    if defect == "changed_slot":
        samples[1]["aux_index"] += 1
    if defect == "wrong_room":
        samples[0]["room"] += 1
    sends = pd._tcp_sends(records, 71, 0)
    assert len(sends) == (2 if defect == "none" else 0)


@pytest.mark.parametrize("state_code,aux_code,tcp,subset", [
    (-13, 0, False, False), (0, -7, False, False), (0, 0, False, False), (0, 0, True, False),
    (0, 0, False, True),
])
def test_actual_final_worker_branch_reports_state_error_even_when_aux_votes_success(
        pinned_manager, monkeypatch, state_code, aux_code, tcp, subset):
    # Replay the actual terminal worker branch and connector methods, with no engine package or devices.
    import __future__
    methods = {n.name: n for n in pinned_manager.body if isinstance(n, ast.FunctionDef)}
    names = ["maybe_send_extra", "_send_mamba_state", "send_aux", "_transfer_data"]
    namespace = {"_pilot_component": pd._pilot_component, "_pilot_state_slot": pd._pilot_state_slot,
                 "_pilot_mamba_mapping": pd._pilot_mamba_mapping, "_pilot_state_layout": pd._pilot_state_layout,
                 "_pilot_batch_return": pd._pilot_batch_return, "_pilot_aux_tcp": pd._pilot_aux_tcp,
                 "StateType": SimpleNamespace(MAMBA="mamba"), "time": time, "logger": SimpleNamespace(info=lambda *_: None),
                 "KVPoll": SimpleNamespace(Success="ok", Failed="failed"),
                 "envs": SimpleNamespace(SGLANG_MOONCAKE_SEND_AUX_TCP=SimpleNamespace(get=lambda: tcp)),
                 "build_transfer_entry_pairs": lambda src, dst, n, m, **kw: [(i, i) for i in range(1 if subset else min(n, m))]}
    exec(compile(ast.Module(body=[methods[n] for n in names], type_ignores=[]), pd.CONNECTOR, "exec",
                 flags=__future__.annotations.compiler_flag), namespace)
    terminal, = (n for n in ast.walk(pinned_manager) if isinstance(n, ast.If)
                 and ast.unparse(n.test) == "kv_chunk.is_last_chunk")
    events, transfers, statuses = [], [], []
    def transfer(session, src, dst, lengths):
        transfers.append((src, dst, lengths))
        return state_code if len(transfers) == 1 else aux_code
    manager = SimpleNamespace(enable_custom_mem_pool=False, pp_size=1, attn_tp_size=1,
                              engine=SimpleNamespace(batch_transfer_sync=transfer),
                              kv_args=SimpleNamespace(state_types=["mamba"], state_data_ptrs=[[100, 200]],
                                                      state_item_lens=[[8, 16]], state_dim_per_tensor=[],
                                                      aux_data_ptrs=[1000], aux_item_lens=[48]),
                              send_aux_tcp=lambda *args: 0, update_status=lambda room, status: statuses.append(status),
                              sync_status_to_decode_endpoint=lambda *_: None)
    for name in names:
        setattr(manager, name, MethodType(namespace[name], manager))
    chunk = SimpleNamespace(is_last_chunk=True, state_indices=[[2]], prefill_aux_index=3)
    req = SimpleNamespace(room=72, dst_state_indices=[[5]], dst_aux_index=7, mooncake_session_id="fixture",
                          required_dst_info_num=1, endpoint=None, dst_port=None)
    info = SimpleNamespace(dst_state_data_ptrs=[[300, 400]], dst_state_item_lens=[[8, 16]],
                           dst_state_dim_per_tensor=[], dst_state_layer_ids=[], dst_attn_tp_size=1, dst_aux_ptrs=[2000])
    namespace.update(self=manager, kv_chunk=chunk, skip_state=False, req=req, executor=None,
                     target_rank_registration_info=info, polls=[], dst_ranks_infos=[], prefill_unique_rank=0)
    monkeypatch.setattr(pd, "_pilot_worker_event", lambda mgr, chunk, kind, **facts: events.append({"kind": kind, **facts}))
    exec(compile(ast.Module(body=[terminal], type_ignores=[]), pd.CONNECTOR, "exec"), namespace)
    assert pd._pilot_component_scope.get() is None and statuses == (["failed"] if aux_code else ["ok"])
    assert transfers[0] == (([116], [340], [8]) if subset else ([116, 232], [340, 480], [8, 16]))
    facts = [pd._component_event(e) for e in events]
    sent = 8 if subset else 24
    assert facts[:6] == [{"kind": "state_layout", "types": ["mamba"]}, {"kind": "state_begin"},
                        {"kind": "state_slot", "state_index": 0, "state_type": "mamba", "has_indices": True},
                        {"kind": "state_mapping", "state_index": 0, "state_type": "mamba", "source_count": 2,
                          "destination_count": 2, "complete": not subset, "expected_bytes": None if subset else 24},
                        {"kind": "state_batch", "state_index": 0, "state_type": "mamba", "block_count": 1 if subset else 2,
                          "submitted_bytes": sent, "return_code": state_code, "acknowledged_bytes": None if state_code else sent},
                        {"kind": "state_return", "return_code": state_code}]
    assert pd._covered_state_types(facts[:6], {"mamba"}) == (not subset and state_code == 0)
    assert not pd._covered_state_types(facts[:6], {"mamba", "swa"})
    if tcp:
        assert transfers == [transfers[0]] and facts[7] == {"kind": "aux_tcp"}
    else:
        assert transfers[1] == ([1144], [2336], [48])
        assert facts[7] == {"kind": "aux_batch", "block_count": 1, "submitted_bytes": 48,
                            "return_code": aux_code, "acknowledged_bytes": None if aux_code else 48}
    assert facts[6] == {"kind": "aux_begin"} and facts[8] == {"kind": "aux_return", "return_code": aux_code}
