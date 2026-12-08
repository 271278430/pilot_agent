"""KV connector diagnostics, loss handling and offline replay of the pinned Prefill source."""

import ast
import copy
import hashlib
import json
import os
import socket
import sqlite3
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
from tests.pd_prefill_cpu_scenario import direct_layout_cases, run_cpu_scenario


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


def test_unreadable_terminal_metadata_preserves_result_exception_and_worker_context():
    def fail():
        raise OSError("engine failure")
    assert pd._pilot_component(object(), object(), "aux", lambda: -13) == -13
    with pytest.raises(OSError, match="engine failure"):
        pd._pilot_component(object(), object(), "state", fail)
    assert pd._pilot_component_scope.get() is None


@pytest.fixture(scope="module")
def archived_prefill_sources():
    archive = Path(__file__).resolve().parents[1] / "runs/pilot-infra/infra.sqlite3"
    if not archive.is_file():
        pytest.skip("Owner's original SGLang source archive is not distributed")
    with sqlite3.connect(archive.as_uri() + "?mode=ro", uri=True) as db:
        material = "7dec068c7ab13f2164bcaeff25d8a0613ccd7bf206064408d6b88cc15ab97da6"
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='pd_batch_contents'").fetchone():
            pytest.skip("No archived SGLang source materials in this local store")
        row = db.execute("SELECT raw FROM pd_batch_contents WHERE sha256=?", (material,)).fetchone()
        if not row:
            pytest.skip("No matching original source archive in this store")
    sources = json.loads(row[0])
    assert digest(sources) == material
    return {name: sources[name] for name in pd.PREFILL_ORIGINAL}


@pytest.fixture(scope="module")
def pinned_manager(archived_prefill_sources):
    candidate = pd.build_site_prefill_source(archived_prefill_sources[pd.CONNECTOR])
    assert hashlib.sha256(candidate.encode()).hexdigest() == pd.CANDIDATE_SHA256
    tree = ast.parse(candidate)
    return next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "MooncakeKVManager")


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
