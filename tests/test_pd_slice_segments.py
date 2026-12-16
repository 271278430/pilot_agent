import ast
import concurrent.futures
import copy
import hashlib
import json
import os
import socket
import sys
import time
from types import SimpleNamespace as NS

import pytest

from pilot_infra import pd_site_bundle, pd_site_capture, pd_site_control, pd_site_decode
from pilot_infra import pd_site_prefill as pd
from pilot_infra.asset_service import AssetService
from pilot_infra.pd_site_collection import check_prefill_diagnostic
from pilot_infra.pd_site_content import _pilot_pd_content
from pilot_infra.pd_site_observer import PDSiteObserver
from pilot_infra.pd_site_prefill_capture import SitePrefillCapture
from tests.pd_prefill_cpu_scenario import Slots
from tests.test_distributed_planning import lock_count, tcp_plan
from tests.test_pd_host_lifecycle import prepare_host_site
from tests.test_pd_runtime_recipe import asymmetric_catalog
from tests.test_pd_site_adapter import extend_with_tcp_observations
from tests.test_pd_site_candidates import exported_site_archive, ranked_site_archive
from tests.test_pd_site_content import Buffer
from tests.test_pd_site_control import control
from tests.test_pd_site_prefill import (
    archived_prefill_sources,
    archived_site_sources,
    capture_paged_source,
    paged_content,
    paged_scheduler,
)

__all__ = ["archived_prefill_sources", "archived_site_sources", "control", "exported_site_archive", "paged_content", "paged_scheduler", "ranked_site_archive"]


def replay(originals, scheduler, receiver, room, monkeypatch, *, page=1, padding=0, fail_middle=False, damage=None,
           rank=0, prefill=1, decode=2, heads=4):
    source = pd.build_slice_sources(originals)[pd.CONNECTOR]
    namespace = {"np": NS(arange=lambda n, dtype: Slots(range(n)), int64=int), "concurrent": concurrent,
                 "head_slice_geometry": pd.head_slice_geometry, "_pilot_site_pages": pd._pilot_site_pages}
    methods = {"send_kvcache_slice", "_pilot_slice_trace", "_pilot_slice_interval", "_pilot_slice_layer", "_pilot_slice_done"}
    functions = [f for f in ast.walk(ast.parse(source)) if isinstance(f, ast.FunctionDef) and f.name in methods]
    exec("from __future__ import annotations\n" + "\n".join(ast.unparse(f) for f in functions), namespace)
    monkeypatch.setitem(sys.modules, "torch", NS(is_tensor=lambda t: isinstance(t, Buffer), uint8=Buffer.dtype, strided=Buffer.layout))
    monkeypatch.setitem(pd._pilot_site_pages, (os.getpid(), f"rank-{rank}"), ([1],))
    mem = bytearray([211]) * (30000 * (decode + 1))
    src_pages, dst_pages = [4, 0, 6, 2], [1, 7, 3, 0]
    src_slots, dst_slots = ([n * page + i for n in pages for i in range(page)] for pages in (src_pages, dst_pages))
    tokens = len(src_slots) - padding
    def buffers(gpu, local_heads, base):
        width = local_heads * 32
        slots = 8 * page
        ptrs = [base + i * 5000 for i in range(4)]
        tensors = [Buffer((slots, local_heads, 16), ptr, gpu, memoryview(mem)[ptr:ptr + slots * width], dtype="torch.bfloat16", element_bytes=2) for ptr in ptrs]
        return NS(page_size=page, k_buffer=tensors[:2], v_buffer=tensors[2:]), NS(
            pp_rank=0, gpu_id=gpu, page_size=page, engine_rank=gpu, total_kv_head_num=heads, kv_head_num=local_heads,
            kv_data_ptrs=ptrs, kv_data_lens=[slots * width] * 4, kv_item_lens=[width * page] * 4, kv_layer_ids=[], num_draft_entries=0,
            state_types=[], state_data_lens=[], state_item_lens=[], state_data_ptrs=[], state_layer_ids=[])
    source_heads, target_heads, replicas = pd.head_slice_geometry(heads, prefill, decode)
    source_first = rank // max(1, prefill // heads) * source_heads
    source_size, target_size = source_heads * 32, target_heads * 32
    source_pool, args = buffers(rank, source_heads, 1000)
    for i, ptr in enumerate(args.kv_data_ptrs):
        for token, slot in enumerate(src_slots):
            salt = rank if token >= tokens or damage == "replica" and token == page else 0
            mem[ptr + slot * source_size:ptr + (slot + 1) * source_size] = bytes(
                (source_first * 32 + n + i + token + salt) % 199 for n in range(source_size))
    expected = bytearray(mem)
    fanout = decode // prefill
    destinations = {t: buffers(t, target_heads, 30000 + t * 30000) for t in range(rank * fanout, (rank + 1) * fanout)}
    peers, registrations = {}, {}
    for target, (_, dst) in destinations.items():
        sid = f"target-{target}"
        peer = peers[sid] = NS(mooncake_session_id=sid, room=room, is_dummy=False, endpoint="cpu", dst_port=7000 + target,
                               dst_kv_indices=dst_pages, required_dst_info_num=fanout)
        registrations[sid] = NS(mooncake_session_id=sid, endpoint=peer.endpoint, dst_port=peer.dst_port, dst_tp_rank=target,
                                dst_attn_tp_size=decode, dst_kv_item_len=target_size * page, dst_kv_ptrs=dst.kv_data_ptrs, dst_kv_layer_ids=[])
        for sp, dp in zip(args.kv_data_ptrs, dst.kv_data_ptrs, strict=True):
            for s, d in zip(src_slots, dst_slots, strict=True):
                begin = sp + source_size * s + (target // replicas * target_heads - source_first) * 32
                expected[dp + target_size * d:dp + target_size * (d + 1)] = mem[begin:begin + target_size]
    def transfer(sid, src, dst, sizes):
        assert sid in peers
        for s, d, n in zip(src, dst, sizes, strict=True):
            if damage == "short_write" and sid == "target-0" and d == registrations[sid].dst_kv_ptrs[0] + dst_slots[page] * target_size:
                continue
            mem[d:d + n] = mem[s:s + n]
        return 0
    manager = NS(kv_args=args, attn_tp_rank=rank, attn_tp_size=prefill, attn_dp_rank=0, attn_cp_size=1, pp_size=1,
                 transfer_infos={room: peers}, decode_kv_args_table=registrations, engine=NS(batch_transfer_sync=transfer),
                 get_mha_kv_ptrs_with_pp=lambda a, b: (a[:2], a[2:], b[:2], b[2:], 2))
    def measure(pool, dst):
        if page == 1:
            return _pilot_pd_content(pool, dst, dst_pages, None, 2), {}
        (measurement, _, _), details = receiver(pool, dst, dst_pages, None, 2, 0, list(range(tokens)))
        return measurement, details
    before = {t: _pilot_pd_content(pool, dst, dst_pages, None, 2) for t, (pool, dst) in destinations.items()}
    submitted = []
    sample = capture_paged_source(scheduler, manager, source_pool, src_slots[:tokens], monkeypatch,
                                  boundaries=(page + int(page > 1), 3 * page), room=room, submitted=submitted)
    assert submitted == [src_pages[:1], src_pages[1:3], src_pages[3:]]
    assert "chunk_locations_sha256" in sample and "head_slices" in sample
    events = []
    def emit(kind, interval, final, **facts):
        events.append({"kind": kind, "room": room, "start": interval.start, "stop": interval.stop, "step": interval.step, "final": final,
                       "seq": len(events) + 1, "rank": rank, "logical_gpu": rank, "tp": prefill, "cp": 1, "pp": 1, "dp_rank": 0, **facts})
    def record(manager, chunk, kind, **facts):
        emit(kind, chunk.index_slice, chunk.is_last_chunk, **facts)
    namespace["_pilot_worker_event"] = record
    emit("request_binding", slice(None), False, rid=sample["rid"], fake=False)
    writes = []
    with concurrent.futures.ThreadPoolExecutor(2) as workers:
        stop = 0
        for actual_pages in submitted:
            start, stop = stop, stop + len(actual_pages)
            final = stop == 4
            interval = slice(start, stop)
            if final:
                events.append({**sample, "seq": len(events) + 1})
            emit("schedule", interval, final, should_skip=False)
            for sid, peer in peers.items():
                registration = registrations[sid]
                target = registration.dst_tp_rank
                chunk = NS(room=room, index_slice=interval, is_last_chunk=final, prefill_kv_indices=Slots(actual_pages))
                emit("peer", interval, final, dummy=False)
                emit("slice", interval, final)
                if fail_middle and start == 1 and target == 0:
                    with monkeypatch.context() as failure:
                        failure.setattr(manager.engine, "batch_transfer_sync", lambda *_: -7)
                        assert namespace["send_kvcache_slice"](manager, sid, chunk.prefill_kv_indices, registration.dst_kv_ptrs,
                            Slots(dst_pages[interval]), target, decode, target_size * page, workers, [], pilot_scope=(chunk, peer)) == -7
                    assert events[-1]["kind"] == "slice"
                    continue
                assert namespace["send_kvcache_slice"](manager, sid, chunk.prefill_kv_indices, registration.dst_kv_ptrs, Slots(dst_pages[interval]),
                    target, decode, target_size * page, workers, [], pilot_scope=(chunk, peer)) == 0
                assert events[-1]["kind"] == "slice_complete"
                if final:
                    sample_aux = {"room": room, "rank": rank, "buffer_index": 0, "buffer_count": 1, "aux_index": 3, "payload_bytes": 4, "payload_sha256": "b" * 64}
                    for kind, extra in [("state_layout", {"types": []}), ("state_skipped", {"skip_state": False}), ("aux_begin", {}),
                                        ("aux_tcp", {}), ("aux_tcp_send", {**sample_aux, "target_rank": target, "target_tp": decode}), ("aux_return", {"return_code": 0})]:
                        emit(kind, interval, final, **extra)
                    writes.append({**sample_aux, "rank": target})
    assert (mem == expected) == (0 not in destinations or not fail_middle and damage != "short_write")
    if damage in ("padding", "token") and 0 in destinations:
        assert padding
        slot = dst_slots[-1 if damage == "padding" else tokens - 1]
        mem[destinations[0][1].kv_data_ptrs[0] + target_size * slot] ^= 1
    received = []
    for target, (pool, dst) in destinations.items():
        old, location, old_leaves = before[target]
        (current, destination, leaves), details = measure(pool, dst)
        common = {"room": room, "rank": target, "rid": "decode-request", "input_tokens": tokens, "page_size": page, "aux_index": 3}
        frames = [(1, {**common, "kind": "receive_before", "location_sha256": location, "content": old}),
                  (4, {**common, "kind": "receive_after", "location_sha256": destination, "content": current, **details, "metadata_room": room,
                       "changed_segments": sum(a != b for a, b in zip(old_leaves, leaves, strict=True))})]
        for _, event in frames:
            pd_site_decode._receive_event(event, target)
        received.append(pd_site_decode._received_content(frames, 5, common, [(3, common)]))
    if damage in ("padding", "token", "short_write") and 0 in destinations:
        source = pd._completed_slices(events, room, rank, prefill, set(), segmented=True)[0]
        assert len(source["segments"]) == 3
        assert received[0]["received_content"]["payload_sha256"] != source["payload_sha256"]
        assert (received[0]["received_tokens"]["request_payload_sha256"] == source["request_payload_sha256"]) == (damage == "padding")
    return events, received, writes


@pytest.mark.parametrize(("page", "padding"), [(1, 0), (2, 1), (4, 2), (4, 0)])
def test_original_widening_batches_bind_segments_to_request_pages_and_one_peer(archived_prefill_sources, paged_scheduler, paged_content, monkeypatch, page, padding):
    events, received, _ = replay(archived_prefill_sources, paged_scheduler, paged_content, 71, monkeypatch, page=page, padding=padding)
    def proof(events):
        return pd._completed_slices(events, 71, 0, 1, set(), segmented=True)
    edges = proof(events)
    assert len(edges) == 2
    for edge, row in zip(edges, received, strict=True):
        assert [part["completed_bytes"] for part in edge["segments"]] == [256 * page, 512 * page, 256 * page]
        assert edge["destination_location_sha256"] == row["received_location_sha256"] and edge["payload_sha256"] == row["received_content"]["payload_sha256"]
        if page > 1:
            assert row["received_tokens"] == {"page_size": page, "input_tokens": 4 * page - padding,
                                              "request_payload_sha256": edge["request_payload_sha256"]}
            assert (edge["payload_sha256"] != edge["request_payload_sha256"]) == bool(padding)
    assert not pd._completed_slices(events, 71, 0, 1, set())
    for defect in ("source_location_sha256", "peer_session_sha256", "destination_location_sha256", "completed_bytes", "range", "omitted", "duplicate"):
        changed = copy.deepcopy(events)
        event = next(e for e in changed if e["kind"] == "slice_complete" and e["start"] == 1)
        if defect == "range":
            event["start"] = 0
        elif defect == "omitted":
            changed.remove(event)
        elif defect == "duplicate":
            changed.insert(changed.index(event), copy.deepcopy(event))
        elif defect == "completed_bytes":
            event["transfer"][defect] -= 1
        else:
            event["transfer"][defect] = "e" * 64
        for i, e in enumerate(changed, 1):
            e["seq"] = i
        assert not proof(changed), defect
    failed, _, _ = replay(archived_prefill_sources, paged_scheduler, paged_content, 71, monkeypatch, page=page, padding=padding, fail_middle=True)
    assert not proof(failed)
    if page > 1:
        for change in ({"input_tokens": 3 * page}, {"input_tokens": 4 * page + 1}, {"request_payloads": "x"},
                       {"target_tp": 4}, {"request_payloads": None}):
            changed = copy.deepcopy(events)
            next(e["head_slices"] for e in changed if e["kind"] == "expected_content").update(change)
            assert not proof(changed), change


@pytest.mark.parametrize(("page", "prefill", "decode", "heads"), [(8, 1, 2, 4), (2, 2, 4, 3), (4, 4, 8, 6), (2, 4, 2, 8), (4, 2, 3, 6)])
def test_segment_observation_requires_reviewed_pages_and_supported_widening(page, prefill, decode, heads):
    manager = NS(kv_args=NS(page_size=page, total_kv_head_num=heads), attn_tp_size=prefill)
    chunk = NS(index_slice=slice(0, 1), is_last_chunk=False)
    peer = NS(dst_kv_indices=[4, 2], endpoint="cpu", dst_port=7000)
    with pytest.raises(ValueError, match="Unsupported segmented"):
        pd._pilot_slice_interval(manager, chunk, peer, "original", decode)


def sealed_prefill(tmp_path, monkeypatch, task, scope, identity, room, streams):
    root = tmp_path / "segmented-site"
    root.mkdir()
    marker, lease = task["acceptance_probe_id"], task["deadline"]
    reviewed = next(n for n in task["review"]["scope"]["nodes"] if n["role"] == "prefill")
    gpus = next(n["gpu_ids"] for n in task["plan"]["nodes"] if n["role"] == "prefill")
    rank_pids = list(range(91, 91 + len(gpus)))
    frozen = {"scope": scope, "acceptance_probe_id": marker, "engine_identity": identity, "engine_uid": 3000,
              "engine_netns": [8, 7], "route_pid": 90, "rank_pids": rank_pids, "engine_watch": {"init_pid": 89, "role_pids": [90, *rank_pids]},
              "gpu_ids": gpus, "lease_deadline": lease, "loaded_sources": pd.SLICE_SOURCES, "loaded_connector_sha256": pd.SLICE_SOURCES[pd.CONNECTOR],
              "head_slice_sources": task["review"]["scope"]["head_slice_sources"]["prefill"], "pd_state_manifest": reviewed["pd_state_manifest"]}
    def bind(path, gid):
        path.touch()
        receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiver.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024 * 1024)
        receiver.bind(("127.0.0.1", 0))
        receiver.setblocking(False)
        return receiver
    body = {"request_id": marker, "engine_identity": identity}
    request = {"protocol": "pilot-pd-site-v1", "action": "collect", "scope": scope, "nonce": "5" * 32, "expires_at": time.time() + 20, "body": body}
    with monkeypatch.context() as patch:
        patch.setattr(pd_site_capture, "_bind", bind)
        patch.setattr(pd_site_capture, "read_engine_packet", lambda s: json.loads(s.recv(4096)))
        patch.setattr(pd_site_capture, "_private_root", lambda path: path)
        patch.setattr(pd_site_capture, "_sync_directory", lambda path: None)
        patch.setattr(pd_site_capture, "observe_runtime", lambda *_: identity)
        patch.setattr(pd, "observe_runtime", lambda *_: identity)
        with SitePrefillCapture(root, scope, marker, lease) as capture, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as producer:
            capture.arm(frozen)
            route = {"kind": "route", "room": room, "path": "/v1/chat/completions", "marker": marker}
            ranks = [(f"rank-{i}", pid, events) for i, (pid, events) in enumerate(zip(rank_pids, streams, strict=True))]
            for slot, pid, stream in [("route", 90, [route]), *ranks]:
                for sequence, event in enumerate(stream, 1):
                    capture.pages[slot][8:16] = sequence.to_bytes(8, "big")
                    packet = {"pid": pid, "uid": 3000, "sequence": sequence, "event": {k: v for k, v in event.items() if k != "seq"}}
                    producer.sendto(json.dumps(packet).encode(), capture.receiver.getsockname())
            capture.collect_diagnostic(request)
    reader = NS(_original_capture=lambda *_: (root / scope["run_id"], gpus))
    return PDSiteObserver._sealed_prefill(reader, scope, body, frozen)


@pytest.mark.parametrize(("prefill", "decode", "heads", "page", "padding", "damage"), [
    *((1, 2, 4, page, padding, defect) for page, padding, defect in (
        (1, 0, None), (1, 0, "middle"), (2, 1, None), (4, 2, None), (4, 2, "middle"), (4, 2, "padding"),
        (4, 2, "token"), (2, 1, "token_count"), (2, 1, "short_write"))),
    (1, 2, 1, 1, 0, None), (2, 4, 2, 2, 1, None), (2, 4, 1, 4, 2, None), (4, 8, 2, 2, 1, None),
    (2, 4, 1, 4, 2, "replica"), (2, 4, 1, 4, 2, "middle"), (2, 4, 2, 4, 2, "short_write"),
])
def test_reviewed_widening_reopens_only_complete_segment_receipts(tmp_path, monkeypatch, archived_prefill_sources, paged_scheduler,
                                                                 paged_content, prefill, decode, heads, page, padding, damage):
    call, domain, runtime, _ = prepare_host_site(tmp_path, monkeypatch)
    assets = domain.infra.assets.read()
    models, images = assets["models"], assets["images"]
    servers = {m["server_id"]: domain.registry.get(m["server_id"]) for m in models}
    observations = {s: domain.infra.resources.latest(s) for s in servers}
    for model in models:
        model["manifest"]["config"]["num_hidden_layers"] = 2
    raw = tcp_plan(asymmetric_catalog((domain, servers, observations, models, images),
                                      list(range(prefill)), list(range(decode)), heads=heads, dtype="bfloat16"))
    if page > 1:
        raw["pd_page_size"] = page
    monkeypatch.setattr(AssetService, "projected", lambda self: (models, images))
    task = call("create", **raw)
    review = call("review", task_id=task["id"])
    materials = {}
    def observe(action, reply):
        if action != "collect":
            return
        extend_with_tcp_observations(runtime.task, reply, "matched")
        role, result = reply["scope"]["role"], reply["result"]
        room = (result["diagnostic"] if role == "prefill" else result)["route"]["bootstrap_room"]
        if not materials:
            samples = [replay(archived_prefill_sources, paged_scheduler, paged_content, room, monkeypatch, page=page,
                              padding=padding, damage=damage, rank=rank, prefill=prefill, decode=decode, heads=heads)
                       for rank in range(prefill)]
            materials.update(streams=[events for events, _, _ in samples], received=[row for _, rows, _ in samples for row in rows],
                             writes=[frame for _, _, frames in samples for frame in frames])
        if role == "prefill":
            result.update(sealed_prefill(tmp_path, monkeypatch, runtime.task, reply["scope"], result["engine_identity"], room, materials["streams"]))
            rows = result["diagnostic"]["ranks"]
            assert all(row["head_slice_calls"] == 3 * (decode // prefill) and len(row["completed_slices"]) == decode // prefill
                       for row in rows)
            if damage == "middle":
                del rows[-1]["completed_slices"][0]["segments"][1]
        else:
            result["aux_tcp_writes"] = materials["writes"]
            for row, received in zip(result["ranks"], materials["received"], strict=True):
                row.update(received)
            if damage == "token_count":
                result["ranks"][0]["received_tokens"]["input_tokens"] += 1
    runtime.content = False
    runtime.mutate = observe
    result = call("start", task_id=task["id"], expected_digest=review["review_digest"])
    inspected = call("inspect", task_id=task["id"], run_id=result["run_id"])["formal_run"]
    assert (result["status"] == "running") == (damage is None), (result.get("error"), inspected["transfer_verification"])
    assert len(materials["streams"]) == prefill and len(materials["received"]) == decode
    closed = call("stop", task_id=task["id"])
    assert closed["restored"] and not lock_count(domain)
    archived = call("inspect", task_id=task["id"], run_id=result["run_id"])["formal_run"]
    assert archived["request_verified"] == (damage is None)
    if damage == "replica":
        verification = inspected["transfer_verification"]
        assert all(edge["content_matched"] for edge in verification["completed_slices"])
        assert "replica_content_mismatch" in verification["missing_evidence"]
    if damage in {"short_write", "padding", "token"}:
        verification = inspected["transfer_verification"]
        assert "received_slice_content" in verification["missing_evidence"]
        assert [edge["decode_rank"] for edge in verification["completed_slices"] if not edge["content_matched"]] == [0]
    if not damage:
        assert archived["transfer_verification"]["segments_per_target"] == 3
        if heads < decode:
            assert archived["transfer_verification"]["decode_head_replicas"] == decode // heads
        if heads < prefill:
            assert archived["transfer_verification"]["prefill_head_replicas"] == prefill // heads
        if page > 1:
            proof = archived["transfer_verification"]
            assert (proof["page_size"], proof["input_tokens"], proof["padding_slots"]) == (page, 4 * page - padding, padding)
        previous = copy.deepcopy(result)
        previous["review"]["scope"]["head_slice_sources"]["prefill"] = pd.PAGED_SLICE_SOURCES
        node = next(n for n in previous["plan"]["nodes"] if n["role"] == "prefill")
        with pytest.raises(ValueError):
            check_prefill_diagnostic(previous, node, result["site_collection"]["prefill"]["receipt"]["diagnostic"])
        previous["review"]["scope"]["head_slice_sources"]["prefill"] = pd.TOKEN_SEGMENT_SOURCES
        diagnostic = result["site_collection"]["prefill"]["receipt"]["diagnostic"]
        if page == 1 and heads >= decode:
            check_prefill_diagnostic(previous, node, diagnostic)
        else:
            with pytest.raises(ValueError):
                check_prefill_diagnostic(previous, node, diagnostic)
        previous["review"]["scope"]["head_slice_sources"]["prefill"] = pd.ALIGNED_SEGMENT_SOURCES
        if heads >= decode:
            check_prefill_diagnostic(previous, node, diagnostic)
        else:
            with pytest.raises(ValueError):
                check_prefill_diagnostic(previous, node, diagnostic)


@pytest.mark.parametrize(("old", "case"), [(pd.PAGED_SLICE_SOURCES, None), (pd.TOKEN_SEGMENT_SOURCES, "paged_partial")],
                         ids=["single-token-page", "partial-four-token-page"])
def test_previous_default_single_segment_acceptance_reopens_after_upgrade(tmp_path, monkeypatch, old, case):
    from tests.test_pd_host_lifecycle import (
        test_head_slices_use_the_owner_review_original_request_and_two_node_restoration as run,
    )

    host = prepare_host_site(tmp_path, monkeypatch)
    call, _, runtime, _ = host
    with monkeypatch.context() as previous:
        previous.setattr(pd, "SLICE_SOURCES", old)
        run(host, previous, 2, 4, 8, case, 0)
    task = runtime.task
    assert task["review"]["scope"]["head_slice_sources"]["prefill"] == old
    summary = call("inspect", task_id=task["id"], run_id=task["run_id"])["formal_run"]
    assert summary["request_verified"] and "segments_per_target" not in summary["transfer_verification"]
    if case == "paged_partial":
        assert summary["transfer_verification"]["page_size"] == 4 and summary["transfer_verification"]["padding_slots"] == 1


@pytest.mark.parametrize("version", ["single", "token_segments", "aligned_segments"])
def test_previous_default_and_source_rank_archives_keep_their_reviewed_bytes(tmp_path, exported_site_archive, ranked_site_archive, version):
    current_digest, current, original = exported_site_archive
    previous = dict(current)
    manifest = json.loads(current["manifest.json"])
    originals = {key: original[key] for key in pd.PREFILL_ORIGINAL}
    if version != "single":
        sources = pd.build_slice_sources(originals)
        sources[pd.CONNECTOR] = sources[pd.CONNECTOR].replace(
            "not head_slice_geometry(manager.kv_args.total_kv_head_num, manager.attn_tp_size, target_tp)",
            "target_tp % manager.attn_tp_size or manager.kv_args.total_kv_head_num % target_tp")
        old = "483cad19e413f1f331eba28acb410b11549fb22e8dbdd114f2387278fbd9c8e1"
        if version == "token_segments":
            sources[pd.CONNECTOR] = sources[pd.CONNECTOR].replace("manager.kv_args.page_size not in (1, 2, 4) or not 1 <=", "manager.kv_args.page_size != 1 or not 1 <=")
            sources[pd.SCHEDULER] = sources[pd.SCHEDULER].replace("if not cached and (slices :=", "if not cached and (not boundaries or page_size == 1) and (slices :=")
            old = "7e8bfba351faab72f152e35daf098162ac011b17b488bb792f954d28c1753257"
    else:
        sources = pd._single_slice_sources(originals)
        old = "8f14bb65aa031ff6117588e18f63705b60d477a9ea99ad0e4a40132acb2353d6"
    for name, source in sources.items():
        path = "prefill/" + name
        previous[path] = source.encode()
        manifest["files"][path]["candidate_sha256"] = hashlib.sha256(previous[path]).hexdigest()
    previous["manifest.json"] = (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode()
    path = tmp_path / "previous.zip"
    path.write_bytes(pd_site_bundle.archive_bytes(previous))
    assert hashlib.sha256(path.read_bytes()).hexdigest() == old
    assert pd_site_bundle.checked_archive(path, old) == previous
    assert ranked_site_archive[0] == "6b4e9d08cdf9e4060f0f49129465f4fccdcde85ad94f6553f87b52c7c770d0a2"
    assert current_digest not in (old, ranked_site_archive[0])
    with pytest.raises(ValueError):
        pd_site_bundle.checked_archive(path, current_digest)


@pytest.mark.parametrize("old", [pd.PAGED_SLICE_SOURCES, pd.TOKEN_SEGMENT_SOURCES, pd.ALIGNED_SEGMENT_SOURCES],
                         ids=["paged", "single-token-segments", "aligned-segments"])
@pytest.mark.parametrize("submitted", [True, False])
def test_old_site_admission_never_substitutes_the_new_sender(control, monkeypatch, submitted, old):
    ctl, backend, _, envelope = control
    def request(operation, pins):
        value = envelope(operation)
        value["scope"]["role"] = "prefill"
        value["body"].update(transport="ssh_tcp", head_slice_sources=pins)
        value["body"]["node"]["role"] = "prefill"
        return value
    with monkeypatch.context() as version:
        version.setattr(pd_site_control, "head_slice_sources", lambda *args, **kw: old)
        ctl.handle(request("admit", old))
        if submitted:
            original = ctl.handle(request("launch", old))
    restarted = pd_site_control.PDSiteControl(ctl.root, backend, clock=ctl.clock)
    if submitted:
        assert restarted.handle(request("launch", old)) == original
    else:
        with pytest.raises(ValueError):
            restarted.handle(request("launch", old))
    with pytest.raises(ValueError):
        restarted.handle(request("launch", pd.SLICE_SOURCES))
    assert backend.calls.count("launch") == int(submitted)
