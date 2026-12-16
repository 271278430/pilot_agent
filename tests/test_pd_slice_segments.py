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

from pilot_infra import pd_site_bundle, pd_site_capture, pd_site_control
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
    paged_scheduler,
)

__all__ = ["archived_prefill_sources", "archived_site_sources", "control", "exported_site_archive", "paged_scheduler", "ranked_site_archive"]


def replay(originals, scheduler, room, monkeypatch, *, fail_middle=False):
    source = pd.build_slice_sources(originals)[pd.CONNECTOR]
    namespace = {"np": NS(arange=lambda n, dtype: Slots(range(n)), int64=int), "concurrent": concurrent,
                 "head_slice_geometry": pd.head_slice_geometry, "_pilot_site_pages": pd._pilot_site_pages}
    methods = {"send_kvcache_slice", "_pilot_slice_trace", "_pilot_slice_interval", "_pilot_slice_layer", "_pilot_slice_done"}
    functions = [f for f in ast.walk(ast.parse(source)) if isinstance(f, ast.FunctionDef) and f.name in methods]
    exec("from __future__ import annotations\n" + "\n".join(ast.unparse(f) for f in functions), namespace)
    monkeypatch.setitem(sys.modules, "torch", NS(is_tensor=lambda t: isinstance(t, Buffer), uint8=Buffer.dtype, strided=Buffer.layout))
    monkeypatch.setitem(pd._pilot_site_pages, (os.getpid(), "rank-0"), ([1],))
    mem = bytearray([211]) * 65536
    src_pages, dst_pages = [4, 0, 6, 2], [1, 7, 3, 0]
    def buffers(rank, heads, base):
        width = heads * 32
        ptrs = [base + i * 2048 for i in range(4)]
        tensors = [Buffer((8, heads, 16), ptr, rank, memoryview(mem)[ptr:ptr + 8 * width], dtype="torch.bfloat16", element_bytes=2) for ptr in ptrs]
        return NS(page_size=1, k_buffer=tensors[:2], v_buffer=tensors[2:]), NS(
            pp_rank=0, gpu_id=rank, page_size=1, engine_rank=rank, total_kv_head_num=4, kv_head_num=heads,
            kv_data_ptrs=ptrs, kv_data_lens=[8 * width] * 4, kv_item_lens=[width] * 4, kv_layer_ids=[], num_draft_entries=0,
            state_types=[], state_data_lens=[], state_item_lens=[], state_data_ptrs=[], state_layer_ids=[])
    source_pool, args = buffers(0, 4, 1000)
    for i, ptr in enumerate(args.kv_data_ptrs):
        for token, page in enumerate(src_pages):
            mem[ptr + page * 128:ptr + (page + 1) * 128] = bytes((n + i + token) % 199 for n in range(128))
    expected = bytearray(mem)
    destinations = [buffers(t, 2, 16000 + t * 12000) for t in range(2)]
    peers, registrations = {}, {}
    for target, (_, dst) in enumerate(destinations):
        sid = f"target-{target}"
        peer = peers[sid] = NS(mooncake_session_id=sid, room=room, is_dummy=False, endpoint="cpu", dst_port=7000 + target,
                               dst_kv_indices=dst_pages, required_dst_info_num=2)
        registrations[sid] = NS(mooncake_session_id=sid, endpoint=peer.endpoint, dst_port=peer.dst_port, dst_tp_rank=target,
                                dst_attn_tp_size=2, dst_kv_item_len=64, dst_kv_ptrs=dst.kv_data_ptrs, dst_kv_layer_ids=[])
        for sp, dp in zip(args.kv_data_ptrs, dst.kv_data_ptrs, strict=True):
            for s, d in zip(src_pages, dst_pages, strict=True):
                begin = sp + 128 * s + 64 * target
                expected[dp + 64 * d:dp + 64 * (d + 1)] = mem[begin:begin + 64]
    def transfer(sid, src, dst, sizes):
        assert sid in peers
        for s, d, n in zip(src, dst, sizes, strict=True):
            mem[d:d + n] = mem[s:s + n]
        return 0
    manager = NS(kv_args=args, attn_tp_rank=0, attn_tp_size=1, attn_dp_rank=0, attn_cp_size=1, pp_size=1,
                 transfer_infos={room: peers}, decode_kv_args_table=registrations, engine=NS(batch_transfer_sync=transfer),
                 get_mha_kv_ptrs_with_pp=lambda a, b: (a[:2], a[2:], b[:2], b[2:], 2))
    sample = capture_paged_source(scheduler, manager, source_pool, src_pages, monkeypatch, boundaries=(1, 3), room=room)
    assert "chunk_locations_sha256" in sample and "head_slices" in sample
    events = []
    def emit(kind, interval, final, **facts):
        events.append({"kind": kind, "room": room, "start": interval.start, "stop": interval.stop, "step": interval.step, "final": final,
                       "seq": len(events) + 1, "rank": 0, "logical_gpu": 0, "tp": 1, "cp": 1, "pp": 1, "dp_rank": 0, **facts})
    def record(manager, chunk, kind, **facts):
        emit(kind, chunk.index_slice, chunk.is_last_chunk, **facts)
    namespace["_pilot_worker_event"] = record
    emit("request_binding", slice(None), False, rid=sample["rid"], fake=False)
    writes = []
    with concurrent.futures.ThreadPoolExecutor(2) as workers:
        for start, stop in ((0, 1), (1, 3), (3, 4)):
            final = stop == 4
            interval = slice(start, stop)
            if final:
                events.append({**sample, "seq": len(events) + 1})
            emit("schedule", interval, final, should_skip=False)
            for sid, peer in peers.items():
                registration = registrations[sid]
                target = registration.dst_tp_rank
                chunk = NS(room=room, index_slice=interval, is_last_chunk=final, prefill_kv_indices=Slots(src_pages[interval]))
                emit("peer", interval, final, dummy=False)
                emit("slice", interval, final)
                if fail_middle and start == 1 and target == 0:
                    with monkeypatch.context() as failure:
                        failure.setattr(manager.engine, "batch_transfer_sync", lambda *_: -7)
                        assert namespace["send_kvcache_slice"](manager, sid, chunk.prefill_kv_indices, registration.dst_kv_ptrs,
                            Slots(dst_pages[interval]), target, 2, 64, workers, [], pilot_scope=(chunk, peer)) == -7
                    assert events[-1]["kind"] == "slice"
                    continue
                assert namespace["send_kvcache_slice"](manager, sid, chunk.prefill_kv_indices, registration.dst_kv_ptrs, Slots(dst_pages[interval]),
                    target, 2, 64, workers, [], pilot_scope=(chunk, peer)) == 0
                assert events[-1]["kind"] == "slice_complete"
                if final:
                    sample_aux = {"room": room, "rank": 0, "buffer_index": 0, "buffer_count": 1, "aux_index": 3, "payload_bytes": 4, "payload_sha256": "b" * 64}
                    for kind, extra in [("state_layout", {"types": []}), ("state_skipped", {"skip_state": False}), ("aux_begin", {}),
                                        ("aux_tcp", {}), ("aux_tcp_send", {**sample_aux, "target_rank": target, "target_tp": 2}), ("aux_return", {"return_code": 0})]:
                        emit(kind, interval, final, **extra)
                    writes.append({**sample_aux, "rank": target})
    assert (mem == expected) is not fail_middle
    received = [_pilot_pd_content(pool, dst, dst_pages, None, 2)[:2] for pool, dst in destinations]
    return events, received, writes


def test_original_widening_batches_bind_segments_to_request_pages_and_one_peer(archived_prefill_sources, paged_scheduler, monkeypatch):
    events, received, _ = replay(archived_prefill_sources, paged_scheduler, 71, monkeypatch)
    def proof(events):
        return pd._completed_slices(events, 71, 0, 1, set(), segmented=True)
    edges = proof(events)
    assert len(edges) == 2
    for edge, (content, location) in zip(edges, received, strict=True):
        assert [part["completed_bytes"] for part in edge["segments"]] == [256, 512, 256]
        assert edge["destination_location_sha256"] == location and edge["payload_sha256"] == content["payload_sha256"]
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
    failed, _, _ = replay(archived_prefill_sources, paged_scheduler, 71, monkeypatch, fail_middle=True)
    assert not proof(failed)


def sealed_prefill(tmp_path, monkeypatch, task, scope, identity, room, events):
    root = tmp_path / "segmented-site"
    root.mkdir()
    marker, lease = task["acceptance_probe_id"], task["deadline"]
    reviewed = next(n for n in task["review"]["scope"]["nodes"] if n["role"] == "prefill")
    frozen = {"scope": scope, "acceptance_probe_id": marker, "engine_identity": identity, "engine_uid": 3000,
              "engine_netns": [8, 7], "route_pid": 90, "rank_pids": [91], "engine_watch": {"init_pid": 89, "role_pids": [90, 91]},
              "gpu_ids": [0], "lease_deadline": lease, "loaded_sources": pd.SLICE_SOURCES, "loaded_connector_sha256": pd.SLICE_SOURCES[pd.CONNECTOR],
              "head_slice_sources": task["review"]["scope"]["head_slice_sources"]["prefill"], "pd_state_manifest": reviewed["pd_state_manifest"]}
    def bind(path, gid):
        path.touch()
        receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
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
            for slot, pid, stream in (("route", 90, [route]), ("rank-0", 91, events)):
                for sequence, event in enumerate(stream, 1):
                    capture.pages[slot][8:16] = sequence.to_bytes(8, "big")
                    packet = {"pid": pid, "uid": 3000, "sequence": sequence, "event": {k: v for k, v in event.items() if k != "seq"}}
                    producer.sendto(json.dumps(packet).encode(), capture.receiver.getsockname())
            capture.collect_diagnostic(request)
    reader = NS(_original_capture=lambda *_: (root / scope["run_id"], [0]))
    return PDSiteObserver._sealed_prefill(reader, scope, body, frozen)


@pytest.mark.parametrize("damage", [False, True])
def test_reviewed_widening_reopens_only_complete_segment_receipts(tmp_path, monkeypatch, archived_prefill_sources, paged_scheduler, damage):
    call, domain, runtime, _ = prepare_host_site(tmp_path, monkeypatch)
    assets = domain.infra.assets.read()
    models, images = assets["models"], assets["images"]
    servers = {m["server_id"]: domain.registry.get(m["server_id"]) for m in models}
    observations = {s: domain.infra.resources.latest(s) for s in servers}
    for model in models:
        model["manifest"]["config"]["num_hidden_layers"] = 2
    raw = tcp_plan(asymmetric_catalog((domain, servers, observations, models, images), [0], [0, 1], heads=4, dtype="bfloat16"))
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
            events, received, writes = replay(archived_prefill_sources, paged_scheduler, room, monkeypatch)
            materials.update(events=events, received=received, writes=writes)
        if role == "prefill":
            result.update(sealed_prefill(tmp_path, monkeypatch, runtime.task, reply["scope"], result["engine_identity"], room, materials["events"]))
            row, = result["diagnostic"]["ranks"]
            assert row["head_slice_calls"] == 6 and len(row["completed_slices"]) == 2
            if damage:
                del row["completed_slices"][0]["segments"][1]
        else:
            result["aux_tcp_writes"] = materials["writes"]
            for row, (content, location) in zip(result["ranks"], materials["received"], strict=True):
                row.update(received_content=content, received_location_sha256=location)
    runtime.content = False
    runtime.mutate = observe
    result = call("start", task_id=task["id"], expected_digest=review["review_digest"])
    inspected = call("inspect", task_id=task["id"], run_id=result["run_id"])["formal_run"]
    assert (result["status"] == "running") is not damage, (result.get("error"), inspected["transfer_verification"])
    closed = call("stop", task_id=task["id"])
    assert closed["restored"] and not lock_count(domain)
    archived = call("inspect", task_id=task["id"], run_id=result["run_id"])["formal_run"]
    assert archived["request_verified"] is not damage
    if not damage:
        assert archived["transfer_verification"]["segments_per_target"] == 3
        previous = copy.deepcopy(result)
        previous["review"]["scope"]["head_slice_sources"]["prefill"] = pd.PAGED_SLICE_SOURCES
        node = next(n for n in previous["plan"]["nodes"] if n["role"] == "prefill")
        with pytest.raises(ValueError):
            check_prefill_diagnostic(previous, node, result["site_collection"]["prefill"]["receipt"]["diagnostic"])


def test_previous_default_single_segment_acceptance_reopens_after_upgrade(tmp_path, monkeypatch):
    from tests.test_pd_host_lifecycle import (
        test_head_slices_use_the_owner_review_original_request_and_two_node_restoration as run,
    )

    host = prepare_host_site(tmp_path, monkeypatch)
    call, _, runtime, _ = host
    with monkeypatch.context() as previous:
        previous.setattr(pd, "SLICE_SOURCES", pd.PAGED_SLICE_SOURCES)
        run(host, previous, 2, 4, 8, None, 0)
    task = runtime.task
    assert task["review"]["scope"]["head_slice_sources"]["prefill"] == pd.PAGED_SLICE_SOURCES
    summary = call("inspect", task_id=task["id"], run_id=task["run_id"])["formal_run"]
    assert summary["request_verified"] and "segments_per_target" not in summary["transfer_verification"]


def test_previous_default_and_source_rank_archives_keep_their_reviewed_bytes(tmp_path, exported_site_archive, ranked_site_archive):
    current_digest, current, original = exported_site_archive
    previous = dict(current)
    manifest = json.loads(current["manifest.json"])
    originals = {key: original[key] for key in pd.PREFILL_ORIGINAL}
    for name, source in pd._single_slice_sources(originals).items():
        path = "prefill/" + name
        previous[path] = source.encode()
        manifest["files"][path]["candidate_sha256"] = hashlib.sha256(previous[path]).hexdigest()
    previous["manifest.json"] = (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode()
    path = tmp_path / "previous.zip"
    path.write_bytes(pd_site_bundle.archive_bytes(previous))
    old = "8f14bb65aa031ff6117588e18f63705b60d477a9ea99ad0e4a40132acb2353d6"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == old
    assert pd_site_bundle.checked_archive(path, old) == previous
    assert ranked_site_archive[0] == "6b4e9d08cdf9e4060f0f49129465f4fccdcde85ad94f6553f87b52c7c770d0a2"
    assert current_digest not in (old, ranked_site_archive[0])
    with pytest.raises(ValueError):
        pd_site_bundle.checked_archive(path, current_digest)


@pytest.mark.parametrize("submitted", [True, False])
def test_old_site_admission_never_substitutes_the_new_sender(control, monkeypatch, submitted):
    ctl, backend, _, envelope = control
    def request(operation, pins):
        value = envelope(operation)
        value["scope"]["role"] = "prefill"
        value["body"].update(transport="ssh_tcp", head_slice_sources=pins)
        value["body"]["node"]["role"] = "prefill"
        return value
    old = pd.PAGED_SLICE_SOURCES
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
