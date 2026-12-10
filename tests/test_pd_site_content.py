"""Exercise the request buffer hooks on distinct byte-addressable source and destination pools."""

import math
import os
import sys
from types import SimpleNamespace as NS

import pytest

from pilot_infra import pd_site_decode as decode
from pilot_infra.pd_site_content import _pilot_pd_content, valid_content


class Buffer:
    layout = "strided"
    dtype = "torch.uint8"

    def __init__(self, shape, address, rank, data=None, offset=0):
        self.shape, self.address, self.offset = tuple(shape), address, offset
        self.ndim, self.nbytes = len(shape), math.prod(shape)
        self.device = NS(type="musa", index=rank)
        self.data = bytearray(self.nbytes) if data is None else data

    def __getitem__(self, key):
        stride = math.prod(self.shape[1:])
        if isinstance(key, slice):
            start, stop, step = key.indices(self.shape[0])
            assert step == 1
            shape = (stop - start, *self.shape[1:])
        else:
            assert 0 <= key < self.shape[0]
            start, shape = key, self.shape[1:]
        return Buffer(shape, self.address, self.device.index, self.data, self.offset + start * stride)

    def is_contiguous(self):
        return True

    def data_ptr(self):
        return self.address + self.offset

    def detach(self):
        return self

    def view(self, dtype):
        assert dtype == self.dtype
        return self

    def cpu(self):
        return self

    def numpy(self):
        return memoryview(self.data)[self.offset:self.offset + self.nbytes]


class Indices(list):
    def __getitem__(self, key):
        value = super().__getitem__(key)
        return Indices(value) if isinstance(key, slice) else value

    def tolist(self):
        return list(self)


def _request(rank, room, rid, *, source, hybrid):
    pages, slot = ([1, 3], 1) if source else ([4, 2], 3)
    offset = (rank + 1) * 100000 + (0 if source else 10000)
    key, value = (Buffer((12, 1, 2), offset + n * 100, rank) for n in (1, 2))
    pool = NS(k_buffer=[key], v_buffer=[value], page_size=2)
    state = [Buffer((1, 6, 3), offset + n * 100, rank) for n in (3, 4)] if hybrid else []
    if hybrid:
        mamba = NS(mamba_layer_ids=[0], mamba_cache=NS(conv=state[:1], temporal=state[1]))
        pool = NS(full_kv_pool=pool, full_attention_layer_id_mapping={1: 0}, mamba_pool=mamba, page_size=2)
    slots = [[v[0] for v in state]] if hybrid else []
    args = NS(page_size=2, pp_rank=0, gpu_id=rank, engine_rank=rank, num_draft_entries=0,
              kv_layer_ids=[1, 3] if hybrid else [],
              kv_data_ptrs=[v.data_ptr() for v in (key, value)], kv_data_lens=[key.nbytes, value.nbytes],
              kv_item_lens=[4, 4], state_types=["mamba"] if hybrid else [], state_layer_ids=[[0, 2]] if hybrid else [],
              state_data_ptrs=[[v.data_ptr() for v in group] for group in slots],
              state_item_lens=[[v[0].nbytes for v in group] for group in slots],
              state_data_lens=[[v.nbytes for v in group] for group in slots])
    tokens = Indices([pages[0] * 2, pages[0] * 2 + 1, pages[1] * 2])
    requests = NS(req_to_token=[tokens], req_index_to_mamba_index_mapping=[NS(item=lambda: slot)])
    if hybrid:
        requests.mamba_pool = pool.mamba_pool
    scheduler = NS(req_to_token_pool=requests, ps=NS(gpu_id=rank), enable_hisparse=False, enable_decode_hicache=False,
                   model_config=NS(num_hidden_layers=2 if hybrid else 1))
    manager = NS(kv_args=args)
    queue = NS(req_to_token_pool=requests, kv_manager=manager, token_to_kv_pool=pool, scheduler=scheduler,
               draft_token_to_kv_pool=None, is_mla_backend=False, enable_staging=False, tp_rank=rank,
               transfer_queue=NS(scheduler=scheduler))
    req = NS(rid=rid, bootstrap_room=room, origin_input_ids=[12, 34, 56], req_pool_idx=0, cache_protected_len=0, output_ids=[])
    dr = NS(req=req, kv_receiver=NS(kv_mgr=manager, bootstrap_room=room), is_rebootstrap=False, metadata_buffer_index=7)
    blocks = [v[p * 2:(p + 1) * 2] for v in (key, value) for p in pages] + [v[0][slot] for v in state]
    if source:
        for i, block in enumerate(blocks):
            block.numpy()[:] = bytes([i + rank + 1]) * block.nbytes
    return queue, dr, Indices(pages), slot if hybrid else None, blocks


def decode_content_packets(monkeypatch, frozen, room, rid, *, hybrid=False):
    uid = frozen["engine_uid"]
    packets = [{"pid": frozen["route_pid"], "uid": uid, "sequence": 1, "event": {
        "kind": "route", "marker": frozen["acceptance_probe_id"], "room": room, "path": "/v1/chat/completions"}}]
    source_summaries, destination_locations = [], []
    with monkeypatch.context() as patch:
        patch.setitem(sys.modules, "torch", NS(is_tensor=lambda x: isinstance(x, Buffer), uint8=Buffer.dtype, strided=Buffer.layout))
        patch.setattr(decode, "_pilot_site_measured", set())
        patch.setattr(decode, "_pilot_site_pages", {(os.getpid(), f"rank-{i}"): (bytes([1]), None)
                                                   for i in range(len(frozen["rank_pids"]))})
        for rank, pid in enumerate(frozen["rank_pids"]):
            src, _, src_pages, src_slot, source = _request(rank, room, rid, source=True, hybrid=hybrid)
            dst, dr, dst_pages, dst_slot, destination = _request(rank, room, rid, source=False, hybrid=hybrid)
            summary, src_location, _ = _pilot_pd_content(src.token_to_kv_pool, src.kv_manager.kv_args, list(src_pages),
                                                        src_slot, src.scheduler.model_config.num_hidden_layers)
            observed = []
            patch.setattr(decode, "_pilot_emit_site_decode", lambda slot, event, out=observed: out.append(event))
            decode._pilot_decode_before(dst, dr, dst_pages, [[NS(item=lambda s=dst_slot: s)]] if hybrid else [], 0)
            for a, b in zip(source, destination, strict=True):
                b.numpy()[:] = a.numpy()
            decode._pilot_decode_after(dst.transfer_queue, dr, room)
            assert [e["kind"] for e in observed] == ["receive_before", "receive_after"]
            receipt = observed[-1]
            assert summary == receipt["content"] and src_location != receipt["location_sha256"]
            assert receipt["changed_segments"] == summary["segments"]
            observed.append({"kind": "committed", "rank": rank, "logical_gpu": rank, "rid": rid, "room": room,
                             "metadata_room": room, "output_committed": True, "replayed": False, "fake": False, "aborted": False})
            packets.extend({"pid": pid, "uid": uid, "sequence": seq, "event": event} for seq, event in enumerate(observed, 1))
            source_summaries.append(summary)
            destination_locations.append(receipt["location_sha256"])
    return packets, source_summaries, destination_locations


@pytest.mark.parametrize("hybrid", [False, True])
def test_request_bytes_independently_bound_to_distinct_pools(monkeypatch, hybrid):
    frozen = {"route_pid": 1, "rank_pids": [2, 3], "engine_uid": 40, "acceptance_probe_id": "a"*32}
    packets, summaries, locations = decode_content_packets(monkeypatch, frozen, 9, "decode-request", hybrid=hybrid)
    assert len(set(locations)) == 2 and all(valid_content(s) for s in summaries)
    assert all(s["kv_bytes"] == 16 and s["state_bytes"] == (6 if hybrid else 0) for s in summaries)
    assert summaries[0]["layout_sha256"] == summaries[1]["layout_sha256"]
    assert summaries[0]["payload_sha256"] != summaries[1]["payload_sha256"]
    assert all(set(p) == {"pid", "uid", "sequence", "event"} for p in packets)


@pytest.mark.parametrize("defect", ["foreign_ptr", "span", "foreign_gpu", "page_reuse", "wrong_slot",
                                    "budget", "missing_state", "unregistered_layer", "aliased", "foreign_shape"])
def test_request_content_rejects_incomplete_or_unbounded_layouts(monkeypatch, defect):
    monkeypatch.setitem(sys.modules, "torch", NS(is_tensor=lambda x: isinstance(x, Buffer), uint8=Buffer.dtype, strided=Buffer.layout))
    queue, _, pages, slot, _ = _request(0, 12, "test", source=False, hybrid=True)
    pool, args, layers = queue.token_to_kv_pool, queue.kv_manager.kv_args, 2
    if defect == "foreign_ptr":
        args.kv_data_ptrs[0] += 1
    elif defect == "span":
        args.kv_data_lens[0] = 8
    elif defect == "foreign_gpu":
        pool.full_kv_pool.k_buffer[0].device.index = 1
    elif defect == "page_reuse":
        pages[1] = pages[0]
    elif defect == "wrong_slot":
        slot = 7
    elif defect == "budget":
        args.state_item_lens[0][0] = 64 * 1024**2
    elif defect == "missing_state":
        args.state_data_ptrs = []
    elif defect == "unregistered_layer":
        layers = 3
    elif defect == "aliased":
        args.state_data_ptrs[0][1] = args.kv_data_ptrs[0]
    else:
        args.kv_item_lens[0] += 1
    with pytest.raises(ValueError):
        _pilot_pd_content(pool, args, list(pages), slot, layers)


@pytest.mark.parametrize("defect", ["unarmed", "foreign_pages", "partial_tokens", "fake_state_slot", "state_owner",
                                    "cache", "rebootstrap", "staging", "draft", "req_reuse", "new_receiver",
                                    "metadata_reuse", "new_page", "late_room", "repeated"])
def test_decode_hooks_select_one_live_full_request_without_writing_device_buffers(monkeypatch, defect):
    monkeypatch.setitem(sys.modules, "torch", NS(is_tensor=lambda x: isinstance(x, Buffer), uint8=Buffer.dtype, strided=Buffer.layout))
    monkeypatch.setattr(decode, "_pilot_site_measured", set())
    monkeypatch.setattr(decode, "_pilot_site_pages", {(os.getpid(), "rank-0"): (bytes([int(defect != "unarmed")]), None)})
    events = []
    monkeypatch.setattr(decode, "_pilot_emit_site_decode", lambda slot, event: events.append(event["kind"]))
    queue, dr, pages, slot, blocks = _request(0, 9, "q", source=False, hybrid=True)
    queue.kv_manager.kv_args.state_types = [NS(name="MAMBA")]
    receiver_state = [[NS(item=lambda: slot)]]
    if defect == "foreign_pages":
        pages.reverse()
    elif defect == "partial_tokens":
        queue.req_to_token_pool.req_to_token[0][1] += 1
    elif defect == "fake_state_slot":
        receiver_state = [[NS(item=lambda: slot + 1)]]
    elif defect == "state_owner":
        queue.req_to_token_pool.mamba_pool = object()
    elif defect == "cache":
        dr.req.cache_protected_len = 2
    elif defect == "rebootstrap":
        dr.is_rebootstrap = True
    elif defect == "staging":
        queue.enable_staging = True
    elif defect == "draft":
        queue.draft_token_to_kv_pool = object()
    decode._pilot_decode_before(queue, dr, pages, receiver_state, 0)
    if defect == "req_reuse":
        dr.req = NS(**vars(dr.req))
    elif defect == "new_receiver":
        dr.kv_receiver = NS(**vars(dr.kv_receiver))
    elif defect == "metadata_reuse":
        dr.metadata_buffer_index += 1
    elif defect == "new_page":
        queue.req_to_token_pool.req_to_token[0][2] += 2
    elif defect == "repeated":
        decode._pilot_decode_before(queue, dr, pages, receiver_state, 0)
    decode._pilot_decode_after(queue.transfer_queue, dr, 8 if defect == "late_room" else 9)
    if defect == "repeated":
        assert events == ["receive_before", "receive_after"]
    elif defect in ("req_reuse", "new_receiver", "metadata_reuse", "new_page", "late_room"):
        assert events == ["receive_before"]
    else:
        assert events == []
    assert not hasattr(dr, "_pilot_receive") and all(not any(b.numpy()) for b in blocks)
