import ast
import logging
import os
from contextlib import nullcontext
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra.pd_site_candidates import _local_path, _original

SOURCES = {
    "srt/disaggregation/decode_hicache_mixin.py": ("ffc6195b82ff00f9b7a524b42ded565592d6895d000aaddf22825c99ad9c7512", {
        "DecodePrefixMatch": None, "HiCacheRestoreResult": None, "HiCacheRestoreGatedKVReceiver": None,
        "DecodeHiCacheTransferMixin": {"_try_hicache_queue_load_back", "_process_hicache_local_restores", "_commit_hicache_local_restore_to_req"}}),
    "srt/managers/cache_controller.py": ("e8d0755d9c2cbc97a5d78a300a6abbe537664c9a6b91366efc903de20c5b5919", {
        "CacheOperation": None, "LayerLoadingEvent": None, "LayerDoneCounter": None, "HiCacheController": {"load", "move_indices", "start_loading"}}),
    "srt/mem_cache/hiradix_cache.py": ("46abc413f85292a91f44c0306a25569d68fb0fd1eeb3b65efac28d1e7c96b672", {
        "HiRadixCache": {"is_load_back_event_done", "ready_to_load_host_cache"}}),
    "srt/mem_cache/pool_host/mha.py": ("49bb23e90a2ee6fe241f5f8a1ac861f9a7dce987ef2ea9bab236979d28041693", {
        "MHATokenToKVPoolHost": {"load_to_device_per_layer"}}),
}


class Indices(list):
    is_cuda = False

    def cpu(self):
        return self

    def sort(self):
        order = sorted(range(len(self)), key=self.__getitem__)
        return Indices(self[i] for i in order), order

    def index_select(self, axis, order):
        assert axis == 0
        return Indices(self[i] for i in order)


@pytest.fixture(scope="module")
def pinned_classes():
    configured = os.environ.get("PILOT_TEST_SGLANG_HICACHE_ROOT") or os.environ.get("PILOT_TEST_SGLANG_SOURCE_ROOT")
    root = _local_path(configured or Path(__file__).resolve().parents[1] / ".local/sglang-package")
    if not configured and any(not (root / path).is_file() for path in SOURCES):
        pytest.skip("Set PILOT_TEST_SGLANG_SOURCE_ROOT to replay the archived HiCache modules")
    classes = []
    for path, (sha, methods) in SOURCES.items():
        source = ast.parse(_original(root, path, sha))
        for name, selected in methods.items():
            cls, = [node for node in source.body if isinstance(node, ast.ClassDef) and node.name == name]
            if selected is not None:
                cls.bases = []
                cls.body = [fn for fn in cls.body if isinstance(fn, ast.FunctionDef) and fn.name in selected]
                assert {fn.name for fn in cls.body} == selected
            classes.append(ast.unparse(cls))
    return "from __future__ import annotations\n" + "\n".join(classes)


@pytest.mark.parametrize("case", ["copy", "resident_on_rematch", "empty_consumer", "insufficient_coverage"])
def test_pinned_decode_host_cache_restores_bind_the_copy_and_completion(pinned_classes, case):
    pending, calls, commits = [], [], []

    class Event:
        done = True

        def record(self):
            self.done = False
            pending.append(lambda: setattr(self, "done", True))

        def query(self):
            return self.done

        def wait(self, _stream):
            pass

    def transfer(*, src_layers, dst_layers, src_indices, dst_indices, page_size):
        assert page_size == 1
        calls.append((list(src_indices), list(dst_indices)))
        def copy_rows():
            for src, dst in zip(src_layers, dst_layers, strict=True):
                for i, j in zip(src_indices, dst_indices, strict=True):
                    dst[j] = src[i]
        pending.append(copy_rows)

    scope = {"__name__": __name__, "Enum": Enum, "dataclass": dataclass, "logger": logging.getLogger(__name__),
             "torch": SimpleNamespace(cat=lambda tensors: Indices(v for t in tensors for v in t)),
             "device_module": SimpleNamespace(Event=Event, stream=lambda _: nullcontext()), "transfer_kv_direct": transfer,
             "make_timing_event_pair": lambda: (Event(), Event(), False), "InitLoadBackParams": SimpleNamespace,
             "HiCacheAck": SimpleNamespace, "KVPoll": SimpleNamespace(Success="success", Transferring="transferring")}
    exec(pinned_classes, scope)
    scheduler = scope["DecodeHiCacheTransferMixin"]()
    tree = scope["HiRadixCache"]()
    controller = scope["HiCacheController"]()
    scheduler.tree_cache, tree.cache_controller = tree, controller
    controller.layer_done_counter = scope["LayerDoneCounter"](2)
    controller.io_backend, controller.layer_num, controller.has_draft = "direct", 2, False
    controller.load_queue, controller.ack_load_queue, controller.load_stream = [], [], object()
    host = scope["MHATokenToKVPoolHost"]()
    host.page_size, host.layout = 1, "layer_first"
    host.k_buffer = [bytearray(range(base, base + 8)) for base in (10, 20)]
    host.v_buffer = [bytearray(range(base, base + 8)) for base in (40, 50)]
    dest = SimpleNamespace(k_buffer=[bytearray(8), bytearray(8)], v_buffer=[bytearray(8), bytearray(8)])
    controller.mem_pool_host, controller.mem_pool_device = host, dest
    controller.mem_pool_device_allocator = SimpleNamespace(alloc=lambda n: Indices([2, 6]) if n == 2 else None)
    status = scope["HiCacheRestoreResult"]
    pm = scope["DecodePrefixMatch"](Indices([7]), 2, 0, object())
    req = SimpleNamespace(req_pool_idx=3, origin_input_ids=[11, 12, 13, 14], rid="r")
    dr = SimpleNamespace(prefix_match=pm, req=req, hicache_restored_node=None, hicache_load_consumer_index=-1,
                         hicache_restore_status=status.PENDING, kv_receiver=SimpleNamespace(poll=lambda: "success"))
    restored = object()
    scope["match_prefix_for_req"] = lambda *_a, **_kw: SimpleNamespace(
        device_indices=Indices([7, 2, 6] if case == "resident_on_rematch" else [7]), best_match_node=restored, host_hit_length=2)
    def load(match):
        assert match.req is req and match.best_match_node is restored and match.host_hit_length == 2
        if case in {"resident_on_rematch", "insufficient_coverage"}:
            return Indices(), restored
        return controller.load(Indices([4, 1]), node_id=29), restored
    tree.init_load_back = load
    tree.loading_check = lambda: None
    tree.inc_lock_ref = tree.dec_lock_ref = lambda _: None
    tree.req_to_token_pool = SimpleNamespace(write=lambda target, values: commits.append((target, list(values))))
    if case == "empty_consumer":
        tree.ready_to_load_host_cache = lambda: -1
    gated = scope["HiCacheRestoreGatedKVReceiver"](dr)
    scheduler._process_hicache_local_restores([dr])
    if case == "insufficient_coverage":
        assert dr.hicache_restore_status is status.FAILED and not calls and not commits
        return
    if case == "copy":
        assert dr.hicache_restore_status is status.PENDING and gated.poll() == "transferring"
        ack, = controller.ack_load_queue
        assert ack.node_ids == [29] and ack.num_tokens == 2 and not ack.finish_event.query()
        assert calls == [([1, 4], [6, 2])] * 2 and all(not any(buf) for buf in dest.k_buffer + dest.v_buffer)
        scheduler._process_hicache_local_restores([dr])
        assert gated.poll() == "transferring" and not commits
        for operation in pending:
            operation()
        assert ack.finish_event.query() and dr.hicache_load_consumer_index == controller.layer_done_counter.producer_index == 0
        scheduler._process_hicache_local_restores([dr])
        for src, dst in zip(host.k_buffer + host.v_buffer, dest.k_buffer + dest.v_buffer, strict=True):
            assert list(dst) == [0, 0, src[4], 0, 0, 0, src[1], 0]
    else:
        assert not calls and not controller.ack_load_queue and dr.hicache_load_consumer_index == -1
    assert dr.hicache_restore_status is status.READY and gated.poll() == "success"
    scheduler._commit_hicache_local_restore_to_req(dr)
    assert commits == [((3, slice(1, 3)), [2, 6])] and req.prefix_indices == [7, 2, 6] and req.last_node is restored
