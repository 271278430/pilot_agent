"""Pinned Mooncake Prefill KV, extra-state and auxiliary transfer diagnostics."""

import base64
import hashlib
import inspect
import math
import re
import time
from contextvars import ContextVar

from .pd_participants import prefill_state_requirements
from .pd_rdma_events import rank_calls
from .pd_site_content import _pilot_pd_content, _pilot_pd_ranges, valid_content, valid_reuse
from .pd_site_decode import (
    CHAT,
    ORIGINAL,
    _pilot_emit_site_decode,
    _pilot_site_pages,
    read_engine_packet,
)
from .pd_site_protocol import head_slice_geometry
from .pd_site_runtime import observe_runtime, validate_watch

CONNECTOR = "srt/disaggregation/mooncake/conn.py"
ORIGINAL_SHA256 = "c149d3444cacb94604fc296b4429dd9a082f7b8c2453761af1e74f7396ab8f31"
CANDIDATE_SHA256 = "fecc0cf1956de08bc50d23cd4fd780f94beeba45b367ac9945f1413a56c0b454"
TCP_ONLY_SHA256 = "55dba45264a06ca03e0228451ae5b2d52a6c2eccc15b2a5f1f109a274930e85c"
SLOT_ONLY_SHA256 = "5fb2f7ac900db449fcd637bf9fb9b35e51f289b3aeeb348654876fc3e9ff086a"
UNMETERED_LAYOUT_SHA256 = "de68633a42c20192d585193444901323faa2e0745adf781444d9593659d0bd99"
SCHEDULER = "srt/disaggregation/prefill.py"
PREFILL_ORIGINAL = {CHAT: ORIGINAL[CHAT], SCHEDULER: "479fa850b27f590a0078da2ac66e719ab1bf4cd25a51a30bcb00b2f024d06cac",
                    CONNECTOR: ORIGINAL_SHA256}
PREFILL_CANDIDATE = {CHAT: "5ccced292852d01a9e86ab4649650bb583cdf2170ddb2025238295bf6926c08e",
                     SCHEDULER: "49e1f0ffac180c278917bc28eb7fd481eaec0e88fa71dceac814a3e2d284ead3",
                     CONNECTOR: CANDIDATE_SHA256}
RDMA_SOURCES = {**PREFILL_CANDIDATE, CONNECTOR: "e49252e9b3b40c57bd39b57206eaf72dc21ab2902b8c9d1335ee026b5ec7e768"}
TP2_TP4_SLICE_SOURCES = {**PREFILL_CANDIDATE, CONNECTOR: "f6d365b4cbc6129e8967112ce4657965a158a6353c26653c461363346eed19fe",
                 SCHEDULER: "b436a533fa3041fa854ad7ede1bdf3bd352bb7b35bc027f35d79a7460d77f7a6"}
ALIGNED_SLICE_SOURCES = {**PREFILL_CANDIDATE, CONNECTOR: "195871fa9630f4d4101f7289e3b977ac9f4ab517a68c7e8255336591576f55c4",
                 SCHEDULER: "3c16307ec25b45c75531929caad2cc26dbab5821796912b397c118b55719af0f"}
DECODE_REPLICA_SLICE_SOURCES = {**PREFILL_CANDIDATE, CONNECTOR: "ea989f5558423c101bc493b8c95e79d4bb4e3a35212ce8e1d648ef3509d412d5",
                 SCHEDULER: "8c6c3836257c5513a4def1ebf9e86228fd5f2387f2351871909bd63071c7752b"}
TOKEN_SLICE_SOURCES = {**PREFILL_CANDIDATE, CONNECTOR: "769cdbaa4ce45aa15ec01d308f6d9801641bb44a5ec052dfd3cf02f2535ed17d",
                 SCHEDULER: "241cd3d75308d5afa0623059fd2b3427a7ccb5806fba68d9452b1f485b29fb05"}
PAGED_SLICE_SOURCES = {**TOKEN_SLICE_SOURCES, SCHEDULER: "7c63ab7ad9e34ce1067d71d0f51f440acdfe61e0bf78fe42a744339f39a272b3"}
TOKEN_SEGMENT_SOURCES = {**PAGED_SLICE_SOURCES, CONNECTOR: "3bc5011b08fafa0efe3433a3dab48989f4aecef5aa4f14577827cdc0b9282596",
                 SCHEDULER: "81c21e79a21d2450bd030d4cac1a440abf61df699463b6eb30aa23c5fcc6f025"}
ALIGNED_SEGMENT_SOURCES = {**TOKEN_SEGMENT_SOURCES, CONNECTOR: "b31e58f171a3ac9243bf05037b86c0f08ef1c91c1dbe05b8952fa3e822e1b72b",
                 SCHEDULER: "55a22c8d192876d8a20616fd72c2a3aa1d3cbd38fe00f5cf2040af85cceb945d"}
SLICE_SOURCES = {**ALIGNED_SEGMENT_SOURCES, CONNECTOR: "02c53063497270a166d7f161c1090bc071f6847f2a27688983390fb1bb1f157b"}
RANKED_SLICE_SOURCES = {**PAGED_SLICE_SOURCES, CONNECTOR: "62b1e77e8e5884fd1e71a7144fe35e93326bb95794e67d7999b88a23f54c556e",
                        SCHEDULER: "7247decfac599ea816dd0ac008f3e459cedd9f2bd4ee8632890a823d13930401"}
SEGMENT_SOURCES = (SLICE_SOURCES, ALIGNED_SEGMENT_SOURCES, TOKEN_SEGMENT_SOURCES)
PAGED_SOURCES = (*SEGMENT_SOURCES, PAGED_SLICE_SOURCES)
SLICE_VERSIONS = (*PAGED_SOURCES, TOKEN_SLICE_SOURCES, DECODE_REPLICA_SLICE_SOURCES, ALIGNED_SLICE_SOURCES, TP2_TP4_SLICE_SOURCES)
SLICE_CONNECTORS = tuple(pins[CONNECTOR] for pins in SLICE_VERSIONS)
FULL_TRANSFER_SOURCES = {**PREFILL_CANDIDATE, SCHEDULER: "ec34c27fadc546a4efe5c09f4122537be00bb05386f8ef134d31e28d1c7364f1"}
SINGLE_CHUNK_SOURCES = {**PREFILL_CANDIDATE, SCHEDULER: "23039da8c386fa56b56b41ea4804de8320c4494eff53a07a179a98813a2e5b37",
                        CONNECTOR: "a3e58ae70758f423d74ceb8c39400a7326ee20a0439239703868946cf4931bdf"}
PRE_CONTENT_SOURCES = {**PREFILL_CANDIDATE, SCHEDULER: "8beb7396ba95180dd5f2b449f12b07ee7cc78095ffc5fa62bb955a4df8819534",
                       CONNECTOR: "39a187abde28a5c394191a7ca3e643d39c8a057d95e0b54fc75de711237ce0a2"}
_pilot_batch_scope = ContextVar("pilot_site_kv_batch", default=None)
_pilot_component_scope = ContextVar("pilot_site_final_transfer", default=None)
_pilot_prefill_measured = set()


def _pilot_emit_rank(manager, event):
    try:
        rank = manager.attn_tp_rank
        if type(rank) is not int or not 0 <= rank < 8:
            raise ValueError
    except Exception:
        # The hook cannot attribute this attempt. Invalidate active slots rather
        # than allow an otherwise complete window to conceal the loss.
        for rank in range(8):
            _pilot_emit_site_decode("rank-" + str(rank), None)
        return
    _pilot_emit_site_decode("rank-" + str(rank), event)


def _pilot_chunk_event(manager, room, interval, final, kind, **facts):
    """Binding and transfer threads use the same process-local rank slot and lock."""
    try:
        event = {"kind": kind, "room": int(room), "rank": int(manager.attn_tp_rank),
                          "logical_gpu": int(manager.kv_args.gpu_id), "tp": int(manager.attn_tp_size),
                          "dp_rank": int(manager.attn_dp_rank), "cp": int(manager.attn_cp_size), "pp": int(manager.pp_size),
                          "start": getattr(interval, "start", None), "stop": getattr(interval, "stop", None),
                          "step": getattr(interval, "step", None), "final": bool(final), **facts}
    except Exception:
        event = None
    _pilot_emit_rank(manager, event)


def _pilot_worker_event(manager, chunk, kind, **facts):
    try:
        _pilot_chunk_event(manager, chunk.room, chunk.index_slice, chunk.is_last_chunk, kind, **facts)
    except Exception:
        # Losing diagnostic metadata must not replace the connector's result or exception.
        _pilot_emit_rank(manager, None)


def _pilot_kv_mapping(src, dst, sizes, src_layers, dst_layers, src_pages, dst_pages,
                      src_groups, dst_groups, layers, blocks):
    """Compare the original batch with both published pointer lists and requested page pairs in-process."""
    context = _pilot_batch_scope.get()
    if context is None:
        return
    manager, chunk, facts, peer, registration = context
    try:
        import operator
        import os
        pair = _pilot_site_pages.get((os.getpid(), "rank-" + str(manager.attn_tp_rank)))
        if pair is None or pair[0][0] != 1:
            return
        facts["registered_kv_mapping"] = False
        n, pages, groups = len(src), len(src_pages), len(src_groups)
        interval = chunk.index_slice
        if (manager.pp_size != 1 or not 0 < n == len(dst) == len(sizes) == len(layers) <= 4096
                or not 0 < pages == len(dst_pages) == interval.stop - interval.start <= 16384
                or not 0 < groups == len(dst_groups) <= pages or groups * n != len(blocks) or len(blocks) > 65536):
            return
        src, dst, sizes = [list(map(operator.index, values)) for values in (src, dst, sizes)]
        first, target = list(map(operator.index, src_pages)), list(map(operator.index, dst_pages))
        if (any(x <= 0 for x in (*src, *dst, *sizes)) or len(set(src)) != n or len(set(dst)) != n
                or min(first + target) < 0 or len(set(first)) != pages or len(set(target)) != pages):
            return
        if src_layers or dst_layers:
            if len(src_layers) != n or len(dst_layers) != n or set(src_layers) != set(dst_layers):
                return
            if len(set(src_layers)) == n:
                destinations = dict(zip(dst_layers, dst, strict=True))
                dst = [destinations[layer] for layer in src_layers]
            elif list(src_layers) != list(dst_layers):
                return
        if set(layers) != set(zip(src, dst, sizes, strict=True)):
            return
        spans = []
        offset = 0
        for a, b in zip(src_groups, dst_groups, strict=True):
            length = len(a)
            if not 0 < length == len(b) <= pages - offset:
                return
            sa, da = first[offset], target[offset]
            if any(operator.index(x) != sa + j or first[offset + j] != sa + j or
                   operator.index(y) != da + j or target[offset + j] != da + j for j, (x, y) in enumerate(zip(a, b, strict=True))):
                return
            spans.append((sa, da, length))
            offset += length
        if offset != pages:
            return
        expected = ((sp + a * size, dp + b * size, count * size)
                    for sp, dp, size in layers for a, b, count in spans)
        facts["registered_kv_mapping"] = all(actual == want for actual, want in zip(blocks, expected, strict=True))
    except Exception:
        # Inspection may decline a layout without changing the transfer or its return.
        facts["registered_kv_mapping"] = False
    if not facts.get("registered_kv_mapping") or peer is None or registration is None:
        return
    try:
        import hashlib
        import json
        args = manager.kv_args
        if (chunk.room != peer.room or manager.attn_tp_size != registration.dst_attn_tp_size
                or manager.attn_tp_rank != registration.dst_tp_rank or list(registration.dst_kv_ptrs) != dst
                or any(size != registration.dst_kv_item_len for size in sizes)
                or not 0 <= interval.start < interval.stop <= len(peer.dst_kv_indices) <= 2048
                or interval.step not in (None, 1)
                or chunk.is_last_chunk != (interval.stop == len(peer.dst_kv_indices))):
            return
        all_targets = list(map(operator.index, peer.dst_kv_indices))
        if all_targets[interval] != target or min(all_targets) < 0 or len(set(all_targets)) != len(all_targets):
            return
        state_ptrs = [list(map(operator.index, group)) for group in args.state_data_ptrs]
        state_sizes = [list(map(operator.index, group)) for group in args.state_item_lens]
        indices = chunk.state_indices
        remote = peer.dst_state_indices
        if (len(state_ptrs) != len(state_sizes) or len(state_ptrs) > 1
                or chunk.is_last_chunk and (indices is None or len(indices) != len(state_ptrs))
                or len(registration.dst_state_data_ptrs) != len(state_ptrs) or registration.dst_state_item_lens != state_sizes
                or len(remote) != len(state_ptrs)):
            return
        if state_ptrs and (len(remote[0]) != 1 or chunk.is_last_chunk and len(indices[0]) != 1):
            return
        source_state = bool(state_ptrs) and chunk.is_last_chunk
        source_slot = operator.index(indices[0][0]) if source_state else None
        target_slot = operator.index(remote[0][0]) if state_ptrs else None
        if pages != len(all_targets):
            session = peer.mooncake_session_id
            if not isinstance(session, str) or not 0 < len(session) <= 256:
                return
            facts["peer_session_sha256"] = hashlib.sha256(session.encode()).hexdigest()
        for name, location in (
                ("source", [first, source_slot, src, sizes, state_ptrs if source_state else [], state_sizes if source_state else []]),
                ("destination", [all_targets, target_slot, dst, sizes, registration.dst_state_data_ptrs, state_sizes])):
            facts[name + "_location_sha256"] = hashlib.sha256(json.dumps(location, separators=(",", ":")).encode()).hexdigest()
            if source_state:
                state = [location[1], location[4][0], location[5][0]]
                facts[name + "_state_sha256"] = hashlib.sha256(json.dumps(state, separators=(",", ":")).encode()).hexdigest()
    except Exception:
        return


def _pilot_batch_return(lengths, result):
    component = _pilot_component_scope.get()
    context = _pilot_batch_scope.get()
    if component is not None or context is not None:
        try:
            if component is None:
                manager, chunk, slot = context[:3]
                kind = "batch_return"
            else:
                manager, chunk, transfer, slot = component
                kind = transfer + "_batch"
            _pilot_worker_event(manager, chunk, kind, **slot, block_count=len(lengths),
                                submitted_bytes=sum(int(n) for n in lengths), return_code=result if type(result) is int else None)
        except Exception:
            _pilot_emit_rank((component or context)[0], None)


def _pilot_state_slot(index, state_type, has_indices):
    context = _pilot_component_scope.get()
    if context is not None:
        manager, chunk, _, slot = context
        slot.clear()
        try:
            name = getattr(state_type, "name", state_type).lower()
            # Only fixed connector type labels can leave the engine process.
            known = {"mamba", "swa", "dsa", "swa_ring", "c128_state", "minimax_index_k"}
            slot.update(state_index=index, state_type=name if name in known else "unknown")
            _pilot_worker_event(manager, chunk, "state_slot", **slot, has_indices=has_indices)
        except Exception:
            _pilot_emit_rank(manager, None)


def _pilot_state_layout(manager, chunk):
    """Observe the active engine's complete list of state slots without exporting pointers."""
    try:
        types = manager.kv_args.state_types
        if isinstance(types, (tuple, list)) and len(types) <= 16:
            known = {"mamba", "swa", "dsa", "swa_ring", "c128_state", "minimax_index_k"}
            labels = [getattr(t, "name", t).lower() for t in types]
            _pilot_worker_event(manager, chunk, "state_layout", types=[n if n in known else "unknown" for n in labels])
        else:
            _pilot_emit_rank(manager, None)
    except Exception:
        _pilot_emit_rank(manager, None)


def _pilot_mamba_mapping(pairs, src, dst, src_sizes, dst_sizes, src_indices, dst_indices, src_layers, dst_layers, blocks):
    context = _pilot_component_scope.get()
    if context is None:
        return
    try:
        manager, chunk, _, slot = context
        n, m = len(src), len(dst)
        size = None
        # Only examine materialized engine lists. Do not consume an iterator,
        # copy tensor data, or change the connector's pair selection.
        complete = (0 < n == m <= 4096 and isinstance(pairs, (list, tuple)) and len(pairs) == n
                    and dst_sizes is not None and len(src_sizes) == n and len(dst_sizes) == m
                    and len(src_indices) == len(dst_indices) == 1 and int(src_indices[0]) >= 0 and int(dst_indices[0]) >= 0
                    and {i for i, _ in pairs} == set(range(n)) and {j for _, j in pairs} == set(range(m))
                    and all(0 < int(src_sizes[i]) == int(dst_sizes[j]) for i, j in pairs))
        if complete and (src_layers or dst_layers):
            complete = (len(src_layers) == len(dst_layers) == n and all(src_layers[i] == dst_layers[j] for i, j in pairs)
                        and (len(set(src_layers)) == n or all(i == j for i, j in pairs)))
        elif complete:
            complete = manager.pp_size == 1 and all(i == j for i, j in pairs)
        if complete:
            index = slot["state_index"]
            complete = (src == manager.kv_args.state_data_ptrs[index] and src_sizes == manager.kv_args.state_item_lens[index]
                        and int(src_indices[0]) == int(chunk.state_indices[index][0]) and len(blocks) == n
                        and all(block == (int(src[i]) + int(src_indices[0]) * int(src_sizes[i]),
                                          int(dst[j]) + int(dst_indices[0]) * int(dst_sizes[j]), int(src_sizes[i]))
                                for (i, j), block in zip(pairs, blocks, strict=True)))
        locations = {}
        if complete:
            size = sum(int(v) for v in src_sizes)
            import hashlib
            import json
            import os
            gate = _pilot_site_pages.get((os.getpid(), "rank-" + str(getattr(manager, "attn_tp_rank", None))))
            if gate is not None and gate[0][0] == 1:
                for name, indices, ptrs, sizes in (("source", src_indices, src, src_sizes), ("destination", dst_indices, dst, dst_sizes)):
                    state = [int(indices[0]), list(map(int, ptrs)), list(map(int, sizes))]
                    locations[name + "_state_sha256"] = hashlib.sha256(json.dumps(state, separators=(",", ":")).encode()).hexdigest()
        _pilot_worker_event(manager, chunk, "state_mapping", **slot, source_count=n, destination_count=m,
                            complete=bool(complete), expected_bytes=size, **locations)
    except Exception:
        _pilot_emit_rank(context[0], None)


def _pilot_aux_tcp():
    context = _pilot_component_scope.get()
    if context is not None:
        _pilot_worker_event(context[0], context[1], "aux_tcp")


def _pilot_tcp_send(manager, req, buffer_index, buffer_count, data):
    """Capture the exact serialized bytes after send_multipart returned."""
    try:
        import hashlib
        import os
        context = _pilot_component_scope.get()
        if context is None:
            return
        pair = _pilot_site_pages.get((os.getpid(), "rank-" + str(manager.attn_tp_rank)))
        if pair is not None and pair[0][0] != 1:
            return
        if (context[0] is not manager or context[2] != "aux" or req.room != context[1].room
                or not isinstance(data, bytes) or not 0 < buffer_count == len(manager.kv_args.aux_item_lens) <= 128
                or not 0 <= buffer_index < buffer_count or not 0 < len(data) == int(manager.kv_args.aux_item_lens[buffer_index]) <= 16 * 1024**2
                or not 0 <= req.dst_aux_index < 2**31):
            raise ValueError
        _pilot_worker_event(manager, context[1], "aux_tcp_send", buffer_index=buffer_index, buffer_count=buffer_count,
                            aux_index=req.dst_aux_index, payload_bytes=len(data), payload_sha256=hashlib.sha256(data).hexdigest())
    except Exception:
        _pilot_emit_rank(manager, None)


def _pilot_component(manager, chunk, kind, call, *args):
    # Context is local to this worker and is cleared on exceptions and normal returns.
    token = _pilot_component_scope.set((manager, chunk, kind, {}))
    try:
        _pilot_worker_event(manager, chunk, kind + "_begin")
        result = call(*args)
    except BaseException:
        _pilot_worker_event(manager, chunk, kind + "_exception")
        raise
    finally:
        _pilot_component_scope.reset(token)
    _pilot_worker_event(manager, chunk, kind + "_return", return_code=result if type(result) is int else None)
    return result


def _pilot_direct(manager, chunk, *args, peer=None, registration=None):
    if manager.enable_custom_mem_pool:
        _pilot_worker_event(manager, chunk, "custom_pool")
        return manager.send_kvcache(*args)
    token = _pilot_batch_scope.set((manager, chunk, {}, peer, registration))
    try:
        result = manager.send_kvcache(*args)
    except BaseException:
        _pilot_worker_event(manager, chunk, "direct_exception")
        raise
    finally:
        _pilot_batch_scope.reset(token)
    _pilot_worker_event(manager, chunk, "direct_return", return_code=result if type(result) is int else None)
    return result


def _patched(source):
    edits = {
        "                transfer_blocks.extend(set_transfer_blocks(src_ptr, dst_ptr, item_len))\n":
            "                transfer_blocks.extend(set_transfer_blocks(src_ptr, dst_ptr, item_len))\n"
            "            _pilot_kv_mapping(src_data_ptrs, dst_data_ptrs, item_lens, src_layer_ids, dst_layer_ids,\n"
            "                              prefill_data_indices, dst_data_indices, prefill_kv_blocks, dst_kv_blocks,\n"
            "                              layers_params, transfer_blocks)\n",
        "                        if kv_chunk.is_last_chunk:\n                            if kv_chunk.state_indices":
            "                        if kv_chunk.is_last_chunk:\n                            _pilot_state_layout(self, kv_chunk)\n"
            "                            if kv_chunk.state_indices",
        "        return self._transfer_data(req.mooncake_session_id, transfer_blocks)\n\n    def _send_mamba_state_slice(":
            "        _pilot_mamba_mapping(pairs, src_state_data_ptrs, dst_state_data_ptrs, src_state_item_lens,\n"
            "                             dst_state_item_lens, prefill_mamba_index, dst_mamba_index, src_layer_ids, dst_layer_ids, transfer_blocks)\n"
            "        return self._transfer_data(req.mooncake_session_id, transfer_blocks)\n\n    def _send_mamba_state_slice(",
        "        if should_skip:\n            return\n":
            '        _pilot_chunk_event(self.kv_mgr, self.bootstrap_room, index_slice, is_last_chunk, "schedule",\n'
            '                           should_skip=bool(should_skip))\n        if should_skip:\n            return\n',
        '                    logger.debug(\n                        f"Skipping chunk for room {kv_chunk.room}':
            '                    _pilot_worker_event(self, kv_chunk, "room_failed")\n'
            '                    logger.debug(\n                        f"Skipping chunk for room {kv_chunk.room}',
        "                    if not req.is_dummy:\n":
            '                    _pilot_worker_event(self, kv_chunk, "peer", dummy=bool(req.is_dummy))\n'
            "                    if not req.is_dummy:\n",
        '                polls = []\n                dst_ranks_infos = []\n':
            '                if not reqs_to_be_processed:\n                    _pilot_worker_event(self, kv_chunk, "no_peer")\n'
            '                polls = []\n                dst_ranks_infos = []\n',
        '            logger.debug(\n                "Request with bootstrap_room=%s already failed"':
            '            _pilot_chunk_event(self, bootstrap_room, index_slice, is_last_chunk, "queue_failed")\n'
            '            logger.debug(\n                "Request with bootstrap_room=%s already failed"',
        "        if bootstrap_room not in self.transfer_infos:\n            # This means that the current rank":
            '        if bootstrap_room not in self.transfer_infos:\n'
            '            _pilot_chunk_event(self, bootstrap_room, index_slice, is_last_chunk, "unregistered_peer")\n'
            '            # This means that the current rank',
        "                            if req.mooncake_session_id in self.failed_sessions:\n":
            "                            if req.mooncake_session_id in self.failed_sessions:\n"
            '                                _pilot_worker_event(self, kv_chunk, "dead_peer")\n',
        "                            kv_chunk.prefill_kv_indices = kv_chunk.prefill_kv_indices[\n":
            '                            _pilot_worker_event(self, kv_chunk, "short_destination")\n'
            "                            kv_chunk.prefill_kv_indices = kv_chunk.prefill_kv_indices[\n",
        "                        if len(kv_chunk.prefill_kv_indices) == 0 or skip_kv:\n                            ret = 0":
            "                        if len(kv_chunk.prefill_kv_indices) == 0 or skip_kv:\n"
            '                            _pilot_worker_event(self, kv_chunk, "skipped_kv", skip_kv=bool(skip_kv),\n'
            "                                                empty=len(kv_chunk.prefill_kv_indices) == 0)\n"
            "                            ret = 0",
        "                            ret = self.send_kvcache(\n":
            "                            ret = _pilot_direct(self, kv_chunk,\n",
        "                                target_rank_registration_info.dst_kv_layer_ids,\n                            )\n                        elif (":
            "                                target_rank_registration_info.dst_kv_layer_ids,\n"
            "                                peer=req, registration=target_rank_registration_info,\n                            )\n                        elif (",
        "                            ret, deferred = self._do_staging_transfer(\n":
            '                            _pilot_worker_event(self, kv_chunk, "staging")\n'
            "                            ret, deferred = self._do_staging_transfer(\n",
        "                            ret = self.send_kvcache_slice(\n":
            '                            _pilot_worker_event(self, kv_chunk, "slice")\n'
            "                            ret = self.send_kvcache_slice(\n",
        "        total_length = sum(lengths)\n        logger.info(\n":
            "        total_length = sum(lengths)\n        _pilot_batch_return(lengths, ret)\n        logger.info(\n",
        "                                self.maybe_send_extra(\n":
            '                                _pilot_component(self, kv_chunk, "state", self.maybe_send_extra,\n',
        "                            # Every PP stage sends aux:":
            '                            else:\n                                _pilot_worker_event(self, kv_chunk, "state_skipped", skip_state=bool(skip_state))\n\n'
            "                            # Every PP stage sends aux:",
        "            if indices is None:\n                continue\n":
            "            _pilot_state_slot(i, st, indices is not None)\n            if indices is None:\n                continue\n",
        "                            ret = self.send_aux(\n":
            '                            ret = _pilot_component(self, kv_chunk, "aux", self.send_aux,\n',
        "            return self.send_aux_tcp(req, prefill_aux_index, dst_aux_ptrs)":
            "            _pilot_aux_tcp()\n            return self.send_aux_tcp(req, prefill_aux_index, dst_aux_ptrs)",
        "                aux_index=req.dst_aux_index,\n                data=data,\n            )\n":
            "                aux_index=req.dst_aux_index,\n                data=data,\n            )\n"
            "            _pilot_tcp_send(self, req, i, len(prefill_aux_ptrs), data)\n",
    }
    for anchor, replacement in edits.items():
        if source.count(anchor) != 1:
            raise ValueError("Unsupported Mooncake Prefill call path")
        source = source.replace(anchor, replacement, 1)
    helpers = (_pilot_emit_site_decode, _pilot_emit_rank, _pilot_chunk_event, _pilot_worker_event, _pilot_kv_mapping, _pilot_batch_return,
               _pilot_state_slot, _pilot_state_layout, _pilot_mamba_mapping,
               _pilot_aux_tcp, _pilot_tcp_send, _pilot_component, _pilot_direct)
    return source + ("\n\nfrom contextvars import ContextVar\n"
                     "_pilot_site_pages = {}\n_pilot_site_loss = set()\n"
                     '_pilot_batch_scope = ContextVar("pilot_site_kv_batch", default=None)\n'
                     '_pilot_component_scope = ContextVar("pilot_site_final_transfer", default=None)\n\n\n') + (
        "\n\n".join(inspect.getsource(helper) for helper in helpers))


def build_site_prefill_source(original):
    """Return source as data. Building or inspecting this candidate does not launch it."""
    if (not isinstance(original, str) or len(original) > 2_000_000
            or hashlib.sha256(original.encode()).hexdigest() != ORIGINAL_SHA256):
        raise ValueError("Unsupported original SGLang Mooncake Prefill source")
    candidate = _patched(original)
    if hashlib.sha256(candidate.encode()).hexdigest() != CANDIDATE_SHA256:
        raise ValueError("Site Prefill candidate differs from the reviewed source")
    compile(candidate, CONNECTOR, "exec")
    return candidate


def _pilot_prefill_route(request, raw_request):
    try:
        import re
        marker = getattr(request, "user", None)
        packet = {"kind": "route", "room": request.bootstrap_room, "path": raw_request.url.path,
                  "marker": marker if isinstance(marker, str) and re.fullmatch("[a-f0-9]{32}", marker) else None}
    except Exception:
        packet = None
    _pilot_emit_site_decode("route", packet)


def _pilot_prefill_binding(manager, req, fake):
    connector = None
    try:
        import sys
        # The actual Mooncake manager owns the connector's per-process sequence,
        # including events emitted by its transfer worker threads.
        connector = sys.modules.get("sglang.srt.disaggregation.mooncake.conn")
        if connector is not None and isinstance(manager, connector.MooncakeKVManager):
            if not isinstance(req.rid, str) or not 0 < len(req.rid) <= 128:
                connector._pilot_emit_rank(manager, None)
                return
            connector._pilot_chunk_event(manager, req.bootstrap_room, None, False, "request_binding",
                                         rid=req.rid, fake=fake)
    except Exception:
        if connector is not None and hasattr(connector, "_pilot_emit_rank"):
            connector._pilot_emit_rank(manager, None)


def _pilot_prefill_expected(scheduler, req, last_chunk, end_idx):
    try:
        import os
        import sys
        queue = scheduler.disagg_prefill_bootstrap_queue
        manager = queue.kv_manager
        connector = sys.modules.get("sglang.srt.disaggregation.mooncake.conn")
        if connector is None or not isinstance(manager, connector.MooncakeKVManager):
            return
        key = (os.getpid(), "rank-" + str(manager.attn_tp_rank))
        gate = connector._pilot_site_pages.get(key)
        if gate is None or gate[0][0] != 1 or key in _pilot_prefill_measured:
            return
        length = len(req.origin_input_ids)
        prefix = getattr(req, "prefix_indices", None)
        args = manager.kv_args
        page_size = args.page_size
        cached = getattr(req, "_pilot_decode_prefix_len", 0)
        start = req.start_send_idx
        if (type(start) is not int or type(end_idx) is not int or not 0 <= start < end_idx <= length <= 65536
                or req.extend_range.end < end_idx or last_chunk and end_idx != length
                or (not cached and prefix is not None and len(prefix) > start) or getattr(req, "host_hit_length", 0)
                or type(page_size) is not int or not 1 <= page_size <= 65536
                or type(cached) is not int or not 0 <= cached <= start or cached % page_size or cached and args.state_types
                or start % page_size or not last_chunk and end_idx % page_size
                or scheduler.token_to_kv_pool_allocator.page_size != page_size
                or scheduler.token_to_kv_pool_allocator.get_kvcache() is not queue.token_to_kv_pool):
            return
        boundaries = getattr(req, "_pilot_sent_page_ends", ())
        if len(boundaries) >= 32 or start // page_size != (boundaries[-1] if boundaries else cached // page_size):
            return
        if not last_chunk:
            req._pilot_sent_page_ends = (*boundaries, end_idx // page_size)
            return
        _pilot_prefill_measured.add(key)
        tokens = scheduler.req_to_token_pool.req_to_token[req.req_pool_idx, :length].detach().cpu().tolist()
        if (len(tokens) != length or any(type(t) is not int or t < 0 for t in tokens)
                or any(t != tokens[i - i % page_size] + i % page_size or t % page_size != i % page_size
                       for i, t in enumerate(tokens))):
            return
        pages = [t // page_size for t in tokens[::page_size]]
        state_slot = None
        if args.state_types:
            if scheduler.req_to_token_pool.mamba_pool is not queue.token_to_kv_pool.mamba_pool:
                return
            state_slot = scheduler.req_to_token_pool.req_index_to_mamba_index_mapping[req.req_pool_idx].item()
        (summary, location, _), reuse, _ = _pilot_pd_ranges(queue.token_to_kv_pool, args, pages, state_slot,
            scheduler.model_config.num_hidden_layers, cached, req.origin_input_ids)
        ranges = {"reused_prefix": reuse} if reuse else {}
        if boundaries:
            import hashlib
            import json
            parts = []
            first = cached // page_size
            for stop in (*boundaries, len(pages)):
                final = stop == len(pages)
                layout = [pages[first:stop], state_slot if final else None, args.kv_data_ptrs, args.kv_item_lens,
                          args.state_data_ptrs if final else [], args.state_item_lens if final else []]
                parts.append(hashlib.sha256(json.dumps(layout, separators=(",", ":")).encode()).digest())
                first = stop
            ranges["chunk_locations_sha256"] = hashlib.sha256(b"".join(parts)).hexdigest()
        connector._pilot_chunk_event(manager, req.bootstrap_room, None, False, "expected_content",
                                     rid=req.rid, summary=summary, location_sha256=location, **ranges)
    except Exception:
        return


def _request_sources(originals):
    hooks = {CHAT: ("        return adapted_request, request\n", "        _pilot_prefill_route(request, raw_request)\n",
                    "_pilot_site_pages = {}\n_pilot_site_loss = set()\n\n" + inspect.getsource(_pilot_emit_site_decode) + "\n\n",
                    _pilot_prefill_route),
             SCHEDULER: ("        self._process_req(req)\n        req.pending_bootstrap = True\n",
                         "        _pilot_prefill_binding(self.kv_manager, req, backend == TransferBackend.FAKE)\n",
                         "", _pilot_prefill_binding)}
    result = {}
    for name, (anchor, call, prefix, helper) in hooks.items():
        if originals[name].count(anchor) != 1:
            raise ValueError("Unsupported SGLang Prefill request binding")
        result[name] = originals[name].replace(anchor, call + anchor) + "\n\n" + prefix + inspect.getsource(helper)
        if name == SCHEDULER:
            send = "        req.disagg_kv_sender.send(page_indices, state_indices)\n"
            bootstrap = "        req.start_send_idx = decode_prefix_len\n"
            if result[name].count(send) != 1 or result[name].count(bootstrap) != 1:
                raise ValueError("Unsupported SGLang Prefill send boundary")
            result[name] = (result[name].replace(bootstrap, bootstrap + "        req._pilot_decode_prefix_len = decode_prefix_len\n")
                            .replace(send, "        _pilot_prefill_expected(self, req, last_chunk, end_idx)\n" + send)
                            + "\n\n_pilot_prefill_measured = set()\n\n" + inspect.getsource(_pilot_pd_content) + "\n\n" + inspect.getsource(_pilot_pd_ranges)
                            + "\n\n" + inspect.getsource(_pilot_prefill_expected))
        compile(result[name], name, "exec")
    return result


def build_site_prefill_sources(originals):
    if (type(originals) is not dict or set(originals) != set(PREFILL_ORIGINAL)
            or any(type(s) is not str or len(s) > 2_000_000 for s in originals.values())
            or {k: hashlib.sha256(s.encode()).hexdigest() for k, s in originals.items()} != PREFILL_ORIGINAL):
        raise ValueError("Unsupported original SGLang Prefill sources")
    result = {**_request_sources(originals), CONNECTOR: build_site_prefill_source(originals[CONNECTOR])}
    if {k: hashlib.sha256(s.encode()).hexdigest() for k, s in result.items()} != PREFILL_CANDIDATE:
        raise ValueError("Prefill observations differ from the reviewed candidates")
    return result


def _pilot_slice_trace(manager, chunk, peer, session, src_pages, dst_pages, ptrs, dst_rank, dst_tp, dst_size, dst_layers):
    try:
        import hashlib
        import json
        import operator
        import os
        from threading import Lock

        args = manager.kv_args
        gate = _pilot_site_pages.get((os.getpid(), "rank-" + str(manager.attn_tp_rank)))
        if gate is None or gate[0][0] != 1 or not chunk.is_last_chunk or chunk.index_slice.start != 0:
            return
        p, d, rank = manager.attn_tp_size, dst_tp, manager.attn_tp_rank
        heads, page = args.total_kv_head_num, args.page_size
        registered = None
        if p < d:
            registration = manager.decode_kv_args_table[session]
            if (peer.mooncake_session_id != session or manager.transfer_infos[chunk.room].get(session) is not peer
                    or (registration.mooncake_session_id, registration.endpoint, registration.dst_port) != (session, peer.endpoint, peer.dst_port)
                    or (registration.dst_tp_rank, registration.dst_attn_tp_size, registration.dst_kv_item_len) != (dst_rank, d, dst_size)
                    or list(registration.dst_kv_ptrs) != list(ptrs) or list(registration.dst_kv_layer_ids) != list(dst_layers or [])):
                return
            registered = (session, peer, registration)
        if (peer.is_dummy or peer.room != chunk.room or not 1 <= rank + 1 <= p <= 8 or not 0 <= dst_rank < d <= 8
                or d == p or manager.pp_size != 1 or args.engine_rank != rank or args.state_types or args.num_draft_entries
                or not 1 <= page <= 65536 or not 1 <= len(src_pages) == len(dst_pages) <= 2048
                or len(src_pages) * page > 65536 or chunk.index_slice.stop != len(src_pages)
                or chunk.index_slice.step not in (None, 1)):
            return
        first, target = (list(map(operator.index, seq)) for seq in (src_pages, dst_pages))
        if (first != list(chunk.prefill_kv_indices) or target != list(peer.dst_kv_indices)
                or min(first + target) < 0 or len(set(first)) != len(first) or len(set(target)) != len(target)):
            return
        source, dest = (list(map(operator.index, seq)) for seq in (args.kv_data_ptrs, ptrs))
        sizes = list(map(operator.index, args.kv_item_lens))
        n = len(sizes)
        if (not 2 <= n == len(source) == len(dest) <= 4096 // len(first) or n % 2 or len(set(sizes)) != 1
                or len(set(source)) != n or len(set(dest)) != n or min(source + dest) <= 0
                or list(getattr(args, "kv_layer_ids", []) or []) != list(dst_layers or [])
                or sizes[0] <= 0 or sizes[0] * len(first) * n > 64 * 1024**2):
            return
        a, b, replicas = head_slice_geometry(heads, p, d)
        target_start = dst_rank // replicas * b
        source_start = rank // max(1, p // heads) * a
        if p < d and (dst_rank // (d // p) != rank or heads < p and args.kv_head_num != a):
            return
        start, end = max(source_start, target_start), min(source_start + a, target_start + b)
        size, rem = divmod(sizes[0], page * a)
        if end <= start or rem or size <= 0 or dst_size != page * b * size:
            return
        def location(pages, bases, lengths):
            data = [pages, None, bases, lengths, [], []]
            return hashlib.sha256(json.dumps(data, separators=(",", ":")).encode()).hexdigest()
        info = {"target": dst_rank, "target_tp": d, "heads": heads, "head_start": start, "head_end": end,
                "pages": len(first), "page_size": page, "buffers": n, "head_bytes": size,
                "source_location_sha256": location(first, source, sizes),
                "destination_location_sha256": location(target, dest, [dst_size] * n)}
        return (info, dict(zip(source, dest, strict=True)), first, target, a, b, source_start, registered, {}, Lock())
    except Exception:
        return


def _pilot_slice_layer(trace, sp, dp, sources, targets, lengths, status):
    if trace is None:
        return
    info, pairs, first, target, a, b, source_start, _, seen, lock = trace
    try:
        unit, page = info["head_bytes"], info["page_size"]
        begin, end = info["head_start"], info["head_end"]
        src_offset = (begin - source_start) * unit
        target_head = info["target"] // max(1, info["target_tp"] // info["heads"]) * b
        dst_offset = (begin - target_head) * unit
        length = (end - begin) * unit
        valid = (type(status) is int and status == 0 and pairs.get(sp) == dp
                 and len(sources) == len(targets) == len(lengths) == len(first) * page
                 and all(sources[i] == sp + (first[i // page] * page + i % page) * a * unit + src_offset
                         and targets[i] == dp + (target[i // page] * page + i % page) * b * unit + dst_offset
                         and lengths[i] == length for i in range(len(lengths))))
        with lock:
            seen[sp] = sum(lengths) if valid and sp not in seen else 0
    except Exception:
        with lock:
            seen[sp] = 0


def _pilot_slice_done(manager, chunk, trace):
    if trace is None:
        return
    try:
        info, pairs, _, _, _, _, _, registered, seen, lock = trace
        if registered:
            session, peer, registration = registered
            if (manager.transfer_infos[chunk.room].get(session) is not peer or manager.decode_kv_args_table.get(session) is not registration
                    or list(registration.dst_kv_ptrs) != list(pairs.values())):
                return
        with lock:
            if seen.keys() == pairs.keys() and all(seen.values()):
                _pilot_worker_event(manager, chunk, "slice_complete", transfer={**info, "completed_bytes": sum(seen.values())})
    except Exception:
        return


def _pilot_aux_target(manager, req):
    try:
        session = req.mooncake_session_id
        peer = manager.decode_kv_args_table[session]
        if (not req.is_dummy and manager.transfer_infos[req.room].get(session) is req
                and (peer.mooncake_session_id, peer.endpoint, peer.dst_port) == (session, req.endpoint, req.dst_port)
                and manager.attn_tp_size < peer.dst_attn_tp_size <= 8 and 0 <= peer.dst_tp_rank < peer.dst_attn_tp_size):
            return {"target_rank": peer.dst_tp_rank, "target_tp": peer.dst_attn_tp_size}
    except Exception:
        pass
    return {}


def _pilot_slice_payloads(manager, pool, req, args, pages, layers):
    try:
        import base64
        import hashlib
        import json

        import torch

        if (args.state_types or args.num_draft_entries or pool is not getattr(pool, "full_kv_pool", pool)
                or not 1 <= len(pages) <= 2048 or any(type(i) is not int or i < 0 for i in pages)):
            return {}
        rank, p, heads = manager.attn_tp_rank, manager.attn_tp_size, args.total_kv_head_num
        buffers = [*pool.k_buffer, *pool.v_buffer]
        if (not 1 <= p < 8 or not 0 <= rank < p or not 1 <= heads <= 65536 or heads % p and p % heads
                or len(buffers) != 2 * layers or len(buffers) * len(pages) > 4096):
            return {}
        local = max(1, heads // p)
        if heads < p and args.kv_head_num != local:
            return {}
        registrations = {}
        sizes = set()
        active = manager.transfer_infos[req.bootstrap_room]
        if not 1 <= len(active) <= 8:
            return {}
        for session, peer in active.items():
            entry = manager.decode_kv_args_table[session]
            if (peer.is_dummy or peer.room != req.bootstrap_room or peer.required_dst_info_num != len(active)
                    or peer.mooncake_session_id != session or (entry.mooncake_session_id, entry.endpoint, entry.dst_port) != (session, peer.endpoint, peer.dst_port)
                    or type(entry.dst_tp_rank) is not int or entry.dst_tp_rank in registrations or type(entry.dst_attn_tp_size) is not int):
                return {}
            registrations[entry.dst_tp_rank] = entry
            sizes.add(entry.dst_attn_tp_size)
        if len(sizes) != 1:
            return {}
        d, = sizes
        geometry = head_slice_geometry(heads, p, d)
        if not geometry or d <= p or len(active) != d // p:
            return {}
        _, target_heads, replicas = geometry
        peers = range(rank * (d // p), (rank + 1) * (d // p))
        if set(registrations) != set(peers):
            return {}
        offsets = {dst: dst // replicas * target_heads - rank // max(1, p // heads) * local for dst in peers}
        digests = {offset: hashlib.sha256() for offset in set(offsets.values())}
        page = args.page_size
        if type(page) is not int or page not in (1, 2, 4):
            return {}
        tokens = len(req.origin_input_ids) if page > 1 else len(pages)
        if not (len(pages) - 1) * page < tokens <= len(pages) * page:
            return {}
        logical = {offset: hashlib.sha256() for offset in digests} if page > 1 else {}
        layout = []
        item = args.kv_item_lens[0]
        layout_matches = (len(args.kv_item_lens) == len(buffers)
                          and all(size == item for size in args.kv_item_lens)
                          and all(entry.dst_kv_item_len * local == item * target_heads and len(entry.dst_kv_ptrs) == len(buffers)
                                  and list(entry.dst_kv_layer_ids) == list(args.kv_layer_ids or []) for entry in registrations.values()))
        for i, tensor in enumerate(buffers):
            if (tensor.ndim != 3 or tensor.shape[1] != local or tensor.data_ptr() != args.kv_data_ptrs[i]
                    or not tensor.is_contiguous() or tensor[0].nbytes * args.page_size != args.kv_item_lens[i]):
                return {}
            if layout_matches and str(tensor.dtype) == "torch.bfloat16" and int(tensor.shape[2]) * local * 2 * page == item:
                layer_id = args.kv_layer_ids[i] if args.kv_layer_ids else None
                layout.append(["k" if i < layers else "v", i % layers, layer_id, "torch.bfloat16",
                               [target_heads, int(tensor.shape[2])], page, len(pages), item // local * target_heads])
            for position, index in enumerate(pages):
                block = tensor[index * args.page_size:(index + 1) * args.page_size].detach().view(torch.uint8).cpu().numpy()
                if block.nbytes != args.kv_item_lens[i] or block.nbytes % (args.page_size * local):
                    return {}
                raw = memoryview(block).cast("B")
                stride = block.nbytes // args.page_size
                head_bytes = stride // local
                size = target_heads * head_bytes
                for offset, measurement in digests.items():
                    start = offset * head_bytes
                    part = hashlib.sha256()
                    for token in range(page):
                        begin = token * stride + start
                        part.update(raw[begin:begin + size])
                        if logical and token + 1 == min(page, tokens - position * page):
                            logical[offset].update(part.digest())
                    measurement.update(part.digest())
        details = {}
        if logical:
            details.update(input_tokens=tokens, request_payloads=base64.b64encode(
                b"".join(logical[offsets[dst]].digest() for dst in peers)).decode("ascii"))
        if len(layout) == len(buffers) and len({tuple(row[4]) for row in layout}) == 1:
            data = json.dumps(layout, separators=(",", ":"), allow_nan=False).encode()
            details["target_layout_sha256"] = hashlib.sha256(data).hexdigest()
        return {"target_tp": d, "payloads": {str(dst): digests[offset].hexdigest() for dst, offset in offsets.items()}, **details}
    except Exception:
        return {}


def _single_slice_sources(originals):
    result = build_site_prefill_sources(originals)
    def replace(source, before, after):
        if source.count(before) != 1:
            raise ValueError("Unsupported SGLang head-sliced transfer")
        return source.replace(before, after)
    connector = result[CONNECTOR]
    anchor = '                                target_rank_registration_info.dst_kv_layer_ids,\n                            )\n                        if ret != 0:'
    connector = replace(connector, anchor, anchor.replace('                            )', '                                pilot_scope=(kv_chunk, req),\n                            )'))
    start = connector.index("    def send_kvcache_slice(")
    end = connector.index("\n    def ", start + 5)
    original = connector[start:end]
    method = replace(original, "        dst_layer_ids: Optional[List[int]] = None,\n", "        dst_layer_ids: Optional[List[int]] = None,\n        pilot_scope=None,\n")
    anchor = "        futures = []\n"
    method = replace(method, anchor, "        trace = (_pilot_slice_trace(self, *pilot_scope, mooncake_session_id, prefill_kv_indices, dst_kv_indices, dst_kv_ptrs,\n"
                     "                                    dst_tp_rank, dst_attn_tp_size, dst_kv_item_len, dst_layer_ids) if pilot_scope else None)\n" + anchor)
    anchor = "            return self.engine.batch_transfer_sync(\n                mooncake_session_id, src_addr_list, dst_addr_list, length_list\n            )"
    method = replace(method, anchor, anchor.replace("return self", "status = self") + "\n            _pilot_slice_layer(trace, src_layer_ptr, dst_layer_ptr, src_addr_list, dst_addr_list, length_list, status)\n            return status")
    anchor = "\n        return 0\n"
    method = replace(method, anchor, "\n        if trace is not None:\n            _pilot_slice_done(self, pilot_scope[0], trace)\n        return 0\n")
    connector = connector[:start] + method + connector[end:]
    anchor = "aux_index=req.dst_aux_index, payload_bytes=len(data), payload_sha256=hashlib.sha256(data).hexdigest())"
    connector = replace(connector, anchor, anchor[:-1] + ", **_pilot_aux_target(manager, req))")
    result[CONNECTOR] = connector + "\n\n" + "\n\n".join(inspect.getsource(fn) for fn in (head_slice_geometry, _pilot_slice_trace, _pilot_slice_layer, _pilot_slice_done, _pilot_aux_target))
    anchor = 'rid=req.rid, summary=summary, location_sha256=location, **ranges)'
    result[SCHEDULER] = replace(result[SCHEDULER], anchor, 'rid=req.rid, summary=summary, location_sha256=location, **ranges,\n'
                                '                                     **({"head_slices": slices} if not cached and not boundaries and (slices := _pilot_slice_payloads(manager, queue.token_to_kv_pool, req, args, pages, scheduler.model_config.num_hidden_layers)) else {}))') + "\n\n" + inspect.getsource(head_slice_geometry) + "\n\n" + inspect.getsource(_pilot_slice_payloads)
    for name in (CONNECTOR, SCHEDULER):
        compile(result[name], name, "exec")
    if {k: hashlib.sha256(v.encode()).hexdigest() for k, v in result.items()} != PAGED_SLICE_SOURCES:
        raise ValueError("SGLang head-slice observation differs from its reviewed sources")
    return result


def _pilot_ranked_aux_target(manager, req):
    try:
        session = req.mooncake_session_id
        entry = manager.decode_kv_args_table[session]
        rank = manager.attn_tp_rank
        if (manager.attn_tp_size == 4 and 0 <= rank < 4 and rank == manager.kv_args.engine_rank
                and not req.is_dummy and req.required_dst_info_num == 1
                and list(manager.transfer_infos[req.room]) == [session] and manager.transfer_infos[req.room][session] is req
                and (entry.mooncake_session_id, entry.endpoint, entry.dst_port) == (session, req.endpoint, req.dst_port)
                and entry.dst_attn_tp_size == 2 and entry.dst_tp_rank == rank // 2):
            return {"source_rank": rank, "target_rank": entry.dst_tp_rank, "target_tp": 2}
    except Exception:
        pass
    return {}


def _pilot_ranked_slice_payloads(manager, pool, req, args, layers, summary):
    try:
        rank, heads = manager.attn_tp_rank, args.total_kv_head_num
        target = rank // 2
        active = manager.transfer_infos[req.bootstrap_room]
        if (not 4 <= heads <= 65536 or heads % 4 or len(active) != 1 or args.page_size != 1
                or args.state_types or args.num_draft_entries or pool is not getattr(pool, "full_kv_pool", pool)):
            return {}
        session, peer = next(iter(active.items()))
        if (peer.room != req.bootstrap_room or peer.mooncake_session_id != session
                or _pilot_ranked_aux_target(manager, peer) != {"source_rank": rank, "target_rank": target, "target_tp": 2}):
            return {}
        entry = manager.decode_kv_args_table[session]
        width = heads // 4
        buffers = [*pool.k_buffer, *pool.v_buffer]
        if (len(buffers) != 2 * layers or not buffers or args.kv_head_num != width
                or len(set(args.kv_item_lens)) != 1 or entry.dst_kv_item_len != 2 * args.kv_item_lens[0]
                or len(entry.dst_kv_ptrs) != len(buffers) or list(entry.dst_kv_layer_ids) != list(args.kv_layer_ids or [])
                or any(t.ndim != 3 or str(t.dtype) != "torch.bfloat16" or t.shape[1] != width
                       or int(t.shape[2]) * width * 2 != args.kv_item_lens[0] for t in buffers)):
            return {}
        return {"target_tp": 2, "payloads": {str(target): summary["payload_sha256"]},
                "target_layout_sha256": summary["layout_sha256"]}
    except Exception:
        return {}


def _pilot_slice_interval(manager, chunk, peer, session, target_tp):
    import hashlib
    import json
    import operator

    interval = chunk.index_slice
    pages = peer.dst_kv_indices
    if (manager.kv_args.page_size not in (1, 2, 4) or not 1 <= manager.attn_tp_size < target_tp <= 8
            or not head_slice_geometry(manager.kv_args.total_kv_head_num, manager.attn_tp_size, target_tp)
            or not 1 <= len(pages) <= 2048
            or type(interval.start) is not int or type(interval.stop) is not int
            or not 0 <= interval.start < interval.stop <= len(pages) or interval.step not in (None, 1)
            or chunk.is_last_chunk != (interval.stop == len(pages))
            or type(session) is not str or not 0 < len(session) <= 256):
        raise ValueError("Unsupported segmented head-slice interval")
    pages = list(map(operator.index, pages))
    if min(pages) < 0 or len(set(pages)) != len(pages):
        raise ValueError("Invalid segmented destination pages")
    identity = json.dumps([session, peer.endpoint, peer.dst_port], separators=(",", ":")).encode()
    return pages, hashlib.sha256(identity).hexdigest()


def build_slice_sources(originals):
    result = _single_slice_sources(originals)
    source = inspect.getsource(_pilot_slice_trace)
    changes = {
        " or not chunk.is_last_chunk or chunk.index_slice.start != 0:": ":",
        "        registered = None": (
            "        segmented = not chunk.is_last_chunk or chunk.index_slice.start != 0\n"
            "        if segmented:\n"
            "            all_targets, peer_digest = _pilot_slice_interval(manager, chunk, peer, session, d)\n"
            "        registered = None"),
        "chunk.index_slice.stop != len(src_pages)": "chunk.index_slice.stop - chunk.index_slice.start != len(src_pages)",
        "target != list(peer.dst_kv_indices)": "target != list(peer.dst_kv_indices[chunk.index_slice] if segmented else peer.dst_kv_indices)",
        'location(target, dest, [dst_size] * n)}': (
            'location(all_targets if segmented else target, dest, [dst_size] * n)}\n'
            '        if segmented:\n'
            '            info["peer_session_sha256"] = peer_digest'),
    }
    for before, after in changes.items():
        if source.count(before) != 1:
            raise ValueError("Unsupported SGLang segmented head-slice hook")
        source = source.replace(before, after)
    result[CONNECTOR] = result[CONNECTOR].replace(inspect.getsource(_pilot_slice_trace), source) + "\n\n" + inspect.getsource(_pilot_slice_interval)
    result[SCHEDULER] = result[SCHEDULER].replace("if not cached and not boundaries and (slices :=", "if not cached and (slices :=")
    for path in (CONNECTOR, SCHEDULER):
        compile(result[path], path, "exec")
        if hashlib.sha256(result[path].encode()).hexdigest() != SLICE_SOURCES[path]:
            raise ValueError("Segmented Prefill observation differs from its reviewed source")
    return result


def build_ranked_slice_sources(originals):
    result = _single_slice_sources(originals)
    connector = result[CONNECTOR]
    connector = connector.replace("        if p < d:\n            registration =",
                                  "        if not (p == 4 and d == 2 and heads % 4 == 0 and page == 1\n"
                                  "                and dst_rank == rank // 2 and _pilot_ranked_aux_target(manager, peer)):\n"
                                  "            return\n        if p > d:\n            registration =")
    connector = connector.replace("                struct.pack(\">I\", len(data)),\n                data,",
                                  "                struct.pack(\">I\", len(data)),\n                data,\n"
                                  "                struct.pack(\">BB\", 1, self.attn_tp_rank),")
    connector = connector.replace("**_pilot_aux_target(manager, req)", "**_pilot_ranked_aux_target(manager, req)")
    result[CONNECTOR] = connector.replace(inspect.getsource(_pilot_aux_target), inspect.getsource(_pilot_ranked_aux_target))
    scheduler = result[SCHEDULER].replace("_pilot_slice_payloads(manager, queue.token_to_kv_pool, req, args, pages, scheduler.model_config.num_hidden_layers)",
                                          "_pilot_ranked_slice_payloads(manager, queue.token_to_kv_pool, req, args, scheduler.model_config.num_hidden_layers, summary)")
    result[SCHEDULER] = scheduler.replace(inspect.getsource(_pilot_slice_payloads),
                                          inspect.getsource(_pilot_ranked_aux_target) + "\n\n" + inspect.getsource(_pilot_ranked_slice_payloads))
    for path in (CONNECTOR, SCHEDULER):
        compile(result[path], path, "exec")
        if hashlib.sha256(result[path].encode()).hexdigest() != RANKED_SLICE_SOURCES[path]:
            raise ValueError("Ranked Prefill observation differs from its reviewed source")
    return result


def _sequence_contiguous(events):
    seq = sorted(e["seq"] for e in events)
    continuous = bool(seq) and all(right == left + 1 for left, right in zip(seq[:-1], seq[1:], strict=True))
    return continuous


def _return_code(event):
    code = event["return_code"]
    if code is not None and type(code) is not int:
        raise ValueError("Invalid synchronous Mooncake return code")
    return code


def _batch(event):
    code = _return_code(event)
    size, blocks = event["submitted_bytes"], event["block_count"]
    if type(size) is not int or size < 0 or type(blocks) is not int or blocks < 1:
        raise ValueError("Invalid Mooncake block lengths")
    return {"block_count": blocks, "submitted_bytes": size, "return_code": code,
            "acknowledged_bytes": size if code == 0 else None}


def _state_slot(event):
    name, index = event.get("state_type"), event.get("state_index")
    if name not in ("mamba", "swa", "dsa", "swa_ring", "c128_state", "minimax_index_k", "unknown") or (
            type(index) is not int or index < 0):
        raise ValueError("Invalid Prefill state slot")
    return {"state_type": name, "state_index": index}


def _component_event(event):
    kind = event["kind"]
    if kind in {"state_begin", "aux_begin", "state_exception", "aux_exception", "aux_tcp"}:
        return {"kind": kind}
    if kind in {"state_return", "aux_return"}:
        return {"kind": kind, "return_code": _return_code(event)}
    if kind == "aux_tcp_send":
        values = {key: event.get(key) for key in ("room", "rank", "buffer_index", "buffer_count", "aux_index", "payload_bytes")}
        if (any(type(v) is not int for v in values.values()) or values["room"] <= 0 or not 0 <= values["rank"] < 8
                or not 0 <= values["buffer_index"] < values["buffer_count"] <= 128 or not 0 <= values["aux_index"] < 2**31
                or not 0 < values["payload_bytes"] <= 16 * 1024**2 or type(event.get("payload_sha256")) is not str
                or not re.fullmatch("[a-f0-9]{64}", event["payload_sha256"])):
            raise ValueError("Invalid observed TCP auxiliary send")
        return {"kind": kind, **values, "payload_sha256": event["payload_sha256"]}
    if kind == "state_skipped":
        if type(event["skip_state"]) is not bool:
            raise ValueError("Invalid Prefill skip flag")
        return {"kind": kind, "skip_state": event["skip_state"]}
    if kind == "state_slot":
        if type(event["has_indices"]) is not bool:
            raise ValueError("Invalid Prefill state indices flag")
        return {"kind": kind, **_state_slot(event), "has_indices": event["has_indices"]}
    if kind == "state_layout":
        types = event.get("types")
        if (not isinstance(types, list) or len(types) > 16 or any(t not in (
                "mamba", "swa", "dsa", "swa_ring", "c128_state", "minimax_index_k", "unknown") for t in types)):
            raise ValueError("Invalid engine state layout")
        return {"kind": kind, "types": types}
    if kind == "state_mapping":
        n, m, size = (event.get(k) for k in ("source_count", "destination_count", "expected_bytes"))
        if (type(n) is not int or type(m) is not int or min(n, m) < 0 or type(event.get("complete")) is not bool
                or (not (type(size) is int and size > 0 and 0 < n == m <= 4096) if event["complete"] else size is not None)):
            raise ValueError("Invalid engine Mamba tensor mapping")
        return {"kind": kind, **_state_slot(event), "source_count": n, "destination_count": m,
                "complete": event["complete"], "expected_bytes": size,
                **_location_digests(event, ("source_state_sha256", "destination_state_sha256"))}
    if kind in {"state_batch", "aux_batch"}:
        return {"kind": kind, **(_state_slot(event) if kind == "state_batch" else {}), **_batch(event)}
    raise ValueError("Unrecognized Prefill connector event")


def _observed_sync_states(events):
    events = [e for e in events if e["kind"] not in ("state_layout", "state_mapping")]
    if (len(events) < 4 or len(events) % 2 or events[0]["kind"] != "state_begin"
            or events[-1] != {"kind": "state_return", "return_code": 0}):
        return False
    for index, (slot, batch) in enumerate(zip(events[1:-1:2], events[2:-1:2], strict=True)):
        if (slot["kind"] != "state_slot" or slot["state_type"] == "unknown" or not slot["has_indices"]
                or batch["kind"] != "state_batch" or slot["state_type"] != batch["state_type"]
                or slot["state_index"] != index or batch["state_index"] != index
                or batch["return_code"] != 0 or batch["acknowledged_bytes"] <= 0):
            return False
    return True


def _covered_state_types(events, required):
    if not events or required is None or events[0]["kind"] != "state_layout":
        return False
    types = events[0]["types"]
    if set(types) != required:
        return False
    if not types:
        return len(events) == 2 and events[1]["kind"] == "state_skipped"
    if (any(t != "mamba" for t in types) or len(events) != 3 + 3 * len(types)
            or events[1]["kind"] != "state_begin" or events[-1] != {"kind": "state_return", "return_code": 0}):
        return False
    for i, state_type in enumerate(types):
        slot, mapping, batch = events[2 + 3 * i:5 + 3 * i]
        if ([e["kind"] for e in (slot, mapping, batch)] != ["state_slot", "state_mapping", "state_batch"]
                or any(e["state_index"] != i or e["state_type"] != state_type for e in (slot, mapping, batch))
                or not slot["has_indices"] or not mapping["complete"] or batch["return_code"] != 0
                or mapping["source_count"] != batch["block_count"] or mapping["expected_bytes"] != batch["acknowledged_bytes"]):
            return False
    return True


def _tcp_sends(events, room, rank):
    if (len(events) < 4 or [e["kind"] for e in events[:2]] != ["aux_begin", "aux_tcp"]
            or events[-1] != {"kind": "aux_return", "return_code": 0}):
        return []
    sends = events[2:-1]
    if any(e["kind"] != "aux_tcp_send" or e["room"] != room or e["rank"] != rank or e["buffer_index"] != i
           or e["buffer_count"] != len(sends) or e["aux_index"] != sends[0]["aux_index"] for i, e in enumerate(sends)):
        return []
    return [{k: v for k, v in e.items() if k != "kind"} for e in sends]


def _location_digests(event, names):
    values = {key: event[key] for key in names if key in event}
    if any(not isinstance(value, str) or not re.fullmatch("[a-f0-9]{64}", value) for value in values.values()):
        raise ValueError("Invalid registered buffer location digest")
    return values


def _chunks(events, room):
    chunks = {}
    for event in sorted(events, key=lambda e: e["seq"]):
        if event["room"] != room or event["kind"] in ("request_binding", "expected_content"):
            continue
        start, stop, step = event["start"], event["stop"], event["step"]
        if (any(value is not None and type(value) is not int for value in (start, stop, step))
                or type(event["final"]) is not bool):
            raise ValueError("Invalid Prefill page slice or terminal flag")
        key = (start, stop, step, event["final"])
        row = chunks.setdefault(key, {"start": start, "stop": stop, "step": step, "final": event["final"],
                                     "events": [], "batches": [], "direct_return_codes": [], "terminal_transfers": []})
        kind = event["kind"]
        if not isinstance(kind, str):
            raise ValueError("Invalid Prefill event kind")
        if kind.startswith(("state_", "aux_")):
            if not event["final"]:
                raise ValueError("Terminal Prefill transfers require a final chunk")
            row["terminal_transfers"].append(_component_event(event))
            continue
        row["events"].append(kind)
        if kind == "schedule":
            if type(event["should_skip"]) is not bool:
                raise ValueError("Invalid Prefill sender decision")
            row["sender_skipped"] = event["should_skip"]
        elif kind == "peer":
            if type(event["dummy"]) is not bool:
                raise ValueError("Invalid Prefill peer decision")
            row["dummy_peer"] = event["dummy"]
        elif kind == "skipped_kv":
            if type(event["skip_kv"]) is not bool or type(event["empty"]) is not bool:
                raise ValueError("Invalid Prefill skip observation")
            row.update(skip_kv=event["skip_kv"], empty=event["empty"])
        elif kind == "direct_return":
            row["direct_return_codes"].append(_return_code(event))
        elif kind == "batch_return":
            row["batches"].append(_batch(event))
            row.update(_location_digests(event, ("source_location_sha256", "destination_location_sha256",
                                                 "source_state_sha256", "destination_state_sha256", "peer_session_sha256")))
            if "registered_kv_mapping" in event:
                if type(event["registered_kv_mapping"]) is not bool:
                    raise ValueError("Invalid KV mapping observation")
                row["registered_kv_mapping"] = event["registered_kv_mapping"]
        elif kind not in {"dead_peer", "room_failed", "queue_failed", "no_peer", "unregistered_peer", "slice_complete",
                          "short_destination", "custom_pool", "staging", "slice", "direct_exception"}:
            raise ValueError("Unrecognized Prefill connector event")
    return list(chunks.values())


def read_prefill_packet(receiver):
    """Receive a connector diagnostic with its Linux kernel sender identity."""
    return read_engine_packet(receiver, sequenced=False)


def _transfer_source(events, room, row, required):
    chunks = row["chunks"]
    if not 1 <= len(chunks) <= 32 or not row["complete_direct_kv"] or not row["reviewed_state_slots_covered"]:
        return None
    chunk = chunks[-1]
    selected = sorted((e for e in events if e["room"] == room), key=lambda e: e["seq"])
    bindings = [e for e in selected if e["kind"] == "request_binding"]
    samples = [e for e in selected if e["kind"] == "expected_content"]
    final_schedule = next(e for e in selected if e["kind"] == "schedule" and e["final"])
    final_return = next(e["seq"] for e in selected if e["kind"] == "direct_return" and e["final"])
    if (len(bindings) != 1 or bindings[0] != selected[0] or len(samples) != 1
            or not bindings[0]["seq"] < samples[0]["seq"] < final_schedule["seq"]
            or any(e["seq"] >= samples[0]["seq"] for e in selected if e["kind"] == "schedule" and not e["final"])
            or any(e["seq"] < final_return for e in selected if e["kind"].startswith(("state_", "aux_")))):
        return None
    binding, expected = bindings[0], samples[0]
    summary = expected.get("summary")
    if (binding.get("fake") is not False or not isinstance(binding.get("rid"), str) or not 0 < len(binding["rid"]) <= 128
            or binding["rid"] != expected.get("rid") or not valid_content(summary)
            or chunk["stop"] != summary["pages"] or not chunk.get("destination_location_sha256")
            or any(not part.get("source_location_sha256") or part.get("destination_location_sha256") != chunk["destination_location_sha256"]
                   or part["batches"][0]["acknowledged_bytes"] * summary["pages"] != summary["kv_bytes"] * (part["stop"] - part["start"])
                   for part in chunks)):
        return None
    if len(chunks) == 1:
        if chunk["source_location_sha256"] != expected.get("location_sha256") or "chunk_locations_sha256" in expected:
            return None
    elif (not chunk.get("peer_session_sha256") or any(part.get("peer_session_sha256") != chunk["peer_session_sha256"] for part in chunks)
          or hashlib.sha256(b"".join(bytes.fromhex(part["source_location_sha256"]) for part in chunks)).hexdigest()
          != expected.get("chunk_locations_sha256")):
        return None
    states = [e for e in chunk["terminal_transfers"] if e["kind"].startswith("state_")]
    if required == {"mamba"}:
        if states[0]["types"] != ["mamba"]:
            return None
        mapping = next(e for e in states if e["kind"] == "state_mapping")
        if (mapping["source_count"] != summary["state_buffers"] or mapping["expected_bytes"] != summary["state_bytes"]
                or any(not mapping.get(key) or mapping[key] != chunk.get(key) for key in ("source_state_sha256", "destination_state_sha256"))):
            return None
    elif required != set() or summary["state_buffers"]:
        return None
    proof = {"transfer_source": summary, "destination_location_sha256": chunk["destination_location_sha256"]}
    if "reused_prefix" in expected:
        if required or not valid_reuse(expected["reused_prefix"], summary):
            return None
        proof["reused_prefix"] = expected["reused_prefix"]
    if len(chunks) > 1:
        proof["chunk_count"] = len(chunks)
    return proof


def supports_segment_receipt(pins, edge):
    return ("segments" not in edge or pins == SLICE_SOURCES
            or pins in (ALIGNED_SEGMENT_SOURCES, TOKEN_SEGMENT_SOURCES) and edge["heads"] % edge["target_tp"] == 0
            and (pins == ALIGNED_SEGMENT_SOURCES or edge["page_size"] == 1))


def valid_head_transfer(item, rank, p, *, ranked=False):
    if isinstance(item, dict) and {"segments", "chunk_locations_sha256"} & item.keys():
        from .pd_slice_segments import valid_segment_manifest

        base = {k: v for k, v in item.items() if k not in {"segments", "chunk_locations_sha256"}}
        return not ranked and valid_head_transfer(base, rank, p) and valid_segment_manifest(item, p)
    fields = {"target", "target_tp", "heads", "head_start", "head_end", "pages", "page_size", "buffers", "head_bytes",
              "completed_bytes", "source_location_sha256", "destination_location_sha256"}
    proof = {"payload_sha256", "target_layout_sha256", "aux_sends", "input_tokens", "request_payload_sha256"}
    if (type(item) is not dict or set(item) - proof != fields or not 1 <= p <= 8 or not 0 <= rank < p
            or any(type(v) is not str or not re.fullmatch("[a-f0-9]{64}", v) for k,v in item.items() if k.endswith("sha256"))
            or any(type(v) is not int for k,v in item.items() if not k.endswith("sha256") and k != "aux_sends")):
        return False
    d, heads, target = item["target_tp"], item["heads"], item["target"]
    geometry = head_slice_geometry(heads, p, d)
    if (not geometry or not 0 <= target < d or ranked and ((p, d) != (4, 2) or target != rank // 2 or heads % 4 or item["page_size"] != 1)
            or {"payload_sha256", "aux_sends"} & item.keys() and p > d and not ranked
            or "target_layout_sha256" in item and (p >= d and not ranked or item["page_size"] not in (1, 2, 4) or "payload_sha256" not in item)):
        return False
    source_heads, target_heads, replicas = geometry
    target_start = target // replicas * target_heads
    source_start = rank // max(1, p // heads) * source_heads
    if p < d and target // (d // p) != rank:
        return False
    start, end = max(source_start, target_start), min(source_start + source_heads, target_start + target_heads)
    pages, page, buffers, unit = (item[k] for k in ("pages", "page_size", "buffers", "head_bytes"))
    if "input_tokens" in item or "request_payload_sha256" in item:
        if (page not in (2, 4) or "request_payload_sha256" not in item or "payload_sha256" not in item or p > d
                or not (pages - 1) * page < item.get("input_tokens", 0) <= pages * page
                or item["input_tokens"] == pages * page and item["request_payload_sha256"] != item["payload_sha256"]):
            return False
    elif page > 1 and "target_layout_sha256" in item:
        return False
    return (end > start and (item["head_start"], item["head_end"]) == (start, end) and 1 <= pages <= 2048
            and 1 <= page <= 65536 // pages and 2 <= buffers <= 4096 // pages and buffers % 2 == 0
            and unit > 0 and 0 < pages * page * buffers * unit * (end - start) == item["completed_bytes"] <= 64 * 1024**2)


def request_slice_hashes(payloads, rank, width):
    target_width = payloads["target_tp"]
    if type(target_width) is not int or not width < target_width <= 8 or target_width % width:
        return {}
    fanout = target_width // width
    targets = range(rank * fanout, (rank + 1) * fanout)
    encoded = payloads["request_payloads"]
    if (type(encoded) is not str or len(encoded) != 4 * ((32 * fanout + 2) // 3)
            or set(payloads["payloads"]) != {str(target) for target in targets}):
        return {}
    try:
        hashes = base64.b64decode(encoded, validate=True)
    except ValueError:
        return {}
    if len(hashes) != 32 * fanout:
        return {}
    return {target: hashes[32 * i:32 * (i + 1)].hex() for i, target in enumerate(targets)}


def _completed_slices(events, room, rank, p, required, *, ranked=False, segmented=False):
    selected = sorted((e for e in events if e["room"] == room), key=lambda e: e["seq"])
    if required != set() or not _sequence_contiguous(events):
        return []
    bindings = [e for e in selected if e["kind"] == "request_binding"]
    samples = [e for e in selected if e["kind"] == "expected_content"]
    schedules = [e for e in selected if e["kind"] == "schedule"]
    if segmented and not ranked and len(schedules) > 1 and len(bindings) == len(samples) == 1:
        from .pd_slice_segments import completed_segments

        return completed_segments(selected, schedules, bindings[0], samples[0], room, rank, p)
    if len(bindings) != 1 or len(samples) != 1 or len(schedules) != 1:
        return []
    sample, schedule = samples[0], schedules[0]
    summary = sample.get("summary")
    if (bindings[0] != selected[0] or sample["rid"] != bindings[0]["rid"] or not sample["seq"] < schedule["seq"]
            or not valid_content(summary) or summary["state_buffers"] or "reused_prefix" in sample
            or not schedule["final"] or schedule["start"] != 0 or schedule["stop"] != summary["pages"]
            or schedule["step"] not in (None, 1) or schedule["should_skip"]):
        return []
    complete_window = all(e["kind"] in {"request_binding", "expected_content", "schedule", "peer", "slice", "slice_complete",
                                        "state_layout", "state_skipped", "aux_begin", "aux_tcp", "aux_tcp_send", "aux_return"}
                          for e in selected)
    if ranked:
        kinds = [e["kind"] for e in selected]
        if (kinds[:10] != ["request_binding", "expected_content", "schedule", "peer", "slice", "slice_complete",
                           "state_layout", "state_skipped", "aux_begin", "aux_tcp"]
                or not kinds[10:-1] or set(kinds[10:-1]) != {"aux_tcp_send"} or kinds[-1] != "aux_return"):
            return []
    evidence = []
    for i, event in enumerate(selected):
        if event["kind"] != "slice_complete":
            continue
        edge = event.get("transfer")
        if (not valid_head_transfer(edge, rank, p, ranked=ranked) or {"payload_sha256", "target_layout_sha256", "aux_sends", "input_tokens", "request_payload_sha256"} & edge.keys()
                or [e["kind"] for e in selected[max(0,i-2):i]] != ["peer", "slice"] or selected[i-2]["dummy"]
                or any(event[k] != schedule[k] for k in ("final", "start", "stop", "step"))
                or event["seq"] <= schedule["seq"] or sample["location_sha256"] != edge["source_location_sha256"]
                or edge["buffers"] != summary["kv_buffers"] or edge["pages"] != summary["pages"]
                or edge["pages"] * edge["buffers"] * edge["page_size"] * edge["head_bytes"] * max(1, edge["heads"] // p) != summary["kv_bytes"]):
            return []
        payloads = sample.get("head_slices", {})
        if type(payloads) is not dict or type(by_target := payloads.get("payloads", {})) is not dict:
            return []
        if payloads.get("target_tp") == edge["target_tp"] and str(edge["target"]) in by_target:
            edge = {**edge, "payload_sha256": by_target[str(edge["target"])]}
        if p < edge["target_tp"] or ranked:
            fields = {"target_tp", "payloads", "target_layout_sha256"}
            if edge["page_size"] > 1:
                fields |= {"input_tokens", "request_payloads"}
                if fields == set(payloads):
                    hashes = request_slice_hashes(payloads, rank, p)
                    if edge["target"] not in hashes:
                        return []
                    edge = {**edge, "input_tokens": payloads["input_tokens"], "request_payload_sha256": hashes[edge["target"]]}
            end = next((j for j in range(i+1, len(selected)) if selected[j]["kind"] == "peer"), len(selected))
            aux = [e for e in selected[i+1:end] if e["kind"].startswith("aux_")]
            if all(e.get("target_rank") == edge["target"] and e.get("target_tp") == edge["target_tp"]
                   and (not ranked or type(e.get("source_rank")) is int and e["source_rank"] == rank)
                   for e in aux if e["kind"] == "aux_tcp_send"):
                sends = _tcp_sends([_component_event(e) for e in aux], room, rank)
                if sends:
                    edge = {**edge, "aux_sends": [{**s, "rank": edge["target"], **({"source_rank": rank} if ranked else {})} for s in sends]}
            rest = selected[i+1:end]
            if (complete_window and set(payloads) == fields and len(rest) >= 6
                    and [e["kind"] for e in rest[:2]] == ["state_layout", "state_skipped"] and not rest[0].get("types")
                    and len(aux) == len(rest) - 2 and rest[2:] == aux and "aux_sends" in edge):
                if not ranked or (by_target == {str(rank // 2): summary["payload_sha256"]}
                                  and payloads["target_layout_sha256"] == summary["layout_sha256"]):
                    edge = {**edge, "target_layout_sha256": payloads["target_layout_sha256"]}
        if not valid_head_transfer(edge, rank, p, ranked=ranked):
            return []
        evidence.append(edge)
    if len(evidence) > 8 or len({e["target"] for e in evidence}) != len(evidence):
        return []
    return evidence


def inspect_site_prefill(frozen, room, read_window):
    """Inspect one independently identified room from a sealed credentialed connector capture.

    The site supplies its verified loaded source hash, procfs watch and physical rank map.
    read_window consumes read_prefill_packet() on an exclusively mounted per-run socket.
    The window must include the unrelated-room packets from each rank for gap detection.
    """
    scope, identity = frozen["scope"], frozen["engine_identity"]
    gpus, pids, watch = frozen["gpu_ids"], frozen["rank_pids"], frozen["engine_watch"]
    validate_watch(watch)
    rdma = frozen.get("loaded_sources") == RDMA_SOURCES and frozen.get("loaded_connector_sha256") == RDMA_SOURCES[CONNECTOR]
    if (type(room) is not int or room <= 0 or scope.get("role") != "prefill"
            or not rdma and frozen.get("loaded_connector_sha256") not in (CANDIDATE_SHA256, *SLICE_CONNECTORS, RANKED_SLICE_SOURCES[CONNECTOR], SINGLE_CHUNK_SOURCES[CONNECTOR], PRE_CONTENT_SOURCES[CONNECTOR],
                                                            TCP_ONLY_SHA256, UNMETERED_LAYOUT_SHA256, SLOT_ONLY_SHA256)
            or not isinstance(gpus, list)
            or not 1 <= len(gpus) <= 8 or not isinstance(pids, list) or len(gpus) != len(pids)
            or any(type(i) is not int or not 0 <= i <= 127 for i in gpus) or len(gpus) != len(set(gpus))
            or any(type(p) is not int for p in pids) or len(pids) != len(set(pids)) or not set(pids) <= set(watch["role_pids"])
            or type(frozen["engine_uid"]) is not int or type(frozen["lease_deadline"]) not in (int, float)
            or not math.isfinite(frozen["lease_deadline"]) or time.time() >= frozen["lease_deadline"]
            or observe_runtime(watch, frozen["engine_netns"]) != identity):
        raise ValueError("Prefill diagnostic requires its original, live and instrumented engine")
    window = read_window(frozen, room)
    packets = window.get("packets")
    if (window.get("scope") != scope or window.get("engine_identity") != identity or type(window.get("room")) is not int
            or window["room"] != room or window.get("complete") is not True or not isinstance(packets, list)
            or not 1 <= len(packets) <= 16384):
        raise ValueError("Incomplete or foreign Prefill observer window")
    ranks = {pid: [] for pid in pids}
    for packet in packets:
        pid, uid = packet["pid"], packet["uid"]
        if type(pid) is not int or pid not in ranks or type(uid) is not int or uid != frozen["engine_uid"]:
            raise ValueError("Prefill event lacks its registered SCM_CREDENTIALS sender")
        event, rank = packet["event"], pids.index(pid)
        if (not isinstance(event, dict) or any(type(event.get(k)) is not int for k in
                ("seq", "room", "rank", "logical_gpu", "tp", "cp", "pp", "dp_rank"))
                or event["seq"] < 0 or event["room"] <= 0 or event["rank"] != rank or event["logical_gpu"] != rank
                or (event["tp"], event["cp"], event["pp"], event["dp_rank"]) != (len(gpus), 1, 1, 0)):
            raise ValueError("Unsupported or unverified Prefill rank map")
        ranks[pid].append(event)
    result = []
    manifest = frozen.get("pd_state_manifest") if frozen["loaded_connector_sha256"] != SLOT_ONLY_SHA256 else None
    required = prefill_state_requirements(manifest, scope, gpus) if manifest is not None else {}
    for rank, pid in enumerate(pids):
        events = ranks[pid]
        continuous = _sequence_contiguous(events)
        native = None
        if rdma:
            native = rank_calls(events, room)
            events = [e for e in events if e["kind"] != "native_writes"]
        chunks = _chunks(events, room)
        # Only the original full-page direct path has one successful synchronous batch per scheduled slice.
        complete = continuous and bool(chunks)
        cursor = 0
        for i, chunk in enumerate(chunks):
            good = (chunk["events"] == ["schedule", "peer", "batch_return", "direct_return"]
                    and chunk.get("sender_skipped") is False and chunk.get("dummy_peer") is False
                    and chunk["direct_return_codes"] == [0] and len(chunk["batches"]) == 1
                    and (rdma or frozen["loaded_connector_sha256"] in (CANDIDATE_SHA256, *SLICE_CONNECTORS, SINGLE_CHUNK_SOURCES[CONNECTOR], PRE_CONTENT_SOURCES[CONNECTOR]))
                    and chunk.get("registered_kv_mapping") is True
                    and chunk["batches"][0]["return_code"] == 0 and chunk["batches"][0]["acknowledged_bytes"] > 0
                    and chunk["start"] == cursor and type(chunk["stop"]) is int and chunk["stop"] > cursor
                    and chunk["step"] in (None, 1) and chunk["final"] is (i == len(chunks) - 1))
            complete = complete and good
            if type(chunk["stop"]) is int:
                cursor = chunk["stop"]
        terminal = [e for c in chunks for e in c["terminal_transfers"]]
        aux = [e for e in terminal if e["kind"].startswith("aux_")]
        states = [e for e in terminal if e["kind"].startswith("state_")]
        finals = [c for c in chunks if c["final"]]
        tcp_peer = (continuous and len(finals) == 1 and finals[0]["events"].count("schedule") == 1
                    and finals[0].get("sender_skipped") is False and finals[0]["events"].count("peer") == 1
                    and finals[0].get("dummy_peer") is False)
        sync_aux = (complete and [e["kind"] for e in aux] == ["aux_begin", "aux_batch", "aux_return"]
                    and aux[1]["return_code"] == aux[2]["return_code"] == 0 and aux[1]["acknowledged_bytes"] > 0)
        result.append({"rank": rank, "gpu_id": gpus[rank], "sequence_contiguous": continuous,
                       "complete_direct_kv": complete, "observed_sync_aux": sync_aux,
                       "aux_tcp_sends": _tcp_sends(aux, room, rank) if tcp_peer else [],
                       "reviewed_state_slots_covered": complete and _covered_state_types(states, required.get(rank)),
                       "observed_sync_state_slots": complete and _observed_sync_states(states), "chunks": chunks})
        if rdma:
            result[-1]["rdma_calls"] = native
        pins = frozen.get("loaded_sources")
        ranked = pins == RANKED_SLICE_SOURCES and frozen.get("head_slice_sources") == pins
        if (ranked or pins in SLICE_VERSIONS) and frozen["loaded_connector_sha256"] == pins[CONNECTOR]:
            slices = _completed_slices(events, room, rank, len(gpus), required.get(rank), ranked=ranked,
                                       segmented=pins in SEGMENT_SOURCES and frozen.get("head_slice_sources") == pins)
            if slices and all(supports_segment_receipt(pins, edge) for edge in slices):
                for edge in slices:
                    if (pins not in PAGED_SOURCES and edge["page_size"] != 1
                            or pins not in (*PAGED_SOURCES, TOKEN_SLICE_SOURCES) and edge["heads"] < len(gpus)
                            or pins not in (*PAGED_SOURCES, TOKEN_SLICE_SOURCES, DECODE_REPLICA_SLICE_SOURCES) and edge["heads"] < edge["target_tp"]
                            or pins == TP2_TP4_SLICE_SOURCES and (len(gpus), edge["target_tp"]) != (2, 4)):
                        edge.pop("target_layout_sha256", None)
                result[-1]["completed_slices"] = slices
        if pins in (PREFILL_CANDIDATE, *SLICE_VERSIONS, RDMA_SOURCES, FULL_TRANSFER_SOURCES, SINGLE_CHUNK_SOURCES) and frozen["loaded_connector_sha256"] == pins[CONNECTOR]:
            proof = _transfer_source(events, room, result[-1], required.get(rank))
            if proof and len(chunks) > 1 and frozen["loaded_sources"] == SINGLE_CHUNK_SOURCES:
                proof = None
            if proof and "reused_prefix" in proof and pins not in (PREFILL_CANDIDATE, *SLICE_VERSIONS, RDMA_SOURCES):
                proof = None
            result[-1].update(proof or {"transfer_blocker": "prefill_content_unverified"})
    if observe_runtime(watch, frozen["engine_netns"]) != identity or time.time() >= frozen["lease_deadline"]:
        raise ValueError("Prefill diagnostic engine or lease changed during collection")
    missing = ["request_marker_and_engine_rid", "independent_decode_commit", "sealed_producer_watermarks"]
    if not all("transfer_source" in row for row in result):
        missing.append("model_required_kv_layer_inventory")
    if not all(row["complete_direct_kv"] for row in result):
        missing.append("registered_kv_mapping_or_transfer")
    if not all(row["reviewed_state_slots_covered"] for row in result):
        missing.append("model_required_state_coverage")
    if not all(row["observed_sync_state_slots"] or row["reviewed_state_slots_covered"] for row in result):
        missing.append("typed_additional_state")
    if not all(row["observed_sync_aux"] for row in result):
        missing.append("auxiliary_transfer")
    return {"bootstrap_room": room, "engine_identity": identity, "rank_diagnostics": result,
            "formal_acceptance": False, "missing_evidence": missing}
