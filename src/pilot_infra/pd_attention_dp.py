"""Construct request probes for the published SGLang attention DP2 transport."""

import hashlib
import inspect
from contextvars import ContextVar

from .pd_attention_dp_native import instrument_native_engine
from .pd_attention_dp_sources import ENGINE, attention_dp_candidate_sources, attention_dp_sources
from .pd_site_content import _pilot_pd_content
from .pd_site_decode import _pilot_emit_site_decode, _pilot_site_pages

CHAT = "srt/entrypoints/openai/serving_chat.py"
CONNECTOR = "srt/disaggregation/mooncake/conn.py"
_pilot_dp_writes = ContextVar("pilot_dp_sync_writes", default=None)


def _pilot_dp_armed(slot):
    import os
    import stat

    if slot not in ("rank-0", "rank-1", "route"):
        raise ValueError("Unknown DP2 process slot")
    page = _pilot_site_pages.get((os.getpid(), slot))
    if page:
        return page[0][0] == 1
    fd = os.open("/run/pilot-pd-evidence/" + slot, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        return stat.S_ISREG(info.st_mode) and info.st_size == 16 and os.read(fd, 1) == bytes([1])
    finally:
        os.close(fd)


def _pilot_dp_hash(value):
    import hashlib
    import json

    return hashlib.sha256(json.dumps(value, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def _pilot_dp_event(manager, kind, facts):
    slot = None
    try:
        gpu = manager.kv_args.gpu_id
        if type(gpu) is not int or gpu not in (0, 1):
            raise ValueError("Invalid logical GPU")
        slot = "rank-" + str(gpu)
        if not _pilot_dp_armed(slot):
            return
        geometry = (manager.attn_tp_size, manager.attn_tp_rank, manager.attn_dp_size, manager.attn_cp_size,
                    manager.attn_cp_rank, manager.pp_size, manager.pp_rank, manager.system_dp_size)
        if any(type(n) is not int for n in geometry) or geometry != (1, 0, 2, 1, 0, 1, 0, 1):
            raise ValueError("Unrecognized DP2 manager layout")
        native = getattr(getattr(manager, "engine", None), "_pilot_dp2_native", None) if kind in ("metadata_sent", "kv_written") else None
        _pilot_emit_site_decode(slot, {"kind": kind, "group": manager.attn_dp_rank, "logical_gpu": gpu,
            "engine_rank": manager.kv_args.engine_rank, "attention_tp_rank": manager.attn_tp_rank,
            "endpoint": [manager.local_ip, manager.rank_port], **({"native_init": native} if native is not None else {}), **facts()})
    except Exception:
        for target in ([slot] if slot else ["rank-0", "rank-1"]):
            _pilot_emit_site_decode(target, None)


def _pilot_dp_pages(indices):
    if indices.ndim != 1 or not 1 <= len(indices) <= 2048:
        raise ValueError("Invalid request page count")
    pages = indices.tolist()
    if any(type(i) is not int or not 0 <= i < 2**31 for i in pages) or len(set(pages)) != len(pages):
        raise ValueError("Invalid or repeated request page")
    return pages


def _pilot_dp_target(args, pages, aux):
    if (not 2 <= len(args.kv_data_ptrs) <= 4096 // len(pages) or len(args.kv_data_ptrs) % 2
            or not 1 <= len(args.aux_data_ptrs) <= 128 or type(aux) is not int or aux < 0):
        raise ValueError("Unsupported registered request buffers")
    return _pilot_dp_hash([args.kv_data_ptrs, pages, args.aux_data_ptrs, aux])


def _pilot_dp_metadata(receiver, endpoint, pages, aux, state, prefix, devices):
    def fields():
        if (state or prefix or devices is not None or endpoint["is_dummy"] is not False
                or len(receiver.bootstrap_infos) != 1 or receiver.required_dst_info_num != 1):
            raise ValueError("Unsupported Decode request metadata")
        return {"room": receiver.bootstrap_room, "prefill_group": receiver.prefill_dp_rank,
                "peer": [endpoint["rank_ip"], endpoint["rank_port"]], "session": receiver.session_id,
                "target_sha256": _pilot_dp_target(receiver.kv_mgr.kv_args, _pilot_dp_pages(pages), aux)}
    _pilot_dp_event(receiver.kv_mgr, "metadata_sent", fields)


def _pilot_dp_send(manager, chunk, peer, registration, *args, **kwargs):
    try:
        capture = _pilot_dp_armed("rank-" + str(manager.kv_args.gpu_id))
    except (OSError, AttributeError, ValueError):
        capture = False
    if not capture:
        return manager.send_kvcache(*args, **kwargs)
    writes = []
    token = _pilot_dp_writes.set(writes)
    try:
        result = manager.send_kvcache(*args, **kwargs)
    finally:
        _pilot_dp_writes.reset(token)

    def fields():
        session, source, destinations, target, _ = args
        src_pages, dst_pages = _pilot_dp_pages(source), _pilot_dp_pages(target)
        src, sizes = manager.kv_args.kv_data_ptrs, manager.kv_args.kv_item_lens
        if (not chunk.is_last_chunk or chunk.state_indices or manager.enable_custom_mem_pool or manager.enable_staging
                or manager.is_mla_backend or manager.is_hybrid_mla_backend or manager.kv_args.page_size != 1
                or peer.room != chunk.room or manager.transfer_infos[chunk.room].get(session) is not peer
                or len(manager.transfer_infos[chunk.room]) != 1 or manager.decode_kv_args_table.get(session) is not registration
                or session != peer.mooncake_session_id or session != registration.mooncake_session_id or peer.is_dummy
                or (peer.endpoint, peer.dst_port) != (registration.endpoint, registration.dst_port)
                or registration.dst_tp_rank != 0 or registration.dst_attn_tp_size != 1
                or peer.dst_state_indices or peer.decode_prefix_len or registration.dst_state_data_ptrs
                or kwargs.get("dst_device_kv_indices") is not None or _pilot_dp_pages(peer.dst_kv_indices) != dst_pages
                or destinations != registration.dst_kv_ptrs or not 2 <= len(src) == len(destinations) == len(sizes) <= 4096 // len(src_pages)
                or len(src_pages) != len(dst_pages) or type(result) is not int or result != 0 or len(writes) != 1):
            raise ValueError("Incomplete direct DP2 transfer")
        ranges = []
        for a, b, width in zip(src, destinations, sizes, strict=True):
            if type(width) is not int or width <= 0:
                raise ValueError("Invalid KV item size")
            first = len(ranges)
            for origin, destination in zip(src_pages, dst_pages, strict=True):
                left, right = a + origin * width, b + destination * width
                if len(ranges) > first and (left, right) == (ranges[-1][0] + ranges[-1][2], ranges[-1][1] + ranges[-1][2]):
                    ranges[-1][2] += width
                else:
                    ranges.append([left, right, width])
        if writes[0] != (session, _pilot_dp_hash(ranges), 0):
            raise ValueError("Completed native writes differ from the request pages")
        return {"room": chunk.room, "session": session, "peer": [peer.endpoint, peer.dst_port],
                "pages_sha256": _pilot_dp_hash(src_pages), "bytes": len(src_pages) * sum(sizes),
                "target_sha256": _pilot_dp_hash([destinations, dst_pages, registration.dst_aux_ptrs, peer.dst_aux_index])}
    _pilot_dp_event(manager, "kv_written", fields)
    return result


def _pilot_dp_batch(session, blocks, status):
    writes = _pilot_dp_writes.get()
    try:
        if writes is not None:
            if len(writes) or not 1 <= len(blocks) <= 4096 or type(status) is not int:
                writes[:] = [None]
            else:
                writes.append((session, _pilot_dp_hash(blocks), status))
    except Exception:
        if writes is not None:
            writes[:] = [None]


def _pilot_dp_wire_ranges(ranges):
    import hashlib
    import struct

    if not 1 <= len(ranges) <= 4096:
        raise ValueError("Invalid number of native write ranges")
    previous_end = 0
    hashes = []
    for destination, length in sorted((destination, length) for _, destination, length in ranges):
        if (type(destination) is not int or type(length) is not int or not 0 < destination < 2**64
                or not 0 < length < 2**64 or destination < previous_end or destination + length > 2**64):
            raise ValueError("Invalid or overlapping native write destinations")
        previous_end = destination + length
        hashes.append(hashlib.sha256(struct.pack("<QQ", destination, length)).hexdigest())
    return _pilot_dp_hash(sorted(hashes))


def _pilot_dp_aux(manager, room, index, aux, data, peer=None):
    import hashlib

    def fields():
        sizes = manager.kv_args.aux_item_lens
        if (not 0 <= index < len(sizes) <= 128 or type(aux) is not int or aux < 0 or type(data) is not bytes
                or not 0 < len(data) == sizes[index] <= 16 * 1024**2):
            raise ValueError("Invalid DP2 auxiliary buffer")
        return {"room": room, "index": index, "count": len(sizes), "aux": aux, "bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(), **({"peer": peer} if peer is not None else {})}
    _pilot_dp_event(manager, "aux_received" if peer is None else "aux_sent", fields)


def _pilot_dp_content(queue, req, indices):
    args = queue.kv_manager.kv_args
    pages = _pilot_dp_pages(indices)
    length = len(req.origin_input_ids)
    if (not 1 <= length == len(pages) or args.page_size != 1 or args.state_types
            or queue.draft_token_to_kv_pool is not None or queue.is_mla_backend
            or args.gpu_id != queue.scheduler.ps.gpu_id or queue.tp_rank != queue.scheduler.ps.tp_rank
            or queue.scheduler.ps.attn_dp_rank != queue.kv_manager.attn_dp_rank
            or pages != queue.scheduler.req_to_token_pool.req_to_token[req.req_pool_idx, :length].tolist()):
        raise ValueError("KV pages differ from the scheduler request")
    pool = queue.token_to_kv_pool
    if (hasattr(pool, "full_kv_pool") or any(str(t.dtype) != "torch.bfloat16" for t in [*pool.k_buffer, *pool.v_buffer])):
        raise ValueError("Expected native BF16 K/V")
    summary, _, leaves = _pilot_pd_content(pool, args, pages, None, queue.scheduler.model_config.num_hidden_layers)
    return {"rid": req.rid, "room": req.bootstrap_room, "tp_rank": queue.tp_rank,
            "pages_sha256": _pilot_dp_hash(pages), "content": summary}, leaves


def _pilot_dp_before(queue, dr, indices, states, prefix):
    def fields():
        if (prefix or states or dr.is_rebootstrap or dr.req.output_ids or queue.scheduler.enable_hisparse
                or queue.scheduler.enable_decode_hicache or dr.kv_receiver.kv_mgr is not queue.kv_manager
                or dr.req.bootstrap_room != dr.kv_receiver.bootstrap_room):
            raise ValueError("Unsupported Decode preallocation")
        event, leaves = _pilot_dp_content(queue, dr.req, indices)
        target = _pilot_dp_target(queue.kv_manager.kv_args, _pilot_dp_pages(indices), dr.metadata_buffer_index)
        dr._pilot_dp_receive = (queue, dr.req, dr.req.req_pool_idx, dr.kv_receiver, indices.copy(), target, leaves)
        return {**event, "target_sha256": target, "session": dr.kv_receiver.session_id}
    _pilot_dp_event(queue.kv_manager, "receive_before", fields)


def _pilot_dp_commit(queue, dr, receiver, actual, token, replayed, fake, aborted):
    def fields():
        if (fake or aborted or replayed or dr.is_rebootstrap or dr.req.bootstrap_room != actual
                or receiver.bootstrap_room != actual or dr.req.output_ids[-1] != token
                or len(dr.req.output_ids) != 1 or queue.tp_rank != queue.scheduler.ps.tp_rank):
            raise ValueError("Unconfirmed Decode output")
        return {"rid": dr.req.rid, "room": actual, "session": receiver.session_id, "tp_rank": queue.tp_rank,
                "prefill_group": receiver.prefill_dp_rank, "aux": dr.metadata_buffer_index}
    _pilot_dp_event(receiver.kv_mgr, "decode_committed", fields)
    def content():
        prealloc, req, row, original, indices, target, before = dr._pilot_dp_receive
        del dr._pilot_dp_receive
        if (prealloc.transfer_queue is not queue or prealloc.scheduler is not queue.scheduler or original is not receiver
                or req is not dr.req or row != req.req_pool_idx or receiver.kv_mgr is not prealloc.kv_manager):
            raise ValueError("Decode request changed after preallocation")
        event, leaves = _pilot_dp_content(prealloc, req, indices)
        if (target != _pilot_dp_target(receiver.kv_mgr.kv_args, _pilot_dp_pages(indices), dr.metadata_buffer_index)
                or not all(a != b for a, b in zip(before, leaves, strict=True))):
            raise ValueError("Decode destinations did not change across the registered writes")
        return {**fields(), **event, "target_sha256": target}
    _pilot_dp_event(receiver.kv_mgr, "received_content", content)


def _hook(source, old, new):
    if source.count(old) != 1:
        raise ValueError("Unexpected published SGLang probe location")
    return source.replace(old, new, 1)


def _code(*functions):
    return "\n\n".join(inspect.getsource(fn) for fn in functions)


def build_attention_dp_candidate(role, originals, *, gateway=False):
    pins = attention_dp_sources(role)
    if set(originals) != set(pins) or any(hashlib.sha256(originals[k].encode()).hexdigest() != v for k, v in pins.items()):
        raise ValueError("DP2 requires the reviewed original role sources")
    scheduler = f"srt/disaggregation/{role}.py"
    emitter = "\n\n_pilot_site_pages = {}\n_pilot_site_loss = set()\n\n" + _code(_pilot_emit_site_decode)
    chat = _hook(originals[CHAT], "        return adapted_request, request\n", '''        try:
            import re
            _marker = request.user
            _pilot_emit_site_decode("route", {"kind": "route", "room": adapted_request.bootstrap_room,
                "path": raw_request.url.path, "marker": _marker if isinstance(_marker, str) and re.fullmatch("[a-f0-9]{32}", _marker) else None,
                "routed_group": adapted_request.routed_dp_rank, "prefill_group": adapted_request.disagg_prefill_dp_rank})
        except Exception:
            _pilot_emit_site_decode("route", None)
        return adapted_request, request
''') + emitter
    conn, queue = originals[CONNECTOR], originals[scheduler]
    common = _code(_pilot_dp_armed, _pilot_dp_hash, _pilot_dp_event, _pilot_dp_pages, _pilot_dp_target, _pilot_dp_aux)
    shared = "from sglang.srt.disaggregation.mooncake.conn import _pilot_dp_event, _pilot_dp_content"
    if role == "prefill":
        conn = _hook(conn, "ret = self.send_kvcache(\n", "ret = _pilot_dp_send(self, kv_chunk, req, target_rank_registration_info,\n")
        call = "self.engine.batch_transfer_sync(\n            mooncake_session_id, list(src_addrs), list(dst_addrs), list(lengths)\n        )"
        conn = _hook(conn, "return " + call, "_pilot_status = " + call +
                     "\n        _pilot_dp_batch(mooncake_session_id, transfer_blocks, _pilot_status)\n        return _pilot_status")
        aux = "                data=data,\n            )\n\n        return 0"
        conn = _hook(conn, aux, aux.replace("\n\n", "\n            _pilot_dp_aux(self, req.room, i, req.dst_aux_index, data, [req.endpoint, req.dst_port])\n\n"))
        common += "\nfrom contextvars import ContextVar\n_pilot_dp_writes = ContextVar('pilot_dp_sync_writes', default=None)\n" + _code(_pilot_dp_send, _pilot_dp_batch)
        anchor = "        self._process_req(req)\n        req.pending_bootstrap = True\n"
        queue = _hook(queue, anchor, '''        _pilot_dp_event(self.kv_manager, "prefill_bound", lambda: {
            "rid": req.rid, "room": req.bootstrap_room, "tp_rank": self.tp_rank,
            "fake": backend == TransferBackend.FAKE, "scheduler_group": self.scheduler.ps.attn_dp_rank})
''' + anchor)
        anchor = "        req.disagg_kv_sender.send(\n"
        queue = _hook(queue, anchor, '''        _pilot_dp_event(self.disagg_prefill_bootstrap_queue.kv_manager, "send_content", lambda: {
            **_pilot_dp_content(self.disagg_prefill_bootstrap_queue, req, page_indices)[0],
            "final": last_chunk, "start": start_idx, "stop": end_idx, "aux": req.metadata_buffer_index})
''' + anchor)
    else:
        anchor = "        self.init_time = time.time()\n\n    def poll(self) -> KVPoll:"
        before = "            _pilot_dp_metadata(self, bootstrap_info, kv_indices, aux_index, state_indices, decode_prefix_len, device_kv_indices)\n"
        conn = _hook(conn, anchor, before + anchor)
        anchor = "            self.kv_args, buffer_index, aux_index, data\n        )\n"
        conn = _hook(conn, anchor, anchor + "        _pilot_dp_aux(self, room, buffer_index, aux_index, data)\n")
        common += "\n" + _code(_pilot_dp_metadata, _pilot_dp_before, _pilot_dp_commit)
        shared += ", _pilot_dp_before, _pilot_dp_commit"
        anchor = "            decode_req.kv_receiver.send_metadata(\n"
        queue = _hook(queue, anchor, "            _pilot_dp_before(self, decode_req, page_indices, state_indices, total_prefix_len)\n" + anchor)
        anchor = "        decode_req.kv_receiver.clear()\n        decode_req.kv_receiver = None\n        decode_req.req.time_stats.set_wait_queue_entry_time()"
        queue = _hook(queue, anchor, "        _pilot_receiver = decode_req.kv_receiver\n" + anchor + '''
        try:
            _pilot_dp_commit(self, decode_req, _pilot_receiver, actual_room, committed_output_id, replayed_boundary,
                _is_fake_transfer(decode_req.req, self.scheduler.server_args),
                isinstance(decode_req.req.finished_reason, FINISH_ABORT) or isinstance(getattr(decode_req.req, "to_finish", None), FINISH_ABORT))
        except Exception:
            _pilot_emit_site_decode("rank-" + str(self.tp_rank), None)''')
        shared += ", _pilot_emit_site_decode"
    content = _hook(_code(_pilot_pd_content), "kv_args.num_draft_entries == 0 and kv_args.pp_rank == 0", "kv_args.pp_rank == 0")
    candidate = {CHAT: chat, ENGINE: instrument_native_engine(originals[ENGINE].encode()).decode(),
                 CONNECTOR: conn + emitter + "\n\n" + common + "\n\n" + content + "\n\n" + _code(_pilot_dp_content),
                 scheduler: queue + "\n\n" + shared + "\n"}
    if gateway and role == "prefill":
        field = '"pages_sha256": _pilot_dp_hash(src_pages),'
        candidate[CONNECTOR] = _hook(candidate[CONNECTOR], field, '"wire_ranges_sha256": _pilot_dp_wire_ranges(ranges), ' + field)
        candidate[CONNECTOR] += "\n\n" + _code(_pilot_dp_wire_ranges)
    expected = attention_dp_candidate_sources(role, gateway=gateway)
    if any(hashlib.sha256(source.encode()).hexdigest() != expected[name] for name, source in candidate.items()):
        raise ValueError("DP2 candidate differs from its published measurement sources")
    return candidate
