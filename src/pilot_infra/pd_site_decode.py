"""Opt-in SGLang Decode observations for one verified TP-only site engine."""

import array
import hashlib
import inspect
import json
import math
import os
import re
import socket
import struct
import time

from . import pd_site_aux
from .pd_rdma_targets import unpack_queues, valid_queues, valid_receiver
from .pd_site_content import (
    _pilot_pd_content,
    _pilot_pd_ranges,
    valid_content,
    valid_received_tokens,
    valid_reuse,
)
from .pd_site_runtime import observe_runtime, validate_watch

CHAT = "srt/entrypoints/openai/serving_chat.py"
DECODE = "srt/disaggregation/decode.py"
ORIGINAL = {
    CHAT: "d6e07a37ca4008981a90bb31ee7e36bd4d765028e0f62542ae700eb57387e4d6",
    DECODE: "825b7b0e0570bb3185a0e5a3be46f84f1c3ad3982745442dc2f7f16588bfc225",
}
LEGACY_CANDIDATE = {
    CHAT: "3bf788dcd4b269ac0ee466954c94f0a7440c0cdc2496bd1bcad31150697ec425",
    DECODE: "5823c7da9b23f1ec645ad035ba20abb4067df4ed5ad8d772a10c864320fe035d",
}
FULL_TRANSFER_CANDIDATE = {**LEGACY_CANDIDATE, DECODE: "e847302bca699182c515fa0d6d32d20d883d4dd251f0f478d3ab371694f322e5"}
CANDIDATE = {**LEGACY_CANDIDATE, DECODE: "a16025cda7495e49d3345ad268f85b088299c088a07bda7ba3baf0da52a01cc1"}
RDMA_SOURCES = {**CANDIDATE, DECODE: "dbea4225a1d7c728eb6417381ab5a4ab7c7ff00330a95b6062129ac8eeee4f7b"}
RDMA_PAIR_SOURCES = {**CANDIDATE, DECODE: "d91d70448f94bb5d3e8c4a292ac6483b4fa629b965c9beb02c551ea27ae0374a",
                     pd_site_aux.CONNECTOR: pd_site_aux.RECEIVER_PIN, pd_site_aux.CODEC: pd_site_aux.ORIGINAL_CODEC}
RDMA_STATE_SOURCES = {**RDMA_PAIR_SOURCES, DECODE: "a5b05531a4450dfad338d52c44a103221d05c04dabf75c1ab50d98f95f79b2d6"}
RDMA_QUEUE_PINS = (RDMA_PAIR_SOURCES, RDMA_STATE_SOURCES)
RDMA_PINS = (RDMA_SOURCES, *RDMA_QUEUE_PINS)
LEGACY_AUX_SOURCES = {**LEGACY_CANDIDATE, pd_site_aux.CONNECTOR: pd_site_aux.RECEIVER_PIN,
                      pd_site_aux.CODEC: pd_site_aux.ORIGINAL_CODEC}
AUX_SOURCES = {**CANDIDATE, pd_site_aux.CONNECTOR: pd_site_aux.RECEIVER_PIN,
               pd_site_aux.CODEC: pd_site_aux.ORIGINAL_CODEC}
PAGED_AUX_SOURCES = {**AUX_SOURCES, DECODE: "c3c5bb70fb7866884a345375dd296be84301048ae61b929dcc61fdee74c58375"}
RANKED_AUX_SOURCES = {**AUX_SOURCES, DECODE: "1a1c0ed5d2bfeb03e6b5d296a118bbd094764e6d0c13eef0aa388d813ffdd7d2",
                      pd_site_aux.CONNECTOR: pd_site_aux.RANKED_RECEIVER_PIN}
FULL_TRANSFER_AUX = {**FULL_TRANSFER_CANDIDATE, pd_site_aux.CONNECTOR: pd_site_aux.RECEIVER_PIN,
                     pd_site_aux.CODEC: pd_site_aux.ORIGINAL_CODEC}
CONTENT_PINS = (CANDIDATE, AUX_SOURCES, PAGED_AUX_SOURCES, RANKED_AUX_SOURCES, FULL_TRANSFER_CANDIDATE, FULL_TRANSFER_AUX, *RDMA_PINS)
AUX_PINS = (AUX_SOURCES, PAGED_AUX_SOURCES, RANKED_AUX_SOURCES, FULL_TRANSFER_AUX, LEGACY_AUX_SOURCES, *RDMA_QUEUE_PINS)
DECODE_PINS = (*CONTENT_PINS, LEGACY_CANDIDATE, LEGACY_AUX_SOURCES)


def approved_rdma_sources(model):
    return RDMA_STATE_SOURCES if model and "decode_source_sha256" in model else RDMA_PAIR_SOURCES


def _pilot_emit_site_decode(slot, event):
    """An observer failure must never throw into the running model."""
    page = lock = key = None
    acquired = False
    try:
        import json
        import mmap
        import os
        import socket
        import stat
        import threading
        if slot not in ("route", "rank-0", "rank-1", "rank-2", "rank-3", "rank-4", "rank-5", "rank-6", "rank-7"):
            return
        key = (os.getpid(), slot)
        if key not in _pilot_site_pages:
            fd = os.open("/run/pilot-pd-evidence/" + slot, os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_size != 16:
                    raise ValueError
                pair = mmap.mmap(fd, 16), threading.Lock()
            finally:
                os.close(fd)
            _pilot_site_pages.setdefault(key, pair)
        page, lock = _pilot_site_pages[key]
        if page[0] != 1:
            return
        if key in _pilot_site_loss:
            page[1] = 1
        acquired = lock.acquire(blocking=False)
        if not acquired:
            page[1] = 1
            return
        page[2] = 1
        if page[0] != 1:
            return
        sequence = int.from_bytes(page[8:16], "big") + 1
        page[8:16] = sequence.to_bytes(8, "big")
        if event is None or sequence > 512:
            raise ValueError
        raw = json.dumps({"sequence": sequence, "event": event}, separators=(",", ":"), allow_nan=False).encode()
        if len(raw) > 2048:
            raise ValueError
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as stream:
            stream.setblocking(False)
            if stream.sendto(raw, "/run/pilot-pd-evidence/events.sock") != len(raw):
                raise OSError
    except Exception:
        if key is not None:
            _pilot_site_loss.add(key)
        if page is not None:
            page[1] = 1
    finally:
        if acquired:
            page[2] = 0
            lock.release()


_ROUTE = """        try:
            _pilot_marker = getattr(request, "user", None)
            _pilot_event = {"kind": "route", "room": request.bootstrap_room,
                "path": raw_request.url.path, "marker": _pilot_marker if isinstance(_pilot_marker, str)
                and __import__("re").fullmatch("[a-f0-9]{32}", _pilot_marker) else None}
        except Exception:
            _pilot_event = None
        _pilot_emit_site_decode("route", _pilot_event)
"""
_COMMIT = """        try:
            _pilot_event = {"kind": "committed", "room": expected_room,
                "metadata_room": actual_room, "rank": self.tp_rank, "logical_gpu": self.scheduler.ps.gpu_id,
                "rid": decode_req.req.rid, "output_committed": decode_req.req.output_ids[-1] == committed_output_id,
                "replayed": replayed_boundary, "fake": _is_fake_transfer(decode_req.req, self.scheduler.server_args),
                "aborted": isinstance(decode_req.req.finished_reason, FINISH_ABORT)
                or isinstance(getattr(decode_req.req, "to_finish", None), FINISH_ABORT)}
        except Exception:
            _pilot_event = None
        _pilot_emit_site_decode("rank-" + str(self.tp_rank), _pilot_event)
"""
_pilot_site_pages = {}
_pilot_site_loss = set()
_pilot_site_measured = set()


def _pilot_decode_active(rank):
    import os
    import stat

    slot = "rank-" + str(rank)
    key = (os.getpid(), slot)
    if key in _pilot_site_measured or type(rank) is not int or not 0 <= rank < 8:
        return False
    if key in _pilot_site_pages:
        armed = _pilot_site_pages[key][0][0] == 1
    else:
        fd = os.open("/run/pilot-pd-evidence/" + slot, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(fd)
            armed = stat.S_ISREG(info.st_mode) and info.st_size == 16 and os.read(fd, 1) == b"\x01"
        finally:
            os.close(fd)
    if armed:
        _pilot_site_measured.add(key)
    return armed


def _pilot_decode_mapping(queue, dr, prefix_len=0):
    req = dr.req
    manager, receiver = queue.kv_manager, dr.kv_receiver
    args, pool, requests = manager.kv_args, queue.token_to_kv_pool, queue.req_to_token_pool
    size, length, row = args.page_size, len(req.origin_input_ids), req.req_pool_idx
    if (queue.scheduler.req_to_token_pool is not requests or receiver.kv_mgr is not manager
            or receiver.bootstrap_room != req.bootstrap_room or args.gpu_id != queue.scheduler.ps.gpu_id
            or args.engine_rank != queue.tp_rank or queue.draft_token_to_kv_pool is not None
            or queue.is_mla_backend or queue.enable_staging or queue.scheduler.enable_hisparse
            or queue.scheduler.enable_decode_hicache or dr.is_rebootstrap or type(prefix_len) is not int
            or not 0 <= prefix_len < length or req.cache_protected_len != prefix_len
            or req.output_ids or type(row) is not int or row < 0 or not 1 <= length <= 65536
            or type(size) is not int or not 1 <= size <= 65536 or (length + size - 1) // size > 2048
            or type(req.bootstrap_room) is not int or req.bootstrap_room <= 0
            or type(dr.metadata_buffer_index) is not int or dr.metadata_buffer_index < 0
            or not isinstance(req.rid, str) or not 1 <= len(req.rid) <= 128):
        raise ValueError("Request is outside the full-page Decode observer")
    tokens = requests.req_to_token[row][:length].tolist()
    pages = [t // size for t in tokens[::size]]
    if len(tokens) != length or any(type(t) is not int or t < 0 or t != pages[i // size] * size + i % size
                                    for i, t in enumerate(tokens)):
        raise ValueError("Incomplete logical-to-physical token map")
    if prefix_len:
        match = dr.prefix_match
        if (prefix_len % size or args.state_types or queue.scheduler.server_args.disaggregation_decode_enable_radix_cache is not True
                or match.l1_prefix_len != prefix_len or match.decode_prefix_len != prefix_len or match.restore_token_count != 0
                or req.prefix_indices is not match.prefix_indices or match.prefix_indices.tolist() != tokens[:prefix_len]
                or len(set(pages)) != len(pages)):
            raise ValueError("Decode prefix does not match its locked resident radix pages")
    slot = None
    if args.state_types:
        if [getattr(kind, "name", kind).lower() for kind in args.state_types] != ["mamba"] or requests.mamba_pool is not pool.mamba_pool:
            raise ValueError("Unsupported request state map")
        slot = requests.req_index_to_mamba_index_mapping[row].item()
        if type(slot) is not int or slot < 0:
            raise ValueError("Missing active Mamba slot")
    return pages, slot, {"room": req.bootstrap_room, "rank": queue.tp_rank, "rid": req.rid,
                         "input_tokens": length, "page_size": size, "aux_index": dr.metadata_buffer_index}


def _pilot_decode_before(queue, dr, indices, state, prefix_len):
    try:
        if not _pilot_decode_active(queue.tp_rank):
            return
        pages, slot, event = _pilot_decode_mapping(queue, dr, prefix_len)
        if (indices.tolist() != pages[prefix_len // event["page_size"]:] or (slot is None and state != [])
                or slot is not None and (len(state) != 1 or len(state[0]) != 1 or state[0][0].item() != slot)):
            return
        pool, args = queue.token_to_kv_pool, queue.kv_manager.kv_args
        (content, location, leaves), reuse, prefix_location = _pilot_pd_ranges(
            pool, args, pages, slot, queue.scheduler.model_config.num_hidden_layers, prefix_len, dr.req.origin_input_ids)
        if reuse:
            event.update(reused_prefix=reuse, prefix_location_sha256=prefix_location)
        dr._pilot_receive = (queue, dr.req, dr.req.req_pool_idx, dr.kv_receiver, dr.metadata_buffer_index, pool,
                             args, event, location, leaves)
        _pilot_emit_site_decode("rank-" + str(queue.tp_rank),
                                {**event, "kind": "receive_before", "location_sha256": location, "content": content})
    except Exception:
        return


def _pilot_decode_after(transfer_queue, dr, metadata_room):
    try:
        saved = getattr(dr, "_pilot_receive", None)
        if saved is None:
            return
        del dr._pilot_receive
        queue, req, row, receiver, metadata_index, pool, args, before, original_location, original_leaves = saved
        if (transfer_queue is not queue.transfer_queue or transfer_queue.scheduler is not queue.scheduler
                or dr.req is not req or req.req_pool_idx != row or dr.kv_receiver is not receiver
                or dr.metadata_buffer_index != metadata_index or queue.kv_manager.kv_args is not args
                or queue.token_to_kv_pool is not pool or metadata_room != before["room"]):
            return
        prefix_len = before.get("reused_prefix", {}).get("tokens", 0)
        pages, slot, event = _pilot_decode_mapping(queue, dr, prefix_len)
        (content, location, leaves), reuse, prefix_location = _pilot_pd_ranges(
            pool, args, pages, slot, queue.scheduler.model_config.num_hidden_layers, prefix_len, req.origin_input_ids)
        if reuse:
            event.update(reused_prefix=reuse, prefix_location_sha256=prefix_location)
        if event != before or location != original_location or len(leaves) != len(original_leaves):
            return
        changed = sum(a != b for a, b in zip(leaves, original_leaves, strict=True))
        _pilot_emit_site_decode("rank-" + str(queue.tp_rank),
                                {**event, "kind": "receive_after", "metadata_room": metadata_room,
                                 "location_sha256": location, "content": content, "changed_segments": changed})
    except Exception:
        return


def _pilot_slice_leaf(block, leaves, request, pages, page_size):
    import hashlib

    raw = memoryview(block).cast("B")
    full = hashlib.sha256(raw).digest()
    if request is not None:
        tokens, logical = request
        used = min(page_size, tokens - len(leaves) % pages * page_size)
        if not 0 < used <= page_size or len(raw) % page_size:
            raise ValueError("Invalid Decode token-slot geometry")
        logical.append(full if used == page_size else hashlib.sha256(raw[:len(raw) // page_size * used]).digest())
    leaves.append(full)


def _pilot_slice_received(pool, args, pages, slot, layers, prefix_len, input_ids):
    import hashlib

    if (args.page_size not in (2, 4) or slot is not None or prefix_len or args.state_types
            or pool is not getattr(pool, "full_kv_pool", pool)):
        return _pilot_pd_ranges(pool, args, pages, slot, layers, prefix_len, input_ids), {}
    logical = []
    measurement = _pilot_pd_content(pool, args, pages, slot, layers, (len(input_ids), logical))
    return (measurement, None, None), {"request_payload_sha256":hashlib.sha256(b"".join(logical)).hexdigest()}


def _pilot_ranked_leaf(block, leaves, projections):
    import hashlib

    raw = memoryview(block).cast("B")
    leaves.append(hashlib.sha256(raw).digest())
    if projections is not None:
        middle = len(raw) // 2
        for digest, part in zip(projections[1], (raw[:middle], raw[middle:]), strict=True):
            digest.update(hashlib.sha256(part).digest())


def _pilot_ranked_received(pool, args, pages, slot, layers, prefix_len, input_ids):
    import hashlib
    import json

    heads = args.total_kv_head_num
    rank = args.gpu_id
    if (rank not in (0, 1) or args.engine_rank != rank or type(heads) is not int or not 4 <= heads <= 65536
            or heads % 4 or args.kv_head_num != heads // 2 or args.page_size != 1 or len(input_ids) != len(pages)
            or slot is not None or prefix_len or args.state_types or pool is not getattr(pool, "full_kv_pool", pool)):
        raise ValueError("Unsupported ranked Decode receive range")
    projections = ([], [hashlib.sha256(), hashlib.sha256()])
    measurement = _pilot_pd_content(pool, args, pages, slot, layers, projections)
    layout = hashlib.sha256(json.dumps(projections[0], separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    width = heads // 4
    rows = [{"source_rank": source, "head_start": source * width, "head_end": (source + 1) * width,
             "payload_sha256": digest.hexdigest(), "layout_sha256": layout}
            for source, digest in zip(range(rank * 2, rank * 2 + 2), projections[1], strict=True)]
    return (measurement, None, None), {"received_head_slices": rows}


def _ranked_decode_source(source):
    original = "            leaves.append(hashlib.sha256(memoryview(block).cast(\"B\")).digest())"
    layout = "        layout.append([name, layer, transfer_ids[i], str(tensor.dtype), list(tensor.shape[1:]), width, len(selected), items[i]])"
    measure = "(content, location, leaves), reuse, prefix_location = _pilot_pd_ranges("
    patches = {
        "def _pilot_pd_content(pool, kv_args, pages, state_slot, num_layers):":
            "def _pilot_pd_content(pool, kv_args, pages, state_slot, num_layers, projections=None):",
        original: "            _pilot_ranked_leaf(block, leaves, projections)",
        layout: layout + "\n        if projections is not None:\n"
                "            require(kv and width == 1 and tensor.ndim == 3 and str(tensor.dtype) == 'torch.bfloat16'\n"
                "                    and tensor.shape[1] == kv_args.kv_head_num and items[i] == tensor.shape[1] * tensor.shape[2] * 2)\n"
                "            projections[0].append([name, layer, transfer_ids[i], str(tensor.dtype),\n"
                "                                   [int(tensor.shape[1]) // 2, int(tensor.shape[2])], width, len(selected), items[i] // 2])",
        measure: "((content, location, leaves), reuse, prefix_location), projections = _pilot_ranked_received(",
        '{**event, "kind": "receive_before"': '{**event, **projections, "kind": "receive_before"',
        '{**event, "kind": "receive_after"': '{**event, **projections, "kind": "receive_after"',
    }
    for old, new in patches.items():
        if source.count(old) != (2 if old == measure else 1):
            raise ValueError("Unexpected ranked Decode measurement boundary")
        source = source.replace(old, new)
    return source + "\n\n" + inspect.getsource(_pilot_ranked_leaf) + "\n\n" + inspect.getsource(_pilot_ranked_received)


def build_site_decode_sources(originals, *, paged=False, ranked=False):
    """Generate two new task-owned files, refusing a different engine or an old trace candidate."""
    if (paged and ranked or type(originals) is not dict or set(originals) != set(ORIGINAL)
            or any(not isinstance(s, str) or len(s) > 2_000_000 for s in originals.values())
            or {n: hashlib.sha256(s.encode()).hexdigest() for n, s in originals.items()} != ORIGINAL):
        raise ValueError("Unsupported original SGLang Decode source")
    chat_anchor = "        return adapted_request, request\n"
    commit = "        decode_req.req.time_stats.set_wait_queue_entry_time()\n"
    if originals[CHAT].count(chat_anchor) != 1 or originals[DECODE].count(commit) != 1:
        raise ValueError("Unexpected SGLang Decode commit or route location")
    hooks = {CHAT: (chat_anchor, _ROUTE + chat_anchor), DECODE: (commit, commit + _COMMIT)}
    sources = {}
    for path, (old, new) in hooks.items():
        source = (originals[path].replace(old, new, 1) + "\n\n_pilot_site_pages = {}\n_pilot_site_loss = set()\n\n"
                  + inspect.getsource(_pilot_emit_site_decode))
        if path == DECODE:
            before = "            decode_req.kv_receiver.send_metadata(\n"
            after = "        self._commit_hicache_local_restore_to_req(decode_req)\n"
            if source.count(before) != 1 or source.count(after) != 1:
                raise ValueError("Unexpected Decode metadata advertisement or verification boundary")
            source = source.replace(before, "            _pilot_decode_before(self, decode_req, page_indices, "
                                    "state_indices, total_prefix_len)\n" + before)
            source = source.replace(after, "        _pilot_decode_after(self, decode_req, actual_room)\n" + after)
            source += "\n\n_pilot_site_measured = set()\n\n" + "\n\n".join(inspect.getsource(fn) for fn in
                        (_pilot_pd_content, _pilot_pd_ranges, _pilot_decode_active, _pilot_decode_mapping, _pilot_decode_before, _pilot_decode_after))
        if hashlib.sha256(source.encode()).hexdigest() != CANDIDATE[path]:
            raise ValueError("PD site Decode candidate differs from the published source pin")
        if paged and path == DECODE:
            after_args = "(\n            pool, args, pages, slot, queue.scheduler.model_config.num_hidden_layers, prefix_len, req.origin_input_ids)"
            changed = "        changed = sum(a != b for a, b in zip(leaves, original_leaves, strict=True))"
            patches = {
                "def _pilot_pd_content(pool, kv_args, pages, state_slot, num_layers):":
                    "def _pilot_pd_content(pool, kv_args, pages, state_slot, num_layers, request=None):",
                'leaves.append(hashlib.sha256(memoryview(block).cast("B")).digest())':
                    "_pilot_slice_leaf(block, leaves, request, len(pages), page_size)",
                "(content, location, leaves), reuse, prefix_location = _pilot_pd_ranges" + after_args:
                    "((content, location, leaves), reuse, prefix_location), token_content = _pilot_slice_received" + after_args,
                changed: "        event.update(token_content)\n" + changed}
            for old, new in patches.items():
                if source.count(old) != 1:
                    raise ValueError("Unexpected Decode page measurement boundary")
                source = source.replace(old, new)
            source += "\n\n" + inspect.getsource(_pilot_slice_leaf) + "\n\n" + inspect.getsource(_pilot_slice_received)
            if hashlib.sha256(source.encode()).hexdigest() != PAGED_AUX_SOURCES[path]:
                raise ValueError("Paged Decode observations differ from the reviewed source")
        if ranked and path == DECODE:
            source = _ranked_decode_source(source)
            if hashlib.sha256(source.encode()).hexdigest() != RANKED_AUX_SOURCES[path]:
                raise ValueError("Ranked Decode observations differ from the reviewed source")
        compile(source, path, "exec")
        sources[path] = source
    return sources


def read_engine_packet(receiver, *, sequenced=True):
    """Read one bounded Linux SOCK_DGRAM event with the sender identity supplied by the kernel."""
    if (receiver.family != socket.AF_UNIX or receiver.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_DGRAM
            or not receiver.getsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED)):
        raise ValueError("A dedicated credentialed Unix datagram receiver is required")
    raw, ancillary, flags, _ = receiver.recvmsg(2048, socket.CMSG_SPACE(12), socket.MSG_CMSG_CLOEXEC)
    credentials = []
    invalid = bool(flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC))
    for level, kind, data in ancillary:
        if level == socket.SOL_SOCKET and kind == socket.SCM_CREDENTIALS and len(data) == 12:
            credentials.append(struct.unpack("iII", data))
        else:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                fds = array.array("i")
                fds.frombytes(data[:len(data) // fds.itemsize * fds.itemsize])
                for fd in fds:
                    os.close(fd)
            invalid = True
    if invalid or len(credentials) != 1 or credentials[0][0] <= 0:
        raise ValueError("Unverified or truncated PD engine datagram")
    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("Duplicate PD event field")
        return result
    frame = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
    if not sequenced:
        if type(frame) is not dict or type(frame.get("seq")) is not int or frame["seq"] < 0:
            raise ValueError("Invalid Prefill diagnostic event")
        return {"pid": credentials[0][0], "uid": credentials[0][1], "event": frame}
    if (type(frame) is not dict or set(frame) != {"event", "sequence"} or type(frame["event"]) is not dict
            or type(frame["sequence"]) is not int or not 1 <= frame["sequence"] <= 512):
        raise ValueError("Invalid PD sender sequence or event")
    return {"pid": credentials[0][0], "uid": credentials[0][1], **frame}


def verify_sender_watermarks(frozen, packets, marks, *, allow_empty=False):
    slots = {frozen["route_pid"]: "route", **{pid: f"rank-{i}" for i, pid in enumerate(frozen["rank_pids"])}}
    counts = {slot: 0 for slot in slots.values()}
    for packet in packets:
        pid = packet.get("pid")
        if (type(pid) is not int or pid not in slots or type(packet.get("uid")) is not int
                or packet["uid"] != frozen["engine_uid"] or type(packet.get("sequence")) is not int
                or not 1 <= packet["sequence"] <= 512 or packet["sequence"] != counts[slots[pid]] + 1):
            raise ValueError("Unverified PD engine event credentials or sender sequence")
        counts[slots[pid]] += 1
    if type(marks) is not dict or set(marks) != set(counts):
        raise ValueError("Missing independent PD producer watermarks")
    for slot, count in counts.items():
        mark = marks[slot]
        if (type(mark) is not dict or set(mark) != {"attempts", "lost", "busy"}
                or type(mark["attempts"]) is not int or mark["attempts"] != count or not allow_empty and count == 0
                or mark["lost"] is not False or mark["busy"] is not False):
            raise ValueError("PD sender reported a gap, failed delivery or unfinished event")


def valid_received_head_slices(value, rank):
    if (type(value) is not list or len(value) != 2 or type(rank) is not int or rank not in (0, 1)
            or any(type(row) is not dict or set(row) != {"source_rank", "head_start", "head_end", "payload_sha256", "layout_sha256"}
                   or any(type(row[k]) is not int for k in ("source_rank", "head_start", "head_end"))
                   or any(type(row[k]) is not str or not re.fullmatch("[a-f0-9]{64}", row[k])
                          for k in ("payload_sha256", "layout_sha256")) for row in value)):
        return False
    width = value[0]["head_end"] - value[0]["head_start"]
    return (0 < width <= 16384 and value[0]["layout_sha256"] == value[1]["layout_sha256"]
            and all((row["source_rank"], row["head_start"], row["head_end"]) == (source, source * width, (source + 1) * width)
                    for source, row in enumerate(value, 2 * rank)))


def _receive_event(event, rank):
    fields = {"kind", "rank", "rid", "room", "input_tokens", "page_size", "aux_index", "content", "location_sha256"}
    after = event["kind"] == "receive_after"
    if after:
        fields |= {"changed_segments", "metadata_room"}
    if "received_head_slices" in event:
        if (event.get("page_size") != 1 or not valid_received_head_slices(event["received_head_slices"], rank)
                or "reused_prefix" in event or event.get("content", {}).get("state_buffers") != 0):
            raise ValueError("Invalid Decode head slice projections")
        fields.add("received_head_slices")
    if "request_payload_sha256" in event:
        tokens = {k:event.get(k) for k in ("input_tokens", "page_size", "request_payload_sha256")}
        if not after or "reused_prefix" in event or not valid_received_tokens(tokens, event.get("content")):
            raise ValueError("Invalid Decode request token content")
        fields.add("request_payload_sha256")
    reuse = event.get("reused_prefix", {})
    if (set(event) - {"receiver_mr", "receiver_queues", "receiver_route_pristine"} not in (fields, fields | {"reused_prefix", "prefix_location_sha256"})
            or "receiver_mr" in event and not valid_receiver(event["receiver_mr"], event["content"])
            or "receiver_queues" in event and ("receiver_mr" not in event or not valid_queues(event["receiver_queues"]))
            or "receiver_route_pristine" in event and (event["receiver_route_pristine"] is not True or "receiver_queues" in event or "receiver_mr" not in event)
            or "reused_prefix" in event and (not valid_reuse(reuse, event["content"])
                or reuse["page_size"] != event["page_size"] or reuse["input_tokens"] != event["input_tokens"]
                or type(event["prefix_location_sha256"]) is not str or not re.fullmatch("[a-f0-9]{64}", event["prefix_location_sha256"]))
            or type(event["rank"]) is not int or event["rank"] != rank
            or type(event["room"]) is not int or event["room"] <= 0
            or type(event["aux_index"]) is not int or event["aux_index"] < 0
            or not isinstance(event["rid"], str) or not 1 <= len(event["rid"]) <= 128
            or any(type(event[k]) is not int or not 1 <= event[k] <= 65536 for k in ("input_tokens", "page_size"))
            or not isinstance(event["location_sha256"], str) or not re.fullmatch("[a-f0-9]{64}", event["location_sha256"])
            or not valid_content(event["content"]) or event["content"]["pages"] !=
            (event["input_tokens"] - reuse.get("tokens", 0) + event["page_size"] - 1) // event["page_size"]
            or after and (type(event["metadata_room"]) is not int or event["metadata_room"] != event["room"]
                          or type(event["changed_segments"]) is not int
                          or not 0 <= event["changed_segments"] <= event["content"]["segments"])):
        raise ValueError("Invalid Decode receive interval")


def _received_content(events, sequence, commit, writes):
    observed = [(seq, e) for seq, e in events if e["room"] == commit["room"]]
    if len(observed) != 2:
        return {}
    (first, before), (last, after) = observed
    if (not first < last < sequence or before["kind"] != "receive_before" or after["kind"] != "receive_after"
            or before["rid"] != commit["rid"] or any(before[k] != after[k] for k in
            ("room", "rank", "rid", "location_sha256", "input_tokens", "page_size", "aux_index"))
            or any(before.get(k) != after.get(k) for k in ("reused_prefix", "prefix_location_sha256"))
            or any(not first < seq < sequence or e["aux_index"] != before["aux_index"] for seq, e in writes
                   if e["rank"] == commit["rank"] and e["room"] == commit["room"])
            or any(before["content"][k] != after["content"][k] for k in before["content"] if k != "payload_sha256")
            or before["content"]["payload_sha256"] == after["content"]["payload_sha256"]
            or after["changed_segments"] != after["content"]["segments"]):
        return {}
    result = {"received_content": after["content"], "received_location_sha256": after["location_sha256"]}
    if "received_head_slices" in before or "received_head_slices" in after:
        previous, current = before.get("received_head_slices"), after.get("received_head_slices")
        if (not previous or not current or any(not first < seq < last for seq, e in writes
                if e["rank"] == commit["rank"] and e["room"] == commit["room"])
                or any(any(a[k] != b[k] for k in ("source_rank", "head_start", "head_end", "layout_sha256"))
                       or a["payload_sha256"] == b["payload_sha256"] for a, b in zip(previous, current, strict=True))):
            return {}
        result["received_head_slices"] = current
    if "request_payload_sha256" in after:
        result["received_tokens"] = {k: after[k] for k in ("input_tokens", "page_size", "request_payload_sha256")}
    if "reused_prefix" in after:
        result["reused_prefix"] = after["reused_prefix"]
    if after.get("receiver_mr") and before.get("receiver_mr") == after["receiver_mr"]:
        result["receiver_mr"] = after["receiver_mr"]
        queues = after.get("receiver_queues")
        if queues and (before.get("receiver_queues") == queues or (
                before.get("receiver_route_pristine") and queues["peers"][0][2] == len(queues["peers"]))):
            result["receiver_queues"] = queues
    return result


def collect_site_decode(request, lookup_run, read_window):
    """Assemble a sealed observer-owned capture. The RPC cannot supply events or process identities.

    Before the probe, the observer verifies the loaded source and physical card order,
    enrolls live process generations, and starts recording read_engine_packet() on an
    exclusive run socket. read_window(frozen, marker) returns only that complete
    interval after the marked request. Missing/truncated intervals must raise.
    """
    scope = request.get("scope") or {}
    body = request.get("body") or {}
    if (request.get("protocol") != "pilot-pd-site-v1" or request.get("action") != "collect"
            or not re.fullmatch(r"[a-f0-9]{32}", str(request.get("nonce", ""))) or scope.get("role") != "decode"
            or set(body) != {"request_id", "engine_identity"} or not isinstance(body["request_id"], str)
            or not re.fullmatch(r"[a-f0-9]{32}", body["request_id"])):
        raise ValueError("Invalid PD Decode collection request")
    frozen = lookup_run(scope["task_id"], scope["run_id"])
    if (not frozen or frozen["scope"] != scope or frozen["acceptance_probe_id"] != body["request_id"]
            or frozen["engine_identity"] != body["engine_identity"] or frozen["loaded_sources"] not in DECODE_PINS
            or frozen["loaded_sources"] == RANKED_AUX_SOURCES and frozen.get("head_slice_sources") != RANKED_AUX_SOURCES):
        raise ValueError("PD Decode capture is outside the original instrumented engine")
    limits = [request.get("expires_at"), frozen.get("lease_deadline")]
    if any(type(t) not in (int, float) or not math.isfinite(t) or t <= time.time() for t in limits):
        raise ValueError("PD Decode capture deadline is invalid or expired")
    watch, role_pid = frozen["engine_watch"], frozen["route_pid"]
    validate_watch(watch)
    gpus, pids = frozen["gpu_ids"], frozen["rank_pids"]
    if (type(gpus) is not list or not 1 <= len(gpus) <= 8
            or any(type(i) is not int or not 0 <= i <= 127 for i in gpus) or len(set(gpus)) != len(gpus)
            or type(pids) is not list or len(pids) != len(gpus) or any(type(i) is not int for i in pids)
            or len(set(pids)) != len(pids) or type(role_pid) is not int or type(frozen["engine_uid"]) is not int
            or role_pid in pids or {role_pid, *pids} != set(watch["role_pids"])
            or type(frozen["parallel"]) is not dict or any(type(v) is not int for v in frozen["parallel"].values())
            or frozen["parallel"] != {"tp": len(gpus), "dp": 1, "pp": 1}):
        raise ValueError("PD Decode collection requires an observed TP-only device and process map")
    identity = observe_runtime(watch, frozen["engine_netns"])
    if identity != frozen["engine_identity"]:
        raise ValueError("Original PD engine generation changed")
    window = read_window(frozen, body["request_id"])
    if (window.get("engine_identity") != identity
            or window.get("scope") != scope or window.get("request_id") != body["request_id"]
            or window.get("complete") is not True or type(window.get("packets")) is not list
            or not 1 <= len(window["packets"]) <= (len(pids) + 1) * 512 or observe_runtime(watch, frozen["engine_netns"]) != identity):
        raise ValueError("PD engine capture interval or process generation changed")
    routes, commits, writes = [], [], []
    received = {pid: [] for pid in pids}
    verify_sender_watermarks(frozen, window["packets"], window.get("watermarks"))
    for packet in window["packets"]:
        event, pid = packet["event"], packet["pid"]
        if event.get("kind") == "route" and pid == role_pid and set(event) == {"kind", "marker", "room", "path"}:
            routes.append(event)
        elif (event.get("kind") == "committed" and pid in pids and set(event) == {
                "kind", "room", "metadata_room", "rank", "logical_gpu", "rid", "output_committed", "replayed", "fake", "aborted"}):
            commits.append((pids.index(pid), packet["sequence"], event))
        elif (event.get("kind") in ("receive_before", "receive_after") and pid in pids
              and frozen["loaded_sources"] in CONTENT_PINS
              and ("received_head_slices" in event) == (frozen["loaded_sources"] == RANKED_AUX_SOURCES)
              and ("request_payload_sha256" not in event or frozen["loaded_sources"] == PAGED_AUX_SOURCES)
              and ("receiver_mr" not in event or frozen["loaded_sources"] in RDMA_PINS)
              and (not isinstance(event.get("receiver_mr"), dict) or "state" not in event["receiver_mr"] or frozen["loaded_sources"] == RDMA_STATE_SOURCES)
              and (not {"receiver_queues", "receiver_route_pristine"}.intersection(event) or frozen["loaded_sources"] in RDMA_QUEUE_PINS)
              and ("reused_prefix" not in event or frozen["loaded_sources"] in (CANDIDATE, AUX_SOURCES, PAGED_AUX_SOURCES, *RDMA_PINS))):
            if type(event.get("receiver_queues")) is list:
                event = {**event, "receiver_queues": unpack_queues(event["receiver_queues"])}
            _receive_event(event, pids.index(pid))
            received[pid].append((packet["sequence"], event))
        elif (event.get("kind") == "aux_tcp_written" and pid in pids
              and frozen["loaded_sources"] in AUX_PINS):
            writes.append((packet["sequence"], pd_site_aux.received_buffer(event, pids.index(pid), ranked=frozen["loaded_sources"] == RANKED_AUX_SOURCES)))
        else:
            raise ValueError("PD event did not come from its original role process")
    marker = body["request_id"]
    matched = [e for e in routes if e["marker"] == marker]
    if (len(matched) != 1 or matched[0]["path"] != "/v1/chat/completions" or type(matched[0]["room"]) is not int
            or matched[0]["room"] <= 0 or sum(e["room"] == matched[0]["room"] for e in routes) != 1):
        raise ValueError("PD Decode request does not have a unique observed route")
    room = matched[0]["room"]
    common = {k: scope[k] for k in ("run_id", "review_digest", "server_id", "node_identity")}
    route = {**common, "role": "decode", "path": matched[0]["path"], "observed_marker": marker,
             "marker_source": "user", "bootstrap_room": room}
    ranks = {}
    for rank, sequence, event in commits:
        if event["room"] != room:
            continue
        if (rank in ranks or any(type(event[k]) is not int for k in ("rank", "logical_gpu", "room", "metadata_room"))
                or event["rank"] != rank or event["logical_gpu"] != rank or event["metadata_room"] != room
                or event["fake"] is not False or event["aborted"] is not False or event["replayed"] is not False
                or event["output_committed"] is not True
                or not isinstance(event["rid"], str) or not 1 <= len(event["rid"]) <= 128 or not event["rid"].strip()):
            raise ValueError("PD Decode commit lacks the original rank, output or metadata")
        ranks[rank] = {**common, "bootstrap_room": room, "request_id": marker, "rank": rank, "gpu_id": gpus[rank],
                       "engine_request_id": event["rid"], "status": "committed", "transfer_kind": "kv",
                       "metadata_valid": event["metadata_room"] == room, "fake": event["fake"], "aborted": event["aborted"],
                       **_received_content(received[pids[rank]], sequence, event, writes)}
    if set(ranks) != set(range(len(gpus))) or len({r["engine_request_id"] for r in ranks.values()}) != 1:
        raise ValueError("PD Decode commits are incomplete or refer to different requests")
    if time.time() >= min(limits):
        raise TimeoutError("PD Decode collection expired")
    result = {"engine_identity": identity, "route": route, "ranks": [ranks[i] for i in range(len(gpus))]}
    if "model_elf_sha256" in window:
        if (frozen["loaded_sources"] not in RDMA_PINS or window["model_elf_sha256"] != frozen.get("native_elf_sha256")
                or not isinstance(window["model_elf_sha256"], str) or not re.fullmatch("[0-9a-f]{64}", window["model_elf_sha256"])):
            raise ValueError("Decode process evidence differs from the prelaunch library pin")
        result["model_elf_sha256"] = window["model_elf_sha256"]
        if "receiver_vf" in window:
            from .rdma_topology import sender_vf_profile

            if frozen["loaded_sources"] not in RDMA_QUEUE_PINS or window["receiver_vf"] != sender_vf_profile(frozen.get("rdma_receiver_vf")):
                raise ValueError("Receiver VF differs from the original model registration")
            result["receiver_vf"] = window["receiver_vf"]
    if frozen["loaded_sources"] in AUX_PINS:
        result["aux_tcp_writes"] = [event for _, event in writes if event["room"] == room]
    return result
