"""Observe TCP auxiliary buffers after the pinned Mooncake reader has copied them."""

import hashlib
import inspect
import re

CONNECTOR = "srt/disaggregation/mooncake/conn.py"
CODEC = "srt/disaggregation/common/utils.py"
ORIGINAL_CONNECTOR = "c149d3444cacb94604fc296b4429dd9a082f7b8c2453761af1e74f7396ab8f31"
ORIGINAL_CODEC = "bd884629d5f2ad946a19038b0287562d7a84cc2bce87a766d25372fc7b9771be"
RECEIVER_PIN = "a7743cb1389430cfacd556af95cf9891e6fd728c29d216dc7be1cc712545d90c"
RANKED_RECEIVER_PIN = "6b3f32ecc1b1e9a537ed8b04652a9ec816ad0de63c55528278f8aa496fb78369"
FIELDS = {"room", "rank", "buffer_index", "aux_index", "buffer_count", "payload_bytes", "payload_sha256"}


def _pilot_aux_written(manager, room, buffer_index, aux_index, data):
    # Called only after the original deserialize_data_to_buffer returned. Import
    # the rank's existing emitter so its counter and lock are shared with commits.
    try:
        import hashlib

        from sglang.srt.disaggregation.decode import _pilot_emit_site_decode

        rank = int(manager.attn_tp_rank)
        sizes = manager.kv_args.aux_item_lens
        count = len(manager.kv_args.aux_data_ptrs)
        complete = (0 <= rank < 8 and rank == int(manager.kv_args.gpu_id)
                    and 0 < count == len(sizes) <= 128 and 0 <= buffer_index < count
                    and room > 0 and aux_index >= 0 and isinstance(data, bytes)
                    and 0 < len(data) == int(sizes[buffer_index]) <= 16 * 1024**2)
        event = None
        if complete:
            event = {"kind": "aux_tcp_written", "rank": rank, "room": room, "buffer_index": buffer_index,
                     "aux_index": aux_index, "buffer_count": count, "payload_bytes": len(data),
                     "payload_sha256": hashlib.sha256(data).hexdigest()}
        _pilot_emit_site_decode("rank-" + str(rank), event)
    except Exception:
        pass


_COPY = """        AuxDataCodec.deserialize_data_to_buffer(
            self.kv_args, buffer_index, aux_index, data
        )
"""


def _pilot_ranked_aux_fields(manager, msg):
    if (len(msg) != 7 or msg[0] != b"AUX_DATA" or not all(type(part) is bytes for part in msg)
            or not all(0 < len(part) <= 20 and part.isdigit() for part in msg[1:4])
            or len(msg[4]) != 4 or len(msg[6]) != 2 or msg[6][0] != 1):
        return
    room, buffer_index, aux_index = map(int, msg[1:4])
    source_rank = msg[6][1]
    args = manager.kv_args
    count = len(args.aux_data_ptrs)
    if (manager.attn_tp_size != 2 or source_rank >= 4 or source_rank // 2 != manager.attn_tp_rank
            or args.gpu_id != manager.attn_tp_rank or room <= 0 or not 0 <= buffer_index < count <= 128
            or not count == len(args.aux_item_lens) == len(args.aux_data_lens)):
        return
    data = msg[5]
    size = args.aux_item_lens[buffer_index]
    if (not 0 < len(data) == size == int.from_bytes(msg[4], "big") <= 16 * 1024**2
            or args.aux_data_ptrs[buffer_index] <= 0 or (aux_index + 1) * size > args.aux_data_lens[buffer_index]):
        return
    return room, buffer_index, aux_index, data, source_rank


def build_receiver(original, *, ranked=False):
    if (type(original) is not str or hashlib.sha256(original.encode()).hexdigest() != ORIGINAL_CONNECTOR
            or original.count(_COPY) != 1):
        raise ValueError("Unsupported Mooncake auxiliary receiver source")
    source = original.replace(_COPY, _COPY + "        _pilot_aux_written(self, room, buffer_index, aux_index, data)\n", 1)
    source += "\n\n" + inspect.getsource(_pilot_aux_written)
    if hashlib.sha256(source.encode()).hexdigest() != RECEIVER_PIN:
        raise ValueError("Mooncake auxiliary receiver differs from its published pin")
    if ranked:
        start = source.index('        room = int(msg[1].decode("ascii"))', source.index("    def _handle_aux_data("))
        end = source.index(_COPY, start)
        source = source[:start] + (
            "        fields = _pilot_ranked_aux_fields(self, msg)\n"
            "        if fields is None:\n"
            "            from sglang.srt.disaggregation.decode import _pilot_emit_site_decode\n"
            '            _pilot_emit_site_decode("rank-" + str(self.attn_tp_rank), None)\n'
            "            return\n"
            "        room, buffer_index, aux_index, data, source_rank = fields\n\n"
        ) + source[end:]
        source = source.replace("buffer_index, aux_index, data):", "buffer_index, aux_index, data, source_rank):")
        source = source.replace("_pilot_aux_written(self, room, buffer_index, aux_index, data)",
                                "_pilot_aux_written(self, room, buffer_index, aux_index, data, source_rank)")
        source = source.replace('event = {"kind": "aux_tcp_written",', 'event = {"kind": "aux_tcp_written", "source_rank": source_rank,')
        source += "\n\n" + inspect.getsource(_pilot_ranked_aux_fields)
        if hashlib.sha256(source.encode()).hexdigest() != RANKED_RECEIVER_PIN:
            raise ValueError("Ranked Mooncake auxiliary receiver differs from its published pin")
    compile(source, CONNECTOR, "exec")
    return source


def received_buffer(event, rank, *, ranked=False):
    if (set(event) != FIELDS | {"kind"} | ({"source_rank"} if ranked else set()) or event["kind"] != "aux_tcp_written"
            or ranked and (type(event["source_rank"]) is not int or not 0 <= event["source_rank"] < 4 or event["source_rank"] // 2 != rank)
            or any(type(event[k]) is not int for k in FIELDS - {"payload_sha256"})
            or event["rank"] != rank or not 0 <= rank < 8 or event["room"] <= 0 or event["aux_index"] < 0
            or not 0 <= event["buffer_index"] < event["buffer_count"] <= 128
            or not 0 < event["payload_bytes"] <= 16 * 1024**2
            or type(event["payload_sha256"]) is not str or not re.fullmatch("[0-9a-f]{64}", event["payload_sha256"])):
        raise ValueError("Invalid auxiliary destination buffer receipt")
    return {k: event[k] for k in sorted(set(event) - {"kind"})}
