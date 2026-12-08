"""Observe TCP auxiliary buffers after the pinned Mooncake reader has copied them."""

import hashlib
import inspect
import re

CONNECTOR = "srt/disaggregation/mooncake/conn.py"
CODEC = "srt/disaggregation/common/utils.py"
ORIGINAL_CONNECTOR = "c149d3444cacb94604fc296b4429dd9a082f7b8c2453761af1e74f7396ab8f31"
ORIGINAL_CODEC = "bd884629d5f2ad946a19038b0287562d7a84cc2bce87a766d25372fc7b9771be"
RECEIVER_PIN = "a7743cb1389430cfacd556af95cf9891e6fd728c29d216dc7be1cc712545d90c"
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


def build_receiver(original):
    if (type(original) is not str or hashlib.sha256(original.encode()).hexdigest() != ORIGINAL_CONNECTOR
            or original.count(_COPY) != 1):
        raise ValueError("Unsupported Mooncake auxiliary receiver source")
    source = original.replace(_COPY, _COPY + "        _pilot_aux_written(self, room, buffer_index, aux_index, data)\n", 1)
    source += "\n\n" + inspect.getsource(_pilot_aux_written)
    if hashlib.sha256(source.encode()).hexdigest() != RECEIVER_PIN:
        raise ValueError("Mooncake auxiliary receiver differs from its published pin")
    compile(source, CONNECTOR, "exec")
    return source


def received_buffer(event, rank):
    if (set(event) != FIELDS | {"kind"} or event["kind"] != "aux_tcp_written"
            or any(type(event[k]) is not int for k in FIELDS - {"payload_sha256"})
            or event["rank"] != rank or not 0 <= rank < 8 or event["room"] <= 0 or event["aux_index"] < 0
            or not 0 <= event["buffer_index"] < event["buffer_count"] <= 128
            or not 0 < event["payload_bytes"] <= 16 * 1024**2
            or type(event["payload_sha256"]) is not str or not re.fullmatch("[0-9a-f]{64}", event["payload_sha256"])):
        raise ValueError("Invalid auxiliary destination buffer receipt")
    return {k: event[k] for k in sorted(FIELDS)}
