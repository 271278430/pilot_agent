"""Destination copies and request-bound receipts for Mooncake TCP auxiliary data."""

import hashlib
import json
import sys
import types

import pytest

from pilot_infra import pd_site_aux as aux
from pilot_infra import pd_site_decode as decode
from tests.test_pd_site_decode import capture as capture


def exercise_receiver(connector, codec):
    """Run the pinned receiver on bounded CPU buffers, with an event sink in place of the rank socket."""
    import ast
    import ctypes
    import hashlib
    import logging
    import struct
    import sys
    import types

    def method(source, kind, name):
        tree = ast.parse(source)
        item, = (node for node in ast.walk(tree) if isinstance(node, kind) and node.name == name)
        return ast.unparse(item)

    events = []
    module = types.ModuleType("sglang.srt.disaggregation.decode")
    module._pilot_emit_site_decode = lambda slot, event: events.append((slot, event))
    key = module.__name__
    previous = sys.modules.get(key)
    sys.modules[key] = module
    try:
        scope = {"ctypes": ctypes, "struct": struct, "List": list, "logger": logging.getLogger("aux-copy-qa")}
        exec(method(codec, ast.ClassDef, "AuxDataCodec"), scope)
        exec(method(connector, ast.FunctionDef, "_pilot_aux_written"), scope)
        exec(method(connector, ast.FunctionDef, "_handle_aux_data"), scope)
        buffers = [ctypes.create_string_buffer(8), ctypes.create_string_buffer(8)]
        args = types.SimpleNamespace(aux_data_ptrs=[ctypes.addressof(b) for b in buffers], aux_item_lens=[4, 4], gpu_id=0)
        manager = types.SimpleNamespace(attn_tp_rank=0, kv_args=args)
        for i, contents in enumerate((b"ABCD", b"WXYZ")):
            frame = [b"AUX_DATA", b"741", str(i).encode(), b"1", struct.pack(">I", 4), contents]
            scope["_handle_aux_data"](manager, frame)
            assert buffers[i].raw == bytes(4) + contents
            slot, event = events[-1]
            assert slot == "rank-0" and event == {
                "kind": "aux_tcp_written", "rank": 0, "room": 741, "buffer_index": i, "aux_index": 1,
                "buffer_count": 2, "payload_bytes": 4, "payload_sha256": hashlib.sha256(contents).hexdigest()}
        count = len(events)
        scope["_handle_aux_data"](manager, [b"AUX_DATA", b"741", b"0", b"0", struct.pack(">I", 8), b"bad!"])
        assert count == len(events) and buffers[0].raw == bytes(4) + b"ABCD"
        return {"destination_copies": count, "bad_length_rejected": True}
    finally:
        if previous is None:
            sys.modules.pop(key)
        else:
            sys.modules[key] = previous


@pytest.mark.parametrize("defect", ["valid", "unknown_codec", "legacy", "foreign_pid", "bool_length", "foreign_room", "payload_leak"])
@pytest.mark.parametrize("pins", [decode.AUX_SOURCES, decode.RDMA_PAIR_SOURCES], ids=["tcp", "rdma"])
def test_only_confirmed_rank_writes_from_loaded_codec_are_returned(capture, defect, pins):
    _, frozen, window, collect = capture
    frozen["loaded_sources"] = dict(pins)
    data = b"local synthetic auxiliary bytes"
    event = {"kind": "aux_tcp_written", "room": 12, "rank": 0, "buffer_index": 0, "aux_index": 3,
             "buffer_count": 1, "payload_bytes": len(data), "payload_sha256": hashlib.sha256(data).hexdigest()}
    extra = {**window["packets"][1], "sequence": 2, "event": event}
    window["watermarks"]["rank-0"]["attempts"] = 2
    if defect == "legacy":
        frozen["loaded_sources"] = dict(decode.CANDIDATE)
    elif defect == "unknown_codec":
        frozen["loaded_sources"][aux.CODEC] = "0" * 64
    elif defect == "foreign_pid":
        extra["pid"] = 1
    elif defect == "bool_length":
        event["payload_bytes"] = True
    elif defect == "foreign_room":
        event["room"] = 51
    elif defect == "payload_leak":
        event["payload"] = data.decode()
    window["packets"].append(extra)
    if defect in {"valid", "foreign_room"}:
        result = collect()
        expected = [{k: v for k, v in event.items() if k != "kind"}] if defect == "valid" else []
        assert result["aux_tcp_writes"] == expected and data.decode() not in json.dumps(result)
    else:
        with pytest.raises(ValueError):
            collect()


def test_uninstrumented_or_invalid_copy_has_no_positive_receipt(monkeypatch):
    module = types.ModuleType("sglang.srt.disaggregation.decode")
    events = []
    module._pilot_emit_site_decode = lambda slot, event: events.append((slot, event))
    monkeypatch.setitem(sys.modules, module.__name__, module)
    args = types.SimpleNamespace(gpu_id=1, aux_item_lens=[8], aux_data_ptrs=[123])
    manager = types.SimpleNamespace(attn_tp_rank=1, kv_args=args)
    aux._pilot_aux_written(manager, 7, 0, 0, b"short")
    assert events == [("rank-1", None)]
    with pytest.raises(ValueError, match="Unsupported"):
        aux.build_receiver("# other source")
