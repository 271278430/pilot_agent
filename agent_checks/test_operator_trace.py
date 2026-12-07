"""GPU trace aggregation is bounded and does not equate duration with wall time."""

import gzip
import json

import pytest

from pilot_infra.operator_trace import MAX_TRACE_BYTES, summarize_trace


@pytest.mark.parametrize("compressed", [False, True])
def test_groups_gpu_events_and_ignores_cpu_or_invalid_events(tmp_path, compressed):
    document = {"traceEvents": [
        {"cat": "kernel", "ph": "X", "name": "rms", "dur": 4},
        {"cat": "kernel", "ph": "X", "name": "rms", "dur": 6},
        {"cat": "gpu_memcpy", "ph": "X", "name": "copy", "dur": 5},
        {"cat": "cpu_op", "ph": "X", "name": "cpu", "dur": 999},
        {"cat": "kernel", "ph": "B", "name": "ignored", "dur": 9},
        {"cat": "kernel", "ph": "X", "name": "invalid", "dur": float("nan")},
    ]}
    raw = json.dumps(document).encode()
    path = tmp_path / ("trace.json.gz" if compressed else "trace.json")
    path.write_bytes(gzip.compress(raw) if compressed else raw)
    result = summarize_trace(path, 1)
    assert result["event_duration_us"] == 15
    assert result["distinct_groups"] == 2 and result["invalid_gpu_events"] == 1
    assert result["top"][0]["name"] == "rms" and result["top"][0]["mean_us"] == 5
    assert result["top"][0]["share_percent"] == pytest.approx(200 / 3)
    assert "not wall time" in result["limitation"]


def test_rejects_empty_traces_invalid_limits_and_decompression_bombs(tmp_path):
    path = tmp_path / "trace.json.gz"
    path.write_bytes(gzip.compress(b" " * (MAX_TRACE_BYTES + 1)))
    with pytest.raises(ValueError, match="size limit"):
        summarize_trace(path)
    path.write_bytes(gzip.compress(b'{"traceEvents":[]}'))
    with pytest.raises(ValueError, match="No valid GPU"):
        summarize_trace(path)
    with pytest.raises(ValueError, match="top"):
        summarize_trace(path, True)
