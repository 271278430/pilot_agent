"""GPU trace aggregation is bounded and does not equate duration with wall time."""

import gzip
import hashlib
import io
import json
import sys

import pytest

from pilot_infra import operator_trace, stream_trace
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


@pytest.mark.parametrize(("chunk_size", "escaped"), [(1, True), (1, False), (7, False), (32768, False)])
def test_streaming_ranking_matches_complete_gpu_aggregation_at_byte_boundaries(monkeypatch, chunk_size, escaped):
    monkeypatch.setattr(stream_trace, "CHUNK_BYTES", chunk_size)
    events = [
        {"ph": "X", "cat": "kernel", "name": '归一化😀"\\', "dur": 2.125},
        {"ph": "X", "cat": "kernel", "name": '归一化😀"\\', "dur": 3.875},
        {"ph": "X", "cat": "gpu_memcpy", "name": "copy", "dur": 6},
        {"ph": "X", "cat": "gpu_memset", "name": "fill", "dur": 2e-2},
        {"ph": "X", "cat": "cpu_op", "name": "cuda_launch", "args": {"cat": "kernel", "name": "forged", "dur": 900}},
        {"ph": "B", "cat": "kernel", "name": "ignored", "dur": 999},
        [{"ph": "X", "cat": "kernel", "name": "nested", "dur": 999}],
        None,
    ]
    doc = {"nested": {"traceEvents": events}, "traceEvents": events, "ignored": [1, [2]]}
    raw = json.dumps(doc, ensure_ascii=escaped).encode()
    ranking = stream_trace.ranking_trace(io.BytesIO(raw), len(raw), 3)
    assert ranking == {"analysis_scope": stream_trace.PROTOCOL, "expanded_bytes": len(raw), "event_count": 8,
                       "summary": operator_trace.summarize_document(doc, 3), "observed_run_modules": []}


@pytest.mark.parametrize(("tail", "code"), [
    (b'}', "invalid_json"), (b'', "invalid_json"), (b']}{}', "invalid_json"), (b'],"traceEvents":[]}', "invalid_json"),
    (b'], "z":"\xff"}', "invalid_json"),
    (br',{"ph":"X","cat":"kernel","name":"\ud800","dur":4}]}', "invalid_json"),
    (b',{"ph":"X","cat":"kernel","name":"foo","dur":4,"dur":5}]}', "invalid_json"),
    (b',{"ph":"X","cat":"kernel","name":"foo","dur":0}]}', "invalid_gpu_event"),
    (b',{"ph":"X","cat":"kernel","name":{"name":"fake"},"dur":5}]}', "invalid_gpu_event"),
    (b',{"ph":"X","cat":"kernel","name":"foo","dur":true}]}', "invalid_gpu_event"),
])
def test_streaming_ranking_rejects_incomplete_or_ambiguous_evidence(tail, code):
    raw = b'{"traceEvents":[{"ph":"X","cat":"kernel","name":"valid","dur":2}' + tail
    with pytest.raises(operator_trace.TraceEvidenceError) as failure:
        stream_trace.ranking_trace(io.BytesIO(raw), len(raw))
    assert failure.value.diagnostic["code"] == code


@pytest.mark.parametrize(("area", "limit", "code"), [
    ("CHUNK_BYTES", 1, "number_limit"), ("MAX_STRING_BYTES", 10, "string_limit"),
    ("MAX_DEPTH", 3, "depth_limit"), ("MAX_EVENT_TOKENS", 7, "event_field_limit"),
    ("MAX_STREAM_EVENTS", 1, "event_limit"), ("MAX_GROUPS", 1, "group_limit"), ("MAX_GROUP_NAME_BYTES", 6, "group_name_limit"),
])
def test_streaming_ranking_rejects_resource_limits_instead_of_returning_partial_groups(monkeypatch, area, limit, code):
    monkeypatch.setattr(operator_trace if area == "MAX_GROUPS" else stream_trace, area, limit)
    events = [{"cat": "kernel", "ph": "X", "name": k, "dur": 2, "args": [[1]]} for k in ("first", "second")]
    raw = json.dumps({"traceEvents": events, "padding": "x" * 11}).encode()
    if code == "number_limit":
        raw = raw[:-1] + b',"number":' + b"2" * 257 + b"}"
    with pytest.raises(operator_trace.TraceEvidenceError) as failure:
        stream_trace.ranking_trace(io.BytesIO(raw), len(raw))
    assert failure.value.diagnostic["code"] == code


@pytest.mark.parametrize("bad", ["crc", "truncated", "trailing"])
def test_offline_ranking_validates_gzip_through_the_final_event(tmp_path, bad):
    path = tmp_path / "rank.json.gz"
    raw = b'{"traceEvents":[{"ph":"X","cat":"kernel","name":"valid","dur":2}]}'
    packed = gzip.compress(raw)
    path.write_bytes({"crc": packed[:-8] + bytes([packed[-8] ^ 1]) + packed[-7:],
                      "truncated": packed[:-2], "trailing": packed + b"bad"}[bad])
    with pytest.raises(operator_trace.TraceEvidenceError) as failure:
        stream_trace.offline_ranking(path)
    assert failure.value.diagnostic == {"code": "invalid_compression"}


def test_service_ranking_cli_replays_more_than_16_mib_with_exact_counts(tmp_path, monkeypatch, capsys):
    path = tmp_path / "rank-00.json.gz"
    events = 100_001
    entry = json.dumps({"cat": "kernel", "ph": "X", "name": "norm", "dur": 2.5, "args": {"padding": "x" * 110}}).encode()
    batch = (entry + b",") * 1000
    with gzip.open(path, "wb") as source:
        source.write(b'{"traceEvents":[')
        for _ in range(100):
            source.write(batch)
        source.write(entry + b"]}")
    monkeypatch.setattr(sys, "argv", ["operator_trace", str(path), "--service-ranking", "--top", "1"])
    operator_trace.main()
    report = json.loads(capsys.readouterr().out)
    assert MAX_TRACE_BYTES < report["expanded_bytes"] == len(b'{"traceEvents":[]}') + len(entry) * events + events - 1
    assert report["bytes"] == path.stat().st_size and report["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert report["analysis_scope"] == stream_trace.PROTOCOL and report["event_count"] == events
    assert report["summary"]["top"] == [{"category": "kernel", "name": "norm", "count": events, "total_us": events * 2.5,
                                         "mean_us": 2.5, "share_percent": 100}]
    assert report["observed_run_modules"] == [] and "operator_shapes" not in report["summary"]


def test_missing_host_stream_parser_returns_an_actionable_diagnostic(monkeypatch):
    monkeypatch.setitem(sys.modules, "ijson", None)
    with pytest.raises(operator_trace.TraceEvidenceError) as failure:
        stream_trace.ranking_trace(io.BytesIO(), 1024)
    assert failure.value.diagnostic == {"code": "parser_unavailable"}


@pytest.mark.parametrize(("ranks", "worlds", "kernels", "expected", "status"), [
    ([1, 0], [2, 2], [1, 2], 2, "compute_kernels_observed"),
    ([1, 0], [2, 2], [1, 0], 2, "compute_kernels_missing"),
    ([0, 0], [2, 2], [1, 2], 2, "rank_coverage_unverified"),
    ([0], [2], [1], 2, "rank_coverage_unverified"),
    ([0, 1], [1, 2], [1, 2], 2, "rank_coverage_unverified"),
    ([None, None], [None, None], [2, 1], 2, "rank_coverage_unverified"),
])
def test_service_compute_coverage_requires_a_timed_device_kernel_on_every_bound_rank(tmp_path, ranks, worlds, kernels, expected, status):
    traces = []
    for i, (rank, world, count) in enumerate(zip(ranks, worlds, kernels, strict=True)):
        events = [{"cat": c, "ph": "X", "name": n, "dur": 3} for c, n in [
            ("privateuse1_runtime", "musaLaunchKernel"), ("privateuse1_driver", "musaDriverGetVersion"),
            ("gpu_user_annotation", "forward"), ("cpu_op", "aten::mm"), ("gpu_memcpy", "copy")]]
        events.extend([{"cat": "kernel", "ph": "X", "name": "device_matmul", "dur": 2}] * count)
        document = {"traceEvents": events}
        if rank is not None:
            document["distributedInfo"] = {"rank": rank, "world_size": world}
        path = tmp_path / f"rank-{i:02}.json.gz"
        path.write_bytes(gzip.compress(json.dumps(document).encode()))
        report = stream_trace.offline_ranking(path)
        assert report["compute_kernel_observed_in_file"] is bool(count)
        assert report["activity"]["host_kernel_launches"] == report["activity"]["gpu_annotations"] == report["activity"]["transfers"] == 1
        assert report["summary"]["kernel_events"] == count
        counts = operator_trace.activity_counts()
        assert operator_trace.summarize_document(document, 10, activity=counts) == report["summary"]
        assert counts == report["activity"]
        traces.append({"file": path.name, **report})
    coverage = operator_trace.kernel_coverage(traces, expected)
    assert coverage["status"] == status
    if status == "compute_kernels_missing":
        assert coverage["next_step"] == "profile_known_device_kernel" and "correlation ID" in coverage["next_action"]


def test_host_launches_and_annotations_only_remain_inspectable_without_device_time(tmp_path):
    path = tmp_path / "single.json"
    path.write_text(json.dumps({"traceEvents": [{"cat": cat, "ph": "X", "name": name, "dur": 83} for cat, name in
                              [("cuda_runtime", "cudaLaunchKernel"), ("user_annotation", "forward")]]}))
    review = stream_trace.offline_ranking(path)
    assert review["compute_kernel_observed_in_file"] is False
    assert review["summary"]["event_duration_us"] == 0 and not review["summary"]["top"]
    assert review["activity"]["host_kernel_launches"] == review["activity"]["user_annotations"] == 1
