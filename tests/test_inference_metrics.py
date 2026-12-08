import json
import time
from copy import deepcopy
from types import SimpleNamespace
from uuid import UUID

import httpx
import pytest

from pilot_infra.inference_http import request
from pilot_infra.metrics import compare_measurements, summarize, target_assessment


@pytest.mark.parametrize("defect", ["none", "select_new_target", "target_changed", "missing_raw", "tampered_rate", "missing_ttft",
                                   "dropped_summary", "failed_request", "warmup_only"])
def test_slo_comparison_recomputes_goodput_for_the_same_approved_target_and_timed_requests(defect):
    matrix = {"input_lengths": [64], "concurrency": [2], "requests_per_case": 2}
    def run(name, times, elapsed):
        raw = [{"ok": True, "ttft_ms": t, "output_tokens": 8} for t in times]
        case = {"input_length": 64, "concurrency": 2, "input_payload_digests": ["a" * 64, "b" * 64],
                "warmup": [{"ok": True, "ttft_ms": 1}], "rows": raw, **summarize(raw, elapsed, ttft_slo_ms=100)}
        return {"candidate_id": name, "job_id": name, "gates": {"quality": True}, "cases": [case]}
    a, b = run("first", [70, 110], 2), run("second", [10, 100], 2.5)
    c = b["cases"][0]
    if defect == "target_changed":
        c["ttft_goodput"]["ttft_slo_ms"] = 99
    elif defect == "tampered_rate":
        c["ttft_goodput"]["requests_per_second"] = 1
    elif defect == "missing_raw":
        del c["rows"]
    elif defect == "missing_ttft":
        c["rows"][1]["ttft_ms"] = None
    elif defect == "dropped_summary":
        del c["ttft_goodput"]
    elif defect == "failed_request":
        c["rows"][0]["ok"] = False
    elif defect == "warmup_only":
        c["warmup"], c["rows"] = c["rows"], []
    verdict = compare_measurements(a, b, matrix, ttft_slo_ms=90 if defect == "select_new_target" else 100)
    if defect == "none":
        pair = verdict["cases"][0]["ttft_goodput"]
        assert verdict["status"] == "paired_observation" and pair["met"] == {"baseline": 1, "candidate": 2}
        assert pair["ttft_slo_ms"] == 100 and pair["requests_per_second"] == pytest.approx({"baseline": .5, "candidate": .8, "delta": .3})
    else:
        assert verdict["status"] == "not_comparable" and verdict["reason"] == "ttft_goodput_unconfirmed" and not verdict["cases"]


@pytest.mark.parametrize("defect", ["none", "remote_role", "legacy", "count_only", "device_changed", "bad_ids", "duplicate_ids",
                                   "bool_id", "unverified", "restarted", "missing_duration", "different_runtime"])
def test_gpu_allocation_budget_needs_frozen_devices_and_measured_wall_time(defect):
    from pilot_infra.metrics import allocated_gpu_count, gpu_seconds_per_success

    ids = [7, 4]
    identity = {"passed": True, "runtime": "docker", "checks": {"devices": True}}
    case = {"input_length": 64, "concurrency": 2, "input_payload_digests": ["a" * 64, "b" * 64],
            "attempted": 2, "successful": 2, "metric_samples": {"ttft": 2}, "ttft_p95_ms": 10, "output_tokens_per_second": 3,
            "elapsed_seconds": 2}
    a = {"candidate_id": "a", "job_id": "job-a", "gates": {"quality": True, "identity": True}, "identity": identity, "cases": [case]}
    b = deepcopy(a)
    b.update(candidate_id="b", job_id="job-b")
    b["cases"][0]["elapsed_seconds"] = 1.5
    if defect == "remote_role":
        b["identity"].update(runtime="remote-docker", gpu_ids=ids)
    elif defect == "legacy":
        b.pop("identity")
    elif defect == "count_only":
        b["identity"].update(runtime="remote-docker", gpu_count=2)
    elif defect == "device_changed":
        b["identity"].update(runtime="remote-docker", gpu_ids=[7, 3])
    elif defect == "bad_ids":
        ids = [-1, 4]
    elif defect == "duplicate_ids":
        ids = [7, 7]
    elif defect == "bool_id":
        ids = [1, 4]
        b["identity"].update(runtime="remote-docker", gpu_ids=[True, 4])
    elif defect == "unverified":
        b["identity"]["checks"]["devices"] = False
    elif defect == "restarted":
        b["gates"]["identity"] = False
    elif defect == "missing_duration":
        b["cases"][0].pop("elapsed_seconds")
    elif defect == "different_runtime":
        b["identity"]["runtime"] = "process"
    matrix = {"input_lengths": [64], "concurrency": [2], "requests_per_case": 2}
    paired = compare_measurements(a, b, matrix, gpu_ids=ids)["cases"][0]
    if defect in ("none", "remote_role"):
        assert paired["allocated_gpu_count"] == 2
        assert paired["gpu_seconds_per_success"] == {"baseline": 2, "candidate": 1.5, "delta": -.5}
    else:
        assert "gpu_seconds_per_success" not in paired and "allocated_gpu_count" not in paired
    assert gpu_seconds_per_success({"elapsed_seconds": 2, "successful": 0}, allocated_gpu_count(identity, ids)) is None


@pytest.mark.parametrize("defect, reason", [
    (None, None), ("quality", "quality_gate_failed"), ("payload", "unmatched_input_payloads"),
    ("short", "incomplete_measurements"), ("missing", "missing_metric"), ("dropped", "workload_matrix_mismatch"),
    ("protocol", "metrics_protocol_mismatch")])
def test_comparison_aligns_cases_and_never_ranks_unpaired_or_incomplete_data(defect, reason):
    workload = {"input_lengths": [64, 256], "concurrency": [1], "requests_per_case": 2}
    cases = [{"input_length": length, "concurrency": 1, "attempted": 2, "successful": 2, "metric_samples": {"ttft": 2},
              "input_payload_digests": ["a" * 64, "b" * 64], "ttft_p95_ms": 14, "output_tokens_per_second": 50}
             for length in workload["input_lengths"]]
    a = {"candidate_id": "c1", "job_id": "first", "cases": cases, "gates": {"quality": True}}
    b = {**deepcopy(a), "candidate_id": "c2", "job_id": "second"}
    b["cases"].reverse()
    b["cases"][1].update(ttft_p95_ms=10, output_tokens_per_second=57)
    if defect == "quality":
        b["gates"]["quality"] = False
    elif defect == "payload":
        b["cases"][0]["input_payload_digests"].reverse()
    elif defect == "short":
        b["cases"][1]["metric_samples"]["ttft"] = 1
    elif defect == "missing":
        b["cases"][0].pop("output_tokens_per_second")
    elif defect == "dropped":
        b["cases"].pop()
    elif defect == "protocol":
        a["metrics_protocol"] = "pilot-client-inference-metrics-v1"
        b["metrics_protocol"] = "pilot-client-inference-metrics-v2"
    result = compare_measurements(a, b, workload)
    assert result["reason"] == reason
    if reason:
        assert result["status"] == "not_comparable" and not result["cases"]
    else:
        assert result["status"] == "paired_observation"
        assert result["cases"][0]["input_length"] == 64
        assert result["cases"][0]["ttft_p95_ms"] == {"baseline": 14, "candidate": 10, "delta": -4}
        assert result["cases"][0]["output_tokens_per_second"]["delta"] == 7


@pytest.mark.parametrize(("path", "native", "payload"), [
    ("/v1/chat/completions", False, {"messages": []}),
    ("/v1/chat/completions", False, {"user": "existing-user"}),
    ("/v1/completions", False, {"prompt": [42]}),
    ("/generate", True, {"input_ids": [42]}),
])
def test_client_request_ids_match_receipts_for_success_and_failure(monkeypatch, path, native, payload):
    calls = []
    frames = ('data: {"text":"OK","meta_info":{"completion_tokens":1}}' if native else
              'data: {"choices":[{"text":"OK"}],"usage":{"completion_tokens":1}}')
    def handler(req):
        calls.append((req.headers["x-request-id"], json.loads(req.content)))
        return httpx.Response(200 if len(calls) == 1 else 503, text=frames + "\n\ndata: [DONE]\n\n")

    original = httpx.AsyncClient
    transport = httpx.MockTransport(handler)
    monkeypatch.setattr("pilot_infra.inference_http.httpx.AsyncClient",
                        lambda **kwargs: original(transport=transport, **kwargs))
    rows = [request("http://fixture.invalid" + path, payload, sglang_native=native) for _ in range(2)]
    assert [row["ok"] for row in rows] == [True, False]
    assert rows[0]["client_request_id"] != rows[1]["client_request_id"]
    for row, (header, body) in zip(rows, calls, strict=True):
        assert UUID(header).version == 4 and UUID(header).hex == row["client_request_id"]
        assert row["started_at"] <= row["finished_at"]
        expected = {**payload, "stream": True}
        if path == "/v1/chat/completions":
            expected.setdefault("user", header)
        assert body == expected
    assert "stream" not in payload
    if path == "/v1/chat/completions" and "messages" in payload:
        assert "user" not in payload


@pytest.mark.parametrize("native, end_frame", [
    (False, {"error": {"message": "engine stopped"}}),
    (False, {"choices": [{"finish_reason": "error", "delta": {}}]}),
    (True, {"text": "partial", "meta_info": {"finish_reason": {"type": "abort"}, "completion_tokens": 2}}),
])
def test_partial_stream_with_engine_error_never_contributes_a_success(monkeypatch, native, end_frame):
    text = ({"text": "partial", "meta_info": {"completion_tokens": 2}} if native
            else {"choices": [{"text": "partial"}], "usage": {"completion_tokens": 2}})
    frames = "".join("data: " + json.dumps(frame) + "\n\n" for frame in (text, end_frame)) + "data: [DONE]\n\n"
    original = httpx.AsyncClient
    transport = httpx.MockTransport(lambda req: httpx.Response(200, text=frames))
    monkeypatch.setattr("pilot_infra.inference_http.httpx.AsyncClient", lambda **kw: original(transport=transport, **kw))
    row = request("http://fixture.invalid", {}, sglang_native=native)
    assert row["ok"] is False and row["events"][-1] == end_frame


def test_native_usage_trailer_finishes_at_done_without_waiting_for_socket_close(monkeypatch):
    import asyncio

    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'data: {"text":"A","meta_info":{"prompt_tokens":3}}\n\n'
            yield b'data: {"meta_info":{"completion_tokens":1,"finish_reason":{"type":"length"}}}\n\n'
            yield b'data: [DONE]\n\n'
            await asyncio.Event().wait()

    original = httpx.AsyncClient
    transport = httpx.MockTransport(lambda req: httpx.Response(200, stream=Stream()))
    monkeypatch.setattr("pilot_infra.inference_http.httpx.AsyncClient", lambda **kw: original(transport=transport, **kw))
    row = request("http://fixture.invalid", {}, sglang_native=True, timeout=1)
    assert row["ok"] is True and row["output"] == "A"
    assert row["input_tokens"] == 3 and row["output_tokens"] == 1


def test_failed_requests_remain_in_rate_denominator_and_missing_metrics_stay_missing():
    rows = [
        {"ok": True, "output_tokens": 8, "ttft_ms": 10, "latency_ms": 100, "tpot_estimate_ms": 8},
        {"ok": False, "output_tokens": 99, "error": "timeout", "ttft_ms": 999},
        {"ok": True, "output_tokens": 12, "ttft_ms": 30, "latency_ms": 200},
        {"ok": False, "error": "incomplete stream"},
    ]
    result = summarize(rows, 2)
    assert result["attempted"] == 4 and result["successful"] == 2
    assert result["failure_rate"] == .5 and result["requests_per_second"] == 1
    assert result["output_tokens_per_second"] == 10
    assert result["ttft_p50_ms"] == 20 and result["ttft_p95_ms"] == 30
    assert result["latency_p95_ms"] == 200
    assert result["metric_samples"] == {"ttft": 2, "latency": 2, "tpot_estimate": 1}
    assert summarize([], 0)["failure_rate"] is None
    assert summarize([{"ok": True, "ttft_ms": float('nan')}], 1)["ttft_p95_ms"] is None


def test_no_slo_never_claims_performance_target_attainment():
    cases = [summarize([{"ok": True, "ttft_ms": value}], 1) for value in (10, 50)]
    assert target_assessment(cases, True, None)["status"] == "inconclusive"
    assert target_assessment(cases, True, 50)["status"] == "passed"
    assert target_assessment(cases, True, 49)["status"] == "failed"
    assert target_assessment(cases, False, 100)["status"] == "failed"
    assert target_assessment([], True, 100)["status"] == "failed"
    assert target_assessment([{"ttft_p95_ms": None}], True, 100)["status"] == "failed"


def test_ttft_goodput_uses_each_success_and_the_whole_measured_window():
    rows = [{"ok": True, "ttft_ms": 5}, {"ok": True, "ttft_ms": 10},
            {"ok": True, "ttft_ms": 15}, {"ok": False, "ttft_ms": 3}]
    case = summarize(rows, 4, ttft_slo_ms=10)
    assert case["requests_per_second"] == .75
    assert case["ttft_goodput"] == {
        "ttft_slo_ms": 10, "met": 2, "exceeded": 1, "unmeasured": 0, "failed": 1,
        "requests_per_second": .5,
    }
    assert "ttft_goodput" not in summarize(rows, 4)
    assert summarize(rows, 0, ttft_slo_ms=10)["ttft_goodput"]["requests_per_second"] is None
    assert summarize([{"ok": False}], 2, ttft_slo_ms=10)["ttft_goodput"]["requests_per_second"] == 0
    assert summarize([], 2, ttft_slo_ms=10)["ttft_goodput"]["requests_per_second"] is None


@pytest.mark.parametrize("missing", [None, float("nan"), -1, True])
def test_missing_successful_measurements_cannot_prove_goodput_or_the_p95_target(missing):
    rows = [{"ok": True, "ttft_ms": 3, "output_tokens": 12},
            {"ok": True, "ttft_ms": missing, "output_tokens": missing}]
    case = summarize(rows, 1, ttft_slo_ms=5)
    assert case["ttft_p95_ms"] == 3 and case["metric_samples"]["ttft"] == 1
    assert case["output_tokens_per_second"] is None
    assert case["ttft_goodput"]["met"] == 1 and case["ttft_goodput"]["unmeasured"] == 1
    assert case["ttft_goodput"]["requests_per_second"] is None
    assert target_assessment([case], True, 5)["status"] == "failed"


@pytest.mark.parametrize("native", [False, True])
def test_tpot_estimate_excludes_slow_usage_and_done_trailers(monkeypatch, native):
    if native:
        events = [{"text": "A"}, {"text": "AB", "meta_info": {"completion_tokens": 4, "prompt_tokens": 8}}]
    else:
        events = [{"choices": [{"delta": {"content": "A"}}]}, {"choices": [{"delta": {"content": "B"}}]},
                  {"choices": [], "usage": {"completion_tokens": 4, "prompt_tokens": 8}}]
    data = ''.join('data: ' + json.dumps(item) + '\n\n' for item in events) + 'data: [DONE]\n\n'
    original = httpx.AsyncClient
    mocked = httpx.MockTransport(lambda req: httpx.Response(200, text=data))
    monkeypatch.setattr('pilot_infra.inference_http.httpx.AsyncClient',
                        lambda **kwargs: original(transport=mocked, **kwargs))
    stamps = iter([0, .01, .04, .2])
    monkeypatch.setattr('pilot_infra.inference_http.time', SimpleNamespace(
        time=time.time, perf_counter=lambda: next(stamps)))
    result = request('http://fixture.invalid/generate', {}, sglang_native=native)
    assert result['ok'] and result['output'] == 'AB'
    assert result['ttft_ms'] == pytest.approx(10)
    assert result['latency_ms'] == pytest.approx(200)
    assert result['tpot_estimate_ms'] == pytest.approx(10)
    assert result['content_chunks'] == 2


def test_single_batched_content_chunk_cannot_claim_token_latency(monkeypatch):
    data = 'data: {"choices":[{"text":"ABCD"}],"usage":{"completion_tokens":4,"prompt_tokens":8}}\n\ndata: [DONE]\n\n'
    original = httpx.AsyncClient
    mocked = httpx.MockTransport(lambda req: httpx.Response(200, text=data))
    monkeypatch.setattr('pilot_infra.inference_http.httpx.AsyncClient',
                        lambda **kwargs: original(transport=mocked, **kwargs))
    result = request('http://fixture.invalid/v1/completions', {})
    assert result['ok'] and result['content_chunks'] == 1
    assert result['tpot_estimate_ms'] is None
