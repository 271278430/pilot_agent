import asyncio
import copy
import hashlib
import json
import threading
import time

import httpx
import pytest
from pydantic import ValidationError

from pilot_infra import benchmark
from pilot_infra.benchmark import input_tokens
from pilot_infra.contracts import Workload
from pilot_infra.inference_http import RequestGuard, chat_payload, request
from pilot_infra.store import digest
from tests.test_pilot_infra import SGLangEngine, create, plan, setup, start


@pytest.mark.parametrize("defect", ["none", "order", "reference", "content", "truncated", "missing_finish", "usage", "model",
                                    "request", "old_receipt", "failed", "missing_done", "reused_engine_id", "reused_client_id", "spaces"])
def test_custom_quality_rechecks_frozen_inputs_and_stream(defect):
    answers = [" 已送达", "待处理"]
    prompts = ["查订单 A", "查订单 B"]
    if defect == "spaces":
        answers[0] = "   "
    quality = [{"prompt": p, "expected_sha256": hashlib.sha256(a.encode()).hexdigest()} for p, a in zip(prompts, answers, strict=True)]
    workload = Workload(quality_cases=quality).model_dump()
    serving = {"max_new_tokens": 8, "stop": []}
    raw = {"protocol": benchmark.quality_protocol(workload, "vllm"), "quality_set": benchmark.quality_scope(workload),
           "protocol_digest": benchmark.identity(workload), "chat_generation": {"model": "test", "adapter_options": {}},
           "adapter_digest": digest({}), "quality": [], "gates": {"quality": True}, "identity": {"engine": "vllm"}}
    for i, (prompt, answer) in enumerate(zip(prompts, answers, strict=True)):
        payload = chat_payload("test", serving, {}, prompt)
        event = {"model": "test", "id": f"request-{i}", "choices": [{"delta": {"content": answer}, "finish_reason": "stop"}],
                 "usage": {"prompt_tokens": 2, "completion_tokens": 2}}
        client_id = f"{i:032x}"
        raw["quality"].append({"client_request_id": client_id, "request_payload_sha256": digest({**payload, "stream": True, "user": client_id}),
                               "sse_done": True, "events": [event],
                               "ok": True, "passed": True, "input_tokens": 2, "output_tokens": 2, "output": answer})
    row = raw["quality"][0]
    event, = row["events"]
    if defect == "order":
        raw["quality"].reverse()
    elif defect == "reference":
        workload["quality_cases"][0]["expected_sha256"] = quality[1]["expected_sha256"]
        raw.update(quality_set=benchmark.quality_scope(workload), protocol_digest=benchmark.identity(workload))
    elif defect == "content":
        event["choices"][0]["delta"]["content"] = "已送达"
    elif defect in {"truncated", "missing_finish"}:
        event["choices"][0]["finish_reason"] = "length" if defect == "truncated" else None
    elif defect == "usage":
        event["usage"]["completion_tokens"] = row["output_tokens"] = 9
    elif defect == "model":
        event["model"] = "different"
    elif defect == "request":
        row["request_payload_sha256"] = digest(chat_payload("test", serving, {}, prompts[1]))
    elif defect == "old_receipt":
        raw.pop("quality_set")
    elif defect == "failed":
        row["ok"] = False
    elif defect == "missing_done":
        row["sse_done"] = False
    elif defect == "reused_engine_id":
        event["id"] = "request-1"
    elif defect == "reused_client_id":
        row["client_request_id"] = raw["quality"][1]["client_request_id"]
    if defect == "none":
        benchmark.verify_quality_set(raw, workload, "test", serving)
        assert benchmark.quality_summary(raw)[0] == {key: row[key] for key in ("client_request_id", "request_payload_sha256", "ok", "passed")}
    else:
        with pytest.raises(ValueError, match="quality_failed"):
            benchmark.verify_quality_set(raw, workload, "test", serving)


def test_quality_case_validation_and_legacy_workload_identity():
    case = {"prompt": "检查状态", "expected_sha256": hashlib.sha256("完成".encode()).hexdigest()}
    legacy = Workload().model_dump()
    assert "quality_cases" not in legacy
    assert benchmark.identity(legacy) == benchmark.identity(Workload(quality_cases=None).model_dump())
    for invalid in ([], [case] * 2, [case] * 17, [{**case, "prompt": "  "}], [{**case, "expected_sha256": hashlib.sha256(b"").hexdigest()}],
                    [{**case, "expected_output": "private answer"}], [{**case, "expected_sha256": "not-a-digest"}]):
        with pytest.raises(ValidationError):
            Workload(quality_cases=invalid)
    approved = Workload(quality_cases=[case]).model_dump()
    assert Workload(quality_cases=[{"prompt": case["prompt"], "expected_output": "完成"}]).model_dump() == approved
    with pytest.raises(ValidationError):
        Workload(quality_cases=[{"prompt": case["prompt"], "expected_output": "  "}])
    assert benchmark.identity(approved) != benchmark.identity(legacy)
    assert benchmark.quality_protocol(legacy, "sglang") == "pilot-quality-smoke-v2+sglang-native-matrix-v2"


def transport(monkeypatch):
    state = {"closed": False}

    class StalledStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'data: {"choices":[{"delta":{"content":"A"}}]}\n\n'
            await asyncio.Event().wait()

        async def aclose(self):
            state["closed"] = True

    original = httpx.AsyncClient
    mocked = httpx.MockTransport(lambda req: httpx.Response(200, stream=StalledStream()))
    monkeypatch.setattr("pilot_infra.inference_http.httpx.AsyncClient",
                        lambda **kwargs: original(transport=mocked, **kwargs))
    return state


def test_active_stream_closes_on_cancellation(monkeypatch):
    state = transport(monkeypatch)
    stopped = threading.Event()
    timer = threading.Timer(0.05, stopped.set)
    timer.start()
    begin = time.monotonic()
    try:
        with RequestGuard(stopped.is_set) as guard:
            with pytest.raises(InterruptedError):
                request("http://fixture.invalid", {}, timeout=5, guard=guard)
    finally:
        timer.join()
    assert state["closed"] and time.monotonic() - begin < 1.5


def test_task_deadline_closes_stream_even_without_a_read_timeout(monkeypatch):
    state = transport(monkeypatch)
    with RequestGuard(deadline_epoch=time.time() + 0.1) as guard:
        with pytest.raises(InterruptedError):
            request("http://fixture.invalid", {}, timeout=5, guard=guard)
    assert state["closed"]


def test_request_wall_timeout_is_a_failed_sample_and_closes_stream(monkeypatch):
    state = transport(monkeypatch)
    result = request("http://fixture.invalid", {}, timeout=0.1)
    assert result["ok"] is False and "total timeout" in result["error"]
    assert state["closed"]


@pytest.mark.parametrize("defect", ["id", "native_id", "model", "choice", "bytes", "events", "ok"])
def test_measurements_bind_one_bounded_generation_to_the_original_attempt(monkeypatch, defect):
    from pilot_infra.metrics import summarize

    native = defect == "native_id"
    first = ({"text": "OK", "meta_info": {"id": "engine"}} if native else
             {"id": "engine", "model": "alias", "choices": [{"index": 0, "text": "OK"}]})
    final = ({"meta_info": {"id": "other", "completion_tokens": 1}} if native else
             {"id": "other" if defect == "id" else "engine", "model": "bad" if defect == "model" else "alias",
              "choices": [{"index": int(defect == "choice"), "finish_reason": "stop"}], "usage": {"completion_tokens": 1}})
    padding = {"bytes": b":" + b"x" * 2048, "events": b"data: {}\n" * 8}.get(defect, b"")
    prefix = b"data: " + json.dumps(first).encode() + b"\r"
    suffix = b"\n" + padding + b"\ndata: " + json.dumps(final).encode() + b"\rdata: [DONE]"
    closed = []

    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield prefix[:9]
            yield prefix[9:]
            yield suffix

        async def aclose(self):
            closed.append(True)

    original = httpx.AsyncClient
    transport = httpx.MockTransport(lambda req: httpx.Response(200, stream=Stream()))
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: original(transport=transport, **kwargs))
    monkeypatch.setattr("pilot_infra.inference_http.MEASUREMENT_STREAM_BYTES", 1024)
    monkeypatch.setattr("pilot_infra.inference_http.MAX_STREAM_FRAMES", 4)
    result = request("http://fixture.invalid/generate", {"model": "alias"}, sglang_native=native)
    assert result["ok"] is (defect == "ok") and closed
    assert result["events"][0] == first and len(result["events"]) <= 4
    summary = summarize([result], 1)
    assert summary["attempted"] == 1 and summary["successful"] == int(defect == "ok")


@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize("trailer", [False, True])
def test_usage_matches_the_last_content_frame(monkeypatch, native, trailer):
    def frame(part, counts):
        if native:
            return {**({"text": part} if part else {}), "meta_info": counts}
        return {"choices": [{"delta": {"content": part}}] if part else [], "usage": counts}

    frames = [frame("a", {"prompt_tokens": 3, "completion_tokens": 1}), frame("ab" if native else "b", {})]
    if trailer:
        frames.append(frame("", {"completion_tokens": 2}))
    body = "".join("data: " + json.dumps(item) + "\n\n" for item in frames) + "data: [DONE]\n\n"
    original = httpx.AsyncClient
    transport = httpx.MockTransport(lambda req: httpx.Response(200, content=body))
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: original(transport=transport, **kwargs))
    result = request("http://fixture.invalid", {}, sglang_native=native)
    assert result["ok"] is trailer and result["output"] == "ab" and result["input_tokens"] == 3
    assert result["output_tokens"] == (2 if trailer else None)


def test_warmup_cancellation_sends_no_further_samples(tmp_path, monkeypatch):
    service = setup(tmp_path)
    task = start(service, create(service))
    candidate = service.candidate(task, {"request_id": "cancel-warmup",
                                        "serving": task["plan"]["serving"], "reason": "Test bounded cancellation"})
    engine = SGLangEngine(service.assets, task, candidate)
    monkeypatch.setattr(engine, "verify_identity", lambda: {"passed": True})
    state = {"cancelled": False, "native_calls": 0}

    def stub(payload, native=False, **kwargs):
        if native:
            state["native_calls"] += 1
            state["cancelled"] = True
        return {"ok": True, "output": "A"}

    monkeypatch.setattr(engine, "request", stub)
    with pytest.raises(InterruptedError):
        engine.test({}, cancelled=lambda: state["cancelled"], plan=plan(workload={
            "input_lengths": [128], "concurrency": [1], "requests_per_case": 32,
        }))
    assert state["native_calls"] == 1


@pytest.mark.parametrize("options", [{"model": "other"}, {"messages": []}, {"endpoint": "other"}, {"stream": False},
                                     {"chat_template_kwargs": {"enable_thinking": True}}, {"temperature": .1}])
def test_chat_recipe_rejects_unsupported_adapter_options(options):
    with pytest.raises(ValueError):
        chat_payload("bound-model", {"max_new_tokens": 32, "stop": []}, options, "original prompt")


@pytest.mark.parametrize("engine_name", ["sglang", "vllm"])
@pytest.mark.parametrize("short_warmup", [False, True])
def test_matrix_receipt_exposes_goodput_and_rejects_wrong_warmup_counts(tmp_path, monkeypatch, engine_name, short_warmup):
    from pilot_infra.engine import VLLMEngine
    from pilot_infra.service import result_summary

    service = setup(tmp_path)
    assets = service.assets.read()
    assets["images"][0]["engine"] = engine_name
    service.assets.path.write_text(json.dumps(assets))
    proposal = plan(serving={"attention_backend": "torch_native", "max_new_tokens": 32, "stop": ["candidate-stop"]}, ttft_slo_ms=600000,
                    workload={"input_lengths": [32], "concurrency": [2], "requests_per_case": 4, "max_new_tokens": 8})
    task = start(service, create(service, plan=proposal))
    candidate = service.candidate(task, {"request_id": "metrics-candidate", "serving": proposal["serving"],
                                         "reason": "Measure service target with a fixed request matrix"})
    engine_class = VLLMEngine if engine_name == "vllm" else SGLangEngine
    engine = engine_class(service.assets, task, candidate)
    # The coordinator has a different config at the same path. The registered
    # node manifest determines which token IDs the remote text decoder accepts.
    engine.model = {**engine.model, "server_id": "worker-fixture",
                    "manifest": {"config": {"text_config": {"vocab_size": 37}}}}
    monkeypatch.setattr(engine, "verify_identity", lambda: {"passed": True, "runtime": "remote-docker",
                        "gpu_ids": list(task["plan"]["gpu_ids"]), "checks": {"devices": True}})
    monkeypatch.setattr(engine, "endpoint", lambda: "http://measurement.invalid")
    quality = iter(["A", "4", "猫", '{"ok":true}'])
    observed, chats = [], []
    adapter = {"max_tokens": 64, "stop": ["accepted-stop"]}

    def respond(request):
        payload = json.loads(request.content)
        if "messages" in payload:
            assert request.url.path == "/v1/chat/completions"
            chats.append(payload)
            item = {"choices": [{"delta": {"content": next(quality)}}], "usage": {"completion_tokens": 1}}
        else:
            assert request.url.path == ("/generate" if engine_name == "sglang" else "/v1/completions")
            ids = payload.get("input_ids", payload.get("prompt"))
            assert len(ids) == 32 and all(16 <= token < 37 for token in ids)
            observed.append(request.headers["x-request-id"])
            tokens = 7 if short_warmup and len(observed) == 1 else 8
            usage = {"prompt_tokens": 32, "completion_tokens": tokens}
            item = ({"text": "x", "meta_info": usage} if engine_name == "sglang"
                    else {"choices": [{"text": "x"}], "usage": usage})
        return httpx.Response(200, text="data: " + json.dumps(item) + "\n\ndata: [DONE]\n\n")

    original = httpx.AsyncClient
    transport = httpx.MockTransport(respond)
    monkeypatch.setattr("pilot_infra.inference_http.httpx.AsyncClient",
                        lambda **kwargs: original(transport=transport, **kwargs))
    result = engine.test(adapter)
    assert result["chat_generation"] == {"model": engine.model["id"], "adapter_options": adapter}
    assert result["adapter_digest"] == digest(adapter)
    assert [c["messages"] for c in chats] == [[{"role": "user", "content": row["prompt"]}] for row in result["quality"]]
    assert len(chats) == 4 and all(c["model"] == engine.model["id"] and c["stop"] == ["accepted-stop"]
                                  and c["max_tokens"] == 32 and c["temperature"] == 0 and c["stream"] is True
                                  and c["chat_template_kwargs"] == {"enable_thinking": False} for c in chats)
    case = result_summary(result)["cases"][0]
    assert len(set(observed)) == 6 and case["attempted"] == 4 and "warmup" not in case
    assert case["ttft_goodput"]["met"] == 4
    assert case["ttft_goodput"]["requests_per_second"] == pytest.approx(4 / case["elapsed_seconds"])
    assert case["allocated_gpu_count"] == len(task["plan"]["gpu_ids"])
    assert case["gpu_seconds_per_success"] == pytest.approx(case["allocated_gpu_count"] * case["elapsed_seconds"] / 4)
    assert result["gates"]["test_complete"] is (not short_warmup)
    assert result["passed"] is (not short_warmup)
    assert result["performance_target"]["status"] == ("failed" if short_warmup else "passed")
    assert case["expected_output_tokens"] == 8
    if short_warmup:
        assert case["token_count_mismatches"] == {"warmup": [{"input_tokens": 32, "output_tokens": 7, "requests": 1}]}
        assert result["cases"][0]["warmup"][0]["error"] == "Token counts differ from the frozen workload"
    else:
        assert "token_count_mismatches" not in case


@pytest.mark.parametrize(("length", "expected_output", "passed"), [(464, 46, False), (462, 48, True)])
def test_saved_sglang_workload_keeps_its_counts_and_all_failed_samples(tmp_path, monkeypatch, length, expected_output, passed):
    from pilot_infra.service import result_summary

    service = setup(tmp_path)
    proposal = plan(serving={"context_length": 512}, workload={"input_lengths": [length], "concurrency": [1],
                    "requests_per_case": 4, "max_new_tokens": 48})
    task = start(service, create(service, plan=proposal))
    candidate = service.candidate(task, {"request_id": "frozen-context-case", "serving": proposal["serving"],
                                         "reason": "Validate the frozen token counts"})
    engine = SGLangEngine(service.assets, task, candidate)
    monkeypatch.setattr(engine, "verify_identity", lambda: {"passed": True})
    quality = iter(["A", "4", "猫", '{"ok":true}'])

    def request(payload, *, native=False, **kwargs):
        if not native:
            return {"ok": True, "output": next(quality)}
        assert len(payload["input_ids"]) == length and payload["sampling_params"]["max_new_tokens"] == 48
        return {"ok": True, "input_tokens": length, "output_tokens": expected_output}

    monkeypatch.setattr(engine, "request", request)
    result = engine.test({})
    case = result_summary(result)["cases"][0]
    assert result["gates"]["quality"] and result["gates"]["test_complete"] is passed
    assert result["passed"] is passed and case["attempted"] == 4
    assert case["failed"] == (0 if passed else 4)
    if not passed:
        assert case["token_count_mismatches"] == {
            "warmup": [{"input_tokens": 464, "output_tokens": 46, "requests": 2}],
            "measured": [{"input_tokens": 464, "output_tokens": 46, "requests": 4}],
        }


def test_interrupted_profile_preserves_prior_requests_after_recovery_without_acceptance(tmp_path, monkeypatch):
    from pilot_infra.service_profile import ProfileRecoveryRequired
    from pilot_infra.worker import run
    from tests.test_pilot_infra import FakeEngine

    service = setup(tmp_path)
    workload = {"input_lengths": [32], "concurrency": [1], "requests_per_case": 2, "max_new_tokens": 8, "operator_profile": True}
    task = start(service, create(service, plan=plan(workload=workload)))
    candidate = service.candidate(task, {"request_id": "profile-interrupted", "serving": task["plan"]["serving"],
                                         "reason": "Retain measurements when profile export disconnects"})
    monkeypatch.setattr("pilot_infra.worker.machine_probe", lambda: {"scripted": True})
    launch = service.submit(task, "launch", candidate["id"])
    run(tmp_path, launch["job_id"], FakeEngine)
    job = service.submit(service.store.get(task["id"]), "test", candidate["id"])["job_id"]
    answers = iter(["A", "wrong", "猫", "wrong"])
    output_tokens = iter([8, 7, 7, 8])

    def request(self, payload, *, native=False, **kwargs):
        if native:
            return {"ok": True, "input_tokens": 32, "output_tokens": next(output_tokens)}
        return {"ok": True, "output": next(answers)}

    def disconnect(*args):
        raise ProfileRecoveryRequired("profile export disconnected", {"stage": "stop", "code": "control_unconfirmed"})

    monkeypatch.setattr(SGLangEngine, "verify_identity", lambda self: FakeEngine.identity)
    monkeypatch.setattr(SGLangEngine, "request", request)
    monkeypatch.setattr(SGLangEngine, "logs", lambda self: "fixture")
    monkeypatch.setattr("pilot_infra.service_profile.profile_service", disconnect)
    result = run(tmp_path, job, SGLangEngine, lambda *args: {})
    assert result["passed"] is False and "gates" not in result
    assert service.store.operation(job)["status"] == "unknown"
    records = result["measurement_evidence"]
    assert (records["job_id"], records["service_task_id"], records["candidate_digest"]) == (job, task["id"], candidate["digest"])
    assert records["initial_identity"] == FakeEngine.identity
    assert [sample["output_tokens"] for sample in records["cases"][0]["rows"]] == [7, 8]
    assert [sample["output"] for sample in records["quality"]] == ["A", "wrong", "猫", "wrong"]
    service.control(task["id"], "recover", {"request_id": "settle-original-profile",
                                            "expected_revision": service.store.get(task["id"])["revision"]})
    saved = service.store.operation(job)
    assert saved["status"] == "failed" and "measurement_evidence" not in saved["data"]["result"]
    path = f"jobs/{job}/result.json"
    evidence = service.evidence(task, {"path": path}, summary=True)["result"]
    assert "measurement_evidence" not in evidence and evidence["pre_profile_counts"] == {
        "quality": {"successful": 2, "attempted": 4}, "warmup": {"successful": 1, "attempted": 2},
        "measured": {"successful": 1, "attempted": 2}}
    assert service.store.get(task["id"])["state"]["experiments"] == []
    service.store.path(task["id"], path).write_bytes(b"{}")
    with pytest.raises(ValueError, match="evidence_changed"):
        service.evidence(task, {"path": path}, download=True)


def test_comparison_requires_distinct_candidates_at_schema_and_finish(tmp_path, monkeypatch):
    with pytest.raises(ValidationError, match="distinct"):
        plan(kind="compare", target_task_id="a" * 32, candidate_ids=["c1", "c1"])
    service = setup(tmp_path)
    task = start(service, create(service))
    damaged = copy.deepcopy(task["plan"])
    damaged.update(kind="compare", candidate_ids=["c1", "c1"])
    with service.store.db() as db:
        db.execute("UPDATE tasks SET plan=? WHERE id=?", (json.dumps(damaged), task["id"]))
    monkeypatch.setattr(service, "verified_acceptance", lambda t: (t, "c1", {}, {}, None))
    with pytest.raises(ValueError, match="distinct"):
        service.finish(task)


def test_cold_payloads_are_unique_reproducible_and_warm_prefix_is_explicit():
    workload = {"cache_mode": "cold", "seed": 17}
    values = [input_tokens(128, workload, f"sample-{n}") for n in range(32)]
    assert len({tuple(v) for v in values}) == 32
    assert values == [input_tokens(128, workload, f"sample-{n}") for n in range(32)]
    assert all(16 <= token < 1024 for value in values for token in value)
    warm = {**workload, "cache_mode": "warm_prefix"}
    assert input_tokens(128, warm, "warmup") == input_tokens(128, warm, "sample")
    assert input_tokens(128, {}, "legacy") == [1024] * 128
    assert input_tokens(4, {}, "legacy", upper=256) == [255] * 4


def test_failed_latest_comparison_job_supersedes_success_until_frozen_candidate_is_retested(tmp_path, monkeypatch):
    from pilot_infra import benchmark
    from pilot_infra.worker import run
    from tests.test_pilot_infra import FakeEngine, deploy_test

    class Measured(FakeEngine):
        def test(self, adapter, cancelled, plan):
            result = super().test(adapter, cancelled, plan)
            result["protocol_digest"] = benchmark.identity(plan["workload"])
            return result

    service = setup(tmp_path)
    target = start(service, create(service))
    first = deploy_test(service, target, monkeypatch)["id"]
    second = service.candidate(service.store.get(target["id"]), {
        "request_id": "paired-measurement", "serving": {**target["plan"]["serving"], "context_length": 2048},
        "reason": "比较第二个冻结配置"})["id"]
    compare = start(service, create(service, plan=plan(kind="compare", target_task_id=target["id"],
                                                       candidate_ids=[first, second])))

    def execute(action, cid):
        job = service.submit(service.store.get(compare["id"]), action, cid)
        return run(service.root, job["job_id"], Measured, lambda *_: {})

    execute("test", first)
    execute("launch", second)
    execute("test", second)
    assert execute("test", first)["passed"] is False
    with pytest.raises(ValueError, match="complete latest"):
        service.finish(compare)
    execute("launch", first)
    execute("test", first)
    receipt = service.finish(compare)
    comparison = receipt["task"]["state"]["outcome"]["comparison"]
    assert comparison["baseline"] == first and comparison["candidate"] == second
    assert comparison["reason"] == "workload_matrix_mismatch" and comparison["cases"] == []
