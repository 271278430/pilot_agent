import json
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from pilot_host.business_cli import main
from pilot_infra.distributed_service import DistributedService
from pilot_infra.pd_workload_probe import collect, fingerprint
from tests.test_distributed_planning import plan
from tests.test_pilot_infra import setup


def unique():
    return uuid.uuid4().hex


def batch(task, **changes):
    return {
        "protocol": "pd_workload_v1",
        "observation_id": unique(),
        "task_id": task["id"],
        "plan_digest": task["plan_digest"],
        "environment_sha256": "f" * 64,
        "phase": "warm",
        "settings": {"chunked_prefill_size": 128},
        "concurrency": 1,
        "elapsed_ms": 50,
        "samples": [
            {
                "request_id": unique(),
                "payload_sha256": s * 64,
                "expected_output_sha256": "e" * 64,
                "output_sha256": "e" * 64,
                "response_model": "fixture",
                "http_status": 200,
                "output_tokens": 2,
                "latency_ms": 24,
                "ttft_ms": 12,
            }
            for s in "ab"
        ],
        **changes,
    }


@pytest.fixture
def system(tmp_path):
    infra = setup(tmp_path)
    service = DistributedService(infra)
    return infra, service, service.create(plan())


def save(infra, receipt):
    return infra.dispatch("infra-distributed-record-workload", "", "owner", receipt)


@pytest.mark.parametrize("defect", [None, "room", "duplicate", "other_gpu", "nonzero", "bad_clock", "wrong_model", "missing_rank"])
def test_hybrid_phase_timing_requires_complete_same_request_same_rank_intervals(defect):
    from pilot_infra.pd_workload_timing import summarize_timing

    samples, logs = [], {"prefill": [], "decode": []}
    def line(event, **data):
        return "PILOT_PD_EVENT=" + json.dumps({"event": event, **data})
    for i in range(3):
        marker, room = unique(), 10+i
        samples.append({"request_id": marker, "ttft_ms": 1000.0, "http_status": 200, "response_model":
                        "other" if defect=="wrong_model" else "model", "output_sha256": "x", "expected_output_sha256": "x"})
        for role in logs:
            logs[role].append(line("route", marker=marker, room=room+20 if role=="decode" and defect=="room" else room))
        for rank in range(1 if defect=="missing_rank" else 2):
            common = {"rank": rank, "logical_gpu": 7 if defect=="other_gpu" else rank, "room": room}
            logs["prefill"].append(line("extra_started", time=200+i, **common))
            result = line("extra_result", time=200+i+(2 if defect=="bad_clock" else .75),
                          return_code=-1 if defect=="nonzero" else 0, **common)
            logs["prefill"].append(result)
            if defect=="duplicate":
                logs["prefill"].append(result)
    report = summarize_timing(logs, samples, 2, "model")
    assert report["complete_requests"] == (3 if defect is None else 0)
    assert report["next_check"] == ("compare_state_transfer_path" if defect is None else "collect_more_timing")
    if not defect:
        assert all(row["longest_rank_ms"]==750 and row["fraction_of_ttft"]==.75 for row in report["samples"])
        for index, row in enumerate(report["samples"]):
            assert row["bootstrap_room"] == 10+index
            assert all(pair == {"start_s": 200+index, "end_s": 200.75+index}
                       for pair in row["prefill_rank_intervals"].values())


def test_workload_replay_comparison_and_auditable_samples(system, tmp_path, capsys):
    infra, service, task = system
    a = batch(task)
    before = save(infra, a)
    assert before["metrics"]["output_tokens_per_second"] == 80
    assert (
        before["source"] == "owner_workload_on_existing_service" and not before["formal_acceptance"]
    )
    assert save(infra, a) == before
    b = batch(
        task, settings={"chunked_prefill_size": 256}, baseline_observation_id=a["observation_id"]
    )
    b["samples"][0]["ttft_ms"] = None
    result = save(infra, b)
    pair = result["comparison"]
    assert pair["status"] == "owner_reported_pair" and pair["changed_settings"] == [
        "chunked_prefill_size"
    ]
    assert pair["metrics"]["latency_p95_ms"]["delta"] == 0 and "ttft_p95_ms" not in pair["metrics"]
    assert service.inspect_for_agent({"task_id": task["id"]})["workload_observations"] == [
        result,
        before,
    ]
    detail = tmp_path / "lookup.json"
    detail.write_text(json.dumps({"observation_id": b["observation_id"]}))
    main(
        [
            "--root",
            str(tmp_path),
            "distributed",
            "workload-result",
            "--task-id",
            task["id"],
            "--file",
            str(detail),
        ]
    )
    full = json.loads(capsys.readouterr().out)
    assert len(full["sha256"]) == 64 and full["receipt"]["samples"] == b["samples"]
    with pytest.raises(ValueError, match="Owner"):
        infra.dispatch("infra-distributed-record-workload", "", "infra-lead", b)
    with pytest.raises(ValueError, match="different inputs"):
        save(infra, {**a, "phase": "cold"})
    with pytest.raises(ValueError, match="Request ID"):
        save(infra, {**a, "observation_id": unique()})
    assert not service.rehearsal_runs(task["id"])
    with service.store.db() as db:
        db.execute("UPDATE pd_workloads SET raw=json_set(raw,'$.phase','cold') WHERE id=?", (b["observation_id"],))
    with pytest.raises(ValueError, match="receipt digest"):
        infra.dispatch("infra-distributed-workload-result", "", "owner",
                       {"task_id": task["id"], "observation_id": b["observation_id"]})


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("payload", "different_conditions"),
        ("phase", "different_conditions"),
        ("environment", "different_conditions"),
        ("quality", "quality_gate_failed"),
        ("concurrency", "different_conditions"),
        ("multiple", "multiple_settings_changed"),
        ("unverified_default", "different_conditions"),
    ],
)
def test_uncontrolled_or_failed_workloads_keep_observations_without_a_gain(system, change, reason):
    infra, _, task = system
    a = batch(task, settings={"mini_lb": False, "chunked_prefill_size": 128})
    base = save(infra, a)
    b = batch(task, settings={**a["settings"]}, baseline_observation_id=base["observation_id"])
    if change == "payload":
        b["samples"][0]["payload_sha256"] = "1" * 64
    elif change == "phase":
        b["phase"] = "cold"
    elif change == "environment":
        b["environment_sha256"] = "0" * 64
    elif change == "quality":
        b["samples"][0]["response_model"] = "other"
    elif change == "concurrency":
        b["concurrency"] = 2
    elif change == "unverified_default":
        b["settings"]["gemv_autotune_max_tokens"] = 2
    else:
        b["settings"] = {"mini_lb": True, "chunked_prefill_size": 256}
    result = save(infra, b)
    assert result["comparison"]["reason"] == reason and "metrics" not in result["comparison"]
    if change == "quality":
        assert (
            result["metrics"]["failed"] == 1
            and result["metrics"]["output_tokens_per_second"] is None
        )


def test_mismatched_task_run_timing_and_raw_data_rejected_without_record(system):
    infra, service, task = system
    a = batch(task)
    for override in (
        {"plan_digest": "1" * 64},
        {"run_id": unique()},
        {"elapsed_ms": 5},
        {"settings": {"mini_lb": 1}},
        {"unexpected": "private"},
        {"task_id": unique()},
    ):
        with pytest.raises(ValueError) as exc:
            save(infra, {**a, **override})
        assert "private" not in str(exc.value)
    assert service.inspect_for_agent({"task_id": task["id"]})["workload_observations"] == []


def test_one_shared_frozen_fraction_is_one_change_only_when_the_controller_confirms_it(system):
    from pilot_infra.pd_workload import Observation, compare, measured

    _, _, task = system
    a, b = [
        Observation.model_validate(
            batch(
                task,
                run_id=unique(),
                settings={"prefill_memory_fraction": fraction, "decode_memory_fraction": fraction},
            )
        )
        for fraction in (0.82, 0.74)
    ]
    first, second = measured(a, "fixture"), measured(b, "fixture")
    assert compare(a, b, first, second)["reason"] == "multiple_settings_changed"
    result = compare(a, b, first, second, controlled=True, shared_fraction=True)
    assert result["status"] == "single_factor_observation" and result["changed_settings"] == [
        "memory_fraction"
    ]


@pytest.mark.parametrize("gemv_pair", [(None, None), (2, 2), (None, 2), (2, None)])
def test_authenticated_batches_require_the_live_challenge_and_preserve_warmup(system, gemv_pair):
    from pilot_infra.pd_workload import attach_recorded, details, store_channel_batches

    _, service, task = system
    baseline = None
    tune_gemv = gemv_pair[0] != gemv_pair[1]
    for index, gemv in enumerate(gemv_pair):
        run_id, challenge, recipe = unique(), unique(), "4" * 64
        probe = unique()
        scope = {
            "settings": {
                "chunked_prefill_size": -1,
                "disable_cuda_graph": True,
                "mini_lb": True,
                "max_running_requests": 2,
                "prefill_memory_fraction": 0.74,
                "decode_memory_fraction": 0.74,
                "loader_threads": 0 if tune_gemv else index,
                "transfer_batch_blocks": 12,
                **({"gemv_autotune_max_tokens": gemv} if gemv is not None else {}),
            },
            "environment_sha256": "a" * 64,
            "plan_digest": task["plan_digest"],
        }
        sources = {
            "runtime_manifests": {"prefill": "a" * 64, "decode": "b" * 64},
            "model_manifests": {"prefill": "d" * 64, "decode": "d" * 64},
            "run_id": run_id, "plan_digest": task["plan_digest"], "probe_id": probe,
            "stage": "request_kv_observed", "matches_planned_alias": True, "cleanup_confirmed": True,
            "owner_request": {"response_sha256": "e"*64, "dispatch_basis": "owner_response"},
        }
        with service.store.db() as db:
            db.execute(
                "INSERT INTO pd_rehearsal_runs VALUES(?,?,?)",
                (
                    run_id,
                    task["id"],
                    json.dumps(
                        {"workload_scope": scope, "run_id": run_id, "task_id": task["id"], "plan_digest": task["plan_digest"],
                         "execution_mode": "disaggregated_pair", "container_cleanup_confirmed": True,
                         "workspace_cleanup": "verified_absent", "model_role_recipes": {"prefill": {"model": "fixture"}},
                         "stages": [{"stage": "start_engines", "elapsed_s": 0},
                                    {"stage": "model_peer_route_verified", "elapsed_s": 10-index},
                                    {"stage": "send_probe", "probe_id": probe, "elapsed_s": 12},
                                    {"stage": "generation_observed", "http_status": 200, "probe_id": probe,
                                     "response_sha256": "e"*64, "elapsed_s": 14+index}]}
                    ),
                ),
            )
            db.execute(
                "INSERT INTO pd_trials VALUES(?,?,?)", (run_id, task["id"], json.dumps(sources))
            )
        pair = {
            phase: {
                key: value
                for key, value in batch(task).items()
                if key in ("samples", "elapsed_ms", "concurrency")
            }
            for phase in ("warmup", "measured")
        }
        event = {"challenge": challenge, "recipe_sha256": recipe, "run_id": run_id, "batches": pair}
        args = dict(challenge=challenge, recipe=recipe, alias="fixture", requests=2, concurrency=1)
        with pytest.raises(ValueError, match="challenge"):
            store_channel_batches(
                service, task["id"], run_id, {**event, "challenge": unique()}, **args
            )
        assert store_channel_batches(service, task["id"], run_id, event, **args)["warmup_verified"]
        result = attach_recorded(service, task["id"], run_id)
        assert result["controlled_sampling"] and result["source"] == "pilot_router_channel"
        assert result["settings"] == scope["settings"]
        assert attach_recorded(service, task["id"], run_id) == result
        archived = details(
            service, {"task_id": task["id"], "observation_id": result["observation_id"]}
        )
        assert archived["warmup"]["samples"] == pair["warmup"]["samples"]
        if baseline:
            assert result["comparison"]["baseline"] == baseline
            assert result["comparison"]["status"] == "single_factor_observation"
            advice = archived["summary"]["comparison"]["retest_by_objective"]
            assert advice["pair_route_ready_seconds"]["source_run_id"] == run_id
            assert advice["pair_route_ready_seconds"]["worse_metrics"] == ["first_probe_seconds"]
            assert advice["first_probe_seconds"]["source_observation_id"] == baseline
            assert advice["latency_p95_ms"] == {"preferred": None}
            assert service.inspect_for_agent({"task_id": task["id"]})["workload_observations"][0]["comparison"] == result["comparison"]
            if tune_gemv:
                comparison = result["comparison"]
                assert comparison["changed_settings"] == ["gemv_autotune_max_tokens"]
                for label, value in zip(("baseline", "candidate"), gemv_pair, strict=True):
                    expected = {"source": "explicit", "value": value} if value else {"source": "engine_default"}
                    assert comparison["gemv_setting"][label] == expected
        baseline = result["observation_id"]

    with service.store.db() as db:
        db.execute(
            "UPDATE pd_runner_batches SET raw=json_set(raw,'$.warmup.samples[0].ttft_ms',6) WHERE id=?",
            (run_id,),
        )
    with pytest.raises(ValueError, match="digest mismatch"):
        details(service, {"task_id": task["id"], "observation_id": baseline})
    with pytest.raises(ValueError, match="digest mismatch"):
        attach_recorded(service, task["id"], run_id)


def test_attach_raw_measurements_uses_frozen_settings_and_recorded_manifests(
    system, tmp_path, capsys
):
    from pilot_infra.pd_workload import run_environment

    infra, service, task = system
    run_id = unique()
    scope = {
        "settings": {"loader_threads": 0},
        "environment_sha256": "a" * 64,
        "plan_digest": task["plan_digest"],
    }
    sources = {"runtime_manifests": {"prefill": "f" * 64, "decode": "f" * 64}}
    history = {"stages": [{"stage": "generation_observed"}], "workload_scope": scope}
    with service.store.db() as db:
        db.execute(
            "INSERT INTO pd_rehearsal_runs VALUES (?,?,?)",
            (run_id, task["id"], json.dumps(history)),
        )
        db.execute(
            "INSERT INTO pd_trials VALUES (?,?,?)", (run_id, task["id"], json.dumps(sources))
        )
    raw = batch(task)
    path = tmp_path / "samples.json"
    path.write_text(json.dumps({k: raw[k] for k in ("samples", "concurrency", "elapsed_ms")}))
    cli = [
        "--root",
        str(tmp_path),
        "distributed",
        "attach-workload",
        "--file",
        str(path),
        "--task-id",
        task["id"],
        "--run-id",
        run_id,
        "--phase",
        "warm",
    ]
    main(cli)
    summary = json.loads(capsys.readouterr().out)
    assert (
        summary["settings"] == scope["settings"]
        and summary["run_id"] == run_id
        and summary["metrics"]["successful"] == 2
    )
    main(cli)
    assert json.loads(capsys.readouterr().out) == summary
    with pytest.raises(ValueError, match="frozen"):
        save(infra, batch(task, run_id=run_id, settings={"loader_threads": 1}))
    assert run_environment(scope, sources, "a") != run_environment(scope, sources, "b")
    sources["model_manifests"] = {"prefill": "1" * 64, "decode": "1" * 64}
    assert run_environment(scope, sources, "a") == run_environment(scope, sources, "b")


def test_loopback_collector_requires_complete_stream_and_hashes_actual_inputs():
    calls = []

    class Router(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            calls.append(body)
            assert (
                self.path == "/v1/chat/completions" and body["user"] == self.headers["X-Request-Id"]
            )
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            word = body["messages"][0]["content"].split()[-1].rstrip(".")
            for frame in (
                {"model": "fixture", "choices": [{"delta": {"content": word}}]},
                {
                    "model": "fixture",
                    "choices": [{"delta": {}, "finish_reason": "stop"}],
                    "usage": {"completion_tokens": 1},
                },
            ):
                frame["id"] = "chatcmpl-" + body["user"]
                self.wfile.write(b"data: " + json.dumps(frame).encode() + b"\n\n")
            if word != "BLUE":
                self.wfile.write(b"data: [DONE]\n\n")

    with ThreadingHTTPServer(("127.0.0.1", 0), Router) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            a = collect(server.server_port, "fixture", requests=2, concurrency=2)
            b = collect(server.server_port, "fixture", requests=1)
        finally:
            server.shutdown()
            thread.join()
    first, incomplete = a["samples"]
    assert first["output_sha256"] == fingerprint("OK") and first["output_tokens"] == 1
    assert 0 < first["ttft_ms"] <= first["latency_ms"] <= a["elapsed_ms"]
    assert incomplete["output_sha256"] is None
    assert (
        b["samples"][0]["payload_sha256"] == first["payload_sha256"]
        and len({r["user"] for r in calls}) == 3
    )
    with pytest.raises(ValueError):
        collect(server.server_port, "fixture", requests=9)


@pytest.mark.parametrize(
    ("variant", "complete", "tokens"),
    [
        ("final", True, 1),
        ("usage_tail", True, 1),
        ("early_only", True, None),
        ("zero", True, None),
        ("over_limit", True, None),
        ("conflicting_usage", True, None),
        ("mixed_id", False, None),
        ("missing_id", False, None),
        ("mixed_alias", False, None),
        ("missing_alias", False, None),
        ("mixed_choice", False, None),
        ("content_after_finish", False, None),
        ("missing_done", False, None),
    ],
)
def test_workload_stream_requires_one_identity_stop_and_final_usage(variant, complete, tokens):
    import io
    import math
    import time

    from pilot_infra.pd_workload_probe import _read_stream

    common = {"id": "chatcmpl-a", "model": "fixture"}
    content = {**common, "choices": [{"index": 0, "delta": {"content": "OK"}}]}
    stop = {**common, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}
    tail = {**common, "choices": [], "usage": {"completion_tokens": 1}}
    frames = [content, stop]
    if variant == "early_only":
        content["usage"] = {"completion_tokens": 1}
    elif variant == "usage_tail":
        frames.append(tail)
    else:
        stop["usage"] = {
            "completion_tokens": 0 if variant == "zero" else 9 if variant == "over_limit" else 1
        }
    if variant == "conflicting_usage":
        frames.append({**tail, "usage": {"completion_tokens": 2}})
    elif variant == "mixed_id":
        stop["id"] = "chatcmpl-b"
    elif variant == "mixed_alias":
        stop["model"] = "other"
    elif variant == "missing_id":
        content.pop("id")
    elif variant == "missing_alias":
        content.pop("model")
    elif variant == "mixed_choice":
        stop["choices"][0]["index"] = 1
    elif variant == "content_after_finish":
        frames.append(content)
    wire = b"".join(b"data: " + json.dumps(frame).encode() + b"\n\n" for frame in frames)
    if variant != "missing_done":
        wire += b"data: [DONE]\n\n"
    row = {"output_sha256": None, "output_tokens": None, "ttft_ms": None}
    _read_stream(io.BytesIO(wire), row, "fixture", time.perf_counter(), math.inf, 8)
    assert row["output_sha256"] == (fingerprint("OK") if complete else None)
    assert row["output_tokens"] == tokens


def test_verified_collector_warms_the_same_ordered_waves_before_measuring():
    import time

    from pilot_infra.pd_workload_probe import collect_verified_workload

    calls = []

    class Router(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            word = body["messages"][0]["content"].split()[-1].rstrip(".")
            calls.append((word, body["user"]))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.end_headers()
            frame = {
                "id": body["user"],
                "model": "fixture",
                "choices": [{"index": 0, "delta": {"content": word}, "finish_reason": "stop"}],
                "usage": {"completion_tokens": 1},
            }
            self.wfile.write(b"data: " + json.dumps(frame).encode() + b"\n\ndata: [DONE]\n\n")

    with ThreadingHTTPServer(("127.0.0.1", 0), Router) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            result = collect_verified_workload(
                server.server_port,
                "fixture",
                requests=4,
                concurrency=2,
                timeout=5,
                deadline=time.time() + 10,
            )
        finally:
            server.shutdown()
            thread.join()
    assert set(result) == {"warmup", "measured"}
    assert [sorted(word for word, _ in calls[i : i + 2]) for i in range(0, 8, 2)] == [
        ["BLUE", "OK"],
        ["GREEN", "RED"],
    ] * 2
    assert len({marker for _, marker in calls}) == 8
    first, second = result["warmup"], result["measured"]
    assert first["concurrency"] == second["concurrency"] == 2
    assert [r["payload_sha256"] for r in first["samples"]] == [
        r["payload_sha256"] for r in second["samples"]
    ]
    for run in (first, second):
        assert len(run["samples"]) == 4 and all(
            r["output_sha256"] == r["expected_output_sha256"] for r in run["samples"]
        )


def test_verified_collector_aborts_inflight_read_at_lease_and_sends_no_later_waves():
    import time

    from pilot_infra.pd_workload_probe import collect_verified_workload

    calls = []
    release = threading.Event()

    class StalledRouter(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            calls.append(self.rfile.read(int(self.headers["Content-Length"])))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            release.wait(5)

    with ThreadingHTTPServer(("127.0.0.1", 0), StalledRouter) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with pytest.raises(TimeoutError):
                collect_verified_workload(
                    server.server_port,
                    "fixture",
                    requests=1,
                    concurrency=1,
                    timeout=5,
                    deadline=time.time() - 1,
                )
            assert not calls
            started = time.perf_counter()
            report = collect_verified_workload(
                server.server_port,
                "fixture",
                requests=4,
                concurrency=1,
                timeout=5,
                deadline=time.time() + 1,
            )
            assert time.perf_counter() - started < 3
        finally:
            release.set()
            server.shutdown()
            thread.join()
    assert len(calls) == 1
    assert (
        len(report["warmup"]["samples"]) == 1
        and report["warmup"]["samples"][0]["output_sha256"] is None
    )
    assert report["measured"]["samples"] == []


@pytest.mark.parametrize(("remaining", "warm", "measured"), [(2, 1, 0), (60, 4, 4)])
def test_socket_timeout_only_exhausts_the_batch_when_it_consumes_the_lease(
    monkeypatch, remaining, warm, measured
):
    import time

    from pilot_infra import pd_workload_probe

    def expire_early(_connection):
        raise TimeoutError("socket timer expired before the next clock tick")

    monkeypatch.setattr(pd_workload_probe.http.client.HTTPConnection, "connect", expire_early)
    report = pd_workload_probe.collect_verified_workload(
        8080, "fixture", requests=4, concurrency=1, timeout=5, deadline=time.time() + remaining
    )
    assert len(report["warmup"]["samples"]) == warm
    assert len(report["measured"]["samples"]) == measured
