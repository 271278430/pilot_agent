import json
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

from pilot_infra.asset_service import AssetService
from pilot_infra.distributed_service import DistributedService
from pilot_infra.service import InfraService
from pilot_infra.serving_comparison import ServingComparison
from tests.test_serving_control import serving_lifecycle

pytest_plugins = ("tests.test_pd_host_lifecycle",)


@pytest.fixture(scope="module")
def distributed_preflight():
    return DistributedService.preflight


@pytest.fixture
def pair(online_pd, tmp_path, monkeypatch):
    _, _, _, _, task, gate, pd_arrivals = online_pd
    gate.update(prompt_tokens=2, finish_reason="stop")
    infra = InfraService(tmp_path, spawn_jobs=False)
    with serving_lifecycle(tmp_path, monkeypatch, {}, infra) as runtime:
        ctl, deploy, _, output, single_arrivals, *_ = runtime
        ordinary = deploy(7)
        output[ordinary] = "4"
        groups = [ctl.call("create", {"service_id": name, "task_id": tid}) for name, tid in (("single", ordinary), ("split", task["id"]))]
        args = {"comparison_id": uuid.uuid4().hex, "single_service_id": "single", "single_revision": groups[0]["revision"],
                "pd_service_id": "split", "pd_revision": groups[1]["revision"], "prompt": "Please give only four.", "expected_output": "4",
                "max_tokens": 4}
        yield ServingComparison(ctl), args, gate, output, ordinary, single_arrivals, pd_arrivals


@pytest.mark.pilot_scenario("online_optimization")
def test_same_host_single_vs_pd_real_serving_calls_replay_and_archive(pair):
    comp, args, _, _, _, single, pd = pair
    args = {**args, "first_content_slo_ms": 5000}
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    assert len(allowed) == 2
    with pytest.raises(ValueError, match="scope changed"):
        comp.call("compare", args, allowed[:1])
    def host(action, data):
        return comp.control.infra.dispatch("serving-authorized", "", "owner", {"action": action, "input": data, "allowed_tasks": allowed})
    report = host("compare", args)
    assert report["status"] == "ready" and report["next_step"] == 0 and not single
    assert report["workload"]["first_content_slo_ms"] == 5000
    assert all(s["first_content_goodput"] is None for s in report["summary"].values())
    assert comp.call("compare", args, allowed) == report
    with pytest.raises(ValueError, match="different inputs"):
        comp.call("compare", {**args, "first_content_slo_ms": 1}, allowed)
    with pytest.raises(ValueError, match="different inputs"):
        comp.call("compare", {**args, "prompt": "changed"}, allowed)
    with pytest.raises(ValueError, match="next online"):
        comp.call("compare-step", {**key, "step": 1}, allowed)
    for n in range(6):
        step = {**key, "step": n}
        assert comp.scope("compare-step", step) == allowed
        report = host("compare-step", step)
        assert report["rows"][n]["status"] == "succeeded" and report["rows"][n]["reason"] is None, report
        assert comp.call("compare-step", step, allowed) == report
    assert len(single) == 3 and sum(op == "serving_begin" for op, _, _ in pd) == 3
    assert report["status"] == "measured" and report["next_step"] is None and not report["reason"]
    assert report["first_content_scope"] == "host_first_nonempty_progress"
    for side in ("single", "pd"):
        assert report["summary"][side]["attempted"] == report["summary"][side]["successful"] == 2
        assert report["summary"][side]["elapsed_ms_mean"] > 0 and report["other_requests"][side] == 0
        timed = [r["first_content_ms"] for r in report["rows"] if r["side"] == side and r["phase"] == "measured"]
        assert report["summary"][side]["first_content_ms_mean"] == sum(timed) / 2
        active = sum(r["elapsed_ms"] for r in report["rows"] if r["side"] == side and r["phase"] == "measured") / 1000
        met = sum(value <= 5000 for value in timed)
        assert report["summary"][side]["first_content_goodput"] == {
            "target_ms": 5000, "met": met, "measured": 2, "active_seconds": active, "requests_per_second": met / active}
    assert all(0 < r["first_content_ms"] <= r["elapsed_ms"] for r in report["rows"])
    assert all(r["finish_reason"] == "stop" and r["prompt_tokens"] == 2 and r["completion_tokens"] == 1 for r in report["rows"])
    assert "ttft" not in json.dumps(report) and "winner" not in report and args["prompt"] not in json.dumps(report)
    assert comp.call("compare-list", {})["comparisons"] == [{**key, "status": "measured", "single_service_id": "single", "pd_service_id": "split"}]
    for statement in (
        "UPDATE serving_comparisons SET workload=json_set(workload,'$.prompt_sha256','different')",
        "UPDATE serving_comparisons SET workload=json_set(workload,'$.max_tokens',5)",
        "UPDATE serving_comparisons SET workload=json_set(workload,'$.first_content_slo_ms',1)",
        "UPDATE serving_comparisons SET pins=json_set(pins,'$.single.alias','other')",
        "UPDATE serving_comparisons SET pins=json_set(pins,'$.single.snapshot_sha256','other')",
        "UPDATE serving_requests SET fingerprint='other' WHERE service_id='single'",
        "UPDATE serving_requests SET evidence=json_set(evidence,'$.host_first_content_ns',0) WHERE service_id='single'",
        "UPDATE serving_requests SET evidence='[' WHERE service_id='single'",
        "UPDATE serving_comparisons SET outcome='{}'",
        "UPDATE pd_tasks SET data=json_remove(data,'$.site_collection.decode.receipt.ranks')",
        "UPDATE serving_comparison_steps SET timing='[' WHERE step=4",
        "UPDATE serving_comparison_steps SET sample='[]' WHERE step=5",
        "UPDATE serving_comparison_steps SET sample=json_set(sample,'$.prompt_tokens',json_array(1)) WHERE step=5",
        "UPDATE serving_comparison_steps SET sample=json_set(sample,'$.status',json_object()) WHERE step=5",
        "UPDATE serving_comparison_steps SET elapsed_ms='wrong' WHERE step=1",
        "UPDATE serving_comparison_steps SET started=started-1 WHERE step=1",
        "UPDATE serving_comparison_steps SET ended=ended+1 WHERE step=2",
    ):
        with comp.store.db() as db:
            db.execute("BEGIN")
            db.execute(statement)
            changed = comp.report(db, comp.find(db, key["comparison_id"]))
            assert changed["status"] == "incomplete" and changed["next_step"] is None, statement
            assert all(s["elapsed_ms_mean"] is None for s in changed["summary"].values())
            assert all(s.get("first_content_ms_mean") is None for s in changed["summary"].values())
            assert all(s.get("first_content_goodput") is None for s in changed["summary"].values())
            db.rollback()
    with comp.store.db() as db:
        assert db.execute("SELECT inputs FROM serving_comparisons").fetchone()[0] is None
        db.execute("UPDATE serving_requests SET evidence=json_set(evidence,'$.completion_tokens',2) WHERE request_id=?", (report["rows"][0]["request_id"],))
    changed = comp.call("compare-get", key)
    assert changed["reason"] == "receipt_changed" and changed["summary"]["single"]["elapsed_ms_mean"] is None
    assert changed["rows"][0]["completion_tokens"] == 1
    assert comp.call("compare", args, allowed) == changed and len(single) == 3
    with comp.store.db() as db:
        db.execute("UPDATE serving_requests SET evidence=json_set(evidence,'$.completion_tokens',1) WHERE request_id=?", (report["rows"][0]["request_id"],))
        db.execute("UPDATE serving_comparison_steps SET elapsed_ms=elapsed_ms+100 WHERE step=3")
    assert comp.call("compare-get", key)["reason"] == "timing_unavailable"


def test_changed_comparison_inputs_or_definition_never_dispatch(pair):
    comp, args, _, _, _, single, pd = pair
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    initial = comp.call("compare", args, allowed)
    with comp.store.db() as db:
        original = dict(comp.find(db, key["comparison_id"]))
    for column, changed in (
        ("inputs", json.dumps(["Give the number four.", args["expected_output"]])),
        ("inputs", json.dumps([args["prompt"], "5"])), ("inputs", "["),
        ("pins", "[]"), ("pins", "{"), ("workload", "{}"), ("workload", "null"),
    ):
        with comp.store.db() as db:
            db.execute(f"UPDATE serving_comparisons SET {column}=?", (changed,))
        stopped = comp.call("compare-get", key, allowed)
        assert stopped["status"] == "incomplete" and stopped["reason"] == "receipt_changed" and stopped["next_step"] is None
        assert comp.call("compare-step", {**key, "step": 0}, allowed) == comp.call("compare", args, allowed) == stopped
        assert comp.call("compare-list", {})["comparisons"][0]["status"] == "incomplete"
        with comp.store.db() as db:
            assert db.execute("SELECT count(*) FROM serving_comparison_steps").fetchone()[0] == 0
            db.execute(f"UPDATE serving_comparisons SET {column}=?", (original[column],))
        assert comp.call("compare-get", key, allowed) == initial
    assert not single and not any(op == "serving_begin" for op, _, _ in pd)


@pytest.mark.pilot_scenario("online_optimization")
def test_three_approved_chat_topologies_share_host_timing_and_original_rank_receipts(distributed_preflight, pair, tmp_path, monkeypatch):
    from tests.test_ray_site import loopback_endpoint, managed_ray_site

    comp, args, _, _, _, single, pd = pair
    key = {"comparison_id": args["comparison_id"]}
    control = comp.control
    pd_preflight, pd_executor = DistributedService.preflight, AssetService.executor
    site_lookup = DistributedService.ray_service
    with comp.store.db() as db:
        manifest = json.loads(control.members(db, "single")[0]["snapshot"])["model"]
    with loopback_endpoint(prompt_tokens=2) as http, monkeypatch.context() as patch:
        patch.setattr(DistributedService, "preflight", distributed_preflight)
        patch.setattr("tests.test_distributed_planning.setup", lambda root: InfraService(root, spawn_jobs=False))
        site = managed_ray_site(tmp_path, patch, http, chat=True, manifest=manifest, extra_devices=True)
        task = site.service.create({**site.raw, "request_id": "third-chat-topology"})
        review = site.service.review(task["id"])
        assert review["review_digest"], review["preflight"].get("issues")
        running = site.service.start(task["id"], review["review_digest"])
        assert running["status"] == "running", running.get("error")
        ray = site.service.ray_service(running)
        patch.setattr(DistributedService, "preflight", pd_preflight)
        patch.setattr(AssetService, "executor", pd_executor)
        patch.setattr(DistributedService, "ray_service", lambda service, t:
                      ray if service.select_site_adapter and t["id"] == task["id"] else site_lookup(service, t))
        group = control.call("create", {"service_id": "ray", "task_id": task["id"]})
        selected = {**args, "ray_service_id": "ray", "ray_revision": group["revision"], "first_content_slo_ms": 1}
        allowed = comp.scope("compare", selected)
        def owner(action, values):
            return control.infra.dispatch("serving-authorized", "", "owner", {"action": action, "input": values, "allowed_tasks": allowed})
        assert len(allowed) == 3
        with pytest.raises(ValueError, match="scope changed"):
            comp.call("compare", selected, comp.scope("compare", args))
        with comp.store.db() as db:
            snapshot = control.members(db, "ray")[0]["snapshot"]
            db.execute("UPDATE serving_members SET snapshot=json_remove(snapshot,'$.input_protocol') WHERE service_id='ray'")
        before = (len(single), len(pd), len(http[1]), len(site.events))
        with pytest.raises(ValueError, match="ready chat"):
            owner("compare", selected)
        assert before == (len(single), len(pd), len(http[1]), len(site.events))
        with comp.store.db() as db:
            db.execute("UPDATE serving_members SET snapshot=? WHERE service_id='ray'", (snapshot,))
        record = owner("compare", selected)
        assert record["status"] == "ready" and record["next_step"] == 0
        order = ["single", "pd", "ray", "single", "pd", "ray", "ray", "pd", "single"]
        assert [row["side"] for row in record["rows"]] == order
        for n, side in enumerate(order):
            step = {**key, "step": n}
            assert comp.scope("compare-step", step) == allowed
            record = owner("compare-step", step)
            row = record["rows"][n]
            assert row["side"] == side and row["status"] == "succeeded" and row["reason"] is None, (n, record["reason"], row["reason"])
            assert 0 < row["first_content_ms"] <= row["elapsed_ms"]
            assert (row["prompt_tokens"], row["completion_tokens"], row["finish_reason"], row["quality_passed"]) == (2, 1, "stop", True)
            assert owner("compare-step", step) == record
        assert record["status"] == "measured" and record["other_requests"] == dict.fromkeys(order, 0)
        assert all(s["successful"] == s["attempted"] == 2 and 0 < s["first_content_ms_mean"] <= s["elapsed_ms_mean"] for s in record["summary"].values())
        for side, summary in record["summary"].items():
            measured = [r for r in record["rows"] if r["side"] == side and r["phase"] == "measured"]
            met = sum(r["first_content_ms"] <= 1 for r in measured)
            active = sum(r["elapsed_ms"] for r in measured) / 1000
            assert summary["first_content_goodput"] == {"target_ms": 1, "met": met, "measured": 2,
                                                       "active_seconds": active, "requests_per_second": met / active}
        assert owner("compare-get", key) == record and comp.call("compare-list", {})["comparisons"][0]["ray_service_id"] == "ray"
        streamed = [(p, body) for p, body in http[1] if body and body.get("stream")]
        assert len(single) == sum(op == "serving_begin" for op, _, _ in pd) == len(streamed) == 3
        assert all(p == "/v1/chat/completions" and body["messages"] == [{"role": "user", "content": args["prompt"]}] for p, body in streamed)
        with comp.store.db() as db:
            for row in (r for r in record["rows"] if r["side"] == "ray"):
                receipt = control.requests.receipt(control.requests.lookup(db, "ray", row["request_id"]))
                assert {r["rank"] for r in receipt["ray_workers"]} == {0, 1}
                assert all(r["engine_request_id"] == "chatcmpl-" + receipt["attempt_id"] for r in receipt["ray_workers"])
            for statement in (
                "UPDATE serving_requests SET evidence=json_set(evidence,'$.ray_workers[1].rank',0) WHERE service_id='ray'",
                "UPDATE pd_tasks SET data=json_set(data,'$.ray_containers',json_object()) WHERE id=(SELECT task_id FROM serving_members WHERE service_id='ray')",
                "UPDATE pd_tasks SET data=json_remove(data,'$.site_collection.decode.receipt.ranks') WHERE id=(SELECT task_id FROM serving_members WHERE service_id='split')",
            ):
                db.execute("BEGIN")
                db.execute(statement)
                invalid = comp.report(db, comp.find(db, key["comparison_id"]))
                assert invalid["status"] == "incomplete" and invalid["reason"] == "receipt_changed"
                assert all(s["elapsed_ms_mean"] is s["first_content_ms_mean"] is None for s in invalid["summary"].values())
                assert all(s["first_content_goodput"] is None for s in invalid["summary"].values())
                db.rollback()
        control.call("retire", {"service_id": "ray", "expected_revision": group["revision"], "request_id": "finished"})
        assert control.call("reconcile", {"service_id": "ray"})["lifecycle"] == "retired" and site.service.get(task["id"])["restored"]
        control.call("retire", {"service_id": "split", "expected_revision": selected["pd_revision"], "request_id": "finished-pd"})
        assert control.call("reconcile", {"service_id": "split"})["lifecycle"] == "retired"
        assert owner("compare-get", key) == owner("compare-step", {**key, "step": 8}) == record
        assert len(single) == sum(op == "serving_begin" for op, _, _ in pd) == sum(bool(body and body.get("stream")) for _, body in http[1]) == 3


def test_changed_definition_during_dispatch_prevents_later_replay(pair, monkeypatch):
    comp, args, _, _, _, single, _ = pair
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    comp.call("compare", args, allowed)
    real = comp.control.requests.generate
    def change_inputs(*values, **kwargs):
        reply = real(*values, **kwargs)
        with comp.store.db() as db:
            db.execute("UPDATE serving_comparisons SET inputs=?", (json.dumps(["Give the number four.", "4"]),))
        return reply
    monkeypatch.setattr(comp.control.requests, "generate", change_inputs)
    step = {**key, "step": 0}
    report = comp.call("compare-step", step, allowed)
    assert report["reason"] == report["rows"][0]["reason"] == "receipt_changed" and report["next_step"] is None
    assert comp.call("compare-step", step, allowed) == report and len(single) == 1


def test_lost_pd_acceptance_stops_even_the_first_single_warmup(pair):
    comp, args, _, _, _, single, pd = pair
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    prepared = comp.call("compare", args, allowed)
    with comp.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=json_remove(data,'$.site_readiness') WHERE id=?",
                   (prepared["services"]["pd"]["task_id"],))
    step = {**key, "step": 0}
    blocked = comp.call("compare-step", step, allowed)
    assert blocked["status"] == "incomplete" and blocked["reason"] == "receipt_changed" and blocked["next_step"] is None
    assert comp.call("compare-get", key, allowed) == comp.call("compare-step", step, allowed) == blocked
    assert all(row["status"] == "pending" for row in blocked["rows"])
    assert not single and not any(op == "serving_begin" for op, _, _ in pd)


def test_legacy_pair_without_first_content_evidence_can_resume_and_replay(pair, monkeypatch):
    from pilot_infra.store import digest

    comp, args, _, _, _, single, pd = pair
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    comp.call("compare", args, allowed)
    with comp.store.db() as db:
        saved = comp.find(db, key["comparison_id"])
        workload, pins = json.loads(saved["workload"]), json.loads(saved["pins"])
        workload.pop("first_content_scope")
        workload.pop("definition_sha256")
        workload["definition_sha256"] = digest([key["comparison_id"], saved["fingerprint"], pins, workload,
                                                ["single", "pd", "single", "pd", "pd", "single"]])
        db.execute("UPDATE serving_comparisons SET workload=?", (json.dumps(workload),))
    real = comp.control.requests.generate
    def old_receipt(request, *values, **kwargs):
        reply = real(request, *values, **kwargs)
        with comp.store.db() as db:
            db.execute("UPDATE serving_requests SET evidence=json_remove(evidence,'$.host_first_content_ns') WHERE service_id=? AND request_id=?",
                       (request.service_id, request.request_id))
        reply.pop("host_first_content_ns")
        return reply
    monkeypatch.setattr(comp.control.requests, "generate", old_receipt)
    assert comp.call("compare", args, allowed)["next_step"] == 0
    for n in range(6):
        report = comp.call("compare-step", {**key, "step": n}, allowed)
    assert report["status"] == "measured" and "first_content_scope" not in report
    assert all("first_content_ms" not in row for row in report["rows"])
    assert "first_content_slo_ms" not in report["workload"]
    assert all("first_content_goodput" not in s for s in report["summary"].values())
    assert comp.call("compare-get", key) == report and len(single) == sum(op == "serving_begin" for op, _, _ in pd) == 3


def test_first_content_target_fits_the_approved_request_window():
    from pydantic import ValidationError

    from pilot_infra.serving_comparison import Prepare

    args = {"comparison_id": "f" * 32, "single_service_id": "single", "pd_service_id": "split",
            "single_revision": 1, "pd_revision": 1, "prompt": "2+2", "expected_output": "4", "max_tokens": 4,
            "timeout_seconds": 1}
    for target in (1, 1000):
        assert Prepare(**args, first_content_slo_ms=target).first_content_slo_ms == target
    for target in (True, 0, 1.5, "5", 1001, 20001):
        with pytest.raises(ValidationError):
            Prepare(**args, first_content_slo_ms=target)


def test_missing_or_out_of_window_host_first_sample_yields_no_averages(pair, monkeypatch):
    comp, args, _, _, _, single, _ = pair
    allowed = comp.scope("compare", args)
    real = comp.control.requests.generate
    for stamp in (None, 1, 2**62):
        key = {"comparison_id": uuid.uuid4().hex}
        comp.call("compare", {**args, **key}, allowed)
        def invalid_stamp(request, *values, stamp=stamp, **kwargs):
            reply = real(request, *values, **kwargs)
            with comp.store.db() as db:
                db.execute("UPDATE serving_requests SET evidence=json_set(evidence,'$.host_first_content_ns',?) WHERE service_id=? AND request_id=?",
                           (stamp, request.service_id, request.request_id))
            return {**reply, "host_first_content_ns": stamp}
        monkeypatch.setattr(comp.control.requests, "generate", invalid_stamp)
        report = comp.call("compare-step", {**key, "step": 0}, allowed)
        assert report["status"] == "incomplete" and report["reason"] == "timing_unavailable" and report["next_step"] is None
        assert report["rows"][0]["first_content_ms"] is None and report["summary"]["single"]["first_content_ms_mean"] is None
        assert comp.call("compare-get", key) == report
    assert len(single) == 3


@pytest.mark.parametrize("total,valid", [(None, True), (3, True), (0, False), (4, False), (3.0, False)])
def test_chat_usage_cross_checks_returned_total(total, valid):
    from pilot_infra.inference_stream import GenerationStream

    stream = GenerationStream(model="fixture")
    usage = {"prompt_tokens": 2, "completion_tokens": 1}
    if total is not None:
        usage["total_tokens"] = total
    stream.accept_chat({"choices": [{"index": 0, "delta": {"content": "4"}, "finish_reason": "stop"}], "usage": usage})
    assert stream.completed_chat_usage(4) is valid


@pytest.mark.parametrize(("defect", "reason"), [("finish", "finish_mismatch"), ("legacy", "finish_mismatch"), ("tokens", "token_mismatch"),
                                                ("wrong", "quality_mismatch"), ("protocol", "dispatch_unknown"), ("revision", "service_changed"),
                                                ("client", "timing_unavailable")])
def test_online_comparison_stops_on_incompatible_or_incomplete_original(pair, monkeypatch, defect, reason):
    comp, args, gate, output, ordinary, single, pd = pair
    allowed = comp.scope("compare", args)
    key = {"comparison_id": args["comparison_id"]}
    comp.call("compare", args, allowed)
    if defect == "revision":
        with comp.store.db() as db:
            db.execute("UPDATE serving_services SET revision=revision+1 WHERE service_id='split'")
    elif defect == "client":
        monkeypatch.setattr("pilot_infra.serving_comparison.timing_origin", lambda *_: None)
    if defect == "wrong":
        output[ordinary] = "different"
    if defect == "finish":
        gate["finish_reason"] = "length"
    if defect == "legacy":
        gate.pop("finish_reason")
    if defect == "tokens":
        gate["prompt_tokens"] = 3
    if defect == "protocol":
        gate["wrong_wire"] = True
    report = comp.call("compare-step", {**key, "step": 0}, allowed)
    if report["next_step"] == 1:
        report = comp.call("compare-step", {**key, "step": 1}, allowed)
    assert report["reason"] == reason and report["status"] == "incomplete" and report["next_step"] is None
    assert comp.call("compare-step", {**key, "step": 0}, allowed) == report
    assert report["summary"]["pd"]["elapsed_ms_mean"] is None and len(single) <= 1 and sum(op == "serving_begin" for op, _, _ in pd) <= 1


def test_online_comparison_counts_external_traffic_and_never_redispatches_an_unknown_step(pair, monkeypatch):
    comp, args, _, _, _, single, _ = pair
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    comp.call("compare", args, allowed)
    real = comp.control.requests.generate
    entered, proceed = threading.Event(), threading.Event()
    def block(*values, **kwargs):
        entered.set()
        assert proceed.wait(10)
        return real(*values, **kwargs)
    monkeypatch.setattr(comp.control.requests, "generate", block)
    step = {**key, "step": 0}
    with ThreadPoolExecutor() as pool:
        first = pool.submit(comp.call, "compare-step", step, allowed)
        assert entered.wait(10)
        duplicate = comp.call("compare-step", step, allowed)
        assert duplicate["status"] == "running" and duplicate["next_step"] is None
        from pilot_infra.serving_control import Generate

        outside = real(Generate(service_id="single", request_id="outside", prompt="other"), allowed)
        assert outside["status"] == "succeeded"
        same_id = real(Generate(service_id="split", request_id=duplicate["rows"][0]["request_id"], prompt="other"), allowed)
        assert same_id["status"] == "succeeded"
        proceed.set()
        report = first.result(10)
    assert report["reason"] == "concurrent_traffic" and report["other_requests"] == {"single": 1, "pd": 1} and len(single) == 2
    assert comp.call("compare-get", key) == report
    new = {**args, "comparison_id": uuid.uuid4().hex}
    comp.call("compare", new, allowed)
    lost = {"comparison_id": new["comparison_id"], "step": 0}
    def disconnect(*values, **kwargs):
        real(*values, **kwargs)
        raise ConnectionResetError()
    monkeypatch.setattr(comp.control.requests, "generate", disconnect)
    report = comp.call("compare-step", lost, allowed)
    assert report["reason"] == "dispatch_unknown" and len(single) == 3
    assert comp.call("compare-step", lost, allowed) == report and len(single) == 3


def test_timed_failure_stays_in_the_denominator_and_missing_acceptance_stops_new_dispatch(pair):
    comp, args, _, output, ordinary, single, _ = pair
    allowed = comp.scope("compare", args)
    key = {"comparison_id": args["comparison_id"]}
    comp.call("compare", args, allowed)
    for n in range(2):
        assert comp.call("compare-step", {**key, "step": n}, allowed)["next_step"] == n + 1
    output[ordinary] = "wrong"
    failed = comp.call("compare-step", {**key, "step": 2}, allowed)
    assert failed["reason"] == "quality_mismatch"
    assert failed["summary"]["single"] == {"attempted": 1, "successful": 0, "elapsed_ms_mean": None, "first_content_ms_mean": None}
    assert failed["summary"]["pd"]["attempted"] == 0 and failed["rows"][2]["quality_passed"] is False
    new = {**args, "comparison_id": uuid.uuid4().hex}
    report = comp.call("compare", new, allowed)
    tid, job = report["services"]["single"]["task_id"], report["services"]["single"]["test_id"]
    comp.store.path(tid, f"jobs/{job}/result.json").write_bytes(b"{}")
    stopped = comp.call("compare-step", {"comparison_id": new["comparison_id"], "step": 0}, allowed)
    assert stopped["next_step"] is None and stopped["reason"] == "receipt_changed" and len(single) == 2


def test_listing_verifies_each_original_acceptance_once_and_bounds_replaced_files(pair, monkeypatch):
    from pilot_infra import serving_comparison
    comp, args, _, _, _, single, _ = pair
    allowed = comp.scope("compare", args)
    keys = [args["comparison_id"], uuid.uuid4().hex]
    for key in keys:
        report = comp.call("compare", {**args, "comparison_id": key}, allowed)
    service = report["services"]["single"]
    source = comp.store.path(service["task_id"], f"jobs/{service['test_id']}/result.json")
    reads = []
    original = serving_comparison.acceptance_bytes
    def count(*values):
        reads.append(values[-1])
        return original(*values)
    monkeypatch.setattr(serving_comparison, "acceptance_bytes", count)
    for state in ("ready", "oversized", "directory"):
        if state == "oversized":
            with source.open("wb") as output:
                output.truncate((2 << 20) + 1)
        if state == "directory":
            source.unlink()
            source.mkdir()
        reads.clear()
        listed = comp.call("compare-list", {})["comparisons"]
        assert len(listed) == 2 and {row["status"] for row in listed} == {"ready" if state == "ready" else "incomplete"}
        assert reads == [2 << 20]
        if state != "ready":
            stopped = comp.call("compare-step", {"comparison_id": key, "step": 0}, allowed)
            assert stopped["reason"] == "receipt_changed" and stopped["next_step"] is None
    assert not single
