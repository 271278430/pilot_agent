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
def pair(online_pd, tmp_path, monkeypatch, request):
    _, _, _, _, task, gate, pd_arrivals = online_pd
    gate.update(prompt_tokens=2, finish_reason="stop")
    infra = InfraService(tmp_path, spawn_jobs=False)
    with serving_lifecycle(tmp_path, monkeypatch, {}, infra) as runtime:
        ctl, deploy, _, output, single_arrivals, *_ = runtime
        ordinary = deploy(7)
        output[ordinary] = "4"
        groups = [ctl.call("create", {"service_id": name, "task_id": tid, "policy": getattr(request, "param", {}) if name == "split" else {}})
                  for name, tid in (("single", ordinary), ("split", task["id"]))]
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
        timed_rows = [r["elapsed_ms"] for r in report["rows"] if r["side"] == side and r["phase"] == "measured"]
        sample = report["summary"][side]["timed_evidence"]
        assert (sample["planned"], sample["quality_matched"], sample["quality_checked"], sample["latency_samples"]) == (2, 2, 2, 2)
        assert sample["host_e2e_p95_ms"] == max(timed_rows)
        assert sample["delta_vs_single_ms"] == max(timed_rows) - report["summary"]["single"]["timed_evidence"]["host_e2e_p95_ms"]
        assert report["summary"][side]["task_allocation"]["scope"] == "task_device_reservations"
        gpus = 1 if side == "single" else 2
        assert report["summary"][side]["timed_allocation"] == {
            "scope": "host_timed_calls", "gpus": gpus, "successful": 2, "window_seconds": active,
            "gpu_seconds": active * gpus, "gpu_seconds_per_success": active * gpus / 2}
    assert all(0 < r["first_content_ms"] <= r["elapsed_ms"] for r in report["rows"])
    assert all(r["finish_reason"] == "stop" and r["prompt_tokens"] == 2 and r["completion_tokens"] == 1 for r in report["rows"])
    assert "ttft" not in json.dumps(report) and "winner" not in report and args["prompt"] not in json.dumps(report)
    assert comp.call("compare-list", {})["comparisons"] == [{**key, "status": "measured", "single_service_id": "single", "pd_service_id": "split",
        "forecast_protocol": {**report["workload"], "single_revision": args["single_revision"], "pd_revision": args["pd_revision"]}}]
    with pytest.raises(ValueError, match="next online"):
        host("compare-step", {**key, "step": len(report["rows"])})
    infra = comp.control.infra
    session = infra.store.get(report["services"]["single"]["task_id"])["state"]["session_id"]
    def agent_receipts(row):
        query = {"service_id": row["service_id"], "request_id": row["request_id"]}
        return infra.call_tool("serving_status", session, "infra-lead", query)["services"]
    own, = agent_receipts(report["rows"][2])
    assert own["receipt"]["comparison_id"] == key["comparison_id"] and own["receipt"]["comparison_step"] == 2
    assert not agent_receipts(report["rows"][3])
    with pytest.raises(ValueError, match="scope changed"):
        comp.call("compare-get", key, [own["receipt"]["task_id"]])
    with comp.store.db() as db:
        db.execute("BEGIN")
        db.execute("UPDATE serving_members SET snapshot=json_set(snapshot,'$.gpus',999) WHERE service_id='single'")
        observed = comp.report(db, comp.find(db, key["comparison_id"]))
        assert observed["status"] == "measured" and observed["summary"]["single"]["task_allocation"] is None
        assert observed["summary"]["single"]["timed_evidence"] == report["summary"]["single"]["timed_evidence"]
        assert observed["summary"]["pd"] == report["summary"]["pd"]
        assert observed["summary"]["single"]["timed_allocation"] is None
        db.rollback()
        db.execute("BEGIN")
        db.execute("UPDATE gpu_reservations SET acquired=(SELECT max(ended) FROM serving_comparison_steps) WHERE task_id=?",
                   (report["services"]["pd"]["task_id"],))
        observed = comp.report(db, comp.find(db, key["comparison_id"]))
        assert observed["status"] == "measured" and observed["summary"]["pd"]["timed_allocation"] is None
        assert observed["summary"]["single"]["timed_allocation"] == report["summary"]["single"]["timed_allocation"]
        db.rollback()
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
        "UPDATE serving_comparisons SET outcome=json_set(outcome,'$.reason',json_array())",
        "UPDATE serving_comparisons SET outcome=json_set(outcome,'$.reason','')",
        "UPDATE serving_comparisons SET outcome=json_set(outcome,'$.reason','untrusted terminal detail')",
        "UPDATE serving_comparisons SET outcome=json_set(outcome,'$.other_requests.ray',0)",
        "UPDATE serving_comparison_steps SET reason='untrusted terminal detail' WHERE step=1",
    ):
        with comp.store.db() as db:
            db.execute("BEGIN")
            db.execute(statement)
            changed = comp.report(db, comp.find(db, key["comparison_id"]))
            assert changed["status"] == "incomplete" and changed["next_step"] is None, statement
            assert "untrusted terminal detail" not in json.dumps(changed)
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


@pytest.mark.pilot_scenario("online_optimization", workflow="retired_lifecycle_cost")
@pytest.mark.parametrize("priced", [False, True], ids=["gpu-seconds", "node-rates"])
def test_retired_dedicated_services_replay_cost_for_the_same_fixed_load(pair, priced):
    from pilot_infra.worker import run

    comp, args, _, _, _, _, _ = pair
    args = {**args, "lifecycle_skew_seconds": 120}
    pricing = None
    if priced:
        nodes = set()
        frozen_cards = {}
        for side, sid in (("pd", args["pd_service_id"]), ("single", args["single_service_id"])):
            member, = comp.control.call("view", {"service_id": sid})["members"]
            allocation = member.get("allocated_nodes") or [{"server_id": member["machine_id"], "gpu_ids": member["gpu_ids"]}]
            nodes.update(n["server_id"] for n in allocation)
            frozen_cards[side] = sorted(f"{n['server_id']}:gpu:{gpu}" for n in allocation for gpu in n["gpu_ids"])
        pricing = {"currency": "CNY", "hourly_by_node": {node: i * 2.75 for i, node in enumerate(sorted(nodes))}}
        with pytest.raises(ValueError, match="one GPU hourly rate"):
            comp.call("compare", {**args, "gpu_pricing": {**pricing, "hourly_by_node": {"unknown": 5}}})
        args["gpu_pricing"] = pricing
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    def owner(action, data):
        return comp.control.infra.dispatch("serving-authorized", "", "owner", {"action": action, "input": data, "allowed_tasks": allowed})
    prepared = owner("compare", args)
    assert prepared["lifecycle_allocation"]["reason"] == "fixed_load_unverified"
    if priced:
        assert prepared["workload"]["gpu_resources_by_side"] == frozen_cards
        entry, = comp.call("compare-list", {})["comparisons"]
        assert entry["gpu_resources_by_side"] == frozen_cards
    else:
        assert "gpu_resources_by_side" not in prepared["workload"]
    with pytest.raises(ValueError, match="different inputs"):
        owner("compare", {**args, "lifecycle_skew_seconds": 10})
    for step in range(6):
        measured = owner("compare-step", {**key, "step": step})
    assert measured["lifecycle_allocation"]["reason"] == "retirement_unconfirmed"
    for side, pin in measured["services"].items():
        sid = pin["service_id"]
        comp.control.call("retire", {"service_id": sid, "expected_revision": pin["revision"], "request_id": "cost-retirement"})
        current = comp.control.call("reconcile", {"service_id": sid})
        if side == "single":
            run(comp.store.root, current["members"][0]["job_id"], comp.control.infra.engine_factory, lambda *_: {})
            current = comp.control.call("reconcile", {"service_id": sid})
        assert current["lifecycle"] == "retired"
    original = owner("compare-get", key)
    cost = original["lifecycle_allocation"]
    assert cost["reason"] is None and set(cost["sides"]) == {"single", "pd"}, cost
    for side, values in cost["sides"].items():
        ledger = original["summary"][side]["task_allocation"]
        assert values["gpu_seconds"] == ledger["gpu_seconds"] > 0
        assert sum(released - acquired for acquired, released in values["reservation_windows"]) == values["gpu_seconds"]
        assert values["correct_timed_replies"] == 2 and ledger["online_requests"]["quality_passed"] == 3
        assert values["gpu_seconds_per_correct_reply"] == values["gpu_seconds"] / 2
        if priced:
            with comp.store.db() as db:
                leases = db.execute("SELECT resource,acquired,released FROM gpu_reservations WHERE task_id=? ORDER BY resource",
                                    (original["services"][side]["task_id"],)).fetchall()
            ids = [row["resource"].partition(":gpu:")[0] for row in leases]
            amount = sum((row["released"] - row["acquired"]) * pricing["hourly_by_node"][node] / 3600 for node, row in zip(ids, leases, strict=True))
            assert [row["resource"] for row in leases] == frozen_cards[side]
            assert values["estimated_charge"] == {"currency": "CNY", "resources_in_window_order": frozen_cards[side], "total": pytest.approx(amount),
                                                   "per_correct_reply": pytest.approx(amount / 2)}
        else:
            assert "estimated_charge" not in values
    mutations = [
        ("UPDATE gpu_reservations SET acquired=acquired-200 WHERE task_id=?", "exposure_mismatch"),
        ("INSERT INTO gpu_reservations SELECT 'foreign',resource,acquired,released FROM gpu_reservations WHERE task_id=?", "shared_deployment"),
        ("UPDATE gpu_reservations SET released=NULL WHERE task_id=?", "reservation_unverified"),
        ("UPDATE serving_changes SET detail='{}' WHERE action='retired' AND service_id=(SELECT service_id FROM serving_members WHERE task_id=?)", "retirement_unconfirmed"),
        ("INSERT INTO serving_requests(service_id,request_id,fingerprint,status,created,deadline,pid,task_id,ended) "
         "VALUES('single','foreign','x','failed',1,2,1,?,2)", "other_lifetime_work"),
    ]
    for sql, reason in mutations:
        with comp.store.db() as db:
            db.execute("BEGIN")
            db.execute(sql, (measured["services"]["single"]["task_id"],))
            changed = comp.report(db, comp.find(db, key["comparison_id"]))
            assert changed["lifecycle_allocation"] == {"scope": "dedicated_pilot_task_reservations", "reason": reason, "sides": {}}
            db.rollback()
    if priced:
        from pilot_infra.serving_comparison import definition_sha, lifecycle_allocation

        with comp.store.db() as db:
            db.execute("BEGIN")
            saved = comp.find(db, key["comparison_id"])
            workload = json.loads(saved["workload"])
            resources = workload["gpu_resources_by_side"]
            resources["single"][0], resources["pd"][0] = resources["pd"][0], resources["single"][0]
            resources["pd"].sort()
            pins = json.loads(saved["pins"])
            reservations = {side: comp.task_reservations(db, pin) for side, pin in pins.items()}
            steps = {r["step"]: r for r in db.execute("SELECT * FROM serving_comparison_steps WHERE comparison_id=?", (saved["id"],))}
            quote = lifecycle_allocation(db, pins, steps, original["rows"], original["summary"], reservations,
                                         original["status"], original.get("load_comparable"), workload["lifecycle_skew_seconds"], pricing, resources)
            assert quote == {"scope": "dedicated_pilot_task_reservations", "reason": "reservation_unverified", "sides": {}}
            workload["definition_sha256"] = definition_sha(saved["id"], saved["fingerprint"], pins, workload)
            db.execute("UPDATE serving_comparisons SET workload=? WHERE id=?", (json.dumps(workload), saved["id"]))
            changed = comp.report(db, comp.find(db, saved["id"]))
            assert changed["lifecycle_allocation"] == {"scope": "dedicated_pilot_task_reservations", "reason": "fixed_load_unverified", "sides": {}}
            db.rollback()
    assert ServingComparison(comp.control).call("compare-get", key, allowed) == original


@pytest.mark.parametrize("currency,rate,window", [("CNY", True, 0), ("CNY", -1, 0), ("USD", float("nan"), 0),
                                                  ("CNY", 1000001, 0), ("cny", 2, 0), ("USD", 0, None)])
def test_node_price_requires_valid_currency_hourly_rate_and_dedicated_window(currency, rate, window):
    from pilot_infra.serving_comparison import Prepare

    with pytest.raises(ValueError):
        Prepare(comparison_id="d" * 32, single_service_id="a", single_revision=1, pd_service_id="b", pd_revision=1,
                prompt="q", expected_output="a", max_tokens=1, lifecycle_skew_seconds=window,
                gpu_pricing={"currency": currency, "hourly_by_node": {"a": rate}})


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


@pytest.mark.pilot_scenario("online_optimization", workflow="three_topology_archive")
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
        def owner(action, values, scope=allowed):
            return control.infra.dispatch("serving-authorized", "", "owner", {"action": action, "input": values, "allowed_tasks": scope})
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
                assert all(s["timed_evidence"] is s["task_allocation"] is None for s in invalid["summary"].values())
                db.rollback()
        concurrent = {**selected, "comparison_id": uuid.uuid4().hex, "concurrency": 2}
        batch_key = {"comparison_id": concurrent["comparison_id"]}
        batch = owner("compare", concurrent)
        for step in (0, 1, 2, 3, 5, 7):
            assert batch["next_step"] == step, (batch["reason"], batch["rows"])
            batch = owner("compare-step", {**batch_key, "step": step})
        assert batch["status"] == "measured", batch["reason"]
        assert all(1 <= s["batch"]["dispatch_peak"] <= s["batch"]["routing_limit"] for s in batch["summary"].values())
        assert all(s["batch"]["client_peak"] <= 2 and s["batch"]["window_seconds"] > 0 for s in batch["summary"].values())
        for side, stats in batch["summary"].items():
            devices = 1 if side == "single" else 2
            window = stats["batch"]["window_seconds"]
            assert stats["timed_allocation"] == {"scope": "host_timed_batch", "gpus": devices, "successful": 2,
                                                 "window_seconds": window, "gpu_seconds": window * devices,
                                                 "gpu_seconds_per_success": window * devices / 2}
        assert owner("compare-get", batch_key) == batch
        pairs = {}
        for absent in ("single", "pd"):
            subset = {k: v for k, v in selected.items() if k not in (absent + "_service_id", absent + "_revision")}
            selection = {"comparison_id": uuid.uuid4().hex}
            subset.update(selection)
            authorized = comp.scope("compare", subset)
            assert set(authorized) == {p["task_id"] for side, p in record["services"].items() if side != absent}
            for missing in ("ray_service_id", "ray_revision"):
                with pytest.raises(ValueError, match="revision"):
                    owner("compare", {k: v for k, v in subset.items() if k != missing}, authorized)
            with pytest.raises(ValueError, match="at least two"):
                owner("compare", {k: v for k, v in subset.items() if not k.startswith("ray_")}, authorized)
            result = owner("compare", subset, authorized)
            reference = "pd" if absent == "single" else "single"
            assert list(result["services"]) == [reference, "ray"]
            for n in range(6):
                result = owner("compare-step", {**selection, "step": n}, authorized)
            assert result["status"] == "measured" and owner("compare-get", selection, authorized) == result
            for stats in result["summary"].values():
                sample = stats["timed_evidence"]
                baseline = result["summary"][reference]["timed_evidence"]["host_e2e_p95_ms"]
                assert sample[f"delta_vs_{reference}_ms"] == sample["host_e2e_p95_ms"] - baseline
                if reference == "pd":
                    assert sample["delta_vs_single_ms"] is None
                assert stats["timed_allocation"]["successful"] == 2
            pairs[absent] = selection
        control.call("retire", {"service_id": "ray", "expected_revision": group["revision"], "request_id": "finished"})
        assert control.call("reconcile", {"service_id": "ray"})["lifecycle"] == "retired" and site.service.get(task["id"])["restored"]
        control.call("retire", {"service_id": "split", "expected_revision": selected["pd_revision"], "request_id": "finished-pd"})
        assert control.call("reconcile", {"service_id": "split"})["lifecycle"] == "retired"
        archived = owner("compare-get", key)
        assert owner("compare-step", {**key, "step": 8}) == archived
        for side in ("pd", "ray"):
            ledger = archived["summary"][side]["task_allocation"]
            assert record["summary"][side]["task_allocation"]["status"] == "open"
            successes = 12 if side == "ray" else 9
            assert ledger["status"] == "settled" and ledger["online_requests"]["gpu_seconds_per_success"] == ledger["gpu_seconds"] / successes
        for absent, selection in pairs.items():
            restored = owner("compare-get", selection)
            assert restored["status"] == "measured" and absent not in restored["services"]
            assert restored["summary"]["ray"]["task_allocation"]["status"] == "settled"
        for side in record["summary"]:
            archived["summary"][side].pop("task_allocation")
            record["summary"][side].pop("task_allocation")
        assert archived == record
        assert len(single) == sum(op == "serving_begin" for op, _, _ in pd) == 9
        assert sum(bool(body and body.get("stream")) for _, body in http[1]) == 12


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
    assert all(s["timed_evidence"]["planned"] == 2 and s["timed_evidence"]["latency_samples"] == 2 for s in report["summary"].values())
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


@pytest.mark.pilot_scenario("online_optimization")
def test_twenty_timed_calls_replay_the_same_host_p95_and_denominators_in_owner_cli(pair, tmp_path, monkeypatch, capsys):
    from pilot_host.business_cli import main
    from pilot_infra.serving_comparison import Prepare

    comp, args, _, _, _, single, pd = pair
    args = {**args, "timed_calls_per_service": 20, "first_content_slo_ms": 500}
    for n in (True, 1, 21, 2.5, "3"):
        with pytest.raises(ValueError):
            Prepare.model_validate({**args, "timed_calls_per_service": n})
    allowed = comp.scope("compare", args)
    key = {"comparison_id": args["comparison_id"]}
    report = comp.call("compare", args, allowed)
    assert report["workload"]["timed_calls_per_service"] == 20 and len(report["rows"]) == 42
    with pytest.raises(ValueError, match="different inputs"):
        comp.call("compare", {**args, "timed_calls_per_service": 19}, allowed)
    with comp.store.db() as db:
        db.execute("BEGIN")
        db.execute("UPDATE serving_comparisons SET workload=json_set(workload,'$.timed_calls_per_service',19)")
        assert comp.report(db, comp.find(db, key["comparison_id"]))["reason"] == "receipt_changed"
        db.rollback()
    for step in range(42):
        report = comp.call("compare-step", {**key, "step": step}, allowed)
        assert report["status"] == ("measured" if step == 41 else "ready"), (step, report["reason"])
    assert [r["side"] for r in report["rows"]] == ["single", "pd"] + ["single", "pd", "pd", "single"] * 10
    for side, summary in report["summary"].items():
        source = sorted(r["elapsed_ms"] for r in report["rows"] if r["side"] == side and r["phase"] == "measured")
        evidence = summary["timed_evidence"]
        assert evidence["host_e2e_p95_ms"] == source[18] and evidence["latency_samples"] == 20
        assert evidence["quality_matched"] == evidence["quality_checked"] == evidence["planned"] == summary["attempted"] == 20
        assert summary["first_content_goodput"]["measured"] == 20
    def owner(root, api, operation, payload, **options):
        assert root == tmp_path and api == "pilot-infra-api" and operation == "serving-compare-get"
        return comp.control.infra.dispatch(operation, "", "owner", payload)
    monkeypatch.setattr("pilot_host.owner_rpc.owner_request", owner)
    query = tmp_path / "comparison.json"
    query.write_text(json.dumps(key))
    main(["--root", str(tmp_path), "serving", "compare-get", "--file", str(query)])
    assert json.loads(capsys.readouterr().out) == report
    assert len(single) == sum(op == "serving_begin" for op, _, _ in pd) == 21
    with pytest.raises(ValueError, match="Owner"):
        comp.control.infra.dispatch("serving-compare-get", "", "infra-lead", key)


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
    summary = failed["summary"]["single"]
    assert (summary["attempted"], summary["successful"], summary["elapsed_ms_mean"], summary["first_content_ms_mean"]) == (1, 0, None, None)
    assert summary["timed_evidence"] == {"planned": 2, "quality_checked": 1, "quality_matched": 0,
                                        "latency_samples": 0, "host_e2e_p95_ms": None, "delta_vs_single_ms": None}
    assert failed["summary"]["pd"]["attempted"] == 0 and failed["rows"][2]["quality_passed"] is False
    new = {**args, "comparison_id": uuid.uuid4().hex}
    report = comp.call("compare", new, allowed)
    tid, job = report["services"]["single"]["task_id"], report["services"]["single"]["test_id"]
    comp.store.path(tid, f"jobs/{job}/result.json").write_bytes(b"{}")
    stopped = comp.call("compare-step", {"comparison_id": new["comparison_id"], "step": 0}, allowed)
    assert stopped["next_step"] is None and stopped["reason"] == "receipt_changed" and len(single) == 2


def test_unconfirmed_timed_dispatch_does_not_count_as_a_reference_check(pair, monkeypatch):
    comp, args, _, _, _, single, _ = pair
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    comp.call("compare", args, allowed)
    for n in range(2):
        comp.call("compare-step", {**key, "step": n}, allowed)
    def unavailable(*args, **kwargs):
        raise ConnectionResetError()
    monkeypatch.setattr(comp.control.requests, "generate", unavailable)
    report = comp.call("compare-step", {**key, "step": 2}, allowed)
    summary = report["summary"]["single"]
    assert report["reason"] == "dispatch_unknown" and report["rows"][2]["status"] == "unknown"
    assert summary["attempted"] == 1 and summary["successful"] == 0
    assert summary["timed_evidence"] == {"planned": 2, "quality_checked": 0, "quality_matched": 0,
                                        "latency_samples": 0, "host_e2e_p95_ms": None, "delta_vs_single_ms": None}
    assert comp.call("compare-step", {**key, "step": 2}, allowed) == report and len(single) == 1


@pytest.mark.pilot_scenario("online_optimization", workflow="dispatch_overlap_requirement")
@pytest.mark.parametrize("pair", [{"per_replica": 1}], indirect=True)
@pytest.mark.parametrize("sustained", [False, True])
def test_closed_loop_batch_replays_routing_overlap_and_wall_rates(pair, monkeypatch, sustained):
    from pilot_infra import serving_transport

    comp, args, _, _, _, single, pd = pair
    args = {**args, "concurrency": 2, "timed_calls_per_service": 5, "first_content_slo_ms": 5000}
    if sustained:
        args["min_sustained_dispatch_ms"] = 1
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    report = comp.call("compare", args, allowed)
    assert [r["side"] for r in report["rows"]] == ["single", "pd"] + ["single"] * 5 + ["pd"] * 5
    for n in range(2):
        report = comp.call("compare-step", {**key, "step": n}, allowed)
    arrived = threading.Barrier(3)
    resume = threading.Event()
    generate = serving_transport.generate
    def synchronized(endpoint, request, *params):
        if request.request_id.rsplit("-", 1)[1] in {"2", "3"}:
            arrived.wait(10)
            if not resume.wait(10):
                raise TimeoutError()
        return generate(endpoint, request, *params)
    monkeypatch.setattr(serving_transport, "generate", synchronized)
    step = {**key, "step": 2}
    with ThreadPoolExecutor() as pool:
        active = pool.submit(comp.call, "compare-step", step, allowed)
        try:
            arrived.wait(10)
            pending = comp.call("compare-step", step, allowed)
            assert pending["status"] == "running" and pending["next_step"] is None
            assert sum(r["status"] == "reserved" for r in pending["rows"]) == 3
        finally:
            resume.set()
        next_step = active.result(10)
    assert next_step["status"] == "ready" and next_step["next_step"] == 7
    assert comp.call("compare-step", {**key, "step": 3}, allowed) == next_step
    report = comp.call("compare-step", {**key, "step": 7}, allowed)
    assert report["status"] == "measured", report["reason"]
    for side, summary in report["summary"].items():
        intervals = [r["batch_interval_ns"] for r in report["rows"] if r["side"] == side and r["phase"] == "measured"]
        assert min(i[0] for i in intervals) == 0 and all(0 <= a <= c < d <= b for a, b, c, d in intervals)
        duration = max(i[1] for i in intervals) / 1e9
        batch = summary["batch"]
        assert batch["client_peak"] == 2 and batch["client_target_fraction"] > 0
        assert (batch["window_seconds"], batch["requests_per_second"], batch["completion_tokens_per_second"]) == (duration, 5 / duration, 5 / duration)
        assert summary["first_content_goodput"]["active_seconds"] == duration
    assert report["summary"]["single"]["batch"]["dispatch_peak"] == 2
    assert report["summary"]["single"]["batch"]["delivery"] == "dispatch_overlap"
    assert report["summary"]["pd"]["batch"]["routing_limit"] == 1 and report["summary"]["pd"]["batch"]["delivery"] == "router_serialized"
    assert report["load_comparable"] is (not sustained)
    assert all((s["timed_evidence"]["delta_vs_single_ms"] is None) == sustained for s in report["summary"].values())
    if sustained:
        assert report["workload"]["min_sustained_dispatch_ms"] == 1
        assert report["summary"]["pd"]["batch"]["longest_dispatch_overlap_ns"] == 0
    assert len(single) == sum(op == "serving_begin" for op, _, _ in pd) == 6
    assert comp.call("compare-get", key, allowed) == comp.call("compare-step", {**key, "step": 7}, allowed) == report
    with comp.store.db() as db:
        db.execute("UPDATE serving_requests SET evidence=json_set(evidence,'$.host_forward_finished_ns',0) WHERE request_id=?", (report["rows"][2]["request_id"],))
    corrupt = comp.call("compare-get", key, allowed)
    assert corrupt["reason"] == "receipt_changed" and all(s["batch"] is None for s in corrupt["summary"].values())


@pytest.mark.pilot_scenario("online_optimization", workflow="prospective_online_goodput")
def test_prior_online_goodput_predicts_an_independent_batch_and_is_rechecked_on_archive_read(pair):
    comp, args, gate, _, _, single, _ = pair
    args = {**args, "first_content_slo_ms": 5000}
    previous = args["comparison_id"]
    repeat = {**args, "comparison_id": uuid.uuid4().hex, "forecast_from": previous}
    allowed = comp.scope("compare", args)
    def finish(spec):
        result = comp.call("compare", spec, allowed)
        while result["next_step"] is not None:
            result = comp.call("compare-step", {"comparison_id": spec["comparison_id"], "step": result["next_step"]}, allowed)
        return result
    comp.call("compare", args, allowed)
    with pytest.raises(ValueError, match="completed comparison"):
        comp.call("compare", repeat, allowed)
    baseline = finish(args)
    nodes = set()
    for side in ("single", "pd"):
        member, = comp.control.call("view", {"service_id": args[side + "_service_id"]})["members"]
        nodes.update(n["server_id"] for n in member.get("allocated_nodes", [{"server_id": member["machine_id"]}]))
    repeat.update(lifecycle_skew_seconds=60, gpu_pricing={"currency": "CNY", "hourly_by_node": dict.fromkeys(nodes, 1.5)})
    for change in ({"prompt": "Other?"}, {"expected_output": "other"}, {"first_content_slo_ms": 3}, {"max_tokens": 8},
                   {"timed_calls_per_service": 3}, {"timeout_seconds": 11}, {"forecast_from": repeat["comparison_id"]}):
        with pytest.raises(ValueError, match="completed comparison"):
            comp.call("compare", repeat | change, allowed)
    with pytest.raises(ValueError, match="scope changed"):
        comp.call("compare", repeat, allowed[:1])
    prepared = comp.call("compare", repeat, allowed)
    assert prepared["goodput_validation"]["state"] == "awaiting_holdout" and len(single) == 3
    report = finish(repeat)
    assert {r["request_id"] for r in baseline["rows"]}.isdisjoint(r["request_id"] for r in report["rows"])
    assert report["goodput_validation"]["state"] == "measured" and len(single) == 6
    for side, item in report["goodput_validation"]["sides"].items():
        predicted = baseline["summary"][side]["first_content_goodput"]["requests_per_second"]
        actual = report["summary"][side]["first_content_goodput"]["requests_per_second"]
        assert item == {"predicted_rps": predicted, "actual_rps": actual, "actual_minus_predicted_rps": actual - predicted,
                        "change_from_prediction_pct": 100 * (actual - predicted) / predicted if predicted else None}
    key = {"comparison_id": repeat["comparison_id"]}
    assert comp.call("compare-get", key, allowed) == report == comp.call("compare", repeat, allowed)
    gate["prompt_tokens"] = 3
    incomparable = finish({**repeat, "comparison_id": uuid.uuid4().hex})
    assert incomparable["reason"] == "token_mismatch" and incomparable["goodput_validation"]["state"] == "holdout_incomparable"
    assert all(set(row) == {"predicted_rps"} for row in incomparable["goodput_validation"]["sides"].values())
    new = {**repeat, "comparison_id": uuid.uuid4().hex}
    comp.call("compare", new, allowed)
    before = len(single)
    measured = comp.call("compare-get", key, allowed)["summary"]
    with comp.store.db() as db:
        db.execute("UPDATE serving_comparison_steps SET elapsed_ms=0 WHERE comparison_id=? AND step=2", (previous,))
    reread = comp.call("compare-get", key, allowed)
    assert reread["status"] == "measured" and reread["summary"] == measured
    assert reread["goodput_validation"] == {"state": "source_changed", "sides": {}}
    assert comp.call("compare-step", {"comparison_id": new["comparison_id"], "step": 0}, allowed)["reason"] == "receipt_changed"
    assert len(single) == before


def test_sustained_dispatch_measures_one_unbroken_interval_and_keeps_the_reviewed_budget():
    from pilot_infra.serving_comparison import Prepare, target_overlap

    assert target_overlap([(0, 12), (1, 4), (4, 7), (8, 10)], 2) == (8, 6)
    args = dict(comparison_id="a"*32, single_service_id="a", single_revision=1, pd_service_id="b", pd_revision=1,
                prompt="Q", expected_output="A", max_tokens=4, timeout_seconds=2, concurrency=2, timed_calls_per_service=4)
    assert Prepare(**args, min_sustained_dispatch_ms=4000).min_sustained_dispatch_ms == 4000
    for invalid in ({"min_sustained_dispatch_ms": 4001}, {"min_sustained_dispatch_ms": True},
                    {"concurrency": 1, "min_sustained_dispatch_ms": 1}):
        with pytest.raises(ValueError):
            Prepare.model_validate(args | invalid)


def test_an_underfilled_host_batch_preserves_each_service_but_withdraws_all_latency_deltas(pair, monkeypatch):
    comp, args, *_ = pair
    args = {**args, "concurrency": 2}
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    for c in (0, 3, 5, 1.5, "2", True):
        with pytest.raises(ValueError):
            comp.call("compare", {**args, "concurrency": c}, allowed)
    real, lock = comp.execute_step, threading.Lock()
    def delayed(key, number, side, *args):
        if side == "pd":
            with lock:
                return real(key, number, side, *args)
        return real(key, number, side, *args)
    monkeypatch.setattr(comp, "execute_step", delayed)
    report = comp.call("compare", args, allowed)
    for n in (0, 1, 2, 4):
        report = comp.call("compare-step", {**key, "step": n}, allowed)
    assert report["status"] == "measured" and report["load_comparable"] is False
    assert report["summary"]["pd"]["batch"]["delivery"] == "host_below_target"
    assert all(s["timed_evidence"]["host_e2e_p95_ms"] > 0 and s["timed_evidence"]["delta_vs_single_ms"] is None and
               s["batch"]["requests_per_second"] > 0 for s in report["summary"].values())
    assert comp.call("compare-get", key, allowed) == report


@pytest.mark.parametrize("interrupt", ["cancel", "other"])
def test_interrupted_batch_preserves_calls_and_never_publishes_or_replays_throughput(pair, monkeypatch, interrupt):
    from pilot_infra import serving_transport
    from pilot_infra.serving_control import Generate

    comp, args, _, _, _, single, _ = pair
    args = {**args, "concurrency": 2, "timed_calls_per_service": 5}
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    comp.call("compare", args, allowed)
    for n in (0, 1):
        comp.call("compare-step", {**key, "step": n}, allowed)
    entered, finish = threading.Event(), threading.Event()
    real = serving_transport.generate
    def hold(endpoint, request, *params):
        if request.request_id.endswith("-2"):
            entered.set()
            if not finish.wait(10):
                raise TimeoutError()
        return real(endpoint, request, *params)
    monkeypatch.setattr(serving_transport, "generate", hold)
    step = {**key, "step": 2}
    with ThreadPoolExecutor() as pool:
        active = pool.submit(comp.call, "compare-step", step, allowed)
        try:
            assert entered.wait(10)
            if interrupt == "cancel":
                comp.control.call("cancel", {"service_id": "single", "request_id": f"cmp-{key['comparison_id']}-2"}, allowed_tasks=allowed)
            else:
                assert comp.control.requests.generate(Generate(service_id="split", request_id="foreign", prompt="other"), allowed)["status"] == "succeeded"
        finally:
            finish.set()
        report = active.result(10)
    assert report["status"] == "incomplete" and report["load_comparable"] is None and report["next_step"] is None
    if interrupt == "cancel":
        assert report["reason"] == "request_incomplete" and report["rows"][2]["status"] == "cancelled" and report["rows"][2]["request_reason"] == "owner_cancelled"
        stats = report["summary"]["single"]
        assert stats["attempted"] > stats["timed_evidence"]["quality_checked"]
    else:
        assert report["reason"] == "concurrent_traffic" and report["other_requests"]["pd"] == 1
    assert all(s["batch"] is None and s["timed_evidence"]["host_e2e_p95_ms"] is None for s in report["summary"].values())
    count = len(single)
    assert comp.call("compare-step", step, allowed) == comp.call("compare-get", key, allowed) == report and len(single) == count


def test_crashed_reserved_batch_is_closed_without_dispatch_and_releases_plaintext(pair):
    comp, args, _, _, _, single, pd = pair
    args = {**args, "concurrency": 2}
    key = {"comparison_id": args["comparison_id"]}
    allowed = comp.scope("compare", args)
    comp.call("compare", args, allowed)
    for n in (0, 1):
        report = comp.call("compare-step", {**key, "step": n}, allowed)
    with comp.store.db() as db:
        for row in report["rows"][2:4]:
            db.execute("INSERT INTO serving_comparison_steps(comparison_id,step,request_id,started,pid,process_start,sample) VALUES(?,?,?,1,-1,'gone',?)",
                       (key["comparison_id"], row["step"], row["request_id"], json.dumps({"status": "reserved"})))
    stopped = comp.call("compare-get", key, allowed)
    assert stopped["reason"] == "dispatch_unknown" and all(r["status"] == "not_dispatched" for r in stopped["rows"][2:4])
    assert comp.call("compare-step", {**key, "step": 2}, allowed) == comp.call("compare-get", key, allowed) == stopped
    with comp.store.db() as db:
        assert comp.find(db, key["comparison_id"])["inputs"] is None
    assert len(single) == sum(op == "serving_begin" for op, _, _ in pd) == 1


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
