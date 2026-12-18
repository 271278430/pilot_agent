"""Exercise the normal fleet selection entry point and its hand-off to resource review."""

import copy
import json

import pytest
from pydantic import ValidationError

from pilot_infra.distributed_contracts import DistributedReadiness
from pilot_infra.resource_assessment import hybrid_capacity
from pilot_infra.resource_contracts import ResourceProposal
from pilot_infra.store import digest
from tests.test_distributed_planning import plan
from tests.test_pd_runtime_recipe import make_plan_catalog


def test_deployment_comparison_uses_the_same_owner_contract_in_cli_and_domain(tmp_path, monkeypatch, capsys):
    from pilot_host.business_cli import main
    from pilot_infra.service import InfraService

    request = {"baseline_job_id": "a" * 32, "candidate_job_id": "b" * 32}
    service = InfraService(tmp_path)
    for role in ("infra-lead", "repo-expert", "infra-expert", "supervisor"):
        with pytest.raises(ValueError, match="Owner"):
            service.dispatch("compare-deployments", "", role, request)
    calls = []
    def compare(domain, args):
        calls.append((domain.root, args))
        return {"status": "not_comparable", "reason": "missing_measurements"}
    monkeypatch.setattr("pilot_infra.deployment_comparison.compare_runs", compare)
    value = service.dispatch("infra-compare-deployments", "", "owner", request)
    command = ["--root", str(tmp_path), "deployment", "compare", "--baseline-job", request["baseline_job_id"],
               "--candidate-job", request["candidate_job_id"]]
    main(command)
    assert json.loads(capsys.readouterr().out) == value
    assert calls == [(tmp_path, request)] * 2
    with pytest.raises(SystemExit):
        main([*command, "--task-id", "another-task"])


def test_cli_pid_review_reads_targeted_headroom_from_the_authenticated_host(tmp_path, monkeypatch, capsys):
    from pilot_host.business_cli import main

    calls = []
    source = {"server_id": "node", "pid_limit_failure": {"task_id": "a" * 32}, "pid_limit_review_available": True}
    def host(root, name, action, payload, **_):
        assert root == tmp_path and name == "pilot-infra-api"
        calls.append((action, payload))
        if action == "resource-observe":
            return {"ready": True}
        return {"deployment_advice": {"calibration": {"targets": [source]}}}
    monkeypatch.setattr("pilot_host.owner_rpc.owner_request", host)
    main(["--root", str(tmp_path), "distributed", "recommend", "--model-asset", "model", "--server-id", "node", "--calibration-pid-limit", "640"])
    assert json.loads(capsys.readouterr().out)["deployment_advice"]["calibration"]["targets"] == [source]
    query = {"model_asset": "model", "server_ids": ["node"]}
    assert calls == [("distributed-readiness", query), ("resource-observe", {"server_id": "node", "pid_limit_failure_task_id": "a" * 32}),
                     ("distributed-readiness", {**query, "calibration_pid_limit": 640})]


def test_task_tools_and_owner_cli_reuse_the_measured_optimization_after_restart(tmp_path, monkeypatch, capsys):
    from pilot_host.business_cli import main
    from pilot_infra.deployment_history import optimization_history
    from pilot_infra.service import InfraService
    from tests.test_inference_optimization import prepare_lab, settle

    infra, args = prepare_lab(tmp_path, monkeypatch)
    session, task_id = "session-lab", args["task_id"]
    experiment = infra.call_tool("optimization_prepare", session, "infra-lead", args)
    target = {"task_id": task_id, "experiment_id": experiment["experiment_id"]}
    for stage in ("launch", "test", "confirm"):
        job = infra.call_tool("optimization_advance", session, "infra-lead", target)
        settle(infra, job, stage)
    restored = InfraService(tmp_path, spawn_jobs=False)
    accepted = restored.call_tool("optimization_inspect", session, "infra-expert", target)
    assert accepted["status"] == "accepted"
    for name, role, root, params in [("optimization_advance", "infra-expert", session, target),
                                      ("optimization_inspect", "infra-lead", "another", target),
                                      ("serving_status", "infra-lead", session, {"task_id": task_id})]:
        with pytest.raises(ValueError):
            restored.call_tool(name, root, role, params)
    assert restored.call_tool("serving_status", session, "infra-lead", {}) == {"services": []}
    observed = {"task_id": task_id, "job_id": args["baseline_job_id"], "evidence_sha256": accepted["baseline_sha256"]}
    with restored.store.db() as db:
        item, = optimization_history(restored, db, observed)
        assert item["holdout"]["holdout_job_id"] == accepted["jobs"]["confirm"] and item["cases"]
        assert optimization_history(restored, db, {**observed, "evidence_sha256": "a" * 64}) == []
    records = []
    def host(root, name, action, payload, **_):
        assert root == tmp_path and name == "pilot-infra-api"
        records.append(action)
        return restored.dispatch(action, session, "owner", payload)
    monkeypatch.setattr("pilot_host.owner_rpc.owner_request", host)
    main(["--root", str(tmp_path), "optimization", "inspect", "--task-id", task_id])
    assert json.loads(capsys.readouterr().out)["experiments"][0]["status"] == accepted["status"]
    main(["--root", str(tmp_path), "serving", "view", "--task-id", task_id])
    assert json.loads(capsys.readouterr().out) == {"services": []}
    assert records == ["optimization-inspect", "serving-view"]


@pytest.fixture
def fleet(tmp_path, monkeypatch):
    service, servers, observations, models, images = make_plan_catalog(tmp_path, monkeypatch)
    monkeypatch.setattr("pilot_infra.asset_service.AssetService.executor",
                        lambda self, server_id: service.assets.executor(server_id))
    for server in servers.values():
        server["connection"]["transport"] = "ssh"
        observations[server["id"]]["digest"] = "b" * 64
    return service, servers, observations, models, images


def test_one_node_is_a_complete_baseline_without_network_permission_or_pd_image(fleet):
    service, servers, _, _, images = fleet
    servers["node-0"]["policy"].update(operations=["inference", "containers"], max_cpu_cores=2)
    images[0]["stack_recipe"]["capabilities"] = ["chat", "completions"]
    result = service.readiness({"server_ids": ["node-0"], "model_asset": "model-0", "context_length": 512,
                                "concurrency": 4, "objective": "throughput", "ttft_slo_ms": 250, "pd_transport": "rdma"})
    advice = result["deployment_advice"]
    choice = advice["preferred"]
    assert advice["status"] == "baseline_available" and advice["next_experiment"] == "compare_goodput"
    assert choice["topology"] == "single_gpu" and choice["basis"] == "capacity_estimate"
    assert not result["ready_for_execution"] and not service.list()
    assert choice["nodes"] == [{"server_id": "node-0", "role": "serve", "gpu_ids": [0],
                                "model_asset": "model-0", "image_asset": "image-0"}]
    review = ResourceProposal.model_validate({"request_id": "review-test", **choice["proposal_template"]})
    assert choice["proposal_template"]["recommendation_evidence"] == {
        "model_manifest_sha256": "f" * 64, "image_digest": "sha256:" + "a" * 64, "observation_digest": "b" * 64,
    }
    assert review.limits.cpu_cores == 2 and review.plan.serving.context_length == 512
    assert review.plan.workload.concurrency == [4] and review.plan.ttft_slo_ms == 250
    assert review.plan.serving.attention_backend == "torch_native" and review.plan.authorization_id is None
    assert advice["experiment_protocol"]["needs_ttft_slo"] is False
    assert "/data/" not in json.dumps(choice)
    assert advice["knowledge"]["platforms"] == ["musa"]
    assert advice["knowledge"]["performance"] == []


def test_single_node_host_limits_follow_current_policy_and_observations_without_clipping(fleet):
    domain, servers, observations, _, _ = fleet
    selected = {"cpu_cores": 6, "memory_gib": 24.5, "disk_gib": 8.5, "duration_seconds": 3000}
    query = {"server_ids": ["node-0"], "model_asset": "model-0", "single_node_gpu_count": 1}
    before = copy.deepcopy(servers["node-0"]["policy"])
    advice = domain.readiness({**query, "single_node_host_limits": selected})["deployment_advice"]
    assert advice["single_node_host_limits"] == selected
    template = advice["preferred"]["proposal_template"]
    assert template["limits"] == template["recommendation_evidence"]["single_node_host_limits"] == selected
    assert template["plan"]["deadline_seconds"] == selected["duration_seconds"]
    assert not domain.list() and servers["node-0"]["policy"] == before
    assert domain.readiness(query)["deployment_advice"]["preferred"]["proposal_template"]["limits"]["memory_gib"] == 16
    for key, value in [("cpu_cores", 9), ("memory_gib", 40), ("disk_gib", 20), ("duration_seconds", 3700)]:
        answer = domain.readiness({**query, "single_node_host_limits": {**selected, key: value}})["deployment_advice"]
        assert answer["preferred"] is None and "verify_host_limits" in answer["blocking_checks"]
    observations["node-0"]["memory"]["available_bytes"] = 28 * 1024**3
    answer = domain.readiness({**query, "single_node_host_limits": selected})["deployment_advice"]
    assert answer["preferred"] is None and "verify_host_limits" in answer["blocking_checks"]
    for bad in ({"cpu_cores": True}, {"pid_limit": 640}, {"memory_gib": "24.5"}):
        with pytest.raises(ValidationError):
            DistributedReadiness.model_validate({**query, "single_node_host_limits": {**selected, **bad}})
    with pytest.raises(ValidationError):
        DistributedReadiness(model_asset="model-0", single_node_host_limits=selected)


def test_cli_can_refresh_ordinary_parent_without_one_off_comparison(tmp_path, monkeypatch, capsys):
    from pilot_host.business_cli import main

    calls = []
    def rpc(root, api, action, payload, **_):
        calls.append((action, payload))
        if action == "resource-observe":
            return {"ready": True}
        return {"deployment_advice": {"single_node_pid_limit": 740,
                                     "blocking_checks": ["observe_deployment_pid_parent"] if len(calls) == 1 else []}}
    monkeypatch.setattr("pilot_host.owner_rpc.owner_request", rpc)
    main(["--root", str(tmp_path), "distributed", "recommend", "--model-asset", "weights",
          "--server-id", "node", "--single-node-gpu-count", "8", "--single-node-pid-limit", "740"])
    assert json.loads(capsys.readouterr().out)["deployment_advice"]["blocking_checks"] == []
    assert [v[0] for v in calls] == ["distributed-readiness", "resource-observe", "distributed-readiness"]
    assert calls[1][1] == {"server_id": "node", "deployment_pid_headroom": True}
    assert calls[0] == calls[-1] and "calibration_pid_limit" not in calls[0][1]


def test_cli_single_node_host_limits_are_explicit_and_use_the_domain_query(tmp_path, monkeypatch, capsys):
    from pilot_host.business_cli import main
    from pilot_infra.service import InfraService

    monkeypatch.setattr(InfraService, "dispatch", lambda _, name, session, role, query: DistributedReadiness.model_validate(query).model_dump(exclude_none=True))
    base = ["--root", str(tmp_path), "distributed", "recommend", "--model-asset", "weights", "--single-node-gpu-count", "8"]
    with pytest.raises(SystemExit):
        main([*base, "--host-cpu-cores", "16"])
    main([*base, "--host-cpu-cores", "16", "--host-memory-gib", "128", "--host-disk-gib", "7.5", "--host-duration-seconds", "3600"])
    query = json.loads(capsys.readouterr().out)
    assert query["single_node_gpu_count"] == 8
    assert query["single_node_host_limits"] == {"cpu_cores": 16, "memory_gib": 128, "disk_gib": 7.5, "duration_seconds": 3600}


def test_selected_calibration_host_limits_require_a_new_approval_and_can_be_revoked(reviewable_calibration):
    domain, _, observation, _, _, resources = reviewable_calibration
    selected = {"cpu_cores": 6, "memory_gib": 24, "disk_gib": 8.5, "duration_seconds": 3000}
    template = calibration_template(domain, single_node_gpu_count=1, single_node_host_limits=selected)
    assert template["limits"] == selected
    request = {"request_id": "selected-host-grant", **template}
    with pytest.raises(ValueError, match="主机配额"):
        resources.propose({**request, "limits": {**selected, "cpu_cores": 5}}, "selected-host")
    value = resources.propose(request, "selected-host")
    assert resources.propose(request, "selected-host") == value
    target = {"proposal_id": value["id"], "expected_digest": value["digest"]}
    with pytest.raises(ValueError, match="未获"):
        resources.activate(target, owner=True)
    observation["memory"]["available_bytes"] = 25 * 1024**3
    resources.observe({"server_id": "node-0"})
    with pytest.raises(ValueError, match="主机配额"):
        resources.decide({**target, "decision": "allowed-once"}, owner=True)
    observation["memory"]["available_bytes"] = 64 * 1024**3
    resources.observe({"server_id": "node-0"})
    refreshed = calibration_template(domain, single_node_gpu_count=1, single_node_host_limits=selected)
    approved = resources.propose({"request_id": "refreshed-host-grant", **refreshed}, "host-refreshed")
    target = {"proposal_id": approved["id"], "expected_digest": approved["digest"]}
    resources.decide({**target, "decision": "allowed-once"}, owner=True)
    task = resources.activate(target, owner=True)["task"]
    resources.revoke({"grant_id": task["plan"]["authorization_id"]})
    with pytest.raises(ValueError, match="撤销"):
        resources.check_task(task, "start")


def test_explicit_pid_budget_requires_verified_ordinary_node_scope(reviewable_calibration, monkeypatch):
    from pilot_infra.resource_transport import ResourceTransport
    from tests.test_resource_pid_headroom import headroom_observation

    domain, server, observation, _, _, resources = reviewable_calibration
    query = {"server_ids": [server["id"]], "model_asset": "model-0", "single_node_gpu_count": 1, "single_node_pid_limit": 740}
    def advice():
        return domain.readiness(query, owner=True)["deployment_advice"]
    assert "review_deployment_pid_limit" in advice()["blocking_checks"]
    with pytest.raises(ValueError, match="登记"):
        resources.observe({"server_id": server["id"], "deployment_pid_headroom": True}, owner=True)
    with pytest.raises(ValueError):
        DistributedReadiness.model_validate({**query, "calibration_pid_limit": 640})
    with pytest.raises(ValueError):
        DistributedReadiness.model_validate({**query, "single_node_gpu_count": None})
    updated = domain.registry.policy({"server_id": server["id"], "expected_revision": server["revision"],
                                     "policy": {**server["policy"], "max_pid_limit": 800, "deployment_pid_parent": "system.slice"}})
    domain.registry.node_check_result(server["id"], updated["revision"], {**updated["last_node_check"], "server_revision": updated["revision"]})
    executor = domain.assets.executor(server["id"], cleanup=True)
    with domain.registry.db() as db:
        executor.update(server_snapshot=updated, server_revision=updated["revision"])
        db.execute("UPDATE fleet_executors SET data=? WHERE server_id=?", (json.dumps(executor), server["id"]))
    resources.observe({"server_id": server["id"]}, owner=True)
    assert "observe_deployment_pid_parent" in advice()["blocking_checks"]
    cid = "c" * 64
    origin = {"machine_identity": observation["identity"]["machine_fingerprint"], "boot_id": executor["probe"]["boot_id"],
              "cgroup_device": 55, "container_id": cid, "cgroup_path": "/system.slice/docker-" + cid + ".scope",
              "task_id": "1" * 32, "job_id": "2" * 32, "failure_log_sha256": "3" * 64}
    snapshot = headroom_observation({"pid_target": origin})["pid_headroom"]
    snapshot["target"] = {k: origin[k] for k in ("machine_identity", "boot_id", "cgroup_device")} | {"docker_parent": "system.slice"}
    def observe(self, machine, *, pid_target):
        assert pid_target == {"docker_parent": "system.slice"}
        return copy.deepcopy({**observation, "pid_headroom": snapshot})
    monkeypatch.setattr(ResourceTransport, "observe", observe)
    public = resources.dispatch("resource-observe", "agent-session", "infra-lead", {"server_id": server["id"], "deployment_pid_headroom": True})
    assert public["pid_headroom_status"] == "observed" and "system.slice" not in json.dumps(public)
    assert "system.slice" not in json.dumps(resources.dispatch("resource-observe", "agent-session", "infra-lead", {"server_id": server["id"]}))
    template = calibration_template(domain, single_node_gpu_count=1, single_node_pid_limit=740)
    assert template["limits"]["pid_limit"] == 740 and not template["recommendation_evidence"].get("pid_limit_failure")
    with pytest.raises(ValueError, match="PID"):
        resources.propose({"request_id": "swapped-pid-limit", **template, "limits": {**template["limits"], "pid_limit": 741}}, "swapped-session")
    with pytest.raises(ValueError):
        resources.propose({"request_id": "swapped-pid-parent", **template,
                           "recommendation_evidence": {**template["recommendation_evidence"], "pid_parent_sha256": "0" * 64}}, "swapped-session")
    def propose(session):
        fresh = calibration_template(domain, single_node_gpu_count=1, single_node_pid_limit=740)
        pending = resources.propose({"request_id": session, **fresh}, session)
        return {"proposal_id": pending["id"], "expected_digest": pending["digest"]}
    target = propose("first-pid")
    with pytest.raises(ValueError, match="未获"):
        resources.activate(target, owner=True)
    snapshot["ancestors"][0]["inode"] += 5
    resources.observe({"server_id": server["id"]})
    with pytest.raises(ValueError, match="PID"):
        resources.decide({**target, "decision": "allowed-once"}, owner=True)
    for session in ("next-pid", "third-pid"):
        target = propose(session)
        resources.decide({**target, "decision": "allowed-once"}, owner=True)
        task = resources.activate(target, owner=True)["task"]
        grant = resources.check_task(task, "start")
        assert grant["deployment_pid_binding"]["docker_parent"] == "system.slice" and grant["limits"]["pid_limit"] == 740
        resources.revoke({"grant_id": grant["id"]})
        with pytest.raises(ValueError, match="撤销"):
            resources.check_task(task, "start")


def test_single_node_template_can_be_approved_below_the_old_pid_default(fleet):
    service, servers, _, _, _ = fleet
    server = servers["node-0"]
    server["policy"]["max_pid_limit"] = 128
    choice = service.readiness({"server_ids": ["node-0"], "model_asset": "model-0"})["deployment_advice"]["preferred"]
    template = choice["proposal_template"]
    assert template["limits"]["pid_limit"] == 128
    service.infra.resources.within_policy(server, template["plan"], template["limits"])


@pytest.mark.parametrize("concurrency", [1, 4, 5, 8])
def test_ordinary_baseline_request_batch_reaches_requested_concurrency(fleet, concurrency):
    service = fleet[0]
    args = {"model_asset": "model-0", "server_ids": ["node-0"], "context_length": 512, "concurrency": concurrency}
    template = service.readiness(args)["deployment_advice"]["preferred"]["proposal_template"]
    workload = ResourceProposal.model_validate({"request_id": "verify-concurrency", **template}).plan.workload
    assert workload.concurrency == [concurrency] and workload.requests_per_case == max(4, concurrency)


@pytest.mark.parametrize(("engine", "context", "expected_input"), [
    ("sglang", 512, 462), ("vllm", 512, 464),
    ("sglang", 1024, 974), ("vllm", 1024, 976),
    ("sglang", 2048, 1024), ("vllm", 2048, 1024),
])
def test_proposed_fixed_output_load_respects_engine_headroom(fleet, engine, context, expected_input):
    service, _, _, _, images = fleet
    image = images[0]
    image["engine"] = image["stack_recipe"]["engine"] = engine
    image["environment"]["modules"] = {engine: True}
    result = service.readiness({"model_asset": "model-0", "server_ids": ["node-0"], "context_length": context})
    template = result["deployment_advice"]["preferred"]["proposal_template"]
    review = ResourceProposal.model_validate({"request_id": "context-headroom", **template})
    assert review.plan.workload.input_lengths == [expected_input]
    assert review.plan.workload.max_new_tokens == 48
    assert ("2 context tokens" in review.reason) == (engine == "sglang")


def test_background_for_unverified_models_uses_selected_fresh_hardware(fleet):
    service, servers, observations, _, _ = fleet
    observations["node-1"]["accelerator_platform"] = "cuda"
    servers["node-0"]["last_node_check"]["platform"] = "Linux"
    unknown = {"model_asset": "unknown"}
    def knowledge(ids):
        result = service.readiness({**unknown, "server_ids": ids})
        assert result["next_checks"] == ["select_registered_model"]
        assert result["deployment_advice"]["preferred"] is None
        return result["deployment_advice"]["knowledge"]

    assert knowledge(["node-0", "node-1"])["platforms"] == ["cuda", "musa"]
    assert knowledge(["node-1"])["platforms"] == ["cuda"]
    observations["node-0"]["received_at"] -= 700
    assert knowledge(["node-0"])["platforms"] == []
    observations["node-1"]["server_id"] = "node-0"
    assert knowledge(["node-1"])["references"] == []
    assert knowledge(["node-1"])["next_step"] == "verify_environment"


def test_three_node_inventory_selects_by_resources_and_results_are_stable(fleet):
    service, servers, observations, models, images = fleet
    original = service.assets.executor
    third = "node-z"
    servers[third] = copy.deepcopy(servers["node-1"])
    servers[third]["id"] = third
    servers[third]["last_node_check"]["node_identity"] = "e" * 64
    servers[third]["last_node_check"]["network_interfaces"][0]["address"] = "10.0.0.3"
    executor = copy.deepcopy(original("node-1"))
    executor.update(node_identity="e" * 64, machine_identity="d" * 64)
    executor["probe"]["executor_epoch"] = "3" * 32
    service.assets.executor = lambda key: executor if key == third else original(key)
    observations[third] = copy.deepcopy(observations["node-1"])
    observations[third].update(id="obs-z", server_id=third)
    observations[third]["identity"]["machine_fingerprint"] = executor["machine_identity"]
    observations[third]["gpus"][0].update(uuid="gpu-z", free_mib=31500)
    observations[third]["digest"] = digest({k: v for k, v in observations[third].items() if k != "digest"})
    models.append({**models[1], "id": "model-z", "server_id": third})
    images.append({**images[1], "id": "image-z", "server_id": third})
    observations["node-0"]["gpu_processes"] = [{"gpu_uuid": "gpu-0"}]
    request = {"model_asset": "model-0", "objective": "latency"}
    first = service.readiness(request)["deployment_advice"]
    reverse = service.readiness({**request, "server_ids": list(reversed(servers))})["deployment_advice"]
    assert first == reverse
    assert first["preferred"]["nodes"][0]["server_id"] == third and first["next_experiment"] == "compare_ttft"
    assert {c["topology"] for c in first["alternatives"]} == {"single_gpu", "prefill_decode"}
    exploratory = next(c for c in first["alternatives"] if c["topology"] == "prefill_decode")
    assert exploratory["pd_transport"] == "ssh_tcp" and "review_musa_tcp_site" in exploratory["required_checks"]
    assert "compose_pair_draft" in exploratory["required_checks"] and exploratory["basis"] == "capacity_estimate"
    assert all(n["server_id"] != "node-0" for c in first["alternatives"] for n in c["nodes"])
    observations[third]["server_id"] = "node-1"
    observations[third]["digest"] = digest({k: v for k, v in observations[third].items() if k != "digest"})
    mismatched = service.readiness(request)
    assert mismatched["deployment_advice"]["preferred"]["nodes"][0]["server_id"] == "node-1"
    assert next(row for row in mismatched["nodes"] if row["server_id"] == third)["idle_authorized_gpu_ids"] is None


def pair_adoption(service, **selection):
    query = {"model_asset": "model-0", "pd_transport": "ssh_tcp", "context_length": 512, "concurrency": 3, **selection}
    proposal = service.readiness(query, owner=True)["asset_proposal"]
    original = plan()
    nodes = [{**row, "address": next(n["address"] for n in original["nodes"] if n["server_id"] == row["server_id"]),
              "ports": next(n["ports"] for n in original["nodes"] if n["role"] == row["role"]),
              "limits": dict(proposal["limits_per_node"])} for row in proposal["roles"]]
    topology = {**original, "nodes": nodes, "request_id": "pair-adoption-01", "pd_transport": proposal["proposed_transport"],
                "max_concurrency": proposal["max_concurrency"], "context_length": proposal["context_length"],
                **({"max_new_tokens": proposal["max_new_tokens"]} if "max_new_tokens" in proposal else {}),
                "pd_memory_fraction": proposal["mem_fraction_static"], "duration_seconds": proposal["limits_per_node"]["duration_seconds"]}
    return {"query": query, "expected_digest": proposal["adoption_sha256"], "plan": topology}


def test_token_shape_controls_context_engine_headroom_and_pair_adoption(fleet):
    service, *_ = fleet
    query = {"model_asset": "model-0", "input_tokens": 4096, "output_tokens": 256}
    assert DistributedReadiness(**query).effective_context == 4354
    advice = service.readiness(query, owner=True)["deployment_advice"]
    baseline = advice["preferred"]["proposal_template"]
    assert baseline["plan"]["serving"]["context_length"] == 4354 and baseline["plan"]["serving"]["max_new_tokens"] == 256
    assert baseline["plan"]["workload"]["input_lengths"] == [4096] and baseline["plan"]["workload"]["max_new_tokens"] == 256
    changed = copy.deepcopy(baseline)
    changed["plan"]["workload"]["input_lengths"] = [4000]
    with pytest.raises(ValidationError, match="已选负载"):
        ResourceProposal.model_validate({"request_id": "mismatched-load", **changed})
    for bad in ({"context_length": 4096}, {"input_tokens": True}, {"output_tokens": 513}, {"input_tokens": 15}):
        with pytest.raises(ValidationError):
            service.readiness({**query, **bad})
    blocked = service.readiness({**query, "context_length": 4352})
    assert "workload_context_exceeded" in blocked["next_checks"] and blocked.get("asset_proposal") is None
    request = pair_adoption(service, input_tokens=128, output_tokens=72)
    with pytest.raises(ValueError, match="负载"):
        service.adopt({**request, "plan": {**request["plan"], "max_new_tokens": 32}})
    task = service.adopt(request)
    assert task["plan"]["max_new_tokens"] == 72 and task["adoption"]["query"]["input_tokens"] == 128
    revised = {**request["query"], "output_tokens": 96}
    result = service.readiness(revised, owner=True)
    assert all(c["source_task_id"] != task["id"] for c in result["candidates"])
    assert result["asset_proposal"]["max_new_tokens"] == 96
    pair = next(o for o in result["deployment_advice"]["alternatives"] if o["topology"] == "prefill_decode")
    assert "measure_distributed_workload" in pair["required_checks"]
    assert "distributed_output_limit" in service.readiness({**revised, "output_tokens": 300})["next_checks"]


def test_adopting_online_pd_requires_explicit_consent_and_preserves_the_suggested_limits(fleet):
    service, *_ = fleet
    request = pair_adoption(service)
    request["plan"]["pd_online_serving"] = True
    with pytest.raises(ValueError, match="布局、负载或限额"):
        service.adopt({**request, "plan": {**request["plan"], "max_new_tokens": 64}})
    accepted = service.adopt(request)
    assert accepted["status"] == "draft" and accepted["plan"]["pd_online_serving"] is True
    assert accepted["plan"]["max_new_tokens"] == 32 and "pd_decode_radix_cache" not in accepted["plan"]


@pytest.mark.pilot_scenario("cross_node")
def test_owner_adopts_the_current_pair_through_cli_then_agent_copies_only_a_saved_draft(fleet, tmp_path, monkeypatch, capsys):
    from pilot_host.bridge import HostDomain
    from pilot_host.business_cli import main
    from pilot_infra.service import InfraService

    service, _, observations, _, _ = fleet
    request = pair_adoption(service)
    public = service.readiness(request["query"], session_id="conversation")
    assert "adoption_sha256" not in public["asset_proposal"]
    assert all(address not in json.dumps(public) for address in ("10.0.0.1", "10.0.0.2"))
    infra = InfraService(tmp_path)
    monkeypatch.setattr("pilot_infra.distributed_service.DistributedService", lambda _: service)
    with pytest.raises(ValueError, match="Owner"):
        infra.dispatch("distributed-adopt", "conversation", "infra-lead", request)
    file = tmp_path / "pair.json"
    file.write_text(json.dumps(request), encoding="utf-8-sig")
    main(["--root", str(tmp_path), "distributed", "adopt", "--file", str(file)])
    task = json.loads(capsys.readouterr().out)
    assert task["status"] == "draft" and not task.get("review") and task["adoption"]["sha256"] == request["expected_digest"]
    assert [n["limits"] for n in task["plan"]["nodes"]] == [n["limits"] for n in request["plan"]["nodes"]]
    assert task["plan"]["max_concurrency"] == 3 and not task["plan"].get("pd_decode_radix_cache")
    assert "pd_online_serving" not in task["plan"]
    assert service.adopt(request)["id"] == task["id"] and len(service.list()) == 1
    reviewed = HostDomain(tmp_path).call("infra-distributed-review", role="owner", arguments={"task_id": task["id"]})
    assert reviewed["task"]["last_site_review"]["plan_digest"] == task["plan_digest"] and reviewed["task"]["status"] == "draft"
    assert not reviewed["review_digest"] and "review" not in reviewed["task"]
    assert [n["issue_code"] for n in reviewed["preflight"]["site_checks"]] == ["registration_missing"] * 2
    assert reviewed["preflight"]["ready_for_execution"] is False
    copy_args = {"request_id": "agent-copy-adopt", "source_task_id": task["id"]}
    copy_result = infra.call_tool("distributed_plan", "conversation", "infra-lead", copy_args)
    assert copy_result["requires_start"] and copy_result["execution_available"] is False
    assert not any(address in json.dumps(copy_result) for address in ("10.0.0.1", "10.0.0.2"))
    assert not service.get(copy_result["distributed_task"]["task_id"])["plan"].get("pd_decode_radix_cache")
    explicit = service.create({**request["plan"], "request_id": "owner-cache-draft", "pd_decode_radix_cache": True})
    copy_args.update(request_id="agent-cache-copy", source_task_id=explicit["id"])
    copy_result = infra.call_tool("distributed_plan", "conversation", "infra-lead", copy_args)
    assert copy_result["distributed_task"]["pd_decode_radix_cache"] is True
    with pytest.raises(ValidationError):
        service.copy_for_agent({**copy_args, "pd_decode_radix_cache": False}, "conversation")
    observations["node-0"]["received_at"] -= 700
    assert service.adopt(request)["id"] == task["id"]
    with service.store.db() as db:
        assert db.execute("SELECT COUNT(*) FROM locks").fetchone()[0] == 0


@pytest.mark.parametrize("change", ["busy", "locked_port", "replaced_node", "policy", "image", "scope", "workload", "limits", "address"])
def test_adopting_pair_rechecks_resources_and_does_not_persist_stale_inputs(fleet, change):
    service, servers, observations, _, images = fleet
    request = pair_adoption(service)
    if change == "busy":
        observations["node-0"]["gpu_processes"] = [{"gpu_uuid": observations["node-0"]["gpus"][0]["uuid"]}]
    elif change == "locked_port":
        with service.store.db() as db:
            db.execute("INSERT INTO locks VALUES(?,?)", ("node-0:port:31001", "another-task"))
    elif change == "replaced_node":
        observations["node-0"]["digest"] = "2" * 64
    elif change == "policy":
        servers["node-0"]["policy_revision"] += 1
    elif change == "image":
        images[0]["digest"] = "sha256:" + "5" * 64
    elif change == "scope":
        request["query"]["server_ids"] = ["node-0"]
    elif change == "workload":
        request["plan"]["max_concurrency"] = 4
    elif change == "limits":
        request["plan"]["nodes"][0]["limits"]["cpu_cores"] = 1
    else:
        request["plan"]["nodes"][0]["address"] = "10.99.0.7"
    with pytest.raises(ValueError):
        service.adopt(request)
    assert not service.list()


def test_concurrent_adoption_creates_one_draft_and_rechecks_the_last_observation(fleet, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    service, _, observations, _, _ = fleet
    request = pair_adoption(service)
    recommendation = service.readiness(request["query"], owner=True)
    monkeypatch.setattr(service, "readiness", lambda *args, **kw: recommendation)
    observations["node-0"]["digest"] = "4" * 64
    with pytest.raises(ValueError, match="重新比较"):
        service.adopt(request)
    assert not service.list()
    observations["node-0"]["digest"] = "b" * 64
    sync = Barrier(2)
    def current(*args, **kwargs):
        sync.wait(timeout=10)
        return recommendation
    monkeypatch.setattr(service, "readiness", current)
    with ThreadPoolExecutor(2) as workers:
        results = list(workers.map(service.adopt, [request, request]))
    assert results[0]["id"] == results[1]["id"] and len(service.list()) == 1
    other = copy.deepcopy(request)
    other["query"]["context_length"] += 1
    with pytest.raises(ValueError, match="其他资源建议"):
        service.adopt(other)


def test_tensor_parallel_uses_only_eligible_ranks_and_requires_a_compatible_stack(fleet):
    service, servers, observations, models, images = fleet
    server, obs = servers["node-0"], observations["node-0"]
    server["policy"]["approvable_gpu_ids"] = [0, 2, 4, 5]
    obs["gpus"] = [{**obs["gpus"][0], "index": i, "uuid": f"gpu-{i}", "free_mib": free}
                   for i, free in [(0, 10240), (1, 32000), (2, 30000), (4, 30400), (5, 32768)]]
    with service.store.db() as db:
        db.execute("INSERT INTO locks VALUES(?,?)", ("node-0:gpu:5", "other-task"))
    models[0]["manifest"]["files"][0]["bytes"] = 24 * 1024**3
    args = {"model_asset": "model-0", "server_ids": ["node-0"]}
    proposed = service.readiness(args)["deployment_advice"]["preferred"]
    assert proposed["topology"] == "single_node_tp" and proposed["tensor_parallel_size"] == 2
    assert proposed["nodes"][0]["gpu_ids"] == [2, 4] and proposed["mem_fraction_static"] <= 0.6
    images[0]["stack_recipe"]["capabilities"] = ["completions"]
    missing = service.readiness(args)["deployment_advice"]
    assert missing["preferred"] is None and "verify_rank_capacity" in missing["blocking_checks"]


@pytest.mark.parametrize("different", [{"name": "other"}, {"driver": "536.1"}, {"total_mib": 81920}])
def test_resource_matched_tp_and_pd_select_compatible_authorized_cards(fleet, different):
    service, servers, observations, models, images = fleet
    for server, obs, model, image in zip(servers.values(), observations.values(), models, images, strict=True):
        server["policy"]["approvable_gpu_ids"] = [2, 4, 6, 7]
        obs["gpus"] = [{"index": i, "uuid": f"gpu-{i}", "name": "fixture", "platform": "musa", "driver": "535.1",
                        "total_mib": 65536, "free_mib": free} for i, free in [(0, 65000), (2, 54000), (4, 54500), (6, 53000), (7, 65537)]]
        obs["gpus"][0]["driver"] = "400"
        obs["gpus"][2].update(different)
        obs["gpus"][3]["driver"] = "535.1.0"
        model["manifest"]["files"][0]["bytes"] = 52 * 1024**3
        image["stack_recipe"]["minimum_driver"] = "535.1.0"
    query = {"model_asset": "model-0", "server_ids": ["node-0"], "single_node_gpu_count": 2}
    for obs in (None, *observations.values()):
        if obs:
            obs["gpus"].reverse()
        choice = service.readiness(query)["deployment_advice"]["preferred"]
        assert choice["proposal_template"]["plan"]["gpu_ids"] == [2, 6]
        request = pair_adoption(service)
        assert [node["gpu_ids"] for node in request["plan"]["nodes"]] == [[2, 6], [2, 6]]
    for server in servers.values():
        server["policy"]["approvable_gpu_ids"] = [2, 4]
    assert service.readiness(query)["deployment_advice"]["preferred"]["nodes"][0]["gpu_ids"] == [2, 4]
    request = pair_adoption(service)
    draft = service.adopt(request)
    assert service.preflight(draft["plan"])["ready_for_review"]
    next(g for g in observations["node-0"]["gpus"] if g["index"] == 4)["driver"] = "535"
    assert service.readiness(query)["deployment_advice"]["preferred"] is None
    checked = service.preflight(draft["plan"])
    assert not checked["ready_for_review"] and any("驱动" in issue for issue in checked["issues"])


def test_fresh_fleet_without_executors_needs_preparation_while_other_node_is_stale(fleet):
    service, servers, observations, models, images = fleet
    draft = service.create(plan())
    for server_id, obs in observations.items():
        obs["gpus"] = [{**obs["gpus"][0], "index": i, "uuid": f"gpu-{i}"} for i in range(8)]
        servers[server_id]["policy"]["approvable_gpu_ids"] = list(range(8))
    servers["stale"] = {**servers["node-0"], "id": "stale"}
    observations["stale"] = {**observations["node-0"], "server_id": "stale", "received_at": service.clock() - 601}
    models.append({**models[0], "id": "model-stale", "server_id": "stale"})
    images.append({**images[0], "id": "image-stale", "server_id": "stale"})
    def absent(*args):
        raise ValueError("执行器未配置")
    service.assets.executor = absent
    recommendation = service.readiness({"model_asset": "model-0"})
    assert not recommendation["asset_proposal"] and not recommendation["deployment_advice"]["preferred"]
    assert not recommendation["ready_for_execution"] and "refresh_observation" in recommendation["deployment_advice"]["blocking_checks"]
    for node in recommendation["nodes"]:
        assert node["idle_authorized_gpu_ids"] is None and "prepare_executor" in node["next_checks"]
        assert ("refresh_observation" in node["next_checks"]) == (node["server_id"] == "stale")
    assert not service.preflight(draft["plan"])["ready_for_review"]
    inspection = service.inspect_for_agent({"task_id": draft["id"]})
    for node in inspection["nodes"]:
        checks = {r["check"]: r for r in node["preparation"]}
        assert checks["observation"]["status"] == "passed" and checks["devices"]["status"] == "unknown"
        assert checks["executor"]["action"] == checks["devices"]["action"] == "prepare_executor"
        assert "prepare_executor" in node["capacity_advice"]["next_checks"] and "refresh_observation" not in node["capacity_advice"]["next_checks"]
        assert "static_budget_bytes" not in node["capacity_advice"]
    observations["node-0"]["gpu_processes_known"] = False
    row = service.readiness({"model_asset": "model-0", "server_ids": ["node-0"]})["nodes"][0]
    assert {"prepare_executor", "refresh_observation"} <= set(row["next_checks"]) and row["idle_authorized_gpu_ids"] is None
    assert service.inspect_for_agent({"task_id": draft["id"]})["nodes"][0]["capacity_advice"]["next_checks"][0] == "refresh_observation"
    with service.store.db() as db:
        assert db.execute("SELECT COUNT(*) FROM locks").fetchone()[0] == 0


@pytest.mark.parametrize("change", [pytest.param("historical", marks=pytest.mark.pilot_scenario("resource_selection", workflow="checkpoint_capacity")),
                                   "one_card", "fits", "stale", "wrong_digest", "missing_card", "unknown_processes",
                                   "entire_node_short", "exact_fit", "incomplete_node"])
def test_unprepared_node_compares_archived_weight_files_with_the_largest_policy_cards(fleet, change):
    service, servers, observations, models, _ = fleet
    from tests.test_pd_runtime_recipe import asymmetric_catalog

    asymmetric_catalog(fleet, [0, 1], [0, 1], weight_bytes=30 * 1024**3)
    obs = observations["node-0"]
    for gpu, gib in zip(obs["gpus"], [8, 16], strict=True):
        gpu["total_mib"] = gib * 1024
    obs["gpus"].append({**obs["gpus"][0], "index": 2, "uuid": "outside-policy", "total_mib": 100 * 1024})
    if change == "entire_node_short":
        obs["gpus"][2]["total_mib"] = 4 * 1024
    elif change == "exact_fit":
        obs["gpus"][2]["total_mib"] = 14 * 1024
    elif change == "incomplete_node":
        del obs["gpus"][2]["total_mib"]
    elif change == "stale":
        obs["received_at"] = service.clock() - 601
    elif change == "fits":
        obs["gpus"][0]["total_mib"] = 20 * 1024
    elif change == "missing_card":
        servers["node-0"]["policy"]["approvable_gpu_ids"].append(3)
    elif change == "unknown_processes":
        obs["gpu_processes_known"] = False
    obs["digest"] = digest({k: v for k, v in obs.items() if k != "digest"}) if change != "wrong_digest" else "1"*64
    def absent(_):
        raise ValueError("Executor unavailable")
    service.assets.executor = absent
    original = service.assets.rows
    service.assets.rows = lambda table: [{**m, "status": "registered", "prepared": None} for m in original(table)]
    service.assets.historical_model_manifest = lambda asset, _: (None, {"manifest": next(m["manifest"] for m in models if m["id"] == asset["asset_id"])})
    query = {"model_asset": "model-0", "server_ids": ["node-0"], **({"single_node_gpu_count": 1} if change == "one_card" else {})}
    view = service.readiness(query)
    advice = view["deployment_advice"]
    assert advice["preferred"] is None and not view["ready_for_execution"]
    assert "prepare_executor" in advice["blocking_checks"] and view["nodes"][0]["idle_authorized_gpu_ids"] is None
    owner = service.readiness(query, owner=True)["deployment_advice"]
    if change in {"historical", "one_card", "entire_node_short", "exact_fit", "incomplete_node"}:
        amount, count = (16, 1) if change == "one_card" else (24, 2)
        assert advice["checkpoint_capacity"] == {"model_manifest_sha256": view["model_manifest_digest"], "nodes": [{
            "server_id": "node-0", "gpu_count": count, "nominal_bytes": amount * 1024**3, "weight_bytes": 30 * 1024**3,
            "observation_sha256": obs["digest"], "manifest_basis": "historical"}]}
        row = owner["checkpoint_capacity"]["nodes"][0]
        if change == "incomplete_node":
            assert "whole_node" not in row
        else:
            total, minimum = {"entire_node_short": (28, None), "exact_fit": (38, 2)}.get(change, (124, 1))
            widths = [w for w in (1, 2) if minimum is not None and w >= minimum]
            assert row["whole_node"] == {"gpu_count": 3, "nominal_bytes": total * 1024**3, "minimum_weight_gpu_count": minimum,
                                         **({"attention_tp_widths": widths} if minimum is not None else {})}
        assert "proposal_template" not in row
    else:
        assert "checkpoint_capacity" not in advice and "checkpoint_capacity" not in owner


@pytest.mark.pilot_scenario("resource_selection", workflow="checkpoint_capacity")
def test_whole_node_weight_lower_bound_is_filtered_by_attention_layout_without_authorizing_devices(fleet):
    from tests.test_pd_runtime_recipe import asymmetric_catalog

    service, servers, observations, models, _ = fleet
    asymmetric_catalog(fleet, [0, 1], [0, 1], weight_bytes=406_151_669_464)
    manifest = models[0]["manifest"]
    text = {"num_attention_heads": 32, "num_key_value_heads": 2, "num_hidden_layers": 2,
            "layer_types": ["linear_attention", "full_attention"], "linear_num_key_heads": 8, "linear_num_value_heads": 32}
    config = {"architectures": ["Qwen3_5MoeForConditionalGeneration"], "text_config": text}
    manifest["config"] = config
    manifest["files"][0]["sha256"] = digest(config)
    manifest["digest"] = models[0]["manifest_digest"] = digest(manifest["files"])
    obs = observations["node-0"]
    obs["gpus"] = [{**obs["gpus"][0], "index": i, "uuid": f"gpu-{i}", "total_mib": 80 * 1024} for i in range(8)]
    obs["digest"] = digest({k: v for k, v in obs.items() if k != "digest"})
    def absent(_):
        raise ValueError("Executor unavailable")
    service.assets.executor = absent
    query = {"model_asset": "model-0", "server_ids": ["node-0"]}
    view = service.readiness(query, owner=True)
    advice = view["deployment_advice"]
    row, = advice["checkpoint_capacity"]["nodes"]
    assert row["whole_node"] == {"gpu_count": 8, "nominal_bytes": 640 * 1024**3, "minimum_weight_gpu_count": 5, "attention_tp_widths": [8]}
    assert not advice["preferred"] and not view["ready_for_execution"] and servers["node-0"]["policy"]["approvable_gpu_ids"] == [0, 1]
    assert "whole_node" not in service.readiness(query)["deployment_advice"]["checkpoint_capacity"]["nodes"][0]


@pytest.mark.parametrize(("change", "expected"), [("replicated", [2, 4, 8]), ("linear_heads", [2]), ("incomplete", None),
                                                ("custom", None), ("unknown_arch", None), ("unknown_layers", None), ("no_width", [])])
def test_weight_review_tp_widths_preserves_unknown_models_and_rejects_incompatible_head_groups(change, expected):
    from pilot_infra.pd_capacity import weight_review_tp_widths

    text = {"num_attention_heads": 32, "num_key_value_heads": 2, "num_hidden_layers": 2, "layer_types": ["linear_attention", "full_attention"],
            "linear_num_key_heads": 8, "linear_num_value_heads": 32}
    config = {"architectures": ["Qwen3_5MoeForConditionalGeneration"], "text_config": text}
    if change in ("linear_heads", "no_width"):
        text["linear_num_key_heads"] = 6
    elif change == "incomplete":
        del text["linear_num_value_heads"]
    elif change == "custom":
        config["auto_map"] = {"AutoModel": "custom.Model"}
    elif change == "unknown_arch":
        config["architectures"] = ["OtherForCausalLM"]
    elif change == "unknown_layers":
        text["layer_types"] = ["sliding_attention", "full_attention"]
    assert weight_review_tp_widths(config, 5 if change == "no_width" else 2, 16) == expected


@pytest.mark.parametrize(("change", "action"), [("worker_version", "prepare_executor"), ("fingerprint", "verify_node"), ("platform", "verify_node")])
def test_changed_executor_does_not_admit_fresh_cards_or_repeat_observation(fleet, monkeypatch, change, action):
    service, _, observations, _, _ = fleet
    draft = service.create(plan())
    if change == "worker_version":
        monkeypatch.setattr("pilot_infra.distributed_preparation.worker_current", lambda _: False)
    elif change == "fingerprint":
        observations["node-0"]["identity"]["machine_fingerprint"] = "d" * 64
    else:
        observations["node-0"]["accelerator_platform"] = "cuda"
    args = {"model_asset": "model-0", "server_ids": ["node-0"]}
    rec = service.readiness(args)
    assert rec["nodes"][0]["idle_authorized_gpu_ids"] is None and rec["deployment_advice"]["preferred"] is None
    assert action in rec["nodes"][0]["next_checks"] and "refresh_observation" not in rec["nodes"][0]["next_checks"]
    node = service.inspect_for_agent({"task_id": draft["id"]})["nodes"][0]
    assert next(r for r in node["preparation"] if r["check"] == "devices")["action"] == action
    assert action in node["capacity_advice"]["next_checks"] and "refresh_observation" not in node["capacity_advice"]["next_checks"]


@pytest.mark.parametrize(("change", "check"), [
    ("stale", "refresh_observation"), ("policy", "review_policy"), ("foreign_image", "verify_serving_image"),
    ("busy_unknown", "refresh_observation"), ("context", "check_context_limit"),
    ("hybrid", "inspect_cache_layout"), ("host", "verify_host_limits"), ("image_id", "verify_serving_image"),
])
def test_missing_evidence_is_actionable_without_selection(fleet, change, check):
    service, servers, observations, models, images = fleet
    obs = observations["node-0"]
    if change == "stale":
        obs["received_at"] -= 1000
    elif change == "policy":
        servers["node-0"]["policy"]["mode"] = "observe"
    elif change == "foreign_image":
        images[0]["environment"]["probe_model"]["manifest_digest"] = "c" * 64
    elif change == "busy_unknown":
        obs["gpu_processes_known"] = False
    elif change == "context":
        models[0]["manifest"]["config"]["max_position_embeddings"] = 512
    elif change == "hybrid":
        models[0]["manifest"]["config"]["kv_lora_rank"] = 64
    elif change == "host":
        obs["disks"] = []
    else:
        images[0]["digest"] = "latest"
    result = service.readiness({"server_ids": ["node-0"], "model_asset": "model-0"})["deployment_advice"]
    assert result["status"] == "needs_evidence" and result["preferred"] is None
    assert result["next_experiment"] == "verify_capacity" and check in result["blocking_checks"]


def hybrid_manifest():
    config = {
        "num_hidden_layers": 40, "layer_types": ["linear_attention"] * 30 + ["full_attention"] * 10,
        "num_key_value_heads": 2, "num_attention_heads": 16, "hidden_size": 2048, "head_dim": 256,
        "max_position_embeddings": 32768, "num_experts": 256, "num_experts_per_tok": 8,
    }
    sizes = {"config.json": 400, "tokenizer.json": 1, "model.safetensors.index.json": 50,
             "model-00001-of-00002.safetensors": 2**32, "model-00002-of-00002.safetensors": 2**31}
    files = [{"path": path, "bytes": size, "sha256": digest(path)} for path, size in sizes.items()]
    return {"config": {"model_type": "fixture", "architectures": ["FixtureForGeneration"], "text_config": config},
            "files": files, "bytes": sum(sizes.values()), "digest": digest(files)}


def configure_hybrid(model, image):
    manifest = hybrid_manifest()
    model.update(manifest=manifest, manifest_digest=manifest["digest"])
    image["environment"]["probe_model"]["manifest_digest"] = manifest["digest"]
    return manifest


@pytest.fixture
def reviewable_calibration(tmp_path, monkeypatch, request):
    return calibration_fleet(tmp_path, monkeypatch, getattr(request, "param", [0]))


def calibration_fleet(tmp_path, monkeypatch, ids, *, free_mib=None, platform="musa"):
    import hashlib
    from pathlib import Path

    from pilot_infra import fleet_worker
    from pilot_infra.distributed_service import DistributedService
    from pilot_infra.resource_transport import ResourceTransport
    from pilot_infra.service import InfraService

    catalog, servers, observations, models, images = make_plan_catalog(tmp_path, monkeypatch)
    domain = DistributedService(InfraService(tmp_path, spawn_jobs=False))
    node = "node-0"
    server = servers[node]
    server.update(label="Fixture node", baseline_gpu_ids=ids, docker={"mode": "direct"})
    server["policy"]["approvable_gpu_ids"] = ids
    server["connection"] = {"transport": "ssh", "target": {"host": "fixture.invalid", "port": 22,
                            "username": "fixture", "auth": "agent"}, "jumps": []}
    executor = catalog.assets.executor(node)
    executor.update(enabled=True, server_revision=1, server_id=node, server_snapshot=server, platform=platform)
    executor["probe"].update(boot_id="00000000-0000-4000-8000-000000000001",
                             worker_sha256=hashlib.sha256(Path(fleet_worker.__file__).read_bytes()).hexdigest())
    model, image = models[0], images[0]
    manifest = configure_hybrid(model, image)
    stack = image["stack_recipe"]
    stack.update(image_probe_profile="sglang_pd", python_path="/usr/bin/python3", platform=platform)
    env = image["environment"]
    env.update(python_path=stack["python_path"], probe_accelerator=platform)
    env.setdefault("packages", {}).update(torch="2.5.0", torch_musa="2.5.0", sglang="0.5.17")
    env["modules"].update(torch=True, torch_musa=True)
    env["cli_checks"].update(sglang_runtime_import=True, sglang_model_class_import=True)
    prepared_model = {"path": model["path"], "manifest": manifest}
    prepared_image = {"digest": image["digest"], "environment": image["environment"],
                      "runtime_fingerprint": {"schema_version": 1, "image_digest": image["digest"], "runtime_sha256": "d" * 64}}
    with domain.registry.db() as db:
        db.execute("INSERT INTO servers VALUES(?,?,?)", (node, 1, json.dumps(server)))
        db.execute("INSERT INTO fleet_executors VALUES(?,?)", (node, json.dumps(executor)))
        db.execute("INSERT INTO fleet_stacks VALUES(?,?,?)", (stack["id"], 1, json.dumps({"recipe": stack})))
        for kind, item, prepared in (("model", model, prepared_model), ("image", image, prepared_image)):
            asset = {"asset_id": item["id"], "label": item["id"], "server_id": node, "kind": kind, "status": "ready",
                     "prepared": prepared, "stack_id": stack["id"]}
            db.execute("INSERT INTO fleet_assets VALUES(?,?,?)", (item["id"], 1, json.dumps(asset)))
    observation = {k: v for k, v in observations[node].items()
                   if k not in {"id", "digest", "received_at", "server_revision", "policy_revision", "server_id"}}
    gpu = observation["gpus"][0]
    observation["accelerator_platform"] = platform
    observation["gpus"] = [{**gpu, "index": i, "platform": platform, "uuid": f"GPU-{i}" if platform == "cuda" else f"musa-{i + 1:02x}:00.0", "name": "Fixture GPU",
                            "free_mib": free_mib if free_mib is not None else (8400 if len(ids) > 1 else gpu["free_mib"])} for i in ids]
    monkeypatch.setattr(ResourceTransport, "observe", lambda self, server, **options: copy.deepcopy(observation))
    resources = domain.infra.resources
    resources.observe({"server_id": node})
    return domain, server, observation, model, image, resources


def calibration_template(domain, **changes):
    request = {"model_asset": "model-0", "server_ids": ["node-0"], **changes}
    result = domain.readiness(request, owner=True)
    advice = result["deployment_advice"]
    calibration = advice["calibration"]
    assert advice["preferred"] is None and result["ready_for_execution"] is False
    assert calibration["ready_for_execution"] is False and calibration["execution_blockers"] == []
    return calibration["targets"][0]["proposal_template"]


def activate_review_template(domain, session, template):
    resources = domain.infra.resources
    proposed = resources.dispatch("resource-propose", session, "owner", {"request_id": "proposal-" + session, **template})
    target = {"proposal_id": proposed["id"], "expected_digest": proposed["digest"]}
    resources.decide({**target, "decision": "allowed-once"}, owner=True)
    return resources.activate(target, owner=True)["task"]


def run_calibrated_trial_fixture(domain, task, monkeypatch, profile=None, *, operator_scenario=None, node_root=None):
    import base64
    import hashlib
    import threading
    import uuid
    from itertools import count, cycle

    import httpx

    from pilot_infra import worker
    from pilot_infra.fleet_transport import FleetTransport
    from pilot_infra.remote_engine import RemoteEngine

    service = domain.infra
    jobs, live = {}, {}
    reference_digest = None
    answers = cycle(["A", "4", "猫", '{"ok":true}'])
    native_requests = count()
    batch = threading.Barrier(task["plan"]["workload"]["concurrency"][0])

    def node_call(self, server, executor, action, payload):
        nonlocal reference_digest
        if action == "probe":
            return {**executor["probe"], "node_identity": executor["node_identity"]}
        if action == "identity":
            return copy.deepcopy(live.get(payload["task_id"], {"passed": False}))
        if action == "manifest":
            return domain.infra.assets.validate(task["plan"])[1]["manifest"]
        if action == "logs":
            return {"text": ""}
        if action == "service_profile" and profile is not None:
            return profile(payload)
        operation = payload["operation_id"]
        if action == "cancel":
            assert operation == live[task["id"]]["launch_operation"]
            return {"cancelled": True}
        if action == "lookup":
            return jobs.get(operation)
        if action == "submit":
            req = payload["request"]
            assert req["task_id"] == task["id"] and operation not in jobs
            selected = req["gpu_ids"]
            if req["action"] == "launch":
                assert req.get("reviewed_weight_load_mode") == req["candidate"]["serving"].get("weight_load_mode") == task["plan"]["serving"].get("weight_load_mode")
                if profile is None:
                    reviewed = req["trial_devices"]
                    assert reviewed["boot_id"] == req["boot_id"]
                    assert reviewed["gpu_uuids"] == [f"musa-{i + 1:02x}:00.0" for i in selected]
                    assert len(reviewed["min_free_mib"]) == len(selected) and min(reviewed["min_free_mib"]) > 0
                else:
                    assert req["profile_grant_id"] == task["plan"]["authorization_id"]
                instance = {"passed": True, "runtime": "remote-docker", "engine": "sglang", "container_id": digest(operation),
                            "started_at": operation, "launch_operation": operation, "model_manifest": req["model"]["manifest_digest"],
                            "image": req["image"]["digest"], "config_digest": req["candidate"]["digest"],
                            "machine_identity": req["machine_identity"], "boot_id": req["boot_id"], "gpu_ids": selected,
                            "checks": dict.fromkeys(("devices", "command", "container", "node", "weights", "environment",
                                                      "cpu", "memory", "isolation", "running", "lease", "labels", "image"), True)}
                live[task["id"]] = instance
                if req["limits"].get("pid_limit") is not None:
                    assert req["limits"]["pid_limit"] == 640 and req["pid_limit_grant_id"] == task["plan"]["authorization_id"]
                    instance["effective_pid_limit"] = 640
                    instance["checks"]["pid_limit"] = True
                if req.get("operator_artifact"):
                    from pilot_infra.fleet_worker import operator_material

                    assert "source_root" not in json.dumps(req)
                    instance["operator_mount"], _ = operator_material(node_root, req, operation)
                    instance["checks"]["operator_mount"] = True
                    reference_digest = reference_digest or req["candidate"]["digest"]
                result = {"passed": True, "identity": instance}
            elif req["action"] == "adapter_check":
                result = {"options": {}, "source_sha256": hashlib.sha256(base64.b64decode(req["adapter_source"])).hexdigest(),
                          "image": req["image"]["digest"]}
            else:
                assert req["action"] == "stop" and req["expected_launch"] == live.pop(task["id"])["launch_operation"]
                result = {"stopped": True}
            jobs[operation] = {"operation_id": operation, "request": req, "request_digest": digest(req), "status": "completed",
                               "result": result, "boot_id": req["boot_id"]}
        assert action in {"submit", "status"}
        return jobs[operation]

    def inference(request):
        if request.url.path == "/stop_profile" and profile is not None:
            return httpx.Response(200)
        payload = json.loads(request.content)
        identifier = uuid.uuid4().hex
        if "messages" in payload:
            event = {"id": identifier, "model": payload["model"], "choices": [{"delta": {"content": next(answers)}}],
                     "usage": {"completion_tokens": 1}}
        else:
            assert request.url.path == "/generate"
            if operator_scenario:
                import time

                time.sleep(0.08 if live[task["id"]]["config_digest"] == reference_digest else 0.01)
            if next(native_requests) >= 2:
                batch.wait(timeout=15)
            event = {"text": "sample", "meta_info": {"id": identifier, "prompt_tokens": len(payload["input_ids"]),
                     "completion_tokens": payload["sampling_params"]["max_new_tokens"], "cached_tokens": 0}}
        return httpx.Response(200, text="data: " + json.dumps(event) + "\n\ndata: [DONE]\n\n")

    with monkeypatch.context() as patch:
        original, transport = httpx.AsyncClient, httpx.MockTransport(inference)
        patch.setattr(httpx, "AsyncClient", lambda **args: original(transport=transport, **args))
        if profile is not None:
            sync = httpx.Client
            def control(request):
                if request.url.path == "/start_profile":
                    assert json.loads(request.content)["output_dir"].startswith("/pilot-profile/")
                return httpx.Response(200 if request.url.path in {"/start_profile", "/stop_profile"} else 404, json={})
            patch.setattr(httpx, "Client", lambda **kwargs: sync(transport=httpx.MockTransport(control), **kwargs))
        patch.setattr(FleetTransport, "call", node_call)
        patch.setattr(RemoteEngine, "endpoint", lambda self: "http://inference.invalid")
        task = service.control(task["id"], "start", {"request_id": "start-trial", "expected_revision": task["revision"]})["task"]
        if operator_scenario:
            return operator_scenario(task)
        candidate = service.candidate(task, {"request_id": "measured-trial", "serving": task["plan"]["serving"],
                                             "reason": "Measure the approved calibrated settings"})
        for action in ("launch", "test"):
            job = service.submit(task, action, candidate["id"])["job_id"]
            result = worker.run(domain.root, job)
            assert service.store.operation(job)["status"] == "completed", result
        assert result["passed"], result
        assert service.finish(task)["passed"]
        current = service.store.get(task["id"])
        stopped = service.control(task["id"], "stop_service", {"request_id": "stop-trial", "expected_revision": current["revision"]})
        assert worker.run(domain.root, stopped["task"]["state"]["active_job"])["passed"]
        assert not live and service.store.get(task["id"])["state"]["service_candidate"] is None
        return job


@pytest.mark.parametrize("selection", [{}, {"input_tokens": 192, "output_tokens": 72}])
def test_calibrated_layouts_require_new_approval_and_complete_independent_serving_jobs(tmp_path, monkeypatch, selection):
    from pilot_infra import worker
    from pilot_infra.deployment_comparison import load_run
    from tests.test_capacity_calibration import (
        eligible_calibration_traces,
        install_calibration_node,
        start,
    )

    domain, _, _, _, _, resources = calibration_fleet(tmp_path, monkeypatch, [0, 1], free_mib=29500)
    install_calibration_node(monkeypatch, eligible_calibration_traces)
    query = {"model_asset": "model-0", "server_ids": ["node-0"], "context_length": 512, "concurrency": 2, **selection}
    def advice(**scope):
        return domain.readiness(query, **scope)["deployment_advice"]
    targets = advice(owner=True)["calibration"]["targets"]
    assert [t["gpu_ids"] for t in targets] == [[0], [0, 1]]
    for width, target in enumerate(targets, 1):
        task = activate_review_template(domain, f"calibration-{width}", target["proposal_template"])
        assert task["plan"]["workload"]["input_lengths"] == [selection.get("input_tokens", 462)]
        assert task["plan"]["workload"]["max_new_tokens"] == selection.get("output_tokens", 48)
        job = start(domain.infra, task)["task"]["state"]["active_job"]
        result = worker.run(domain.root, job)
        assert result["passed"], result
    current = advice(owner=True)
    options = [current["preferred"], *current["alternatives"]]
    assert [o["tensor_parallel_size"] for o in options] == [1, 2]
    tests_by_width = {}
    for option in options:
        width = option["tensor_parallel_size"]
        template = option["proposal_template"]
        assert option["basis"] == "calibrated_trial" and len(option["required_free_mib"]) == width
        with pytest.raises(ValueError):
            resources.propose({"request_id": f"unbound-{width}", **template}, f"unbound-{width}")
        session = f"trial-{width}"
        task = activate_review_template(domain, session, template)
        scoped = advice(session_id=session)["calibration"]["targets"]
        assert [t["gpu_ids"] for t in scoped if t.get("calibration_observation")] == [task["plan"]["gpu_ids"]]
        test_job = run_calibrated_trial_fixture(domain, task, monkeypatch)
        tests_by_width[width] = test_job
        with domain.store.db() as db:
            summary = {"job_id": test_job}
            _, _, cases, _, _ = load_run(domain.infra, db, summary)
            assert summary["quality"] == {"attempted": 4, "passed": 4}
            assert cases[selection.get("input_tokens", 462), 2]["peak_client_concurrency"] == 2
            assert not db.execute("SELECT 1 FROM locks WHERE task_id=?", (task["id"],)).fetchone()
    report = advice(owner=True)["layout_comparison"]
    assert report["status"] == "measured", report
    assert {len(r["gpu_ids"]): r["job_id"] for r in report["results"]} == tests_by_width
    assert all(r["successful"] == r["attempted"] == 4 and r.get("calibration") for r in report["results"])
    assert all((r["input_tokens"], r["output_tokens"]) == (selection.get("input_tokens", 462), selection.get("output_tokens", 48)) for r in report["results"])
    other_load = domain.readiness({**query, "input_tokens": 200}, owner=True)["deployment_advice"]
    assert all(not t.get("calibration_observation") for t in other_load["calibration"]["targets"])
    if report["winner"]:
        assert report["winner"]["value"] == min(r["value"] for r in report["results"])
    else:
        assert report["reason"] == "tied"
    key = report["evidence_sha256"]
    saved = domain.infra.dispatch("layout-decision-save", "", "owner", {"query": query, "expected_sha256": key})
    assert saved["id"] == key and saved["report"] == report and saved["source_status"] == "verified"
    assert domain.infra.dispatch("layout-decision-get", "", "owner", {"id": key}) == saved


def test_available_calibration_or_deployment_remains_the_next_step_after_another_retry_failed():
    from pilot_infra.deployment_advice import advice_result

    request = DistributedReadiness(model_asset="model", objective="latency")
    blocked = {"gpu_ids": [0], "review_blocker": "review_weight_loading_retry"}
    other = {"gpu_ids": [1], "proposal_template": {"plan": {}}}
    mixed = {"targets": [blocked, other], "execution_blockers": []}
    assert advice_result(request, calibration=mixed)["next_experiment"] == "measure_state_pool"
    baseline = {"topology": "single_gpu", "total_gpus": 1, "engine": "sglang", "nodes": [{"server_id": "other", "gpu_ids": [1], "image_asset": "image"}]}
    exhausted = {"targets": [blocked], "execution_blockers": ["review_weight_loading_retry"]}
    ready = advice_result(request, [baseline], calibration=exhausted)
    assert ready["next_experiment"] == "compare_ttft" and ready["blocking_checks"] == []


def reverify_calibration_image(domain, old, name):
    with domain.registry.db() as db:
        revision, raw = db.execute("SELECT revision,data FROM fleet_assets WHERE id=?", (old,)).fetchone()
        data = {**json.loads(raw), "asset_id": name, "label": name}
        db.execute("DELETE FROM fleet_assets WHERE id=?", (old,))
        db.execute("INSERT INTO fleet_assets VALUES(?,?,?)", (name, revision + 1, json.dumps(data)))


@pytest.mark.parametrize(("archive_changed_before_dispatch", "new_registration"), [
    (False, False), (True, False),
    pytest.param(False, True, marks=pytest.mark.pilot_scenario("resource_selection", workflow="recovered_calibration_retry")),
])
def test_thread_failure_requires_an_independent_sequential_calibration_and_retains_mode_in_trial(
        reviewable_calibration, monkeypatch, archive_changed_before_dispatch, new_registration):
    from pilot_infra import worker
    from pilot_infra.contracts import ServingConfig
    from pilot_infra.fleet_transport import FleetTransport
    from tests.test_capacity_calibration import (
        WEIGHT_LOADER_STDERR,
        calibration_failure_archive,
        eligible_calibration_traces,
        install_calibration_node,
        log_tail,
        start,
    )

    assert "weight_load_mode" not in ServingConfig().model_dump()
    with pytest.raises(ValidationError):
        ServingConfig(weight_load_mode="parallel")
    domain, _, observation, _, _, resources = reviewable_calibration
    query = {"model_asset": "model-0", "server_ids": ["node-0"], "context_length": 512, "concurrency": 1}
    def advice(**scope):
        return domain.readiness(query, **scope)["deployment_advice"]
    base = advice(owner=True)["calibration"]["targets"][0]["proposal_template"]
    failed = activate_review_template(domain, "failed-weights", base)
    job = start(domain.infra, failed)["task"]["state"]["active_job"]
    install_calibration_node(monkeypatch)
    original = FleetTransport.call
    def report_failure(transport, server, executor, action, payload):
        row = original(transport, server, executor, action, payload)
        if action not in {"status", "recover_calibration"}:
            return row
        binding = domain.store.operation(job)["data"]["calibration_binding"]
        archive = {**calibration_failure_archive(binding), "exit_code": 247, "stderr": log_tail(WEIGHT_LOADER_STDERR)}
        return {**row, "status": "failed", "cleanup_confirmed": True, "failure_log": {"status": "captured", "sha256": digest(archive)},
                **({"failure_archive": archive} if payload.get("include_failure_log") else {})}
    monkeypatch.setattr(FleetTransport, "call", report_failure)
    result = worker.run(domain.root, job)
    assert not result["passed"] and result["cleanup_confirmed"] and result["failure_log"]["failure_layer"] == "weight_loader_thread_creation"
    assert advice(owner=True)["calibration"]["targets"][0]["proposal_template"] == base
    with domain.registry.db() as db:
        executor = json.loads(db.execute("SELECT data FROM fleet_executors WHERE server_id='node-0'").fetchone()[0])
        boot = executor["probe"]["boot_id"]
        executor["probe"].update(executor_epoch="d" * 32, sglang_sequential_weight_load=1, boot_id="00000000-0000-4000-8000-000000000008")
        db.execute("UPDATE fleet_executors SET data=? WHERE server_id='node-0'", (json.dumps(executor),))
    assert "calibration_failure" not in advice(owner=True)["calibration"]["targets"][0]["proposal_template"]["recommendation_evidence"]
    with domain.registry.db() as db:
        executor["probe"]["boot_id"] = boot
        db.execute("UPDATE fleet_executors SET data=? WHERE server_id='node-0'", (json.dumps(executor),))
    gpu = observation["gpus"][0]
    original_uuid = gpu["uuid"]
    gpu["uuid"] = "musa-ff:00.0"
    resources.observe({"server_id": "node-0"})
    assert "calibration_failure" not in advice(owner=True)["calibration"]["targets"][0]["proposal_template"]["recommendation_evidence"]
    gpu["uuid"] = original_uuid
    resources.observe({"server_id": "node-0"})
    if new_registration:
        reverify_calibration_image(domain, base["plan"]["image_asset"], "reverified-image")
    retry = advice(owner=True)["calibration"]["targets"][0]["proposal_template"]
    reference = retry["recommendation_evidence"]["calibration_failure"]
    assert reference == {"task_id": failed["id"], "job_id": job, "evidence_sha256": domain.store.operation(job)["data"]["result"]["evidence_sha256"],
                         "failure_log_sha256": result["failure_log"]["sha256"]}
    expected_image = "reverified-image" if new_registration else base["plan"]["image_asset"]
    assert retry["plan"] == {**base["plan"], "image_asset": expected_image, "serving": {**base["plan"]["serving"], "weight_load_mode": "sequential"}}
    assert retry["limits"] == base["limits"] and retry["recommendation_evidence"]["executor_binding_sha256"] != base["recommendation_evidence"]["executor_binding_sha256"]
    assert "calibration_failure" not in advice(session_id="unrelated")["calibration"]["targets"][0]["proposal_template"]["recommendation_evidence"]
    assert advice(session_id="failed-weights")["calibration"]["targets"][0]["proposal_template"] == retry
    if new_registration:
        assert retry["recommendation_evidence"]["image_revision"] != base["recommendation_evidence"]["image_revision"]
        with domain.registry.db() as db:
            raw = db.execute("SELECT data FROM fleet_assets WHERE id='model-0'").fetchone()[0]
            changed = json.loads(raw)
            changed["prepared"]["manifest"]["config"]["hidden_act"] = "changed"
            db.execute("UPDATE fleet_assets SET data=? WHERE id='model-0'", (json.dumps(changed),))
        assert "calibration_failure" not in advice(owner=True)["calibration"]["targets"][0]["proposal_template"]["recommendation_evidence"]
        with domain.registry.db() as db:
            db.execute("UPDATE fleet_assets SET data=? WHERE id='model-0'", (raw,))
            changed = {**executor, "cuda_runtime": {"mode": "device-bind", "driver_mounts": ["/changed"]}}
            db.execute("UPDATE fleet_executors SET data=? WHERE server_id='node-0'", (json.dumps(changed),))
        assert "calibration_failure" not in advice(owner=True)["calibration"]["targets"][0]["proposal_template"]["recommendation_evidence"]
        with domain.registry.db() as db:
            db.execute("UPDATE fleet_executors SET data=? WHERE server_id='node-0'", (json.dumps(executor),))
    with domain.store.db() as db:
        grant = json.loads(db.execute("SELECT data FROM resource_grants WHERE task_id=?", (failed["id"],)).fetchone()[0])
        ended = grant["expires_at"] + 3600
        db.execute("UPDATE operations SET data=json_set(data,'$.ended_epoch',?) WHERE id=?", (ended, job))
    assert advice(owner=True)["calibration"]["targets"][0]["proposal_template"] == retry
    with domain.store.db() as db:
        started = json.loads(db.execute("SELECT data FROM operations WHERE id=?", (job,)).fetchone()[0])["started_epoch"]
        db.execute("UPDATE operations SET data=json_set(data,'$.started_epoch',?) WHERE id=?", (ended, job))
    assert "calibration_failure" not in advice(owner=True)["calibration"]["targets"][0]["proposal_template"]["recommendation_evidence"]
    with domain.store.db() as db:
        db.execute("UPDATE operations SET data=json_set(data,'$.started_epoch',?) WHERE id=?", (started, job))
    different_load = domain.readiness({**query, "context_length": 1024}, owner=True)["deployment_advice"]["calibration"]["targets"]
    assert all("calibration_failure" not in target.get("proposal_template", {}).get("recommendation_evidence", {}) for target in different_load)
    for key in ("job_id", "failure_log_sha256", "evidence_sha256"):
        changed = copy.deepcopy(retry)
        changed["recommendation_evidence"]["calibration_failure"][key] = "e" * len(reference[key])
        with pytest.raises(ValueError):
            resources.propose({**changed, "request_id": "changed-provenance"}, "other-review", owner=True)
    archive_path = domain.store.path(failed["id"], f"jobs/{job}/calibration-failure.json")
    saved = archive_path.read_bytes()
    archive_path.write_bytes(b"{}")
    assert "calibration_failure" not in advice(owner=True)["calibration"]["targets"][0]["proposal_template"]["recommendation_evidence"]
    with pytest.raises(ValueError):
        resources.propose({**retry, "request_id": "tampered-archive"}, "other-review", owner=True)
    archive_path.write_bytes(saved)
    calls = install_calibration_node(monkeypatch, eligible_calibration_traces)
    task = activate_review_template(domain, "sequential-calibration", retry)
    assert task["plan"]["authorization_id"] != failed["plan"]["authorization_id"]
    good_job = start(domain.infra, task)["task"]["state"]["active_job"]
    pending = advice(owner=True)["calibration"]["targets"]
    assert all("proposal_template" not in t for t in pending)
    if archive_changed_before_dispatch:
        archive_path.write_bytes(b"{}")
    measured = worker.run(domain.root, good_job)
    if archive_changed_before_dispatch:
        assert not measured["passed"] and measured["cleanup_confirmed"] and "submit" not in calls
        archive_path.write_bytes(saved)
        blocked = advice(owner=True)
        assert blocked["next_experiment"] == "review_weight_loading_retry" and "review_weight_loading_retry" in blocked["blocking_checks"]
        assert "measure_state_pool" not in blocked["blocking_checks"]
        current = blocked["calibration"]
        assert current["execution_blockers"] == ["review_weight_loading_retry"] and "proposal_template" not in current["targets"][0]
        return
    assert measured["passed"], measured
    template = advice(owner=True)["preferred"]["proposal_template"]
    assert template["plan"]["serving"]["weight_load_mode"] == "sequential" and template["limits"] == retry["limits"]
    assert template["recommendation_evidence"]["calibration"]["job_id"] == good_job and "calibration_failure" not in template["recommendation_evidence"]
    if new_registration:
        reverify_calibration_image(domain, expected_image, "third-image")
        newest = advice(owner=True)["calibration"]["targets"][0]["proposal_template"]
        assert "calibration_failure" not in newest["recommendation_evidence"]
        return
    trial = activate_review_template(domain, "trial-after-retry", template)
    assert advice(session_id="trial-after-retry")["preferred"]["proposal_template"] == template
    run_calibrated_trial_fixture(domain, trial, monkeypatch)


def test_weight_retry_requires_the_same_verified_runtime(reviewable_calibration):
    from pilot_infra.deployment_history import _retry_image_matches

    domain = reviewable_calibration[0]
    original = domain.assets.projected()[1][0]
    alias = {**original, "id": "new-id", "label": "New registration", "fleet_asset_revision": 29}
    assert _retry_image_matches(original, alias)
    for path, value in (
        (("runtime_fingerprint",), None), (("runtime_fingerprint", "runtime_sha256"), "1" * 64),
        (("runtime_fingerprint", "image_digest"), "sha256:" + "2" * 64), (("image_store_sha256",), "3" * 64),
        (("driver_mounts",), ["/different"]), (("stack_recipe", "device_templates"), ["/dev/other"]),
        (("environment", "packages", "torch"), "different"), (("environment", "runtime_packages_sha256"), "f" * 64),
        (("environment", "cli_diagnostics", "sglang_model_class_import", "loaded_kernel"), {"schema": 1}),
        (("environment", "toolkits"), {"changed": True}), (("digest",), "sha256:" + "c" * 64),
    ):
        changed = copy.deepcopy(alias)
        parent = changed
        for key in path[:-1]:
            parent = parent.setdefault(key, {})
        parent[path[-1]] = value
        assert not _retry_image_matches(original, changed), path


@pytest.mark.parametrize("case", ["hierarchical", "local", "headroom_lost", "below_limit", "no_denial", "oom", "wrong_container", "missing_pool", "missing_phases", "collector_replay", "collector_replay_failure"])
def test_sequential_pid_comparison_requires_verified_saturation_and_a_separate_review(reviewable_calibration, monkeypatch, case):
    from pilot_infra import worker
    from pilot_infra.fleet_transport import FleetTransport
    from tests.test_capacity_calibration import (
        LINKER_OUTPUT,
        WEIGHT_LOADER_STDERR,
        calibration_failure_archive,
        eligible_calibration_traces,
        install_calibration_node,
        log_tail,
        start,
    )

    domain, server, observation, _, _, resources = reviewable_calibration
    query = {"model_asset": "model-0", "server_ids": ["node-0"], "context_length": 512, "concurrency": 1}
    def target(selected=False, **scope):
        request = {**query, "calibration_pid_limit": 640} if selected else query
        return domain.readiness(request, **scope)["deployment_advice"]["calibration"]["targets"][0]
    def fail(template, session, linker, *, approved=None):
        task = approved or activate_review_template(domain, session, template)
        job = start(domain.infra, task)["task"]["state"]["active_job"]
        install_calibration_node(monkeypatch)
        call = FleetTransport.call
        def failure(transport, node, executor, action, payload):
            result = call(transport, node, executor, action, payload)
            if action not in {"status", "recover_calibration"}:
                return result
            binding = domain.store.operation(job)["data"]["calibration_binding"]
            archive = calibration_failure_archive(binding)
            archive["exit_code"] = 247
            archive["stderr"] = log_tail(WEIGHT_LOADER_STDERR) if not linker else archive["stderr"]
            if linker:
                archive["stdout"] = log_tail(LINKER_OUTPUT)
                container = "e" * 64 if case == "wrong_container" else archive["container_id"]
                counter = "pids.events.local" if case == "local" else "pids.events"
                archive["cgroup_window"] = {
                    "binding": {"container_id": container, "started_at": archive["started_at"], "path": "/docker/" + container,
                                "init_pid": 2, "init_start_ticks": 3, "device": 4, "inode": 5},
                    "labels": {"pilot.node.root": digest(binding["scope"]["root"]), "pilot.infra.task": task["id"],
                               "pilot.infra.launch": binding["operation_id"], "pilot.infra.candidate": binding["candidate_digest"]},
                    "boot_id": binding["scope"]["boot_id"], "sample_count": 211,
                    "first": {"observed_at": 10, "counters": {counter: {"max": 0}, "pids.max": 512, "pids.current": 1,
                                                             "memory.events.local": {"oom_kill": 0}}},
                    "latest": {"observed_at": 262, "counters": {counter: {"max": 0 if case == "no_denial" else 2}, "pids.max": 512,
                               "pids.current": 504 if case == "below_limit" else 512, "memory.events.local": {"oom_kill": int(case == "oom")}}},
                }
            return {**result, "status": "failed", "cleanup_confirmed": True, "failure_log": {"status": "captured", "sha256": digest(archive)},
                    **({"failure_archive": archive} if payload.get("include_failure_log") else {})}
        monkeypatch.setattr(FleetTransport, "call", failure)
        settled = worker.run(domain.root, job)
        assert settled["cleanup_confirmed"] and not settled["passed"]
        return task["id"], job
    with domain.registry.db() as db:
        executor = json.loads(db.execute("SELECT data FROM fleet_executors WHERE server_id='node-0'").fetchone()[0])
        executor["probe"]["sglang_sequential_weight_load"] = 1
        db.execute("UPDATE fleet_executors SET data=? WHERE server_id='node-0'", (json.dumps(executor),))
    base = target(owner=True)["proposal_template"]
    first, _ = fail(base, "thread-source", False)
    sequential = target(owner=True)["proposal_template"]
    second, job = fail(sequential, "linker-source", True)
    blocked = target(owner=True)
    from pilot_infra.fleet_worker import deployment_pid_parent
    from pilot_infra.resource_pid import archived_pid_target

    with resources.store.db() as db:
        parent = archived_pid_target(resources.store, db, server["id"])
    if case == "wrong_container":
        assert not parent
    else:
        assert parent["task_id"] == second and deployment_pid_parent(parent) == "/docker"
    assert "proposal_template" not in blocked
    qualifying = case in {"hierarchical", "local", "headroom_lost", "missing_pool", "missing_phases", "collector_replay", "collector_replay_failure"}
    if qualifying:
        assert blocked["review_blocker"] == "review_pid_limit" and blocked["pid_limit_failure"]["task_id"] == second
    else:
        assert "pid_limit_failure" not in blocked
    if not qualifying:
        assert "proposal_template" not in target(selected=True, owner=True)
        with pytest.raises(ValueError):
            resources.observe({"server_id": server["id"], "pid_limit_failure_task_id": second}, owner=True)
        return
    from pilot_infra.resource_transport import ResourceTransport
    from tests.test_resource_pid_headroom import headroom_observation

    assert blocked["pid_limit_review_available"] and target(selected=True, owner=True)["review_blocker"] == "review_pid_headroom"
    with pytest.raises(ValueError, match="Owner"):
        target(selected=True, session_id="unrelated")
    probe_request = {"server_id": server["id"], "pid_limit_failure_task_id": second}
    with pytest.raises(ValueError, match="Owner"):
        resources.dispatch("resource-observe", "agent", "infra-lead", probe_request)
    capacity_changed = False
    def observe(self, server, *, pid_target=None):
        current = copy.deepcopy(observation)
        if pid_target:
            if set(pid_target) == {"docker_parent"}:
                value = headroom_observation({"pid_target": parent})["pid_headroom"]
                value["target"] = {k: parent[k] for k in ("machine_identity", "boot_id", "cgroup_device")} | pid_target
            else:
                value = headroom_observation({"pid_target": pid_target})["pid_headroom"]
            if capacity_changed:
                value["ancestors"][0]["current"] = 600
                value["available"] = 400
            current["pid_headroom"] = value
        return current
    monkeypatch.setattr(ResourceTransport, "observe", observe)
    assert resources.dispatch("resource-observe", "", "owner", probe_request)["ready"]
    assert "proposal_template" not in target(owner=True)
    def site_cap(limit):
        current = domain.registry.get(server["id"])
        updated = domain.registry.policy({"server_id": server["id"], "expected_revision": current["revision"],
                                          "policy": {**current["policy"], "max_pid_limit": limit}})
        domain.registry.node_check_result(server["id"], updated["revision"], {**updated["last_node_check"], "server_revision": updated["revision"]})
        with domain.registry.db() as db:
            executor.update(server_snapshot=updated, server_revision=updated["revision"])
            db.execute("UPDATE fleet_executors SET data=? WHERE server_id='node-0'", (json.dumps(executor),))
        resources.observe(probe_request, owner=True)
    if case == "hierarchical":
        reverify_calibration_image(domain, base["plan"]["image_asset"], "pid-review-image")
    elif case == "local":
        site_cap(512)
        assert "proposal_template" not in target(selected=True, owner=True)
        site_cap(768)
    review = target(selected=True, owner=True)["proposal_template"]
    evidence = review["recommendation_evidence"]
    assert evidence["calibration_failure"]["task_id"] == first and evidence["pid_limit_failure"]["job_id"] == job
    assert evidence["pid_limit_failure"]["counter"] == ("pids.events.local.max" if case == "local" else "pids.events.max")
    assert (evidence["pid_limit_failure"]["first"], evidence["pid_limit_failure"]["last"], evidence["pid_limit_failure"]["sample_count"]) == (0, 2, 211)
    assert review["limits"] == {**sequential["limits"], "pid_limit": 640}
    assert review["plan"] == {**sequential["plan"], "image_asset": review["plan"]["image_asset"]}
    unrelated = target(session_id="unrelated")
    assert "pid_limit_failure" not in unrelated and "pid_limit_failure" not in unrelated["proposal_template"]["recommendation_evidence"]
    for change in [{"limits": {**review["limits"], "pid_limit": 700}},
                   {"recommendation_evidence": {**evidence, "pid_limit_failure": {**evidence["pid_limit_failure"], "last": 3}}}]:
        with pytest.raises(ValueError):
            resources.propose({**review, **change, "request_id": "wrong-pid-review"}, "other", owner=True)
    with pytest.raises(ValueError, match="Owner"):
        resources.propose({**review, "request_id": "agent-pid-proposal"}, "pid-agent")
    if case == "hierarchical":
        with pytest.raises(ValueError, match="pid_limit"):
            resources.within_policy(server, {**review["plan"], "kind": "deploy_verify"}, review["limits"])
    def pending(session):
        proposal = resources.propose({**review, "request_id": "request-" + session}, session, owner=True)
        return {"proposal_id": proposal["id"], "expected_digest": proposal["digest"]}
    first_review, duplicate = pending("pid-comparison"), pending("pid-duplicate")
    with pytest.raises(ValueError, match="Owner"):
        resources.decide({**first_review, "decision": "allowed-once"}, "pid-comparison", source="native-approval")
    for item in (first_review, duplicate):
        resources.decide({**item, "decision": "allowed-once"}, owner=True)
    with pytest.raises(ValueError, match="Owner"):
        resources.activate(first_review, "pid-comparison")
    comparison = resources.activate(first_review, owner=True)["task"]
    with pytest.raises(ValueError, match="原失败作业"):
        resources.activate(duplicate, owner=True)
    assert comparison["plan"]["authorization_id"] != domain.store.get(second)["plan"]["authorization_id"]
    assert "proposal_template" not in target(session_id="pid-comparison")
    def comparison_traces(request, result):
        traces = eligible_calibration_traces(request, result)
        if case in {"missing_pool", "collector_replay", "collector_replay_failure"}:
            traces["pool_evidence"] = None
        if case == "missing_phases":
            traces["memory_trace"] = None
        return traces
    calls = install_calibration_node(monkeypatch, comparison_traces)
    current_job = start(domain.infra, comparison)["task"]["state"]["active_job"]
    saved = domain.store.path(second, f"jobs/{job}/calibration-failure.json")
    if case == "local":
        saved.write_bytes(b"{}")
    capacity_changed = case == "headroom_lost"
    measured = worker.run(domain.root, current_job)
    if case in {"local", "headroom_lost"}:
        assert not measured["passed"] and measured["cleanup_confirmed"] and "submit" not in calls
    else:
        assert measured["passed"] and measured["cleanup_confirmed"]
        archived = target(owner=True)
        assert archived["calibration_observation"]["job_id"] == current_job and "proposal_template" not in archived
        assert archived["review_blocker"] == "review_pid_comparison" and domain.readiness(query, owner=True)["deployment_advice"]["preferred"] is None
        assert archived["trial_blocker"] == "review_deployment_pid_limit"
        if case in {"collector_replay", "collector_replay_failure"}:
            import hashlib
            from pathlib import Path

            from pilot_infra import fleet_transport

            resources.revoke({"grant_id": comparison["plan"]["authorization_id"]})
            site_cap(640)
            resources.observe({"server_id": server["id"], "deployment_pid_headroom": True}, owner=True)
            selected = {**query, "single_node_gpu_count": len(comparison["plan"]["gpu_ids"]), "single_node_pid_limit": 640}
            def replay_target(request=selected, **scope):
                return domain.readiness(request, **scope)["deployment_advice"]["calibration"]["targets"][0]
            assert "calibration_replay" not in replay_target(owner=True)
            new_worker = domain.root / "fleet_worker.py"
            worker_bytes = Path(fleet_transport.__file__).with_name("fleet_worker.py").read_bytes()
            monkeypatch.setattr(fleet_transport, "__file__", str(domain.root / "fleet_transport.py"))
            def collector(version):
                new_worker.write_bytes(worker_bytes + b"\n" * version)
                executor["probe"].update(worker_sha256=hashlib.sha256(new_worker.read_bytes()).hexdigest(), executor_epoch=f"{version:032x}")
                with domain.registry.db() as db:
                    db.execute("UPDATE fleet_executors SET data=? WHERE server_id=?", (json.dumps(executor), server["id"]))
            collector(2)
            replay = replay_target(owner=True)["proposal_template"]
            reference = replay["recommendation_evidence"]["calibration_replay"]
            assert {k: reference[k] for k in ("task_id", "job_id", "evidence_sha256")} == {
                k: archived["calibration_observation"][k] for k in ("task_id", "job_id", "evidence_sha256")}
            assert len(reference["approval_sha256"]) == 64
            assert replay["recommendation_evidence"]["collector_sha256"] == executor["probe"]["worker_sha256"]
            assert replay["limits"] == review["limits"] and replay["plan"] == review["plan"]
            assert not {"pid_limit_failure", "calibration_failure"}.intersection(replay["recommendation_evidence"])
            assert "calibration_replay" not in replay_target(session_id="unrelated")
            other_load = domain.readiness({**selected, "context_length": 1024}, owner=True)["deployment_advice"]
            assert not any("calibration_replay" in t for t in (other_load.get("calibration") or {}).get("targets", []))
            with pytest.raises(ValueError):
                resources.propose({**replay, "request_id": "agent-collector-replay"}, "peer")
            changed = {**replay["plan"]["workload"], "requests_per_case": replay["plan"]["workload"]["requests_per_case"] + 1}
            with pytest.raises(ValueError):
                resources.propose({**replay, "plan": {**replay["plan"], "workload": changed}, "request_id": "different-replay-load"}, "different", owner=True)
            original = domain.store.path(comparison["id"], f"jobs/{current_job}/result.json")
            content = original.read_bytes()
            original.write_bytes(content + b" ")
            with pytest.raises(ValueError):
                resources.propose({**replay, "request_id": "changed-replay-source"}, "changed", owner=True)
            original.write_bytes(content)
            with resources.store.db() as db:
                previous_grant = db.execute("SELECT data FROM resource_grants WHERE task_id=?", (comparison["id"],)).fetchone()[0]
                grant = json.loads(previous_grant)
                db.execute("UPDATE resource_grants SET data=? WHERE task_id=?", (json.dumps({**grant, "revoked_at": grant["revoked_at"] + 1}), comparison["id"]))
            with pytest.raises(ValueError):
                resources.propose({**replay, "request_id": "changed-source-authority"}, "changed-authority", owner=True)
            with resources.store.db() as db:
                db.execute("UPDATE resource_grants SET data=? WHERE task_id=?", (previous_grant, comparison["id"]))
            approvals = []
            for session in ("original-collector-replay", "duplicate-collector-replay"):
                proposal = resources.propose({**replay, "request_id": session}, session, owner=True)
                approval = {"proposal_id": proposal["id"], "expected_digest": proposal["digest"]}
                resources.decide({**approval, "decision": "allowed-once"}, owner=True)
                approvals.append(approval)
            repeated = resources.activate(approvals[0], owner=True)["task"]
            with pytest.raises(ValueError):
                resources.activate(approvals[1], owner=True)
            assert repeated["plan"]["authorization_id"] != comparison["plan"]["authorization_id"]
            if case == "collector_replay_failure":
                collector(3)
                pending = replay_target(owner=True)
                assert pending["review_blocker"] == "review_pending_collector_replay" and "proposal_template" not in pending
                collector(2)
                assert replay_target(owner=True)["review_blocker"] == "review_pending_collector_replay"
                failed, failed_job = fail(replay, "failed-collector", False, approved=repeated)
                collector(3)
                third = replay_target(owner=True)["proposal_template"]["recommendation_evidence"]
                assert third["calibration_replay"] == reference and third["collector_sha256"] == executor["probe"]["worker_sha256"]
                assert "calibration_replay_after" not in third
                collector(2)
                retry = replay_target(owner=True)
                outcome = domain.store.get(failed)["state"]["outcome"]
                after = {"task_id": failed, "job_id": failed_job, "settlement_sha256": digest(outcome)}
                assert retry["calibration_replay_after"] == retry["proposal_template"]["recommendation_evidence"]["calibration_replay_after"] == after
                with pytest.raises(ValueError):
                    resources.activate(approvals[1], owner=True)
                with pytest.raises(ValueError):
                    resources.propose({**replay, "request_id": "stale-collector-generation"}, "stale-generation", owner=True)
                repeated = activate_review_template(domain, "reviewed-collector-retry", retry["proposal_template"])
            new_job = start(domain.infra, repeated)["task"]["state"]["active_job"]
            assert new_job != current_job
            new_calls = install_calibration_node(monkeypatch, eligible_calibration_traces)
            result = worker.run(domain.root, new_job)
            assert result["passed"] and result["cleanup_confirmed"] and new_calls.count("submit") == 1
            assert original.read_bytes() == content and result["observations"]["output_token_sha256"]
            measured = replay_target(owner=True)
            assert measured["calibration_observation"]["job_id"] == new_job and measured["review_blocker"] == "review_collector_replay"
            trial = domain.readiness(selected, owner=True)["deployment_advice"]["preferred"]["proposal_template"]
            assert trial["plan"]["kind"] == "deploy_verify" and trial["recommendation_evidence"]["calibration"]["job_id"] == new_job
            assert not {"collector_sha256", "calibration_replay", "calibration_replay_after"}.intersection(trial["recommendation_evidence"])
            return
        if case in {"missing_pool", "missing_phases"}:
            site_cap(640)
            archived = target(owner=True)
            assert archived["calibration_observation"]["job_id"] == current_job and "proposal_template" not in archived
            assert archived["trial_blocker"] == ("verify_rank_state_pool" if case == "missing_pool" else "verify_phase_samples")
            assert domain.readiness(query, owner=True)["deployment_advice"]["preferred"] is None
            return
        for ceiling in (384, 639):
            site_cap(ceiling)
            archived = target(selected=True, owner=True)
            assert "calibration_observation" in archived, (ceiling, archived.get("review_blocker"), archived.get("trial_blocker"), list(archived))
            assert archived["calibration_observation"]["job_id"] == current_job and archived["trial_blocker"] == "review_deployment_pid_limit"
            assert "proposal_template" not in archived and domain.readiness(query, owner=True)["deployment_advice"]["preferred"] is None
        site_cap(640)
        def preferred():
            return domain.readiness(query, owner=True)["deployment_advice"]["preferred"]
        deployment = preferred()["proposal_template"]
        assert deployment["plan"]["kind"] == "deploy_verify" and deployment["plan"]["performance_required"]
        assert deployment["limits"] == review["limits"] and deployment["plan"]["serving"] == review["plan"]["serving"]
        for key in ("machine_id", "gpu_ids", "model_asset", "image_asset", "deadline_seconds"):
            assert deployment["plan"][key] == review["plan"][key]
        assert {k: v for k, v in deployment["plan"]["workload"].items() if k != "requests_per_case"} == {
            k: v for k, v in review["plan"]["workload"].items() if k != "requests_per_case"}
        assert deployment["recommendation_evidence"]["calibration"] == {k: archived["calibration_observation"][k]
                                                                      for k in ("job_id", "task_id", "evidence_sha256")}
        assert not {"pid_limit_failure", "calibration_failure"}.intersection(deployment["recommendation_evidence"])
        assert "proposal_template" not in target(selected=True, owner=True)
        raw = domain.store.path(comparison["id"], f"jobs/{current_job}/result.json")
        original = raw.read_bytes()
        raw.write_bytes(original + b" ")
        assert preferred() is None and "proposal_template" not in target(selected=True, owner=True)
        with pytest.raises(ValueError):
            resources.propose({**deployment, "request_id": "stale-pid-evidence"}, "new-deployment", owner=True)
        raw.write_bytes(original)
        task = activate_review_template(domain, "separate-deployment", deployment)
        grant = resources.check_task(task, "start")
        assert grant["id"] != comparison["plan"]["authorization_id"] and grant["limits"]["pid_limit"] == 640
        assert "pid_limit_failure_sha256" not in grant
        site_cap(639)
        with pytest.raises(ValueError):
            resources.check_task(task, "launch")
        with pytest.raises(ValueError):
            resources.trial_launch_devices(task, grant, observation, domain.assets.executor("node-0"))
        site_cap(768)
        deployment = preferred()["proposal_template"]
        assert deployment["limits"]["pid_limit"] == 640
        trial = activate_review_template(domain, "allowed-pid-deployment", deployment)
        assert target(session_id="allowed-pid-deployment")["calibration_observation"]["job_id"] == current_job
        assert "calibration_observation" not in target(session_id="unrelated")
        run_calibrated_trial_fixture(domain, trial, monkeypatch)
        reverify_calibration_image(domain, deployment["plan"]["image_asset"], "new-serving-registration")
        assert preferred() is None and "calibration_observation" not in target(owner=True)
        with pytest.raises(ValueError):
            resources.propose({**deployment, "request_id": "different-image-record"}, "new-image-deployment", owner=True)


def test_calibrated_trial_fences_changed_resources_protocol_and_evidence(reviewable_calibration, monkeypatch):
    from pilot_infra import worker
    from pilot_infra.deployment_advice import calibrated_trial
    from tests.test_capacity_calibration import (
        eligible_calibration_traces,
        install_calibration_node,
        start,
    )

    domain, _, observation, model, _, resources = reviewable_calibration
    service = domain.infra
    query = {"model_asset": "model-0", "server_ids": ["node-0"], "context_length": 512, "concurrency": 1}
    base = calibration_template(domain, context_length=512, concurrency=1)
    source = activate_review_template(domain, "trusted-calibration", base)
    install_calibration_node(monkeypatch, eligible_calibration_traces)
    job = start(service, source)["task"]["state"]["active_job"]
    result = worker.run(domain.root, job)
    assert result["passed"], result
    advice = domain.readiness(query, owner=True)["deployment_advice"]
    target, = advice["calibration"]["targets"]
    model = {**model, "basis": "current"}
    for field, value in (("slots", 0), ("layers", 29), ("gpu_id", 2)):
        invalid = copy.deepcopy(target)
        invalid["calibration_observation"]["observations"]["rank_state_pool"][0][field] = value
        assert calibrated_trial(invalid, model, observation, None) == (None, "verify_rank_state_pool")
    incomplete = copy.deepcopy(target)
    incomplete["calibration_observation"]["missing_measurements"].append("phase_memory_samples")
    assert calibrated_trial(incomplete, model, observation, None) == (None, "verify_phase_samples")
    template = advice["preferred"]["proposal_template"]
    for data in ({"calibration": {**template["recommendation_evidence"]["calibration"], "job_id": "c" * 32}},
                 {"calibration": {**template["recommendation_evidence"]["calibration"], "evidence_sha256": "d" * 64}}):
        changed = {**template, "recommendation_evidence": {**template["recommendation_evidence"], **data}}
        with pytest.raises(ValueError):
            resources.propose({"request_id": "changed-provenance", **changed}, "untrusted-reference", owner=True)
    with pytest.raises(ValidationError):
        ResourceProposal.model_validate({"request_id": "recursive-grant", **base,
                                         "recommendation_evidence": template["recommendation_evidence"]})
    session = "verified-trial"
    task = activate_review_template(domain, session, template)
    task = start(service, task)["task"]
    candidate_request = {"request_id": "fixed-candidate", "reason": "Check fixed trial", "serving": task["plan"]["serving"]}
    with pytest.raises(ValueError, match="固定推理参数"):
        service.candidate(task, {**candidate_request, "serving": {**candidate_request["serving"], "mem_fraction_static": 0.5}})
    adapter = service.workspace(task) / "adapter.py"
    original = adapter.read_bytes()
    adapter.write_text("def build_options():\n    return {'temperature': 1}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="默认适配器"):
        service.candidate(task, candidate_request)
    adapter.write_bytes(original)
    candidate = service.candidate(task, candidate_request)
    for action in ("test", "rollback"):
        different = {**task["plan"], "workload": {**task["plan"]["workload"], "requests_per_case": 1}}
        with pytest.raises(ValueError, match="原请求负载"):
            resources.check_task(task, action, candidate, consumer_plan=different)
    grant = resources.check_task(task, "launch", candidate)
    executor = domain.assets.executor("node-0")
    for change in ("insufficient_memory", "swapped_gpu", "busy_gpu", "insufficient_cpu"):
        live = copy.deepcopy(observation)
        if change == "insufficient_memory":
            live["gpus"][0]["free_mib"] = advice["preferred"]["required_free_mib"][0] - 1
            assert calibrated_trial(target, model, live, None) == (None, "verify_rank_capacity")
        elif change == "swapped_gpu":
            live["gpus"][0]["uuid"] = "swapped-card"
        elif change == "busy_gpu":
            live["gpu_processes"] = [{"gpu_uuid": live["gpus"][0]["uuid"], "pid": 999}]
        else:
            live["cpu"]["affinity_cores"] = 0
        with pytest.raises(ValueError):
            resources.trial_launch_devices(task, grant, live, executor)
    raw = domain.store.path(source["id"], f"jobs/{job}/result.json")
    original = raw.read_bytes()
    raw.write_bytes(original + b" ")
    with pytest.raises(ValueError):
        resources.trial_launch_devices(task, grant, observation, executor)
    raw.write_bytes(original)
    with monkeypatch.context() as patch:
        from pilot_infra.fleet_transport import FleetTransport

        calls = []
        def read_node(self, server, runtime, action, args):
            calls.append(action)
            return {"text": ""} if action == "logs" else None
        patch.setattr(FleetTransport, "call", read_node)
        job = service.submit(task, "launch", candidate["id"])["job_id"]
        observation["gpu_processes"] = [{"gpu_uuid": observation["gpus"][0]["uuid"], "pid": 999}]
        try:
            refused = worker.run(domain.root, job)
        finally:
            observation["gpu_processes"] = []
        settled = service.store.operation(job)
        assert not refused["passed"] and settled["status"] == "failed" and settled["data"]["service_exit"] == "unavailable"
        assert "已有业务占用" in refused["error"] and refused["failure_layer"] == "runtime"
        assert service.store.get(task["id"])["state"]["active_job"] is None
        assert not set(calls) & {"submit", "cancel", "probe"}
    resources.revoke({"grant_id": grant["id"]})
    with pytest.raises(ValueError, match="撤销"):
        service.submit(task, "launch", candidate["id"])
    assert len(domain.store.operations(task["id"])) == 1


def test_node_rechecks_per_device_trial_floors(monkeypatch):
    from types import SimpleNamespace

    from pilot_infra import fleet_worker

    def observe(cmd, **kwargs):
        raw = "" if "compute-apps" in cmd[1] else "1, GPU-first, 8400\n3, GPU-second, 7600"
        return SimpleNamespace(stdout=raw)
    monkeypatch.setattr(fleet_worker, "command", observe)
    record = {"gpu_ids": [1, 3], "platform": "cuda"}
    request = {"gpu_uuids": ["GPU-first", "GPU-second"], "min_free_mib": [8300, 7500]}
    assert fleet_worker.calibration_idle(record, request, per_rank=True) == [8400, 7600]
    for changed in ({"min_free_mib": [7500, 8300]}, {"min_free_mib": [7500]}, {"gpu_uuids": ["GPU-second", "GPU-first"]}):
        with pytest.raises(ValueError):
            fleet_worker.calibration_idle(record, {**request, **changed}, per_rank=True)


def test_calibration_review_is_read_only_until_approval_and_never_authorizes_deployment(reviewable_calibration):
    domain, _, _, _, _, resources = reviewable_calibration
    template = calibration_template(domain, context_length=512, concurrency=1)
    review = ResourceProposal.model_validate({"request_id": "one-time-calibration", **template})
    assert review.plan.kind == "capacity_calibration" and review.plan.workload.requests_per_case == 1
    assert review.plan.workload.input_lengths == [462] and review.plan.serving.max_new_tokens == 48
    assert review.recommendation_evidence.model_revision == review.recommendation_evidence.image_revision == 1
    assert not resources.context("calibration-review")
    value = resources.propose(review.model_dump(), "calibration-review")
    assert resources.propose(review.model_dump(), "calibration-review") == value
    target = {"proposal_id": value["id"], "expected_digest": value["digest"]}
    with pytest.raises(ValueError, match="未获"):
        resources.activate(target, owner=True)
    resources.decide({**target, "decision": "allowed-once"}, owner=True)
    task = resources.activate(target, owner=True)["task"]
    assert resources.activate(target, owner=True)["task"]["id"] == task["id"]
    with pytest.raises(ValueError, match="专用"):
        resources.check_task({**task, "plan": {**task["plan"], "kind": "deploy_verify"}}, "calibrate")
    with pytest.raises(ValueError, match="固定参数"):
        resources.check_task(task, "calibrate", {"id": "c1", "serving": {}})
    with pytest.raises(ValueError, match="一次"):
        resources.check_task({**task, "plan": {**task["plan"], "authorization_id": None}}, "start")
    for action in ("candidate", "source_write", "launch", "test", "resume", "rollback"):
        with pytest.raises(ValueError, match="一次"):
            resources.check_task(task, action)
    resources.revoke({"grant_id": task["plan"]["authorization_id"]})
    with pytest.raises(ValueError, match="撤销"):
        resources.check_task(task, "start")
    assert resources.check_task(task, "stop") is None
    with domain.store.db() as db:
        assert not db.execute("SELECT resource FROM locks").fetchall()
        assert not db.execute("SELECT id FROM operations").fetchall()


def test_concurrent_calibration_proposals_return_one_pending_review(reviewable_calibration):
    from concurrent.futures import ThreadPoolExecutor

    domain, _, _, _, _, resources = reviewable_calibration
    request = {"request_id": "concurrent-review", **calibration_template(domain)}
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: resources.propose(request, "same-root"), range(2)))
    assert results[0] == results[1] and results[0]["status"] == "pending"
    with domain.store.db() as db:
        assert db.execute("SELECT COUNT(*) FROM resource_proposals").fetchone()[0] == 1
        assert db.execute("SELECT COUNT(*) FROM resource_audit WHERE kind='proposed'").fetchone()[0] == 1


@pytest.mark.parametrize("change", ["revision", "missing_target", "workload", "candidate", "budget", "binding", "observation", "deploy"])
def test_calibration_rejects_incomplete_or_repurposed_recommendations(reviewable_calibration, change):
    domain, _, _, _, _, resources = reviewable_calibration
    template = calibration_template(domain)
    plan, evidence = template["plan"], template["recommendation_evidence"]
    if change == "revision":
        evidence.pop("model_revision")
    elif change == "missing_target":
        plan.pop("machine_id")
    elif change == "workload":
        plan["workload"]["input_lengths"] = [128]
    elif change == "candidate":
        plan["candidate_ids"] = ["c2"]
    elif change == "budget":
        template["limits"]["cpu_cores"] = 1
    elif change == "binding":
        evidence["executor_binding_sha256"] = "a" * 64
    elif change == "observation":
        resources.observe({"server_id": "node-0"})
    else:
        plan.update(kind="deploy_verify", performance_required=True)
        plan["workload"]["requests_per_case"] = 2
        evidence.pop("executor_binding_sha256")
    with pytest.raises(ValueError):
        resources.propose({"request_id": "calibration-review", **template}, "review-root")
    assert resources.context("review-root") == []


@pytest.mark.parametrize("change", ["boot", "lock", "refresh", "expiry", "image_revision"])
def test_calibration_approval_rechecks_the_original_node_and_assets(reviewable_calibration, change):
    domain, _, _, _, _, resources = reviewable_calibration
    proposal = resources.propose({"request_id": "original-proposal", **calibration_template(domain)}, "owner-review")
    if change == "lock":
        with domain.store.db() as db:
            db.execute("INSERT INTO locks VALUES(?,?)", ("node-0:gpu:0", "another-task"))
    elif change == "refresh":
        resources.observe({"server_id": "node-0"})
    elif change == "expiry":
        resources.clock = lambda: proposal["review_expires_at"] + 1
    elif change == "image_revision":
        with domain.registry.db() as db:
            db.execute("UPDATE fleet_assets SET revision=revision+1 WHERE id='image-0'")
    else:
        executor = domain.assets.executor("node-0")
        executor["probe"]["boot_id"] = "00000000-0000-4000-8000-000000000002"
        with domain.registry.db() as db:
            db.execute("UPDATE fleet_executors SET data=? WHERE server_id='node-0'", (json.dumps(executor),))
    target = {"proposal_id": proposal["id"], "expected_digest": proposal["digest"]}
    with pytest.raises(ValueError):
        resources.decide({**target, "decision": "allowed-once"}, owner=True)
    assert resources.proposal(target, owner=True)["status"] == "pending"
    assert not domain.store.list()


@pytest.mark.parametrize("change", ["new_uuid", "occupied", "less_free", "wrong_host", "wrong_task", "unchanged"])
def test_calibration_prelaunch_checks_the_granted_hardware_and_current_headroom(reviewable_calibration, change):
    domain, server, obs, _, _, resources = reviewable_calibration
    template = calibration_template(domain)
    value = resources.propose({"request_id": "bind-calibration-gpu", **template}, "hardware-review")
    target = {"proposal_id": value["id"], "expected_digest": value["digest"]}
    resources.decide({**target, "decision": "allowed-once"}, owner=True)
    task = resources.activate(target, owner=True)["task"]
    plan, task_id = task["plan"], task["id"]
    if change == "new_uuid":
        obs["gpus"][0]["uuid"] = "new-card-with-the-same-index"
    elif change == "occupied":
        server["policy"]["gpu_sharing"] = "shared"
        obs["gpu_processes"] = [{"gpu_uuid": obs["gpus"][0]["uuid"]}]
    elif change == "less_free":
        obs["gpus"][0]["free_mib"] = 6500
    elif change == "wrong_host":
        obs["identity"]["machine_fingerprint"] = "e" * 64
    elif change == "wrong_task":
        task_id = "f" * 32
    def verify():
        resources.check_calibration_capacity(server, plan, value["limits"], value["assets"], obs,
                                             domain.assets.executor(server["id"]), task_id=task_id)
    if change == "unchanged":
        verify()
    else:
        with pytest.raises(ValueError):
            verify()


def test_hybrid_memory_report_surfaces_only_the_measurable_portion_of_the_requested_load(fleet):
    service, servers, _, models, images = fleet
    manifest = configure_hybrid(models[0], images[0])
    args = {"model_asset": "model-0", "server_ids": ["node-0"], "context_length": 2048, "concurrency": 3}
    result = service.readiness(args)
    advice = result["deployment_advice"]
    assert advice["hybrid_capacity"] == {
        "model_manifest_sha256": manifest["digest"], "weights_bytes": 6 * 1024**3,
        "full_attention_layers": 10, "linear_attention_layers": 30, "full_attention_kv_bytes_per_token_fp16": 20480,
        "full_attention_kv_bytes_at_load_fp16": 20480 * 2048 * 3, "context_length": 2048, "concurrency": 3,
        "unknown": ["linear_state_pool", "runtime_peak_memory"], "next_check": "measure_state_pool",
    }
    assert "measure_state_pool" in advice["blocking_checks"] and advice["next_experiment"] == "measure_state_pool"
    assert result["ready_for_execution"] is False and advice["preferred"] is None and not service.list()
    assert advice["alternatives"] == [] and result.get("asset_proposal") is None
    calibration = advice["calibration"]
    assert calibration["target_count"] == 1 and calibration["ready_for_execution"] is False
    assert calibration["required_measurements"] == ["linear_state_pool", "rank_device_mapping", "runtime_peak_memory"]
    assert calibration["phases"] == ["load", "warmup", "request"]
    assert calibration["targets"] == [{"server_id": "node-0", "model_asset": "model-0", "model_manifest_sha256": manifest["digest"],
        "image_asset": "image-0", "image_digest": images[0]["digest"], "engine": "sglang", "gpu_ids": [0],
        "observation_digest": "b" * 64, "context_length": 2048, "concurrency": 3, "scheduler_hook": "unverified", "review_blocker": "verify_calibration_executor"}]
    assert service.readiness(args)["deployment_advice"]["calibration"] == calibration
    with service.store.db() as db:
        assert not db.execute("SELECT resource FROM locks").fetchall()
    servers["node-0"]["policy"]["mode"] = "observe"
    observing = service.readiness(args)["deployment_advice"]
    assert observing["hybrid_capacity"] == advice["hybrid_capacity"] and observing["preferred"] is None
    assert "review_policy" in observing["blocking_checks"] and observing["next_experiment"] == "verify_capacity"
    assert observing["calibration"]["targets"] == []


@pytest.mark.parametrize(("change", "check"), [
    ("busy", "no_available_devices"), ("lock", "no_available_devices"), ("low_memory", "verify_rank_capacity"),
    ("foreign_model", "verify_serving_image"), ("foreign_runtime", "verify_state_pool_collector"),
    ("incomplete_import", "verify_model_import"), ("stale", "refresh_observation"),
])
def test_calibration_requires_a_matching_collector_and_available_reviewable_devices(fleet, change, check):
    service, _, observations, models, images = fleet
    image, observation = images[0], observations["node-0"]
    configure_hybrid(models[0], image)
    if change == "busy":
        observation["gpu_processes"] = [{"gpu_uuid": "gpu-0"}]
    elif change == "lock":
        with service.store.db() as db:
            db.execute("INSERT INTO locks VALUES(?,?)", ("node-0:gpu:0", "another-run"))
    elif change == "low_memory":
        observation["gpus"][0]["free_mib"] = 6 * 1024
    elif change == "foreign_model":
        image["environment"]["probe_model"]["manifest_digest"] = "c" * 64
    elif change == "foreign_runtime":
        image["engine"] = image["stack_recipe"]["engine"] = "vllm"
        image["environment"]["modules"] = {"vllm": True}
    elif change == "incomplete_import":
        image["environment"]["cli_checks"]["sglang_model_class_import"] = False
    else:
        observation["received_at"] -= 1000
    advice = service.readiness({"model_asset": "model-0", "server_ids": ["node-0"]})["deployment_advice"]
    assert check in advice["blocking_checks"] and advice["calibration"]["targets"] == [] and advice["next_experiment"] == "verify_capacity"
    assert advice["preferred"] is None and not service.list()


@pytest.mark.parametrize(("ceiling", "admitted"), [(0.6, False), (0.82, True)])
def test_hybrid_calibration_respects_the_node_memory_fraction_and_dynamic_headroom(tmp_path, monkeypatch, ceiling, admitted):
    service, _, observation, model, _, resources = calibration_fleet(tmp_path, monkeypatch, [0], free_mib=10000)
    with service.registry.db() as db:
        db.execute("UPDATE servers SET data=json_set(data, '$.policy.max_deployment_memory_fraction', ?)", (ceiling,))
    resources.observe({"server_id": "node-0"})
    args = {"model_asset": model["id"], "server_ids": ["node-0"]}
    target, = service.readiness(args, owner=True)["deployment_advice"]["calibration"]["targets"]
    if not admitted:
        assert target["review_blocker"] == "verify_rank_capacity" and "proposal_template" not in target
        return
    proposal = target["proposal_template"]
    fraction = proposal["plan"]["serving"]["mem_fraction_static"]
    assert 0.6 < fraction <= ceiling and (1 - fraction) * observation["gpus"][0]["free_mib"] >= 2048
    review = resources.propose({"request_id": "calibrate-higher-allowance", **proposal}, "calibration-ceiling-session")
    assert review["plan"]["serving"]["mem_fraction_static"] == fraction


@pytest.mark.parametrize(("check", "detail", "expected"), [
    (True, {"status": "ok", "exit_code": 0, "missing_flags": []}, "matched"),
    (False, {"status": "failed", "exception": "CalibrationHookMismatchError"}, "unmatched"),
    (False, {"status": "timeout"}, "unverified"), (True, {"status": "failed"}, "unverified"),
])
def test_calibration_recommendation_reports_hook_compatibility_before_review(fleet, check, detail, expected):
    service, _, _, models, images = fleet
    configure_hybrid(models[0], images[0])
    env = images[0]["environment"]
    env["cli_checks"]["sglang_calibration_hook"] = check
    env.setdefault("cli_diagnostics", {})["sglang_calibration_hook"] = detail
    target, = service.readiness({"model_asset": "model-0", "server_ids": ["node-0"]})["deployment_advice"]["calibration"]["targets"]
    assert target["scheduler_hook"] == expected and target["review_blocker"] == "verify_calibration_executor"
    assert "calibration_observation" not in target and "proposal_template" not in target


def test_calibration_selects_the_smallest_supported_group_for_the_known_memory_floor(fleet):
    service, servers, observations, models, images = fleet
    configure_hybrid(models[0], images[0])
    gpu = observations["node-0"]["gpus"][0]
    gpu.update(name="fixture", free_mib=6500)
    observations["node-0"]["gpus"].append({**gpu, "index": 1, "uuid": "gpu-1"})
    servers["node-0"]["policy"]["approvable_gpu_ids"] = [0, 1]
    args = {"model_asset": "model-0", "server_ids": ["node-0"]}
    advice = service.readiness(args)["deployment_advice"]
    assert advice["calibration"]["targets"][0]["gpu_ids"] == [0, 1] and advice["preferred"] is None
    gpu["free_mib"] = 12000
    assert service.readiness(args)["deployment_advice"]["calibration"]["targets"][0]["gpu_ids"] == [0]
    selected = service.readiness({**args, "single_node_gpu_count": 2})["deployment_advice"]
    assert selected["calibration"]["target_count"] == 1 and selected["calibration"]["targets"][0]["gpu_ids"] == [0, 1]
    assert not service.readiness({**args, "single_node_gpu_count": 3})["deployment_advice"]["calibration"]["targets"]


@pytest.mark.parametrize("case", [
    "missing_shard", "duplicate_file", "duplicate_index", "negative_bytes", "empty_weight", "missing_hash",
    "wrong_total", "wrong_digest", "missing_index", "historical", "invalid_geometry", "unsupported_layer",
    "latent", "value_head_dim", "past_context",
])
def test_incomplete_or_unsupported_hybrid_models_have_no_numeric_report(case):
    manifest = hybrid_manifest()
    files = manifest["files"]
    text = manifest["config"]["text_config"]
    if case == "missing_shard":
        files.pop()
    elif case == "duplicate_file":
        files.append(files[-1])
    elif case == "duplicate_index":
        files[-1]["path"] = "model-01-of-00002.safetensors"
    elif case == "negative_bytes":
        files[-1]["bytes"] = -1
    elif case == "empty_weight":
        files[-1]["bytes"] = 0
    elif case == "missing_index":
        files.pop(2)
    elif case == "missing_hash":
        files[-1].pop("sha256")
    elif case == "invalid_geometry":
        text.pop("num_key_value_heads")
    elif case == "unsupported_layer":
        text["layer_types"][0] = "sliding_attention"
    elif case == "latent":
        manifest["config"]["kv_lora_rank"] = 128
    elif case == "value_head_dim":
        text["v_head_dim"] = 64
    manifest.update(digest="c" * 64 if case == "wrong_digest" else digest(files),
                    bytes=sum(f["bytes"] for f in files) + (case == "wrong_total"))
    model = {"basis": "historical" if case == "historical" else "current", "server_id": "node", "manifest": manifest}
    assert hybrid_capacity(model, 65536 if case == "past_context" else 1024, 2) is None


def test_vllm_emits_total_device_utilization_and_checked_load(fleet):
    from pilot_infra.resource_assessment import check_capacity

    service, _, observations, models, images = fleet
    image = images[0]
    image["engine"] = image["stack_recipe"]["engine"] = "vllm"
    image["environment"]["modules"] = {"vllm": True}
    observations["node-0"]["gpus"][0]["free_mib"] = 13 * 1024
    models[0]["manifest"]["files"][0]["bytes"] = 8 * 1024**3
    result = service.readiness({"server_ids": ["node-0"], "model_asset": "model-0", "objective": "throughput"})
    choice = result["deployment_advice"]["preferred"]
    assert choice["engine"] == "vllm" and choice["memory_parameter"] == "--gpu-memory-utilization"
    assert 8 * 1024 * 1.1 + 2048 <= choice["mem_fraction_static"] * 32768 <= 13 * 1024
    template = choice["proposal_template"]
    assert check_capacity(observations["node-0"], template["plan"], template["limits"], models[0],
                          service.assets.executor("node-0")["root"], "vllm")["known"]
    assert result["deployment_advice"]["experiment_protocol"]["needs_ttft_slo"]


def test_failed_import_blocks_single_node_and_pair_and_identifies_missing_dependency(fleet):
    service, _, _, _, images = fleet
    for image in images:
        env = image["environment"]
        env["cli_diagnostics"]["sglang_model_class_import"] = {"status": "failed", "missing_modules": ["example_dep"]}
        env["cli_checks"]["sglang_model_class_import"] = False
    result = service.readiness({"model_asset": "model-0"})
    assert result["asset_proposal"] is None and result["deployment_advice"]["preferred"] is None
    assert "fix_image_dependencies" in result["deployment_advice"]["blocking_checks"]


def test_pair_obeys_model_context_and_uses_available_quotas(fleet):
    service, servers, _, models, _ = fleet
    servers["node-1"]["policy"].update(max_cpu_cores=2, max_memory_gib=4)
    args = {"model_asset": "model-0", "context_length": 2048}
    pair = service.readiness(args)["asset_proposal"]
    assert pair["limits_per_node"]["cpu_cores"] == 2 and pair["limits_per_node"]["memory_gib"] == 4
    for model in models:
        model["manifest"]["config"]["max_position_embeddings"] = 1024
    result = service.readiness(args)
    assert result["asset_proposal"] is None and result["deployment_advice"]["preferred"] is None
    assert "check_context_limit" in result["deployment_advice"]["blocking_checks"]


def test_higher_memory_pd_recipe_can_be_a_reviewable_baseline(fleet):
    service, _, _, models, _ = fleet
    for model in models:
        model["manifest"]["files"][0]["bytes"] = 18 * 1024**3
    rdma = {**plan(), "pd_memory_fraction": 0.76}
    service.create(rdma)
    checked = service.readiness({"model_asset": "model-0", "context_length": 512, "pd_transport": "rdma"})
    assert checked["candidates"][0]["static_review_passed"]
    assert checked["deployment_advice"]["preferred"] is None
    assert "verify_rdma_site_backend" in checked["deployment_advice"]["blocking_checks"]
    assert checked["deployment_advice"]["next_experiment"] == "verify_rdma_site_backend"
    inferred = service.readiness({"model_asset": "model-0", "context_length": 512})
    assert inferred["asset_proposal"]["proposed_transport"] == "ssh_tcp"
    assert inferred["deployment_advice"]["next_experiment"] == "compose_pair_draft"
    tcp = {**rdma, "request_id": "supported-pd-pair", "pd_transport": "ssh_tcp",
           "nodes": [{**node, "rdma_device": None} for node in rdma["nodes"]]}
    draft = service.create(tcp)
    result = service.readiness({"model_asset": "model-0", "context_length": 512})
    choice = result["deployment_advice"]["preferred"]
    assert choice["topology"] == "prefill_decode" and choice["total_gpus"] == 2
    assert choice["source_task_id"] == draft["id"] and choice["basis"] == "reviewed_draft"
    assert choice["mem_fraction_static"] == 0.76 and not result["ready_for_execution"]
    assert choice["required_checks"] == ["review_musa_tcp_site"]
    assert result["candidates"][0]["source_task_id"] == draft["id"]
    assert service.readiness({"model_asset": "model-0", "pd_transport": "rdma"})["deployment_advice"]["preferred"] is None


@pytest.mark.parametrize("params", [{"ttft_slo_ms": -1}, {"ttft_slo_ms": True}, {"ttft_slo_ms": float("nan")},
                                    {"single_node_gpu_count": True}, {"single_node_gpu_count": 9}, {"single_node_gpu_count": 0},
                                    {"single_node_gpu_count": "2"}, {"single_node_gpu_count": 2, "pd_transport": "rdma"},
                                    {"ttft_slo_ms": 600001}, {"server_ids": ["a"] * 2},
                                    {"server_ids": [f"n{i}" for i in range(51)]}, {"objective": "fastest"}])
def test_selection_rejects_invalid_targets(params):
    with pytest.raises(ValidationError):
        DistributedReadiness.model_validate({"model_asset": "weights", **params})
def ordinary_history_fixture(tmp_path, monkeypatch, defect=None):
    import json
    from copy import deepcopy

    from pilot_infra.deployment_history import attach_observations
    from pilot_infra.service import InfraService
    from tests.test_inference_metrics import record_tp_test

    infra = InfraService(tmp_path)
    job = record_tp_test(infra, [0], defect)
    with infra.store.db() as db:
        task = db.execute("SELECT task_id FROM operations WHERE id=?", (job,)).fetchone()[0]
        value = json.loads(db.execute("SELECT data FROM resource_proposals LIMIT 1").fetchone()[0])
        obs = json.loads(db.execute("SELECT data FROM resource_observations LIMIT 1").fetchone()[0])
        db.execute("UPDATE tasks SET state=json_set(state,'$.session_id',?) WHERE id=?", (task, task))
        db.execute("INSERT INTO bindings VALUES(?,?,?)", (task, task, "planning"))
    model, image = value["assets"]["model"], value["assets"]["image"]
    model["basis"] = "current"
    plan = value["plan"]
    server = plan["machine_id"]
    option = {"topology": "single_gpu", "engine": "sglang", "nodes": [{"server_id": server, "gpu_ids": [0],
              "image_asset": image["id"], "model_asset": model["id"]}],
              "proposal_template": {"plan": plan, "limits": value["limits"]}}
    executor = {"machine_identity": obs["identity"]["machine_fingerprint"], "probe": {"boot_id": "same-boot"}}
    servers = {server: {"enabled": True, "policy": {"mode": "review", "approvable_gpu_ids": [0], "max_pid_limit": 640}}}
    args = ({model["id"]: model}, {(server, image["id"]): image}, {server: obs}, {server: executor}, servers)
    def read(**scope):
        advice = {"preferred": deepcopy(option), "alternatives": []}
        attach_observations(infra, advice, *args, **scope)
        assert advice["preferred"]["proposal_template"] == option["proposal_template"]
        return advice["preferred"].get("observed_baseline")
    return infra, task, job, option, args, read


def test_recommendation_matches_verified_ordinary_job_in_trusted_scope(tmp_path, monkeypatch):
    _, task, job, _, _, read = ordinary_history_fixture(tmp_path, monkeypatch)
    result = read(owner=True)
    assert result["status"] == "measured" and result["task_id"] == task and result["job_id"] == job
    assert result["tp_size"] == 1 and result["quality"] == {"attempted": 4, "passed": 4}
    metrics, = result["cases"]
    assert metrics["attempted"] == metrics["successful"] == 2
    assert (metrics["ttft_p95_ms"], metrics["output_tokens_per_second"], metrics["gpu_seconds_per_success"]) == (120, 8, 1)
    assert result["ttft_target_met"] is False and len(result["evidence_sha256"]) == len(result["launch_evidence_sha256"]) == 64
    assert read(session_id=task) == result
    assert read() is read(session_id="another-session") is None


@pytest.mark.parametrize("change", ["weight", "runtime", "package", "card", "boot", "pid", "jit", "workload", "cpu", "page",
                                    "observing", "retired", "wrong_session", "adapter", "slo"])
def test_ordinary_recommendation_does_not_cross_changed_evidence_or_authority(tmp_path, monkeypatch, change):
    infra, task, _, option, args, read = ordinary_history_fixture(tmp_path, monkeypatch)
    models, images, obs, executors, servers = args
    node, = option["nodes"]
    server = node["server_id"]
    template = option["proposal_template"]
    image = images[(server, node["image_asset"])]
    if change == "weight":
        models[node["model_asset"]]["manifest"]["digest"] = "9" * 64
    elif change == "runtime":
        image["runtime_fingerprint"]["runtime_sha256"] = "d" * 64
    elif change == "package":
        image["environment"]["runtime_packages_sha256"] = "d" * 64
    elif change == "card":
        obs[server]["gpus"][0]["uuid"] = "other"
    elif change == "boot":
        executors[server]["probe"]["boot_id"] = "new-boot"
    elif change == "pid":
        template["limits"]["pid_limit"] = 512
    elif change == "cpu":
        template["limits"]["cpu_ids"] = [0]
    elif change == "jit":
        template["plan"]["serving"]["jit_compile_jobs"] = 1
    elif change == "page":
        template["plan"]["serving"]["page_size"] = 1
    elif change == "slo":
        template["plan"]["ttft_slo_ms"] = 200
    elif change == "observing":
        servers[server]["policy"]["mode"] = "observe"
    elif change == "retired":
        images.clear()
    elif change == "wrong_session":
        with infra.store.db() as db:
            db.execute("UPDATE bindings SET session_id='other' WHERE task_id=?", (task,))
    elif change == "adapter":
        monkeypatch.setattr("pilot_infra.deployment_history.DEFAULT_ADAPTER", "def custom(): pass")
    else:
        template["plan"]["workload"]["seed"] += 1
    assert read(session_id=task) is None


@pytest.mark.parametrize("defect,reason", [("tamper", "evidence_changed"), ("quality", "quality_failed"), ("tokens", "incomplete_measurements")])
def test_latest_unusable_ordinary_result_supersedes_an_older_measured_sample(tmp_path, monkeypatch, defect, reason):
    from tests.test_inference_metrics import record_tp_test

    infra, _, successful, _, _, read = ordinary_history_fixture(tmp_path, monkeypatch)
    assert read(owner=True)["job_id"] == successful
    latest = record_tp_test(infra, [0], defect)
    observed = read(owner=True)
    assert observed["job_id"] == latest and observed["status"] == "incomplete" and observed["reason"] == reason
    assert "cases" not in observed and "evidence_sha256" not in observed


def test_ordinary_history_keeps_its_latest_outcome_across_unrelated_fleet_activity(tmp_path, monkeypatch):
    import hashlib
    import uuid

    infra, task, job, _, _, read = ordinary_history_fixture(tmp_path, monkeypatch)
    with infra.store.db() as db:
        db.executemany("INSERT INTO operations VALUES(?,?,?,?,?)", [(uuid.uuid4().hex, "unrelated-task", "test", "completed", "{}")
                                                                    for _ in range(150)])
    assert read(owner=True)["job_id"] == job
    raw = json.dumps({"passed": False, "error": "fixture private detail"}).encode()
    checksum = hashlib.sha256(raw).hexdigest()
    with infra.store.db() as db:
        data = json.loads(db.execute("SELECT data FROM operations WHERE id=?", (job,)).fetchone()[0])
        data.update(result={"evidence_sha256": checksum}, started_epoch=12, ended_epoch=13)
        failed = uuid.uuid4().hex
        db.execute("INSERT INTO operations VALUES(?,?,?,?,?)", (failed, task, "test", "failed", json.dumps(data)))
    f = infra.store.path(task, f"jobs/{failed}/result.json")
    f.parent.mkdir()
    f.write_bytes(raw)
    result = read(owner=True)
    assert (result["job_id"], result["action"], result["reason"], result["evidence_sha256"]) == (failed, "test", "job_failed", checksum)
    assert "cases" not in result and "private" not in json.dumps(result)
    f.write_bytes(raw + b" ")
    assert read(owner=True)["reason"] == "evidence_changed"
    with infra.store.db() as db:
        db.executemany("INSERT INTO operations VALUES(?,?,?,?,?)", [(uuid.uuid4().hex, "unrelated-task", "launch", "failed", "{}")
                                                                    for _ in range(150)])
    assert read(owner=True)["job_id"] == failed and read(owner=True)["reason"] == "evidence_changed"


def test_ordinary_history_access_is_derived_by_the_host(monkeypatch, tmp_path):
    from pilot_infra.distributed_service import DistributedService
    from pilot_infra.service import InfraService

    infra = InfraService(tmp_path)
    monkeypatch.setattr(DistributedService, "readiness", lambda self, query, **scope: scope)
    assert infra.dispatch("infra-distributed-readiness", "", "owner", {}) == {"owner": True}
    assert infra.call_tool("distributed_readiness", "root", "infra-lead", {"owner": True}) == {"session_id": "root"}


def test_undispatched_stops_and_tests_leave_the_original_ordinary_measurement_eligible(tmp_path, monkeypatch):
    import uuid

    infra, task, job, _, _, read = ordinary_history_fixture(tmp_path, monkeypatch)
    with infra.store.db() as db:
        sequence = db.execute("SELECT rowid FROM operations WHERE id=?", (job,)).fetchone()[0]
        db.execute("UPDATE operations SET rowid=? WHERE id=?", (sequence + 1, job))
        db.execute("INSERT INTO operations(rowid,id,task_id,action,status,data) VALUES(?,?,?,?,?,?)",
                   (sequence, uuid.uuid4().hex, task, "stop", "failed", '{"dispatch_state":"not_started"}'))
        db.executemany("INSERT INTO operations VALUES(?,?,?,?,?)",
                       [(uuid.uuid4().hex, task, "test", "failed", '{"dispatch_state":"not_started"}') for _ in range(10)])
    assert read(owner=True)["job_id"] == job and read(owner=True)["status"] == "measured"


def test_dispatched_fleet_recommendation_recovers_the_original_approved_workload(fleet, monkeypatch):
    from tests.test_inference_metrics import record_tp_test

    service, servers, observations, models, images = fleet
    model, image = models[0], images[0]
    server = model["server_id"]
    observation = observations[server]
    observation["gpus"][0]["name"] = "MUSA fixture"
    executor = service.assets.executor(server)
    executor["probe"]["boot_id"] = "same-boot"
    files = [{"path": "model.safetensors", "bytes": 1024 ** 3, "sha256": "a" * 64},
             {"path": "tokenizer.json", "bytes": 1024, "sha256": "b" * 64}]
    model["manifest_digest"] = digest(files)
    model["manifest"].update(files=files, digest=digest(files))
    image["runtime_fingerprint"] = {"schema_version": 1, "image_digest": image["digest"], "runtime_sha256": "c" * 64}
    env = image["environment"]
    env["probe_model"]["manifest_digest"] = digest(files)
    env["probe_accelerator"] = "musa"
    env["modules"].update(dict.fromkeys(("sglang", "torch", "torch_musa"), True))
    env.setdefault("packages", {}).update(dict.fromkeys(("sglang", "torch", "torch_musa"), "1.0"))
    env["cli_checks"].update(sglang_runtime_import=True, sglang_model_class_import=True)
    monkeypatch.setattr("pilot_infra.distributed_service.DistributedService", lambda _: service)
    filters = {"server_ids": [server], "model_asset": model["id"], "context_length": 512, "concurrency": 1,
               "objective": "latency", "ttft_slo_ms": 100}
    def owner():
        return service.infra.dispatch("infra-distributed-readiness", "", "owner", filters)["deployment_advice"]["preferred"]
    selected = owner()
    assert "observed_baseline" not in selected
    job = record_tp_test(service, [0], placement={"template": selected["proposal_template"], "model": model,
                         "image": image, "observation": observation, "boot_id": executor["probe"]["boot_id"]})
    actual = owner()
    report = actual["observed_baseline"]
    assert actual["proposal_template"] == selected["proposal_template"] and actual["basis"] == "capacity_estimate"
    assert report["status"] == "measured" and report["job_id"] == job and report["model_manifest_sha256"] == digest(files)
    case, = report["cases"]
    assert (case["input_length"], case["expected_output_tokens"], case["attempted"], case["successful"]) == (462, 48, 4, 4)
    assert (case["ttft_p95_ms"], case["output_tokens_per_second"], case["gpu_seconds_per_success"]) == (120, 96, 0.5)
    agent = service.infra.call_tool("distributed_readiness", "other-root", "infra-lead", filters)
    assert "observed_baseline" not in agent["deployment_advice"]["preferred"]
    filters["ttft_slo_ms"] = 101
    assert "observed_baseline" not in owner()
    servers[server]["policy"]["mode"] = "observe"
    assert owner() is None
