import json
import time

import pytest

from pilot_host.business_cli import main
from pilot_infra.distributed_service import DistributedService
from pilot_infra.fleet_worker import model_manifest
from pilot_infra.pd_rehearsal import exercise, probe_result_sha256
from pilot_infra.pd_trial import Trial, diagnose, followup, record
from pilot_infra.store import digest
from tests.test_distributed_planning import plan
from tests.test_pilot_infra import setup

MARKER = "a" * 32


class Relay:
    def __init__(self):
        self.commands = []
        self.result = dict(probe_id=MARKER, status=200, model="fixture", output="OK")

    def send(self, node, command):
        self.commands.append((node, command))

    def wait_for(self, keys, timeout):
        assert timeout > 0
        return {key: {"result": self.result} for key in keys}


def run_pair(relay, checkpoints, *, devices=None, lease=300, transfer_native_sha256=None, admit_peer_path=None):
    return exercise(relay, {"prefill": "left", "decode": "right"}, {"left": [1], "right": [3]},
                    probe_id=MARKER, served_model_name="fixture", deadline=time.time() + lease,
                    inspect_devices=lambda node: {"owned_gpu_ids": (devices or {"left": [1], "right": [3]})[node],
                                                  "processes": 1}, checkpoint=checkpoints.append,
                    transfer_native_sha256=transfer_native_sha256, admit_peer_path=admit_peer_path)


@pytest.mark.parametrize("admitted", [True, False])
def test_model_peer_path_requires_both_gpus_and_both_endpoint_reviews_before_router(admitted):
    class NativeRelay(Relay):
        def wait_for(self, keys, timeout):
            if all(name == "engine_ready" for _, name in keys):
                return {key: {"native_transfer_sha256": "d"*64, "mapped_processes": 1} for key in keys}
            return super().wait_for(keys, timeout)

    relay, checkpoints = NativeRelay(), []
    def review():
        assert [r["stage"] for r in checkpoints][-2:] == ["native_transfer_verified", "verify_devices"]
        assert [cmd["type"] for _,cmd in relay.commands] == ["start_engine", "start_engine"]
        if not admitted:
            raise ValueError("Peer endpoint no longer belongs to the admitted rank")
        return {"review_sha256": "a"*64, "verified_ranks": {"prefill": 1, "decode": 1}}

    if admitted:
        assert run_pair(relay, checkpoints, transfer_native_sha256="d"*64, admit_peer_path=review)["stage"] == "generation_observed"
        stages = [r["stage"] for r in checkpoints]
        assert stages.index("model_peer_route_verified") < stages.index("start_router") < stages.index("send_probe")
    else:
        with pytest.raises(ValueError, match="Peer endpoint"):
            run_pair(relay, checkpoints, transfer_native_sha256="d"*64, admit_peer_path=review)
        assert checkpoints[-1]["failed_stage"] == "verify_model_peer_route"
        assert [cmd["type"] for _,cmd in relay.commands] == ["start_engine","start_engine"]


def test_rehearsal_waits_for_both_engines_and_owned_devices_before_one_request():
    relay, checkpoints = Relay(), []
    result = run_pair(relay, checkpoints)
    assert [c["stage"] for c in checkpoints] == [
        "start_engines", "verify_devices", "start_router", "send_probe", "probe_dispatched", "generation_observed"]
    assert relay.commands == [("left", {"type": "start_engine"}), ("right", {"type": "start_engine"}),
                              ("left", {"type": "start_router"}), ("left", {"type": "probe", "probe_id": MARKER})]
    assert result["probe"]["status"] == 200
    assert checkpoints[-1]["response_sha256"] == probe_result_sha256(relay.result)
    assert result["devices"]["right"]["owned_gpu_ids"] == [3]


@pytest.mark.parametrize(("scenario", "status"), [
    ("legacy", "unavailable"), ("wrong_run", "binding_mismatch"), ("wrong_recipe", "binding_mismatch"),
    ("missing_rank", "invalid_or_incomplete"), ("duplicate", "invalid_or_incomplete"),
    ("no_verified_devices", None),
])
def test_single_node_pool_measurement_needs_the_reviewed_frame_and_verified_devices(scenario, status):
    binding = {"run_id": "1" * 32, "recipe_sha256": "2" * 64, "container_id": "3" * 64}
    rows = [{"tp_label": i, "slots": 8, "conv_gb_x100": 0, "ssm_gb_x100": 14} for i in range(2)]
    if scenario == "missing_rank":
        rows.pop()
    if scenario == "duplicate":
        rows[1]["tp_label"] = 0
    event = {"run_id": "c" * 32 if scenario == "wrong_run" else binding["run_id"],
             "recipe_sha256": "d" * 64 if scenario == "wrong_recipe" else binding["recipe_sha256"],
             "state_pool_log": {"schema": 1, "source": "sglang_mamba_allocation_log", "rows": rows,
                                "log_sha256": "a" * 64, "log_bytes": 300}}

    class BaselineRelay(Relay):
        def wait_for(self, keys, timeout):
            if ("left", "engine_ready") in keys:
                return {("left", "engine_ready"): {} if scenario == "legacy" else event}
            return super().wait_for(keys, timeout)

    notes = []
    def run():
        return exercise(BaselineRelay(), {"prefill": "left"}, {"left": [2, 5]}, probe_id=MARKER,
                        served_model_name="fixture", deadline=time.time() + 20, baseline_role="prefill",
                        baseline_binding=binding, checkpoint=notes.append, inspect_devices=lambda _: {
                            "owned_gpu_ids": [2] if scenario == "no_verified_devices" else [2, 5], "processes": 2})
    if status is None:
        with pytest.raises(ValueError, match="Observed GPU processes"):
            run()
        assert all(s["stage"] != "verify_devices" for s in notes)
    else:
        assert run()["stage"] == "generation_observed"
        assert next(s for s in notes if s["stage"] == "verify_devices")["state_pool_log_status"] == status
    assert all("state_pool_log" not in s for s in notes)


@pytest.mark.parametrize("right", [{}, {"native_transfer_sha256": "b" * 64, "mapped_processes": 8},
                                   {"native_transfer_sha256": "a" * 64, "mapped_processes": 0},
                                   {"native_transfer_sha256": "a" * 64, "mapped_processes": True},
                                   {"native_transfer_sha256": "a" * 64, "mapped_processes": 8}])
def test_both_running_roles_must_confirm_the_frozen_native_bundle_before_routing(right):
    expected = "a" * 64

    class NativeRelay(Relay):
        def wait_for(self, keys, timeout):
            if ("left", "engine_ready") in keys:
                return {("left", "engine_ready"): {"native_transfer_sha256": expected, "mapped_processes": 7},
                        ("right", "engine_ready"): right}
            return super().wait_for(keys, timeout)

    relay, checkpoints = NativeRelay(), []
    if right.get("mapped_processes") == 8 and right["native_transfer_sha256"] == expected:
        assert run_pair(relay, checkpoints, transfer_native_sha256=expected)["stage"] == "generation_observed"
        proof = next(c for c in checkpoints if c["stage"] == "native_transfer_verified")
        assert proof["native_transfer_sha256"] == expected
        assert proof["mapped_processes"] == {"prefill": 7, "decode": 8}
    else:
        with pytest.raises(ValueError, match="native library identity"):
            run_pair(relay, checkpoints, transfer_native_sha256=expected)
        assert [command["type"] for _, command in relay.commands] == ["start_engine", "start_engine"]


def test_wrong_gpu_stops_before_router_and_expiry_prevents_dispatch():
    relay, checkpoints = Relay(), []
    with pytest.raises(ValueError, match="reviewed decode"):
        run_pair(relay, checkpoints, devices={"left": [1], "right": [2]})
    assert [row[1]["type"] for row in relay.commands] == ["start_engine", "start_engine"]
    assert checkpoints[-1]["failed_stage"] == "verify_devices"
    relay = Relay()
    with pytest.raises(TimeoutError):
        run_pair(relay, checkpoints, lease=-1)
    assert not relay.commands


def test_request_failures_are_reported_without_replay():
    relay, checkpoints = Relay(), []
    relay.result["status"] = 503
    assert run_pair(relay, checkpoints)["stage"] == "generation_failed"
    relay.result["probe_id"] = "b" * 32
    with pytest.raises(ValueError, match="submitted request"):
        run_pair(relay, checkpoints)
    assert checkpoints[-1]["failed_stage"] == "send_probe"
    assert sum(command["type"] == "probe" for _, command in relay.commands) == 2


def test_lost_http_outcome_retains_only_matched_successful_state_ranks(trial):
    _, _, task, receipt = trial
    for n in task["plan"]["nodes"]:
        n["gpu_ids"] = receipt["nodes"][n["role"]]["gpu_ids"] = [1, 3]
    task["plan_digest"] = digest(task["plan"])
    receipt["probe"].update(status=None, model=None, output="")
    trace = receipt["nodes"]["prefill"]["trace_lines"]
    trace.extend([event("extra_started", rank=0), event("extra_result", rank=0, return_code=0),
                  event("aux_started", rank=0), event("aux_result", rank=0, return_code=0),
                  event("prefill_binding", rank=1, rid="engine-1", fake=False),
                  event("kv_result", rank=1, logical_gpu=1, bytes=512, return_code=0, final=True),
                  event("extra_started", rank=1), event("aux_started", rank=1),
                  event("aux_result", rank=1, logical_gpu=0, return_code=0)])
    result = diagnose(task, Trial.model_validate(receipt), models={
        role: {"digest": "d" * 64, "hybrid": True} for role in receipt["nodes"]})
    assert result["generation_observed"] is None and result["http_status"] is None
    assert result["probe_id"] == MARKER and not result["formal_acceptance"]
    assert result["partial_state_returned_ranks"] == {"extra": [0], "aux": [0]}


def event(kind, **facts):
    return "PILOT_PD_EVENT=" + json.dumps(dict(event=kind, room=11, **facts))


@pytest.fixture
def trial(tmp_path):
    infra = setup(tmp_path)
    service = DistributedService(infra)
    task = service.create(plan())
    nodes = {n["role"]: {k: n[k] for k in ("server_id", "gpu_ids", "model_asset", "image_asset")}
             for n in task["plan"]["nodes"]}
    for node in nodes.values():
        node.update(container_absent=True, directory_absent=True, baseline_rechecked=True,
                    trace_lines=[event("route", marker=MARKER)])
    nodes["prefill"]["trace_lines"].extend([
        event("prefill_binding", rank=0, rid="engine-1", fake=False),
        event("kv_result", rank=0, logical_gpu=0, bytes=512, return_code=0, final=True)])
    nodes["decode"]["trace_lines"].append(event("decode_commit", rank=0, rid="engine-2",
                                                metadata_valid=True, fake=False))
    receipt = dict(task_id=task["id"], run_id="c" * 32, transport="rdma", served_model_name="fixture",
                   nodes=nodes, probe=dict(probe_id=MARKER, status=200, model="fixture", output="OK"))
    return infra, service, task, receipt


@pytest.mark.parametrize(("line", "stage", "action"), [
    ("RuntimeError: can't start new thread", "runtime_threads_exhausted", "check_pid_and_cpu_budget_then_limit_loader_threads"),
    ("ValueError: CPU number 16 is not eligible; choose between 0 and 15", "cpu_affinity_ineligible",
     "check_each_rank_cpu_group_against_container_cpuset")])
def test_runtime_thread_failures_are_distinguished_from_ineligible_cpu_mask(trial, line, stage, action):
    infra, _, _, receipt = trial
    receipt.pop("probe")
    receipt["nodes"]["decode"]["trace_lines"].append(line)
    result = infra.dispatch("infra-distributed-record-trial", "", "owner", receipt)
    assert result["stage"] == stage and result["affected_roles"] == ["decode"]
    assert result["next_checks"] == [action]
    assert result["generation_observed"] is None and not result["formal_acceptance"]


def test_cli_record_and_agent_inspect_preserve_task_and_hide_raw_lines(trial, tmp_path, capsys):
    infra, service, task, receipt = trial
    receipt["nodes"]["prefill"]["trace_lines"].append("irrelevant private content")
    source = tmp_path / "receipt.json"
    source.write_text(json.dumps(receipt), encoding="utf-8")
    main(["--root", str(tmp_path), "distributed", "record-trial", "--file", str(source)])
    summary = json.loads(capsys.readouterr().out)
    assert summary["stage"] == "request_kv_observed" and summary["cleanup_confirmed"]
    assert summary["next_checks"] == []
    assert not summary["formal_acceptance"] and summary["prefill_ranks"] == [{"rank": 0, "transfers": 1, "bytes": 512}]
    assert "irrelevant private" not in json.dumps(summary)
    assert infra.dispatch("infra-distributed-record-trial", "", "owner", receipt) == summary
    inspected = infra.call_tool("distributed_inspect", "agent-root", "infra-lead", {"task_id": task["id"]})
    assert inspected["trial_observations"] == [summary] and not inspected["ready_for_execution"]
    assert service.get(task["id"]) == task
    with pytest.raises(ValueError, match="Owner"):
        infra.dispatch("infra-distributed-record-trial", "", "infra-lead", receipt)
    receipt["nodes"]["prefill"]["trace_lines"].append("different evidence with the same projected result")
    with pytest.raises(ValueError, match="同一运行"):
        infra.dispatch("infra-distributed-record-trial", "", "owner", receipt)
    receipt["nodes"]["prefill"]["trace_lines"].pop()
    receipt["nodes"]["decode"]["directory_absent"] = None
    with pytest.raises(ValueError, match="同一运行"):
        infra.dispatch("infra-distributed-record-trial", "", "owner", receipt)


def test_legacy_summary_replay_is_verified_and_keeps_its_original_snapshot(trial, tmp_path):
    infra, service, task, receipt = trial
    summary = diagnose(task, Trial.model_validate(receipt))
    historical = {k: v for k, v in summary.items() if k != "runtime_manifests"}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_trials VALUES(?,?,?)", (receipt["run_id"], task["id"], json.dumps(historical)))
    register_model_pair(service, receipt["nodes"], tmp_path, ["linear_attention", "full_attention"])
    assert infra.dispatch("infra-distributed-record-trial", "", "owner", receipt) == {**historical, "next_checks": []}
    with service.store.db() as db:
        assert db.execute("SELECT length(input_digest) FROM pd_trial_inputs WHERE id=?", (receipt["run_id"],)).fetchone()[0] == 64
        assert db.execute("SELECT count(*) FROM pd_trials").fetchone()[0] == 1


def register_model_pair(service, nodes, tmp_path, layers):
    directory = tmp_path / "model-pair"
    directory.mkdir()
    (directory / "config.json").write_text(json.dumps({"text_config": {"layer_types": layers}}))
    (directory / "tokenizer.json").write_text("{}")
    (directory / "model.safetensors").write_bytes(b"fixture")
    manifest = model_manifest(directory)
    with service.registry.db() as db:
        for role, node in nodes.items():
            server_id, asset_id = node["server_id"], node["model_asset"]
            identity = digest(server_id)
            server = {"id": server_id, "last_node_check": {"ready": True, "node_identity": identity}}
            db.execute("INSERT INTO servers VALUES(?,?,?)", (server_id, 1, json.dumps(server)))
            asset = {"server_id": server_id, "asset_id": asset_id, "kind": "model",
                     "source": {"kind": "existing", "location": str(directory)}}
            if role == "prefill":
                asset.update(status="ready", prepared={"manifest": manifest})
            else:
                asset["status"] = "registered"
                operation = {"server_id": server_id, "revision": 1, "status": "completed",
                             "executor_snapshot": {"node_identity": identity},
                             "node": {"result": {"manifest": manifest, "path": str(directory)}}}
                db.execute("INSERT INTO fleet_operations VALUES(?,?,?,?)", ("1" * 32, "verify", asset_id, json.dumps(operation)))
            db.execute("INSERT INTO fleet_assets VALUES(?,?,?)", (asset_id, 1, json.dumps(asset)))
    return manifest["digest"]


@pytest.mark.parametrize(("extra", "aux", "stage"), [
    ("unobserved", "unobserved", "extra_state_transfer_incomplete"),
    ("observed_success", "unobserved", "auxiliary_transfer_incomplete"),
    ("wrong_device", "observed_success", "extra_state_transfer_incomplete"),
    ("failed", "observed_success", "extra_state_transfer_incomplete"),
    ("observed_success", "incomplete", "auxiliary_transfer_incomplete"),
    ("observed_success", "observed_success", "request_kv_observed"),
])
def test_registered_hybrid_weights_require_paired_state_and_auxiliary_returns(trial, tmp_path, extra, aux, stage):
    _, service, _, receipt = trial
    nodes = receipt["nodes"]
    fingerprint = register_model_pair(service, nodes, tmp_path, ["linear_attention", "full_attention"])
    for name, outcome in (("extra", extra), ("aux", aux)):
        if outcome != "unobserved":
            device = 1 if outcome == "wrong_device" else 0
            nodes["prefill"]["trace_lines"].append(event(name + "_started", rank=0, logical_gpu=device))
            if outcome != "incomplete":
                nodes["prefill"]["trace_lines"].append(event(name + "_result", rank=0, logical_gpu=device,
                                                            return_code=int(outcome == "failed")))
    summary = followup(record(service, receipt))
    assert summary["stage"] == stage and summary["state_transfer_required"] and not summary["formal_acceptance"]
    assert summary["generation_observed"] and summary["registered_model_evidence"] == {
        role: {"basis": origin, "digest": fingerprint, "hybrid": True}
        for role, origin in (("prefill", "current"), ("decode", "historical"))}
    checks = {"extra_state_transfer_incomplete": ["check_extra_state_start_and_return_per_device"],
              "auxiliary_transfer_incomplete": ["check_auxiliary_start_and_return_per_device"]}
    assert summary["next_checks"] == checks.get(stage, [])


def test_ordinary_verified_model_keeps_kv_only_observation(trial, tmp_path):
    _, service, _, receipt = trial
    register_model_pair(service, receipt["nodes"], tmp_path, ["full_attention"] * 2)
    result = record(service, receipt)
    assert result["stage"] == "request_kv_observed" and not result.get("state_transfer_required")
    assert result["extra_state_returns"] == result["aux_returns"] == "unobserved" and not result["formal_acceptance"]


def test_equal_rank_trace_cannot_prove_an_unequal_tp_pair_or_start_its_rehearsal(trial):
    from pilot_infra.pd_rehearsal import freeze_container_recipe
    from tests.test_distributed_planning import tcp_plan

    _, service, _, receipt = trial
    topology = tcp_plan()
    topology["request_id"] = "asymmetric-123"
    topology["nodes"][1]["gpu_ids"] = [1, 3]
    task = service.create(topology)
    receipt.update(task_id=task["id"], transport="ssh_tcp")
    receipt["nodes"]["decode"]["gpu_ids"] = [1, 3]
    summary = record(service, receipt)
    assert summary["generation_observed"] and not summary["formal_acceptance"]
    assert summary["stage"] == "parallel_transfer_incomplete"
    settings = dict(run_id="c" * 32, probe_id="d" * 32, deadline=int(time.time()) + 300,
                    memory_fraction=0.18, attention_backend="triton", chunked_prefill_size=1024, disable_cuda_graph=True,
                    trust_remote_code=False, mini_lb=False, request_timeout=120, startup_timeout=120)
    with pytest.raises(ValueError, match="非等宽 TP"):
        freeze_container_recipe(task, "decode", **settings)
    assert freeze_container_recipe(task, "decode", baseline_role="decode", **settings)["frozen"]["tp_size"] == 2
    relay = Relay()
    with pytest.raises(ValueError, match="非等宽 TP"):
        exercise(relay, {"prefill": "left", "decode": "right"}, {"left": [0], "right": [1, 3]},
                 probe_id=MARKER, served_model_name="fixture", deadline=time.time()+300, inspect_devices=lambda _: {}, checkpoint=lambda _: None)
    assert not relay.commands


@pytest.mark.parametrize("registered", [True, False])
def test_reported_weight_mismatch_is_retained_without_accepting_the_generation(trial, tmp_path, registered):
    _, service, _, receipt = trial
    nodes = receipt["nodes"]
    if registered:
        register_model_pair(service, nodes, tmp_path, ["full_attention"])
    # Even agreement between the two owner-supplied hashes cannot substitute for the registered weights.
    nodes["prefill"]["model_manifest_sha256"] = "a" * 64
    nodes["decode"]["model_manifest_sha256"] = ("a" if registered else "b") * 64
    summary = followup(record(service, receipt))
    assert summary["stage"] == "model_manifest_mismatch" and not summary["formal_acceptance"]
    assert summary["trace_stage"] == "request_kv_observed" and summary["generation_observed"] is True
    assert summary["cleanup_confirmed"] and summary["next_checks"] == ["verify_matching_model_manifests_on_both_nodes"]
    assert summary["model_manifests"] == {role: node["model_manifest_sha256"] for role, node in nodes.items()}
    assert followup(record(service, receipt)) == summary


def test_reviewed_inventory_requires_state_even_after_asset_cleanup(trial):
    from tests.test_distributed_planning import _fixture_pd_manifest

    _, service, task, receipt = trial
    reviewed = []
    for node in task["plan"]["nodes"]:
        row = {"server_id": node["server_id"], "model_digest": "d" * 64,
               "image_digest": "sha256:" + "e" * 64, "node_identity": digest(node["server_id"])}
        if node["role"] == "prefill":
            row["pd_state_manifest"] = _fixture_pd_manifest(node, row)
            row["pd_state_manifest"]["ranks"][0]["required_types"] = ["MAMBA"]
        reviewed.append(row)
    scope = {"plan_digest": task["plan_digest"], "nodes": reviewed}
    task["review"] = {"scope": scope, "digest": digest(scope)}
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(task), task["id"]))
    receipt["review_digest"] = digest(scope)
    result = record(service, receipt)
    assert result["stage"] == "extra_state_transfer_incomplete" and result["state_transfer_required"]
    assert result["review_digest"] == digest(scope) and not result["formal_acceptance"]
    scope["plan_digest"] = "c" * 64
    task["review"]["digest"] = digest(scope)
    receipt["review_digest"] = digest(scope)
    with pytest.raises(ValueError, match="审阅"):
        diagnose(task, Trial.model_validate(receipt))


def test_invalid_rehearsal_content_does_not_echo_its_values_or_unrecognized_keys(trial):
    infra, _, _, receipt = trial
    receipt["nodes"]["decode"]["trace_lines"] = [{"private-secret-key": "private-secret-value"}]
    with pytest.raises(ValueError, match="nodes.decode.trace_lines.0") as error:
        infra.dispatch("infra-distributed-record-trial", "", "owner", receipt)
    assert "private-secret" not in str(error.value)


def test_cli_preserves_native_signal_and_pending_transfer_devices_without_guessing_a_cause(trial, tmp_path, capsys):
    _, service, _, receipt = trial
    value = plan()
    value["request_id"] = "native-failure"
    for node in value["nodes"]:
        node["gpu_ids"] = list(range(8))
    task = service.create(value)
    receipt["task_id"] = task["id"]
    receipt["probe"].update(status=503, output="")
    for node in receipt["nodes"].values():
        node.update(gpu_ids=list(range(8)), trace_lines=[event("route", marker=MARKER)], model_manifest_sha256="d"*64)
    traces = receipt["nodes"]["prefill"]["trace_lines"]
    sent = [0, 1, 2, 4, 5, 6, 7]
    for rank in range(8):
        traces.append(event("prefill_binding", rank=rank, rid="engine-1", fake=False))
        if rank in sent:
            traces.extend([event("kv_result", rank=rank, logical_gpu=rank, bytes=983040, return_code=0, final=True),
                           event("extra_started", rank=rank, logical_gpu=rank)])
    traces.extend(["Fatal Python error: Segmentation fault"] * 8)
    traces.append("a private stack frame or path")
    source = tmp_path / "native.json"
    source.write_text(json.dumps(receipt), encoding="utf-8")
    main(["--root", str(tmp_path), "distributed", "record-trial", "--file", str(source)])
    result = json.loads(capsys.readouterr().out)
    assert result["stage"] == "native_crash_with_pending_extra_state" and result["trace_stage"] == "prefill_transfer_incomplete"
    assert result["native_failure"] == {"signal": "SIGSEGV", "records_by_role": {"prefill": 8}, "pending_extra_logical_gpus": sent}
    assert [r["rank"] for r in result["prefill_ranks"]] == sent and not result["decode_ranks"]
    assert not result["generation_observed"] and not result["formal_acceptance"] and result["cleanup_confirmed"]
    assert result["next_checks"] == ["compare_state_transfer_layout_and_transport_in_isolation",
                                     "check_final_kv_return_on_each_prefill_device"]
    assert "private" not in json.dumps(result) and followup(record(service, receipt)) == result
    main(["--root", str(tmp_path), "distributed", "inspect", "--task-id", task["id"]])
    assert json.loads(capsys.readouterr().out)["trial_observations"] == [result]


@pytest.mark.parametrize("case", ["other_room", "signal_first", "decode_signal", "returned", "quoted_log"])
def test_native_fault_requires_a_pending_call_on_the_same_prefill_request(trial, case):
    _, service, _, receipt = trial
    nodes = receipt["nodes"]
    rows = nodes["prefill"]["trace_lines"]
    signal = "Fatal Python error: Segmentation fault"
    if case == "signal_first":
        rows.append(signal)
    retained = event("extra_started", rank=0)
    rows.append(retained.replace('"room": 11', '"room": 12') if case == "other_room" else retained)
    if case == "returned":
        rows.append(event("extra_result", rank=0, return_code=0))
    if case == "decode_signal":
        nodes["decode"]["trace_lines"].append(signal)
    elif case != "signal_first":
        rows.append('input contained "' + signal + '"' if case == "quoted_log" else signal)
    if case != "returned":
        receipt["probe"].update(status=503, output="")
    result = record(service, receipt)
    assert not result["formal_acceptance"]
    if case == "quoted_log":
        assert "native_failure" not in result and result["stage"] == "extra_state_transfer_incomplete"
    else:
        assert result["stage"] == ("request_kv_observed" if case == "returned" else "engine_native_crash")
        assert "pending_extra_logical_gpus" not in result["native_failure"]


@pytest.mark.parametrize(("mode","message"), [("single_node_baseline","单节点基线"), ("state_batch_diagnostic","传输诊断")])
def test_other_execution_modes_cannot_supply_a_two_node_trial_even_with_two_trace_streams(trial, mode, message):
    _, service, task, receipt = trial
    with service.store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)",
                   (receipt["run_id"], task["id"], json.dumps({"execution_mode":mode})))
    with pytest.raises(ValueError, match=message):
        record(service, receipt)
    with service.store.db() as db:
        assert db.execute("SELECT count(*) FROM pd_trials").fetchone()[0] == 0


@pytest.mark.parametrize("scenario", ["observed", "quoted", "foreign_room", "unpaired", "foreign_device"])
def test_request_failure_and_untagged_transfer_timeout_are_reported_separately(trial, scenario):
    _, service, _, receipt = trial
    rows = receipt["nodes"]["prefill"]["trace_lines"]
    start = event("extra_started", rank=0, logical_gpu=0)
    end = event("extra_result", rank=0, logical_gpu=int(scenario == "foreign_device"), return_code=-1)
    if scenario == "foreign_room":
        end = end.replace('"room": 11', '"room": 32')
    if scenario != "unpaired":
        rows.append(start)
    rows += [end, "[2026-12-07 14:04:27 TP0] PD transfer batches: limit=12 blocks=90 completed=48",
             ('quoted ' if scenario == 'quoted' else '') +
             "I1207 14:04:27.805823  3185 transfer_engine_py.cpp:1192] Sync batch data transfer timeout after 30006291468ns"]
    receipt["probe"].update(status=500, output="")
    report = followup(record(service, receipt))
    assert report["formal_acceptance"] is False
    if scenario in ("observed", "quoted"):
        assert report["request_transfer_failures"] == {"extra": [{"rank": 0, "return_code": -1}]}
    else:
        assert "request_transfer_failures" not in report
    if scenario in ("foreign_room", "foreign_device"):
        assert report["request_transfer_pending"] == {"extra": [0]}
    if scenario == "observed":
        assert report["prefill_timeout_log"] == {"scope": "process_log_without_request_id", "records": 1,
            "min_wait_ns": 30006291468, "max_wait_ns": 30006291468,
            "incomplete_batches": [{"rank":0, "batch_blocks":12, "total_blocks":90, "completed_blocks":48}]}
        assert "measure_transfer_bytes_and_time_per_batch" in report["next_checks"]
    else:
        assert "prefill_timeout_log" not in report


@pytest.mark.parametrize("scenario", ["channel_write", "old_route", "attempt_only", "different_request",
                                      "http_conflict", "wrong_output", "never_attempted"])
def test_owner_request_timeline_is_checked_before_trial_import(trial, scenario):
    _, service, task, receipt = trial
    stages = [{"stage": "send_probe", "probe_id": MARKER}]
    if scenario == "channel_write":
        stages.append({"stage": "probe_dispatched", "probe_id": MARKER})
    if scenario in ("http_conflict", "wrong_output"):
        stages.append({"stage": "generation_observed", "probe_id": MARKER, "http_status": 200})
        if scenario == "http_conflict":
            receipt["probe"]["status"] = 503
        else:
            receipt["probe"]["output"] = "unexpected"
    else:
        stages.append({"stage": "interrupted", "failed_stage": "send_probe", "error_type": "TimeoutError"})
        receipt["probe"].update(status=None, output="")
        if scenario == "different_request":
            receipt["probe"]["probe_id"] = "e" * 32
        elif scenario == "attempt_only":
            receipt["nodes"]["decode"]["trace_lines"] = []
        elif scenario == "never_attempted":
            stages.pop(0)
    history = {"task_id": task["id"], "run_id": receipt["run_id"], "execution_mode": "disaggregated_pair",
               "plan_digest": task["plan_digest"], "stages": stages}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (receipt["run_id"], task["id"], json.dumps(history)))
    if scenario in ("different_request", "http_conflict", "wrong_output", "never_attempted"):
        with pytest.raises(ValueError, match="受管运行"):
            record(service, receipt)
        with service.store.db() as db:
            assert not db.execute("SELECT id FROM pd_trials").fetchall()
    else:
        report = followup(record(service, receipt))
        basis = {"channel_write": "owner_channel_write", "old_route": "matched_engine_routes", "attempt_only": "dispatch_attempt_only"}
        assert report["owner_request"]["dispatch_basis"] == basis[scenario]
        assert report["generation_observed"] is None and report["owner_request"]["probe_phase_interrupted"]
        assert "review_request_channel_before_resubmitting" in report["next_checks"]


@pytest.mark.parametrize("output", ["OK", "OK!"])
def test_managed_response_digest_checks_even_an_equivalent_answer(trial, output):
    _, service, task, receipt = trial
    relay, stages = Relay(), []
    run_pair(relay, stages)
    history = {"task_id": task["id"], "plan_digest": task["plan_digest"], "run_id": receipt["run_id"],
               "execution_mode": "disaggregated_pair", "stages": stages}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (receipt["run_id"], task["id"], json.dumps(history)))
    receipt["probe"]["output"] = output
    if output == relay.result["output"]:
        assert record(service, receipt)["owner_request"]["response_sha256"] == stages[-1]["response_sha256"]
    else:
        with pytest.raises(ValueError, match="响应摘要"):
            record(service, receipt)


def test_managed_http_failure_retains_only_the_router_error_proof(trial):
    from pilot_infra.pd_container import _error_body

    _, service, task, receipt = trial
    relay, stages = Relay(), []
    error = _error_body(b'{"error":{"code":"request_timeout","message":"private detail"}}')
    relay.result.update(status=500, output="", http_error=error)
    run_pair(relay, stages)
    assert stages[-1]["stage"] == "generation_failed" and stages[-1]["http_error"] == error
    history = {"task_id":task["id"], "run_id":receipt["run_id"], "plan_digest":task["plan_digest"],
               "execution_mode":"disaggregated_pair", "stages":stages}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (receipt["run_id"],task["id"],json.dumps(history)))
    receipt["probe"].update(status=500, output="")
    report = record(service, receipt)
    assert report["owner_request"]["http_error"] == error and "private detail" not in json.dumps(report)


def test_agent_sees_active_stage_and_settlement_without_private_bindings(trial):
    infra, service, task, receipt = trial
    run = {"run_id": receipt["run_id"], "binding_digest": "private-binding", "container_cleanup_confirmed": False,
           "stages": [{"stage": "send_probe", "elapsed_s": 45, "private": "private-material"}]}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (receipt["run_id"], task["id"], json.dumps(run)))
    view = infra.call_tool("distributed_inspect", "agent-root", "infra-lead", {"task_id": task["id"]})
    assert view["rehearsal_runs"] == [{"run_id": receipt["run_id"], "stage": "send_probe", "elapsed_s": 45,
                                       "failed_stage": None, "container_cleanup_confirmed": False}]
    assert not view["trial_observations"] and not view["ready_for_execution"]


@pytest.mark.parametrize(("case", "stage"), [
    ("http_alone", "route_binding_missing"), ("missing_commit", "decode_commit_missing"),
    ("unfinished_extra", "extra_state_transfer_incomplete"), ("bad_aux", "auxiliary_transfer_incomplete"),
    ("wrong_answer", "generation_unverified"), ("other_model", "generation_unverified"),
    ("missing_dependency", "runtime_dependency_missing")])
def test_trial_reports_first_unverified_stage_and_separate_cleanup(trial, case, stage):
    _, _, task, receipt = trial
    nodes = receipt["nodes"]
    nodes["decode"]["baseline_rechecked"] = None
    if case == "http_alone":
        nodes["prefill"]["trace_lines"] = []
    elif case == "missing_commit":
        nodes["decode"]["trace_lines"].pop()
    elif case == "unfinished_extra":
        nodes["prefill"]["trace_lines"].append(event("extra_started", rank=0))
    elif case == "bad_aux":
        nodes["prefill"]["trace_lines"].extend([event("aux_started", rank=0), event("aux_result", rank=0, return_code=1)])
    elif case == "wrong_answer":
        receipt["probe"]["output"] = "unexpected text"
    elif case == "other_model":
        receipt["served_model_name"] = receipt["probe"]["model"] = "other"
    else:
        receipt["probe"] = None
        nodes["prefill"]["trace_lines"] = ["ModuleNotFoundError: No module named 'einops'"]
    summary = diagnose(task, Trial.model_validate(receipt))
    assert summary["stage"] == stage and not summary["cleanup_confirmed"]
    if case in {"http_alone", "missing_commit"}:
        assert summary["generation_observed"] is True
    if case in {"wrong_answer", "other_model"}:
        assert summary["generation_observed"] is False
    if case == "missing_dependency":
        assert summary["missing_modules"] == {"prefill": ["einops"]}
        assert followup(summary)["next_checks"] == ["verify_model_class_in_frozen_image",
                                                   "reconcile_containers_directories_and_baseline_on_both_nodes"]


@pytest.mark.parametrize("field", ["image_asset", "gpu_ids", "model_asset", "server_id", "task", "plan"])
def test_trial_refuses_mismatched_plan_identity(trial, field):
    _, _, task, receipt = trial
    if field == "task":
        receipt["task_id"] = "d" * 32
    elif field == "plan":
        task["plan"]["title"] += " changed"
    else:
        receipt["nodes"]["decode"][field] = [3] if field == "gpu_ids" else "other"
    with pytest.raises(ValueError, match="不符"):
        diagnose(task, Trial.model_validate(receipt))


@pytest.mark.parametrize("state_source", ["review", "registered_models"])
def test_parallel_rehearsal_uses_only_the_groups_bound_to_its_referenced_review(state_source):
    from tests.test_pd_parallel_trace import parallel_receipts

    task, _ = parallel_receipts(transport="rdma")
    task["id"] = "c" * 32
    models = {}
    if state_source == "registered_models":
        scope = task["review"]["scope"]
        prefill = next(row for row in scope["nodes"] if "pd_state_manifest" in row)
        for rank in prefill["pd_state_manifest"]["ranks"]:
            rank["required_types"] = []
        task["review"]["digest"] = digest(scope)
        models = {role: {"digest": prefill["model_digest"], "basis": "current", "hybrid": True}
                  for role in ("prefill", "decode")}
    nodes = {}
    for node in task["plan"]["nodes"]:
        role = node["role"]
        rows = [event("route", marker=MARKER)]
        group = int(role == "prefill")
        for gpu in range(group, 8, 2):
            facts = {"logical_gpu": gpu, "attention_dp_rank": group, "rank": gpu // 2}
            if role == "decode":
                rows.append(event("decode_commit", rid="d", fake=False, metadata_valid=True, **facts))
                continue
            rows.extend([event("prefill_binding", rid="p", fake=False, **facts),
                         event("kv_result", bytes=512, final=True, return_code=0, **facts)])
            for field in ("extra", "aux"):
                rows.extend([event(field + "_started", **facts), event(field + "_result", return_code=0, **facts)])
        nodes[role] = {k: node[k] for k in ("server_id", "gpu_ids", "model_asset", "image_asset")}
        nodes[role]["trace_lines"] = rows
    receipt = Trial.model_validate(dict(task_id=task["id"], run_id="b" * 32, served_model_name="fixture",
        transport="rdma", nodes=nodes, probe=dict(probe_id=MARKER, status=200, model="fixture", output="OK")))
    assert diagnose(task, receipt)["stage"] == "request_rank_mapping_required"
    receipt.review_digest = task["review"]["digest"]
    measured = diagnose(task, receipt, models=models)
    assert measured["stage"] == "request_kv_observed" and not measured["formal_acceptance"]
    assert measured["kv_bytes_by_gpu"] == {str(gpu): 512 for gpu in [1, 3, 5, 7]}
    assert measured["participants"]["decode"]["logical_gpus"] == [0, 2, 4, 6]
    rows = receipt.nodes["prefill"].trace_lines
    receipt.nodes["prefill"].trace_lines = [row for row in rows if '"extra_' not in row]
    assert diagnose(task, receipt, models=models)["stage"] == "extra_state_transfer_incomplete"
    receipt.nodes["prefill"].trace_lines = rows[:-1]
    assert diagnose(task, receipt, models=models)["stage"] == "auxiliary_transfer_incomplete"
    receipt.review_digest = "0" * 64
    with pytest.raises(ValueError, match="审阅"):
        diagnose(task, receipt)
