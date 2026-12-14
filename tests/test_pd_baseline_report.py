"""Authenticated single-node A/B reports, draft ownership, launch timing and weight continuity."""

import json
from types import SimpleNamespace

import pytest

from pilot_infra.distributed_service import DistributedService
from pilot_infra.pd_baseline_history import (
    baseline_target,
    matching_baselines,
    performance_experience,
)
from pilot_infra.pd_baseline_report import attach_baseline_weights
from pilot_infra.pd_container import ContainerRecipe
from pilot_infra.pd_workload import details
from pilot_infra.store import InfraStore, digest


def pair(tmp_path, case, *, owner=False, workloads=((4096, 1), (4096, 1)), asset_ids=("node", "weights", "engine")):
    service = DistributedService(SimpleNamespace(root=tmp_path, store=InfraStore(tmp_path)))
    items = []
    weights = [{"path": "weights.safetensors", "bytes": 12, "sha256": "c" * 64}]
    server, model_asset, image_asset = asset_ids
    for i, (context, concurrency) in enumerate(workloads):
        task, run = str(i + 1) * 32, str(i + 3) * 32
        plan = {"served_model_name": "fixture", "request_id": task, "title": "Test " + str(i)}
        if owner:
            plan.update(mode="sglang_pd", context_length=context, nodes=[{
                "role": "prefill", "server_id": server, "gpu_ids": [0, 1],
                "model_asset": model_asset, "image_asset": image_asset,
            }])
        dh = digest(plan)
        namespace = "e" * 64 if case == "owner" and i else digest(str(service.root))
        node = "b" * 64
        boot = "01010101-0101-1111-1111-111111111111"
        image = "sha256:" + "a" * 64
        binding = {
            "container_id": str(i + 5) * 64,
            "image_id": image,
            "boot_id": boot,
            "recipe_sha256": "f" * 64,
            "server_revision": 1,
            "policy_revision": 1,
        }
        data = {
            server: {
                "binding": binding,
                "node_identity": node,
                "workspace": {"owner_namespace": namespace},
            }
        }
        sandbox = {
            "nano_cpus": 4 * 10**9,
            "effective_cpuset": "0-3",
            "pids_limit": 1024,
            "memory_bytes": 10**10,
            "memory_swap_bytes": 10**10,
            "shm_bytes": 1024,
            "writable_bytes": 2 * 1024**3,
            "task_storage": "tmpfs",
        }
        if case == "sandbox" and i:
            sandbox["effective_cpuset"] = "4-7"
        cond = {
            "node": node,
            "boot": boot,
            "image": image,
            "sandbox_limits": sandbox,
            "recipe": {
                "plan_digest": dh,
                "baseline_role": "prefill",
                "role":"prefill","model":"fixture","tp_size":2,"context_length":context,
                "prefill_port":19991,"decode_port":19994,"bootstrap_port":19992,"router_port":19993,
                "request_timeout":60,"startup_timeout":900,"trust_remote_code":True,
                "sampler_sha256": "d" * 64,
                "workload_requests": 2,
                "workload_concurrency": concurrency,
                "attention_backend": "triton" if case == "conditions" and i else "fa3",
            },
        }
        settings = {
            "max_running_requests":3,"prefill_memory_fraction":0.74,"chunked_prefill_size":-1,
            "disable_cuda_graph":True,"mini_lb":True,
            "loader_threads": 2,
            **({"gemv_autotune_max_tokens": 2} if i and case != "repeat" else {}),
        }
        if case == "multiple" and i:
            settings["loader_threads"] = 4
        if case == "loader" and i:
            settings.pop("gemv_autotune_max_tokens")
            settings["loader_threads"] = 4
        if case == "other_setting" and i:
            settings.pop("gemv_autotune_max_tokens")
            settings["max_running_requests"] = 4
        recipe_settings = {{"prefill_memory_fraction":"memory_fraction","max_running_requests":"max_requests"}.get(k,k):v
                           for k,v in settings.items()}
        probe_id = f"{i+7:x}" * 32
        binding["recipe_sha256"] = ContainerRecipe(**cond["recipe"], **recipe_settings, task_id=task,run_id=run,
                                                    probe_id=probe_id,deadline=2000000000).sha256
        if case=="tampered_settings" and i:
            settings["gemv_autotune_max_tokens"] = 3
        scope = {
            "settings": settings,
            "environment_sha256": digest({"prefill": cond}),
            "plan_digest": dh,
        }
        if case != "both_legacy" and not (case == "legacy_a" and not i):
            scope["single_node_conditions"] = cond
        if case == "corrupt_env" and i:
            scope["environment_sha256"] = "f" * 64
        hist_model = case in {"historical", "attached", "missing_launch"}
        launch = {"stat_digest": "a" * 64, "entries": 2, "time": 110.0 + i * 10}
        if case == "current_files_replaced" and i:
            launch["stat_digest"] = "e" * 64
        assets = {
            "node_identity": node,
            "image_id": image,
            "engine_source_sha256": "d" * 64,
            "runtime_binding": "run_overlay",
            "runtime_packages_sha256": None,
            "run_overlay_sha256": "a" * 64,
            "model_manifest_sha256": digest(weights),
            "model_manifest_basis": "historical" if hist_model else "current",
            "model_stat": None if case == "missing_launch" else launch,
        }
        if case == "absent_source" and i:
            assets.pop("engine_source_sha256")
        if case == "changed_overlay" and i:
            assets["run_overlay_sha256"] = "f" * 64
        device = {"owned_gpu_ids": [0, 1], "processes": 2}
        stages = [
            {
                "stage": "containers_verified",
                "sandbox_limits": {server: sandbox},
                "cpu_affinity": {server: {"state": "verified"}},
            },
            {"stage": "start_engines", "elapsed_s": 0.25},
            {"stage": "engine_ready", "elapsed_s": 31.25 - i if case == "tradeoff" else 31.25 + i},
            {"stage": "verify_devices", "devices": {server: device}},
            {"stage": "send_probe", "probe_id": probe_id, "elapsed_s": 40.0},
            {
                "stage": "generation_observed",
                "probe_id":probe_id,
                "elapsed_s": 55.0,
                "output": "OK",
                "http_status": 200,
                "model": "fixture",
            },
            {"stage": "workload_measured", "requests": 2, "warmup_verified": True},
        ]
        if case == "startup" and i:
            stages.pop(2)
        if case == "stale_probe" and i:
            stages[4]["probe_id"] = "a" * 32
        hist = {
            "execution_mode": "single_node_baseline",
            "task_id": task,
            "run_id": run,
            "server_id": server,
            "baseline_role": "prefill",
            "deadline":2000000000,
            "plan_digest": dh,
            "gpu_ids": [0, 1],
            "baseline_assets": assets,
            "binding_digest": digest({server: binding}),
            "workspace_digest": digest({server: data[server]["workspace"]}),
            "workload_scope": scope,
            "workload_requests": 2,
            "stages": stages,
        }
        if owner:
            hist.update(image_asset=image_asset, model_asset=model_asset, formal_acceptance=False)
        batch = {}
        for j, phase in enumerate(("warmup", "measured")):
            rows = []
            for k in range(2):
                rows.append(
                    {
                        "request_id": f"{i * 10 + j * 2 + k + 1:032x}",
                        "payload_sha256": ("f" if i and case == "input" else str(k)) * 64,
                        "expected_output_sha256": "c" * 64,
                        "output_sha256": "c" * 64,
                        "response_model": "fixture",
                        "http_status": 200,
                        "ttft_ms": None if case == "timing" and i and j else 1.0 if case == "tie" else 1.0 + i,
                        "latency_ms": 4.0 + i,
                        "output_tokens": 1,
                    }
                )
            batch[phase] = {"samples": rows, "elapsed_ms": 20.0 + i * 2, "concurrency": concurrency}
        with service.store.db() as db:
            draft = {
                "id": task,
                "plan": plan,
                "plan_digest": dh,
                "session_id": None if owner else ("different" if case == "session" and i else "same"),
            }
            db.execute("INSERT INTO pd_tasks VALUES(?,?,?)", (task, task, json.dumps(draft)))
            db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (run, task, json.dumps(hist)))
            db.execute("INSERT INTO pd_rehearsal_bindings VALUES(?,?)", (run, json.dumps(data)))
            db.execute(
                "INSERT INTO pd_runner_batches VALUES(?,?,?,?,?)",
                (
                    run,
                    task,
                    digest(batch["measured"]),
                    0 if case == "warmup" and i else 1,
                    json.dumps(batch),
                ),
            )
        full = {
            **launch,
            "time": 160.0,
            "finished_at": 170.0,
            "files": len(weights),
            "bytes": 12,
            "entries_sha256": weights,
            "model_manifest_sha256": digest(weights),
            "matches_prior_registered_manifest": True,
        }
        proof = {
            "run_id": run,
            "node_identity": node,
            "role": "prefill",
            "before": {**launch, "time": 100.0 + i * 10},
            "after": {**launch, "time": 115.0 + i * 10},
            "full": full,
        }
        items.append((task, run, proof))
    return (
        service,
        items,
        {"task_id": items[1][0], "run_id": items[1][1], "baseline_run_id": items[0][1]},
    )


@pytest.mark.parametrize(
    "case,reason",
    [
        ("valid", None),
        ("current_files_replaced", "weight_content_unconfirmed"),
        ("legacy_a", None),
        ("both_legacy", "frozen_conditions_differ"),
        ("absent_source", "asset_evidence_missing"),
        ("changed_overlay", "asset_identity_differ"),
        ("conditions", "frozen_conditions_differ"),
        ("corrupt_env", "frozen_conditions_differ"),
        ("tampered_settings","frozen_conditions_differ"),
        ("warmup", "warmup_incomplete"),
        ("timing", "measured_quality_or_timing_incomplete"),
        ("stale_probe", "measured_quality_or_timing_incomplete"),
        ("input", "request_inputs_or_outputs_differ"),
        ("sandbox", "sandbox_or_devices_differ"),
        ("startup", "startup_timing_missing"),
        ("repeat", "expected_one_changed_setting"),
        ("multiple", "expected_one_changed_setting"),
        ("historical", "weight_content_unconfirmed"),
        ("attached", None),
        ("missing_launch", "weight_content_unconfirmed"),
    ],
)
def test_cross_draft_report_keeps_facts_even_when_a_factor_cannot_be_isolated(
    tmp_path, case, reason
):
    service, items, request = pair(tmp_path, case)
    if case in {"attached", "missing_launch"}:
        for task, _, proof in items:
            rc = attach_baseline_weights(service, task, proof)
            assert attach_baseline_weights(service, task, proof) == rc
        with service.store.db() as db:
            assert db.execute("SELECT COUNT(*) FROM pd_weight_contents").fetchone()[0] == 1
    with service.store.db() as db:
        raw = [tuple(row) for row in db.execute("SELECT * FROM pd_runner_batches ORDER BY id")]
    report = details(service, request)
    compared = report["comparison"]
    assert compared["reason"] == reason and report["formal_acceptance"] is False
    assert (
        report["baseline"]["first_probe_seconds"] == 15
        and report["candidate"]["metrics"]["successful"] == 2
    )
    if reason is None:
        assert compared["status"] == "single_factor_observation"
        assert compared["changed_settings"] == [
            {"key": "gemv_autotune_max_tokens", "baseline": None, "candidate": 2}
        ]
        assert compared["engine_ready_seconds"] == {
            "baseline": 31.0,
            "candidate": 32.0,
            "delta": 1.0,
        }
        assert compared["warm_metrics"]["ttft_p95_ms"]["delta"] == 1.0
        assert (
            "small_sample_descriptive_only" in report["limitations"]
            and "unset_is_not_a_verified_engine_default" in report["limitations"]
        )
    else:
        assert compared["status"] == "not_comparable" and "warm_metrics" not in compared
    with service.store.db() as db:
        assert raw == [
            tuple(row) for row in db.execute("SELECT * FROM pd_runner_batches ORDER BY id")
        ]


@pytest.mark.parametrize("case", ["owner", "session"])
def test_owner_comparison_cannot_read_runs_from_another_owner_or_session(tmp_path, case):
    service, _, request = pair(tmp_path, case)
    with pytest.raises(ValueError, match="Owner"):
        details(service, request)


def test_pinned_oci_reference_needs_a_local_image_id_to_reuse_archived_measurements(tmp_path):
    service, items, _ = pair(tmp_path, "valid", owner=True)
    model = items[0][2]["full"]["model_manifest_sha256"]
    server = {"id": "node", "last_node_check": {"ready": True, "node_identity": "b" * 64}}
    local = "sha256:" + "a" * 64
    index = "sha256:" + "e" * 64
    image = {"asset_id": "engine", "kind": "image", "server_id": "node", "status": "registered",
             "source": {"kind": "oci", "location": "fixture.invalid/engine@" + index}}
    assert baseline_target(server, "weights", model, image) is None
    with service.store.db() as db:
        for candidate, expected in (
            ({**image, "status": "ready", "prepared": {"digest": index}}, 0),
            ({**image, "status": "ready", "prepared": {"digest": local}}, 2),
            ({**image, "source": {"kind": "existing", "location": local}}, 2),
        ):
            target = baseline_target(server, "weights", model, candidate)
            assert len(matching_baselines(db, [target])) == expected


@pytest.mark.parametrize("newer", ["other_loads", "unverified_batches", "unwarmed_batches"])
def test_matching_load_keeps_older_experiment_when_latest_runs_do_not_qualify(tmp_path, monkeypatch, newer):
    from tests.test_pd_runtime_recipe import make_plan_catalog

    workload = (4096, 1)
    later = [(2048, 1), (4096, 2), (2048, 2)] if newer == "other_loads" else [workload] * 3
    _, items, _ = pair(tmp_path, "valid", owner=True, workloads=[workload, workload, *later], asset_ids=("node-0", "model-0", "image-0"))
    service, servers, _, models, images = make_plan_catalog(tmp_path, monkeypatch)
    models[0]["manifest"]["digest"] = models[0]["manifest_digest"] = items[0][2]["full"]["model_manifest_sha256"]
    servers["node-0"]["last_node_check"]["node_identity"] = service.assets.executor("node-0")["node_identity"] = "b" * 64
    image = {"kind": "image", "server_id": "node-0", "asset_id": "image-0", "status": "registered",
             "source": {"kind": "existing", "location": images[0]["digest"]}}
    registered = [*service.assets.rows("fleet_assets"), image]
    service.assets.rows = lambda _: registered
    newer_ids = [row[1] for row in items[2:]]
    with service.store.db() as db:
        if newer == "unverified_batches":
            db.executemany("UPDATE pd_runner_batches SET measured_digest='' WHERE id=?", [(run,) for run in newer_ids])
        if newer == "unwarmed_batches":
            db.executemany("UPDATE pd_runner_batches SET warm_ok=0 WHERE id=?", [(run,) for run in newer_ids])

    def recommend(context, concurrency, **tokens):
        return service.readiness({"model_asset": "model-0", "server_ids": ["node-0"],
                                  "context_length": context, "concurrency": concurrency, **tokens})

    result = recommend(*workload)
    assert [row["run_id"] for row in result["prior_single_node_baselines"]] == newer_ids[::-1]
    observation, = result["deployment_advice"]["knowledge"]["performance"]
    assert (observation["baseline_run_id"], observation["candidate_run_id"]) == (items[0][1], items[1][1])
    assert observation["requests_per_setting"] == 2
    assert recommend(2048, 2)["deployment_advice"]["knowledge"]["performance"] == []
    selected = recommend(*workload, input_tokens=3072, output_tokens=256)
    assert selected["deployment_advice"]["knowledge"]["performance"] == []
    assert [row["run_id"] for row in selected["prior_single_node_baselines"]] == newer_ids[::-1]
    assert all(row["workload_match"] == "unverified" for row in selected["prior_single_node_baselines"])


@pytest.mark.parametrize("case", [
    "valid", "loader", "other_setting", "multiple", "changed_overlay", "sandbox", "input", "historical",
    "missing_batch", "unknown_platform", "wrong_image", "wrong_gpus", "wrong_task", "warmup",
])
def test_owner_performance_history_uses_current_scope_and_original_samples(tmp_path, case):
    service, items, request = pair(tmp_path, case, owner=True)
    target = {
        "server_id": "node", "image_asset": "engine", "image_id": "sha256:" + "a" * 64,
        "node_identity": "b" * 64, "model_asset": "weights", "gpu_ids": None,
        "model_manifest_sha256": items[0][2]["full"]["model_manifest_sha256"], "runtime_packages_sha256": None,
    }
    with service.store.db() as db:
        rows = matching_baselines(db, [target])
        assert [r["run_id"] for r in rows] == [items[1][1], items[0][1]]
        if case == "missing_batch":
            db.execute("DELETE FROM pd_runner_batches WHERE id=?", (items[0][1],))
        before = list(db.iterdump())
    if case == "wrong_image":
        rows[0]["image_asset"] = "different"
    if case == "wrong_gpus":
        rows[0]["gpu_ids"] = [2, 3]
    if case == "wrong_task":
        rows[1]["source_task_id"] = "1a" * 16
    rows[0]["metrics"] = {"ttft_p95_ms": 12345}
    platform = "unknown" if case == "unknown_platform" else "musa"
    result = performance_experience(service, [rows[0], rows[0], rows[1]], {"node": platform})
    if case in {"valid", "loader"}:
        report = details(service, request)
        assert result == [{
            "platform": platform, "server_id": "node", "image_asset": "engine", "gpu_ids": [0, 1],
            "setting": "gemv_autotune_max_tokens" if case == "valid" else "loader_threads",
            "baseline_value": None if case == "valid" else 2, "candidate_value": 2 if case == "valid" else 4,
            "baseline_run_id": items[0][1], "candidate_run_id": items[1][1],
            "context_length": 4096, "concurrency": 1, "requests_per_setting": 2,
            "metrics": {key: report["comparison"]["warm_metrics"][key] for key in ("ttft_p95_ms", "output_tokens_per_second")},
            "limitations": report["limitations"], "evidence_sha256": report["sha256"],
            "weight_evidence": "registered_manifest_and_matching_launch_metadata",
        }]
    else:
        assert result == []
    with service.store.db() as db:
        assert list(db.iterdump()) == before


@pytest.mark.parametrize("objective,side,worse", [
    ("engine_ready_seconds", 1, {"latency_p50_ms", "latency_p95_ms", "ttft_p95_ms", "output_tokens_per_second"}),
    ("ttft_p95_ms", 0, {"engine_ready_seconds"}),
    ("output_tokens_per_second", 0, {"engine_ready_seconds"}),
])
def test_objective_reuses_only_the_observed_setting_and_exposes_tradeoffs(tmp_path, monkeypatch, objective, side, worse):
    service, runs, payload = pair(tmp_path, "tradeoff")
    monkeypatch.setattr("pilot_infra.pd_baseline_report.sampler_sha256", lambda: "d" * 64)
    report = details(service, {**payload, "objective": objective, "retest_duration_seconds": 900})
    assert digest({k: v for k, v in report.items() if k != "sha256"}) == report["sha256"]
    choice = report["retest"]
    assert choice["status"] == "retest_observed_setting" and choice["source_task_id"] == runs[side][0]
    assert choice["source_run_id"] == runs[side][1] and set(choice["worse_metrics"]) == worse
    material = choice["material"]
    assert material["settings"].get("gemv_autotune_max_tokens") == (2 if side else None)
    assert material["settings"]["expected_sampler_sha256"] == "d" * 64
    assert material["execution_started"] is False and material["requires_current_admission"]
    assert report["formal_acceptance"] is False and "small_sample_descriptive_only" in report["limitations"]
    with service.store.db() as db:
        assert db.execute("SELECT count(*) FROM locks").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM pd_rehearsal_runs").fetchone()[0] == 2


@pytest.mark.parametrize("case,status", [("tie", "observed_tie"), ("historical", "insufficient_evidence")])
def test_ties_and_unverified_weights_have_no_retest_material(tmp_path, case, status):
    service, _, payload = pair(tmp_path, case)
    advice = details(service, {**payload, "objective": "ttft_p95_ms", "retest_duration_seconds": 900})["retest"]
    assert advice["status"] == status and "source_run_id" not in advice and "material" not in advice


def test_agent_gets_scoped_retest_advice_without_owner_material(tmp_path):
    from pilot_infra.presets import tools
    from pilot_infra.service import InfraService

    _, _, payload = pair(tmp_path, "tradeoff")
    infra = InfraService(tmp_path)
    request = {"task_id": payload.pop("task_id"), "comparison": {**payload, "objective": "engine_ready_seconds"}}
    def read(session, args):
        return infra.call_tool("distributed_inspect", session, "infra-lead", args)

    assert any(t["name"] == "infra_distributed_inspect" and "comparison" in t["parameters"]
               for t in tools("infra-lead"))
    report = read("same", request)
    assert report["retest"]["preferred"] == "candidate" and report["requests_per_setting"] == [2, 2]
    assert report["formal_acceptance"] is False and "material" not in report["retest"]
    with pytest.raises(ValueError, match="another session"):
        read("another", request)
    with pytest.raises(ValueError):
        read("same", {**request, "comparison": {**request["comparison"], "retest_duration_seconds": 900}})


def test_legacy_target_and_updated_sampler_require_an_explicit_digest(tmp_path, monkeypatch, capsys):
    from pilot_host.business_cli import main

    service, runs, payload = pair(tmp_path, "legacy_a")
    monkeypatch.setattr("pilot_infra.pd_baseline_report.sampler_sha256", lambda: "c" * 64)
    payload.update(objective="latency_p95_ms", retest_duration_seconds=600)
    for extra in ({}, {"retest_sampler_sha256": "f" * 64}):
        with pytest.raises(ValueError, match="sampler"):
            details(service, {**payload, **extra})
    with pytest.raises(ValueError, match="lifetime"):
        details(service, {**payload, "retest_duration_seconds": 1900, "retest_sampler_sha256": "c" * 64})
    path = tmp_path / "settings-request.json"
    task = payload.pop("task_id")
    path.write_text(json.dumps({**payload, "retest_sampler_sha256": "c" * 64}), encoding="utf-8")
    main(["--root", str(tmp_path), "distributed", "workload-result", "--task-id", task, "--file", str(path)])
    material = json.loads(capsys.readouterr().out)["retest"]["material"]
    assert material["source_run_id"] == runs[0][1] and material["source_task_id"] == runs[0][0]
    assert material["sampler"] == {"original_sha256": "d" * 64, "selected_sha256": "c" * 64, "changed": True}
    assert material["settings"]["expected_sampler_sha256"] == "c" * 64


@pytest.mark.parametrize("issue", ["none", "sampler_changed", "wrong_owner", "too_long", "no_warmup"])
def test_reissue_controls_from_verified_run_without_reusing_authority(tmp_path, monkeypatch, issue):
    from pilot_infra import pd_baseline_report as report

    scenario = {"wrong_owner": "owner", "no_warmup": "warmup"}.get(issue, "valid")
    service, items, _ = pair(tmp_path, scenario)
    task, run, _ = items[1]
    monkeypatch.setattr(report, "sampler_sha256", lambda: ("c" if issue == "sampler_changed" else "d") * 64)
    if issue != "none":
        with pytest.raises(ValueError):
            report.baseline_settings(service, task, run, 20000 if issue == "too_long" else 600)
        return
    first, second = (report.baseline_settings(service, task, run, 600) for _ in range(2))
    assert first["settings"]["gemv_autotune_max_tokens"] == 2 and first["settings"]["baseline_role"] == "prefill"
    assert first["source_run_id"] == run and first["execution_started"] is False and first["requires_current_admission"]
    assert len({first["settings"]["run_id"], second["settings"]["run_id"], run,
                first["settings"]["probe_id"], second["settings"]["probe_id"]}) == 5
    with service.store.db() as db:
        assert not db.execute("SELECT 1 FROM locks").fetchone()
        assert db.execute("SELECT COUNT(*) FROM pd_rehearsal_runs").fetchone()[0] == 2


@pytest.mark.parametrize(
    "field", ["time", "stat", "hash", "weight_bytes", "content", "node", "role"]
)
def test_owner_weight_evidence_checks_the_observation_instead_of_trusting_its_success_flag(
    tmp_path, field
):
    service, items, _ = pair(tmp_path, "attached")
    task, _, proof = items[0]
    if field == "time":
        proof["after"]["time"] = 105.0
    if field == "stat":
        proof["after"]["stat_digest"] = "e" * 64
    if field == "hash":
        proof["full"]["entries_sha256"][0]["sha256"] = "f" * 64
    if field == "weight_bytes":
        proof["full"]["bytes"] = 15
    if field == "node":
        proof["node_identity"] = "e" * 64
    if field == "role":
        proof["role"] = "decode"
    if field == "content":
        proof["full"]["model_manifest_sha256"] = "0" * 64
    with pytest.raises(ValueError):
        attach_baseline_weights(service, task, proof)
    with service.store.db() as db:
        assert not db.execute("SELECT 1 FROM pd_weight_brackets").fetchone()
