import hashlib
import json
from types import SimpleNamespace

import pytest

from pilot_infra import pd_batch_comparison as comparison
from pilot_infra.distributed_service import DistributedService
from pilot_infra.pd_container import ContainerRecipe
from pilot_infra.pd_workload import Observation, details, frozen_scope, record, run_environment
from pilot_infra.store import InfraStore, digest
from tests.test_pd_owned_run import boot
from tests.test_pd_workload import batch, unique


def sha(value):
    return hashlib.sha256(value.encode()).hexdigest()


@pytest.fixture
def transforms(monkeypatch):
    # The real pinned engine belongs to the installation. These distinct transforms exercise
    # source provenance, role binding and stored manifest comparisons on portable tiny sources.
    def bound(source, expected, width, *, observe_bytes):
        assert sha(source) == expected
        out = source + f"# width {width} log_bytes={observe_bytes}\n"
        return {"source": out, "candidate_sha256": sha(out)}

    def guard(source, expected):
        assert sha(source) == expected
        out = source + "# guard\n"
        return {"source": out, "candidate_sha256": sha(out)}

    monkeypatch.setattr(comparison, "bound_transfer_batches", bound)
    monkeypatch.setattr(comparison, "guard_extra_state", guard)
    monkeypatch.setattr(comparison, "instrument_sources", lambda sources: {k: v + "# trace\n" for k, v in sources.items()})


def seed(service, task, width, *, defect=None):
    sources = {k: "# example\n" for k in comparison.FILES}
    derived = comparison.rebuild_batch_sources(sources, width, observe_bytes=True)
    run, probe = unique(), unique()
    bound, roles, workspaces, recipes, identities, scopes, limits = ({} for _ in range(7))
    material = {"run_id": run, "originals": sources, "observe_bytes": True, "roles": roles}
    for i, node in enumerate(task["plan"]["nodes"]):
        role, server = node["role"], node["server_id"]
        identities[server] = sha(role)
        rc = ContainerRecipe(task_id=task["id"], plan_digest=task["plan_digest"], run_id=run, probe_id=probe,
                             role=role, model="fixture", tp_size=1, context_length=1024, max_requests=2, prefill_port=3000,
                             decode_port=3000, bootstrap_port=3001, router_port=3002, deadline=1000, memory_fraction=.7,
                             attention_backend="triton", chunked_prefill_size=-1, disable_cuda_graph=False,
                             trust_remote_code=False, mini_lb=True, request_timeout=10, startup_timeout=15, workload_requests=2,
                             sampler_sha256=sha("sampler"), transfer_batch_blocks=width, transfer_source_sha256=derived["staged_sha256"][comparison.CONNECTOR],
                             loader_threads=1 if defect == "threads" else 2)
        recipes[role] = rc.frozen
        scopes[server] = {"frozen": rc.frozen}
        limits[server] = {"sandbox_limits": {"cpu": 2 if defect == "sandbox" else 3}}
        root = "/test"
        workspaces[server] = {"owner_namespace": digest(str(service.root)), "executor_root": root,
                              "base": f"{root}/pd-rehearsals/{run}", "model": "/weights/data", "epoch": unique(),
                              "root_device": 8, "node_identity": identities[server], "objects": {"parent": [8, 1], "model": [8, 2], "run": [8, width]}}
        binding = {"recipe_sha256": rc.sha256, "container_id": sha(run + role), "image_id": "sha256:" + sha("image"),
                   "boot_id": boot(i), "server_revision": 1, "policy_revision": 1}
        bound[server] = binding
        files = [{"path": n, "bytes": derived["staged_bytes"][n], "sha256": derived["staged_sha256"][n],
                  "executable": defect == "mode" and role == "decode" and n == comparison.CONNECTOR} for n in comparison.FILES]
        files.append({"path": "module.py", "bytes": 20, "sha256": sha(role + ("changed" if defect == "other_file" else "")), "executable": False})
        ordered = sorted(files, key=lambda r: r["path"])
        claims = {k: binding[k] for k in ("recipe_sha256", "container_id")}
        snapshot = sha(json.dumps(ordered, separators=(",", ":")))
        roles[role] = {**claims, "files": files, "witness": {**claims, "role": role, "encoded_sha": snapshot, "count": len(files)}}
    frozen = frozen_scope(task, scopes, bound, identities, checks=limits)
    trial = {"run_id": run, "probe_id": probe, "plan_digest": task["plan_digest"], "generation_observed": True, "http_status": 200,
             "stage": "request_kv_observed", "cleanup_confirmed": True,
             "owner_request": {"dispatch_basis": "owner_response", "response_sha256": sha(run)},
             "model_manifests": {r: sha("weight2" if defect == "weights" else "weight1") for r in comparison.ROLES},
             "runtime_manifests": {r: sha("package2" if defect == "runtime" else "package1") for r in comparison.ROLES}}
    obs = Observation.model_validate(batch(task, run_id=run, settings=frozen["settings"], environment_sha256=run_environment(frozen, trial, run)))
    actual = obs.model_dump(include={"samples", "concurrency", "elapsed_ms"})
    warm = {**actual, "samples": [{**row, "request_id": unique()} for row in actual["samples"]]}
    data = {"warmup": warm, "measured": actual}
    verified = {"stage": "containers_verified", "sandbox_limits": {k: v["sandbox_limits"] for k, v in limits.items()},
                "process_identity": {k: {"user": "65534:65534"} for k in bound},
                **{n: dict.fromkeys(bound, 1) for n in ("cpu_affinity", "writable_capacity_bytes")}}
    terminal = {"stage": "generation_observed", "probe_id": probe, "http_status": 200, "response_sha256": sha(run)}
    sampling = {"stage": "workload_measured", "requests": 2, "warmup_verified": True}
    history = {"task_id": task["id"], "run_id": run, "plan_digest": task["plan_digest"], "deadline": 1000,
               "model_role_recipes": recipes, "workload_scope": frozen, "execution_mode": "disaggregated_pair",
               "stages": [verified, terminal, sampling], "workload_requests": 2, "sampler_batches_sha256": digest(data),
               "binding_digest": digest(bound), "workspace_digest": digest(workspaces)}
    bindings = {k: {"workspace": workspaces[k], "binding": v, "node_identity": identities[k]} for k, v in bound.items()}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (run, task["id"], json.dumps(history)))
        db.execute("INSERT INTO pd_rehearsal_bindings VALUES(?,?)", (run, json.dumps(bindings)))
        db.execute("INSERT INTO pd_trials VALUES(?,?,?)", (run, task["id"], json.dumps(trial)))
        db.execute("INSERT INTO pd_runner_batches VALUES(?,?,?,?,?)", (run, task["id"], digest(actual), int(defect != "sampler"), json.dumps(data)))
    return material, obs


@pytest.fixture
def owner(tmp_path):
    service = DistributedService(SimpleNamespace(root=tmp_path, store=InfraStore(tmp_path)))
    plan = {"mode": "sglang_pd", "served_model_name": "fixture", "max_concurrency": 2,
            "nodes": [{"role": r, "server_id": r + "-fixture"} for r in sorted(comparison.ROLES)]}
    task = {"id": unique(), "plan": plan, "plan_digest": digest(plan)}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_tasks(id,data) VALUES(?,?)", (task["id"], json.dumps(task)))
    return service, task


@pytest.mark.parametrize(("defect", "reason"), [(None, None), ("threads", "batch_launch_conditions_changed"),
    ("sandbox", "batch_launch_conditions_changed"), ("other_file", "batch_engine_changed"), ("mode", "batch_engine_changed"),
    ("weights", "batch_weights_changed"), ("runtime", "batch_runtime_changed"), ("sampler", "batch_sampler_unverified"),
    ("missing", "batch_material_missing"), ("proof_tamper", "batch_material_invalid")])
def test_only_installed_width_and_derived_source_can_vary(owner, transforms, defect, reason):
    service, task = owner
    first, a = seed(service, task, 12)
    second, b = seed(service, task, 24, defect=defect)
    assert a.environment_sha256 != b.environment_sha256
    expected = comparison.attach_batch_material(service, task["id"], first)
    assert comparison.attach_batch_material(service, task["id"], first) == expected
    if defect != "missing":
        comparison.attach_batch_material(service, task["id"], second)
    with service.store.db() as db:
        if defect == "proof_tamper":
            db.execute("UPDATE pd_batch_proofs SET raw='{}' WHERE id=?", (b.run_id,))
        result = comparison.compare_transfer_batches(db, a, b)
    if reason:
        assert result == {"verified": False, "reason": reason}
    else:
        assert result["verified"] and not result["formal_acceptance"]
        assert result["baseline"]["evidence_sha256"] == expected["evidence_sha256"]
        assert result["candidate"]["width"] == 24


@pytest.mark.parametrize("defect", ["role", "missing_file", "short_inventory", "path", "installed_sha", "duplicate"])
def test_attachment_rejects_substituted_sources_or_partial_inventory(owner, transforms, defect):
    service, task = owner
    p, _ = seed(service, task, 12)
    role = p["roles"]["decode"]
    if defect == "role":
        role["recipe_sha256"] = p["roles"]["prefill"]["recipe_sha256"]
    elif defect == "missing_file":
        role["files"].pop(0)
    elif defect == "short_inventory":
        role["files"].pop()
    elif defect == "path":
        role["files"][-1]["path"] = "../unrelated.py"
    elif defect == "installed_sha":
        role["files"][1]["sha256"] = sha("other")
    else:
        role["files"].append(role["files"][-1].copy())
    with pytest.raises(ValueError):
        comparison.attach_batch_material(service, task["id"], p)
    with service.store.db() as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='pd_batch_proofs'").fetchone()


def test_unsupported_real_transform_fails_before_source_execution():
    sources = dict.fromkeys(comparison.FILES, "raise AssertionError('must never execute')\n")
    with pytest.raises(ValueError, match="Unsupported Mooncake"):
        comparison.rebuild_batch_sources(sources, 24, observe_bytes=True)


def test_workload_review_rechecks_late_owner_attachment_without_rewriting_measurements(owner, transforms, tmp_path, capsys):
    from pilot_host.business_cli import main

    service, task = owner
    first, a = seed(service, task, 7)
    second, b = seed(service, task, 9)
    b = b.model_copy(update={"baseline_observation_id": a.observation_id})
    comparison.attach_batch_material(service, task["id"], first)
    record(service, a.model_dump())
    initial = record(service, b.model_dump())
    assert initial["comparison"]["reason"] == "batch_material_missing"
    claim = {"task_id": task["id"], "observation_id": b.observation_id}
    before = details(service, claim)
    attachment = tmp_path / "engine-inventory.json"
    attachment.write_text(json.dumps(second), encoding="utf-8")
    main(["--root", str(service.root), "distributed", "attach-batch-material", "--task-id", task["id"],
          "--file", str(attachment)])
    assert json.loads(capsys.readouterr().out)["run_id"] == b.run_id
    after = details(service, claim)
    reviewed = after["summary"]["comparison"]
    assert reviewed["status"] == "single_factor_observation"
    assert reviewed["changed_settings"] == ["transfer_batch_blocks"]
    assert reviewed["transfer_batch_proof"]["candidate"]["width"] == 9
    assert after["receipt"] == before["receipt"] and after["sha256"] == before["sha256"]
    with service.store.db() as db:
        original = db.execute("SELECT summary FROM pd_workloads WHERE id=?", (b.observation_id,)).fetchone()
    assert json.loads(original[0])["comparison"]["reason"] == "batch_material_missing"
    main(["--root", str(service.root), "distributed", "verify-batch-material", "--task-id", task["id"], "--run-id", b.run_id])
    deep = json.loads(capsys.readouterr().out)
    assert deep["verified"] and deep["evidence_sha256"] == reviewed["transfer_batch_proof"]["candidate"]["evidence_sha256"]
    assert deep["source_files"] == 4 and [v["files"] for v in deep["engines"].values()] == [5, 5]


@pytest.mark.parametrize("fault", ["source_missing", "source_changed", "inventory_changed", "snapshot_changed", "wrong_owner"])
def test_deep_verification_checks_archived_sources_and_role_files(owner, transforms, fault):
    service, task = owner
    p, sample = seed(service, task, 3)
    comparison.attach_batch_material(service, task["id"], p)
    with service.store.db() as db:
        evidence = json.loads(db.execute("SELECT raw FROM pd_batch_proofs WHERE id=?", (sample.run_id,)).fetchone()[0])
        source = evidence["originals_content_sha256"]
        if fault == "source_missing":
            db.execute("DELETE FROM pd_batch_contents WHERE sha256=?", (source,))
        elif fault == "source_changed":
            db.execute("UPDATE pd_batch_contents SET raw='{}' WHERE sha256=?", (source,))
        elif fault == "inventory_changed":
            db.execute("UPDATE pd_batch_contents SET raw='[]' WHERE sha256=?", (evidence["engines"]["decode"]["tree_sha256"],))
        elif fault == "snapshot_changed":
            evidence["engines"]["decode"]["snapshot_sha256"] = "e"*64
            db.execute("UPDATE pd_batch_proofs SET raw=?,sha256=? WHERE id=?", (json.dumps(evidence), digest(evidence), sample.run_id))
        elif fault == "wrong_owner":
            service.root = service.root / "different-owner"
    with pytest.raises(ValueError):
        comparison.verify_batch_material(service, task["id"], sample.run_id)


def test_agent_and_owner_can_look_up_an_old_run_only_on_its_own_task(tmp_path, transforms, capsys):
    from pydantic import ValidationError

    from pilot_host.business_cli import main
    from pilot_infra.presets import tools
    from tests.test_distributed_planning import plan
    from tests.test_pilot_infra import setup

    infra = setup(tmp_path)
    service = DistributedService(infra)
    original = {**plan(), "max_concurrency": 2}
    task = service.create(original, session_id="authorized")
    other = service.create({**original, "request_id": unique()})
    for width in (2, 4, 6, 8, 10):
        attachment, sample = seed(service, task, width)
        if width == 2:
            baseline = sample
        if width == 4:
            sample = sample.model_copy(update={"baseline_observation_id": baseline.observation_id})
            wanted = sample
        comparison.attach_batch_material(service, task["id"], attachment)
        record(service, sample.model_dump())
    without_id = service.inspect_for_agent({"task_id": task["id"]}, session_id="authorized")
    for name in ("rehearsal_runs", "workload_observations", "trial_observations"):
        assert wanted.run_id not in [r["run_id"] for r in without_id[name]]
    request = {"task_id": task["id"], "run_id": wanted.run_id}
    agent = infra.call_tool("distributed_inspect", "authorized", "infra-lead", request)
    assert agent["selected_run_id"] == wanted.run_id and not agent["ready_for_execution"]
    assert all([r["run_id"] for r in agent[k]] == [wanted.run_id] for k in ("rehearsal_runs", "workload_observations", "trial_observations"))
    assert agent["workload_observations"][0]["comparison"]["status"] == "single_factor_observation"
    assert "run_id" in next(t["parameters"] for t in tools("infra-lead") if t["name"] == "infra_distributed_inspect")
    main(["--root", str(service.root), "distributed", "inspect", "--task-id", task["id"], "--run-id", wanted.run_id])
    assert json.loads(capsys.readouterr().out) == agent
    with pytest.raises(ValueError, match="another session"):
        infra.call_tool("distributed_inspect", "foreign", "infra-lead", request)
    with pytest.raises(ValueError, match="No archived PD run"):
        service.inspect_for_agent({"task_id": other["id"], "run_id": wanted.run_id})
    with pytest.raises(ValidationError):
        service.inspect_for_agent({**request, "comparison": {"run_id": wanted.run_id, "baseline_run_id": baseline.run_id}})
