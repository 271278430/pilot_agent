"""Exercise the real subprocess and HTTP boundary using CPU fixture packages in place of SGLang."""

import hashlib
import json
import os
import socket
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_host.business_cli import main
from pilot_infra import pd_container
from pilot_infra.distributed_service import DistributedService
from pilot_infra.pd_rehearsal import exercise, freeze_container_recipe
from pilot_infra.store import InfraStore, digest
from tests.test_distributed_planning import plan
from tests.test_pilot_infra import setup


def test_reopening_pre_profile_database_preserves_its_archived_transfer_recipe(tmp_path):
    from pilot_infra.pd_transfer_material import read_transfer_material

    infra = SimpleNamespace(root=tmp_path, store=InfraStore(tmp_path))
    stored = {"task_id": "a" * 32, "run_id": "b" * 32, "settings": {"transfer_batch_blocks": 2}}
    sha = digest(stored)
    with infra.store.db() as db:
        db.execute("CREATE TABLE pd_transfer_materials(id TEXT PRIMARY KEY, task_id TEXT, sha256 TEXT, raw TEXT)")
        db.execute("INSERT INTO pd_transfer_materials VALUES(?,?,?,?)",
                   (stored["run_id"], stored["task_id"], sha, json.dumps(stored)))
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='pd_relay_profiles'").fetchone()
    for _ in range(2):
        service = DistributedService(infra)
        with service.store.db() as db:
            assert read_transfer_material(db, stored["task_id"], stored["run_id"]) == {
                **stored, "evidence_sha256": sha
            }


def test_live_pre_profile_store_attaches_verified_relay_atomically(rehearsal, tmp_path):
    from pilot_infra import pd_relay
    from pilot_infra.pd_transfer_material import archive_transfer_material, read_transfer_material

    task, args = rehearsal
    run = args["run_id"]
    settings = {"transfer_native_sha256": "a" * 64}
    relay = {"relay_window_frames": 1, "relay_source_sha256": hashlib.sha256(
        Path(pd_relay.__file__).read_text(encoding="utf-8").encode()
    ).hexdigest()}
    materials, bindings = {}, {}
    for node in task["plan"]["nodes"]:
        material = freeze_container_recipe(task, node["role"], **args, **settings, **relay)
        materials[node["role"]] = material
        bindings[node["server_id"]] = {"recipe_sha256": material["sha256"]}
    base = {"run_id": run, "task_id": task["id"], "plan_digest": task["plan_digest"], "settings": settings,
            "role_recipe_sha256": {role: item["sha256"] for role, item in materials.items()}}
    sha = digest(base)
    with InfraStore(tmp_path).db() as db:
        db.execute("CREATE TABLE pd_transfer_materials(id TEXT PRIMARY KEY,task_id TEXT,sha256 TEXT,raw TEXT)")
        db.execute("INSERT INTO pd_transfer_materials VALUES(?,?,?,?)", (run, task["id"], sha, json.dumps(base)))
        expected = {**base, "evidence_sha256": sha}
        assert read_transfer_material(db, task["id"], run) == expected
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='pd_relay_profiles'").fetchone()
        db.execute("SAVEPOINT old_owner")
        attached = archive_transfer_material(db, task, run, materials, bindings)
        assert attached["evidence_sha256"] == sha and attached["relay_settings"] == relay
        db.execute("ROLLBACK TO old_owner")
        db.execute("RELEASE old_owner")
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='pd_relay_profiles'").fetchone()
        assert read_transfer_material(db, task["id"], run) == expected
        assert archive_transfer_material(db, task, run, materials, bindings) == attached
        db.execute("UPDATE pd_relay_profiles SET raw='{}' WHERE id=?", (run,))
        with pytest.raises(ValueError, match="integrity"):
            read_transfer_material(db, task["id"], run)


@pytest.mark.parametrize("kind", ["structured", "private", "truncated"])
def test_router_error_retains_status_and_bounded_digest_without_raw_body(kind):
    raw = (json.dumps({"error":{"code":"waiting_timeout","message":"private diagnostic"}}).encode() if kind == "structured"
           else b"private diagnostic" * (5000 if kind == "truncated" else 1))

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(500)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *_):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.handle_request, daemon=True)
        thread.start()
        status, result = pd_container._http("127.0.0.1", server.server_port, "/v1/chat/completions", 3, {"model":"test"})
        thread.join(4)
    assert status == 500 and not thread.is_alive()
    proof = pd_container.checked_http_error(result["http_error"])
    assert proof == {"sha256":hashlib.sha256(raw[:65536]).hexdigest(), "observed_bytes":min(len(raw),65536),
                     "truncated":kind=="truncated", "reported_code":"waiting_timeout" if kind=="structured" else None}
    assert "private" not in json.dumps(result)
    with pytest.raises(ValueError, match="bounded router error"):
        pd_container.checked_http_error({**proof, "reported_code":"private diagnostic"})


def test_native_overlay_content_and_running_process_maps(tmp_path, monkeypatch):
    code = tmp_path / "code"
    folder = code / "mooncake"
    folder.mkdir(parents=True)
    engine = "engine.cpython-310-x86_64-linux-gnu.so"
    for name in (engine, "libasio.so", "__init__.py"):
        (folder / name).write_bytes(name.encode())
    checksum, files = pd_container.native_transfer_bundle(code)
    assert pd_container.native_transfer_bundle(code, checksum)[0] == checksum
    (folder / "__init__.py").write_text("changed")
    with pytest.raises(ValueError, match="frozen digest"):
        pd_container.native_transfer_bundle(code, checksum)
    (folder / "old.so").write_bytes(b"unused")
    with pytest.raises(ValueError, match="CPython"):
        pd_container.native_transfer_bundle(code)
    proc = tmp_path / "proc"
    for pid, parent in ((10, 1), (11, 10), (12, 1)):
        entry = proc / str(pid)
        entry.mkdir(parents=True)
        (entry / "status").write_text(f"Name:\tserver\nPPid:\t{parent}\n")
        (entry / "maps").write_text("")
    dev = files[engine][0]
    monkeypatch.setattr(pd_container.os, "makedev", lambda major, minor: dev, raising=False)
    def mapping(name, ino):
        return f"0000-1000 r-xp 0000 00:0a {ino} /code/mooncake/{name}\n"
    good = "".join(mapping(name, ino) for name, (_, ino) in files.items())
    (proc / "12/maps").write_text(good)
    assert pd_container.mapped_transfer_processes(10, files, proc) == 0
    (proc / "11/maps").write_text(good)
    assert pd_container.mapped_transfer_processes(10, files, proc) == 1
    for extra in (mapping("engine.so", 1), mapping("libasio.so.1", 98), mapping("libasio.so (deleted)", 98),
                  mapping("libasio.so (deleted)", files["libasio.so"][1]),
                  mapping(engine + " (deleted)", 99).replace("/code/mooncake/", "/previous/")):
        (proc / "11/maps").write_text(good + extra)
        with pytest.raises(ValueError, match="different native"):
            pd_container.mapped_transfer_processes(10, files, proc)


def test_native_transfer_receipt_is_bound_and_optional(rehearsal):
    task, args = rehearsal
    material = freeze_container_recipe(task, "prefill", **args, transfer_native_sha256="a" * 64)
    assert material["frozen"]["transfer_native_sha256"] == "a" * 64
    assert "PYTHONPYCACHEPREFIX" in material["environment"]["engine"]
    assert material["environment"]["engine"]["MC_TCP_PROTO"] == "2"
    legacy = freeze_container_recipe(task, "prefill", **args, transfer_native_sha256="a" * 64, transfer_fixture_protocol=1)
    assert legacy["sha256"] != material["sha256"] and legacy["environment"]["engine"]["MC_TCP_PROTO"] == "1"
    with pytest.raises(ValueError):
        freeze_container_recipe(task, "prefill", **args, transfer_fixture_protocol=2)
    assert "PILOT_NATIVE_TRANSFER_SHA256" not in material["environment"]["router"]
    with pytest.raises(ValueError):
        freeze_container_recipe(task, "prefill", **args, transfer_native_sha256="z" * 64)
    with pytest.raises(ValueError):
        freeze_container_recipe(task, "prefill", **args, baseline_role="prefill", transfer_native_sha256="a" * 64)


def test_offline_transport_diagnostic_cannot_start_a_model_or_reuse_an_unreviewed_relay(rehearsal, tmp_path, monkeypatch):
    import hashlib

    from pilot_infra import pd_relay

    task, args = rehearsal
    source = hashlib.sha256(Path(pd_relay.__file__).read_text(encoding="utf-8").encode()).hexdigest()
    flags = {"transfer_native_sha256":"a" * 64, "state_batch_worker_sha256":"b" * 64,
             "relay_window_frames":1, "relay_source_sha256":source}
    reviewed = freeze_container_recipe(task, "prefill", **args, **flags)
    assert reviewed["commands"] == {"state_batch":["/usr/bin/python3", "-B", "/code/transport_load_worker.py"]}
    assert reviewed["sha256"] != freeze_container_recipe(task, "prefill", **args, **{**flags, "relay_window_frames":8})["sha256"]
    for changed in ({"relay_source_sha256":"9" * 64}, {"relay_window_frames":True}, {"relay_window_frames":17},
                    {"relay_window_frames":None}, {"relay_source_sha256":None}, {"state_batch_worker_sha256":"x" * 64},
                    {"transfer_native_sha256":None}, {"workload_requests":1}, {"baseline_role":"prefill"}):
        with pytest.raises(ValueError):
            freeze_container_recipe(task, "prefill", **args, **{**flags, **changed})
    monkeypatch.setattr(pd_container, "_task_directory", lambda: tmp_path)
    worker = pd_container.ContainerSGLang(reviewed["frozen"], reviewed["sha256"], event=lambda *_args, **_kw: None)
    try:
        for command in ("start_router", "start_engine", "probe", "workload"):
            with pytest.raises(ValueError, match="transport diagnostic"):
                worker.handle({"type":command})
        with pytest.raises(ValueError, match="transport diagnostic"):
            worker.recipe.argv("engine")
        assert not worker.children
    finally:
        worker.close()


@pytest.mark.parametrize("interfaces,isolated", [([(1,"lo")],True), ([(1,"lo"),(7,"eth0")],False), ([],False)])
def test_only_registered_network_interfaces_determine_task_isolation(monkeypatch, interfaces, isolated):
    monkeypatch.setattr(pd_container.sys, "platform", "linux")
    monkeypatch.setattr(pd_container.os, "geteuid", lambda: 65534, raising=False)
    monkeypatch.setattr(pd_container.socket, "if_nameindex", lambda: interfaces)
    monkeypatch.setattr(Path, "iterdir", lambda _: iter([Path("/sys/class/net/lo"), Path("/sys/class/net/bonding_masters")]))
    monkeypatch.setattr(Path, "is_file", lambda path: path.as_posix() == "/.dockerenv")
    monkeypatch.setattr(Path, "is_dir", lambda path: path.as_posix() == "/task")
    monkeypatch.setattr(Path, "resolve", lambda path: path)
    monkeypatch.setattr(Path, "read_text", lambda _: "42 31 8:4 /task /task rw - ext4 /disk rw")
    if isolated:
        assert pd_container._task_directory().as_posix() == "/task"
    else:
        with pytest.raises(RuntimeError, match="network-isolated"):
            pd_container._task_directory()


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def rehearsal():
    raw = plan()
    ports = set()
    while len(ports) < 4:
        ports.add(port())
    prefill, bootstrap, router, decode = sorted(ports)
    raw.update(pd_transport="ssh_tcp", served_model_name="cpu-alias", context_length=1024)
    raw["nodes"][0].update(rdma_device=None, ports={"api": prefill, "bootstrap": bootstrap, "router": router})
    raw["nodes"][1].update(rdma_device=None, ports={"api": decode})
    task = {"id": "1" * 32, "plan": raw, "plan_digest": digest(raw)}
    args = {"run_id": "b" * 32, "probe_id": "c" * 32, "deadline": int(time.time()) + 30,
            "memory_fraction": .72, "attention_backend": "fa3", "chunked_prefill_size": -1,
            "disable_cuda_graph": True, "trust_remote_code": True, "mini_lb": True,
            "request_timeout": 20, "startup_timeout": 15}
    return task, args


def saved_pair(rehearsal, tmp_path, fault=None):
    from pilot_infra.distributed_contracts import DistributedPlan

    task, args = rehearsal
    plan_data = DistributedPlan.model_validate(task["plan"]).model_dump()
    task = {**task, "plan": plan_data, "plan_digest": digest(plan_data)}
    service = DistributedService(setup(tmp_path))
    run = args["run_id"]
    settings = dict(transfer_native_sha256="d"*64, transfer_source_sha256="e"*64,
                    transfer_batch_blocks=2, transfer_fixture_protocol=2)
    materials, bindings, workspaces, proofs = {}, {}, {}, {}
    for i, node in enumerate(task["plan"]["nodes"]):
        role, server = node["role"], node["server_id"]
        material = freeze_container_recipe(task, role, **args, **settings)
        materials[role] = material
        bindings[server] = {"container_id": str(i)*64, "image_id": "sha256:"+"f"*64, "recipe_sha256": material["sha256"],
                            "boot_id": "00000000-0000-0000-0000-000000000000", "server_revision":1, "policy_revision":1}
        workspaces[server] = {"owner_namespace": "0"*64 if fault == "different_owner" else digest(str(service.root))}
        proofs[server] = {"binding":bindings[server], "node_identity":str(i)*64, "workspace":workspaces[server]}
    saved = {"task_id":task["id"], "plan_digest":task["plan_digest"], "run_id":run, "deadline":args["deadline"], "execution_mode":"disaggregated_pair",
             "container_cleanup_confirmed":fault != "running", "binding_digest":digest(bindings), "workspace_digest":digest(workspaces)}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_tasks VALUES(?,?,?)", (task["id"],task["id"],json.dumps(task)))
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (run,task["id"],json.dumps(saved)))
        db.execute("INSERT INTO pd_rehearsal_bindings VALUES(?,?)", (run,json.dumps(proofs)))
    return service, task, args, settings, materials


@pytest.mark.parametrize("fault", ["none", "changed_source", "changed_command", "running", "different_owner"])
def test_original_pair_material_is_bound_to_settled_owner_and_both_recipes(rehearsal, tmp_path, fault):
    from pilot_infra.pd_transfer_material import attach_transfer_material, read_transfer_material

    service, task, args, settings, materials = saved_pair(rehearsal, tmp_path, fault)
    run = args["run_id"]
    if fault == "changed_source":
        materials["decode"]["frozen"]["transfer_source_sha256"] = "9"*64
    if fault == "changed_command":
        materials["prefill"]["commands"]["engine"].append("--unreviewed")
    if fault != "none":
        with pytest.raises(ValueError):
            attach_transfer_material(service, task["id"], materials)
        with service.store.db() as db:
            assert read_transfer_material(db, task["id"], run) is None
        return
    original = attach_transfer_material(service, task["id"], materials)
    assert original["settings"] == settings and set(original["role_recipe_sha256"]) == {"prefill","decode"}
    assert attach_transfer_material(service, task["id"], materials) == original
    with service.store.db() as db:
        db.execute("UPDATE pd_transfer_materials SET raw='{}' WHERE id=?", (run,))
        with pytest.raises(ValueError, match="integrity"):
            read_transfer_material(db, task["id"], run)


@pytest.mark.parametrize("status", [200, 500])
def test_pair_preview_reproduces_both_original_roles_without_replaying_authority(rehearsal, tmp_path, status):
    from pilot_infra.pd_pair_retest import paired_settings
    from pilot_infra.pd_transfer_material import attach_transfer_material

    service, task, args, _, materials = saved_pair(rehearsal, tmp_path)
    task_id, run, probe = task["id"], args["run_id"], args["probe_id"]
    terminal = {"stage": "generation_observed" if status == 200 else "generation_failed",
                "http_status": status, "probe_id": probe, "response_sha256": "a"*64}
    trial = {"run_id": run, "plan_digest": task["plan_digest"], "probe_id": probe, "http_status": status,
             "cleanup_confirmed": True, "generation_observed": status == 200,
             "stage": "request_kv_observed" if status == 200 else "extra_state_transfer_incomplete",
             "owner_request": {"dispatch_basis": "owner_response", "response_sha256": terminal["response_sha256"]}}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_trials VALUES(?,?,?)", (run, task_id, json.dumps(trial)))
        db.execute("INSERT INTO pd_trial_inputs VALUES(?,?)", (run,"b"*64))
        db.execute("UPDATE pd_rehearsal_runs SET receipt=json_set(receipt,'$.stages',json(?)) WHERE id=?",
                   (json.dumps([terminal]),run))
    with pytest.raises(ValueError, match="Attach the original"):
        paired_settings(service, task_id, run, 150)
    attach_transfer_material(service, task_id, materials)
    with pytest.raises(ValueError, match="lifetime"):
        paired_settings(service, task_id, run, 14401)
    result = paired_settings(service, task_id, run, 150)
    assert result["source_result"]["http_status"] == status and result["source_result"]["stage"] == trial["stage"]
    assert result["source_result"]["response_sha256"] == terminal["response_sha256"]
    payload = {"task_id": task_id, "run_id": run, "duration_seconds": 150}
    with pytest.raises(ValueError, match="Owner"):
        service.infra.dispatch("infra-distributed-paired-settings", "", "infra-lead", payload)
    for invalid in ({**payload, "duration_seconds": True}, {**payload, "start": True}):
        with pytest.raises(ValueError):
            service.infra.dispatch("infra-distributed-paired-settings", "", "owner", invalid)
    public = service.infra.dispatch("infra-distributed-paired-settings", "", "owner", payload)
    assert public["source_result"] == result["source_result"] and public["source_run_id"] == run
    assert public["settings"]["run_id"] != result["settings"]["run_id"] and public["execution_started"] is False
    assert result["requires_current_admission"] and not result["execution_started"]
    settings = result["settings"]
    assert len({run, probe, settings["run_id"], settings["probe_id"]}) == 4
    for role in materials:
        current = freeze_container_recipe(task, role, **settings)
        assert current["sha256"] == result["preview_recipe_sha256"][role]
        assert current["frozen"] == {**materials[role]["frozen"], **{k:settings[k] for k in ("run_id","probe_id","deadline")}}
    with service.store.db() as db:
        assert db.execute("SELECT count(*) FROM pd_rehearsal_runs").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM locks").fetchone()[0] == 0
        db.execute("UPDATE pd_rehearsal_runs SET receipt=json_set(receipt,'$.model_role_recipes.decode.pid_limit',512)")
    with pytest.raises(ValueError, match="differs from the executed"):
        paired_settings(service, task_id, run, 150)


def test_stage_timing_archive_binds_verified_samples_to_the_owner_pair(rehearsal, tmp_path):
    from pilot_infra.pd_workload import attach_recorded, details, store_channel_batches
    from pilot_infra.pd_workload_timing import attach_timing
    from tests.test_pd_workload import batch

    service, task, args, _, _ = saved_pair(rehearsal, tmp_path)
    task_id, run = task["id"], args["run_id"]
    scope = {"settings": {"loader_threads": 0}, "environment_sha256": "a" * 64, "plan_digest": task["plan_digest"]}
    with service.store.db() as db:
        db.execute("UPDATE pd_rehearsal_runs SET receipt=json_set(receipt,'$.workload_scope',json(?),'$.stages',json(?))",
                   (json.dumps(scope), json.dumps([{"stage":"generation_observed"}])))
        db.execute("INSERT INTO pd_trials VALUES(?,?,?)", (run, task_id, json.dumps(
            {"runtime_manifests": {"prefill": "a"*64, "decode": "b"*64}})))
    batches = {}
    alias = task["plan"]["served_model_name"]
    for phase in ("warmup", "measured"):
        data = batch(task)
        for sample in data["samples"]:
            sample["response_model"] = alias
        batches[phase] = {k: data[k] for k in ("samples", "elapsed_ms", "concurrency")}
    event = {"run_id": run, "challenge": "a"*32, "recipe_sha256": "f"*64, "batches": batches}
    store_channel_batches(service, task_id, run, event, challenge=event["challenge"], recipe=event["recipe_sha256"],
                          alias=alias, requests=2, concurrency=1)
    observation = attach_recorded(service, task_id, run)["observation_id"]
    # An empty window records missing coverage without inventing timing or changing the original workload.
    payload = {"observation_id": observation, "logs": {"prefill": [], "decode": []}}
    timing = attach_timing(service, task_id, payload)
    assert timing["complete_requests"] == 0 and timing["total_requests"] == 2
    assert attach_timing(service, task_id, payload) == timing
    assert details(service, {"task_id": task_id, "observation_id": observation})["transfer_timing"] == timing
    with pytest.raises(ValueError):
        attach_timing(service, "f"*32, payload)
    with service.store.db() as db:
        db.execute("UPDATE pd_workload_timings SET report=json_set(report,'$.complete_requests',2)")
    with pytest.raises(ValueError, match="integrity"):
        details(service, {"task_id": task_id, "observation_id": observation})


def test_owner_freezes_reviewable_commands_for_current_role_without_starting_nodes(rehearsal, tmp_path, capsys):
    task, args = rehearsal
    service = DistributedService(setup(tmp_path))
    task = service.create(task["plan"])
    source = tmp_path / "launch.json"
    source.write_text(json.dumps(args))
    main(["--root", str(tmp_path), "distributed", "rehearsal-material", "--task-id", task["id"], "--file", str(source)])
    output = json.loads(capsys.readouterr().out)
    for role in ("prefill", "decode"):
        row = output[role]
        assert row == freeze_container_recipe(task, role, **args)
        assert row["frozen"]["plan_digest"] == task["plan_digest"] and row["frozen"]["run_id"] == args["run_id"]
        assert row["commands"]["engine"][2:4] == ["-m", "sglang.launch_server"]
        assert row["commands"]["engine"].count("cpu-alias") == 1 and "--trust-remote-code" in row["commands"]["engine"]
        assert set(row["commands"]) == ({"engine", "router"} if role == "prefill" else {"engine"})
    assert output["prefill"]["sha256"] != output["decode"]["sha256"]
    assert service.get(task["id"])["status"] == "draft"
    with pytest.raises(ValueError, match="intact"):
        freeze_container_recipe({**task, "plan_digest": "d" * 64}, "prefill", **args)


@pytest.mark.parametrize("field,bad", [("model", "bad/alias"), ("disable_cuda_graph", 1), ("prefill_port", True),
                                       ("request_timeout", 701), ("attention_backend", "--custom"), ("tp_size", 16)])
def test_unreviewed_or_invalid_container_material_never_launches(rehearsal, field, bad):
    task, args = rehearsal
    material = freeze_container_recipe(task, "prefill", **args)
    with pytest.raises(ValueError):
        pd_container.ContainerSGLang({**material["frozen"], field: bad}, material["sha256"], event=print)
    with pytest.raises(ValueError, match="differs"):
        pd_container.ContainerSGLang({**material["frozen"], "model": "other"}, material["sha256"], event=print)


def test_loader_thread_budget_is_frozen_and_old_recipe_is_unchanged(rehearsal):
    import hashlib

    task, args = rehearsal
    legacy = freeze_container_recipe(task, "prefill", **args)
    assert "loader_threads" not in legacy["frozen"] and "--model-loader-extra-config" not in legacy["commands"]["engine"]
    raw = {"schema": 1, "recipe": legacy["frozen"], "commands": legacy["commands"], "environment": legacy["environment"]}
    assert hashlib.sha256(json.dumps(raw, sort_keys=True, separators=(",", ":")).encode()).hexdigest() == legacy["sha256"]
    for threads, expected in [(0, {"enable_multithread_load": False}), (2, {"enable_multithread_load": True, "num_threads": 2})]:
        material = freeze_container_recipe(task, "prefill", **args, loader_threads=threads)
        command = material["commands"]["engine"]
        assert json.loads(command[command.index("--model-loader-extra-config") + 1]) == expected
        assert material["sha256"] != legacy["sha256"] and material["frozen"]["loader_threads"] == threads
        assert "--model-loader-extra-config" not in material["commands"]["router"]
    for invalid in (-1, 9, True, "2"):
        with pytest.raises(ValueError):
            freeze_container_recipe(task, "decode", **args, loader_threads=invalid)
    capped = freeze_container_recipe(task, "prefill", **args, pid_limit=3072)
    assert capped["frozen"]["pid_limit"] == 3072 and capped["sha256"] != legacy["sha256"]
    assert capped["commands"] == legacy["commands"]
    for invalid in (True, 0, 65537):
        with pytest.raises(ValueError):
            freeze_container_recipe(task, "prefill", **args, pid_limit=invalid)
    tuning = freeze_container_recipe(task, "prefill", **args, gemv_autotune_max_tokens=2)
    assert tuning["commands"] == legacy["commands"]
    assert tuning["environment"]["engine"]["SGLANG_MUSA_GEMV_AUTOTUNE_MAX_TOKENS"] == "2"
    assert tuning["environment"]["router"] == legacy["environment"]["router"]
    assert tuning["sha256"] != legacy["sha256"]
    for invalid in (0, True, "2", 33):
        with pytest.raises(ValueError):
            freeze_container_recipe(task, "prefill", **args, gemv_autotune_max_tokens=invalid)


@pytest.mark.parametrize("role", ["prefill", "decode"])
def test_cli_freezes_only_the_selected_single_node_with_a_direct_api(rehearsal, role, tmp_path, capsys):
    template, args = rehearsal
    task = DistributedService(setup(tmp_path)).create(template["plan"])
    source = tmp_path / "baseline.json"
    args.update(baseline_role=role, loader_threads=0, pid_limit=3072)
    source.write_text(json.dumps(args))
    main(["--root", str(tmp_path), "distributed", "rehearsal-material", "--task-id", task["id"], "--file", str(source)])
    result = json.loads(capsys.readouterr().out)
    assert set(result) == {role}
    reviewed = result[role]
    recipe = pd_container.ContainerRecipe(**reviewed["frozen"])
    port = next(n["ports"]["api"] for n in task["plan"]["nodes"] if n["role"] == role)
    command = reviewed["commands"]["engine"]
    assert set(reviewed["commands"]) == {"engine"} and recipe.host == "127.0.0.1"
    assert recipe.probe_port == int(command[command.index("--port") + 1]) == port
    assert not any(s.startswith("--disaggregation") for s in command)
    assert "MC_FORCE_TCP" not in reviewed["environment"]["engine"]
    assert recipe.sha256 == reviewed["sha256"]
    with pytest.raises(ValueError):
        recipe.argv("router")
    with pytest.raises(ValueError):
        freeze_container_recipe(task, "decode" if role == "prefill" else "prefill", **args)


def test_transfer_batch_candidate_binds_final_file_and_engine_environment(rehearsal, tmp_path):
    import hashlib

    task, args = rehearsal
    code = tmp_path / "code"
    source = code / "sglang/srt/disaggregation/mooncake/conn.py"
    source.parent.mkdir(parents=True)
    (code / "sglang/__init__.py").write_bytes(b"")
    source.write_bytes(b"# reviewed transport\n")
    sha = hashlib.sha256(source.read_bytes()).hexdigest()
    for role in ("prefill", "decode"):
        material = freeze_container_recipe(task, role, **args, transfer_batch_blocks=12, transfer_source_sha256=sha)
        env = {**material["environment"]["engine"], "PYTHONPATH": str(code)}
        assert env["PILOT_PD_TRANSFER_BATCH_BLOCKS"] == "12"
        pd_container.verify_transfer_candidate(sha, code, env)
        with pytest.raises(ValueError):
            pd_container.verify_transfer_candidate("0" * 64, code, env)
        with pytest.raises(ValueError):
            pd_container.verify_transfer_candidate(sha, code, {**env, "PYTHONPATH": str(tmp_path)})
    for invalid in ({"transfer_batch_blocks": True, "transfer_source_sha256": sha}, {"transfer_batch_blocks": 12},
                    {"transfer_batch_blocks": 12, "transfer_source_sha256": sha, "baseline_role": "prefill"}):
        with pytest.raises(ValueError):
            freeze_container_recipe(task, "prefill", **args, **invalid)


def test_single_node_control_channel_binds_each_mutation_and_closes_on_disconnect(rehearsal, tmp_path, monkeypatch):
    import io
    from contextlib import nullcontext

    task, args = rehearsal
    material = freeze_container_recipe(task, "decode", **args, baseline_role="decode")
    monkeypatch.setattr(pd_container, "_task_directory", lambda: tmp_path)
    monkeypatch.setattr(pd_container, "_pid_namespace", lambda: 104)
    original = pd_container.ContainerSGLang.close
    closed = []

    def close(runtime):
        original(runtime)
        closed.append(runtime.closed.is_set())

    monkeypatch.setattr(pd_container.ContainerSGLang, "close", close)
    frame = json.dumps({"type": "rehearsal_identify", "challenge": "a" * 32}).encode() + b"\n"
    for tail in (b"", b'{"type":"start_engine"}\n'):
        stream = io.StringIO()
        with pytest.raises(ValueError, match="Unbound") if tail else nullcontext():
            pd_container.serve_baseline(material["frozen"], material["sha256"],
                                        incoming=io.BytesIO(frame + tail), outgoing=stream)
        rows = [json.loads(line) for line in stream.getvalue().splitlines()]
        assert rows[0]["name"] == "ready" and rows[1]["recipe_sha256"] == material["sha256"]
        assert len(rows) == (3 if tail else 2)
    assert closed == [True, True]


def pool_line(label="", slots=6):
    return (f"[2026-12-08 10:01:02.003{label}] Mamba Cache is allocated. max_mamba_cache_size: {slots}, "
            "conv_state size: 0.00GB, ssm_state size: 0.15GB\n").encode()


def read_pool_log(path, data, ranks):
    with path.open("xb") as writer, pd_container._pin_engine_log(writer) as reader:
        writer.write(data)
        writer.flush()
        return pd_container._state_pool_at_ready(reader, ranks)


def test_state_pool_log_preserves_printed_tp_labels_and_rounded_amounts(tmp_path):
    data = b"private fixture\n" + pool_line(" DP0 TP1", 100) + pool_line(" DP0 TP0", 16)
    extra = b" intermediate_ssm_state_cache size: 0.22GB intermediate_conv_window_cache size: 0.04GB"
    data = data.replace(b"0.15GB\n", b"0.15GB" + extra + b"\n")
    observed = read_pool_log(tmp_path / "engine.log", data, 2)
    rows = [{"tp_label": rank, "slots": slots, "conv_gb_x100": 0, "ssm_gb_x100": 15,
             "intermediate_ssm_gb_x100": 22, "intermediate_conv_window_gb_x100": 4}
            for rank, slots in ((0, 16), (1, 100))]
    assert observed == {"schema": 1, "source": "sglang_mamba_allocation_log",
                        "log_bytes": len(data), "log_sha256": hashlib.sha256(data).hexdigest(), "rows": rows}
    assert pd_container.checked_state_pool_log({**observed, "rows": list(reversed(rows))}, 2) is None
    assert pd_container.checked_state_pool_log({**observed, "rows": [{**rows[0], "extra": "private"}, rows[1]]}, 2) is None
    assert pd_container.checked_state_pool_log({**observed, "rows": [rows[0], {**rows[1], "tp_label": True}]}, 2) is None
    assert pd_container.checked_state_pool_log({**observed, "log_bytes": True}, 2) is None


@pytest.mark.parametrize("data,ranks", [
    (pool_line(), 2), (pool_line(" TP0"), 2), (pool_line(" TP0") * 2, 2),
    (pool_line(" DP1 TP0") + pool_line(" DP0 TP1"), 2), (pool_line(" TP0") + pool_line(" DP0 TP1"), 2),
    (pool_line(" TP2"), 1), (pool_line(" TP0") + pool_line("", 100), 1), (pool_line(slots=0), 1),
    (pool_line().rstrip(b"\n"), 1), (pool_line().replace(b"0.15GB", b"-0.15GB"), 1),
    (b"x" * 8193 + b"\n" + pool_line(), 1), (pool_line() + b"x" * (1024 * 1024) + b"\n", 1),
    (pool_line(" TP0").rstrip() + b" intermediate_ssm_state_cache size: 0.22GB\n", 1),
], ids=["unlabelled-tp", "missing-rank", "duplicate-rank", "other-dp", "mixed-dp-prefix", "foreign-tp",
        "multiple-pools", "zero-slots", "incomplete-line", "unknown-number", "long-line", "log-budget", "partial-extra"])
def test_state_pool_log_omits_partial_and_ambiguous_observations(tmp_path, data, ranks):
    assert read_pool_log(tmp_path / "engine.log", data, ranks) is None


def test_state_pool_log_rechecks_the_original_file_identity(tmp_path, monkeypatch):
    path = tmp_path / "engine.log"
    other = tmp_path / "other.log"
    data = pool_line()
    other.write_bytes(data)
    with path.open("xb") as writer, pd_container._pin_engine_log(writer) as reader:
        writer.write(data)
        writer.flush()
        stat = other.stat()
        with monkeypatch.context() as guard:
            guard.setattr(pd_container.os, "stat", lambda *_args, **_kwargs: stat)
            assert pd_container._state_pool_at_ready(reader, 1) is None


def test_baseline_engine_ready_binds_its_pool_observation_to_the_run(rehearsal, tmp_path, monkeypatch):
    task, args = rehearsal
    material = freeze_container_recipe(task, "decode", **args, baseline_role="decode")
    pkg = tmp_path / "sglang"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("")
    (pkg / "launch_server.py").write_text(
        "import sys\nfrom http.server import BaseHTTPRequestHandler, HTTPServer\n"
        "class Handler(BaseHTTPRequestHandler):\n"
        "    def do_GET(self):\n"
        "        self.send_response(200)\n        self.end_headers()\n"
        "        self.wfile.write(" + repr(json.dumps({"data": [{"id": material["frozen"]["model"]}]}).encode()) + ")\n"
        "print(" + repr(pool_line().decode().rstrip()) + ", flush=True)\n"
        "HTTPServer(('127.0.0.1', int(sys.argv[sys.argv.index('--port')+1])), Handler).serve_forever()\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    monkeypatch.setattr(pd_container, "_task_directory", lambda: tmp_path)
    if os.name == "nt":
        monkeypatch.setattr(pd_container, "_exit_status", lambda process: process.poll())
        monkeypatch.setattr(pd_container, "_kill_group", lambda process: process.kill())
    ready = threading.Event()
    receipt = {}

    def receive(name, **facts):
        if name == "engine_ready":
            receipt.update(facts)
            ready.set()

    worker = pd_container.ContainerSGLang(material["frozen"], material["sha256"], event=receive)
    try:
        worker.handle({"type": "start_engine"})
        assert ready.wait(12)
        assert receipt["run_id"] == args["run_id"] and receipt["recipe_sha256"] == material["sha256"]
        assert receipt["state_pool_log"]["rows"] == [{"tp_label": None, "slots": 6, "conv_gb_x100": 0, "ssm_gb_x100": 15}]
        raw = (tmp_path / "engine.log").read_bytes()
        assert receipt["state_pool_log"]["log_sha256"] == hashlib.sha256(raw[:receipt["state_pool_log"]["log_bytes"]]).hexdigest()
    finally:
        worker.close()


def test_frozen_workload_rejects_unverified_generation_and_changed_sampler(rehearsal, tmp_path, monkeypatch):
    task, args = rehearsal
    material = freeze_container_recipe(task, "prefill", **args, workload_requests=2)
    assert freeze_container_recipe(task, "prefill", **args, workload_requests=2,
                                   expected_sampler_sha256=material["frozen"]["sampler_sha256"]) == material
    with pytest.raises(ValueError, match="requested retest material"):
        freeze_container_recipe(task, "prefill", **args, workload_requests=2, expected_sampler_sha256="f" * 64)
    sampler = tmp_path / "pd_workload_probe.py"
    sampler.write_text("raise AssertionError('changed sampler was executed')")
    monkeypatch.setattr(pd_container, "__file__", str(tmp_path / "pd_container.py"))
    monkeypatch.setattr(pd_container, "_task_directory", lambda: tmp_path)
    events = []
    router = pd_container.ContainerSGLang(material["frozen"], material["sha256"],
                                         event=lambda name, **facts: events.append((name, facts)))
    try:
        frame = {"type":"workload", "challenge":"e"*32, "recipe_sha256":material["sha256"]}
        with pytest.raises(ValueError):
            router.handle(frame)
        router.generated = True
        monkeypatch.setattr(router, "_thread", lambda fn, *a: fn(*a))
        router.handle(frame)
        name, facts = events[-1]
        assert name == "workload_finished" and facts["error_type"] == "ValueError" and "batches" not in facts
        assert facts["challenge"] == frame["challenge"] and facts["run_id"] == args["run_id"]
        with pytest.raises(ValueError):
            router.handle(frame)
    finally:
        router.close()


ENGINE = '''
import json,sys
from http.server import BaseHTTPRequestHandler, HTTPServer
def arg(name):return sys.argv[sys.argv.index(name)+1]
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200);self.end_headers()
        if self.path == '/v1/models': self.wfile.write(json.dumps({'data':[{'id':arg('--served-model-name')}]}).encode())
    def do_POST(self):
        body=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        self.send_response(200);self.end_headers()
        match=body['user']==self.headers['X-Request-ID'] and body['model']==arg('--served-model-name')
        self.wfile.write(json.dumps({'ok':match,'role':arg('--disaggregation-mode')}).encode())
HTTPServer((arg('--host'),int(arg('--port'))),Handler).serve_forever()
'''
ROUTER = '''
import http.client,json,sys
from http.server import BaseHTTPRequestHandler,HTTPServer
from urllib.parse import urlsplit
def arg(name):return sys.argv[sys.argv.index(name)+1]
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200 if self.path=='/health' else 404);self.end_headers()
    def do_POST(self):
        assert self.path == '/v1/chat/completions'
        body=self.rfile.read(int(self.headers['Content-Length']))
        for role in ('prefill','decode'):
            url=urlsplit(arg('--'+role));conn=http.client.HTTPConnection(url.hostname,url.port,timeout=2)
            conn.request('POST','/fixture',body,{'Content-Type':'application/json','X-Request-ID':self.headers['X-Request-ID']})
            response=json.loads(conn.getresponse().read()); conn.close()
            assert response=={'ok':True,'role':role}
        self.send_response(200);self.end_headers()
        self.wfile.write(json.dumps({'model':json.loads(body)['model'],'choices':[{'message':{'content':'OK'}}]}).encode())
HTTPServer((arg('--host'),int(arg('--port'))),Handler).serve_forever()
'''


def test_one_request_crosses_the_router_and_both_role_processes_then_releases_them(rehearsal, tmp_path, monkeypatch):
    task, args = rehearsal
    for package, module, code in [("sglang", "launch_server", ENGINE), ("sglang_router", "launch_router", ROUTER)]:
        path = tmp_path / package
        path.mkdir()
        (path / "__init__.py").write_text("")
        (path / (module + ".py")).write_text(code, encoding="utf-8")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    if os.name == "nt":
        monkeypatch.setattr(pd_container, "_exit_status", lambda process: process.poll())
        monkeypatch.setattr(pd_container, "_kill_group", lambda process: process.kill())
        monkeypatch.setattr(pd_container, "_pid_namespace", lambda: 104)
    controllers, events = {}, deque()
    condition = threading.Condition()
    def record(role, name, info):
        with condition:
            events.append((role, name, info))
            condition.notify_all()
    class Relay:
        def send(self, node, frame):
            controllers[node].handle(frame)
        def wait_for(self, expected, timeout):
            found = {}
            until = time.monotonic() + timeout
            with condition:
                while found.keys() != expected:
                    for event in list(events):
                        role, name, info = event
                        if name.endswith("_exited"):
                            pytest.fail(f"Fixture process exited: {role} {name}")
                        if (role, name) in expected:
                            events.remove(event)
                            found[role, name] = info
                    if found.keys() != expected:
                        assert condition.wait(until - time.monotonic()), "Timed out waiting for the fixture"
            return found
    processes = []
    try:
        for role in ("prefill", "decode"):
            folder = tmp_path / role
            folder.mkdir()
            monkeypatch.setattr(pd_container, "_task_directory", lambda path=folder: path)
            material = freeze_container_recipe(task, role, **args)
            controllers[role] = pd_container.ContainerSGLang(material["frozen"], material["sha256"],
                event=lambda name, role_name=role, **info: record(role_name, name, info))
            controllers[role].handle({"type":"rehearsal_identify", "challenge":"7" * 32})
            info = events.pop()[2]
            assert info["recipe_sha256"] == material["sha256"] and info["pid_namespace"] > 0
            with pytest.raises(ValueError):
                controllers[role].handle({"type": "start_engine", "argv": ["arbitrary"]})
        with pytest.raises(ValueError):
            controllers["decode"].handle({"type": "start_router"})
        def inspections(node):
            return {"owned_gpu_ids": [0 if node == "prefill" else 1], "processes": 1}
        result = exercise(Relay(), {"prefill":"prefill", "decode":"decode"}, {"prefill":[0], "decode":[1]},
                          probe_id=args["probe_id"], served_model_name=task["plan"]["served_model_name"],
                          deadline=args["deadline"], inspect_devices=inspections, checkpoint=lambda _: None)
        assert result["stage"] == "generation_observed" and result["probe"]["output"] == "OK"
        with pytest.raises(ValueError):
            controllers["prefill"].handle({"type": "probe", "probe_id": args["probe_id"]})
        with pytest.raises(ValueError):
            controllers["prefill"].handle({"type": "probe", "probe_id": "9" * 32})
        assert "POST /v1/chat/completions" in (tmp_path / "prefill/router.log").read_text()
        for role, controller in controllers.items():
            assert "POST /fixture" in (tmp_path / role / "engine.log").read_text()
            processes.extend(controller.children.values())
    finally:
        for controller in controllers.values():
            controller.close()
    assert len(processes) == 3 and all(process.poll() is not None for process in processes)
