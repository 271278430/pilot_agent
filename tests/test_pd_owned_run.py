"""Contract checks for pre-provisioned, trial-only container driving and resource settlement."""

import hashlib
import json
import time
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import pd_sandbox
from pilot_infra.distributed_contracts import DistributedPlan
from pilot_infra.distributed_service import DistributedService
from pilot_infra.pd_cpu_affinity import cpu_ids, engine_cpu_policy, rank_cpu_plan
from pilot_infra.pd_owned_run import (
    _remote_program,
    _removal_program,
    cleanup_prepared,
    created_admission_source,
    drive_prepared,
    prepared_admission_scope,
    settle_prepared,
)
from pilot_infra.pd_rehearsal import freeze_container_recipe
from pilot_infra.pd_sandbox import check_mount_layout, sandbox_layout
from pilot_infra.store import InfraStore, digest
from tests.test_distributed_planning import plan


def boot(i):
    return "01234567-1234-1234-1234-" + str(i).zfill(12)


def check_calibration_archive(tmp_path, monkeypatch, binding, task_id, run_id, node_identity):
    from tests.test_deployment_advice import configure_hybrid
    from tests.test_pd_runtime_recipe import make_plan_catalog

    service, servers, observations, models, images = make_plan_catalog(tmp_path, monkeypatch)
    server, image = servers["node-0"], images[0]
    server["connection"]["transport"] = "ssh"
    server["last_node_check"]["node_identity"] = node_identity
    executor = service.assets.executor("node-0")
    executor["node_identity"] = node_identity
    executor["probe"]["boot_id"] = binding["boot_id"]
    monkeypatch.setattr("pilot_infra.asset_service.AssetService.executor", lambda self, key: service.assets.executor(key))
    observations["node-0"]["digest"] = "b" * 64
    image["digest"] = binding["image_id"]
    configure_hybrid(models[0], image)
    assets = service.assets.rows("fleet_assets") + [{"asset_id": "image-0", "server_id": "node-0", "kind": "image",
        "status": "ready", "source": {"kind": "existing", "location": image["digest"]}}]
    service.assets.rows = lambda _: assets
    args = {"model_asset": "model-0", "server_ids": ["node-0"], "context_length": 512, "concurrency": 2}

    def history(**changes):
        advice = service.readiness({**args, **changes})["deployment_advice"]
        assert advice["preferred"] is None and advice["calibration"]["ready_for_execution"] is False
        return advice["calibration"]["targets"][0].get("state_pool_observation")

    observed = history()
    assert observed["source_task_id"] == task_id and observed["run_id"] == run_id
    assert observed["recipe_sha256"] == binding["recipe_sha256"] and observed["state_pool_log"]["rows"][0]["slots"] == 6
    assert observed["mem_fraction_static"] == 0.72 and observed["max_running_requests"] >= 2
    assert history(context_length=1024) is None and history(concurrency=1) is None
    executor["probe"]["boot_id"] = boot(8)
    assert history() is None
    executor["probe"]["boot_id"] = binding["boot_id"]
    image["digest"] = "sha256:" + "8" * 64
    assert history() is None
    image["digest"] = binding["image_id"]
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=json_set(data,'$.session_id','other-session') WHERE id=?", (task_id,))
    assert history() is None
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=json_remove(data,'$.session_id') WHERE id=?", (task_id,))
        data = json.loads(db.execute("SELECT receipt FROM pd_rehearsal_runs WHERE id=?", (run_id,)).fetchone()[0])
        batches = db.execute("SELECT raw FROM pd_runner_batches WHERE id=?", (run_id,)).fetchone()[0]
        db.execute("UPDATE pd_runner_batches SET raw='invalid' WHERE id=?", (run_id,))
    assert history() is None
    with service.store.db() as db:
        db.execute("UPDATE pd_runner_batches SET raw=? WHERE id=?", (batches, run_id))
        db.execute("UPDATE pd_rehearsal_runs SET receipt='invalid' WHERE id=?", (run_id,))
    assert history() is None
    with service.store.db() as db:
        stage = next(s for s in data["stages"] if s["stage"] == "verify_devices")
        stage["state_pool_log"]["rows"][0]["slots"] += 1
        db.execute("UPDATE pd_rehearsal_runs SET receipt=? WHERE id=?", (json.dumps(data), run_id))
    assert history() is None


def test_direct_model_cannot_claim_without_its_independent_host_reader():
    with pytest.raises(ValueError, match="independent rank listener inspection"):
        drive_prepared(None, "1"*32, settings={"data_path":"peer_ssh_stdio"}, bindings={}, relay=None,
                       peer_close=lambda *_: None)


def test_live_owner_source_update_cannot_change_its_node_inspection_or_recovery(monkeypatch):
    from pilot_infra import pd_owned_run, pd_workspace

    # An installed update or a developer edit may move definitions to different line numbers.
    # A running Owner must still be able to inspect and settle the containers it created.
    def changed_source(_):
        raise AssertionError("A live operation reread updated source from disk")

    monkeypatch.setattr(pd_owned_run, "node_source", changed_source)
    monkeypatch.setattr(pd_workspace, "node_source", changed_source)
    for build in (created_admission_source, _remote_program, _removal_program, pd_workspace.workspace_program):
        program = build()
        assert build() is program
        compile(program, "<frozen-node-worker>", "exec")


def test_node_program_finds_loaded_definition_after_line_shifts_and_refuses_changed_behavior(tmp_path):
    import importlib.util

    from pilot_infra.node_source import node_source

    path = tmp_path / "site_probe.py"
    baseline = "def probe(value=3):\n    return [n * 2 for n in range(value)]\n"
    path.write_text(baseline)
    spec = importlib.util.spec_from_file_location("fixture_site_probe", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    prefix = "def unrelated():\n    return None\n\n"
    path.write_text(prefix + baseline)
    source = node_source(module.probe)
    namespace = {}
    exec(source, namespace)
    assert namespace["probe"]() == module.probe() and "unrelated" not in source
    for updated in (baseline.replace("n * 2", "n + 123"), baseline.replace("value=3", "value=1234")):
        path.write_text(prefix + updated)
        with pytest.raises(ValueError, match="differs from the loaded Owner"):
            node_source(module.probe)


@pytest.mark.parametrize("fault", [None, "shadow_name", "duplicate_name", "duplicate_label", "wrong_node",
                                   "wrong_image", "missing_label", "option_in_command"])
def test_final_create_uses_reviewed_identity_after_staging_overlay(fault):
    run, server, image = "a" * 32, "peer", "sha256:" + "b" * 64
    expected = pd_sandbox.prepared_identity(run, server, image)
    name = "libasio.so" if fault == "shadow_name" else expected["name"]
    args = ["create", "--read-only", "--name", name, "--label", "pilot.musa.probe=" + run,
            "-l", "pilot.musa.node=" + ("other" if fault == "wrong_node" else server)]
    if fault == "duplicate_name":
        args.extend(["--name=" + name])
    if fault == "duplicate_label":
        args.extend(["--label=pilot.musa.node=" + server])
    if fault == "missing_label":
        args = args[:-2]
    if fault == "option_in_command":
        args = ["create", "another-image", *args[1:]]
    args.extend(["--entrypoint", "/usr/bin/timeout", (image if fault != "wrong_image" else "some:tag"),
                 "120", "python", "-c", "--name"])
    if fault:
        with pytest.raises(ValueError):
            pd_sandbox.verify_prepared_create(args, run, server, image)
    else:
        assert pd_sandbox.verify_prepared_create(args, run, server, image) == expected


@pytest.mark.parametrize("case", ["absent", "create_between_reads", "present", "multiple_names", "multiple_labels",
                                  "replacement", "wrong_name", "wrong_role", "wrong_run", "wrong_image", "wrong_id",
                                  "short_id", "daemon_unavailable"])
def test_prepared_create_readiness_observes_one_immutable_docker_id(case):
    run, server, image = "a" * 32, "server", "sha256:" + "b" * 64
    expected = pd_sandbox.prepared_identity(run, server, image)
    full_id, other = "c" * 64, "d" * 64
    row = {"Id": full_id, "Name": "/" + expected["name"], "Image": image, "Config": {"Labels": expected["labels"].copy()}}
    named = [] if case in {"absent", "create_between_reads"} else [full_id]
    tagged = [] if case == "absent" else [full_id]
    if case == "multiple_names":
        named.append(other)
    if case == "multiple_labels":
        tagged.append(other)
    if case == "replacement":
        tagged = [other]
    if case == "short_id":
        tagged = [full_id[:12]]
    if case in {"wrong_id", "wrong_name", "wrong_image"}:
        row[{"wrong_id": "Id", "wrong_name": "Name", "wrong_image": "Image"}[case]] = other
    if case in {"wrong_role", "wrong_run"}:
        row["Config"]["Labels"]["pilot.musa.node" if case == "wrong_role" else "pilot.musa.probe"] = "other"
    calls = []

    def docker(args, *, timeout):
        calls.append(args)
        assert timeout == 12
        if case == "daemon_unavailable":
            raise RuntimeError("Docker unavailable")
        if args[:1] == ["ps"]:
            return SimpleNamespace(stdout="\n".join(named if args[-1].startswith("name=") else tagged))
        assert args == ["inspect", full_id]
        return SimpleNamespace(stdout=json.dumps([row]))

    if case in {"absent", "create_between_reads", "present"}:
        assert pd_sandbox.observe_prepared_container(docker, run, server, image) == (None if case == "absent" else row)
        assert [a[-1] for a in calls[:2]] == ["name=^/" + expected["name"] + "$", "label=pilot.musa.probe=" + run]
        assert len(calls) == (2 if case == "absent" else 3)
    else:
        with pytest.raises(RuntimeError if case == "daemon_unavailable" else ValueError):
            pd_sandbox.observe_prepared_container(docker, run, server, image)


@pytest.mark.parametrize(
    "defect",
    [
        "none",
        "another_process",
        "wrong_image",
        "host_network",
        "unreviewed_mount",
        "unreviewed_device",
        "foreign_group",
        "missing_device_group",
        "wrong_run",
        "stale_boot",
        "already_busy",
        "removed",
        "replacement_container",
        "unconfined",
        "duplicate_mount",
        "shared_propagation",
        "restarted",
        "pid_quota_changed",
        "unlimited_swap",
        "default_swap",
        "absent_swap",
        "swap_over_budget",
        "affinity_valid",
        "affinity_missing_rank",
        "affinity_missing_at_start",
        "created_ok", "created_running", "created_stopped", "created_previously_started", "created_stale_boot",
        "created_config_drift", "created_wrong_name", "created_wrong_image", "created_changed_workspace",
        "created_expired", "created_unowned_device", "created_duplicate_group", "created_excess_pids",
        "created_wrong_runtime", "created_uid_only", "created_foreign_user", "created_extra_group", "created_mount_order",
        "kernel_extra_group", "kernel_missing_group", "kernel_wrong_fsuid", "kernel_root_gid", "kernel_unknown_groups",
        "kernel_remapped", "kernel_remapped_wrong_device", "kernel_invalid_uid_mapping",
    ],
)
def test_fixed_host_program_checks_image_mount_devices_and_pid_ownership(monkeypatch, defect):
    namespace = {}
    prestart = defect.startswith("created_")
    exec(created_admission_source() if prestart else _remote_program().rsplit("print(json.dumps(", 1)[0], namespace)
    machine, hardware, run, cid = "machine", "aa11", "f" * 32, "1" * 64
    image = "sha256:" + "3" * 64
    request = {
        "binding": {"boot_id": boot(1), "container_id": cid, "image_id": image},
        "node_identity": hashlib.sha256((machine + "\0" + hardware).encode()).hexdigest(),
        "run_id": run,
        "server_id": "left",
        "model_path": "/models/example",
        "gpu_ids": [1, 3],
        "cpu_cores": 4,
        "memory_bytes": 16 * 1024**3,
        "device_templates": ["/dev/mtgpu.{index}"],
        "shared_devices": [],
        "before_start": defect == "already_busy",
    }
    host = {
        "NetworkMode": "none",
        "Privileged": False,
        "ReadonlyRootfs": True,
        "Runtime": "runc",
        "CapDrop": ["ALL"],
        "IpcMode": "private",
        "PidsLimit": 256,
        "RestartPolicy": {"Name": "no"},
        "SecurityOpt": ["no-new-privileges:true"],
        "NanoCpus": 4 * 10**9,
        "Memory": 12 * 1024**3,
        "MemorySwap": 16 * 1024**3,
        "Devices": [
            {"PathOnHost": p, "PathInContainer": p, "CgroupPermissions": "rw"}
            for p in ("/dev/mtgpu.1", "/dev/mtgpu.3")
        ],
        "GroupAdd": ["109"],
    }
    docker_row = {
        "Id": cid,
        "Image": image,
        "State": {"Running": True, "Paused": False, "Pid":100, "StartedAt":"epoch-1"},
        "Config": {
            "User": "65534:65534",
            "Labels": {"pilot.musa.probe": run, "pilot.musa.node": "left"},
            "Hostname": "host",
        },
        "HostConfig": host,
        "Mounts": [
            {"Destination": d, "Type": "bind", "Source": s, "RW": rw}
            for d, s, rw in (
                ("/code", "/runs/" + run + "/code", False),
                ("/model", request["model_path"], False),
                ("/task", "/runs/" + run + "/runtime", True),
            )
        ],
    }
    if prestart:
        zero = "0001-01-01T00:00:00Z"
        request["binding"].update(policy_revision=2, server_revision=1, recipe_sha256="a"*64)
        request.update(deadline=time.time() + (-1 if defect == "created_expired" else 90), pid_limit=256)
        docker_row.update(Name="/pilot-musa-probe-" + run[:20], RestartCount=0,
                         State={"Status":"created", "Pid":0, "Running":False, "Paused":False, "Restarting":False,
                                "Dead":False, "OOMKilled":False, "StartedAt":zero, "FinishedAt":zero, "ExitCode":0, "Error":""})
        if defect == "created_running":
            docker_row["State"].update(Running=True, Status="running", Pid=100)
        if defect == "created_stopped":
            docker_row["State"]["Status"] = "exited"
        if defect == "created_previously_started":
            docker_row["State"]["StartedAt"] = "2026-12-01T00:00:00Z"
        if defect == "created_stale_boot":
            request["binding"]["boot_id"] = boot(2)
        if defect == "created_wrong_name":
            docker_row["Name"] += "-foreign"
        if defect == "created_wrong_image":
            docker_row["Image"] = "sha256:" + "f"*64
        if defect == "created_unowned_device":
            host["Devices"][0]["PathInContainer"] = "/dev/extra"
        if defect == "created_duplicate_group":
            host["GroupAdd"].append("109")
        if defect == "created_excess_pids":
            host["PidsLimit"] += 1
        if defect == "created_wrong_runtime":
            host["Runtime"] = "another-runtime"
        if defect == "created_uid_only":
            docker_row["Config"]["User"] = "65534"
        if defect == "created_foreign_user":
            docker_row["Config"]["User"] = "1234:999"
        if defect == "created_extra_group":
            host["GroupAdd"].append("998")
    if defect == "wrong_image":
        docker_row["Image"] = "sha256:" + "9" * 64
    if defect == "host_network":
        host["NetworkMode"] = "host"
    if defect == "unreviewed_device":
        host["Devices"].pop()
    if defect == "foreign_group":
        host["GroupAdd"].append("0")
    if defect == "missing_device_group":
        host["GroupAdd"] = []
    if defect == "unreviewed_mount":
        docker_row["Mounts"].append({"Destination": "/secret", "Type": "bind", "RW": True})
    if defect == "duplicate_mount":
        docker_row["Mounts"].append(docker_row["Mounts"][0])
    if defect == "unconfined":
        host["SecurityOpt"].append("seccomp=unconfined")
    if defect == "shared_propagation":
        docker_row["Mounts"][0]["Propagation"] = "rshared"
    if defect == "wrong_run":
        docker_row["Config"]["Labels"]["pilot.musa.probe"] = "0" * 32
    if defect == "stale_boot":
        request["binding"]["boot_id"] = boot(2)
    if defect == "pid_quota_changed":
        request["pid_limit"] = 1024
    if defect in {"unlimited_swap", "default_swap", "swap_over_budget"}:
        host["MemorySwap"] = {"unlimited_swap": -1, "default_swap": 0, "swap_over_budget": 17 * 1024**3}[defect]
    if defect == "absent_swap":
        del host["MemorySwap"]
    cpu_facts = {"state":"recognized","physical_cores":64,"logical_cores":64,"source_ast_sha256":"d"*64}
    if defect.startswith("affinity_"):
        docker_row["Config"]["Env"] = ["SGLANG_SET_CPU_AFFINITY=1"]
        if defect == "affinity_missing_at_start":
            request["before_start"] = True
        else:
            request["initial_cpu_policy"] = cpu_facts
    inspections = []

    def docker(args, **_kwargs):
        if prestart:
            assert args == ["inspect", cid]
        if args[0] == "inspect":
            if inspections and defect == "restarted":
                docker_row["State"]["StartedAt"] = "epoch-2"
            if inspections and defect == "created_config_drift":
                host["Memory"] -= 1
            if inspections and defect == "created_mount_order":
                docker_row["Mounts"].reverse()
            inspections.append(args)
            value = json.dumps([docker_row])
        elif args[0] == "ps":
            return SimpleNamespace(stdout="8"*64 if defect=="replacement_container" and "label=pilot.musa.node=left" in args else "")
        elif args[0] == "top":
            value = "PID\n100\n101\n"
        else:
            assert defect == "affinity_missing_at_start" and args[:4] == ["exec","--workdir","/task",cid]
            value = json.dumps(cpu_facts)
        return SimpleNamespace(stdout=value)

    remap = defect.startswith("kernel_remapped") or defect == "kernel_invalid_uid_mapping"
    uid = gid = 165534 if remap else 65534
    groups = "109" if defect != "kernel_remapped_wrong_device" else "100109"
    if defect == "kernel_extra_group":
        groups = "109 998"
    if defect == "kernel_missing_group":
        groups = ""
    status = f"Uid: {uid} {uid} {uid} {0 if defect == 'kernel_wrong_fsuid' else uid}\n"
    status += f"Gid: {gid} {gid} {gid} {0 if defect == 'kernel_root_gid' else gid}\n"
    if defect != "kernel_unknown_groups":
        status += "Groups: " + groups
    monkeypatch.setattr(
        Path,
        "read_text",
        lambda path: {
            "/proc/sys/kernel/random/boot_id": boot(1),
            "/etc/machine-id": machine,
            "/sys/class/dmi/id/product_uuid": hardware,
            "/proc/100/status": status,
            "/proc/100/uid_map": "0 100000 65536" if defect != "kernel_invalid_uid_mapping" else "0 100000 10",
            "/proc/100/gid_map": "0 100000 65536" if defect == "kernel_remapped_wrong_device" else "0 0 110\n110 100110 65426",
        }[path.as_posix()],
    )
    monkeypatch.setattr(Path, "samefile", lambda _path, _peer: not remap)
    namespace["docker"] = docker
    namespace["os"] = SimpleNamespace(stat=lambda _:SimpleNamespace(st_ino=4347),
        sched_getaffinity=lambda pid: set(range(16)) if pid and defect in {"affinity_missing_rank","affinity_missing_at_start"}
        else set(range(64)))
    def check_layout(_req, _mounts, _host, pid, *, created):
        assert created is prestart and pid == (0 if prestart else 100)
        return 4096

    namespace["check_mount_layout"] = check_layout
    namespace["workspace_objects"] = lambda *args: {"run": [5, 6], "parent": [5, 7], "model": [5, 8]}
    request["layout"] = {"env": "/data/run/env"}
    if defect in {"removed", "replacement_container"}:
        request.update(verify_removal=True)
        request["binding"]["boot_id"] = boot(5)
        assert namespace["inspect_container"](request)["absent"] is (defect=="removed")
        return
    namespace["musa_device_bindings"] = lambda *a: {"devices": ["/dev/mtgpu.1", "/dev/mtgpu.3"], "groups": [109]}
    if prestart:
        del request["binding"]["container_id"]
        if defect == "created_changed_workspace":
            snapshots = iter([{"run":[5,6], "parent":[5,7], "model":[5,8]},
                              {"run":[5,9], "parent":[5,7], "model":[5,8]}])
            namespace["workspace_objects"] = lambda *a: next(snapshots)
        if defect in {"created_ok", "created_mount_order"}:
            receipt = namespace["verify_created_prepared"](request, cid)
            assert receipt["phase"] == "created_before_first_start" and receipt["container_id"] == cid
            assert receipt["configured_identity"] == {"user":"65534:65534", "device_groups":[109], "group_add":[109]}
            assert receipt["recipe_sha256"] == request["binding"]["recipe_sha256"] and len(inspections) == 2
            assert "process_identity" not in receipt and receipt["sandbox_limits"]["pids_limit"] == 256
        else:
            with pytest.raises(ValueError):
                namespace["verify_created_prepared"](request, cid)
        return
    namespace["probe_machine"] = lambda **k: {
        "accelerator_platform": "musa",
        "gpu_processes_known": True,
        "gpus": [{"index": g, "uuid": str(g)} for g in (1, 3, 5)],
        "gpu_processes": [] if defect=="affinity_missing_at_start" else [
            {"gpu_uuid": "1", "pid": 100},
            {"gpu_uuid": "3", "pid": 101},
            {"gpu_uuid": "3" if defect == "another_process" else "5", "pid": 110},
        ],
    }
    if defect == "none":
        assert namespace["inspect_container"](request) == {
            "hostname": "host",
            "owned_gpu_ids": [1, 3],
            "processes": 2,
            "pid_namespace": 4347,
            "writable_limit_bytes": 4096,
            "cpu_affinity": {"state":"not_explicit"},
            "process_identity": {"user":"65534:65534", "device_groups":[109], "group_add":[109],
                                 "node_uid":65534, "node_gid":65534, "node_groups":[109]},
            "sandbox_limits": {"nano_cpus":4*10**9,"effective_cpuset":"0-63","pids_limit":256,
                               "memory_bytes":12*1024**3,"memory_swap_bytes":16*1024**3,"writable_bytes":4096,
                               "shm_bytes":None,"task_storage":"dedicated_bind"},
        }
    elif defect == "kernel_remapped":
        proof = namespace["inspect_container"](request)["process_identity"]
        assert proof["node_uid"] == proof["node_gid"] == 165534 and proof["node_groups"] == [109]
    elif defect=="affinity_valid":
        result = namespace["inspect_container"](request)
        assert result["cpu_affinity"]["state"] == "verified"
        assert result["cpu_affinity"]["recommended_cpuset"] == "0-1,32-33"
    elif defect in {"affinity_missing_at_start","affinity_missing_rank"}:
        with pytest.raises(ValueError,match="excludes logical GPU ranks 1.*0-1,32-33"):
            namespace["inspect_container"](request)
    else:
        with pytest.raises(ValueError):
            namespace["inspect_container"](request)


@pytest.mark.parametrize(
    "defect",
    ["none", "crossed_channels", "policy_changed", "port_unapproved", "foreign_lock", "wrong_gpu",
     "decode_revoked_after_router", "peer_material_changed", "peer_identity_changed",
     "asset_edited_before_claim", "workload_ok", "workload_wrong_challenge",
     "workload_wrong_recipe", "workload_duplicate_request", "workload_extra_request",
     "workload_unapproved_concurrency", "workload_generation_failed", "single_prefill", "single_decode",
     "native_no_adapter", "native_missing_case", "created_receipt_ok", "created_receipt_foreign",
     "created_receipt_incomplete", "diagnostic_no_adapter", "diagnostic_unbound", "diagnostic_measured", "diagnostic_wrong_shape"],
)
def test_owner_runs_only_a_verified_pair_and_retains_claims_until_both_are_removed(
    tmp_path, defect, monkeypatch
):
    store = InfraStore(tmp_path)
    service = DistributedService(SimpleNamespace(root=tmp_path, store=store))
    raw = plan()
    raw.update(pd_transport="ssh_tcp")
    for n in raw["nodes"]:
        n["rdma_device"] = None
    task = {"id": "1" * 32, "plan": raw, "plan_digest": digest(raw), "status": "draft"}
    with store.db() as db:
        db.execute(
            "INSERT INTO pd_tasks VALUES(?,?,?)", (task["id"], raw["request_id"], json.dumps(task))
        )
    settings = {
        "run_id": "2" * 32,
        "probe_id": "3" * 32,
        "deadline": int(time.time()) + 30,
        "memory_fraction": 0.72,
        "attention_backend": "fa3",
        "chunked_prefill_size": -1,
        "disable_cuda_graph": True,
        "trust_remote_code": True,
        "mini_lb": True,
        "request_timeout": 15,
        "startup_timeout": 10,
    }
    baseline = defect.removeprefix("single_") if defect.startswith("single_") else None
    if defect.startswith("native_"):
        settings["transfer_native_sha256"] = "e" * 64
    diagnostic = defect.startswith("diagnostic_")
    if diagnostic:
        settings["transfer_native_sha256"] = "e" * 64
        if defect != "diagnostic_unbound":
            settings["state_batch_worker_sha256"] = "c" * 64
    if baseline:
        settings["baseline_role"] = baseline
    with_workload = defect.startswith("workload_") or bool(baseline)
    if with_workload:
        settings.update(workload_requests=2, workload_concurrency=2)
    bindings, servers, gpu_ids, assets = {}, {}, {}, {}
    for i, n in enumerate(raw["nodes"]):
        if baseline and n["role"] != baseline:
            continue
        key = n["server_id"]
        gpu_ids[key] = n["gpu_ids"]
        servers[key] = {
            "enabled": True,
            "revision": 1,
            "policy_revision": 1,
            "connection": {"transport": "ssh"},
            "last_node_check": {
                "node_identity": str(i + 1) * 64,
                "ready": True,
                "server_revision": 1,
            },
            "policy": {
                "mode": "review",
                "approvable_gpu_ids": n["gpu_ids"],
                "network_ports": list(n["ports"].values()),
                "operations": ["network", "inference", "containers"],
                "max_cpu_cores": 16,
                "max_memory_gib": 128,
                "max_disk_gib": 50,
                "max_duration_seconds": 14400,
            },
        }
        bindings[n["role"]] = {
            "container_id": str(i + 4) * 64,
            "image_id": "sha256:" + "9" * 64,
            "boot_id": boot(i),
            "server_revision": 1,
            "policy_revision": 1,
            "recipe_sha256": freeze_container_recipe(task, n["role"], **settings)["sha256"],
        }
        for k in ("image", "model"):
            assets[n[k + "_asset"]] = {
                "kind": k,
                "server_id": key,
                "stack_id": "stack",
                "source": {
                    "kind": "existing",
                    "location": "sha256:" + "9" * 64 if k == "image" else "/data/model",
                },
            }
        if baseline == "prefill":
            from tests.test_deployment_advice import hybrid_manifest

            assets[n["model_asset"]].update(status="ready", prepared={"manifest": hybrid_manifest()})
    removed = False
    cleanup_calls = []
    workspace_present = True
    workspace = {"run": [25, 150], "parent": [25, 42], "model": [30, 23]}
    identity = {"user":"65534:65534", "group_add":[109], "device_groups":[109]}
    limits = {"nano_cpus":4*10**9, "pids_limit":256, "shm_bytes":65536, "memory_bytes":12*1024**3,
              "memory_swap_bytes":16*1024**3, "writable_bytes":4096, "task_storage":"tmpfs"}

    def exchange(server, command, request, timeout):
        assert command[:3] == ["python3", "-B", "-c"] and timeout > 0
        if set(request) == {"node_identity"}:
            return {"physical_cores":64,"logical_cores":64,"allowed":list(range(64))}
        if request.get("verify_removal"):
            return {"absent": removed, "workspace": "present" if workspace_present else "absent"}
        if command[-1].endswith("print(json.dumps(remove_bound_container(json.load(sys.stdin))))"):
            cleanup_calls.append(request["server_id"])
            if request["server_id"] == "node-1":
                raise TimeoutError("private connection details")
            return {"outcome":"removal_submitted"}
        key = request["server_id"]
        return {
            "hostname": key,
            "workspace_objects": workspace,
            "env_storage": "unused",
            "pid_namespace": int(key[-1]) + 4,
            "owned_gpu_ids": [15] if defect == "wrong_gpu" else gpu_ids[key],
            "processes": 2,
            "writable_limit_bytes": 4096,
            "process_identity": {**identity, "node_uid":65534, "node_gid":65534, "node_groups":[109]},
            "sandbox_limits": {**limits, "effective_cpuset":"0-3"},
        }

    owner_namespace = digest(str(tmp_path))
    service.assets = SimpleNamespace(
        asset=assets.__getitem__,
        executor=lambda key: {"root": "/data/pilot-worker", "asset_root": "/data/assets", "owner_namespace":owner_namespace,
            "node_identity": servers[key]["last_node_check"]["node_identity"], "storage_devices":{"root":25},
            "server_revision": 1, "probe":{"executor_epoch":"e"*32}},
        rows=lambda _: [
            {
                "recipe": {
                    "id": "stack",
                    "platform": "musa",
                    "engine": "sglang",
                    "capabilities": ["pd"],
                    "device_templates": ["/dev/mtgpu.{index}"],
                }
            }
        ],
        transport=SimpleNamespace(exchange=exchange),
    )
    service.registry = SimpleNamespace(get=servers.__getitem__)
    if defect == "policy_changed":
        servers["node-0"]["policy_revision"] += 1
    if defect == "port_unapproved":
        servers["node-0"]["policy"]["network_ports"].pop()
    if defect == "foreign_lock":
        with store.db() as db:
            db.execute("INSERT INTO locks VALUES(?,?)", (service.resources(task)[0], "foreign"))
    if defect in {"none", "policy_changed", "port_unapproved", "foreign_lock", "single_prefill", "single_decode"}:
        role = baseline or "prefill"
        node = next(n for n in raw["nodes"] if n["role"] == role)
        before_binding = {k:v for k,v in bindings[role].items() if k != "container_id"}

        def creation_scope(binding):
            return prepared_admission_scope(service, task["id"], role, settings=settings, binding=binding)

        if defect == "foreign_lock":
            with pytest.raises(ValueError, match="reserved"):
                creation_scope(before_binding)
        elif defect in {"policy_changed", "port_unapproved"}:
            with pytest.raises(ValueError, match="permissions"):
                creation_scope(before_binding)
        else:
            scope = creation_scope(before_binding)
            assert scope["node_identity"] == servers[node["server_id"]]["last_node_check"]["node_identity"]
            assert scope["layout"]["epoch"] == "e"*32 and scope["model_path"] == "/data/model"
            assert scope["gpu_ids"] == node["gpu_ids"] and scope["binding"] == before_binding
            approved = next(n for n in DistributedPlan.model_validate(raw).nodes if n.role == role)
            assert scope["memory_bytes"] == int(approved.limits.memory_gib * 1024**3)
            with pytest.raises(ValueError, match="different recipe"):
                creation_scope({**before_binding, "recipe_sha256":"5"*64})
            with pytest.raises(ValueError, match="image or model source"):
                creation_scope({**before_binding, "image_id":"sha256:" + "5"*64})
    class Relay:
        def __init__(self):
            self.sent = []
            self.batches = None

        def send(self, key, frame):
            if frame["type"] == "workload":
                assert key == next(n["server_id"] for n in raw["nodes"] if n["role"] == (baseline or "prefill"))
                assert set(frame) == {"type", "challenge", "recipe_sha256"}
                assert frame["recipe_sha256"] == bindings[baseline or "prefill"]["recipe_sha256"]
                assert frame["challenge"] not in {f.get("challenge") for _, f in self.sent}
                assert "generation_observed" in [row["stage"] for row in service.rehearsal_runs(task["id"])[0]["stages"]]
            self.sent.append((key, frame))

        def wait_for(self, keys, timeout):
            rows = {}
            for key, event in keys:
                role = next(n["role"] for n in raw["nodes"] if n["server_id"] == key)
                if event == "rehearsal_identity":
                    if defect == "asset_edited_before_claim":
                        assets[raw["nodes"][0]["model_asset"]]["source"]["location"] = "/replaced/model"
                    challenge = next(
                        f["challenge"] for k, f in self.sent if k == key and "challenge" in f
                    )
                    rows[key, event] = {
                        "challenge": challenge,
                        "role": role,
                        "hostname": key,
                        "pid_namespace": 0 if defect == "crossed_channels" else int(key[-1]) + 4,
                        "recipe_sha256": bindings[role]["recipe_sha256"],
                        "run_id": settings["run_id"],
                    }
                elif event == "engine_ready" and baseline == "prefill":
                    rows[key, event] = {"run_id": settings["run_id"], "recipe_sha256": bindings[role]["recipe_sha256"],
                                        "state_pool_log": {"schema": 1, "source": "sglang_mamba_allocation_log",
                                            "log_bytes": 4096, "log_sha256": "1" * 64, "rows": [
                                                {"tp_label": i, "slots": 6, "conv_gb_x100": 1, "ssm_gb_x100": 15}
                                                for i in range(len(gpu_ids[key]))]}}
                elif event == "probe_finished":
                    rows[key, event] = {
                        "result": {
                            "probe_id": settings["probe_id"],
                            "model": "fixture",
                            "output": "wrong" if defect == "workload_generation_failed" else "OK",
                            "status": 200,
                        }
                    }
                elif event == "workload_finished":
                    frame = self.sent[-1][1]
                    assert frame["type"] == "workload"
                    if defect == "workload_ok":
                        with pytest.raises(ValueError, match="Wait until"):
                            cleanup_prepared(service, task["id"], settings["run_id"])
                        assert not cleanup_calls
                    batches = {}
                    for phase, offset in (("warmup", 0), ("measured", 10)):
                        count = 3 if defect == "workload_extra_request" and phase == "measured" else 2
                        samples = [{"request_id": f"{offset + index + 1:032x}", "payload_sha256": f"{index + 1:064x}",
                                    "expected_output_sha256": "e" * 64, "output_sha256": "e" * 64, "response_model": "fixture",
                                    "http_status": 200, "latency_ms": 2, "ttft_ms": 1, "output_tokens": 1} for index in range(count)]
                        batches[phase] = {"samples": samples, "concurrency": 1 if defect == "workload_unapproved_concurrency" else 2,
                                          "elapsed_ms": 5}
                    if defect == "workload_duplicate_request":
                        batches["measured"]["samples"][0]["request_id"] = batches["warmup"]["samples"][1]["request_id"]
                    self.batches = batches
                    challenge = frame["challenge"]
                    if defect == "workload_wrong_challenge":
                        challenge = next(prior["challenge"] for server_id, prior in self.sent
                                         if server_id == key and prior["type"] == "rehearsal_identify")
                    rows[key, event] = {"run_id": settings["run_id"],
                        "recipe_sha256": bindings["decode"]["recipe_sha256"] if defect == "workload_wrong_recipe" else frame["recipe_sha256"],
                        "challenge": challenge, "batches": batches}
                else:
                    rows[key, event] = {}
                    if event == "router_ready" and defect == "decode_revoked_after_router":
                        servers["node-1"]["policy_revision"] += 1
                    if event == "router_ready" and defect == "peer_material_changed":
                        assets[raw["nodes"][1]["model_asset"]]["source"]["location"] = "/changed/model"
                    if event == "router_ready" and defect == "peer_identity_changed":
                        servers["node-1"]["last_node_check"]["node_identity"] = "b" * 64
            return rows

    relay, notes = Relay(), []

    def missing_case(channel, roles, run_id, sha, deadline, challenges):
        assert set(roles) == {"prefill", "decode"} and set(challenges) == {"cpu", "musa"}
        assert len(set(challenges.values())) == 2 and sha == "e" * 64 and deadline > time.time()
        assert notes[-1]["stage"] == "test_native_transfer"
        assert service.rehearsal_runs(task["id"])[0]["run_id"] == run_id
        return {}

    admissions = None
    if defect.startswith("created_receipt_"):
        admissions = {n["role"]: {**bindings[n["role"]], "phase":"created_before_first_start",
                                  "server_id":n["server_id"], "run_id":settings["run_id"],
                                  "node_identity":servers[n["server_id"]]["last_node_check"]["node_identity"],
                                  "workspace_objects":workspace, "gpu_ids":n["gpu_ids"], "configured_identity":identity,
                                  "sandbox_limits":limits} for n in raw["nodes"]}
        if defect == "created_receipt_foreign":
            admissions["prefill"]["container_id"] = bindings["decode"]["container_id"]
        if defect == "created_receipt_incomplete":
            del admissions["decode"]

    def drive():
        return drive_prepared(
            service,
            task["id"],
            settings=settings,
            bindings=bindings,
            relay=relay,
            checkpoint=notes.append,
            transfer_fixture=missing_case if defect == "native_missing_case" or diagnostic else None,
            transfer_benchmark=batch if diagnostic and defect != "diagnostic_no_adapter" else None,
            created_admissions=admissions,
        )

    def batch(channel, roles, run_id, sha, deadline, challenge):
        from pilot_infra.pd_transport_benchmark import expected_digest, round_challenge

        ids = {n["role"]: n["gpu_ids"] for n in raw["nodes"]}
        rounds = []
        for width in dict.fromkeys((1, min(map(len, ids.values())))):
            nonce = round_challenge(challenge, width)
            rows = []
            for i in range(width):
                src = expected_digest(run_id, nonce, "prefill", i)
                rows.append({"rank":i, "source_gpu":ids["prefill"][i], "destination_gpu":ids["decode"][i],
                             "source_before":src, "source_after":src, "destination_before":expected_digest(run_id, nonce, "decode", i),
                             "destination_after":src, "status":0, "seconds":.1, "source_exited":True, "destination_exited":True,
                             "source_mapped":True, "destination_mapped":True})
            rounds.append({"ranks":rows})
        return {"run_id":run_id, "challenge":challenge, "worker_sha256":settings["state_batch_worker_sha256"],
                "native_sha256":sha, "recipes":{role:bindings[role]["recipe_sha256"] for role in roles},
                "rounds":[] if defect == "diagnostic_wrong_shape" else rounds}

    if diagnostic:
        from pilot_infra import pd_transfer_probe

        # The fixture verifier has independent end-to-end receipt tests. Here only its ordering is stubbed.
        monkeypatch.setattr(pd_transfer_probe, "verify_run_fixtures", lambda *_args, **_kwargs: {"cpu": {}, "musa": {}})
        if defect in ("diagnostic_unbound", "diagnostic_no_adapter"):
            with pytest.raises(ValueError, match="fixed transport benchmark"):
                drive()
            assert not relay.sent and not service.rehearsal_runs(task["id"])
            return
        if defect == "diagnostic_wrong_shape":
            with pytest.raises(ValueError, match="benchmark rounds"):
                drive()
            assert notes[-1]["failed_stage"] == "test_transport_batch"
        else:
            result = drive()
            assert result["stage"] == "transport_benchmark_measured" and result["benchmark"]["passed"]
            assert result["model_started"] is False
        assert all(frame["type"] == "rehearsal_identify" for _, frame in relay.sent)
        assert service.rehearsal_runs(task["id"])[0]["execution_mode"] == "state_batch_diagnostic"
        removed = True
        assert settle_prepared(service, task["id"], settings["run_id"])["container_cleanup_confirmed"]
        if defect == "diagnostic_measured":
            from pilot_infra.pd_transport_benchmark import previous_benchmarks, reviewed_benchmark

            targets = [{"server_id": n["server_id"], "image_asset": n["image_asset"],
                        "node_identity": servers[n["server_id"]]["last_node_check"]["node_identity"],
                        "image_id": bindings[n["role"]]["image_id"]} for n in raw["nodes"]]
            with store.db() as db:
                run = settings["run_id"]
                summary = reviewed_benchmark(db, task, run, owner_namespace)
                assert summary["next_check"] == "verify_model_request_on_pair"
                assert summary["rounds"] == [{"rank_count": 1, "successful_ranks": 1, "max_rank_seconds": .1,
                                              "native_successes": 1, "receiver_matches": 1}]
                assert not summary["formal_acceptance"] and not summary["model_started"]
                assert previous_benchmarks(db, targets, owner_namespace) == [summary]
                from pilot_infra.pd_owned_run import _stored_run
                from pilot_infra.pd_workspace import archived_evidence

                inventory, proofs = _stored_run(db, task["id"], run)
                evidence, missing = archived_evidence(db, inventory, proofs, owner_namespace)
                assert evidence["transport_benchmark_sha256"] == summary["evidence_sha256"]
                assert not ({"run_active", "archived_trial_missing", "archived_benchmark_missing"} & set(missing))
                assert not previous_benchmarks(db, targets, "0"*64)
                assert not previous_benchmarks(db, [targets[0], {**targets[1], "image_id": "sha256:"+"2"*64}], owner_namespace)
                db.execute("UPDATE pd_tasks SET data=json_set(data,'$.session_id','another-session')")
                assert not previous_benchmarks(db, targets, owner_namespace)
                db.execute("""UPDATE pd_rehearsal_runs SET receipt=json_set(receipt,
                           '$.stages[#-1].benchmark.rounds[0].successful_ranks',8) WHERE id=?""", (run,))
                assert reviewed_benchmark(db, task, run, owner_namespace) is None
        return

    if defect.startswith("created_receipt_"):
        if defect == "created_receipt_ok":
            assert drive()["stage"] == "generation_observed"
            assert service.rehearsal_runs(task["id"])[0]["created_admissions"] == admissions
            removed = True
            settle_prepared(service, task["id"], settings["run_id"])
        else:
            with pytest.raises(ValueError, match="First-start"):
                drive()
            assert not relay.sent and not service.rehearsal_runs(task["id"])
        return

    if defect.startswith("native_"):
        with pytest.raises(ValueError, match="fixture adapter" if defect == "native_no_adapter" else "transfer cases"):
            drive()
        assert all(f["type"] == "rehearsal_identify" for _, f in relay.sent)
        if defect == "native_no_adapter":
            assert not relay.sent and not service.rehearsal_runs(task["id"])
        else:
            assert notes[-1] == {"stage": "interrupted", "failed_stage": "test_native_transfer", "error_type": "ValueError"}
            removed = True
            settle_prepared(service, task["id"], settings["run_id"])
        return
    if baseline:
        chosen = next(n for n in raw["nodes"] if n["role"] == baseline)
        layout = sandbox_layout(service, task["id"], settings["run_id"], baseline_role=baseline)
        assert list(layout["roles"]) == [baseline] and layout["roles"][baseline]["server_id"] == chosen["server_id"]
        result = drive()
        assert result["stage"] == "generation_observed" and result["workload"]["metrics"]["successful"] == 2
        assert {key for key, _ in relay.sent} == {chosen["server_id"]}
        assert [f["type"] for _, f in relay.sent] == ["rehearsal_identify", "start_engine", "probe", "workload"]
        receipt = service.rehearsal_runs(task["id"])[0]
        assert receipt["execution_mode"] == "single_node_baseline" and receipt["gpu_ids"] == chosen["gpu_ids"]
        assert next(s for s in receipt["stages"] if s["stage"] == "generation_observed")["output"] == "OK"
        device_stage = next(s for s in receipt["stages"] if s["stage"] == "verify_devices")
        lookup = {"task_id": task["id"], "run_id": receipt["run_id"]}
        run_summary, = service.inspect_for_agent(lookup)["rehearsal_runs"]
        if baseline == "prefill":
            assert run_summary["state_pool_log"] == device_stage["state_pool_log"]
            assert run_summary["state_pool_log"]["log_sha256"] == "1" * 64
            assert len(run_summary["state_pool_log"]["rows"]) == len(chosen["gpu_ids"])
            original = json.dumps(receipt)
            device_stage["state_pool_log"]["rows"][0]["slots"] += 1
            with store.db() as db:
                db.execute("UPDATE pd_rehearsal_runs SET receipt=? WHERE id=?", (json.dumps(receipt), receipt["run_id"]))
            assert "state_pool_log" not in service.inspect_for_agent(lookup)["rehearsal_runs"][0]
            with store.db() as db:
                db.execute("UPDATE pd_rehearsal_runs SET receipt=? WHERE id=?", (original, receipt["run_id"]))
        else:
            assert device_stage["state_pool_log_status"] == "unavailable" and "state_pool_log" not in run_summary
        from pilot_infra.pd_workload import details

        report = details(service, {"run_id": receipt["run_id"], "task_id": task["id"]})
        assert report["receipt"]["samples"] == relay.batches["measured"]["samples"]
        assert report["warmup"] == relay.batches["warmup"] and digest(report["receipt"]) == report["sha256"]
        with pytest.raises(ValueError, match="not found"):
            details(service, {"run_id": receipt["run_id"], "task_id": "e" * 32})
        with store.db() as db:
            assert {r[0] for r in db.execute("SELECT resource FROM locks")} == {
                *(f"{chosen['server_id']}:gpu:{d}" for d in chosen["gpu_ids"]),
                f"{chosen['server_id']}:port:{chosen['ports']['api']}"}
        removed = True
        assert settle_prepared(service, task["id"], settings["run_id"])["container_cleanup_confirmed"]
        if baseline == "prefill":
            check_calibration_archive(tmp_path, monkeypatch, bindings[baseline], task["id"], receipt["run_id"],
                                      servers[chosen["server_id"]]["last_node_check"]["node_identity"])
        return
    if defect == "none":
        preview = sandbox_layout(service, task["id"], settings["run_id"])
        assert not preview["execution_authorized"]
        assert preview["roles"]["prefill"]["readonly_binds"] == {
            "/model": "/data/model", "/code": "/data/pilot-worker/pd-rehearsals/" + settings["run_id"] + "/code"}
        assert "cpu_affinity" not in preview["roles"]["prefill"]
        sampled = sandbox_layout(service, task["id"], settings["run_id"], cpu_affinity="sglang_physical_blocks")
        recommendation = sampled["roles"]["prefill"]["cpu_affinity"]
        assert recommendation["state"] == "conditional_on_engine_profile"
        assert recommendation["recommended_cpuset"] == "0-3"
        assert drive()["stage"] == "generation_observed"
        assert [f["type"] for _, f in relay.sent].count("probe") == 1
        assert not any(f["type"] == "workload" for _, f in relay.sent)
        assert all(
            "recipe_sha256" in frame
            for _, frame in relay.sent
            if frame["type"] != "rehearsal_identify"
        )
    elif with_workload:
        result = drive()
        frames = [f["type"] for _, f in relay.sent]
        with store.db() as db:
            rows = db.execute("SELECT id,task_id,raw,warm_ok FROM pd_runner_batches").fetchall()
        if defect == "workload_generation_failed":
            assert result["stage"] == "generation_failed" and frames.count("probe") == 1
            assert "workload" not in frames and "workload" not in result and not rows
        else:
            assert result["stage"] == "generation_observed"
            assert frames.count("probe") == frames.count("workload") == 1
            assert frames.index("probe") < frames.index("workload")
            assert notes[-1] == result["workload"]
            if defect == "workload_ok":
                assert result["workload"] == {"stage":"workload_measured", "requests":2, "warmup_verified":True}
                assert len(rows) == 1
                assert (rows[0]["id"],rows[0]["task_id"],rows[0]["warm_ok"]) == (settings["run_id"],task["id"],1)
                assert json.loads(rows[0]["raw"]) == relay.batches
            else:
                assert result["workload"] == {"stage":"workload_incomplete","error_type":"ValueError"}
                assert not rows
    else:
        with pytest.raises(ValueError):
            drive()
        if defect not in {"wrong_gpu", "decode_revoked_after_router", "peer_material_changed", "peer_identity_changed"}:
            assert all(f["type"] == "rehearsal_identify" for _, f in relay.sent)
            return
        assert notes[-1]["stage"] == "interrupted"
        assert all(frame["type"] != "probe" for _,frame in relay.sent)
        if defect == "peer_identity_changed":
            servers["node-1"]["last_node_check"]["node_identity"] = "2" * 64
    assert service.get(task["id"])["status"] == "draft"
    with store.db() as db:
        assert db.execute("SELECT count(*) FROM locks").fetchone()[0] == len(
            service.resources(task)
        )
    count_before_replay = len(relay.sent)
    with pytest.raises(ValueError, match="already claimed"):
        drive()
    assert len(relay.sent) == count_before_replay
    with pytest.raises(ValueError, match="still present"):
        settle_prepared(service, task["id"], settings["run_id"])
    if defect in {"none", "workload_ok", "workload_wrong_challenge"}:
        with pytest.raises(ValueError, match="still present"):
            cleanup_prepared(service, task["id"], settings["run_id"])
        run = service.rehearsal_runs(task["id"])[0]
        assert run["container_cleanup"]["nodes"]["node-1"] == {"outcome":"unconfirmed", "error_type":"TimeoutError"}
        assert "private connection" not in json.dumps(run)
        with pytest.raises(ValueError, match="still present"):
            cleanup_prepared(service, task["id"], settings["run_id"])
        assert sorted(cleanup_calls) == sorted(servers)
    removed = True
    settled = settle_prepared(service, task["id"], settings["run_id"])
    assert settled["container_cleanup_confirmed"] and not settled["formal_acceptance"]
    assert settled["workspace_cleanup"] == "remaining"
    workspace_present = False
    settled = settle_prepared(service, task["id"], settings["run_id"])
    assert settled["workspace_cleanup"] == "verified_absent"
    assert settle_prepared(service, task["id"], settings["run_id"]) == settled
    with store.db() as db:
        assert not db.execute("SELECT * FROM locks").fetchone()


@pytest.mark.parametrize("defect", ["none","replacement","different_image","wrong_node","absent","reboot","wrong_label"])
def test_recovery_node_removes_only_the_original_immutable_id(defect):
    namespace = {}
    exec(_removal_program().rsplit("print(json.dumps(", 1)[0], namespace)
    cid, image, run = "c"*64, "sha256:"+"d"*64, "a"*32
    request = {"binding":{"container_id":cid, "image_id":image}, "server_id":"left", "run_id":run}
    mutations = []

    def check(_request, require_boot):
        if defect == "wrong_node" or (defect == "reboot" and require_boot):
            raise ValueError("changed identity")
    def docker(args, **kwargs):
        if args[0] == "ps":
            other = defect == "replacement" and "label=pilot.musa.probe="+run in args
            out = "" if defect == "absent" else "b"*64 if other else cid
        elif args[0] == "inspect":
            out = json.dumps([{"Id":cid, "Image":image if defect != "different_image" else "sha256:"+"f"*64,
                "Config":{"Labels":{"pilot.musa.probe":run, "pilot.musa.node":"right" if defect=="wrong_label" else "left"}}}])
        else:
            mutations.append(args)
            out = cid
        return SimpleNamespace(stdout=out)
    namespace.update(check_node=check, docker=docker)
    if defect in {"none","absent"}:
        assert namespace["remove_bound_container"](request)["outcome"] == (
            "removal_submitted" if defect=="none" else "already_absent")
    else:
        with pytest.raises(ValueError):
            namespace["remove_bound_container"](request)
    assert mutations == ([["rm","--force",cid]] if defect=="none" else [])


@pytest.mark.parametrize("defect", ["none", "exceeds_budget", "epoch", "tmpfs_without_size", "tmpfs_without_nodev",
                                    "wrong_code", "unbounded_log", "foreign_tmpfs", "writable_host_path",
                                    "approved_cache", "approved_large_cache", "unselected_cache", "changed_cache", "foreign_cache", "oversized_cache",
                                    "nested_host_mount", "countermand_nodev"])
def test_sandbox_binds_registered_epoch_data_mount_and_hard_writable_budget(tmp_path, monkeypatch, defect):
    root = tmp_path / "pilot-worker"
    run = "e"*32
    base = root/"pd-rehearsals"/run
    (base/"code").mkdir(parents=True)
    model = tmp_path/"model"
    model.mkdir()
    marker = {"executor_epoch":"c"*32,"owner_namespace":"b"*64,"node_identity":"f"*64}
    (root/"pilot-executor.json").write_text(json.dumps(marker))
    layout = {"base":str(base),"runtime":str(base/"runtime"),"executor_root":str(root),"model":str(model),
              "code":str(base/"code"), "env":str(base/"env"), "epoch":marker["executor_epoch"],"owner_namespace":marker["owner_namespace"],
              "root_device":root.stat().st_dev, "disk_bytes":4*1024**2}
    req = {"layout":layout, "run_id":run, "node_identity":marker["node_identity"], "model_path":str(model)}
    mounts = {"/code":{"Source":layout["code"]}}
    host = {"LogConfig":{"Type":"none"}, "Tmpfs": {"/task":"size=2m,nosuid,nodev", "/tmp":"size=1m,nosuid,nodev"},
            "ShmSize":1024**2}
    if defect == "exceeds_budget":
        layout["disk_bytes"] -= 1
    if defect == "epoch":
        layout["epoch"] = "0"*32
    if defect == "tmpfs_without_size":
        host["Tmpfs"]["/task"] = "rw,nodev,nosuid"
    if defect == "tmpfs_without_nodev":
        host["Tmpfs"]["/task"] = "rw,size=2m,nosuid"
    if defect == "countermand_nodev":
        host["Tmpfs"]["/task"] += ",dev"
    if defect == "wrong_code":
        mounts["/code"]["Source"] = str(model)
    if defect == "unbounded_log":
        host["LogConfig"] = {"Type":"json-file"}
    if defect == "foreign_tmpfs":
        host["Tmpfs"]["/env"] = "rw,size=16,nosuid,nodev"
    if defect == "writable_host_path":
        mounts["/task"] = {"Type":"bind", "RW":True, "Source":str(tmp_path/"foreign"/run/"runtime")}
    if defect.endswith("_cache"):
        entries = [{"path":"runtime.py", "bytes":5, "sha256":hashlib.sha256(b"pass\n").hexdigest()}]
        signature = hashlib.sha256(json.dumps(entries,sort_keys=True,separators=(",",":")).encode()).hexdigest()
        cached = root/"runtime-packages"/signature
        cached.mkdir(parents=True)
        (cached/"runtime.py").write_bytes(b"pass\n" if defect != "changed_cache" else b"    \n")
        layout["package_cache"] = {"source":str(cached), "sha256":signature,"max_bytes":4 if defect=="oversized_cache" else 8,
                                   "entries":["runtime.py"]}
        if defect == "approved_large_cache":
            layout["package_cache"].update(max_bytes=1_400_000_000, max_files=32_001, max_file_bytes=150_000_000)
        if defect == "unselected_cache":
            layout["package_cache"]["entries"] = ["different.py"]
        mounts["/env"] = {"Type":"bind","Source":str(cached if defect!="foreign_cache" else tmp_path/"other")}
    visits = []
    monkeypatch.setattr(pd_sandbox,"check_mount_namespace",lambda pid, sources: visits.append(pid))
    real_open = Path.open
    source = (base/"code"/"another").as_posix() if defect == "nested_host_mount" else "/"
    mountinfo = f"1 0 0:5 / {source} rw - ext4 /dev/data rw".encode()
    monkeypatch.setattr(Path, "open", lambda path,*a,**kw: BytesIO(mountinfo) if path.as_posix() == "/proc/self/mountinfo"
                        else real_open(path,*a,**kw))
    if defect == "nested_host_mount":
        with pytest.raises(ValueError, match="nested host mount"):
            check_mount_layout(req,mounts,host,0,created=True)
        return
    if defect in {"none", "approved_cache", "approved_large_cache"}:
        assert check_mount_layout(req,mounts,host,0,created=True) == 4*1024**2
        assert visits == []
        assert check_mount_layout(req,mounts,host,20) == 4*1024**2
        assert visits == [20]
    else:
        with pytest.raises(ValueError):
            check_mount_layout(req,mounts,host,20)


@pytest.mark.parametrize("defect", ["none","nested","different_inode","writable_model","duplicate","wrong_task_fs"])
def test_container_namespace_independently_proves_bind_inodes_and_submounts(tmp_path, monkeypatch, defect):
    proc = tmp_path/"proc"
    for name in ("code","model"):
        (proc/"root"/name).mkdir(parents=True)
    bind = {"/"+d:proc/"root"/d for d in ("code","model")}
    lines = ["1 0 0:31 / /model ro - ext4 /dev/data rw", "2 0 0:31 / /code ro - ext4 /dev/data rw",
             "3 0 0:32 / /task rw - tmpfs tmpfs rw"]
    if defect == "nested":
        lines.append("4 1 0:33 / /model/sub rw - tmpfs tmpfs rw")
    if defect == "different_inode":
        bind["/code"] = bind["/model"]
    if defect == "writable_model":
        lines[0] = lines[0].replace("/model ro", "/model rw")
    if defect == "duplicate":
        lines.append(lines[0])
    if defect == "wrong_task_fs":
        lines[-1] = lines[-1].replace("- tmpfs", "- ext4")
    (proc/"mountinfo").write_text("\n".join(lines))
    monkeypatch.setattr(pd_sandbox,"Path", lambda prefix, pid: proc)
    if defect == "none":
        pd_sandbox.check_mount_namespace(113,bind)
    else:
        with pytest.raises(ValueError):
            pd_sandbox.check_mount_namespace(113,bind)


def test_workspace_inventory_requires_the_original_registered_epoch_even_for_an_absent_directory(tmp_path):
    run, node, epoch, owner = "c"*32, "9"*64, "a"*32, "f"*64
    base = tmp_path/"pd-rehearsals"/run
    layout = {"base":str(base), "executor_root":str(tmp_path), "epoch":epoch, "owner_namespace":owner,
              "root_device":tmp_path.stat().st_dev}
    marker = tmp_path/"pilot-executor.json"
    marker.write_text(json.dumps({"executor_epoch":epoch, "owner_namespace":owner, "node_identity":node}))
    assert pd_sandbox.workspace_inventory(layout,run,node) == "absent"
    base.mkdir(parents=True)
    assert pd_sandbox.workspace_inventory(layout,run,node) == "present"
    with pytest.raises(ValueError):
        pd_sandbox.workspace_inventory({**layout, "epoch":"0"*32},run,node)


def test_eight_rank_cpu_binding_spreads_sixteen_cores_and_handles_ht_or_partial_host_allocation():
    expected = "0-1,8-9,16-17,24-25,32-33,40-41,48-49,56-57"
    plan = rank_cpu_plan(64,64,list(range(64)),8,16,list(range(16)))
    assert plan["effective_uncovered_ranks"] == list(range(2,8))
    assert plan["recommended_cpuset"] == expected
    assert rank_cpu_plan(64,64,cpu_ids(expected),8,16,cpu_ids(expected))["effective_uncovered_ranks"] == []
    ht = rank_cpu_plan(64,128,list(range(64,128)),8,16,list(range(64,128)))
    assert ht["effective_uncovered_ranks"] == [] and ht["per_rank_cpuset"][-1] == "120-121"
    restricted = rank_cpu_plan(64,64,list(range(8,64)),8,16)
    assert restricted["host_uncovered_ranks"] == [0] and restricted["recommended_cpuset"] is None
    small = rank_cpu_plan(64,64,list(range(64)),8,4)
    assert small["recommended_cpuset"] is None


def test_unknown_engine_implementation_or_disabled_cpu_binding_does_not_inherit_verified_rank_layout(tmp_path,monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    package = tmp_path/"sglang"
    code = package/"srt"/"utils"
    code.mkdir(parents=True)
    (package/"__init__.py").write_text("")
    (code/"common.py").write_text("def set_gpu_proc_affinity():\n    return 1\n")
    monkeypatch.delenv("SGLANG_SET_CPU_AFFINITY", raising=False)
    assert engine_cpu_policy() == {"state":"not_explicit"}
    monkeypatch.setenv("SGLANG_SET_CPU_AFFINITY","0")
    assert engine_cpu_policy() == {"state":"disabled"}
    monkeypatch.setenv("SGLANG_SET_CPU_AFFINITY","1")
    assert engine_cpu_policy() == {"state":"source_unverified"}
