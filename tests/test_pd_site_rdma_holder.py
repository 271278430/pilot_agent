import ast
import copy
import ctypes
import errno
import hashlib
import inspect
import io
import json
import os
import stat
import subprocess
import sys
import time
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import pd_site_rdma_holder as holder
from pilot_infra import pd_site_rdma_runtime as qualification
from pilot_infra.pd_site_candidates import export_site_runtime
from pilot_infra.pd_site_server import main
from tests.test_pd_site_docker import Daemon


@pytest.fixture
def enrolled():
    return {"task_id": "a" * 32, "plan_digest": "1" * 64, "role": "prefill", "daemon_id": "fixed",
            "container_id": "2" * 64, "image_digest": "sha256:" + "3" * 64, "started_at": "2025-07-12T10:00:22.232Z",
            "namespace": {"boot_id": "10000000-0000-0000-0000-000000000001", "name": "tenant-vf", "device": 4,
                          "inode": 19876, "hcas": {"mlx0": {"pci": "0000:42:00.3", "port": 1}}},
            "verbs": {"mlx0": {"name": "uverbs2", "major_minor": "231:48"}}}


@pytest.fixture
def inspection(enrolled):
    cid = enrolled["container_id"]
    conf = {"NetworkMode": "none", "Runtime": "runc", "IpcMode": "private", "AutoRemove": False, "ReadonlyRootfs": True, "Privileged": False,
            "CapDrop": ["ALL"], "SecurityOpt": ["no-new-privileges"], "RestartPolicy": {"Name": "no"}}
    row = {"Id": cid, "Name": "/assigned", "Image": enrolled["image_digest"], "HostConfig": conf,
           "Config": {"User": "2001:2001"}, "State": {"Pid": 42, "Status": "running", "Running": True,
           "StartedAt": enrolled["started_at"]}, "Mounts": []}
    others = {}
    commands = []

    def docker(args):
        commands.append(args)
        if args[0] == "info":
            return enrolled["daemon_id"]
        if args[:2] == ["container", "ls"]:
            return "\n".join([cid, *others])
        if args[:3] == ["container", "inspect", "--format"]:
            return "\n".join(json.dumps([cid, True, 42, enrolled["started_at"], "none"] if value == cid else others[value]) for value in args[4:])
        assert args == ["container", "inspect", cid]
        return json.dumps([row])

    return docker, row, others, commands


@pytest.mark.parametrize("fault", ["none", "changed_vf", "changed_pid", "expired", "foreign_rank", "host_namespace", "extra_vf", "reassigned_namespace"])
@pytest.mark.parametrize("role", ["prefill", "decode"])
def test_model_sender_snapshot_requires_original_rank_namespaces_and_assigned_device(enrolled, monkeypatch, fault, role):
    profile = {k: enrolled[k] for k in ("namespace", "verbs")}
    ns, identity = [4, 19876], {"container_id": "a" * 64, "runtime_sha256": "b" * 64}
    vf_key = "rdma_sender_vf" if role == "prefill" else "rdma_receiver_vf"
    binding = {"scope": {"role": role}, "native_elf_sha256": "7" * 64, vf_key: profile,
               "rank_pids": [33, 34], "route_pid": 32, "engine_netns": ns, "engine_identity": identity,
               "engine_watch": {"init_pid": 31, "role_pids": [32, 33, 34]}, "lease_deadline": time.time() + 30}
    seen = []
    monkeypatch.setattr(holder, "verify_sysfs", seen.append)
    ids = iter([identity, {} if fault == "changed_pid" else identity])
    monkeypatch.setattr(holder, "runtime_watch", lambda watch, netns: nullcontext(lambda: next(ids)))
    namespaces = iter([ns, [4, 1111] if fault == "reassigned_namespace" else ns])
    monkeypatch.setattr(holder, "namespace_generation", lambda pins: next(namespaces))
    def inspect(reg, path, devices):
        assert reg == profile and path.as_posix() == f"/proc/{seen[-1]}/root/sys/class" and devices.as_posix() == "/dev/infiniband"
        if fault == "changed_vf" and len(seen) == 2:
            raise ValueError("VF generation changed")
    monkeypatch.setattr(holder, "verify_devices", inspect)
    if fault == "expired":
        binding["lease_deadline"] -= 35
    elif fault == "foreign_rank":
        binding["rank_pids"] = [34]
    elif fault == "host_namespace":
        binding["engine_netns"] = [5, 331]
    elif fault == "extra_vf":
        profile["namespace"]["hcas"]["mlx1"] = {"pci": "0000:42:00.4", "port": 1}
        profile["verbs"]["mlx1"] = {"name": "uverbs3", "major_minor": "231:49"}
    if fault == "none":
        result = holder.observe_sender_vf(binding)
        assert result == {"namespace_sha256": hashlib.sha256(json.dumps(profile["namespace"], sort_keys=True).encode()).hexdigest(),
                          "hca": "mlx0", "path": {"netns": ns, "major_minor": "231:48", "port": 1}}
        assert seen == [33, 34]
    else:
        with pytest.raises(ValueError):
            holder.observe_sender_vf(binding)


@pytest.mark.pilot_scenario("cross_node")
def test_site_holder_read_only_admission_repeats_original_identities(enrolled, inspection, monkeypatch):
    count = {"profile": 0, "namespace": 0, "runtime": 0, "devices": 0}
    def read(key, value):
        def lookup(*args):
            count[key] += 1
            return value
        return lookup
    monkeypatch.setattr(holder, "approved_profile", read("profile", enrolled))
    monkeypatch.setattr(holder, "namespace_generation", read("namespace", [4, 19876]))
    monkeypatch.setattr(holder, "observe_runtime", read("runtime", {"container_id": enrolled["container_id"], "runtime_sha256": "4" * 64}))
    monkeypatch.setattr(holder, "verify_sysfs", lambda pid: None)
    monkeypatch.setattr(holder, "verify_devices", read("devices", None))
    docker, row, others, commands = inspection
    out = holder.check_holder(Path("."), enrolled["task_id"], enrolled["plan_digest"], docker=docker)
    assert all(out["checks"].values()) and out["vf_count"] == 1 and out["runtime_sha256"] == "4" * 64
    assert not out["ready_for_execution"] and not out["request_transport_verified"]
    assert count == {"profile": 2, "namespace": 2, "runtime": 3, "devices": 2}
    assert all(c[0] == "info" or c[:2] in (["container", "ls"], ["container", "inspect"]) for c in commands)
    assert "tenant-vf" not in json.dumps(out)
    old = enrolled["started_at"]
    def replace_after_scan(*args):
        row["State"]["StartedAt"] = old.replace("10:", "11:")
    monkeypatch.setattr(holder, "verify_devices", replace_after_scan)
    out = holder.check_holder(Path("."), enrolled["task_id"], enrolled["plan_digest"], docker=docker)
    assert out["missing"] == "generation_rechecked" and "runtime_sha256" not in out


@pytest.mark.parametrize("change", ["privileged", "additional_device", "start_changed", "shared_holder", "extra_mount", "host_network"])
def test_ineligible_holder_or_foreign_consumer_is_detected(change, enrolled, inspection, monkeypatch):
    docker, row, others, commands = inspection
    monkeypatch.setattr(holder, "observe_runtime", lambda *args: {"container_id": enrolled["container_id"], "runtime_sha256": "4" * 64})
    if change == "shared_holder":
        foreign = "d" * 64
        others[foreign] = [foreign, False, 0, "", "container:" + enrolled["container_id"][:12]]
        with pytest.raises(ValueError, match="references"):
            holder.single_container(docker, enrolled, [4, 19876])
        return
    field, key, value = {"privileged": ("HostConfig", "Privileged", True), "additional_device": ("HostConfig", "Devices", [{}]),
                         "start_changed": ("State", "StartedAt", "2025-07-13T10:00:22Z"),
                         "extra_mount": ("HostConfig", "Tmpfs", {"/sys": ""}), "host_network": ("HostConfig", "NetworkMode", "host")}[change]
    row[field][key] = value
    with pytest.raises(ValueError, match="isolation differs"):
        holder.holder_generation(docker, enrolled, [4, 19876])


@pytest.mark.parametrize("fault", ["none", "extra", "wrong_char", "inactive", "wrong_parent", "wrong_owner"])
def test_vf_character_device_matches_kernel_and_approved_generations(fault, tmp_path, enrolled, monkeypatch):
    sys_class, dev = tmp_path / "sys", tmp_path / "dev"
    hca = sys_class / "infiniband/mlx0"
    device = hca / "device"
    pf = device / "physfn"
    pf.mkdir(parents=True)
    (pf / "virtfn3").touch()
    port = hca / "ports/1"
    port.mkdir(parents=True)
    (port / "state").write_text("2: INIT" if fault == "inactive" else "4: ACTIVE")
    endpoint = sys_class / "infiniband_verbs/uverbs2"
    endpoint.mkdir(parents=True)
    (endpoint / "ibdev").write_text("other" if fault == "wrong_owner" else "mlx0")
    (endpoint / "dev").write_text("231:48")
    if fault == "extra":
        (endpoint.parent / "uverbs3").mkdir()
    dev.mkdir()
    node = dev / "uverbs2"
    prior_symlink, prior_same, prior_lstat = Path.is_symlink, Path.samefile, Path.lstat
    prior_readlink = holder.os.readlink
    monkeypatch.setattr(holder.os, "readlink", lambda where, *args, **kwargs: (
        "../../" + ("0000:41:00.2" if fault == "wrong_parent" else "0000:42:00.3") if where == device else prior_readlink(where, *args, **kwargs)))
    monkeypatch.setattr(Path, "is_symlink", lambda self: self in (pf, pf / "virtfn3") or prior_symlink(self))
    monkeypatch.setattr(Path, "samefile", lambda self, other: True if self == pf / "virtfn3" and other == device else prior_same(self, other))
    monkeypatch.setattr(Path, "lstat", lambda self, *a, **kw: SimpleNamespace(st_mode=stat.S_IFCHR, st_rdev=1) if self == node else prior_lstat(self, *a, **kw))
    monkeypatch.setattr(holder.os, "major", lambda n: 231, raising=False)
    monkeypatch.setattr(holder.os, "minor", lambda n: 1 if fault == "wrong_char" else 48, raising=False)
    if fault == "none":
        holder.verify_devices(enrolled, sys_class, dev)
    else:
        with pytest.raises(ValueError):
            holder.verify_devices(enrolled, sys_class, dev)


def test_root_approval_scope_and_missing_profile_cli(enrolled, tmp_path, monkeypatch, capsys):
    with pytest.raises(SystemExit) as err:
        main(["check-rdma-holder", "--state-dir", str(tmp_path), "--task-id", enrolled["task_id"], "--plan-digest", enrolled["plan_digest"]])
    assert err.value.code == 1 and json.loads(capsys.readouterr().out)["missing"] == "site_profile"
    assert list(tmp_path.iterdir()) == []
    (tmp_path / "rdma-approved").mkdir()
    seen = []
    def read(path, *, root_owned):
        seen.append(root_owned)
        assert path.name == enrolled["task_id"] + ".json"
        return enrolled
    monkeypatch.setattr(holder, "_read", read)
    assert holder.approved_profile(tmp_path, enrolled["task_id"], enrolled["plan_digest"]) == enrolled and seen == [True]
    with pytest.raises(ValueError, match="enrollment"):
        holder.approved_profile(tmp_path, enrolled["task_id"], "e" * 64)
    enrolled["namespace"]["hcas"]["mlx1"] = {"pci": "0000:42:00.4", "port": 1}
    enrolled["verbs"]["mlx1"] = copy.deepcopy(enrolled["verbs"]["mlx0"])
    with pytest.raises(ValueError, match="character device"):
        holder.approved_profile(tmp_path, enrolled["task_id"], enrolled["plan_digest"])


def test_exported_runtime_reports_missing_site_enrollment_offline(enrolled, tmp_path):
    output = tmp_path / "site.pyz"
    export_site_runtime(output)
    result = subprocess.run([sys.executable, "-I", "-S", "-B", str(output), "check-rdma-holder", "--state-dir", str(tmp_path),
                             "--task-id", enrolled["task_id"], "--plan-digest", enrolled["plan_digest"]], capture_output=True, text=True, timeout=20)
    assert result.returncode == 1 and not result.stderr
    assert json.loads(result.stdout)["missing"] == "site_profile" and list(tmp_path.iterdir()) == [output]


@pytest.mark.parametrize("mount,ok", [("", True), ("/sys/devices/virtual/powercap", True), ("/sys/class", False),
                                      ("/sys/devices/pci0000:40", False), ("/sys/class/infiniband_verbs", False)])
def test_sysfs_must_be_kernel_owned_and_cannot_mask_vf_mounts(mount, ok, monkeypatch):
    import io

    info = "1 2 0:9 / /sys ro - sysfs sysfs ro\n"
    if mount:
        info += f"2 1 0:1 / {mount} ro - tmpfs tmpfs ro\n"
    monkeypatch.setattr(Path, "open", lambda self, mode: io.BytesIO(info.encode()))
    if ok:
        holder.verify_sysfs(42)
    else:
        with pytest.raises(ValueError, match="shadowed"):
            holder.verify_sysfs(42)


@pytest.fixture
def qualification_site(tmp_path, enrolled, inspection, monkeypatch):
    site = qualification.site
    plan = {"mode": "sglang_pd", "pd_transport": "rdma", "nodes": [
        {"server_id": "node-0", "role": "prefill", "rdma_devices": ["mlx0"],
         "limits": {"cpu_cores": 1, "memory_gib": 2, "disk_gib": 1}}]}
    enrolled["plan_digest"] = qualification.worker.digest(plan)
    task, plan_digest, run = enrolled["task_id"], enrolled["plan_digest"], "b" * 32
    baseline_hash = hashlib.sha256(json.dumps(enrolled, sort_keys=True).encode()).hexdigest()
    grant = {"run_id": run, "task_id": task, "plan_digest": plan_digest, "role": "prefill", "review_digest": "5" * 64,
             "image_digest": "sha256:" + "7" * 64, "elf_sha256": "6" * 64, "expires_at": int(time.time()) + 140,
             "holder_profile_sha256": baseline_hash}
    owner = {k: grant[k] for k in ("task_id", "plan_digest", "role", "review_digest", "image_digest")}
    owner.update(plan=plan, server_id="node-0", node_identity="9" * 64, daemon_id=enrolled["daemon_id"],
                 purpose="rdma_runtime_qualification")
    folders = {name: tmp_path / name for name in ("docker-approved", "rdma-approved", "rdma-runtime-approved")}
    for key, data in zip(folders, (owner, enrolled, grant), strict=True):
        folders[key].mkdir()
        (folders[key] / (task + ".json")).write_text(json.dumps(data))
    original_private, original_read = site._private, site._read
    def read(path, *, root_owned=False):
        assert path.parent not in folders.values() or root_owned
        return original_read(path)
    def private(path, **opts):
        info = original_private(path, **opts)
        return SimpleNamespace(st_uid=0) if path in folders.values() else info
    monkeypatch.setattr(site, "_private", private)
    monkeypatch.setattr(site, "_read", read)
    monkeypatch.setattr(holder, "_read", read)
    monkeypatch.setattr(site, "_verify_node", lambda _s, k: k == owner["node_identity"] or pytest.fail("wrong node"))
    monkeypatch.setattr(site, "_relay_lock", lambda _p: nullcontext())
    monkeypatch.setattr(holder, "namespace_generation", lambda _p: [4, 19876])
    monkeypatch.setattr(holder, "observe_runtime", lambda *_: {"container_id": enrolled["container_id"], "runtime_sha256": "4" * 64})
    monkeypatch.setattr(holder, "verify_sysfs", lambda pid: None)
    monkeypatch.setattr(holder, "verify_devices", lambda *args: None)
    backend = site.PDSiteDocker(tmp_path)
    daemon = Daemon({**owner, "relay_container_id": enrolled["container_id"]})
    daemon.rows[enrolled["container_id"]] = inspection[1]
    daemon.rows[enrolled["container_id"]]["Config"]["Labels"] = {}
    saved, controls = [], {}
    def docker(args):
        saved.append(args)
        if args[:2] == ["image", "inspect"]:
            return json.dumps([{"Id": args[2], "Os": "linux", "Architecture": "amd64", "Config": {"Env": ["LANG=C"]}}])
        if args[:3] == ["container", "inspect", "--format"]:
            rows = []
            for cid in args[4:]:
                row = daemon.rows[cid]
                state = row["State"]
                rows.append([cid, state["Running"], state.get("Pid",0), state.get("StartedAt",""), row["HostConfig"]["NetworkMode"]])
            return "\n".join(json.dumps(row) for row in rows)
        if args[:3] == ["container", "start", "--attach"]:
            ident = args[-1]
            original = json.loads(daemon.rows[ident]["Config"]["Cmd"][-1])
            daemon(args)
            receipt = {"challenge": original["challenge"], "elf_sha256": controls.get("loaded", original["elf_sha256"]),
                       "vf_count": len(original["verbs"])}
            if capture := controls.get("capture", original.get("required_capture")):
                receipt["capture_abi_exercised"] = capture
            if original.get("required_capture") == qualification.PEER_CAPTURE_ABI:
                if "fd_failure" in controls:
                    receipt = {"challenge": controls.get("challenge", original["challenge"]), "queue_fd_failure": controls["fd_failure"]}
                elif "fd_method" in controls:
                    receipt["queue_fd_identity_method"] = controls["fd_method"]
            return json.dumps(receipt)
        return daemon(args)
    backend.docker = docker
    return backend, (task, plan_digest, run), enrolled, grant, folders, daemon, saved, controls


@pytest.mark.pilot_scenario("cross_node")
def test_registered_container_qualifies_library_vf_then_reclaims_only_its_member(qualification_site):
    backend, scope, vf, grant, _, daemon, saved, _ = qualification_site
    complete = qualification.qualify(backend, *scope)
    assert complete["scope"] == "isolated_rdma_qualification_process" and complete["library_observed"] and complete["restored"]
    assert complete["vf_count"] == 1 and complete["elf_sha256"] == grant["elf_sha256"]
    assert not complete["observed_model_process"] and not complete["request_transport_verified"]
    create, = [a for a in saved if a[:2] == ["container", "create"]]
    assert "--mount" not in create and "--privileged" not in create and "--group-add" not in create
    assert create[create.index("--device")+1] == "/dev/infiniband/uverbs2:/dev/infiniband/uverbs2:rw"
    assert create[create.index("--network")+1] == "container:" + vf["container_id"]
    assert create[create.index("--cap-drop")+1] == "ALL" and "--read-only" in create and "--rm" in create
    assert set(daemon.rows) == {vf["container_id"]} and daemon.removed == daemon.started and len(daemon.started) == 1
    assert qualification.qualify(backend, *scope, recover=True) == complete
    assert qualification.qualify(backend, *scope) == complete and len(daemon.started) == 1


@pytest.mark.parametrize("fault", ["none", "sender_only", "wrong_capture", "unknown_grant", "upgrade_prior", "downgrade_prior"])
def test_capture_qualification_binds_the_approved_abi_and_preserves_original(qualification_site, fault):
    backend, scope, vf, grant, folders, daemon, saved, controls = qualification_site
    approval = folders["rdma-runtime-approved"] / (scope[0] + ".json")
    if fault == "upgrade_prior":
        prior = qualification.qualify(backend, *scope)
        assert "capture_abi_exercised" not in prior
    grant["required_capture"] = "unknown" if fault == "unknown_grant" else qualification.CAPTURE_ABI
    approval.write_text(json.dumps(grant))
    if fault in {"unknown_grant", "upgrade_prior"}:
        with pytest.raises(ValueError):
            qualification.qualify(backend, *scope)
        assert len(daemon.started) == int(fault == "upgrade_prior")
        if fault == "upgrade_prior":
            assert qualification.qualify(backend, *scope, recover=True) == prior
        return
    if fault in {"sender_only", "wrong_capture"}:
        controls["capture"] = None if fault == "sender_only" else "sender_only"
        with pytest.raises(ValueError, match="requested capture ABI"):
            qualification.qualify(backend, *scope)
        result = qualification.qualify(backend, *scope, recover=True)
        assert not result["library_observed"] and "capture_abi_exercised" not in result
    else:
        result = qualification.qualify(backend, *scope)
        assert result["capture_abi_exercised"] == qualification.CAPTURE_ABI and result["library_observed"]
        assert qualification.qualify(backend, *scope, recover=True) == result
        if fault == "downgrade_prior":
            del grant["required_capture"]
            approval.write_text(json.dumps(grant))
            with pytest.raises(ValueError, match="original approval"):
                qualification.qualify(backend, *scope)
    create, = [a for a in saved if a[:2] == ["container", "create"]]
    assert json.loads(create[-1])["required_capture"] == qualification.CAPTURE_ABI
    assert result["restored"] and not result["request_transport_verified"] and not result["observed_model_process"]
    assert set(daemon.rows) == {vf["container_id"]} and len(daemon.removed) == 1


@pytest.mark.parametrize("case", ["fcntl", "kcmp", "denied", "different", "bad_challenge", "invalid", "no_method"])
def test_peer_qualification_preserves_the_fd_result_and_restores_the_original_holder(qualification_site, case):
    backend, scope, vf, grant, folders, daemon, saved, controls = qualification_site
    grant["required_capture"] = qualification.PEER_CAPTURE_ABI
    (folders["rdma-runtime-approved"] / (scope[0] + ".json")).write_text(json.dumps(grant))
    if case in {"fcntl", "kcmp"}:
        controls["fd_method"] = "F_DUPFD_QUERY" if case == "fcntl" else "KCMP_FILE"
    elif case in {"denied", "bad_challenge"}:
        controls["fd_failure"] = {"fcntl": "EINVAL", "kcmp": "EPERM"}
        if case == "bad_challenge":
            controls["challenge"] = "f" * 32
    elif case in {"different", "invalid"}:
        controls["fd_failure"] = {"fcntl": "DIFFERENT" if case == "different" else "private/path"}
    if case in {"bad_challenge", "invalid", "no_method"}:
        with pytest.raises(ValueError):
            qualification.qualify(backend, *scope)
        result = qualification.qualify(backend, *scope, recover=True)
        assert "queue_fd_failure" not in result and not result["library_observed"]
    else:
        result = qualification.qualify(backend, *scope)
        assert result == qualification.qualify(backend, *scope, recover=True)
        if "fd_method" in controls:
            assert result["queue_fd_identity_method"] == controls["fd_method"] and result["capture_abi_exercised"] == qualification.PEER_CAPTURE_ABI
        else:
            assert result["queue_fd_failure"] == controls["fd_failure"] and result["reason"] == "queue_fd_identity_unavailable"
            assert not result["library_observed"] and "capture_abi_exercised" not in result
    create, = [a for a in saved if a[:2] == ["container", "create"]]
    assert json.loads(create[-1])["qualification"] is True and "--cap-add" not in create
    assert result["restored"] and not result["observed_model_process"] and not result["request_transport_verified"]
    assert daemon.removed == daemon.started and set(daemon.rows) == {vf["container_id"]}


@pytest.mark.parametrize("case", ["fcntl", "kcmp", "blocked", "old_kernel", "different", "kcmp_different", "fd_limit", "other_arch"])
def test_guest_fd_comparison_uses_only_the_original_descriptor_and_the_same_process(case):
    code = ast.parse(qualification.GUEST)
    helper, = [f for f in code.body if isinstance(f, ast.FunctionDef) and f.name == "queue_fd_identity"]
    closed, calls = [], []
    def fcntl(fd, op, arg):
        assert fd == 5
        if op == 11:
            assert arg == 3
            if case == "fd_limit":
                raise OSError(errno.EMFILE, "limit")
            return 6
        assert (op, arg) == (1027, 6)
        if case == "fcntl":
            return 1
        if case == "different":
            return 0
        raise OSError(errno.EINVAL, "unavailable")
    def syscall(number, pid, other, operation, left, right):
        calls.append((number, pid, other, operation, left.value, right.value))
        return 0 if case == "kcmp" else 1 if case == "kcmp_different" else -1
    guest = {"fcntl": SimpleNamespace(fcntl=fcntl, F_DUPFD_CLOEXEC=11), "errno": errno,
             "os": SimpleNamespace(close=closed.append, uname=lambda: SimpleNamespace(machine="arm64" if case == "other_arch" else "x86_64"), getpid=lambda: 91),
             "ctypes": SimpleNamespace(CDLL=lambda *args, **kwargs: SimpleNamespace(syscall=syscall), c_long=ctypes.c_long,
                                       c_ulong=ctypes.c_ulong, get_errno=lambda: errno.ENOSYS if case == "old_kernel" else errno.EPERM)}
    exec(compile(ast.Module([helper], type_ignores=[]), "<rdma-model-guest>", "exec"), guest)
    expected = {"fcntl": "F_DUPFD_QUERY", "kcmp": "KCMP_FILE", "different": {"fcntl": "DIFFERENT"},
                "fd_limit": {"duplicate": "EMFILE"}, "blocked": {"fcntl": "EINVAL", "kcmp": "EPERM"},
                "old_kernel": {"fcntl": "EINVAL", "kcmp": "ENOSYS"}, "kcmp_different": {"fcntl": "EINVAL", "kcmp": "DIFFERENT"},
                "other_arch": {"fcntl": "EINVAL", "kcmp": "UNSUPPORTED_ARCH"}}
    assert guest["queue_fd_identity"](5) == expected[case]
    assert closed == ([] if case == "fd_limit" else [6])
    assert calls == ([(312, 91, 91, 0, 5, 6)] if case in {"kcmp", "kcmp_different", "blocked", "old_kernel"} else [])


@pytest.mark.parametrize("fault", ["none", "old_sender", "missing_end", "wrong_scope", "wrong_call", "unsigned_end",
                                    "wrong_owner", "python_method", "nonempty_regions"])
def test_guest_exercises_challenged_recorder_and_empty_native_receiver_query(fault):
    tree = ast.parse(qualification.GUEST)
    helpers = [f for f in tree.body if isinstance(f, ast.FunctionDef) and f.name in {"require", "exercise_capture"}]
    expected_query = []
    class TransferEngine:
        def pilot_receiver_regions(self, room, rank, ranges):
            assert [room, rank, ranges] == [211, 4, []]
            expected_query.append(True)
            return ["unexpected"] if fault == "nonempty_regions" else []
    TransferEngine.__module__ = "elsewhere" if fault == "wrong_owner" else "mooncake.engine"
    method = TransferEngine.pilot_receiver_regions
    if fault == "old_sender":
        del TransferEngine.pilot_receiver_regions
    def begin(room, rank, component):
        assert (room, rank, component) == (211, 4, 0)
    def end(status):
        assert status == -1
        rows = [["begin", 17, 211, 4, 0], ["end", 17, -1]]
        if fault == "wrong_scope":
            rows[0][2] += 1
        if fault == "wrong_call":
            rows[1][1] += 1
        if fault == "unsigned_end":
            rows[1][2] = 2**64-1
        return rows[:1] if fault == "missing_end" else rows
    module = SimpleNamespace(__name__="mooncake.engine", TransferEngine=TransferEngine, pilot_rdma_begin=begin, pilot_rdma_end=end)
    native = inspect if fault == "python_method" else SimpleNamespace(isbuiltin=lambda func: func is method)
    context = {"json": json, "inspect": native}
    exec(compile(ast.Module(helpers, type_ignores=[]), "<rdma-qualification-guest>", "exec"), context)
    challenge = f"{211:016x}0c" + "0"*14
    if fault == "none":
        context["exercise_capture"](module, challenge)
    else:
        with pytest.raises(SystemExit):
            context["exercise_capture"](module, challenge)
    assert bool(expected_query) == (fault in {"none", "nonempty_regions"})


@pytest.mark.parametrize("fault", ["approval", "old_profile", "wrong_library", "broader_devices", "start_lost", "create_lost", "unconfirmed_restore"])
def test_qualification_rejects_changes_and_recovers_original_container(qualification_site, fault):
    backend, scope, vf, grant, folders, daemon, _, controls = qualification_site
    if fault == "approval":
        grant["expires_at"] = int(time.time()) - 1
        (folders["rdma-runtime-approved"] / (scope[0] + ".json")).write_text(json.dumps(grant))
    elif fault == "old_profile":
        owner = folders["docker-approved"] / (scope[0] + ".json")
        original = json.loads(owner.read_bytes())
        del original["purpose"]
        owner.write_text(json.dumps(original))
    elif fault == "wrong_library":
        controls["loaded"] = "0" * 64
    elif fault == "broader_devices":
        daemon.modify = lambda row: row["HostConfig"].update(Privileged=True)
    elif fault in {"start_lost", "create_lost"}:
        daemon.fail = {"start_lost": "after-start", "create_lost": "after-create"}[fault]
    else:
        original = backend.docker
        def unavailable(args):
            if args[:2] == ["container", "rm"]:
                raise ValueError("temporarily unavailable")
            return original(args)
        backend.docker = unavailable
    with pytest.raises(ValueError):
        qualification.qualify(backend, *scope)
    if fault in {"approval","old_profile"}:
        assert not daemon.removed and not daemon.started and not (backend.state / "rdma-runtime-runs").exists()
        return
    if fault == "unconfirmed_restore":
        assert len(daemon.rows) == 2
        backend.docker = original
    status = qualification.qualify(backend, *scope, recover=True)
    assert status["restored"] and status["library_observed"] is (fault == "unconfirmed_restore")
    assert set(daemon.rows) == {vf["container_id"]} and len(daemon.removed) == 1


def test_fixed_guest_requires_its_original_executable_file_mapping(tmp_path):
    code = ast.parse(qualification.GUEST)
    helpers = [f for f in code.body if isinstance(f, ast.FunctionDef)]
    namespace = {"os": os}
    exec(compile(ast.Module(helpers, type_ignores=[]), "<rdma-qualification-guest>", "exec"), namespace)
    check = namespace["verify_mapping"]
    if sys.platform == "linux" and Path("/proc/self/maps").is_file():
        import _ssl

        extension = Path(_ssl.__file__).resolve()
        with extension.open("rb") as handle:
            check(extension, handle, os.fstat(handle.fileno()))
    path = tmp_path / "original extension.so"
    path.write_bytes(b"fixture for file identity")
    with path.open("rb") as handle:
        before = os.fstat(handle.fileno())
        namespace["os"] = SimpleNamespace(fstat=os.fstat, fsencode=os.fsencode, path=os.path,
                                          major=lambda _: 8, minor=lambda _: 1)
        encoded_path = os.fsencode(path)
        def mapping(flags=b"r-xp", inode=before.st_ino, filename=encoded_path, device=b"08:01"):
            return b"400000-401000 " + flags + b" 00000000 " + device + b" " + str(inode).encode() + b" " + filename + b"\n"
        def maps(filename, mode):
            assert (filename, mode) == ("/proc/self/maps", "rb")
            return io.BytesIO(sample)
        namespace["open"] = maps
        sample = mapping() + mapping(b"rw-p")
        check(path, handle, before)
        for invalid in (mapping(b"r--p"), mapping(inode=before.st_ino+1), mapping(filename=b"/other.so"),
                        mapping(device=b"00:02"), mapping(filename=encoded_path + b" (deleted)"),
                        mapping() + mapping(filename=encoded_path + b" (deleted)"),
                        mapping() + mapping(filename=b"/other/" + encoded_path.rsplit(b"/",1)[-1]),
                        mapping() + mapping(b"rwxp"), b"x"*4194305):
            sample = invalid
            with pytest.raises(SystemExit) as rejected:
                check(path, handle, before)
            assert rejected.value.code == 2


def test_packaged_qualification_reports_missing_original_without_creating_journal(tmp_path):
    runtime = tmp_path / "site.pyz"
    export_site_runtime(runtime)
    for action in ("qualify-rdma-runtime", "restore-rdma-runtime"):
        args = [sys.executable, "-I", "-S", "-B", str(runtime), action, "--state-dir", str(tmp_path),
                "--task-id", "a"*32, "--plan-digest", "b"*64, "--run-id", "c"*32]
        result = subprocess.run(args, cwd=tmp_path, capture_output=True, text=True, timeout=15)
        assert result.returncode == 1 and not result.stderr
        assert json.loads(result.stdout) == {"scope": "isolated_rdma_qualification_process", "status": "unconfirmed",
                                              "observed_model_process": False, "request_transport_verified": False}
    assert set(tmp_path.iterdir()) == {runtime}
