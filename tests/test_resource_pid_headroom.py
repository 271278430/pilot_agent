import copy
import hashlib
import io
import json
import os
import shlex
import sys
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from types import SimpleNamespace

import pytest

from pilot_infra.resource_pid import sample_pid_headroom
from pilot_infra.resource_probe import pid_headroom, probe_machine, probe_program
from pilot_infra.resource_transport import ResourceTransport


def headroom_observation(prior):
    target = prior["pid_target"]
    leaf = PurePosixPath(target["cgroup_path"])
    ancestors = [
        {"path": str(path), "device": target["cgroup_device"], "inode": index + 1,
         "current": None if str(path) == "/" else 100,
         "maximum": None if str(path) == "/" else 1000}
        for index, path in enumerate(leaf.parents)
    ]
    return {
        "schema_version": 1, "scope": "whole-machine",
        "identity": {"machine_fingerprint": target["machine_identity"]},
        "pid_headroom": {
            "schema_version": 1, "status": "observed", "target": dict(target),
            "host": {"machine_identity": target["machine_identity"], "boot_id": target["boot_id"],
                     "pid_namespace": "pid:[4026531836]", "cgroup_namespace": "cgroup:[4026531835]",
                     "tasks": 500, "threads_max": 4096, "pid_max": 32768},
            "cgroup_mount": {"root": "/", "mountpoint": "/sys/fs/cgroup", "filesystem": "cgroup2",
                             "device": target["cgroup_device"]},
            "pids_enabled_for_children": True, "ancestors": ancestors,
            "available": 900 if len(ancestors) > 1 else 3596,
        },
    }


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(str(value) + "\n", encoding="ascii")


@pytest.fixture
def tree(tmp_path, monkeypatch):
    proc, cgroups, machine = tmp_path / "proc", tmp_path / "cgroups", tmp_path / "machine-id"
    group = cgroups / "system.slice/docker.slice"
    write(group / "pids.current", 120)
    write(group / "pids.max", 1024)
    write(group / "cgroup.subtree_control", "cpu io pids")
    write(group.parent / "pids.current", 400)
    write(group.parent / "pids.max", 1150)
    write(proc / "loadavg", "0.21 0.11 0.01 3/1200 1234")
    write(proc / "sys/kernel/threads-max", 9000)
    write(proc / "sys/kernel/pid_max", 32768)
    write(machine, "f" * 32)
    boot = "00000000-0000-4000-8000-000000000001"
    write(proc / "sys/kernel/random/boot_id", boot)
    device = cgroups.stat().st_dev
    if not hasattr(os, "makedev"):
        monkeypatch.setattr(os, "makedev", lambda major, minor: minor if major == 0 else None, raising=False)
        encoding = f"0:{device}"
    else:
        encoding = f"{os.major(device)}:{os.minor(device)}"
    mountinfo = (f"12 1 {encoding} / /proc rw - proc proc rw\n"
                 f"17 1 {encoding} / /sys/fs/cgroup rw - cgroup2 cgroup rw")
    write(proc / "self/mountinfo", mountinfo)
    links = {proc / "self/ns/pid": "pid:[4026531836]", proc / "self/ns/cgroup": "cgroup:[4026531835]"}
    original = os.readlink

    def readlink(path, *args, **kwargs):
        if isinstance(path, Path) and path in links:
            return links[path]
        return original(path, *args, **kwargs)

    monkeypatch.setattr(os, "readlink", readlink)
    target = {"container_id": "c" * 64, "cgroup_path": "/system.slice/docker.slice/docker-" + "c" * 64 + ".scope",
              "cgroup_device": device, "boot_id": boot, "machine_identity": hashlib.sha256(("f" * 32).encode()).hexdigest(),
              "task_id": "a" * 32, "job_id": "b" * 32, "failure_log_sha256": "d" * 64}
    prior = {"pid_target": target, **{k: target[k] for k in ("task_id", "job_id", "failure_log_sha256")}}

    def observe():
        return {**headroom_observation(prior),
                "pid_headroom": sample_pid_headroom(target, proc=proc, cgroups=cgroups, machine_id_file=machine)}

    return SimpleNamespace(proc=proc, cgroups=cgroups, parent=group, machine=machine, target=target, prior=prior,
                           observe=observe, mountinfo=mountinfo, links=links)


def test_bound_parent_and_all_ancestors_of_cleaned_up_container(tree):
    obs = tree.observe()
    census = obs["pid_headroom"]
    assert census["status"] == "observed", census
    assert [row["path"] for row in census["ancestors"]] == ["/system.slice/docker.slice", "/system.slice", "/"]
    assert census["ancestors"][-1]["maximum"] is None and census["ancestors"][-1]["current"] is None
    assert census["host"]["tasks"] == 1200 and census["available"] == 750
    assert pid_headroom({**obs, "process_count": 1, "processes": []}, tree.prior, 750)
    assert not pid_headroom(obs, tree.prior, 751)
    write(tree.parent / "pids.max", "max")
    write(tree.parent.parent / "pids.max", "max")
    write(tree.cgroups / "pids.current", 900)
    write(tree.proc / "sys/kernel/pid_max", 1850)
    unlimited = tree.observe()
    assert unlimited["pid_headroom"]["available"] == 649
    assert pid_headroom(unlimited, tree.prior, 640, previous=obs)
    write(tree.proc / "sys/kernel/threads-max", 1839)
    assert not pid_headroom(tree.observe(), tree.prior, 640)
    write(tree.parent.parent / "pids.max", 400)
    assert tree.observe()["pid_headroom"]["available"] == 0


@pytest.mark.parametrize("fault", [
    "machine", "boot", "device", "leaf", "alias", "traversal", "controller", "missing_current", "bad_max",
    "bad_load", "oversized", "pid_namespace", "cgroup_namespace", "subtree_mount", "root_limit", "overmount",
    "proc_overlay", "proc_device", "missing_parent", "controller_generation", "limit_changed", "symlink", "bind_source",
    "impossible_parent_count", "impossible_host_count", "no_machine_identity", "recreated_parent",
])
def test_unverifiable_target_or_kernel_hierarchy_is_unavailable(tree, monkeypatch, fault):
    if fault == "machine":
        tree.target["machine_identity"] = "a" * 64
    elif fault == "boot":
        write(tree.proc / "sys/kernel/random/boot_id", "00000000-0000-4000-8000-000000000002")
    elif fault == "device":
        tree.target["cgroup_device"] += 1
    elif fault == "leaf":
        tree.target["container_id"] = "e" * 64
    elif fault in {"alias", "traversal"}:
        tree.target["cgroup_path"] = ("/." if fault == "alias" else "/other/..") + tree.target["cgroup_path"]
    elif fault == "controller":
        write(tree.parent / "cgroup.subtree_control", "cpu io")
    elif fault == "missing_current":
        (tree.parent / "pids.current").unlink()
    elif fault == "bad_max":
        write(tree.parent / "pids.max", "+777")
    elif fault == "bad_load":
        write(tree.proc / "loadavg", "0 0 0 1200 35")
    elif fault == "oversized":
        write(tree.proc / "loadavg", "0" * 4097)
    elif fault in {"pid_namespace", "cgroup_namespace"}:
        name = fault.split("_")[0]
        tree.links[tree.proc / f"self/ns/{name}"] = f"{name}:[12345]"
    elif fault == "subtree_mount":
        write(tree.proc / "self/mountinfo", tree.mountinfo.replace("/ /sys/fs/cgroup", "/delegated /sys/fs/cgroup"))
    elif fault == "root_limit":
        write(tree.cgroups / "pids.max", "max")
    elif fault in {"overmount", "proc_overlay", "bind_source"}:
        point = {"overmount": "/sys/fs/cgroup/system.slice", "proc_overlay": "/proc/loadavg",
                 "bind_source": "/sys/fs/cgroup/system.slice/docker.slice/pids.current"}[fault]
        write(tree.proc / "self/mountinfo", tree.mountinfo + f"\n18 12 0:7 / {point} rw - tmpfs tmpfs rw")
    elif fault == "proc_device":
        write(tree.proc / "self/mountinfo", tree.mountinfo.replace(tree.mountinfo.split()[2], "0:0", 1))
    elif fault == "missing_parent":
        tree.target["cgroup_path"] = tree.target["cgroup_path"].replace("/docker.slice/", "/other.slice/")
    elif fault == "impossible_parent_count":
        write(tree.parent.parent / "pids.current", 119)
    elif fault == "impossible_host_count":
        write(tree.proc / "loadavg", "0.2 0.2 0.2 1/119 120")
    elif fault == "no_machine_identity":
        write(tree.machine, "")
    elif fault == "recreated_parent":
        path_lstat = Path.lstat
        checks = []

        def recreate(path):
            if path == tree.cgroups / "pids.max":
                checks.append(path)
                if len(checks) == 2:
                    tree.parent.rename(tree.parent.with_name("retired"))
                    write(tree.parent / "pids.current", 120)
                    write(tree.parent / "pids.max", 1024)
                    write(tree.parent / "cgroup.subtree_control", "pids")
            return path_lstat(path)

        monkeypatch.setattr(Path, "lstat", recreate)
    elif fault in {"controller_generation", "limit_changed"}:
        path_open = Path.open
        opened = []

        def changed(path, *args, **kwargs):
            if path == tree.parent / "pids.max" and args == ("rb",):
                opened.append(path)
                if len(opened) == 2:
                    with path_open(path, "w", encoding="ascii") as stream:
                        stream.write("800")
                    if fault == "controller_generation":
                        write(tree.parent / "cgroup.subtree_control", "cpu")
            return path_open(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", changed)
    elif fault == "symlink":
        alternate = tree.parent.with_name("other")
        tree.parent.rename(alternate)
        try:
            tree.parent.symlink_to(alternate, target_is_directory=True)
        except OSError as error:
            pytest.skip(f"symlink unavailable on this filesystem: {error}")
    obs = tree.observe()
    assert obs["pid_headroom"]["status"] == "unavailable" and obs["pid_headroom"]["reason"]
    assert not pid_headroom(obs, tree.prior, 640)


def test_two_readings_keep_busier_counters(tree, monkeypatch):
    path_open = Path.open
    readings = {}
    values = {tree.parent / "pids.current": 5, tree.proc / "loadavg": "0.1 0.2 0.1 1/2200 2201"}

    def varying(path, *args, **kwargs):
        if path in values and args == ("rb",):
            readings[path] = readings.get(path, 0) + 1
            if readings[path] == 2:
                write(path, values[path])
        return path_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", varying)
    observation = tree.observe()
    census = observation["pid_headroom"]
    assert census["ancestors"][0]["current"] == 120 and census["host"]["tasks"] == 2200
    assert pid_headroom(observation, tree.prior, 640)


@pytest.mark.parametrize("fault", [
    "archive", "boot", "machine", "target_alias", "target_device", "wrong_host", "source", "mount", "controller",
    "missing_ancestor", "wrong_parent", "duplicate_inode", "bool_inode", "bool_device", "bool_current",
    "forged_available", "overstated_max", "host_pressure", "stale_tasks", "bad_limit", "previous_generation",
    "bad_root", "legacy", "bool_target", "wrong_namespace",
])
def test_host_recomputes_headroom_and_verifies_evidence_binding(tree, fault):
    prior = copy.deepcopy(tree.prior)
    previous = headroom_observation(prior)
    obs = copy.deepcopy(previous)
    value = obs["pid_headroom"]
    limit = 640
    if fault == "archive":
        prior["failure_log_sha256"] = "f" * 64
    elif fault in {"boot", "machine", "target_alias", "target_device"}:
        key, replacement = {
            "boot": ("boot_id", "00000000-0000-4000-8000-000000000002"),
            "machine": ("machine_identity", "b" * 64), "target_alias": ("cgroup_path", "/./" + tree.target["container_id"]),
            "target_device": ("cgroup_device", tree.target["cgroup_device"] + 1),
        }[fault]
        value["target"][key] = replacement
    elif fault == "wrong_host":
        obs["identity"]["machine_fingerprint"] = "c" * 64
    elif fault == "source":
        obs["scope"] = "partial"
    elif fault == "mount":
        value["cgroup_mount"]["root"] = "/delegated"
    elif fault == "controller":
        value["pids_enabled_for_children"] = 1
    elif fault == "missing_ancestor":
        value["ancestors"].pop(1)
    elif fault == "wrong_parent":
        value["ancestors"][0]["path"] = "/sibling"
    elif fault in {"duplicate_inode", "bool_inode", "bool_device", "bool_current"}:
        field = fault.split("_")[1]
        value["ancestors"][0][field] = value["ancestors"][1]["inode"] if fault == "duplicate_inode" else True
    elif fault == "forged_available":
        value["available"] += 1
    elif fault == "overstated_max":
        value["ancestors"][1]["maximum"] = 600
    elif fault == "host_pressure":
        value["host"]["tasks"] = value["host"]["threads_max"] - 1
    elif fault == "stale_tasks":
        value["host"]["tasks"] = True
    elif fault == "bad_limit":
        limit = True
    elif fault == "previous_generation":
        value["ancestors"][1]["inode"] = 9876
    elif fault == "bad_root":
        value["ancestors"][-1]["maximum"] = "max"
    elif fault == "legacy":
        del obs["pid_headroom"]
    elif fault == "bool_target":
        value["target"]["cgroup_device"] = True
    elif fault == "wrong_namespace":
        value["host"]["pid_namespace"] = "pid:[9]"
    assert not pid_headroom(obs, prior, limit, previous=previous)


def test_fixed_program_and_transport_hold_target_in_stdin(tree, tmp_path, monkeypatch):
    captured = {}
    payload = json.dumps({"schema_version": 1, "scope": "whole-machine"}).encode()

    class Channel:
        eof_received = True
        closed = False

        def exec_command(self, command):
            captured["command"] = shlex.split(command)

        def settimeout(self, timeout):
            assert timeout > 0

        def sendall(self, data):
            captured["data"] = data

        def shutdown_write(self):
            captured["eof"] = True

        def recv_ready(self):
            return "read" not in captured

        def recv(self, size):
            captured["read"] = True
            return payload

        def recv_stderr_ready(self):
            return False

        def exit_status_ready(self):
            return True

        def recv_exit_status(self):
            return 0

        def close(self):
            self.closed = True

    @contextmanager
    def connect(_):
        yield SimpleNamespace(open_session=lambda timeout: Channel())

    transport = ResourceTransport(tmp_path)
    monkeypatch.setattr(transport, "connect", connect)
    result = transport.observe({"connection": {"transport": "ssh"}}, pid_target=tree.target)
    assert result["pid_headroom"] == {"status": "unavailable", "reason": "missing_pid_observation"}
    assert json.loads(captured["data"]) == tree.target and captured["eof"]
    assert captured["command"] == ["python3", "-c", probe_program(targeted=True)]
    assert tree.target["container_id"] not in captured["command"][2]
    monkeypatch.setattr("subprocess.run", lambda *_args, **_kw: SimpleNamespace(returncode=1, stdout="", stderr=""))
    monkeypatch.setattr("shutil.which", lambda _: None)
    stream = io.StringIO()
    monkeypatch.setattr(sys, "stdin", io.StringIO("{}"))
    monkeypatch.setattr(sys, "stdout", stream)
    exec(compile(captured["command"][2], "fixed-probe", "exec"), {})
    assert json.loads(stream.getvalue())["pid_headroom"] == {"status": "unavailable", "reason": "invalid_pid_target"}
    program, _ = captured["command"][2].rsplit("import json,sys\n", 1)
    node = {}
    exec(compile(program, "fixed-node-functions", "exec"), node)
    sampled = node["sample_pid_headroom"](tree.target, proc=tree.proc, cgroups=tree.cgroups, machine_id_file=tree.machine)
    assert pid_headroom({**headroom_observation(tree.prior), "pid_headroom": sampled}, tree.prior, 640)
    assert "pid_headroom" not in probe_machine()
    assert "pid_headroom" not in probe_machine(accelerators_only=True, pid_target=tree.target)
    captured.clear()
    transport.observe({"connection": {"transport": "ssh"}}, pid_target={"cgroup_path": ";" * 10000})
    assert captured["data"] == b"{}"


def test_explicit_docker_parent_freezes_actual_tree_and_rechecks_at_start(tree, monkeypatch):
    from pilot_infra import fleet_worker as node
    from pilot_infra.resource_contracts import Authority

    parent = "/system.slice/docker.slice"
    def sample(target):
        return sample_pid_headroom(target, proc=tree.proc, cgroups=tree.cgroups, machine_id_file=tree.machine)
    current = sample({"docker_parent": parent})
    identity = tree.target["machine_identity"]
    binding = node.deployment_pid_binding(current, 740, identity)
    assert binding and binding["docker_parent"] == parent
    assert node.deployment_pid_binding(current, 751, identity) is None
    assert node.deployment_pid_binding(current, 740, "a" * 64) is None
    assert node.docker_parent_path("lab-worker.slice") == "/lab.slice/lab-worker.slice"
    assert node.docker_parent_path("system.slice") == "/system.slice"
    for bad in ["../../unknown", "/docker/../lab", "/mount//test", "system.slice/", "root --arg"]:
        with pytest.raises(ValueError):
            Authority(deployment_pid_parent=bad)
    req = {"limits": {"pid_limit": 740}, "pid_limit_grant_id": "a" * 32, "boot_id": binding["boot_id"],
           "machine_identity": identity, "deployment_pid_binding": binding}
    obj = {"State": {"Status": "created"}, "HostConfig": {"CgroupParent": parent, "PidsLimit": 740}}
    monkeypatch.setattr(node, "sample_pid_headroom", sample)
    monkeypatch.setattr(node, "docker", lambda args: SimpleNamespace(stdout="cgroupfs"))
    node.check_launch_pid_parent(req, obj)
    for changed in [{"CgroupParent": "/another"}, {"PidsLimit": 741}]:
        with pytest.raises(ValueError):
            node.check_launch_pid_parent(req, {**obj, "HostConfig": {**obj["HostConfig"], **changed}})
    write(tree.parent.parent / "pids.current", 420)
    with pytest.raises(ValueError, match="headroom"):
        node.check_launch_pid_parent(req, obj)
    write(tree.parent.parent / "pids.current", 400)
    tree.parent.rename(tree.parent.with_name("retired"))
    for member, value in (("cgroup.subtree_control", "pids"), ("pids.max", 1024), ("pids.current", 120)):
        write(tree.parent / member, value)
    with pytest.raises(ValueError, match="identity"):
        node.check_launch_pid_parent(req, obj)
    monkeypatch.setattr(node, "docker", lambda args: SimpleNamespace(stdout="systemd"))
    with pytest.raises(ValueError, match="Created container"):
        node.check_launch_pid_parent(req, obj)
