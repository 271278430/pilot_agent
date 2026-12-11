import argparse
import hashlib
import json
import os
import re
import stat
import subprocess
import time
from itertools import islice
from pathlib import Path

from .pd_site_docker import HEX32, HEX64, _docker, _inspect, _match, _private, _read, _restricted
from .pd_site_runtime import observe_runtime, runtime_watch
from .rdma_topology import sender_vf_profile, validate_verbs


def approved_profile(state, task_id, plan_digest):
    if not _match(task_id, HEX32) or not _match(plan_digest, HEX64):
        raise ValueError("Invalid reviewed task identity")
    folder = Path(state).absolute() / "rdma-approved"
    _private(folder.parent, directory=True)
    _private(folder, directory=True)
    profile = _read(folder / (task_id + ".json"), root_owned=True)
    keys = {"task_id", "plan_digest", "role", "daemon_id", "container_id", "image_digest", "started_at", "namespace", "verbs"}
    if (not isinstance(profile, dict) or set(profile) != keys or profile["task_id"] != task_id
            or profile["plan_digest"] != plan_digest or profile["role"] not in {"prefill", "decode"}
            or not _match(profile["daemon_id"], r"[A-Za-z0-9:-]{1,128}") or not _match(profile["container_id"], HEX64)
            or not _match(profile["image_digest"], "sha256:" + HEX64)
            or not _match(profile["started_at"], r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?Z")):
        raise ValueError("Invalid original holder enrollment")
    validate_verbs(profile["namespace"], profile["verbs"])
    return profile


def namespace_generation(pins):
    parent = Path("/run/netns")
    handle = parent / pins["name"]
    directory, info = parent.lstat(), handle.lstat()
    if (not stat.S_ISDIR(directory.st_mode) or not stat.S_ISREG(info.st_mode)
            or any(item.st_uid != 0 or item.st_mode & 0o022 for item in (directory, info))
            or parent.resolve(strict=True) != parent or Path("/proc/sys/kernel/random/boot_id").read_text().strip() != pins["boot_id"]
            or (info.st_dev, info.st_ino) != (pins["device"], pins["inode"])
            or os.path.samestat(info, Path("/proc/self/ns/net").stat())):
        raise ValueError("Original isolated namespace unavailable")
    return [info.st_dev, info.st_ino]


def holder_generation(docker, profile, ns):
    row = _inspect(docker, "container", profile["container_id"])
    host, config, state = row["HostConfig"], row["Config"], row["State"]
    if (row["Image"] != profile["image_digest"] or state.get("Running") is not True or state.get("Status") != "running"
            or state.get("Paused") or state.get("Restarting") or state.get("StartedAt") != profile["started_at"]
            or type(state.get("Pid")) is not int or state["Pid"] < 1 or host.get("Runtime") != "runc"
            or host.get("NetworkMode") != "none" or not _restricted(row, require_auto_remove=False)
            or any(host.get(k) for k in ("Devices", "Mounts", "Tmpfs", "GroupAdd", "VolumesFrom", "DeviceCgroupRules"))
            or row.get("Mounts") or config.get("Volumes") or not _match(config.get("User"), r"[1-9][0-9]*(?::[1-9][0-9]*)?")):
        raise ValueError("Holder generation or isolation differs")
    pid = state["Pid"]
    observed = observe_runtime({"init_pid": pid, "role_pids": [pid]}, ns)
    if observed["container_id"] != profile["container_id"]:
        raise ValueError("Holder process differs from Docker")
    return pid, observed["runtime_sha256"]


def verify_sysfs(pid):
    with Path(f"/proc/{pid}/mountinfo").open("rb") as stream:
        data = stream.read(131073)
    if len(data) > 131072:
        raise ValueError("Unable to verify holder sysfs mounts")
    roots = []
    for line in data.decode("ascii").splitlines():
        before, after = line.split(" - ")
        fields = before.split()
        target = fields[4]
        if target == "/sys":
            roots.append((fields[3], after.split()[0]))
        if (target == "/sys/class" or any(target == p or target.startswith(p + "/")
                for p in ("/sys/class/infiniband", "/sys/class/infiniband_verbs")) or target == "/sys/devices"
                or target.startswith("/sys/devices/") and not target.startswith("/sys/devices/virtual/")):
            raise ValueError("Holder sysfs devices are shadowed")
    if roots != [("/", "sysfs")]:
        raise ValueError("Holder has no original kernel sysfs")


def directory_entries(path, limit):
    entries = list(islice(path.iterdir(), limit + 1))
    if len(entries) > limit:
        raise ValueError("RDMA inventory exceeds observation limit")
    return entries


def verify_devices(profile, sys_class, device_root):
    hcas, verbs = profile["namespace"]["hcas"], profile["verbs"]
    actual = directory_entries(sys_class / "infiniband", 128)
    endpoints = directory_entries(sys_class / "infiniband_verbs", 256)
    if {p.name for p in actual} != set(hcas) or {p.name for p in endpoints if re.fullmatch(r"uverbs[0-9]+", p.name)} != {v["name"] for v in verbs.values()}:
        raise ValueError("Holder exposes a different HCA or verbs inventory")
    if device_root.resolve(strict=True) != device_root:
        raise ValueError("Untrusted character device directory")
    for name, selected in hcas.items():
        hca = sys_class / "infiniband" / name
        device = hca / "device"
        if Path(os.readlink(device)).name != selected["pci"] or not (device / "physfn").is_symlink():
            raise ValueError("HCA does not resolve to the allocated VF")
        vf = [p for p in directory_entries(device / "physfn", 2048) if re.fullmatch(r"virtfn[0-9]+", p.name)
              and p.is_symlink() and p.samefile(device)]
        port = hca / "ports" / str(selected["port"])
        if len(vf) != 1 or port.joinpath("state").read_text().strip() != "4: ACTIVE":
            raise ValueError("VF generation or port is unavailable")
        approved = verbs[name]
        endpoint = sys_class / "infiniband_verbs" / approved["name"]
        node = (device_root / approved["name"]).lstat()
        if (not stat.S_ISCHR(node.st_mode) or endpoint.joinpath("ibdev").read_text().strip() != name
                or endpoint.joinpath("dev").read_text().strip() != approved["major_minor"]
                or f"{os.major(node.st_rdev)}:{os.minor(node.st_rdev)}" != approved["major_minor"]):
            raise ValueError("Original HCA character device differs")


def observe_sender_vf(binding):
    role = binding["scope"]["role"]
    profile = binding["rdma_receiver_vf" if role == "decode" else "rdma_sender_vf"]
    expected = sender_vf_profile(profile)
    ns, identity = binding["engine_netns"], binding["engine_identity"]
    deadline = time.monotonic() + min(8, binding["lease_deadline"] - time.time())
    ranks = binding["rank_pids"]
    if (role not in {"prefill", "decode"} or not _match(binding.get("native_elf_sha256"), HEX64) or expected["path"]["netns"] != ns
            or type(ranks) is not list or not 1 <= len(ranks) <= 8 or any(type(pid) is not int or pid < 1 for pid in ranks)
            or len(set(ranks)) != len(ranks) or binding["route_pid"] in ranks or set(binding["engine_watch"]["role_pids"]) != {binding["route_pid"], *ranks}):
        raise ValueError("Model namespace differs from its registered VF")
    with runtime_watch(binding["engine_watch"], ns) as current:
        if time.monotonic() >= deadline or current() != identity or namespace_generation(profile["namespace"]) != ns:
            raise ValueError("Original model process or VF is unavailable")
        for pid in ranks:
            if time.monotonic() >= deadline:
                raise ValueError("Model device inspection timed out")
            verify_sysfs(pid)
            verify_devices(profile, Path(f"/proc/{pid}/root/sys/class"), Path("/dev/infiniband"))
        if (current() != identity or namespace_generation(profile["namespace"]) != ns
                or time.monotonic() >= deadline or time.time() >= binding["lease_deadline"]):
            raise ValueError("Model process or VF changed during inspection")
    return expected


def single_container(docker, profile, ns, *, created_member=None, model_members=None):
    members = model_members or {}
    ids = docker(["container", "ls", "-aq", "--no-trunc"]).splitlines()
    if (not 1 <= len(ids) <= 256 or len(set(ids)) != len(ids) or any(not _match(value, HEX64) for value in ids)
            or profile["container_id"] not in ids or created_member is not None
            and (members or created_member == profile["container_id"] or created_member not in ids)
            or len(members) > 2 or profile["container_id"] in members or not set(members) <= set(ids)):
        raise ValueError("Incomplete Docker namespace inventory")
    seen = []
    holder_name = _inspect(docker, "container", profile["container_id"])["Name"].lstrip("/")
    for start in range(0, len(ids), 32):
        batch = ids[start:start + 32]
        fields = "[{{json .Id}},{{json .State.Running}},{{json .State.Pid}},{{json .State.StartedAt}},{{json .HostConfig.NetworkMode}}]"
        rows = [json.loads(line) for line in docker(["container", "inspect", "--format", fields, *batch]).splitlines()]
        if len(rows) != len(batch) or any(type(r) is not list or len(r) != 5 for r in rows) or {r[0] for r in rows} != set(batch):
            raise ValueError("Incomplete container identities")
        for container, running, pid, started, mode in rows:
            if type(running) is not bool or type(mode) is not str:
                raise ValueError("Incomplete Docker namespace observations")
            if container == profile["container_id"]:
                continue
            if created_member is not None and container == created_member:
                if running or pid != 0 or mode != "container:" + profile["container_id"]:
                    raise ValueError("Qualification container differs from its pre-start binding")
                continue
            if container in members:
                member = members[container]
                if mode != "container:" + profile["container_id"]:
                    raise ValueError("Model component left the registered holder")
                if member is None:
                    if running or pid != 0:
                        raise ValueError("Model component already started")
                elif (not running or (pid, started) != (member["pid"], member["started_at"])
                      or observe_runtime({"init_pid": pid, "role_pids": [pid]}, ns)
                      != {"container_id": container, "runtime_sha256": member["runtime_sha256"]}):
                    raise ValueError("Model component process generation differs")
                continue
            if mode.startswith("container:"):
                target = mode.partition(":")[2].lstrip("/")
                if target == holder_name or (_match(target, r"[a-f0-9]{1,64}") and profile["container_id"].startswith(target)):
                    raise ValueError("A separate Docker container references the holder")
            if running:
                if type(pid) is not int or pid < 1:
                    raise ValueError("Unable to identify another Docker container")
                info = Path(f"/proc/{pid}/ns/net").stat()
                if [info.st_dev, info.st_ino] == ns:
                    raise ValueError("A separate Docker container shares the namespace")
            seen.append([container, pid, started, running, mode])
    return sorted(seen)


def check_holder(state, task_id, plan_digest, *, docker=_docker, created_member=None, model_members=None):
    steps = ("site_profile", "docker_daemon", "named_namespace", "holder_generation", "docker_namespace_consumers", "vf_character_devices", "generation_rechecked")
    result = {"checks": dict.fromkeys(steps, False), "scope": "registered_docker_holder",
              "consumer_scope": "registered_docker_daemon", "ready_for_execution": False,
              "request_transport_verified": False}
    def mark(key, fn, *args):
        result["missing"] = key
        value = fn(*args)
        result["checks"][key] = True
        return value

    try:
        profile = mark(steps[0], approved_profile, state, task_id, plan_digest)
        result.update(task_id=task_id, plan_digest=plan_digest, role=profile["role"])
        def daemon():
            if docker(["info", "--format", "{{.ID}}"]) != profile["daemon_id"]:
                raise ValueError("Original Docker daemon unavailable")
        mark(steps[1], daemon)
        ns = mark(steps[2], namespace_generation, profile["namespace"])
        pid, generation = mark(steps[3], holder_generation, docker, profile, ns)
        def inventory():
            if model_members is not None:
                return single_container(docker, profile, ns, model_members=model_members)
            return single_container(docker, profile, ns, created_member=created_member) if created_member else single_container(docker, profile, ns)
        others = mark(steps[4], inventory)
        sys_class = Path(f"/proc/{pid}/root/sys/class")
        devices = Path("/dev/infiniband")
        def device_check():
            verify_sysfs(pid)
            verify_devices(profile, sys_class, devices)
        mark(steps[5], device_check)
        result["missing"] = steps[6]
        daemon()
        if (approved_profile(state, task_id, plan_digest) != profile or namespace_generation(profile["namespace"]) != ns
                or holder_generation(docker, profile, ns) != (pid, generation) or inventory() != others):
            raise ValueError("Holder enrollment or namespace consumers changed")
        device_check()
        if holder_generation(docker, profile, ns) != (pid, generation):
            raise ValueError("Holder changed during device confirmation")
        result["checks"][steps[6]] = True
        del result["missing"]
        result["profile_sha256"] = hashlib.sha256(json.dumps(profile, sort_keys=True, allow_nan=False).encode()).hexdigest()
        result["runtime_sha256"] = generation
        result["vf_count"] = len(profile["verbs"])
    except FileNotFoundError:
        result["reason"] = "not_found"
    except PermissionError:
        result["reason"] = "not_readable"
    except (TimeoutError, subprocess.TimeoutExpired):
        result["reason"] = "timed_out"
    except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError):
        result["reason"] = "unverified_or_changed"
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description="Read-only inspection of a site-assigned RDMA Docker holder and approved VF character devices.",
        epilog="Supply the root-owned STATE/rdma-approved/TASK_ID.json with task_id, plan_digest, role, daemon_id, container_id, "
               "image_digest, started_at, the registered namespace (name, boot_id, device, inode, hcas), and verbs keyed by HCA "
               "(name and major_minor). Use the Docker container ID and original StartedAt. Each HCA entry gives pci and port.")
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--task-id", required=True)
    parser.add_argument("--plan-digest", required=True)
    args = parser.parse_args(argv)
    result = check_holder(args.state_dir, args.task_id, args.plan_digest)
    print(json.dumps(result, allow_nan=False))
    if "missing" in result:
        raise SystemExit(1)
