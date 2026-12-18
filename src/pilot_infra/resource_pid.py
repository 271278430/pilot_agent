"""Read-only cgroup v2 and host task capacity for an archived container's parent."""


def pid_ancestor_paths(target):
    import re

    fields = {"task_id", "job_id", "failure_log_sha256", "container_id", "cgroup_path",
              "cgroup_device", "machine_identity", "boot_id"}
    if not isinstance(target, dict) or set(target) != fields:
        raise ValueError("invalid_pid_target")
    for key, length in (("task_id", 32), ("job_id", 32), ("failure_log_sha256", 64),
                        ("container_id", 64), ("machine_identity", 64)):
        if not isinstance(target[key], str) or not re.fullmatch(f"[0-9a-f]{{{length}}}", target[key]):
            raise ValueError("invalid_pid_target")
    device, boot, path = (target[key] for key in ("cgroup_device", "boot_id", "cgroup_path"))
    if (type(device) is not int or not 0 < device < 2**64 or not isinstance(boot, str)
            or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", boot)
            or not isinstance(path, str) or len(path) > 4096 or not path.startswith("/")):
        raise ValueError("invalid_pid_target")
    parts = path[1:].split("/")
    container = target["container_id"]
    if (len(parts) > 64 or parts[-1] not in (container, f"docker-{container}.scope")
            or any(part in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9_@.:+=-]{1,255}", part) for part in parts)):
        raise ValueError("invalid_pid_target")
    return ["/" + "/".join(parts[:index]) for index in reversed(range(len(parts)))]


def available_pid_slots(snapshot, target):
    def count(value, minimum=0):
        return type(value) is int and minimum <= value < 2**64

    paths = pid_ancestor_paths(target)
    if (snapshot["status"] != "observed" or type(snapshot["schema_version"]) is not int or snapshot["schema_version"] != 1
            or pid_ancestor_paths(snapshot["target"]) != paths or snapshot["target"] != target
            or snapshot["pids_enabled_for_children"] is not True):
        raise ValueError("invalid_pid_observation")
    host, mount, ancestors = (snapshot[key] for key in ("host", "cgroup_mount", "ancestors"))
    if (host["machine_identity"] != target["machine_identity"] or host["boot_id"] != target["boot_id"]
            or host["pid_namespace"] != "pid:[4026531836]" or host["cgroup_namespace"] != "cgroup:[4026531835]"
            or mount != {"root": "/", "mountpoint": "/sys/fs/cgroup", "filesystem": "cgroup2", "device": target["cgroup_device"]}
            or not count(mount["device"], 1) or not isinstance(ancestors, list) or len(ancestors) != len(paths)):
        raise ValueError("invalid_pid_observation")
    tasks, threads_max, pid_max = (host[key] for key in ("tasks", "threads_max", "pid_max"))
    if not all(count(value, 1) for value in (tasks, threads_max, pid_max)) or pid_max <= 1:
        raise ValueError("invalid_kernel_limits")
    margins = [threads_max - tasks, pid_max - 1 - tasks]
    inodes = set()
    child_current = 0
    for index, path in enumerate(paths):
        row = ancestors[index]
        inode, device, current, maximum = (row[key] for key in ("inode", "device", "current", "maximum"))
        if (row["path"] != path or not count(device, 1) or device != target["cgroup_device"]
                or not count(inode, 1) or inode in inodes):
            raise ValueError("invalid_cgroup_ancestor")
        inodes.add(inode)
        if path == "/":
            if maximum is not None or current is not None and (not count(current) or current > tasks):
                raise ValueError("unverified_cgroup_root")
        else:
            if not count(current) or not child_current <= current <= tasks or maximum != "max" and not count(maximum):
                raise ValueError("invalid_cgroup_counters")
            child_current = current
            if maximum != "max":
                margins.append(maximum - current)
    return max(0, min(margins))


def sample_pid_headroom(target, *, proc="/proc", cgroups="/sys/fs/cgroup", machine_id_file="/etc/machine-id"):
    import hashlib
    import os
    import re
    import stat
    from pathlib import Path

    proc, cgroups = Path(proc), Path(cgroups)

    def read(path, budget=4096):
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("nonregular_kernel_file")
        with path.open("rb") as stream:
            if not os.path.samestat(info, os.fstat(stream.fileno())):
                raise ValueError("kernel_file_replaced")
            data = stream.read(budget + 1)
        if len(data) > budget:
            raise ValueError("oversized_kernel_file")
        return data.decode("ascii").strip()

    def number(value):
        if not re.fullmatch(r"[0-9]{1,20}", value) or int(value) >= 2**64:
            raise ValueError("invalid_kernel_counter")
        return int(value)

    def mounted_tree(paths):
        members = ("pids.current", "pids.max", "cgroup.subtree_control")
        protected = {"/sys/fs/cgroup" + path.rstrip("/") + "/" + member for path in paths for member in members}
        proc_members = ("sys/kernel/threads-max", "sys/kernel/pid_max", "sys/kernel/random/boot_id", "loadavg")
        protected.update("/proc/" + member for member in proc_members)
        protected.update(f"/proc/{pid}/{member}" for pid in ("self", str(os.getpid()))
                         for member in ("mountinfo", "ns/pid", "ns/cgroup"))
        found = {}
        for line in read(proc / "self/mountinfo", 2**20).splitlines():
            before, separator, after = line.partition(" - ")
            fields, fs = before.split(), after.split()
            if not separator or len(fields) < 6 or len(fs) < 3:
                raise ValueError("invalid_mountinfo")
            mountpoint = fields[4]
            if mountpoint in {"/sys/fs/cgroup", "/proc"}:
                expected = "proc" if mountpoint == "/proc" else "cgroup2"
                if mountpoint in found or fs[0] != expected or fields[3] != "/":
                    raise ValueError("incomplete_kernel_mount")
                found[mountpoint] = (fields[0], fields[2])
            elif mountpoint.startswith(("/sys/fs/cgroup/", "/proc/")) and any(
                    name == mountpoint or name.startswith(mountpoint + "/") for name in protected):
                raise ValueError("overmounted_kernel_file")
        if set(found) != {"/sys/fs/cgroup", "/proc"}:
            raise ValueError("missing_kernel_mount")
        for name, path in (("/sys/fs/cgroup", cgroups), ("/proc", proc)):
            major, colon, minor = found[name][1].partition(":")
            if not colon or os.makedev(number(major), number(minor)) != path.stat().st_dev:
                raise ValueError("kernel_mount_device_mismatch")
        return found

    def host_state():
        machine_id = read(Path(machine_id_file).resolve(strict=True))
        if not machine_id or machine_id in {"uninitialized", "0" * 32}:
            raise ValueError("unknown_machine_identity")
        identity = hashlib.sha256(machine_id.encode()).hexdigest()
        boot = read(proc / "sys/kernel/random/boot_id")
        pid_ns = os.readlink(proc / "self/ns/pid")
        cgroup_ns = os.readlink(proc / "self/ns/cgroup")
        if identity != target["machine_identity"] or boot != target["boot_id"]:
            raise ValueError("archive_machine_or_boot_changed")
        if pid_ns != "pid:[4026531836]" or cgroup_ns != "cgroup:[4026531835]":
            raise ValueError("non_host_kernel_namespace")
        fields = read(proc / "loadavg").split()
        if len(fields) != 5 or not re.fullmatch(r"[0-9]{1,20}/[0-9]{1,20}", fields[3]):
            raise ValueError("invalid_host_task_count")
        runnable, tasks = map(number, fields[3].split("/"))
        if not tasks or runnable > tasks:
            raise ValueError("invalid_host_task_count")
        return {"machine_identity": identity, "boot_id": boot, "pid_namespace": pid_ns, "cgroup_namespace": cgroup_ns,
                "tasks": tasks, "threads_max": number(read(proc / "sys/kernel/threads-max")),
                "pid_max": number(read(proc / "sys/kernel/pid_max"))}

    def ancestry(paths):
        rows = []
        for path in reversed(paths):
            directory = cgroups.joinpath(*path[1:].split("/"))
            info = directory.lstat()
            if not stat.S_ISDIR(info.st_mode) or info.st_dev != target["cgroup_device"]:
                raise ValueError("archive_cgroup_device_or_path_changed")
            if path == "/":
                try:
                    (directory / "pids.max").lstat()
                except FileNotFoundError:
                    pass
                else:
                    raise ValueError("hidden_cgroup_ancestors")
                maximum = None
                try:
                    current = number(read(directory / "pids.current"))
                except FileNotFoundError:
                    current = None
            else:
                current = number(read(directory / "pids.current"))
                value = read(directory / "pids.max")
                maximum = value if value == "max" else number(value)
            if path == paths[0] and "pids" not in read(directory / "cgroup.subtree_control").split():
                raise ValueError("parent_pid_controller_disabled")
            rows.append({"path": path, "device": info.st_dev, "inode": info.st_ino, "current": current, "maximum": maximum})
        return rows[::-1]

    try:
        paths = pid_ancestor_paths(target)
        mounts = mounted_tree(paths)
        before_host = host_state()
        before = ancestry(paths)
        ancestors = ancestry(paths)
        host = host_state()
        if mounted_tree(paths) != mounts:
            raise ValueError("kernel_mount_changed")
        tasks = max(before_host.pop("tasks"), host["tasks"])
        if any(host[key] != value for key, value in before_host.items()):
            raise ValueError("host_limits_changed")
        host["tasks"] = tasks
        for index, first in enumerate(before):
            last = ancestors[index]
            initial = first.pop("current")
            if any(last[key] != value for key, value in first.items()) or (initial is None) != (last["current"] is None):
                raise ValueError("cgroup_generation_or_limit_changed")
            if initial is not None:
                last["current"] = max(initial, last["current"])
        snapshot = {"schema_version": 1, "status": "observed", "target": dict(target), "host": host,
                    "cgroup_mount": {"root": "/", "mountpoint": "/sys/fs/cgroup", "filesystem": "cgroup2",
                                     "device": target["cgroup_device"]},
                    "pids_enabled_for_children": True, "ancestors": ancestors}
        snapshot["available"] = available_pid_slots(snapshot, target)
        return snapshot
    except OSError as error:
        result = {"status": "unavailable", "reason": "kernel_read_unavailable", "error": type(error).__name__}
        if error.filename:
            result["file"] = Path(error.filename).name[:255]
        return result
    except (AttributeError, OverflowError, UnicodeError) as error:
        return {"status": "unavailable", "reason": "kernel_read_unavailable", "error": type(error).__name__}
    except ValueError as error:
        return {"status": "unavailable", "reason": str(error)}


def pid_headroom(observation, prior, limit, *, previous=None):
    try:
        target, snapshot = prior["pid_target"], observation["pid_headroom"]
        if (type(limit) is not int or not 1 <= limit < 2**64 or observation["scope"] != "whole-machine"
                or type(observation["schema_version"]) is not int or observation["schema_version"] != 1
                or observation["identity"]["machine_fingerprint"] != target["machine_identity"]
                or any(prior.get(key, target[key]) != target[key] for key in ("task_id", "job_id", "failure_log_sha256"))):
            return False
        available = available_pid_slots(snapshot, target)
        if type(snapshot["available"]) is not int or snapshot["available"] != available or available < limit:
            return False
        if previous is not None:
            if not pid_headroom(previous, prior, limit):
                return False
            earlier = previous["pid_headroom"]["ancestors"]
            return all(a["inode"] == b["inode"] for a, b in zip(earlier, snapshot["ancestors"], strict=True))
        return True
    except (AttributeError, KeyError, TypeError, ValueError):
        return False
