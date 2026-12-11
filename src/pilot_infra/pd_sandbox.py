"""Registration-derived mount layout and node-side checks for an isolated PD rehearsal."""

import json
import os
import re
import stat
from pathlib import Path, PurePosixPath

from .distributed_contracts import DistributedPlan
from .fleet_contracts import ExecutorInspect
from .fleet_worker import package_bounds, package_entries, package_manifest
from .pd_cpu_affinity import preview_cpu
from .pd_rehearsal import selected_roles
from .store import digest


def prepared_identity(run_id, server_id, image_id):
    if (not re.fullmatch("[0-9a-f]{32}", run_id) or not re.fullmatch("[A-Za-z0-9_-]{1,64}", server_id)
            or not re.fullmatch("sha256:[0-9a-f]{64}", image_id)):
        raise ValueError("Invalid prepared container identity")
    return {"name": "pilot-musa-probe-" + run_id[:20], "image": image_id,
            "labels": {"pilot.musa.probe": run_id, "pilot.musa.node": server_id}}


def observe_prepared_container(docker, run_id, server_id, image_id):
    """Observe an asynchronous create and verify the candidate by its full Docker ID."""
    expected = prepared_identity(run_id, server_id, image_id)
    candidates = set()
    # A legitimate create can become visible between these reads. A replacement or a
    # second tagged container must never be accepted as the originally observed object.
    for selector in ("name=^/" + expected["name"] + "$", "label=pilot.musa.probe=" + run_id):
        ids = docker(["ps", "-aq", "--no-trunc", "--filter", selector], timeout=12).stdout.splitlines()
        if len(ids) > 1 or any(not re.fullmatch("[0-9a-f]{64}", value) for value in ids):
            raise ValueError("Ambiguous or incomplete task container identity")
        candidates.update(ids)
    if not candidates:
        return None
    if len(candidates) != 1:
        raise ValueError("Container name and run label refer to different generations")
    container_id, = candidates
    rows = json.loads(docker(["inspect", container_id], timeout=12).stdout)
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        raise ValueError("Ambiguous Docker inspection result")
    row = rows[0]
    labels = (row.get("Config") or {}).get("Labels") or {}
    if (row.get("Id") != container_id or row.get("Name") != "/" + expected["name"]
            or row.get("Image") != image_id or any(labels.get(k) != v for k, v in expected["labels"].items())):
        raise ValueError("Observed container differs from the task name, labels, image or Docker ID")
    return row


def verify_prepared_create(argv, run_id, server_id, image_id):
    """Check the final structured Docker create arguments before the site provisioner submits them."""
    expected = prepared_identity(run_id, server_id, image_id)
    if not isinstance(argv, list) or argv[:1] != ["create"] or not all(isinstance(t, str) for t in argv):
        raise ValueError("Expected a structured Docker create invocation")
    valued = {"--name", "--label", "-l", "--network", "--runtime", "--cap-drop", "--security-opt", "--user",
              "--cpus", "--memory", "--memory-swap", "--pids-limit", "--shm-size", "--group-add", "--device",
              "--tmpfs", "--mount", "-e", "--env", "--entrypoint", "--pull", "--restart", "--log-driver",
              "--cpuset-cpus", "--ipc", "--hostname", "--workdir", "-w", "--ulimit"}
    names, labels = [], {}
    i = 1
    while i < len(argv) and argv[i].startswith("-"):
        flag, equals, value = argv[i].partition("=")
        i += 1
        if flag in {"--read-only", "--init"} and not equals:
            continue
        if flag not in valued or (not equals and i == len(argv)):
            raise ValueError("Unrecognized prepared container option")
        if not equals:
            value = argv[i]
            i += 1
        if flag == "--name":
            names.append(value)
        if flag in {"--label", "-l"}:
            key, _, label = value.partition("=")
            if key in expected["labels"]:
                if key in labels:
                    raise ValueError("Duplicate prepared container ownership label")
                labels[key] = label
    if names != [expected["name"]] or labels != expected["labels"] or argv[i:i + 1] != [expected["image"]]:
        raise ValueError("Prepared Docker name, ownership labels or image differ from the run")
    return expected


def node_layout(service, node, run_id):
    from .fleet_contracts import require_shared_backend

    server = service.registry.get(node.server_id)
    executor = require_shared_backend(service.assets.executor(node.server_id))
    root = executor["root"]
    ExecutorInspect(
        server_id=node.server_id,
        expected_revision=server["revision"],
        root=root,
        asset_root=executor["asset_root"],
    )
    epoch = (executor.get("probe") or {}).get("executor_epoch")
    device = (executor.get("storage_devices") or {}).get("root")
    if (
        not re.fullmatch(r"[a-f0-9]{32}", str(epoch))
        or type(device) is not int
        or device < 0
        or not re.fullmatch(r"[a-f0-9]{64}", str(executor.get("owner_namespace")))
        or not re.fullmatch(r"[a-f0-9]{64}", str(executor.get("node_identity")))
        or executor["node_identity"] != (server.get("last_node_check") or {}).get("node_identity")
        or executor.get("server_revision") != server["revision"]
    ):
        raise ValueError(
            "An identified, current executor with registered storage and epoch is required"
        )
    model, image = (service.assets.asset(name) for name in (node.model_asset, node.image_asset))
    for asset, kind in ((model, "model"), (image, "image")):
        if (
            asset.get("operation_id")
            or asset.get("kind") != kind
            or asset.get("server_id") != node.server_id
        ):
            raise ValueError("Assets must belong to the registered node with no pending operation")

    def location(asset, field, remote_kind):
        source = asset["source"]
        if source["kind"] == "existing":
            return source["location"]
        if source["kind"] == remote_kind and asset.get("status") == "ready":
            return (asset.get("prepared") or {}).get(field)
        return None

    model_path = location(model, "path", "huggingface")
    image_id = location(image, "digest", "oci")
    if not isinstance(model_path, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", str(image_id)):
        raise ValueError("Use registered local assets or first complete bounded asset preparation")
    path, work, assets = map(PurePosixPath, (model_path, root, executor["asset_root"]))
    if (
        not path.is_absolute()
        or str(path) != model_path
        or len(path.parts) < 3
        or path.parts[1]
        in {"etc", "proc", "sys", "dev", "run", "boot", "bin", "sbin", "usr", "root"}
        or ".." in path.parts
        or work.is_relative_to(path)
        or assets.is_relative_to(path)
        or path.is_relative_to(work)
        and not path.is_relative_to(assets)
        or model["source"]["kind"] == "huggingface"
        and not path.is_relative_to(assets)
    ):
        raise ValueError(
            "Registered model path overlaps a protected directory or mutable executor state"
        )
    base = PurePosixPath(root, "pd-rehearsals", run_id)
    result = {
        "executor_root": root,
        "epoch": epoch,
        "root_device": device,
        "owner_namespace": executor["owner_namespace"],
        "base": str(base),
        "code": str(base / "code"),
        "runtime": str(base / "runtime"),
        "env": str(base / "env"),
        "model": model_path,
        "image_id": image_id,
        "disk_bytes": int(node.limits.disk_gib * 1024**3),
    }
    material = image.get("runtime_packages") or {}
    image_proof = image.get("prepared") or {}
    signature = material.get("manifest_sha256")
    if (
        image.get("status") == "ready"
        and re.fullmatch("[a-f0-9]{64}", str(signature))
        and material.get("image_id") == image_proof.get("digest") == image_id
        and image_proof.get("environment", {}).get("runtime_packages_sha256") == signature
    ):
        cap, files, file_bytes = package_bounds(material)
        result["package_cache"] = {
            "source": str(work / "runtime-packages" / signature),
            "sha256": signature,
            "max_bytes": cap,
            "max_files": files,
            "max_file_bytes": file_bytes,
            "entries": package_entries(material),
        }
    return result


def sandbox_layout(service, task_id, run_id, *, cpu_affinity=None, baseline_role=None):
    """Preview registered mounts. An explicit CPU profile also samples each registered host read-only."""
    if not isinstance(run_id, str) or not re.fullmatch(r"[0-9a-f]{32}", run_id):
        raise ValueError("Invalid rehearsal run ID")
    if cpu_affinity is not None and cpu_affinity != "sglang_physical_blocks":
        raise ValueError("Unknown engine CPU affinity profile")
    task = service.get(task_id)
    plan = DistributedPlan.model_validate(task["plan"])
    if plan.mode != "sglang_pd" or digest(task["plan"]) != task["plan_digest"]:
        raise ValueError("A valid SGLang PD plan is required")
    selected = selected_roles(baseline_role)
    roles = {}
    for node in plan.nodes:
        if node.role not in selected:
            continue
        layout = node_layout(service, node, run_id)
        container = prepared_identity(run_id, node.server_id, layout["image_id"])
        roles[node.role] = {
            "server_id": node.server_id,
            "gpu_ids": node.gpu_ids,
            "image_id": layout["image_id"],
            "container_name": container["name"],
            "labels": container["labels"],
            "limits": node.limits.model_dump(),
            "memory_plus_swap_limit_bytes": int(node.limits.memory_gib * 1024**3),
            "executor_epoch": layout["epoch"],
            "readonly_binds": {"/model": layout["model"], "/code": layout["code"]},
            "optional_readonly_binds": {"/env": layout["env"]},
            "task_storage": {
                "destination": "/task",
                "recommended": "bounded_tmpfs",
                "bounded_bind_source": layout["runtime"],
                "total_writable_limit_bytes": layout["disk_bytes"],
            },
            "network_mode": "none",
            "log_driver": "none",
        }
        if "package_cache" in layout:
            roles[node.role]["verified_env_alternative"] = {
                **layout["package_cache"],
                "destination": "/env",
                "readonly": True,
            }
        if cpu_affinity:
            server = service.registry.get(node.server_id)
            roles[node.role]["cpu_affinity"] = preview_cpu(
                service, server, node, server["last_node_check"]["node_identity"]
            )
    return {
        "schema": 1,
        "task_id": task_id,
        "plan_digest": task["plan_digest"],
        "run_id": run_id,
        "scope": "prepared_container_layout",
        "execution_authorized": False,
        "roles": roles,
    }


def executor_marker(path):
    if path.resolve(strict=True) != path or not path.is_file():
        raise ValueError("Original executor marker cannot be verified")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        observed = os.fstat(stream.fileno())
        if not stat.S_ISREG(observed.st_mode) or not os.path.samestat(observed, path.lstat()):
            raise ValueError("Original executor marker changed")
        content = stream.read(16385)
    if len(content) > 16384:
        raise ValueError("Original executor marker exceeds its read budget")
    value = json.loads(content)
    if not isinstance(value, dict) or value.get("image_store"):
        raise ValueError("Original executor marker cannot be verified")
    return value


def check_mount_layout(request, mounts, host, container_pid, *, created=False):
    """Node-side validation of the exact registered paths and a kernel-enforced writable capacity."""
    layout = request["layout"]
    root, base, code, model = (Path(layout[k]) for k in ("executor_root", "base", "code", "model"))
    marker = root / "pilot-executor.json"
    if (
        not re.fullmatch("[a-f0-9]{32}", request["run_id"])
        or base != root / "pd-rehearsals" / request["run_id"]
        or code != base / "code"
        or Path(layout["runtime"]) != base / "runtime"
        or Path(layout["env"]) != base / "env"
        or model != Path(request["model_path"])
    ):
        raise ValueError("Executor marker or rehearsal root changed")
    config = executor_marker(marker)
    if (
        config.get("executor_epoch") != layout["epoch"]
        or config.get("node_identity") != request["node_identity"]
        or config.get("owner_namespace") != layout["owner_namespace"]
        or root.stat().st_dev != layout["root_device"]
    ):
        raise ValueError("Registered executor or data mount changed")
    directories = [root, base.parent, base, code, model]
    bind_sources = {"/model": model, "/code": code}
    if "/env" in mounts:
        env_source = mounts["/env"].get("Source")
        cache = layout.get("package_cache") or {}
        if env_source != layout["env"]:
            signature = cache.get("sha256")
            if (
                not re.fullmatch("[a-f0-9]{64}", str(signature))
                or env_source != cache["source"]
                or Path(env_source) != root / "runtime-packages" / signature
            ):
                raise ValueError("Unregistered runtime environment mount")
            cached = Path(env_source)
            if cached.resolve(strict=True) != cached or not cached.is_dir():
                raise ValueError("Cached runtime path changed")
            cap, files, file_bytes = package_bounds(cache)
            if package_manifest(cached, max_bytes=cap, max_files=files, max_file_bytes=file_bytes,
                                allowed_entries=package_entries(cache))[0] != signature:
                raise ValueError("Runtime package content no longer matches the registered digest")
        bind_sources["/env"] = Path(env_source)
        directories.append(bind_sources["/env"])
    task = mounts.get("/task") or {}
    writable_bytes = 0
    if task.get("Type") == "bind":
        runtime = Path(layout["runtime"])
        if (
            task.get("RW") is not True
            or task.get("Source") != str(runtime)
            or runtime.resolve(strict=True) != runtime
        ):
            raise ValueError("Writable bind is outside the reviewed run")
        directories.append(runtime)
        bind_sources["/task"] = runtime
        # A free-space sample is not a hard quota. A dedicated size-limited filesystem is supported.
        capacity = os.statvfs(runtime)
        writable_bytes = capacity.f_blocks * capacity.f_frsize
        if (
            writable_bytes <= 0
            or not runtime.is_mount()
            or runtime.stat().st_dev == base.stat().st_dev
            or "/task" in (host.get("Tmpfs") or {})
        ):
            raise ValueError("Writable task bind requires a dedicated size-limited filesystem")
        with Path("/proc/self/mountinfo").open("rb") as stream:
            info = stream.read(2**20 + 1)
        if not info or len(info) > 2**20:
            raise ValueError("Cannot verify the host task mount")
        # A bind alias of another filesystem, even a small one, is not a task-owned volume.
        target = (
            str(runtime)
            .replace("\\", "\\134")
            .replace(" ", "\\040")
            .replace("\t", "\\011")
            .replace("\n", "\\012")
        )
        dev = runtime.stat().st_dev
        device = str(os.major(dev)) + ":" + str(os.minor(dev))
        entries = [line.split() for line in info.decode().splitlines()]
        matches = [fields for fields in entries if len(fields) >= 10 and fields[2] == device]
        if (
            len(matches) != 1
            or matches[0][3:5] != ["/", target]
            or matches[0][matches[0].index("-") + 1] != "tmpfs"
        ):
            raise ValueError("Writable task bind must use a private dedicated tmpfs")
    elif "/task" not in (host.get("Tmpfs") or {}):
        raise ValueError("A bounded /task tmpfs or dedicated writable mount is required")
    if any(not path.is_dir() or path.resolve(strict=True) != path for path in directories):
        raise ValueError("Missing or aliased model or task directory")
    if mounts["/code"].get("Source") != str(code):
        raise ValueError("Readonly task materials are outside the reviewed run")
    if created:
        # Recursive binds can expose mounts below a reviewed directory before the init process is checked.
        with Path("/proc/self/mountinfo").open("rb") as stream:
            info = stream.read(2**20 + 1)
        if not info or len(info) > 2**20:
            raise ValueError("Host mount inventory is unavailable")
        for line in info.splitlines():
            fields = line.split()
            if len(fields) < 10 or b"-" not in fields:
                raise ValueError("Unknown host mount entry")
            path = re.sub(rb"\\([0-7]{3})", lambda m: bytes([int(m[1], 8)]), fields[4])
            if any(source in Path(os.fsdecode(path)).parents for source in bind_sources.values()):
                raise ValueError("Unexpected nested host mount beneath the reviewed bind source")
    else:
        check_mount_namespace(container_pid, bind_sources)
    if (host.get("LogConfig") or {}).get("Type") != "none":
        raise ValueError(
            "Collect logs inside the bounded task filesystem; container log driver must be none"
        )
    caches = host.get("Tmpfs") or {}
    if set(caches) - {"/task", "/tmp", "/jit", "/dev/shm"} or any(
        mount.get("Type") == "tmpfs" and destination not in caches
        for destination, mount in mounts.items()
    ):
        raise ValueError("Unreviewed temporary writable mount")
    for options in caches.values():
        if not isinstance(options, str):
            raise ValueError("Missing tmpfs size")
        flags = options.split(",")
        sizes = [part[5:].lower() for part in flags if part.startswith("size=")]
        match = re.fullmatch(r"([1-9][0-9]{0,17})([kmgt]?)", sizes[0]) if len(sizes) == 1 else None
        if not match or not {"nodev", "nosuid"}.issubset(flags) or {"dev", "suid"}.intersection(flags):
            raise ValueError("Temporary filesystems require a fixed size, nodev and nosuid")
        writable_bytes += int(match.group(1)) * 1024 ** (
            "kmgt".find(match.group(2)) + 1 if match.group(2) else 0
        )
    if "/dev/shm" not in caches:
        shm = host.get("ShmSize")
        if type(shm) is not int or shm <= 0:
            raise ValueError("Unknown shared-memory size")
        writable_bytes += shm
    if writable_bytes > layout["disk_bytes"]:
        raise ValueError("Container writable capacity exceeds the reviewed disk quota")
    return writable_bytes


def check_mount_namespace(container_pid, bind_sources):
    if type(container_pid) is not int or container_pid <= 1:
        raise ValueError("Container mount namespace is unavailable")
    proc = Path("/proc", str(container_pid))
    if any(
        not (proc / "root" / dest.lstrip("/")).samefile(source)
        for dest, source in bind_sources.items()
    ):
        raise ValueError("Bound inode differs from the registered mount source")
    with (proc / "mountinfo").open("rb") as stream:
        lines = stream.read(2**20 + 1)
    if len(lines) > 2**20 or not lines:
        raise ValueError("Container mount inventory exceeds inspection limits")
    expected = set(bind_sources) | {"/task"}
    seen = set()
    for line in lines.decode().splitlines():
        fields = line.split()
        if len(fields) < 10:
            raise ValueError("Unknown container mount entry")
        destination = fields[4]
        if any(destination.startswith(dest + "/") for dest in expected):
            raise ValueError("Unexpected nested mount beneath task material")
        if destination in expected:
            if destination in seen:
                raise ValueError("Ambiguous container mount")
            seen.add(destination)
            if ("ro" if destination != "/task" else "rw") not in fields[5].split(","):
                raise ValueError("Container mount permissions differ from the plan")
            if (
                destination == "/task"
                and destination not in bind_sources
                and fields[fields.index("-") + 1] != "tmpfs"
            ):
                raise ValueError("The task filesystem is not the declared temporary mount")
    if seen != expected:
        raise ValueError("Container mount is missing")


def workspace_inventory(layout, run_id, node_identity):
    """Read only the presence of the registered per-run directory without exposing its contents."""
    root, base = Path(layout["executor_root"]), Path(layout["base"])
    marker = root / "pilot-executor.json"
    if (
        not re.fullmatch("[a-f0-9]{32}", run_id)
        or base != root / "pd-rehearsals" / run_id
    ):
        raise ValueError("Original executor marker cannot be verified")
    value = executor_marker(marker)
    if (
        value.get("executor_epoch") != layout["epoch"]
        or value.get("owner_namespace") != layout["owner_namespace"]
        or value.get("node_identity") != node_identity
        or root.stat().st_dev != layout["root_device"]
    ):
        raise ValueError("The original executor or data mount changed")
    if base.parent.resolve() != base.parent:
        raise ValueError("Workspace parent changed")
    try:
        base.lstat()
    except FileNotFoundError:
        return "absent"
    return "present"
