"""Linux Docker backend for a locally approved, isolated MUSA SSH/TCP PD site.

The Owner freezes the reviewed plan and command vectors before site enrollment.
The site needs only the standard library, a verified model snapshot, and a
dedicated, leased relay namespace. The observer independently owns the evidence.
"""

import argparse
import hashlib
import json
import math
import os
import re
import secrets
import stat
import subprocess
import time
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path, PurePosixPath

from . import fleet_worker as worker
from .pd_site_protocol import (
    ADMISSION,
    AUX_TCP_ENV,
    AdmissionIssue,
    head_slice_fanout,
    head_slice_sources,
    ranked_aux_contraction,
    rdma_model_layout,
    rdma_model_material,
)

HEX32 = r"[0-9a-f]{32}"
HEX64 = r"[0-9a-f]{64}"


def _match(value, pattern):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def _same(left, right):
    return json.dumps(left, sort_keys=True, allow_nan=False) == json.dumps(right, sort_keys=True, allow_nan=False)


def _private(path, *, directory=False):
    info = path.lstat()
    if (path.resolve(strict=True) != path or not (stat.S_ISDIR if directory else stat.S_ISREG)(info.st_mode)
            or (not directory and info.st_nlink != 1)
            or (os.name == "posix" and (info.st_uid not in {0, os.geteuid()} or info.st_mode & 0o022))):
        raise ValueError("Untrusted PD Docker state or profile")
    return info


def _read(path, *, root_owned=False, limit=1_048_576):
    original = _private(path)
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0))
    with os.fdopen(descriptor, "rb") as stream:
        info = os.fstat(stream.fileno())
        if (not os.path.samestat(original, info) or (root_owned and info.st_uid != 0)):
            raise ValueError("Untrusted PD Docker record owner or file identity")
        data = stream.read(limit+1)
    if len(data) > limit:
        raise ValueError("PD Docker record exceeds its size limit")
    def unique(pairs):
        value = dict(pairs)
        if len(value) != len(pairs):
            raise ValueError("Duplicate PD Docker record field")
        return value
    return json.loads(data, object_pairs_hook=unique)


def _local_path(value):
    if not isinstance(value, str) or not value.startswith("/") or any(ch in value for ch in "\x00,\r\n"):
        raise ValueError("PD requires an absolute local mount path")
    path = PurePosixPath(value)
    if str(path) == "/" or value.startswith("//") or str(path) != value or ".." in path.parts:
        raise ValueError("Invalid PD mount path")
    return Path(value)


def _docker(argv):
    proc = subprocess.run(["docker", "--host", "unix:///var/run/docker.sock", *argv], check=False,
                          timeout=15, capture_output=True, text=True)
    if proc.returncode or len(proc.stdout) > 2_097_152:
        raise ValueError("PD Docker operation failed; inspect the original run")
    return proc.stdout.strip()


def _inspect(command, kind, identifier):
    rows = json.loads(command([kind, "inspect", identifier]))
    if not isinstance(rows, list) or len(rows) != 1 or rows[0].get("Id") != identifier:
        raise ValueError("Docker object identity differs from its registration")
    return rows[0]


def fingerprint_model(path, max_bytes):
    """Hash weights once at registration. Cheap file-identity checks can then detect replacement."""
    base = _local_path(str(path))
    if base.resolve(strict=True) != base:
        raise ValueError("Model path changed")
    snapshot = _tree_digest(base)
    manifest = worker.model_manifest(base, max_bytes=max_bytes)
    if snapshot != _tree_digest(base):
        raise ValueError("Model changed while computing its registration")
    return {"model_digest": manifest["digest"], "model_tree_digest": snapshot, "bytes": manifest["bytes"]}


def _tree_digest(path):
    return worker.digest(worker.model_tree_snapshot(path, max_entries=200_000))


def _hardware_identity():
    machine = Path("/etc/machine-id").read_text(encoding="ascii").strip()
    dmi = Path("/sys/class/dmi/id/product_uuid").read_text(encoding="ascii").strip().lower()
    if (not _match(machine, HEX32) or not _match(dmi, r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
            or set(dmi.replace("-", "")) <= {"0", "f"}):
        raise ValueError("Complete machine and physical hardware identity required")
    return hashlib.sha256((machine + "\0" + dmi).encode()).hexdigest()


def attest_node():
    """Run as the site administrator; install its JSON as root-owned node-attestation.json."""
    if os.name != "posix" or os.geteuid() != 0:
        raise ValueError("Physical-node attestation requires the Linux site administrator")
    return {"schema": 1, "node_identity": _hardware_identity(), "machine_sha256": worker.identity(),
            "boot_id": worker.boot()}


def _verify_node(state, expected):
    try:
        observed = _hardware_identity()
    except PermissionError:
        # DMI product_uuid on the S5000 is root-only. A hash of machine-id alone
        # could silently identify a clone. Bind the privileged measurement to this boot.
        path = state / "node-attestation.json"
        proof = _read(path, root_owned=True)
        if (set(proof) != {"schema", "node_identity", "machine_sha256", "boot_id"} or proof["schema"] != 1
                or proof["machine_sha256"] != worker.identity() or proof["boot_id"] != worker.boot()):
            raise ValueError("Refresh the original physical-node attestation for this boot") from None
        observed = proof["node_identity"]
    if not _match(observed, HEX64) or observed != expected:
        raise ValueError("Original physical node identity differs")


def freeze_recipe(raw, role, model_path, *, image_python_path=None, runtime_packages=None, rdma_model=None, dp_gateway_profile_sha256=None):
    """Owner-side export. The enrolled Linux service does not import Host dependencies."""
    from .distributed_contracts import DistributedPlan
    from .distributed_recipes import review_material
    from .pd_site_gateway_enrollment import ENROLLMENT, PROTOCOL

    plan = DistributedPlan.model_validate(raw).model_dump()
    if dp_gateway_profile_sha256 is not None and (plan.get("pd_dp_protocol") != PROTOCOL or not _match(dp_gateway_profile_sha256, HEX64)):
        raise ValueError("A role gateway profile digest applies only to its reviewed DP gateway protocol")
    _local_path(model_path)
    if rdma_model is not None:
        if not rdma_model_layout(plan) or runtime_packages is not None:
            raise ValueError("RDMA model approval requires the supported fixed image and single-VF recipe")
        rdma_model_material(rdma_model, role)
    if (role not in {"prefill", "decode"} or plan["mode"] != "sglang_pd"
            or (plan["pd_transport"] != "ssh_tcp") != (rdma_model is not None)):
        raise ValueError("This site backend requires the SSH/TCP relay or an approved RDMA model recipe")
    node, = (n for n in plan["nodes"] if n["role"] == role)
    material = review_material(plan, site=True)
    if material.get("files"):
        raise ValueError("This site backend does not provision additional engine config files")
    roles = {role, "router"} if role == "prefill" else {role}
    recipe = {"node": node, "peers": [{k: n[k] for k in ("role", "server_id", "address", "ports")}
                                      for n in plan["nodes"]],
              "model_path": model_path, "served_model_name": plan["served_model_name"],
              "transport": plan["pd_transport"], "duration_seconds": plan["duration_seconds"],
              "pd_parallel": plan["pd_parallel"], "pd_runtime": plan["pd_runtime"],
              "material": {section: {k: v for k, v in table.items() if k in roles}
                           for section, table in material.items()}}
    if rdma_model is not None:
        recipe["rdma_model"] = rdma_model
    if plan["pd_transport"] == "ssh_tcp" and len({len(n["gpu_ids"]) for n in plan["nodes"]}) > 1:
        if not head_slice_fanout(plan) and not ranked_aux_contraction(plan):
            raise ValueError("Unequal TP requires a supported head-slice layout and auxiliary transfer protocol")
        if ranked_aux_contraction(plan):
            recipe["pd_aux_protocol"] = plan["pd_aux_protocol"]
        recipe["head_slice_sources"] = dict(head_slice_sources(role, aux_protocol=recipe.get("pd_aux_protocol")))
    if image_python_path is not None:
        recipe["image_python_path"] = worker.validate_image_python_path(image_python_path)
    if runtime_packages is not None:
        from .pd_site_packages import validate_material

        validate_material(runtime_packages, runtime_packages["image_id"], node["limits"]["disk_gib"])
        recipe["runtime_packages"] = runtime_packages
    frozen = {"plan": plan, "plan_digest": worker.digest(plan), "recipe": recipe}
    if plan.get("pd_dp_protocol"):
        from .pd_participants import attention_dp_material

        dp = attention_dp_material(plan)
        recipe.update(pd_dp_protocol=plan["pd_dp_protocol"], upstream_sources=dp["upstream_sources"][role],
                      dp_capture_sources=dp["candidate_sources"][role])
        frozen["dp_material_sha256"] = worker.digest(dp)
        if plan["pd_dp_protocol"] == PROTOCOL and dp_gateway_profile_sha256 is not None:
            recipe["dp_gateway_profile_sha256"] = dp_gateway_profile_sha256
        else:
            frozen.update(purpose=ENROLLMENT if plan["pd_dp_protocol"] == PROTOCOL else "attention_dp_source_review",
                          model_launch_authorized=False)
    return frozen


@contextmanager
def _node_lock(root, epoch):
    if worker.fcntl is None:
        raise ValueError("PD Docker requires Linux fleet locking")
    if _read(root / "pilot-executor.json").get("executor_epoch") != epoch:
        raise ValueError("Original fleet executor registration changed")
    lock = worker.path_in(root, "node-mutation.lock")
    with lock.open("a") as stream:
        worker.fcntl.flock(stream, worker.fcntl.LOCK_EX | worker.fcntl.LOCK_NB)
        if _read(root / "pilot-executor.json").get("executor_epoch") != epoch:
            raise ValueError("Original fleet executor changed while locking")
        yield


def _lease_window(deadline, minimum, maximum):
    return type(deadline) in (float, int) and math.isfinite(deadline) and minimum < deadline <= maximum


def _role_limits(node, component):
    """Split shared node limits so the router and engine stay within the one reviewed quota."""
    limits = node["limits"]
    nano = int(limits["cpu_cores"] * 1_000_000_000)
    memory = int(limits["memory_gib"] * 1024**3)
    disk = int(limits["disk_gib"] * 1024**3)
    if node["role"] == "prefill":
        def allocate(total):
            router = total // 8
            return router if component == "router" else total - router
        nano, memory, disk = (allocate(n) for n in (nano, memory, disk))
    # Docker shares shm and task tmpfs limits across all processes in this container.
    shm = min(memory // 4, disk // 2)
    return nano, memory, shm, disk - shm


def _restricted(row, *, require_auto_remove=True):
    host = row["HostConfig"]
    return (host.get("Privileged") is False and host.get("ReadonlyRootfs") is True
            and type(host.get("AutoRemove")) is bool and (host["AutoRemove"] or not require_auto_remove) and host.get("CapDrop") == ["ALL"]
            and set(host.get("SecurityOpt") or ()) in ({"no-new-privileges"}, {"no-new-privileges:true"})
            and (host.get("RestartPolicy") or {}).get("Name") in {"no", ""}
            and host.get("PidMode") in {"", None} and host.get("IpcMode") in {"private", ""}
            and host.get("UTSMode") in {"", None} and host.get("UsernsMode") in {"", None}
            and not any(host.get(k) for k in ("CapAdd", "PortBindings", "PublishAllPorts", "DeviceRequests",
                                              "DeviceCgroupRules", "Binds", "VolumesFrom", "Links")))


def _holder(command, profile, scope, deadline, *, before_start=False):
    ident = profile["relay_container_id"]
    if not _match(ident, HEX64):
        raise ValueError("A pinned, task-owned SSH/TCP relay container is required")
    row = _inspect(command, "container", ident)
    config, host, state = row["Config"], row["HostConfig"], row["State"]
    labels = config.get("Labels") or {}
    expected = {"pilot.pd.relay": scope["task_id"], "pilot.pd.plan": scope["plan_digest"],
                "pilot.pd.node": scope["server_id"], "pilot.pd.role": scope["role"],
                "pilot.pd.epoch": scope["executor_epoch"]}
    argv = config.get("Cmd") or []
    # This separately staged relay is part of the observer's prelaunch baseline.
    # Its own PID1 bounds it even if the site or SSH coordinator disappears.
    if (any(labels.get(key) != value for key, value in expected.items())
            or row.get("Image") != profile["relay_image_digest"]
            or not _match(row.get("Image"), "sha256:" + HEX64)
            or host.get("NetworkMode") != "none" or not _restricted(row)
            or host.get("Devices") or host.get("Mounts") or row.get("Mounts")
            or not _match(config.get("User"), r"[1-9][0-9]*:[1-9][0-9]*")
            or state.get("Running") is not (not before_start) or state.get("Paused") or state.get("Restarting")
            or before_start and state.get("Status") != "created"
            or config.get("Entrypoint") != ["python3"] or len(argv) < 4
            or argv[:2] != ["-c", worker.LEASE_SUPERVISOR]
            or worker.digest(argv[3:]) != profile["relay_command_digest"]):
        raise ValueError("Registered SSH/TCP relay isolation, ownership or lease supervisor differs")
    cutoff = float(argv[2])
    if not math.isfinite(cutoff) or not deadline <= cutoff <= time.time() + 86400:
        raise ValueError("Relay lease does not cover the reviewed model run")
    return ident


COUNTERS = ("route", *(f"rank-{rank}" for rank in range(8)))


def _channel(cap, scope):
    root = _local_path(cap["root"])
    run = root / scope["run_id"]
    channel = run / "channel"
    uid, gid = cap["observer_uid"], cap["writer_gid"]
    for path in (root, run, channel):
        info = path.lstat()
        if (path.resolve(strict=True) != path or not stat.S_ISDIR(info.st_mode) or info.st_uid != uid
                or info.st_mode & 0o022 or (path == channel and (info.st_gid != gid or stat.S_IMODE(info.st_mode) != 0o750))):
            raise ValueError("Untrusted observer channel directory")
    slots = set(COUNTERS)
    if {p.name for p in channel.iterdir()} != slots | {"events.sock"}:
        raise ValueError("Unexpected entries in observer channel")
    for name in (*slots, "events.sock"):
        info = (channel / name).lstat()
        expected = stat.S_ISSOCK(info.st_mode) if name == "events.sock" else stat.S_ISREG(info.st_mode) and info.st_size == 16
        if not expected or (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode), info.st_nlink) != (uid, gid, 0o660, 1):
            raise ValueError("Untrusted observer channel entry")
    return channel


def _flags(node, component, scope, profile, record, bindings, recipe, overlay=None, packages=None):
    name = _name(scope, component)
    rdma = record.get("rdma")
    holder_id = rdma["holder_id"] if rdma else profile["relay_container_id"]
    args = ["container", "create", "--name", name, "--pull", "never", "--rm", "--read-only",
            "--runtime", "runc", "--network", "container:" + holder_id, "--ipc", "private",
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--user", "65534:65534",
            "--log-driver", "none", "--no-healthcheck", "--entrypoint", "python3", "--pids-limit", str(profile["pid_limit"])]
    for key, value in _labels(scope, component, record["claim"]).items():
        args += ["--label", key + "=" + value]
    nano, memory, shm, writable = _role_limits(node, component)
    args += ["--cpus", format(nano / 1e9, ".9f"), "--memory", str(memory), "--memory-swap", str(memory),
             "--shm-size", str(shm), "--tmpfs", f"/tmp:rw,nosuid,nodev,size={writable},mode=1777"]
    env = {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1", "HOME": "/tmp", "TMPDIR": "/tmp",
           "XDG_CACHE_HOME": "/tmp/cache", **recipe["material"]["environment"].get(component, {})}
    if recipe.get("image_python_path"):
        env["PYTHONPATH"] = worker.validate_image_python_path(recipe["image_python_path"])
    if packages:
        args += ["--mount", f"type=bind,src={_local_path(str(packages))},dst=/pilot-packages,readonly,bind-propagation=rprivate,bind-recursive=readonly"]
        env["PYTHONPATH"] = "/pilot-packages" + (":" + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    argv = recipe["material"]["commands"][component]
    if component != "router":
        args += ["--mount", f"type=bind,src={profile['model_path']},dst=/model,readonly,bind-propagation=rprivate,bind-recursive=readonly"]
        if rdma:
            from . import pd_site_overlay, pd_site_rdma_model

            args += ["--ulimit", f"memlock={memory}:{memory}"]
            env.update(PYTHONPYCACHEPREFIX=pd_site_overlay.CACHE_PREFIX, PYTHONDONTWRITEBYTECODE="1")
            argv = pd_site_rdma_model.guard(profile, record, argv)
        if overlay:
            from . import pd_site_overlay

            for mount in overlay["mounts"]:
                args += ["--mount", mount]
            env.update(PYTHONPYCACHEPREFIX=pd_site_overlay.CACHE_PREFIX, PYTHONDONTWRITEBYTECODE="1")
            argv = pd_site_overlay.guard(overlay, argv)
        groups = set(bindings["groups"])
        capture = profile.get("capture")
        if capture:
            source = _channel(capture, scope)
            dest = "/run/pilot-pd-evidence"
            args += ["--mount", f"type=bind,src={source},dst={dest},readonly,bind-recursive=disabled"]
            for slot in COUNTERS:
                args += ["--mount", f"type=bind,src={source / slot},dst={dest}/{slot}"]
            groups.add(capture["writer_gid"])
        for group in sorted(groups):
            args += ["--group-add", str(group)]
        for device in bindings["devices"]:
            args += ["--device", f"{device}:{device}:rw"]
        env["MUSA_VISIBLE_DEVICES"] = ",".join(bindings["visible_ids"])
    for key, value in sorted(env.items()):
        args += ["--env", key + "=" + value]
    return [*args, scope["image_digest"], "-c", worker.LEASE_SUPERVISOR, str(record["deadline"]),
            *argv]


def _sandbox(row, flags, image):
    """Compare daemon-effective configuration with our original argv before start."""
    end = flags.index(row["Image"])
    options = flags[2:end]

    def values(option):
        return [options[i + 1] for i in range(len(options) - 1) if options[i] == option]

    def one(option):
        value, = values(option)
        return value

    def env_map(items):
        pairs = [pair.split("=", 1) for pair in items or ()]
        value = dict(pairs)
        if len(value) != len(pairs):
            raise ValueError("Duplicate Docker environment setting")
        return value

    cfg, host = row["Config"], row["HostConfig"]
    if values("--ulimit"):
        limit = int(one("--memory"))
        effective = [entry for entry in host.get("Ulimits") or () if entry.get("Name") == "memlock"]
        if one("--ulimit") != f"memlock={limit}:{limit}" or effective != [{"Name": "memlock", "Hard": limit, "Soft": limit}]:
            raise ValueError("RDMA model locked-memory quota differs from the approved engine memory")
    expected_mounts = {}
    for value in values("--mount"):
        fields = dict(item.partition("=")[::2] for item in value.split(","))
        expected_mounts[fields["dst"]] = (fields["src"], "readonly" in fields, fields.get("bind-recursive"))
    actual_mounts = {}
    for mount in host.get("Mounts") or ():
        opts = mount.get("BindOptions") or {}
        if mount.get("Type") != "bind" or mount["Target"] in actual_mounts or opts.get("Propagation") not in (None, "", "rprivate"):
            raise ValueError("Unexpected mount in PD Docker sandbox")
        recursive = "readonly" if opts.get("ReadOnlyForceRecursive") else "disabled" if opts.get("NonRecursive") else None
        if recursive == "readonly" and opts.get("Propagation") != "rprivate":
            raise ValueError("Recursive read-only binds require private propagation")
        actual_mounts[mount["Target"]] = (mount["Source"], bool(mount.get("ReadOnly")), recursive)
    devices = sorted((d["PathOnHost"], d["PathInContainer"], d["CgroupPermissions"]) for d in host.get("Devices") or ())
    tmp_target, tmp_options = one("--tmpfs").split(":", 1)
    actual_env = env_map(cfg.get("Env"))
    wanted_env = env_map(image.get("Env")) | env_map(values("--env"))
    # Docker may supply its standard Linux PATH when the base image has none.
    if "PATH" not in wanted_env and actual_env.get("PATH") == "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin":
        wanted_env["PATH"] = actual_env["PATH"]
    if (not _restricted(row) or host.get("Runtime") != "runc" or host.get("NetworkMode") != one("--network")
            or cfg.get("User") != one("--user") or cfg.get("Entrypoint") != [one("--entrypoint")]
            or cfg.get("Cmd") != flags[end+1:] or actual_env != wanted_env
            or (cfg.get("Healthcheck") or {}).get("Test") != ["NONE"]
            or (host.get("LogConfig") or {}).get("Type") != "none"
            or sorted(host.get("GroupAdd") or ()) != sorted(values("--group-add"))
            or devices != sorted(tuple(d.split(":")) for d in values("--device"))
            or host.get("PidsLimit") != int(one("--pids-limit"))
            or host.get("Memory") != int(one("--memory")) or host.get("MemorySwap") != int(one("--memory-swap"))
            or host.get("NanoCpus") != round(float(one("--cpus")) * 1e9)
            or host.get("ShmSize") != int(one("--shm-size")) or host.get("Tmpfs") != {tmp_target: tmp_options}
            or cfg.get("Volumes") or actual_mounts != expected_mounts):
        raise ValueError("Actual Docker sandbox differs from the locally approved component")


def _name(scope, component):
    return "pilot-pd-" + scope["run_id"] + "-" + component


def _labels(scope, component, claim):
    return {"pilot.pd.run": scope["run_id"], "pilot.pd.task": scope["task_id"],
            "pilot.pd.scope": worker.digest(scope), "pilot.pd.component": component, "pilot.pd.claim": claim}


RELAY_WAIT = ["python3", "-I", "-S", "-B", "-c", "import signal; signal.pause()"]
RELAY_FIELDS = {"relay": "task_id", "plan": "plan_digest", "node": "server_id", "role": "role", "epoch": "executor_epoch"}


def _relay_name(record):
    return "pilot-pd-relay-" + record["task_id"] + "-" + record["role"]


def _relay_labels(record):
    return {**{"pilot.pd." + k: record[v] for k, v in RELAY_FIELDS.items()},
            "pilot.pd.claim": record["claim"], "pilot.pd.kind": "namespace-carrier"}


@contextmanager
def _relay_lock(path):
    if worker.fcntl is None:
        raise ValueError("PD relay operations require Linux file locking")
    fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_CREAT, 0o600)
    with os.fdopen(fd, "r+b") as stream:
        if not os.path.samestat(_private(path), os.fstat(fd)):
            raise ValueError("Original relay lock changed")
        worker.fcntl.flock(stream, worker.fcntl.LOCK_EX | worker.fcntl.LOCK_NB)
        yield


def _relay_output(record):
    return {"relay_container_id": record["id"], "relay_image_digest": record["image_digest"],
            "relay_command_digest": worker.digest(RELAY_WAIT)}


def _relay_scope_matches(record, scope, recipe):
    from .pd_site_gateway_enrollment import PROTOCOL

    if any(record.get(k) != v for k, v in scope.items() if k not in {"run_id", "review_digest"}):
        return False
    if "gateway_enrollment_recipe_sha256" in record and "dp_gateway_profile_sha256" in recipe:
        provisional = {k: v for k, v in recipe.items() if k != "dp_gateway_profile_sha256"}
        return recipe.get("pd_dp_protocol") == PROTOCOL and record["gateway_enrollment_recipe_sha256"] == worker.digest(provisional)
    return record.get("review_digest") == scope["review_digest"]


def _relay_argv(record):
    args = ["container", "create", "--name", _relay_name(record), "--pull", "never", "--rm", "--read-only",
            "--runtime", "runc", "--network", "none", "--ipc", "private", "--cap-drop", "ALL",
            "--security-opt", "no-new-privileges", "--user", "65534:65534", "--pids-limit", "32",
            "--memory", "134217728", "--memory-swap", "134217728", "--cpus", "0.25", "--shm-size", "8388608",
            "--no-healthcheck", "--log-driver", "none", "--entrypoint", "python3"]
    for key, value in _relay_labels(record).items():
        args += ["--label", key + "=" + value]
    return [*args, record["image_digest"], "-c", worker.LEASE_SUPERVISOR, str(record["deadline"]), *RELAY_WAIT]


def _verify_carrier(row, record):
    cfg, host = row["Config"], row["HostConfig"]
    if (cfg.get("User") != "65534:65534" or cfg.get("Cmd") != ["-c", worker.LEASE_SUPERVISOR, str(record["deadline"]), *RELAY_WAIT]
            or (cfg.get("Healthcheck") or {}).get("Test") != ["NONE"] or cfg.get("Volumes")
            or (host.get("LogConfig") or {}).get("Type") != "none" or host.get("Runtime") != "runc"
            or host.get("PidsLimit") != 32 or host.get("NanoCpus") != 250_000_000 or host.get("ShmSize") != 8388608
            or host.get("Memory") != 134217728 or host.get("MemorySwap") != 134217728 or host.get("Tmpfs")):
        raise ValueError("Daemon-effective relay resource limits differ from the local carrier policy")


def _unused_namespace(command, record):
    ids = command(["container", "ls", "-aq", "--no-trunc"]).splitlines()
    if len(ids) > 1024 or any(not _match(i, HEX64) for i in ids):
        raise ValueError("Cannot bound the Docker namespace dependency check")
    for start in range(0, len(ids), 64):
        batch = ids[start:start+64]
        rows = command(["container", "inspect", "--format", "{{.Id}} {{.HostConfig.NetworkMode}}", *batch]).splitlines()
        modes = dict(row.split(" ", 1) for row in rows)
        if set(modes) != set(batch):
            raise ValueError("Incomplete Docker namespace dependency check")
        for mode in modes.values():
            if mode.startswith("container:"):
                target = mode.partition(":")[2].lstrip("/")
                if target == _relay_name(record) or (_match(target, r"[a-f0-9]{1,64}") and record["id"].startswith(target)):
                    raise ValueError("Settle the containers using the original relay namespace before retiring it")


class PDSiteDocker:
    """Invoked by the control journal, which serializes a run through launch and recovery."""

    def __init__(self, state_dir):
        from .pd_site_lane import CarrierProbe

        self.dp_gateways = {}
        self.state = Path(state_dir).absolute()
        _private(self.state, directory=True)
        self.docker = _docker
        self.lane = CarrierProbe(self)

    def probe_lane(self, scope, body, until):
        return self.lane.run(scope, body, until)

    def _admin_scope(self, task_id, *, allow_gateway_enrollment=False):
        if not _match(task_id, HEX32):
            raise ValueError("Invalid PD task identity")
        approved = self.state / "docker-approved"
        _private(approved, directory=True)
        profile = _read(approved / (task_id + ".json"), root_owned=True)
        scope = {k: profile[k] for k in ("task_id", "plan_digest", "server_id", "role", "executor_epoch", "node_identity",
                                         "review_digest", "image_digest", "model_digest")}
        if (scope["task_id"] != task_id or not _match(scope["image_digest"], "sha256:" + HEX64)
                or not _match(scope["executor_epoch"], HEX32) or not _match(scope["review_digest"], HEX64)
                or not _match(scope["model_digest"], HEX64) or not _match(scope["server_id"], r"[A-Za-z0-9_-]{1,64}")):
            raise ValueError("Invalid local PD enrollment")
        self._approval(scope, profile["recipe"], allow_gateway_enrollment=allow_gateway_enrollment)
        return profile, scope

    def check_candidates(self, task_id):
        from . import pd_site_overlay
        from .pd_site_packages import verified_cache

        profile, scope = self._admin_scope(task_id, allow_gateway_enrollment=True)
        if "candidates" not in profile:
            raise ValueError("No candidate archive registered for this task")
        with _node_lock(_local_path(profile["executor_root"]), scope["executor_epoch"]):
            self._daemon(profile["daemon_id"])
            _holder(self.docker, profile, scope, time.time() + 15)
            verified_cache(profile, scope)
            report, _ = pd_site_overlay.prepare(self.docker, self.state, scope, profile)
            return report

    def _relay_path(self, task_id):
        if not _match(task_id, HEX32):
            raise ValueError("Invalid PD relay task identity")
        directory = self.state / "relay-claims"
        directory.mkdir(mode=0o700, exist_ok=True)
        _private(directory, directory=True)
        return directory / (task_id + ".json")

    def _relay_find(self, record):
        query = ["container", "ls", "-aq", "--no-trunc", "--filter"]
        name = _relay_name(record)
        ids = set(self.docker(query + ["name=^/" + name + "$"]).splitlines())
        ids.update(self.docker(query + ["label=pilot.pd.claim=" + record["claim"]]).splitlines())
        if record.get("id"):
            ids.update(self.docker(query + ["id=" + record["id"]]).splitlines())
        if not ids:
            if not record.get("id"):
                raise ValueError("Relay creation is uncertain; reconcile the original claim")
            return None
        if len(ids) != 1:
            raise ValueError("Conflicting PD relay identity")
        ident, = ids
        if not _match(ident, HEX64) or record.get("id") not in {None, ident}:
            raise ValueError("PD relay was replaced")
        row = _inspect(self.docker, "container", ident)
        if (row.get("Name") != "/" + name or row.get("Image") != record["image_digest"]
                or any((row["Config"].get("Labels") or {}).get(k) != v for k, v in _relay_labels(record).items())):
            raise ValueError("PD relay name, image or original claim differs")
        return row

    def prepare_relay(self, task_id, deadline):
        """Locally create one immutable CPU-only namespace carrier for the reviewed task."""
        path = self._relay_path(task_id)
        with _relay_lock(path.with_suffix(".lock")), ExitStack() as locks:
            profile, scope = self._admin_scope(task_id, allow_gateway_enrollment=True)
            if profile["recipe"]["transport"] != "ssh_tcp":
                raise ValueError("A relay is only available for the reviewed SSH/TCP recipe")
            locks.enter_context(_node_lock(_local_path(profile["executor_root"]), scope["executor_epoch"]))
            self._daemon(profile["daemon_id"])
            record = _read(path) if path.exists() else None
            if record is None:
                from .pd_site_gateway_enrollment import ENROLLMENT

                now = time.time()
                if not _lease_window(deadline, now + profile["recipe"]["duration_seconds"], now + 86400):
                    raise ValueError("Relay lease must cover the reviewed task duration and end within one day")
                if any(profile.get(k) for k in ("relay_container_id", "relay_image_digest", "relay_command_digest")):
                    raise ValueError("Task already names an independently prepared relay")
                image = _inspect(self.docker, "image", scope["image_digest"])
                if image.get("Os") != "linux" or image["Config"].get("Volumes"):
                    raise ValueError("Relay requires a cached Linux image with no implicit Docker volumes")
                record = {**scope, "daemon": profile["daemon_id"], "root": str(_local_path(profile["executor_root"])),
                          "id": None, "claim": secrets.token_hex(16),
                          "deadline": deadline, "phase": "creating"}
                if profile.get("purpose") == ENROLLMENT:
                    record["gateway_enrollment_recipe_sha256"] = worker.digest(profile["recipe"])
                if self.docker(["container", "ls", "-aq", "--no-trunc", "--filter", "name=^/" + _relay_name(record) + "$"]):
                    raise ValueError("Relay container name is already occupied")
                worker.atomic(path, record)
                ident = self.docker(_relay_argv(record))
                if not _match(ident, HEX64):
                    raise ValueError("Unconfirmed relay creation")
                record.update(id=ident, phase="created")
                worker.atomic(path, record)
            elif (not _relay_scope_matches(record, scope, profile["recipe"]) or record["daemon"] != profile["daemon_id"]
                    or deadline != record["deadline"] or record["phase"] in {"retiring", "retired"}
                    or time.time() >= deadline):
                raise ValueError("Original relay claim is different, retired or expired")
            row = self._relay_find(record)
            if not row:
                raise ValueError("Original relay no longer exists")
            record["id"] = row["Id"]
            output = _relay_output(record)
            if any(profile.get(k) not in (None, v) for k, v in output.items()):
                raise ValueError("Local relay registration differs from the original claim")
            _verify_carrier(row, record)
            if record["phase"] in {"creating", "created"}:
                _holder(self.docker, output, scope, deadline, before_start=True)
                record["phase"] = "starting"
                worker.atomic(path, record)
                self.docker(["container", "start", row["Id"]])
            _holder(self.docker, output, scope, deadline)  # A missing start reply is never replayed.
            record["phase"] = "running"
            worker.atomic(path, record)
            return output

    def retire_relay(self, task_id):
        """Fence the carrier; remove only the original labeled object and retain its audit record."""
        path = self._relay_path(task_id)
        with _relay_lock(path.with_suffix(".lock")):
            from .pd_site_lane import active

            if active(self.state, task_id):
                raise ValueError("Wait for the original fixed CPU carrier probe to settle or expire")
            record = _read(path)
            if record["task_id"] != task_id:
                raise ValueError("Relay receipt belongs to another task")
            _verify_node(self.state, record["node_identity"])
            self._daemon(record["daemon"])
            if record["phase"] == "retired":
                return {"retired": True}
            record["phase"] = "retiring"
            worker.atomic(path, record)
            with _node_lock(_local_path(record["root"]), record["executor_epoch"]):
                row = self._relay_find(record)
                if row:
                    record["id"] = row["Id"]
                    worker.atomic(path, record)
                    _unused_namespace(self.docker, record)
                    try:
                        self.docker(["container", "rm", "--force", row["Id"]])
                    except (OSError, ValueError, subprocess.TimeoutExpired):
                        if self._relay_find(record):
                            raise
                    if self._relay_find(record):
                        raise ValueError("Original relay removal is unconfirmed")
            record["phase"] = "retired"
            worker.atomic(path, record)
            return {"retired": True}

    def _approval(self, scope, recipe, *, allow_gateway_enrollment=False):
        from .pd_site_gateway_enrollment import ENROLLMENT, PROTOCOL, validate_recipe

        if not _match(scope.get("task_id"), HEX32):
            raise ValueError("Invalid PD task identity")
        directory = self.state / "docker-approved"
        try:
            approval_directory = _private(directory, directory=True)
            profile = _read(directory / (scope["task_id"] + ".json"))
        except FileNotFoundError:
            raise AdmissionIssue("profile_missing") from None
        _verify_node(self.state, scope["node_identity"])
        plan, expected = profile["plan"], profile["recipe"]
        enrollment = allow_gateway_enrollment and profile.get("purpose") == ENROLLMENT
        dp_fields = {"pd_dp_protocol", "dp_gateway_profile_sha256", "upstream_sources", "dp_capture_sources"}
        if plan.get("pd_dp_protocol") or dp_fields.intersection(expected) or "dp_fixed_gateway" in profile or enrollment:
            if plan.get("pd_dp_protocol") != PROTOCOL:
                raise AdmissionIssue("image_sources")
            validate_recipe(scope, profile, enrollment)
        formal = "rdma_model" in expected
        if "runtime_packages" in expected:
            from .pd_site_packages import validate_material

            bounds = validate_material(expected["runtime_packages"], scope["image_digest"], expected["node"]["limits"]["disk_gib"])
            if "candidates" in profile and any(n.split(".", 1)[0] == "sglang" for n in bounds["allowed_entries"]):
                raise ValueError("Role candidates require SGLang in the pinned image; the offline cache shadows that package")
        if "image_python_path" in expected and not worker.validate_image_python_path(expected["image_python_path"]):
            raise ValueError("Invalid enrolled image Python path")
        node, = [n for n in plan["nodes"] if n["role"] == scope["role"] and n["server_id"] == scope["server_id"]]
        if ("head_slice_sources" in expected or "pd_aux_protocol" in expected or plan.get("pd_aux_protocol") is not None
                or len({len(n["gpu_ids"]) for n in plan["nodes"]}) > 1):
            ranked = ranked_aux_contraction(plan)
            if (not (head_slice_fanout(plan) or ranked) or ("pd_aux_protocol" in expected) != ranked
                    or expected.get("pd_aux_protocol") != plan.get("pd_aux_protocol")
                    or expected.get("head_slice_sources") != head_slice_sources(scope["role"], aux_protocol=plan.get("pd_aux_protocol"))
                    or "candidates" not in profile or profile.get("capture") is None):
                raise AdmissionIssue("image_sources", "Unequal TP requires enrolled role candidates and the observer channel")
        purpose = ENROLLMENT if enrollment else "rdma_model_deployment" if formal else "model_deployment"
        if (profile.get("schema") != 1 or formal != ("rdma_model" in profile)
                or profile.get("purpose", "model_deployment") != purpose
                or scope["role"] not in {"prefill", "decode"}
                or plan["mode"] != "sglang_pd" or plan["pd_transport"] != ("rdma" if formal else "ssh_tcp")
                or worker.digest(plan) != scope["plan_digest"] or not _same(expected, recipe)
                or not _same(expected["node"], node) or expected["model_path"] != profile["model_path"]
                or any(profile.get(k) != scope[k] for k in ("task_id", "executor_epoch", "model_digest", "image_digest",
                                                             "node_identity", "server_id", "role", "review_digest", "plan_digest"))
                or node["gpu_ids"] != sorted(node["gpu_ids"])
                or type(profile["pid_limit"]) is not int or not 2 <= profile["pid_limit"] <= 65536):
            raise ValueError("PD plan differs from this site's approved MUSA task")
        if profile.get("capture") is not None:
            cap = profile["capture"]
            if (not isinstance(cap, dict) or set(cap) != {"root", "observer_uid", "writer_gid"}
                    or any(type(cap[k]) is not int or not 1 <= cap[k] < 2**32 - 1 for k in ("observer_uid", "writer_gid"))
                    or cap["observer_uid"] == 65534):
                raise ValueError("Invalid registered observer channel")
            _local_path(cap["root"])
        if "candidates" in profile:
            candidates = profile["candidates"]
            if (not isinstance(candidates, dict) or set(candidates) != {"archive_sha256"}
                    or not _match(candidates.get("archive_sha256"), HEX64)):
                raise ValueError("Invalid candidate archive registration")
        if formal or "candidates" in profile or "runtime_packages" in expected:
            if os.name == "posix" and approval_directory.st_uid != 0:
                raise ValueError("Source enrollment requires the administrator-owned approval directory")
            if not _same(profile, _read(directory / (scope["task_id"] + ".json"), root_owned=True)):
                raise ValueError("Source enrollment changed")
        roles = {node["role"], "router"} if node["role"] == "prefill" else {"decode"}
        material = expected["material"]
        if (set(material) != {"commands", "environment"} or set(material["commands"]) != roles
                or set(material["environment"]) not in (roles, {node["role"]} if formal else roles)
                or expected["transport"] != plan["pd_transport"]
                or any(argv[:3] != ["python3", "-m", "sglang_router.launch_router" if role == "router"
                                    else "sglang.launch_server"] for role, argv in material["commands"].items())):
            raise ValueError("Invalid enrolled PD command material")
        return profile, node, expected

    def _daemon(self, expected):
        if not isinstance(expected, str) or not expected or self.docker(["info", "--format", "{{.ID}}"]) != expected:
            raise ValueError("Original Docker daemon identity differs")

    def _holder_lock(self, profile, node, lease):
        if "rdma_model" not in profile["recipe"]:
            return nullcontext()
        from . import pd_site_rdma_model as rdma

        vf = rdma.enrollment(self.state, profile, node, lease)
        return rdma.lock(self.state, vf["container_id"])

    def _admit(self, scope, profile, node, lease):
        from . import pd_site_rdma_model as rdma
        from .pd_site_lane import active
        from .pd_site_packages import verified_cache

        environment = profile["recipe"]["material"]["environment"]
        if environment[node["role"]].get(AUX_TCP_ENV) != "1" or AUX_TCP_ENV in environment.get("router", {}):
            raise ValueError("The approved model role requires TCP auxiliary transfer")
        if active(self.state,scope["task_id"]):
            raise ValueError("The original CPU carrier probe still holds its loopback port")
        self._daemon(profile["daemon_id"])
        carrier = self.state / "relay-claims" / (scope["task_id"] + ".json")
        formal = "rdma_model" in profile["recipe"]
        if carrier.exists():
            if formal:
                raise ValueError("The RDMA model task already owns an SSH/TCP carrier")
            original = _read(carrier)
            if (original["phase"] != "running" or original["id"] != profile["relay_container_id"]
                    or "gateway_enrollment_recipe_sha256" in original and
                    (original["daemon"] != profile["daemon_id"] or original["root"] != str(_local_path(profile["executor_root"])))
                    or not _relay_scope_matches(original, scope, profile["recipe"])):
                raise ValueError("The task's original relay is not available for a new launch")
        vf = None
        baseline = None
        if formal:
            vf = rdma.enrollment(self.state, profile, node, lease)
            pin = profile["rdma_model"]["holder_profile_sha256"]
            baseline = {"holder_id": vf["container_id"], "holder_profile_sha256": pin,
                        "runtime_sha256": rdma.observe(self, scope, pin),
                        "namespace": [vf["namespace"]["device"], vf["namespace"]["inode"]],
                        "verbs": {v["name"]: v["major_minor"] for v in vf["verbs"].values()}}
        else:
            holder = _holder(self.docker, profile, scope, lease)
            if "dp_gateway_profile_sha256" in profile["recipe"]:
                from .pd_site_gateway_enrollment import check_live

                check_live(self, scope, profile, holder)
        image = _inspect(self.docker, "image", profile["image_digest"])
        if image.get("Os") != "linux" or not isinstance(image.get("Config"), dict) or image["Config"].get("Volumes"):
            raise ValueError("Reviewed Linux image must not create implicit Docker volumes")
        if formal and image.get("Architecture") != "amd64":
            raise ValueError("The pinned Mooncake model library requires Linux x86_64")
        overlay = None
        packages = verified_cache(profile, scope)
        if "candidates" in profile:
            from . import pd_site_overlay

            report, overlay = pd_site_overlay.prepare(self.docker, self.state, scope, profile)
            if not report["compatible"]:
                failed = [name for name, item in report["files"].items() if item["status"] != "matched"]
                raise AdmissionIssue("image_sources", "Cached SGLang image incompatible with the reviewed candidates: " + ", ".join(failed))
        if "head_slice_sources" in profile["recipe"] and (not overlay or overlay["pins"] != profile["recipe"]["head_slice_sources"]):
            raise AdmissionIssue("image_sources", "Installed role candidates differ from the reviewed head-slice capture")
        if (overlay and "pd_aux_protocol" not in profile["recipe"]
                and overlay["pins"] == head_slice_sources(scope["role"], aux_protocol="source_rank_v1")):
            raise AdmissionIssue("image_sources", "Source-ranked role candidates require their approved TP4 to TP2 recipe")
        path = _local_path(profile["model_path"])
        if path.resolve(strict=True) != path or _tree_digest(path) != profile["model_tree_digest"]:
            raise AdmissionIssue("model_changed", "Model tree differs from its locally verified manifest")
        ids = node["gpu_ids"]
        bindings = worker.musa_device_bindings(ids, profile["device_templates"], profile["shared_devices"])
        if formal:
            bindings = rdma.bind_devices(bindings, vf)
        free, busy = worker.musa_capacity()
        root = _local_path(profile["executor_root"])
        for gpu in ids:
            if gpu in busy or free.get(gpu, 0) <= 0 or worker.path_in(root, f"locks/musa-{gpu}.json").exists():
                raise AdmissionIssue("gpu_unavailable", "Approved physical GPU is unavailable or reserved")
        return bindings, image["Config"], overlay, packages, baseline

    def admit(self, scope, recipe):
        profile, node, _ = self._approval(scope, recipe)
        lease = time.time() + recipe["duration_seconds"]
        with _node_lock(_local_path(profile["executor_root"]), scope["executor_epoch"]), self._holder_lock(profile, node, lease):
            self._admit(scope, profile, node, lease)
        result = dict.fromkeys(ADMISSION, True)
        if recipe.get("pd_dp_protocol") == "attention_dp2_gateway_v1":
            from .pd_site_gateway_control import gateway_profile_sha256

            result["dp_gateway_profile_sha256"] = gateway_profile_sha256(scope, profile)
            result["gateway_observer_uid"] = profile["capture"]["observer_uid"]
        return result

    def gateway_operation(self, action, scope, body):
        from .pd_site_gateway_control import (
            GatewayControl,
            guest_arguments,
            guest_spec,
            route_binding,
        )

        path, record = self._journal(scope)
        if (not record or record.get("fenced") or not record.get("dp_gateway_holder")
                or record["deadline"] <= time.time() or record.get("settled")):
            raise ValueError("No live approved model gateway launch")
        run = scope["run_id"]
        gate = self.dp_gateways.get(run)
        if action == "dp_gateway_prepare":
            if gate is None:
                if "dp_gateway_claim" in record:
                    raise ValueError("Initial gateway already claimed; recover the original run")
                profile = _read(self.state / "docker-approved" / (scope["task_id"] + ".json"), root_owned=True)
                route, ports = route_binding(scope, body)
                if body["holders"][scope["role"]] != record["dp_gateway_holder"]:
                    raise ValueError("Gateway prepare differs from its accepted site holder")
                spec = guest_spec(scope, body, route, ports, record["deadline"], profile["capture"]["observer_uid"])
                argv = b"\x00".join(arg.encode() for arg in guest_arguments(spec)) + b"\x00"
                record["dp_gateway_claim"] = {"request_id": body["request_id"], "route_sha256": route,
                                              "command_sha256": hashlib.sha256(argv).hexdigest()}
                worker.atomic(path, record)
                gate = GatewayControl(self, scope, body, record, profile)
                self.dp_gateways[run] = gate
                record["dp_gateway_process"] = gate.gateway
                worker.atomic(path, record)
            if gate.request != body:
                raise ValueError("Changed model gateway preparation")
            gate.check()
            return {"request_id": body["request_id"], "route_sha256": gate.route, "gateway": gate.gateway}
        archive = path.with_suffix(".gateway.json")
        if action == "dp_gateway_close" and archive.exists():
            closed = _read(archive, limit=2*1024**2)
            claim = record["dp_gateway_claim"]
            if (body != {k: claim[k] for k in ("request_id", "route_sha256")}
                    or body != {k: closed[k] for k in ("request_id", "route_sha256")} or closed["closed"] is not True
                    or closed["gateway_receipt"]["scope"] != scope or closed["gateway_receipt"]["gateway"] != record["dp_gateway_process"]
                    or "dp_gateway_closed" in record and record["dp_gateway_closed"] != worker.digest(closed)):
                raise ValueError("Foreign sealed gateway request")
            return closed
        if gate is None:
            raise ValueError("Original live gateway unavailable")
        if action == "dp_gateway_exchange":
            return gate.exchange(body)
        if action != "dp_gateway_close":
            raise ValueError("Unsupported model gateway operation")
        closed = gate.close(body)
        if len(json.dumps(closed).encode()) > 2*1024**2:
            raise ValueError("Sealed model gateway receipt exceeded its wire budget")
        worker.atomic(archive, closed, private=True)
        record["dp_gateway_closed"] = worker.digest(closed)
        worker.atomic(path, record)
        self.dp_gateways.pop(run, None)
        return closed

    def _journal(self, scope):
        if not _match(scope.get("run_id"), HEX32) or not _match(scope.get("task_id"), HEX32):
            raise ValueError("Invalid PD Docker run identity")
        directory = self.state / "docker-runs"
        directory.mkdir(mode=0o700, exist_ok=True)
        _private(directory, directory=True)
        path = directory / (scope["run_id"] + ".json")
        record = _read(path) if path.exists() else None
        if record and not _same(record["scope"], scope):
            raise ValueError("PD Docker journal belongs to another frozen scope")
        return path, record

    def launch(self, scope, recipe, baseline_sha256, lease_deadline):
        from . import pd_site_rdma_model as rdma

        profile, node, trusted = self._approval(scope, recipe)
        root = _local_path(profile["executor_root"])
        with _node_lock(root, scope["executor_epoch"]), self._holder_lock(profile, node, lease_deadline):
            path, existing = self._journal(scope)
            if existing or not _match(baseline_sha256, HEX64):
                raise ValueError("Original PD Docker run already claimed or missing baseline")
            now = time.time()
            if not _lease_window(lease_deadline, now, now + trusted["duration_seconds"]):
                raise ValueError("PD run lease is expired or exceeds admission")
            bindings, image, overlay, packages, vf = self._admit(scope, profile, node, lease_deadline)
            record = {"scope": scope, "baseline": baseline_sha256, "deadline": lease_deadline,
                      "root": str(root), "daemon": profile["daemon_id"], "gpus": node["gpu_ids"],
                      "claim": secrets.token_hex(16), "components": {}, "releasing": [], "fenced": False}
            if vf:
                record["rdma"] = vf
            if recipe.get("pd_dp_protocol") == "attention_dp2_gateway_v1":
                from .pd_site_gateway_control import live_holder

                record["dp_gateway_holder"], _ = live_holder(self, scope, profile, lease_deadline)
                if record["dp_gateway_holder"]["profile_sha256"] != recipe["dp_gateway_profile_sha256"]:
                    raise ValueError("Gateway holder differs from the original role approval")
            worker.atomic(path, record)
            for gpu in node["gpu_ids"]:
                worker.atomic(worker.path_in(root, f"locks/musa-{gpu}.json"), self._lock_row(record))
            for component in trusted["material"]["commands"]:
                if time.time() >= lease_deadline:
                    raise TimeoutError("PD Docker lease expired before creation")
                flags = _flags(node, component, scope, profile, record, bindings, trusted, overlay, packages)
                part = {"phase": "creating", "id": None}
                record["components"][component] = part
                worker.atomic(path, record)
                ident = self.docker(flags)
                if not _match(ident, HEX64):
                    raise ValueError("Missing daemon-assigned PD container ID")
                part.update(id=ident, phase="created")
                worker.atomic(path, record)
                _sandbox(self._owned(record, component, ident), flags, image)
                if vf:
                    current, _, _ = self._approval(scope, recipe)
                    if current != profile:
                        raise ValueError("The RDMA model approval changed before start")
                    rdma.enrollment(self.state, profile, node, lease_deadline)
                    rdma.recheck(self, record)
                if time.time() >= lease_deadline:
                    raise TimeoutError("PD Docker lease expired before starting container")
                part["phase"] = "starting"
                worker.atomic(path, record)
                self.docker(["container", "start", ident])
                part["phase"] = "started"
                if vf:
                    part["generation"] = rdma.generation(self, record, component, vf["namespace"])
                worker.atomic(path, record)
                if vf:
                    rdma.recheck(self, record)
            if vf:
                if time.time() >= lease_deadline:
                    raise TimeoutError("RDMA model lease expired before acknowledging the original engine")
                engine = record["components"][scope["role"]]
                return {"container_id": engine["id"], "runtime_sha256": engine["generation"]["runtime_sha256"],
                        "holder_profile_sha256": vf["holder_profile_sha256"]}
            return record.get("dp_gateway_holder", True)

    @staticmethod
    def _lock_row(record):
        return {"task_id": record["scope"]["task_id"], "pd_run": record["scope"]["run_id"],
                "scope_digest": worker.digest(record["scope"]), "pd_claim": record["claim"]}

    def _owned(self, record, component, ident):
        row = _inspect(self.docker, "container", ident)
        scope = record["scope"]
        if (row.get("Name") != "/" + _name(scope, component) or row.get("Image") != scope["image_digest"]
                or any((row["Config"].get("Labels") or {}).get(k) != v
                       for k, v in _labels(scope, component, record["claim"]).items())):
            raise ValueError("Docker container identity differs from the original PD component")
        return row

    def _locate(self, record, component):
        part = record["components"][component]
        name = _name(record["scope"], component)
        query = ["container", "ls", "-aq", "--no-trunc"]
        ids = set(self.docker(query + ["--filter", "name=^/" + name + "$"]).splitlines())
        ids.update(self.docker(query + ["--filter", "label=pilot.pd.claim=" + record["claim"],
                                        "--filter", "label=pilot.pd.component=" + component]).splitlines())
        if part["id"] is not None:
            ids.update(self.docker(query + ["--filter", "id=" + part["id"]]).splitlines())
        if not ids:
            if part["id"] is None:
                raise ValueError("Daemon create is uncertain; original container has not appeared")
            return None
        if len(ids) != 1:
            raise ValueError("PD component was replaced; refusing to modify it")
        ident, = ids
        if not _match(ident, HEX64) or part["id"] not in {None, ident}:
            raise ValueError("PD component was replaced; refusing to modify it")
        self._owned(record, component, ident)
        return ident

    def _remove(self, path, record, component):
        part = record["components"][component]
        ident = self._locate(record, component)
        if ident:
            part["id"] = ident
            worker.atomic(path, record)
            try:
                self.docker(["container", "rm", "--force", ident])
            except (OSError, ValueError, subprocess.TimeoutExpired):
                # --rm can win this race; a fresh, successful absence check is required.
                if self._locate(record, component):
                    raise
            if self._locate(record, component):
                raise ValueError("PD container removal is unconfirmed")
        part["phase"] = "removed"
        worker.atomic(path, record)

    def fence(self, scope):
        path, record = self._journal(scope)
        if record is None:
            worker.atomic(path, {"scope": scope, "fenced": True, "components": {}, "settled": False})
            return True
        record["fenced"] = True
        worker.atomic(path, record)
        gate = self.dp_gateways.pop(scope["run_id"], None)
        if gate is not None:
            gate.abort()
        if record.get("dp_gateway_claim"):
            from .pd_site_gateway_control import recover_guest

            recover_guest(self, record)
        if "root" in record:
            with _node_lock(_local_path(record["root"]), scope["executor_epoch"]):
                _verify_node(self.state, scope["node_identity"])
                self._daemon(record["daemon"])
                for component, part in record["components"].items():
                    if part["phase"] in {"creating", "starting"}:
                        # A lost create/start may still be in flight at the daemon.
                        # Its original ID must be reconciled before acknowledging.
                        self._remove(path, record, component)
        return True

    def settle(self, scope):
        from . import pd_site_rdma_model as rdma

        path, record = self._journal(scope)
        if not record or not record["fenced"]:
            raise ValueError("Fence the original Docker run before settlement")
        if "root" not in record:
            return False
        _verify_node(self.state, scope["node_identity"])
        root = _local_path(record["root"])
        vf = record.get("rdma")
        with _node_lock(root, scope["executor_epoch"]), (rdma.lock(self.state, vf["holder_id"]) if vf else nullcontext()):
            self._daemon(record["daemon"])
            for component in reversed(list(record["components"])):
                self._remove(path, record, component)
            if vf and rdma.observe(self, scope, vf["holder_profile_sha256"]) != vf["runtime_sha256"]:
                raise ValueError("The registered RDMA model holder did not return to its original generation")
            for gpu in record["gpus"]:
                lock = worker.path_in(root, f"locks/musa-{gpu}.json")
                if lock.exists():
                    claim = _read(lock)
                    if _same(claim, self._lock_row(record)):
                        if gpu not in record["releasing"]:
                            record["releasing"].append(gpu)
                            worker.atomic(path, record)
                        lock.unlink()
                        if os.name == "posix":
                            worker.sync_directory(lock.parent)
                    elif gpu not in record["releasing"]:
                        raise ValueError("Node GPU lock differs from the original PD run")
            record["settled"] = True
            worker.atomic(path, record)
        return bool(record["components"])


def main(argv=None, *, owner=True):
    parser = argparse.ArgumentParser(description="Prepare local enrollment for a PD Docker site")
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("attest-node")
    for action in ("prepare-relay", "retire-relay", "check-candidates", "check-fixed-gateway"):
        operation = sub.add_parser(action)
        operation.add_argument("--state-dir", type=Path, required=True)
        operation.add_argument("--task-id", required=True)
        if action == "prepare-relay":
            operation.add_argument("--deadline", type=int, required=True, help="Absolute Unix expiry time")
        if action == "check-fixed-gateway":
            operation.add_argument("--pid", type=int, required=True, help="Host PID of the reviewed fixed peer proxy")
            operation.add_argument("--cmdline-sha256", required=True, help="SHA-256 of its complete Linux cmdline bytes")
    fingerprint = sub.add_parser("fingerprint-model")
    fingerprint.add_argument("--model-path", required=True)
    fingerprint.add_argument("--max-bytes", required=True, type=int)
    if owner:
        freeze = sub.add_parser("freeze-recipe")
        freeze.add_argument("--plan", type=Path, required=True)
        freeze.add_argument("--role", choices=("prefill", "decode"), required=True)
        freeze.add_argument("--model-path", required=True)
        freeze.add_argument("--image-python-path", help="Fixed image directories from the verified stack")
        freeze.add_argument("--runtime-packages", type=Path, help="Reviewed offline package selection JSON for this image")
        freeze.add_argument("--rdma-model", type=Path, help="Reviewed holder, native library and SGLang package JSON")
        freeze.add_argument("--dp-gateway-profile-sha256", help="Site registration for the fixed gateway on this role")
    params = parser.parse_args(argv)
    if params.action == "attest-node":
        result = attest_node()
    elif params.action == "prepare-relay":
        result = PDSiteDocker(params.state_dir).prepare_relay(params.task_id, params.deadline)
    elif params.action == "retire-relay":
        result = PDSiteDocker(params.state_dir).retire_relay(params.task_id)
    elif params.action == "check-candidates":
        result = PDSiteDocker(params.state_dir).check_candidates(params.task_id)
    elif params.action == "check-fixed-gateway":
        from .pd_site_gateway_enrollment import enrollment

        result = enrollment(PDSiteDocker(params.state_dir), params.task_id, params.pid, params.cmdline_sha256, time.time() + 15)
    elif params.action == "fingerprint-model":
        result = fingerprint_model(params.model_path, params.max_bytes)
    else:
        material = json.loads(params.runtime_packages.read_text(encoding="utf-8")) if params.runtime_packages else None
        rdma_model = json.loads(params.rdma_model.read_text(encoding="utf-8")) if params.rdma_model else None
        result = freeze_recipe(json.loads(params.plan.read_text(encoding="utf-8")), params.role, params.model_path,
                               image_python_path=params.image_python_path, runtime_packages=material, rdma_model=rdma_model,
                               dp_gateway_profile_sha256=params.dp_gateway_profile_sha256)
    print(json.dumps(result, allow_nan=False))


if __name__ == "__main__":
    main()
