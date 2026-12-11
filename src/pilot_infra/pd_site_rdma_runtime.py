"""Qualify the registered Mooncake library and VF in a short-lived site container."""

import argparse
import hashlib
import json
import os
import secrets
import subprocess
import time
from pathlib import Path

from . import fleet_worker as worker
from . import pd_site_docker as site
from . import pd_site_rdma_holder as holder

COMPONENT = "rdma-qualification"
CAPTURE_ABI = "receiver_targets_v1"
PEER_CAPTURE_ABI = "receiver_peer_queues_v1"
VERIFY_RUNTIME = """import ctypes, errno, fcntl, hashlib, importlib, importlib.machinery, importlib.util, inspect, json, os, stat, sys
from pathlib import Path
p = json.loads(sys.argv[1])
def require(value):
    if not value:
        raise SystemExit(2)

def queue_fd_identity(fd):
    try:
        held = fcntl.fcntl(fd, fcntl.F_DUPFD_CLOEXEC, 3)
    except OSError as exc:
        return {"duplicate": errno.errorcode.get(exc.errno, "UNKNOWN")}
    try:
        try:
            same = fcntl.fcntl(fd, getattr(fcntl, "F_DUPFD_QUERY", 1027), held)
            if same == 1:
                return "F_DUPFD_QUERY"
            return {"fcntl": "DIFFERENT" if same == 0 else "UNEXPECTED"}
        except OSError as exc:
            failure = {"fcntl": errno.errorcode.get(exc.errno, "UNKNOWN")}
        if os.uname().machine != "x86_64":
            return {**failure, "kcmp": "UNSUPPORTED_ARCH"}
        pid = os.getpid()
        syscall = ctypes.CDLL(None, use_errno=True).syscall
        syscall.restype = ctypes.c_long
        result = syscall(312, pid, pid, 0, ctypes.c_ulong(fd), ctypes.c_ulong(held))
        if result == 0:
            return "KCMP_FILE"
        return {**failure, "kcmp": "DIFFERENT" if result > 0 else errno.errorcode.get(ctypes.get_errno(), "UNKNOWN")}
    finally:
        os.close(held)

def exercise_capture(module, challenge, *, peer_queues=False):
    room = int(challenge[:16], 16) or 1
    rank = int(challenge[16:18], 16) % 8
    module.pilot_rdma_begin(room, rank, 0)
    rows = module.pilot_rdma_end(-1)
    require(type(rows) is list and len(rows) == 2 and type(rows[0]) is list and len(rows[0]) == 5)
    call = rows[0][1]
    require(type(call) is int and 0 < call < 2**64
            and json.dumps(rows) == json.dumps([["begin", call, room, rank, 0], ["end", call, -1]]))
    owner = getattr(module, "TransferEngine", None)
    require(isinstance(owner, type) and owner.__module__ == module.__name__ and owner.__name__ == "TransferEngine")
    engine = owner()
    query = getattr(engine, "pilot_receiver_regions", None)
    require(type(engine) is owner and getattr(query, "__self__", None) is engine
            and inspect.isbuiltin(getattr(query, "__func__", query)))
    if peer_queues:
        queues = []
        regions = query(room, rank, [], queues)
        require(not queues)
    else:
        regions = query(room, rank, [])
    require(type(regions) is list and not regions)

def verify_mapping(path, handle, before):
    with open("/proc/self/maps", "rb") as maps:
        rows = maps.read(4194305)
    require(len(rows) <= 4194304)
    matches = []
    expected = os.fsencode(path)
    for line in rows.splitlines():
        parts = line.split(None, 5)
        if len(parts) == 6 and parts[5].removesuffix(b" (deleted)").rsplit(b"/", 1)[-1] == expected.rsplit(b"/", 1)[-1]:
            require(parts[5] == expected)
            major, minor = (int(n,16) for n in parts[3].split(b":"))
            require((major, minor, int(parts[4])) == (os.major(before.st_dev), os.minor(before.st_dev), before.st_ino))
            matches.append(parts[1])
    after = os.fstat(handle.fileno())
    require(any(b"x" in flags for flags in matches) and not any(b"x" in flags and b"w" in flags for flags in matches)
            and os.path.samestat(after, path.stat()) and before.st_mtime_ns == after.st_mtime_ns
            and before.st_ctime_ns == after.st_ctime_ns and before.st_size == after.st_size)
ns = Path("/proc/self/ns/net").stat()
require([ns.st_dev, ns.st_ino] == p["namespace"] and sys.version_info[:2] == (3, 10))
devices = Path("/dev/infiniband")
require({name.name for name in devices.iterdir()} == set(p["verbs"]))
fd_method = None
for name, number in p["verbs"].items():
    with os.fdopen(os.open(devices / name, os.O_RDWR | os.O_NOFOLLOW), "rb", buffering=0) as device:
        node = os.fstat(device.fileno())
        require(stat.S_ISCHR(node.st_mode) and str(os.major(node.st_rdev)) + ":" + str(os.minor(node.st_rdev)) == number)
        if p.get("required_capture") == "receiver_peer_queues_v1":
            require(len(p["verbs"]) == 1)
            fd_method = queue_fd_identity(device.fileno())
            if type(fd_method) is dict:
                if p.get("qualification") is True:
                    print(json.dumps({"challenge": p["challenge"], "queue_fd_failure": fd_method}), flush=True)
                    raise SystemExit(0)
                raise SystemExit("Model VF file-description check failed: " + json.dumps(fd_method))
name = "mooncake.engine"
spec = importlib.util.find_spec(name)
require(spec is not None and type(spec.loader) is importlib.machinery.ExtensionFileLoader)
path = Path(spec.origin)
require(path.is_absolute() and path.resolve(strict=True) == path and path.parent.name == "mooncake"
        and path.name == "engine.cpython-310-x86_64-linux-gnu.so")
with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as handle:
    before = os.fstat(handle.fileno())
    require(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= 268435456)
    checksum = hashlib.sha256()
    remaining = before.st_size
    while remaining:
        chunk = handle.read(min(1048576, remaining))
        require(chunk)
        checksum.update(chunk)
        remaining -= len(chunk)
    require(not handle.read(1) and checksum.hexdigest() == p["elf_sha256"])
    module = importlib.import_module(name)
    require(module.__file__ == str(path) and all(inspect.isbuiltin(getattr(module, key, None))
            for key in ("pilot_rdma_begin", "pilot_rdma_end")))
    receipt = {"challenge":p["challenge"], "elf_sha256":p["elf_sha256"], "vf_count":len(p["verbs"])}
    if "required_capture" in p:
        require(p["required_capture"] in {"receiver_targets_v1", "receiver_peer_queues_v1"})
        exercise_capture(module, p["challenge"], peer_queues=p["required_capture"] == "receiver_peer_queues_v1")
        receipt["capture_abi_exercised"] = p["required_capture"]
        if fd_method:
            receipt["queue_fd_identity_method"] = fd_method
    verify_mapping(path, handle, before)
"""
GUEST = VERIFY_RUNTIME + "print(json.dumps(receipt), flush=True)\n"


def _enrollment(state, task_id, plan_digest, run_id):
    records = {}
    for directory in ("docker-approved", "rdma-runtime-approved"):
        folder = state / directory
        entry = site._private(folder, directory=True)
        if os.name == "posix" and entry.st_uid != 0:
            raise ValueError("An administrator-owned RDMA approval directory is required")
        records[directory] = site._read(folder / (task_id + ".json"), root_owned=True)
    task, grant = records.values()
    fields = {"task_id", "plan_digest", "run_id", "review_digest", "role", "holder_profile_sha256", "image_digest",
              "elf_sha256", "expires_at"}
    if (type(grant) is not dict or set(grant) not in (fields, fields | {"required_capture"})
            or "required_capture" in grant and grant["required_capture"] not in (CAPTURE_ABI, PEER_CAPTURE_ABI)
            or grant["task_id"] != task_id or grant["run_id"] != run_id
            or grant["plan_digest"] != plan_digest or grant["role"] not in {"prefill", "decode"}
            or not all(site._match(grant[k], site.HEX64) for k in ("review_digest", "holder_profile_sha256", "elf_sha256"))
            or not site._match(grant["image_digest"], "sha256:" + site.HEX64)
            or type(grant["expires_at"]) is not int or not time.time() < grant["expires_at"] <= time.time() + 300
            or task.get("purpose") != "rdma_runtime_qualification"
            or any(task.get(k) != grant[k] for k in ("task_id", "plan_digest", "review_digest", "role", "image_digest"))
            or task["plan"].get("mode") != "sglang_pd" or task["plan"].get("pd_transport") != "rdma"
            or worker.digest(task["plan"]) != plan_digest):
        raise ValueError("Qualification requires the original, unexpired RDMA task, image and library approval")
    site._verify_node(state, task["node_identity"])
    vf = holder.approved_profile(state, task_id, plan_digest)
    node, = [row for row in task["plan"]["nodes"] if row["server_id"] == task["server_id"] and row["role"] == grant["role"]]
    devices = node.get("rdma_devices") or [node.get("rdma_device")]
    if (vf["role"] != grant["role"] or set(devices) != set(vf["namespace"]["hcas"])
            or grant.get("required_capture") == PEER_CAPTURE_ABI and len(devices) != 1
            or task.get("daemon_id") != vf["daemon_id"] or node["limits"]["cpu_cores"] < .5
            or node["limits"]["memory_gib"] < 1 or node["limits"]["disk_gib"] < .125
            or hashlib.sha256(json.dumps(vf, sort_keys=True, allow_nan=False).encode()).hexdigest() != grant["holder_profile_sha256"]):
        raise ValueError("Qualification differs from the approved VF, Docker daemon or resource budget")
    return grant, vf


def _observation(backend, record, member=None):
    scope = record["scope"]
    result = holder.check_holder(backend.state, scope["task_id"], scope["plan_digest"], docker=backend.docker, created_member=member)
    if ("missing" in result or result.get("profile_sha256") != scope["holder_profile_sha256"]
            or not site._match(result.get("runtime_sha256"), site.HEX64) or result.get("role") != scope["role"]):
        raise ValueError("The registered holder, VF or consumer inventory could not be confirmed")
    return result["runtime_sha256"]


def _scope(grant):
    return {key: value for key, value in grant.items() if key != "expires_at"}


def _flags(record, vf):
    scope = record["scope"]
    options = ["container", "create", "--name", site._name(scope, COMPONENT), "--pull", "never", "--rm", "--read-only",
               "--runtime", "runc", "--network", "container:" + vf["container_id"], "--ipc", "private", "--cap-drop", "ALL",
               "--security-opt", "no-new-privileges", "--user", "65534:65534", "--log-driver", "none", "--no-healthcheck",
               "--entrypoint", "python3", "--cpus", "0.5", "--pids-limit", "32", "--memory", "1073741824",
               "--memory-swap", "1073741824", "--shm-size", "67108864", "--tmpfs", "/tmp:rw,nosuid,nodev,size=67108864,mode=1777"]
    verbs = {v["name"]: v["major_minor"] for v in vf["verbs"].values()}
    for name in sorted(verbs):
        options += ["--device", f"/dev/infiniband/{name}:/dev/infiniband/{name}:rw"]
    for key, value in site._labels(scope, COMPONENT, record["claim"]).items():
        options += ["--label", key + "=" + value]
    params = {"verbs": verbs, "namespace": [vf["namespace"]["device"], vf["namespace"]["inode"]],
              "elf_sha256": scope["elf_sha256"], "challenge": record["claim"]}
    if "required_capture" in scope:
        params["required_capture"] = scope["required_capture"]
        if scope["required_capture"] == PEER_CAPTURE_ABI:
            params["qualification"] = True
    return [*options, scope["image_digest"], "-I", "-S", "-B", "-c", worker.LEASE_SUPERVISOR, str(record["deadline"]),
            "python3", "-I", "-B", "-c", GUEST, json.dumps(params, sort_keys=True)]


def _restore(backend, path, record):
    backend._daemon(record["daemon"])
    backend._remove(path, record, COMPONENT)
    if _observation(backend, record) != record["baseline"]:
        raise ValueError("RDMA holder restoration could not be confirmed")
    record["restored"] = True
    worker.atomic(path, record, private=True)


def _receipt(record):
    result = {"scope": "isolated_rdma_qualification_process", "run_id": record["scope"]["run_id"],
              "elf_sha256": record["scope"]["elf_sha256"], "review_digest": record["scope"]["review_digest"],
              "library_observed": record["observed"], "restored": record["restored"],
              "observed_model_process": False, "request_transport_verified": False}
    if record["observed"]:
        result["vf_count"] = record["vf_count"]
        capture = record.get("capture_abi_exercised")
        if capture in (CAPTURE_ABI, PEER_CAPTURE_ABI) and record["scope"].get("required_capture") == capture:
            result["capture_abi_exercised"] = capture
            if capture == PEER_CAPTURE_ABI:
                result["queue_fd_identity_method"] = record["queue_fd_identity_method"]
    elif "queue_fd_failure" in record:
        result.update(status="unconfirmed", reason="queue_fd_identity_unavailable", queue_fd_failure=record["queue_fd_failure"])
    return result


def qualify(backend, task_id, plan_digest, run_id, *, recover=False):
    if (not site._match(task_id, site.HEX32) or not site._match(plan_digest, site.HEX64)
            or not site._match(run_id, site.HEX32)):
        raise ValueError("Invalid RDMA qualification identity")
    base = backend.state / "rdma-runtime-runs"
    grant, vf = (None, None) if recover else _enrollment(backend.state, task_id, plan_digest, run_id)
    if not recover:
        base.mkdir(mode=0o700, exist_ok=True)
    site._private(base, directory=True)
    path = base / (run_id + ".json")
    existing = site._read(path) if recover else None
    holder_id = existing["holder_id"] if recover else vf["container_id"]
    if not site._match(holder_id, site.HEX64):
        raise ValueError("Invalid original holder")
    with site._relay_lock(base / ("run-" + run_id + ".lock")), site._relay_lock(base / ("holder-" + holder_id + ".lock")):
        if path.exists():
            record = site._read(path)
            if (record["scope"]["task_id"] != task_id or record["scope"]["plan_digest"] != plan_digest
                    or record["scope"]["run_id"] != run_id or record["holder_id"] != holder_id
                    or not recover and not site._same(record["scope"], _scope(grant))):
                raise ValueError("RDMA qualification journal differs from the original approval")
            if not record["restored"]:
                _restore(backend, path, record)
            return _receipt(record)
        if recover:
            raise ValueError("Original qualification journal is unavailable")
        grant, vf = _enrollment(backend.state, task_id, plan_digest, run_id)
        if vf["container_id"] != holder_id:
            raise ValueError("The registered holder changed while waiting for qualification")
        backend._daemon(vf["daemon_id"])
        image = site._inspect(backend.docker, "image", grant["image_digest"])
        if (image.get("Os") != "linux" or image.get("Architecture") != "amd64"
                or type(image.get("Config")) is not dict or image["Config"].get("Volumes")):
            raise ValueError("Qualification requires a pinned Linux x86_64 image without implicit mounts")
        scope = _scope(grant)
        part = {"phase": "creating", "id": None}
        record = {"scope": scope, "holder_id": holder_id, "daemon": vf["daemon_id"], "claim": secrets.token_hex(16),
                  "components": {COMPONENT: part}, "observed": False, "restored": False,
                  "deadline": min(grant["expires_at"], int(time.time()) + 30)}
        record["baseline"] = _observation(backend, record)
        flags = _flags(record, vf)
        worker.atomic(path, record, private=True)
        try:
            ident = backend.docker(flags)
            if not site._match(ident, site.HEX64) or ident == holder_id:
                raise ValueError("Original qualification container identity is unavailable")
            part.update(id=ident, phase="created")
            worker.atomic(path, record, private=True)
            row = backend._owned(record, COMPONENT, ident)
            if row["State"].get("Status") != "created" or row["State"].get("Running") is not False:
                raise ValueError("Qualification must start in its original created container")
            site._sandbox(row, flags, image["Config"])
            if (_enrollment(backend.state, task_id, plan_digest, run_id) != (grant, vf)
                    or _observation(backend, record, ident) != record["baseline"] or time.time() >= record["deadline"]):
                raise ValueError("RDMA admission changed before process start")
            output = json.loads(backend.docker(["container", "start", "--attach", ident]))
            expected = {"challenge": record["claim"], "elf_sha256": scope["elf_sha256"], "vf_count": len(vf["verbs"])}
            if "required_capture" in scope:
                expected["capture_abi_exercised"] = scope["required_capture"]
            if type(output) is not dict or time.time() >= record["deadline"] or output.get("challenge") != record["claim"]:
                raise ValueError("The isolated process did not confirm the approved library, VF and requested capture ABI")
            if scope.get("required_capture") == PEER_CAPTURE_ABI and set(output) == {"challenge", "queue_fd_failure"}:
                failure = output["queue_fd_failure"]
                if (type(failure) is not dict or set(failure) not in ({"duplicate"}, {"fcntl"}, {"fcntl", "kcmp"})
                        or any(not site._match(value, r"(?:E[A-Z0-9]{1,20}|DIFFERENT|UNEXPECTED|UNKNOWN|UNSUPPORTED_ARCH)") for value in failure.values())):
                    raise ValueError("Invalid device file-description diagnostic")
                record["queue_fd_failure"] = failure
            else:
                if scope.get("required_capture") == PEER_CAPTURE_ABI:
                    method = output.get("queue_fd_identity_method")
                    if method not in ("F_DUPFD_QUERY", "KCMP_FILE"):
                        raise ValueError("Missing original VF file-description observation")
                    expected["queue_fd_identity_method"] = method
                if not site._same(output, expected):
                    raise ValueError("The isolated process did not confirm the approved library, VF and requested capture ABI")
                record.update(observed=True, **{k: v for k, v in expected.items() if k in ("vf_count", "capture_abi_exercised", "queue_fd_identity_method")})
            worker.atomic(path, record, private=True)
        finally:
            _restore(backend, path, record)
        return _receipt(record)


def main(argv, *, recover=False):
    parser = argparse.ArgumentParser(description=__doc__, epilog=(
        "Use the approved RDMA task in docker-approved, the VF holder in rdma-approved, and a root-owned "
        "rdma-runtime-approved/TASK_ID.json with task_id, plan_digest, run_id, review_digest, role, "
        "holder_profile_sha256, image_digest, elf_sha256 and expires_at (within five minutes). "
        "Set required_capture to receiver_targets_v1 for memory registration or receiver_peer_queues_v1 for a single "
        "VF with an observable original file description and the paired-queue query."))
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--task-id", required=True)
    parser.add_argument("--plan-digest", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    try:
        result = qualify(site.PDSiteDocker(args.state_dir), args.task_id, args.plan_digest, args.run_id, recover=recover)
    except (OSError, ValueError, KeyError, IndexError, TypeError, subprocess.TimeoutExpired):
        print(json.dumps({"scope": "isolated_rdma_qualification_process", "status": "unconfirmed",
                          "observed_model_process": False, "request_transport_verified": False}))
        raise SystemExit(1) from None
    print(json.dumps(result, allow_nan=False))
    if not recover and not result["library_observed"]:
        raise SystemExit(1)
