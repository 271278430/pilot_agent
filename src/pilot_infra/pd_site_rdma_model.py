import json
import os
import stat
import time
from pathlib import Path

from . import fleet_worker as worker
from . import pd_site_docker as site
from . import pd_site_overlay as overlay
from . import pd_site_rdma_holder as holder
from . import pd_site_rdma_runtime as qualification
from .pd_site_protocol import rdma_model_layout, rdma_model_material


def role_sources(role, model=None):
    from .pd_site_decode import approved_rdma_sources
    from .pd_site_prefill import RDMA_SOURCES

    if model:
        rdma_model_material(model, role)
    return {"prefill": RDMA_SOURCES, "decode": approved_rdma_sources(model)}[role]


def enrollment(state, profile, node, lease):
    grant = rdma_model_material(profile["rdma_model"])
    if (not rdma_model_layout(profile["plan"]) or profile.get("purpose") != "rdma_model_deployment"
            or grant != profile["recipe"].get("rdma_model") or not profile.get("capture")
            or any(key in profile for key in ("candidates", "relay_container_id", "relay_image_digest", "relay_command_digest"))
            or "runtime_packages" in profile["recipe"] or type(profile.get("expires_at")) is not int
            or not time.time() < lease <= profile["expires_at"]):
        raise ValueError("RDMA model deployment requires the reviewed image, holder, capture and an unexpired model approval")
    vf = holder.approved_profile(state, profile["task_id"], profile["plan_digest"])
    if (vf["role"] != node["role"] or vf["daemon_id"] != profile["daemon_id"]
            or list(vf["verbs"]) != (node.get("rdma_devices") or [node["rdma_device"]])
            or worker.digest(vf) != grant["holder_profile_sha256"]):
        raise ValueError("Approved RDMA model VF or holder identity changed")
    return vf


def lock(state, holder_id):
    if not site._match(holder_id, site.HEX64):
        raise ValueError("Invalid RDMA model holder identity")
    base = state / "rdma-runtime-runs"
    base.mkdir(mode=0o700, exist_ok=True)
    site._private(base, directory=True)
    return site._relay_lock(base / ("holder-" + holder_id + ".lock"))


def observe(backend, scope, expected, members=None):
    result = holder.check_holder(backend.state, scope["task_id"], scope["plan_digest"], docker=backend.docker,
                                 model_members=members or {})
    if ("missing" in result or result.get("profile_sha256") != expected or result.get("role") != scope["role"]
            or result.get("vf_count") != 1 or not site._match(result.get("runtime_sha256"), site.HEX64)):
        raise ValueError("Original RDMA model holder, consumer inventory or assigned VF unavailable")
    return result["runtime_sha256"]


def generation(backend, record, component, namespace):
    row = backend._owned(record, component, record["components"][component]["id"])
    state = row["State"]
    pid = state["Pid"]
    if (type(pid) is not int or pid < 1 or state.get("Running") is not True or state.get("Status") != "running"
            or state.get("Paused") or state.get("Restarting") or not state.get("StartedAt")):
        raise ValueError("Original RDMA model component is not running")
    current = holder.observe_runtime({"init_pid": pid, "role_pids": [pid]}, namespace)
    if current["container_id"] != row["Id"] or not site._match(current.get("runtime_sha256"), site.HEX64):
        raise ValueError("RDMA model process differs from its registered container")
    return {"pid": pid, "started_at": state["StartedAt"], "runtime_sha256": current["runtime_sha256"]}


def recheck(backend, record):
    members = {}
    for component, part in record["components"].items():
        row = backend._owned(record, component, part["id"])
        if part.get("generation") is None and (row["State"].get("Status") != "created" or row["State"].get("Running") is not False):
            raise ValueError("RDMA model component differs from its original pre-start container")
        members[row["Id"]] = part.get("generation")
    baseline = record["rdma"]
    if observe(backend, record["scope"], baseline["holder_profile_sha256"], members) != baseline["runtime_sha256"]:
        raise ValueError("RDMA holder generation changed during the model run")


def bind_devices(bindings, vf):
    endpoint, = vf["verbs"].values()
    path = Path("/dev/infiniband") / endpoint["name"]
    if any(str(device) == "/dev/infiniband" or str(device).startswith("/dev/infiniband/") for device in bindings["devices"]):
        raise ValueError("RDMA model requires separate GPU and VF device grants")
    info = path.lstat()
    if (not stat.S_ISCHR(info.st_mode)
            or f"{os.major(info.st_rdev)}:{os.minor(info.st_rdev)}" != endpoint["major_minor"]):
        raise ValueError("Allocated model VF character device changed")
    groups = set(bindings["groups"])
    if info.st_mode & 0o006 != 0o006:
        if info.st_mode & 0o060 != 0o060 or not 1 <= info.st_gid < 2**32 - 1:
            raise ValueError("Allocated model VF does not permit unprivileged read/write access")
        groups.add(info.st_gid)
    return {**bindings, "groups": sorted(groups), "devices": [*bindings["devices"], str(path)]}


def guard(profile, record, argv):
    model = profile["rdma_model"]
    role = record["scope"]["role"]
    state = record["rdma"]
    args = overlay.guard({"package": model["sglang_package"], "pins": role_sources(role, model)}, argv)
    params = {"verbs": state["verbs"], "namespace": state["namespace"], "elf_sha256": model["native_elf_sha256"],
              "challenge": record["claim"], "required_capture": qualification.PEER_CAPTURE_ABI}
    verify = qualification.VERIFY_RUNTIME + "os.execv(sys.executable, [sys.executable, *sys.argv[2:]])\n"
    return ["python3", "-B", "-c", verify, json.dumps(params, sort_keys=True), *args[1:]]
