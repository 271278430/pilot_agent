"""Owner API to exercise two already provisioned SGLang containers over their existing authenticated channels."""

import inspect
import json
import os
import re
import sqlite3
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from functools import cache
from pathlib import Path

from . import fleet_worker
from .distributed_contracts import DistributedPlan
from .distributed_service import authority_for_node
from .fleet_worker import docker, model_tree_snapshot, musa_device_bindings, package_manifest
from .pd_cpu_affinity import cpu_ranges, engine_cpu_policy, rank_cpu_plan
from .pd_rehearsal import exercise, freeze_container_recipe, selected_roles
from .pd_sandbox import (
    check_mount_layout,
    check_mount_namespace,
    executor_marker,
    node_layout,
    prepared_identity,
    workspace_inventory,
)
from .pd_sandbox import sandbox_layout as sandbox_layout
from .pd_workspace import cleanup_plan_prepared as cleanup_plan_prepared
from .pd_workspace import (
    missing_staging_parent,
    registered_workspace,
    valid_objects,
    workspace_objects,
    workspace_program,
)
from .resource_probe import probe_machine
from .store import digest

ENGINE_CPU_PROGRAM = inspect.getsource(engine_cpu_policy) + "\nimport json;print(json.dumps(engine_cpu_policy()))"


def check_node(request, *, require_boot):
    import hashlib
    from pathlib import Path

    if require_boot and Path("/proc/sys/kernel/random/boot_id").read_text().strip() != request["binding"]["boot_id"]:
        raise ValueError("Node rebooted")
    machine = Path("/etc/machine-id").read_text().strip()
    try:
        hardware = Path("/sys/class/dmi/id/product_uuid").read_text().strip().lower()
    except OSError:
        hardware = ""
    if set(hardware.replace("-", "")) <= {"0", "f"}:
        hardware = ""
    if hashlib.sha256((machine + "\0" + hardware).encode()).hexdigest() != request["node_identity"]:
        raise ValueError("Registered node identity changed")


def container_inventory(request):
    identifier = request["binding"]["container_id"]
    listed = docker(["ps", "-aq", "--no-trunc", "--filter", "id=" + identifier], timeout=12).stdout.splitlines()
    if listed and listed != [identifier]:
        raise ValueError("Container inventory is ambiguous")
    labelled = docker(["ps", "-aq", "--no-trunc", "--filter", "label=pilot.musa.probe=" + request["run_id"],
                       "--filter", "label=pilot.musa.node=" + request["server_id"]], timeout=12).stdout.splitlines()
    if not listed and not labelled:
        return "absent"
    return "original" if listed == labelled == [identifier] else "conflict"


def sandbox_configuration(container, request, *, created):
    """Compare the daemon's effective configuration with the registered, immutable run scope."""
    expected = request["binding"]
    identifier = expected["container_id"]
    config, host = container["Config"], container["HostConfig"]
    labels = config.get("Labels") or {}
    if (
        container["Id"] != identifier
        or container["Image"] != expected["image_id"]
        or labels.get("pilot.musa.probe") != request["run_id"]
        or labels.get("pilot.musa.node") != request["server_id"]
        or host.get("NetworkMode") != "none"
        or host.get("Privileged") is not False
        or host.get("ReadonlyRootfs") is not True
        or host.get("Runtime") != "runc"
        or host.get("CapAdd")
        or "ALL" not in (host.get("CapDrop") or [])
        or host.get("PidMode") or host.get("UTSMode") or host.get("CgroupnsMode") == "host"
        or host.get("VolumesFrom") or host.get("PublishAllPorts")
        or host.get("Sysctls")
        or host.get("IpcMode") not in {"", "private"}
        or host.get("UsernsMode") not in {None, ""}
        or not host.get("SecurityOpt")
        or set(host["SecurityOpt"]) - {"no-new-privileges", "no-new-privileges:true"}
        or not 0 < host.get("PidsLimit", 0) <= 65536
        or request.get("pid_limit") is not None and host.get("PidsLimit") != request["pid_limit"]
        or (host.get("RestartPolicy") or {}).get("Name") not in {"no", ""}
        or host.get("DeviceRequests")
        or host.get("DeviceCgroupRules")
        or host.get("PortBindings")
        or config.get("User") != "65534:65534"
        or not 0 < host.get("NanoCpus", 0) <= request["cpu_cores"] * 10**9
        or type(host.get("Memory")) is not int or type(host.get("MemorySwap")) is not int
        or not 0 < host["Memory"] <= host["MemorySwap"] <= request["memory_bytes"]
        or not config.get("Hostname")
    ):
        raise ValueError("Prepared container does not match its identity, isolation or limits")
    mounts = {m["Destination"]: m for m in container["Mounts"]}
    model = mounts.get("/model") or {}
    if (
        len(mounts) != len(container["Mounts"])
        or any(m.get("Propagation") not in {"rprivate", "private", "", None} for m in mounts.values())
        or model.get("RW") is not False
        or model.get("Type") != "bind"
        or model.get("Source") != request["model_path"]
        or model.get("Source") == "/"
        or (mounts.get("/code") or {}).get("RW") is not False
        or mounts["/code"].get("Type") != "bind"
        or "/env" in mounts and mounts["/env"].get("Type") != "bind"
        or "/task" in mounts and mounts["/task"].get("Type") not in {"tmpfs", "bind"}
        or any(
            m.get("Type") != "tmpfs"
            and dest not in {"/model", "/code", "/task", "/env"}
            or dest == "/env"
            and m.get("RW") is not False
            for dest, m in mounts.items()
        )
    ):
        raise ValueError("Unexpected task mounts")
    writable_bytes = check_mount_layout(request, mounts, host, container["State"].get("Pid"), created=created)
    device_scope = musa_device_bindings(request["gpu_ids"], request["device_templates"], request["shared_devices"])
    allowed = set(device_scope["devices"])
    required_groups = {str(gid) for gid in device_scope["groups"]}
    group_add = host.get("GroupAdd") or []
    supplementary = set(group_add)
    primary = config["User"].partition(":")[2]
    devices = host.get("Devices") or []
    if (
        not devices
        or type(group_add) is not list or len(group_add) != len(supplementary)
        or supplementary - required_groups
        or required_groups - (supplementary | {primary})
        or len(devices) != len(allowed)
        or {d["PathOnHost"] for d in devices} != allowed
        or any(
            d["PathInContainer"] != d["PathOnHost"] or d["CgroupPermissions"] not in {"rw", "wr"}
            for d in devices
        )
    ):
        raise ValueError("Container device bindings differ from the reviewed GPU set")

    limits = {"nano_cpus": host["NanoCpus"], "pids_limit": host["PidsLimit"], "memory_bytes": host["Memory"],
              "memory_swap_bytes": host["MemorySwap"], "shm_bytes": host.get("ShmSize"), "writable_bytes": writable_bytes,
              "task_storage": "dedicated_bind" if (mounts.get("/task") or {}).get("Type") == "bind" else "tmpfs"}
    identity = {"user": config["User"], "device_groups": sorted(int(g) for g in required_groups),
                "group_add": sorted(int(g) for g in supplementary)}
    return mounts, limits, identity


def kernel_identity(pid, configured):
    """Read numeric credentials as seen from the node, including every supplementary group."""
    proc = Path("/proc", str(pid))
    fields = {}
    for line in (proc / "status").read_text().splitlines():
        key, _, values = line.partition(":")
        if key in {"Uid", "Gid", "Groups"}:
            if key in fields or any(not s.isascii() or not s.isdigit() for s in values.split()):
                raise ValueError("Invalid kernel credentials")
            fields[key] = [int(s) for s in values.split()]
    uid, gid = map(int, configured["user"].split(":"))
    supplementary = set(configured["group_add"])
    if not (proc / "ns/user").samefile(Path("/proc/self/ns/user")):
        # When read from a different user namespace, column two uses the reader's namespace.
        def mapped(value, kind):
            matches = []
            for line in (proc / (kind + "_map")).read_text().splitlines():
                inside, outside, size = map(int, line.split())
                if inside <= value < inside + size:
                    matches.append(outside + value - inside)
            if len(matches) != 1 or not 0 < matches[0] < 2**32 - 1:
                raise ValueError("Container credential has no unique non-root node mapping")
            return matches[0]

        uid, gid = mapped(uid, "uid"), mapped(gid, "gid")
        supplementary = {mapped(g, "gid") for g in supplementary}
    actual = set(fields.get("Groups", []))
    if (fields.get("Uid") != [uid] * 4 or fields.get("Gid") != [gid] * 4 or "Groups" not in fields
            or actual - {gid} != supplementary - {gid}
            or set(configured["device_groups"]) - (actual | {gid})):
        raise ValueError("Kernel credentials do not match the reviewed user or device groups")
    return {**configured, "node_uid": uid, "node_gid": gid, "node_groups": sorted(actual)}


def daemon_configuration(row):
    # Docker materializes Mounts from a map. Array order can change on a repeated inspect.
    return (row["Id"], row["Image"], row.get("Name"), row["Config"], row["HostConfig"],
            sorted(row["Mounts"], key=lambda mount: mount["Destination"]))


def verify_created_prepared(scope, container_id):
    """Read-only admission between Docker create and the first start, using a fresh owner-issued scope."""
    if not isinstance(container_id, str) or not re.fullmatch("[0-9a-f]{64}", container_id):
        raise ValueError("First-start admission requires the complete Docker ID")
    request = {**scope, "binding": {**scope["binding"], "container_id": container_id}}
    expected = request["binding"]
    check_node(request, require_boot=True)
    name = prepared_identity(request["run_id"], request["server_id"], expected["image_id"])["name"]

    def created():
        if time.time() >= request["deadline"]:
            raise ValueError("First-start admission expired")
        rows = json.loads(docker(["inspect", container_id], timeout=12).stdout)
        if len(rows) != 1:
            raise ValueError("Container identity is ambiguous")
        row = rows[0]
        state = row["State"]
        if (row["Id"] != container_id or row.get("Name") != "/" + name or row.get("RestartCount") != 0
                or state.get("Status") != "created" or type(state.get("Pid")) is not int or state["Pid"] != 0
                or any(state.get(k) is not False for k in ("Running", "Paused", "Restarting", "Dead", "OOMKilled"))
                or state.get("ExitCode") != 0 or state.get("Error") != ""
                or any(not re.fullmatch(r"0001-01-01T00:00:00(?:\.0{1,9})?Z", str(state.get(k)))
                       for k in ("StartedAt", "FinishedAt"))):
            raise ValueError("First-start admission requires the original, never-started container")
        return row

    initial = created()
    objects = workspace_objects(request["layout"], request["run_id"], request["node_identity"])
    if not valid_objects(objects):
        raise ValueError("Cannot bind first start to the registered workspace")
    _, limits, identity = sandbox_configuration(initial, request, created=True)
    if workspace_objects(request["layout"], request["run_id"], request["node_identity"]) != objects:
        raise ValueError("Workspace changed during first-start admission")
    final = created()
    if initial["State"] != final["State"] or daemon_configuration(initial) != daemon_configuration(final):
        raise ValueError("Container configuration changed during first-start admission")
    return {"phase": "created_before_first_start", "run_id": request["run_id"], "server_id": request["server_id"],
            "container_id": container_id, "image_id": expected["image_id"], "recipe_sha256": expected["recipe_sha256"],
            "server_revision": expected["server_revision"], "policy_revision": expected["policy_revision"],
            "boot_id": expected["boot_id"], "node_identity": request["node_identity"], "workspace_objects": objects,
            "gpu_ids": list(request["gpu_ids"]), "configured_identity": identity, "sandbox_limits": limits}


def inspect_container(request):
    """Fixed node-side read. The caller supplies only previously reviewed identifiers and resource bounds."""
    import json

    expected = request["binding"]
    check_node(request, require_boot=not request.get("verify_removal"))
    identifier = expected["container_id"]
    if request.get("verify_removal"):
        result = {"absent": container_inventory(request) == "absent"}
        if "workspace" in request:
            try:
                layout = request["workspace"]
                if "objects" in layout:
                    try:
                        current = workspace_objects(layout, request["run_id"], request["node_identity"])
                    except FileNotFoundError:
                        if request.get("allow_missing_parent") is True and missing_staging_parent(request, check_node):
                            return {**result, "workspace": "absent"}
                        raise
                    # An absent run is meaningful only under its original parent and model registrations.
                    if {**current, "run": current["run"] or layout["objects"]["run"]} != layout["objects"]:
                        raise ValueError("The registered run workspace changed")
                    result["workspace"] = "present" if current["run"] else "absent"
                else:
                    result["workspace"] = workspace_inventory(layout, request["run_id"], request["node_identity"])
            except (OSError, ValueError, KeyError):
                result["workspace"] = "unconfirmed"
        return result
    rows = json.loads(docker(["inspect", identifier], timeout=12).stdout)
    if len(rows) != 1:
        raise ValueError("Container no longer unique")
    container = rows[0]
    state = container["State"]
    if state.get("Running") is not True or state.get("Paused") is not False:
        raise ValueError("Container is not running")
    before_objects = None
    if request["before_start"]:
        before_objects = workspace_objects(request["layout"], request["run_id"], request["node_identity"])
        if not valid_objects(before_objects):
            raise ValueError("Actual staging directory identity is unavailable")
    config = container["Config"]
    mounts, limits, identity = sandbox_configuration(container, request, created=False)
    top = docker(["top", identifier, "-eo", "pid"], timeout=12).stdout.splitlines()
    if len(top) < 2 or top[0].strip() != "PID" or any(not row.strip().isdigit() for row in top[1:]):
        raise ValueError("Container PID inventory unavailable")
    pids = {int(row.strip()) for row in top[1:]}
    observed = probe_machine(accelerators_only=True)
    if (
        observed.get("accelerator_platform") != "musa"
        or observed.get("gpu_processes_known") is not True
    ):
        raise ValueError("Complete MUSA process inventory is required")
    indices = {g["uuid"]: g["index"] for g in observed["gpus"]}
    selected = set(request["gpu_ids"])
    if not selected.issubset(indices.values()):
        raise ValueError("Selected GPU missing from host observation")
    owned, count = set(), 0
    for process in observed["gpu_processes"]:
        index = indices[process["gpu_uuid"]]
        if process["pid"] in pids:
            if index not in selected:
                raise ValueError("The task uses an unreviewed GPU")
            owned.add(index)
            count += 1
        elif index in selected:
            raise ValueError("A selected GPU is occupied by another process")
    if request["before_start"] and owned:
        raise ValueError("The staged container already has an active GPU process")
    # Compare with the gateway's own namespace. A shared hostname alone is not identity.
    pid = container["State"].get("Pid")
    if type(pid) is not int or pid <= 1 or not container["State"].get("StartedAt"):
        raise ValueError("Container process identity unavailable")
    process_identity = kernel_identity(pid, identity)
    namespace = os.stat(f"/proc/{pid}/ns/pid").st_ino
    if namespace < 1:
        raise ValueError("Cannot verify PID namespace")
    actual = sorted(os.sched_getaffinity(pid))
    flags = [value.split("=",1)[1].strip().lower() for value in (config.get("Env") or [])
             if value.startswith("SGLANG_SET_CPU_AFFINITY=")]
    affinity = {"state":"not_explicit" if not flags else "disabled" if flags==["0"] or flags==["false"] else "unknown_setting"}
    if flags in (["1"], ["true"]):
        # The same image can be deployed with different code overlays. Match the function from the
        # actual role container as well as its activation flag before applying a rank-specific rule.
        observed = request.get("initial_cpu_policy") or {"state":"source_unverified"}
        if request["before_start"]:
            try:
                observed = json.loads(docker(["exec","--workdir","/task",identifier,"python3","-I","-B","-c",
                                              ENGINE_CPU_PROGRAM], timeout=12).stdout)
            except (ValueError, OSError, subprocess.SubprocessError):
                observed = {"state":"source_unverified"}
        affinity = {"state":observed.get("state","source_unverified")}
        if observed.get("state") in {"recognized","verified"}:
            plan = rank_cpu_plan(observed["physical_cores"], observed["logical_cores"], sorted(os.sched_getaffinity(0)),
                                 len(request["gpu_ids"]), request["cpu_cores"], actual)
            if plan["effective_uncovered_ranks"]:
                raise ValueError("SGLang CPU affinity excludes logical GPU ranks " +
                                 ",".join(map(str,plan["effective_uncovered_ranks"])) +
                                 ". Recommended CPU set within this quota: " + (plan["recommended_cpuset"] or "unavailable"))
            affinity = {**plan, "state":"verified", "effective_cpuset":cpu_ranges(actual),
                        "source_ast_sha256":observed["source_ast_sha256"]}
    # Detached container processes can restart between the first inspect and our kernel reads.
    final = json.loads(docker(["inspect",identifier],timeout=12).stdout)
    if (len(final) != 1 or final[0]["Id"] != identifier or final[0]["Image"] != container["Image"]
            or final[0]["State"].get("Running") is not True or final[0]["State"].get("Paused") is not False
            or final[0]["State"].get("Pid") != pid or final[0]["State"].get("StartedAt") != container["State"]["StartedAt"]
            or daemon_configuration(final[0]) != daemon_configuration(container)):
        raise ValueError("Container state or isolation settings changed during inspection")
    limits["effective_cpuset"] = cpu_ranges(actual)
    staging = {}
    if request["before_start"]:
        if workspace_objects(request["layout"], request["run_id"], request["node_identity"]) != before_objects:
            raise ValueError("Run staging changed during pre-launch inspection")
        env = mounts.get("/env")
        staging = {"workspace_objects": before_objects,
                   "env_storage": "unused" if not env else "run_bind" if env["Source"] == request["layout"]["env"] else "shared_cache"}
        if request.get("baseline_material") and staging["env_storage"] == "run_bind":
            staging["run_overlay_sha256"] = package_manifest(Path(request["layout"]["env"]))[0]
        if request.get("baseline_material"):
            import hashlib
            import time

            # Bind the physical model tree observed at launch to a later, separately archived content manifest.
            # This reads metadata only; it does not hash weights during startup.
            try:
                model_tree = model_tree_snapshot(Path(request["model_path"]), max_entries=32_768)
                encoded = json.dumps(model_tree, sort_keys=True, ensure_ascii=False).encode()
                staging["model_stat"] = {"stat_digest": hashlib.sha256(encoded).hexdigest(),
                                         "entries":len(model_tree), "time":time.time()}
            except (ValueError, OSError):
                staging["model_stat"] = None
            staged_package = Path(request["layout"]["code"]) / "sglang"
            if staged_package.is_dir() and not staged_package.is_symlink():
                staging["engine_source_sha256"] = package_manifest(staged_package)[0]
    return {
        **staging,
        "hostname": config["Hostname"],
        "pid_namespace": namespace,
        "owned_gpu_ids": sorted(owned),
        "processes": count,
        "writable_limit_bytes": limits["writable_bytes"],
        "process_identity": process_identity,
        "cpu_affinity": affinity,
        "sandbox_limits": limits,
    }


@cache
def created_admission_source():
    """Self-contained validation for the site provisioner's existing, node-local docker() adapter."""
    functions = (
        fleet_worker.AssetIntegrityError, fleet_worker.model_file_signature, fleet_worker.model_tree_snapshot,
        fleet_worker.sha, fleet_worker.package_bounds, fleet_worker.package_entries, fleet_worker.package_manifest,
        fleet_worker._musa_pci, fleet_worker._musa_group, fleet_worker.musa_device_bindings,
        prepared_identity, check_node, check_mount_namespace, executor_marker, check_mount_layout,
        workspace_inventory, workspace_objects, valid_objects, sandbox_configuration, daemon_configuration,
        verify_created_prepared,
    )
    return "\n".join([
        "import hashlib,json,os,re,stat,time",
        "from pathlib import Path",
        *(name + " = " + str(getattr(fleet_worker, name)) for name in
          ("MAX_PACKAGE_BYTES", "MAX_PACKAGE_FILES", "MAX_PACKAGE_FILE_BYTES", "MAX_PACKAGE_ENTRIES",
           "DEFAULT_PACKAGE_FILES", "DEFAULT_PACKAGE_FILE_BYTES")),
        *(inspect.getsource(fn) for fn in functions),
    ])


@cache
def _remote_program():
    functions = (fleet_worker.docker_access, fleet_worker.docker_environment, fleet_worker.docker,
                 container_inventory, missing_staging_parent, cpu_ranges, rank_cpu_plan, kernel_identity,
                 probe_machine, inspect_container)
    return "\n".join(["import subprocess,sys", created_admission_source(), *(inspect.getsource(fn) for fn in functions),
                      "ENGINE_CPU_PROGRAM = " + repr(ENGINE_CPU_PROGRAM),
                      "print(json.dumps(inspect_container(json.load(sys.stdin))))"])


def _binding(value, *, before_create=False):
    fields = {
        "container_id",
        "image_id",
        "boot_id",
        "recipe_sha256",
        "server_revision",
        "policy_revision",
    }
    if before_create:
        fields.remove("container_id")
    if (
        not isinstance(value, dict)
        or set(value) != fields
        or any(
            not isinstance(value.get(k), str) or not re.fullmatch(pattern, value[k])
            for k, pattern in (
                ("container_id", r"[0-9a-f]{64}"),
                ("image_id", r"sha256:[0-9a-f]{64}"),
                ("boot_id", r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"),
                ("recipe_sha256", r"[0-9a-f]{64}"),
            ) if k in fields
        )
        or any(
            type(value[k]) is not int or value[k] < 1
            for k in ("server_revision", "policy_revision")
        )
    ):
        raise ValueError("Invalid prepared container binding")
    return dict(value)


def _authorized_server(service, node, b, baseline):
    server = service.registry.get(node.server_id)
    checked_node = node.model_copy(update={"ports": {"api": node.ports["api"]}}) if baseline else node
    access = authority_for_node(server, checked_node)
    last = server.get("last_node_check") or {}
    if (
        not server["enabled"]
        or server["policy"]["mode"] != "review"
        or server["revision"] != b["server_revision"]
        or server["policy_revision"] != b["policy_revision"]
        or last.get("ready") is not True
        or last.get("server_revision") != server["revision"]
        or not re.fullmatch("[0-9a-f]{64}", str(last.get("node_identity")))
        or server.get("connection", {}).get("transport") not in {"ssh", "ssh_chain", "existing_tunnel"}
        or any(
            access[k]
            for k in (
                "missing_gpu_ids",
                "missing_operations",
                "missing_port_roles",
                "insufficient_limits",
            )
        )
    ):
        raise ValueError(
            "Node registration, permissions, ports or resource limits do not cover the rehearsal"
        )
    return server


def _registered_material(service, node, b, run_id):
    key = node.server_id
    model, image = (
        service.assets.asset(node.model_asset),
        service.assets.asset(node.image_asset),
    )
    if any(
        asset.get("operation_id")
        or asset.get("server_id") != key
        or asset.get("kind") != kind
        for asset, kind in ((model, "model"), (image, "image"))
    ):
        raise ValueError("Rehearsal requires registered assets on the selected node")
    layout = node_layout(service, node, run_id)
    if layout["image_id"] != b["image_id"]:
        raise ValueError("Pinned image or model source changed")
    recipe = next(
        (
            s["recipe"]
            for s in service.assets.rows("fleet_stacks")
            if s["recipe"]["id"] == image["stack_id"]
        ),
        None,
    )
    if (
        not recipe
        or recipe["platform"] != "musa"
        or recipe["engine"] != "sglang"
        or "pd" not in recipe["capabilities"]
    ):
        raise ValueError("Registered image has no compatible SGLang PD stack")
    return model, image, recipe, layout


def _sandbox_request(server, node, binding, frozen, material):
    _, _, recipe, layout = material
    return {"binding": binding, "server_id": node.server_id, "node_identity": server["last_node_check"]["node_identity"],
            "run_id": frozen["run_id"], "deadline": frozen["deadline"], "model_path": layout["model"], "layout": layout,
            "pid_limit": frozen.get("pid_limit"), "gpu_ids": node.gpu_ids, "cpu_cores": node.limits.cpu_cores,
            "memory_bytes": int(node.limits.memory_gib * 1024**3), "device_templates": recipe["device_templates"],
            "shared_devices": recipe.get("shared_devices", [])}


def _baseline_resources(node):
    key = node.server_id
    return [f"{key}:gpu:{gpu}" for gpu in node.gpu_ids] + [f"{key}:port:{node.ports['api']}"]


def prepared_admission_scope(service, task_id, role, *, settings, binding):
    """Build the pre-start inspection payload from current authority, registered assets and the frozen recipe."""
    bound = _binding(binding, before_create=True)
    task = service.get(task_id)
    if task.get("status") != "draft":
        raise ValueError("First start requires an inactive draft")
    scope = freeze_container_recipe(task, role, **settings)
    if bound["recipe_sha256"] != scope["sha256"]:
        raise ValueError("Prepared container is bound to a different recipe")
    node = next(n for n in DistributedPlan.model_validate(task["plan"]).nodes if n.role == role)
    baseline = settings.get("baseline_role")
    resources = _baseline_resources(node) if baseline else service.resources(task)
    with service.store.db() as db:
        if db.execute("SELECT id FROM pd_rehearsal_runs WHERE id=? UNION SELECT id FROM pd_trials WHERE id=?",
                      (settings["run_id"], settings["run_id"])).fetchone():
            raise ValueError("Rehearsal run already claimed")
        if any(db.execute("SELECT 1 FROM locks WHERE resource=?", (key,)).fetchone() for key in resources):
            raise ValueError("A reviewed GPU or port is reserved by another task")
    server = _authorized_server(service, node, bound, baseline)
    material = _registered_material(service, node, bound, settings["run_id"])
    return _sandbox_request(server, node, bound, scope["frozen"], material)


def drive_prepared(service, task_id, *, settings, bindings, relay, checkpoint=None, transfer_fixture=None,
                   created_admissions=None, transfer_benchmark=None, peer_close=None, model_port_reader=None, peer_snapshot=None):
    """Exercise a staged PD pair or a single-node baseline within its registered resource scope."""
    settings = dict(settings)
    baseline = settings.get("baseline_role")
    required = selected_roles(baseline)
    native_sha = settings.get("transfer_native_sha256")
    worker_sha = settings.get("state_batch_worker_sha256")
    direct = settings.get("data_path") == "peer_ssh_stdio"
    if (direct and not callable(peer_close)) or (not direct and peer_close is not None):
        raise ValueError("The node-to-node data path requires its two control-channel receipts")
    model_direct = direct and not worker_sha
    if (model_direct and not callable(model_port_reader)) or (not model_direct and model_port_reader is not None):
        raise ValueError("The model's node-to-node data path requires an independent rank listener inspection")
    if peer_snapshot is not None and (not model_direct or not callable(peer_snapshot)):
        raise ValueError("A peer request observation requires the reviewed model data path")
    if (worker_sha and not callable(transfer_benchmark)) or (not worker_sha and transfer_benchmark is not None):
        raise ValueError("The fixed transport benchmark requires its own frozen worker and adapter")
    if (native_sha and not callable(transfer_fixture)) or (not native_sha and transfer_fixture is not None):
        raise ValueError("An explicit native transfer candidate requires its in-run fixture adapter")
    if not isinstance(bindings, dict) or set(bindings) != set(required):
        raise ValueError("Prepared container bindings must match the selected roles")
    if created_admissions is not None and (not isinstance(created_admissions, dict) or set(created_admissions) != set(required)):
        raise ValueError("First-start admission receipts must cover every selected role")
    task = service.get(task_id)
    plan = DistributedPlan.model_validate(task["plan"])
    if task.get("status") != "draft":
        raise ValueError("Rehearsals require an inactive draft")
    nodes = {n.server_id: n for n in plan.nodes if n.role in required}
    roles = {n.role: n.server_id for n in nodes.values()}
    bound = {key: _binding(bindings[n.role]) for key, n in nodes.items()}
    scopes = {key: freeze_container_recipe(task, n.role, **settings) for key, n in nodes.items()}
    with service.store.db() as db:
        if db.execute("SELECT 1 FROM pd_rehearsal_runs WHERE id=?", (settings["run_id"],)).fetchone():
            raise ValueError("Rehearsal run already claimed; inspect its receipt instead of replaying it")
    if any(bound[k]["recipe_sha256"] != scopes[k]["sha256"] for k in nodes):
        raise ValueError("Prepared container is bound to a different recipe")
    if (
        len({b["container_id"] for b in bound.values()}) != len(required)
        or len({b["boot_id"] for b in bound.values()}) != len(required)
    ):
        raise ValueError("The prepared pair is not on two distinct booted nodes")
    identities = {}

    def authorize(key):
        server = _authorized_server(service, nodes[key], bound[key], baseline)
        last = server["last_node_check"]
        if key in identities and identities[key] != last["node_identity"]:
            raise ValueError("Registered node identity changed during the rehearsal")
        identities[key] = last["node_identity"]
        return server

    program = _remote_program()
    observed_assets = {}
    workspaces = {}
    cpu_policies = {}

    def asset_scope(key):
        return _registered_material(service, nodes[key], bound[key], settings["run_id"])

    def observe(key, *, before=False):
        server, node, b = authorize(key), nodes[key], bound[key]
        model, image, recipe, layout = asset_scope(key)
        material = digest((model, image, recipe, layout))
        if before:
            observed_assets[key] = material
        elif observed_assets[key] != material:
            raise ValueError("Registered rehearsal material changed after admission")
        req = _sandbox_request(server, node, b, scopes[key]["frozen"], (model, image, recipe, layout))
        req.update(initial_cpu_policy=cpu_policies.get(key), before_start=before, baseline_material=bool(baseline) and before)
        cache = layout.get("package_cache") or {}
        inspection_limit = 180 if (baseline and before or cache.get("max_bytes", 0) > 512 * 1024**2 or
                                   cache.get("max_files", 0) > fleet_worker.DEFAULT_PACKAGE_FILES) else 60
        remaining = settings["deadline"] - time.time()
        if remaining <= 0:
            raise TimeoutError("Rehearsal deadline passed")
        result = service.assets.transport.exchange(
            server, ["python3", "-B", "-c", program], req, timeout=max(1, min(inspection_limit, int(remaining)))
        )
        if before:
            cpu_policies[key] = result.get("cpu_affinity")
            objects = result.get("workspace_objects")
            storage = (result.get("sandbox_limits") or {}).get("task_storage")
            env = result.get("env_storage")
            if (not valid_objects(objects) or objects["run"][0] != layout["root_device"]
                    or objects["parent"][0] != layout["root_device"] or len({tuple(pair) for pair in objects.values()}) != 3
                    or storage not in {"tmpfs", "dedicated_bind"} or env not in {"unused", "run_bind", "shared_cache"}):
                raise ValueError("Cannot bind staging to the original node and run")
            workspaces[key] = {k:layout[k] for k in ("executor_root", "base", "model", "epoch", "root_device", "owner_namespace")}
            workspaces[key].update(objects=objects, task_storage=storage, env_storage=env, node_identity=identities[key])
        return result

    with ThreadPoolExecutor(max_workers=2) as pool:
        checks = dict(
            zip(nodes, pool.map(lambda key: observe(key, before=True), nodes), strict=True)
        )
    if len(set(identities.values())) != len(required):
        raise ValueError("Physical identities of the prepared nodes are not distinct")
    verified_admissions = {}
    if created_admissions is not None:
        for key, node in nodes.items():
            observed = checks[key]
            configured = {k:v for k,v in (observed.get("process_identity") or {}).items() if k in {"user", "group_add", "device_groups"}}
            expected = {"phase": "created_before_first_start", **bound[key], "run_id": settings["run_id"],
                        "server_id": key, "node_identity": identities[key], "workspace_objects": observed["workspace_objects"],
                        "gpu_ids": list(node.gpu_ids), "configured_identity": configured,
                        "sandbox_limits": {k:v for k,v in observed["sandbox_limits"].items() if k != "effective_cpuset"}}
            if set(configured) != {"user", "group_add", "device_groups"} or digest(expected) != digest(created_admissions[node.role]):
                raise ValueError("First-start receipt differs from the independent running-container observation")
            verified_admissions[node.role] = expected
    if time.time() >= settings["deadline"]:
        raise TimeoutError("Rehearsal deadline passed")
    run = settings["run_id"]
    challenges = {key: uuid.uuid4().hex for key in nodes}
    for key, challenge in challenges.items():
        relay.send(key, {"type": "rehearsal_identify", "challenge": challenge})
    wait = min(30, settings["deadline"] - time.time())
    if wait <= 0:
        raise TimeoutError("Rehearsal deadline passed")
    responses = relay.wait_for({(k, "rehearsal_identity") for k in nodes}, wait)
    for key, node in nodes.items():
        row = responses[key, "rehearsal_identity"]
        if any(
            row.get(k) != v
            for k, v in {
                "role": node.role,
                "challenge": challenges[key],
                "run_id": run,
                "hostname": checks[key]["hostname"],
                "pid_namespace": checks[key]["pid_namespace"],
                "recipe_sha256": bound[key]["recipe_sha256"],
            }.items()
        ):
            raise ValueError(
                "Authenticated channel does not match the independently inspected container"
            )

    from .pd_workload import frozen_scope

    endpoint = roles[baseline or "prefill"]
    frozen = scopes[endpoint]["frozen"]
    history = {
        "run_id": run,
        "task_id": task_id,
        "plan_digest": task["plan_digest"],
        "formal_acceptance": False,
        "binding_digest": digest(bound),
        "workspace_digest": digest(workspaces),
        "workload_scope": frozen_scope(task, scopes, bound, identities, checks=checks),
        "execution_mode": "state_batch_diagnostic" if worker_sha else "single_node_baseline" if baseline else "disaggregated_pair",
        "workload_requests": frozen.get("workload_requests", 0),
        "deadline": settings["deadline"],
        "stages": [],
        "container_cleanup_confirmed": False,
    }
    if verified_admissions:
        history["created_admissions"] = verified_admissions
    if direct:
        history["peer_path_collection"] = "pending"
    if history["execution_mode"] == "disaggregated_pair":
        history["model_role_recipes"] = {role: scopes[node]["frozen"] for role, node in roles.items()}
    if baseline:
        from .pd_recommend import _model_evidence

        node = nodes[endpoint]
        model, image, _, _ = asset_scope(endpoint)
        registered = (_model_evidence(service.assets, service.registry.get(endpoint), model)
                      if model.get("status") in {"ready", "registered"} else None)
        storage = workspaces[endpoint]["env_storage"]
        assets = {
            "node_identity": identities[endpoint], "image_id": bound[endpoint]["image_id"],
            "model_manifest_sha256": registered["manifest"]["digest"] if registered else None,
            "model_manifest_basis": registered["basis"] if registered else None,
            "runtime_packages_sha256": (image.get("runtime_packages") or {}).get("manifest_sha256"),
            "runtime_binding": {"unused":"image_only", "run_bind":"run_overlay", "shared_cache":"registered_cache"}[storage],
            "run_overlay_sha256": checks[endpoint].get("run_overlay_sha256"),
            "engine_source_sha256": checks[endpoint].get("engine_source_sha256"),
            "model_stat": checks[endpoint].get("model_stat"),
        }
        history.update(baseline_role=baseline, server_id=endpoint, model_asset=node.model_asset, image_asset=node.image_asset,
                       gpu_ids=node.gpu_ids, baseline_assets=assets)
        resources = _baseline_resources(node)
    else:
        resources = service.resources(task)
    try:
        with service.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            if service.get(task_id) != task:
                raise ValueError("The draft changed during rehearsal preparation")
            # Asset edits take this same task-store write lock before touching the registry.
            if any(digest(asset_scope(key)) != observed_assets[key] for key in nodes):
                raise ValueError("A registered asset or image stack changed during rehearsal preparation")
            if db.execute("SELECT 1 FROM pd_trials WHERE id=?", (run,)).fetchone():
                raise ValueError("Run ID already belongs to a recorded trial")
            db.execute(
                "INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (run, task_id, json.dumps(history))
            )
            db.execute(
                "INSERT INTO pd_rehearsal_bindings VALUES(?,?)",
                (
                    run,
                    json.dumps(
                        {
                            k: {"binding": b, "node_identity": identities[k], "workspace": workspaces[k]}
                            for k, b in bound.items()
                        }
                    ),
                ),
            )
            if not baseline and (frozen.get("transfer_native_sha256") or frozen.get("transfer_source_sha256")):
                from .pd_transfer_material import archive_transfer_material

                archive_transfer_material(db, task, run, {role: scopes[key] for role, key in roles.items()}, bound)
            for key in resources:
                if db.execute("SELECT task_id FROM locks WHERE resource=?", (key,)).fetchone():
                    raise ValueError("A reviewed GPU or port is reserved by another task")
                db.execute("INSERT INTO locks VALUES(?,?)", (key, "pd-rehearsal-" + run))
    except sqlite3.IntegrityError as exc:
        raise ValueError(
            "Rehearsal run already claimed; inspect its receipt instead of replaying it"
        ) from exc

    def note(event):
        with service.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            history = json.loads(
                db.execute("SELECT receipt FROM pd_rehearsal_runs WHERE id=?", (run,)).fetchone()[0]
            )
            history["stages"].append({**event, "received_at": time.time()})
            db.execute(
                "UPDATE pd_rehearsal_runs SET receipt=? WHERE id=?", (json.dumps(history), run)
            )
        if checkpoint is not None:
            checkpoint(event)

    from .pd_peer_report import PeerPathReport, collect_final_counters

    peer_report = PeerPathReport(service.store, task_id, run_id=run, deadline=settings["deadline"],
                                 recipes={r: bound[k]["recipe_sha256"] for r, k in roles.items()}) if direct else None
    if direct and not worker_sha:
        peer_report.challenges = (settings["probe_id"],)

    def authorize_pair():
        if time.time() >= settings["deadline"]:
            raise TimeoutError("Rehearsal deadline passed")
        for key in nodes:
            authorize(key)
            if digest(asset_scope(key)) != observed_assets[key]:
                raise ValueError("Registered rehearsal material changed after admission")
        if time.time() >= settings["deadline"]:
            raise TimeoutError("Rehearsal deadline passed")

    class BoundRelay:
        def review_peer_path(self, challenge, role_evidence_sha256):
            if not peer_report:
                raise ValueError("No node-to-node data path in this recipe")
            authorize_pair()
            return peer_report.review(challenge, role_evidence_sha256)

        def send(self, node, frame):
            authorize_pair()
            relay.send(node, {**frame, "recipe_sha256": bound[node]["recipe_sha256"]})

        def wait_for(self, expected, timeout):
            return relay.wait_for(expected, timeout)

    note({"stage": "containers_verified", "process_identity": {key:checks[key].get("process_identity") for key in nodes},
          "sandbox_limits": {key:checks[key].get("sandbox_limits") for key in nodes},
          "writable_capacity_bytes": {key: checks[key]["writable_limit_bytes"] for key in nodes},
          "cpu_affinity": {key:checks[key].get("cpu_affinity", {"state":"unobserved"}) for key in nodes}})
    channel = BoundRelay()
    with collect_final_counters(peer_report, lambda: peer_close(channel, dict(roles), run, settings["deadline"])):
        if native_sha:
            from .pd_transfer_probe import verify_run_fixtures

            tokens = {kind: uuid.uuid4().hex for kind in ("cpu", "musa")}
            note({"stage": "test_native_transfer", "native_transfer_sha256": native_sha, "challenges": tokens})
            try:
                observed = transfer_fixture(channel, dict(roles), run, native_sha, settings["deadline"], dict(tokens))
                for key in nodes:
                    authorize(key)
                if time.time() >= settings["deadline"]:
                    raise TimeoutError("Rehearsal deadline passed")
                cases = verify_run_fixtures(observed, run_id=run, challenges=tokens, native_sha256=native_sha,
                                            recipes={role: bound[key]["recipe_sha256"] for role, key in roles.items()},
                                            devices={role: nodes[key].gpu_ids for role, key in roles.items()},
                                            protocol=settings.get("transfer_fixture_protocol") or 2)
                note({"stage": "native_transfer_fixtures_verified", "cases": cases})
            except Exception as error:
                note({"stage": "interrupted", "failed_stage": "test_native_transfer", "error_type": type(error).__name__})
                raise
        if worker_sha:
            from .pd_transport_benchmark import round_challenge, verify_benchmark

            # A transport-only run finishes before the model startup command. Its claims use normal settlement.
            nonce = uuid.uuid4().hex
            if peer_report:
                width = min(len(n.gpu_ids) for n in nodes.values())
                peer_report.challenges = tuple(round_challenge(nonce, count) for count in dict.fromkeys((1, width)))
            note({"stage": "test_transport_batch", "challenge": nonce, "worker_sha256": worker_sha})
            try:
                for key in nodes:
                    authorize(key)
                if time.time() >= settings["deadline"]:
                    raise TimeoutError("Transport benchmark lease expired")
                observed = transfer_benchmark(channel, dict(roles), run, native_sha, settings["deadline"], nonce)
                for key in nodes:
                    authorize(key)
                if time.time() >= settings["deadline"]:
                    raise TimeoutError("Transport benchmark lease expired")
                summary = verify_benchmark(observed, run_id=run, challenge=nonce, worker_sha256=worker_sha,
                                           native_sha256=native_sha, recipes={r: bound[k]["recipe_sha256"] for r,k in roles.items()},
                                           gpu_ids={r: nodes[k].gpu_ids for r,k in roles.items()})
                result = {"stage": "transport_benchmark_measured", "benchmark": summary, "model_started": False}
            except Exception as exc:
                note({"stage": "interrupted", "failed_stage": "test_transport_batch", "error_type": type(exc).__name__})
                raise
            note(result)
            return result
        issued_at = int(time.time())

        def admit_peer_path():
            from .pd_model_peer_admission import activate_model_peers

            authorize_pair()
            ports = sorted({p for node in nodes.values() for p in node.ports.values()})
            expected = {}
            for role, key in roles.items():
                config = scopes[key]["frozen"]
                expected[role] = {**bound[key], "role": role, "run_id": run, "node_identity": identities[key],
                                  "gpu_ids": list(nodes[key].gpu_ids), "control_ports": ports,
                                  "issued_at": issued_at, "deadline": settings["deadline"],
                                  "engine_sha256": config["model_port_source_sha256"],
                                  "probe_sha256": config["model_port_probe_sha256"], "native_sha256": native_sha}
                if config.get("model_rank_evidence_sha256"):
                    expected[role]["model_rank_evidence_sha256"] = config["model_rank_evidence_sha256"]
            return activate_model_peers(channel, dict(roles), expected, model_port_reader,
                                        settings["probe_id"], settings["deadline"])

        def sample_probe(point):
            from .pd_peer_report import sample_request_window

            probe_id = settings["probe_id"]
            sample_request_window(peer_report, probe_id, point,
                lambda: peer_snapshot(channel, dict(roles), run, settings["deadline"], probe_id, point))

        result = exercise(
            channel,
            roles,
            {key: n.gpu_ids for key, n in nodes.items()},
            probe_id=settings["probe_id"],
            served_model_name=plan.served_model_name,
            deadline=settings["deadline"],
            inspect_devices=observe,
            checkpoint=note, baseline_role=baseline, transfer_native_sha256=settings.get("transfer_native_sha256"),
            baseline_binding=({"run_id": run, "recipe_sha256": bound[endpoint]["recipe_sha256"],
                               "container_id": bound[endpoint]["container_id"]} if baseline else None),
            admit_peer_path=admit_peer_path if model_direct else None,
            observe_probe_window=sample_probe if peer_snapshot is not None else None,
        )
        if frozen.get("workload_requests") and result["stage"] == "generation_observed":
            from .pd_workload import store_channel_batches

            try:
                challenge = uuid.uuid4().hex
                if time.time() >= settings["deadline"]:
                    raise TimeoutError("Rehearsal lease expired")
                channel.send(endpoint, {"type": "workload", "challenge": challenge})
                key = (endpoint, "workload_finished")
                event = channel.wait_for({key}, max(0, settings["deadline"] - time.time()))[key]
                result["workload"] = store_channel_batches(service, task_id, run, event, challenge=challenge,
                    recipe=bound[endpoint]["recipe_sha256"], alias=plan.served_model_name,
                    requests=frozen["workload_requests"], concurrency=frozen["workload_concurrency"], include_metrics=bool(baseline))
            except Exception as error:
                result["workload"] = {"stage": "workload_incomplete", "error_type": type(error).__name__}
            note(result["workload"])
        return result


def _stored_run(db, task_id, run_id):
    row = db.execute(
        "SELECT r.receipt,b.data FROM pd_rehearsal_runs r JOIN pd_rehearsal_bindings b ON b.id=r.id "
        "WHERE r.id=? AND r.task_id=?", (run_id, task_id),
    ).fetchone()
    if not row:
        raise ValueError("This task has no matching prepared rehearsal")
    history, bindings = map(json.loads, row)
    single = history.get("execution_mode") == "single_node_baseline"
    count = 1 if single else 2
    if (history.get("task_id") != task_id or history.get("run_id") != run_id or len(bindings) != count
            or single and (history.get("baseline_role") not in ("prefill", "decode") or set(bindings) != {history.get("server_id")})
            or digest({k: _binding(p["binding"]) for k, p in bindings.items()}) != history.get("binding_digest")
            or len({p["node_identity"] for p in bindings.values()}) != count
            or (any("workspace" in p for p in bindings.values()) or "workspace_digest" in history)
            and digest({k:p.get("workspace") for k,p in bindings.items()}) != history.get("workspace_digest")):
        raise ValueError("Stored container bindings do not match the rehearsal")
    return history, bindings


def _cleanup_node(service, key, proof):
    server = service.registry.get(key)
    if (server["connection"]["transport"] not in {"ssh", "ssh_chain", "existing_tunnel"}
            or (server.get("last_node_check") or {}).get("node_identity") != proof["node_identity"]):
        raise ValueError("Original registered node cannot currently be verified")
    return server


def remove_bound_container(request):
    """Fixed node operation. Receives the original persisted binding, never a name, path or command."""
    import json

    check_node(request, require_boot=False)
    inventory = container_inventory(request)
    if inventory == "absent":
        return {"outcome": "already_absent"}
    if inventory != "original":
        raise ValueError("A labelled container differs from the original binding")
    check_node(request, require_boot=True)
    identifier = request["binding"]["container_id"]
    rows = json.loads(docker(["inspect", identifier], timeout=12).stdout)
    if len(rows) != 1:
        raise ValueError("Container inventory is ambiguous")
    container = rows[0]
    labels = container["Config"].get("Labels") or {}
    if (container["Id"] != identifier or container["Image"] != request["binding"]["image_id"]
            or labels.get("pilot.musa.node") != request["server_id"]
            or labels.get("pilot.musa.probe") != request["run_id"]):
        raise ValueError("Container identity changed")
    # Pin the immutable ID through the mutation. No names, volumes, host paths or registry assets are removed.
    docker(["rm", "--force", identifier], timeout=30)
    return {"outcome": "removal_submitted"}


@cache
def _removal_program():
    functions = (fleet_worker.docker_access, fleet_worker.docker_environment, fleet_worker.docker,
                 check_node, container_inventory, remove_bound_container)
    return "\n".join(["import json,os,subprocess,sys", *(inspect.getsource(func) for func in functions),
                      "print(json.dumps(remove_bound_container(json.load(sys.stdin))))"])


def cleanup_prepared(service, task_id, run_id):
    """Owner recovery: remove only the claimed pair after the run ends, then independently reconcile it."""
    attempt = uuid.uuid4().hex
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        history, bindings = _stored_run(db, task_id, run_id)
        if history["container_cleanup_confirmed"]:
            return history
        stages = history.get("stages") or []
        terminal_stages = {"generation_failed", "interrupted", "workload_measured", "workload_incomplete"}
        if history.get("execution_mode") == "state_batch_diagnostic":
            terminal_stages.add("transport_benchmark_measured")
        if not history.get("workload_requests"):
            terminal_stages.add("generation_observed")
        terminal = stages and stages[-1].get("stage") in terminal_stages and history.get("peer_path_collection") != "pending"
        expired = type(history.get("deadline")) is int and time.time() >= history["deadline"]
        if not terminal and not expired:
            raise ValueError("Wait until the rehearsal ends or its recorded lease expires")
        previous = history.get("container_cleanup") or {}
        # A caller recovering after a disconnect may observe this attempt at any time.
        # Keep a recently submitted attempt read-only until its bounded remote calls finish.
        uncertain = any(n.get("outcome") == "unconfirmed" for n in (previous.get("nodes") or {}).values())
        observing = (previous.get("state") == "requested" or uncertain) and time.time() - previous["started_at"] < 180
        if not observing:
            history["container_cleanup"] = {"attempt": attempt, "attempts": previous.get("attempts", 0) + 1,
                                            "state": "requested", "started_at": time.time(), "nodes": {}}
            db.execute("UPDATE pd_rehearsal_runs SET receipt=? WHERE id=?", (json.dumps(history), run_id))
    if observing:
        return settle_prepared(service, task_id, run_id)

    program = _removal_program()

    def remove(key):
        proof = bindings[key]
        try:
            server = _cleanup_node(service, key, proof)
            if server["revision"] != proof["binding"]["server_revision"]:
                raise ValueError("Original server registration changed")
            receipt = service.assets.transport.exchange(server, ["python3", "-B", "-c", program],
                {**proof, "server_id": key, "run_id": run_id}, timeout=100)
            if receipt.get("outcome") not in {"already_absent", "removal_submitted"}:
                raise ValueError("Unrecognized container removal response")
            return {"outcome": receipt["outcome"]}
        except Exception as exc:
            # Transport errors can include credentials paths and SSH endpoints.
            return {"outcome": "unconfirmed", "error_type": type(exc).__name__}

    with ThreadPoolExecutor(max_workers=2) as pool:
        nodes = dict(zip(bindings, pool.map(remove, bindings), strict=True))
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        history, _ = _stored_run(db, task_id, run_id)
        cleanup = history["container_cleanup"]
        if cleanup["attempt"] == attempt:
            cleanup.update(nodes=nodes, state="verified_absent" if history["container_cleanup_confirmed"] else "awaiting_check")
            db.execute("UPDATE pd_rehearsal_runs SET receipt=? WHERE id=?", (json.dumps(history), run_id))
    return settle_prepared(service, task_id, run_id)


def settle_prepared(service, task_id, run_id):
    """Read both node inventories; release only this run's claims when both original container IDs are absent."""
    with service.store.db() as db:
        history, bindings = _stored_run(db, task_id, run_id)
    if history["container_cleanup_confirmed"] and (
            "workspace_digest" not in history or history.get("workspace_cleanup") == "verified_absent"):
        return history
    program = _remote_program()

    def absent(key):
        proof = bindings[key]
        try:
            server = _cleanup_node(service, key, proof)
            allow_missing_parent = False
            if "objects" in (proof.get("workspace") or {}):
                try:
                    allow_missing_parent = (server["revision"] == proof["binding"]["server_revision"]
                                            and registered_workspace(service, key, proof))
                except (ValueError, KeyError):
                    pass
            response = service.assets.transport.exchange(
                server, ["python3", "-B", "-c", program], {**proof, "verify_removal": True, "allow_missing_parent":allow_missing_parent,
                        "server_id": key, "run_id":run_id}, timeout=30
            )
            if type(response.get("absent")) is not bool:
                raise ValueError("Incomplete inventory response")
            value = {"status": "absent" if response["absent"] else "present_or_conflicting"}
            if "workspace" in proof:
                state = response.get("workspace")
                value["workspace"] = state if state in {"absent", "present"} else "unconfirmed"
            return value
        except Exception as exc:
            return {"status": "unconfirmed", "error_type": type(exc).__name__}

    with ThreadPoolExecutor(max_workers=2) as pool:
        inventories = dict(zip(bindings, pool.map(absent, bindings), strict=True))
    confirmed = all(node["status"] == "absent" for node in inventories.values())
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        history = json.loads(
            db.execute("SELECT receipt FROM pd_rehearsal_runs WHERE id=?", (run_id,)).fetchone()[0]
        )
        history["container_inventory"] = {"observed_at": time.time(), "nodes": inventories}
        if "workspace_digest" in history:
            observed = {row.get("workspace", "unconfirmed") for row in inventories.values()}
            history["workspace_cleanup"] = ("verified_absent" if observed == {"absent"} else
                                           "remaining" if "present" in observed else "unconfirmed")
        history["container_cleanup_confirmed"] = history["container_cleanup_confirmed"] or confirmed
        if confirmed and "container_cleanup" in history:
            history["container_cleanup"].update(state="verified_absent", verified_at=time.time())
        db.execute(
            "UPDATE pd_rehearsal_runs SET receipt=? WHERE id=?", (json.dumps(history), run_id)
        )
        if confirmed:
            db.execute("DELETE FROM locks WHERE task_id=?", ("pd-rehearsal-" + run_id,))
    if not confirmed:
        raise ValueError("Original containers still present or inventory unconfirmed; this run retains its claims")
    return history


# Keep the node programs paired with this Owner process throughout a run, including recovery.
# inspect.getsource() consults files on disk, which can be replaced while a trial is running.
for _node_program in (created_admission_source, _remote_program, _removal_program, workspace_program):
    compile(_node_program(), f"<pilot:{_node_program.__name__}>", "exec")
del _node_program
