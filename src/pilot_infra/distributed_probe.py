"""Take a read-only live snapshot of the two registered SGLang PD hosts."""

import inspect
import re
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .distributed_contracts import DistributedPlan
from .node_storage import inspect_node
from .node_storage import source as node_storage_source
from .rdma_topology import mapped_paths
from .resource_assessment import gpu_occupancy_known
from .resource_probe import probe_machine
from .store import digest


def listening_ports(tables):
    """A partial or malformed kernel table cannot establish an unused port."""
    ports = set()
    for path in tables:
        try:
            with path.open("rb") as stream:
                data = stream.read(2**20 + 1)
            rows = data.decode("ascii").splitlines()
            if len(data) > 2**20 or not rows or "local_address" not in rows[0]:
                return None
            for row in rows[1:]:
                fields = row.split()
                if (len(fields) < 4 or not re.fullmatch(r"(?:[a-fA-F0-9]{8}|[a-fA-F0-9]{32}):[a-fA-F0-9]{4}", fields[1])
                        or not re.fullmatch(r"[a-fA-F0-9]{2}", fields[3])):
                    return None
                if fields[3] == "0A":
                    ports.add(int(fields[1].rsplit(":", 1)[1], 16))
        except (OSError, UnicodeError, IndexError, ValueError):
            return None
    return ports


def sample(request):
    """Runs on the target via a fixed program with data on stdin."""
    from math import isfinite
    from pathlib import Path

    storage = inspect_node(request["storage"])
    resources = probe_machine(accelerators_only=True)
    known = gpu_occupancy_known(resources)
    devices = {row["index"]: row for row in resources["gpus"]}
    occupied = {p["gpu_uuid"] for p in resources["gpu_processes"]} if known else set()
    selected = []
    for index in request["gpu_ids"]:
        device = devices.get(index) or {}
        free, total = device.get("free_mib"), device.get("total_mib")
        if (not all(type(value) in (int, float) and isfinite(value) for value in (free, total))
                or not 0 <= free <= total or total <= 0):
            free = total = None
        selected.append({"gpu_id": index, "free_mib": free, "total_mib": total,
                         "occupancy": "unknown" if not known or not device else
                         "busy" if device["uuid"] in occupied else "idle"})
    tables = [Path("/proc/net/tcp")]
    if Path("/proc/sys/net/ipv6").exists() or Path("/proc/net/tcp6").exists():
        tables.append(Path("/proc/net/tcp6"))
    listeners = listening_ports(tables)
    ports = {role: "unknown" if listeners is None else "listening" if port in listeners else "no_listener"
             for role, port in request["ports"].items()}
    address_present = request["address"] in {item["address"] for item in storage.get("network_interfaces", [])}
    interface_names = {item["interface"] for item in storage.get("network_interfaces", [])
                       if item["address"] == request["address"]}
    requested = request["rdma_devices"]
    rdma = None
    if requested:
        active = [item for item in storage.get("rdma_hcas", []) if item.get("state") == "4: ACTIVE"]
        active_devices = {item["device"] for item in active}
        selected_ports = [item for item in active if item["device"] in requested]
        exact_port = any(interface_names.intersection(item.get("port_interfaces") or []) for item in selected_ports)
        paths = mapped_paths(storage.get("rdma_gpu_topology"), request["gpu_ids"], requested, active_devices)
        rdma = {"inventory_known": storage.get("rdma_inventory_known") is True,
                "all_requested_active": set(requested).issubset(active_devices),
                "address_interface_on_requested_hca": exact_port if exact_port or all(
                    isinstance(item.get("port_interfaces"), list) for item in selected_ports) else None,
                "gpu_paths": None if paths is None else [
                    {"gpu_id": path["gpu_id"], "logical_gpu": path["logical_gpu"], "distance": path["distance"]}
                    for path in paths]}
    return {"node_identity": storage.get("node_identity"), "platform": resources["accelerator_platform"],
            "devices": selected, "address_present": address_present, "tcp_ports": ports, "rdma": rdma}


def probe_plan(service, task, *, check="resources"):
    if task.get("plan_digest") != digest(task["plan"]):
        raise ValueError("跨机草稿与原始摘要不一致")
    plan = DistributedPlan.model_validate(task["plan"])
    if plan.mode != "sglang_pd":
        raise ValueError("在线角色检查只适用于 SGLang PD 草稿")
    if check in {"rdma_site", "rdma_record"}:
        from .rdma_site import review_site

        return review_site(service, task, plan, check)
    if check == "site_services":
        from .pd_site_check import check_site

        def inspect_site(node):
            row = {"role": node.role, "server_id": node.server_id}
            try:
                result = check_site(service.root, {"server_id": node.server_id}, registry=service.registry,
                                    transport=service.assets.transport)
            except (KeyError, OSError, ValueError):
                return {**row, "status": "unavailable"}
            return {**row, "ssh": result["ssh"], "pins": result["pins"], "received_at": result["received_at"],
                    "endpoints": {k: v["status"] for k, v in result["endpoints"].items()},
                    "site_peers_verified": result["ready"]}

        with ThreadPoolExecutor(max_workers=2) as pool:
            sites = list(pool.map(inspect_site, plan.nodes))
        return {"task_id": task["id"], "plan_digest": task["plan_digest"], "scope": "site_services",
                "nodes": sites, "ready_for_execution": False}
    program = "\n".join([node_storage_source(), inspect.getsource(probe_machine), inspect.getsource(gpu_occupancy_known),
                         "import re", inspect.getsource(mapped_paths), inspect.getsource(listening_ports),
                         inspect.getsource(sample), "import json,sys", "print(json.dumps(sample(json.load(sys.stdin))))"])
    namespace = digest(str(Path(service.root).resolve()))

    def observe(node):
        row = {"role": node.role, "server_id": node.server_id}
        try:
            server = service.registry.get(node.server_id)
            if not server["enabled"]:
                return {**row, "status": "disabled"}
            last = server.get("last_node_check") or {}
            expected = last.get("node_identity") if last.get("server_revision") == server["revision"] else None
            request = {"gpu_ids": node.gpu_ids, "ports": node.ports, "address": node.address,
                       "rdma_devices": node.rdma_devices or ([node.rdma_device] if node.rdma_device else []),
                       "storage": {"namespace": namespace[:12], "owner_namespace": namespace}}
            receipt = service.assets.transport.exchange(server, ["python3", "-B", "-c", program], request, timeout=90)
            identity = receipt.pop("node_identity")
            if not isinstance(identity, str) or not re.fullmatch("[a-f0-9]{64}", identity):
                return {**row, "status": "unknown_node_identity"}
            current = service.registry.get(node.server_id)
            if (not current["enabled"] or current["revision"] != server["revision"]
                    or current["policy_revision"] != server["policy_revision"]):
                return {**row, "status": "registration_changed"}
            if expected and expected != identity:
                return {**row, "status": "node_identity_changed"}
            return {**row, "platform": receipt["platform"], "devices": receipt["devices"],
                    "tcp_ports": receipt["tcp_ports"], "address_present": receipt["address_present"],
                    "rdma": receipt["rdma"], "identity": identity, "registered_identity_match": bool(expected),
                    "missing_review_gpu_ids": sorted(set(node.gpu_ids) - set(server["policy"]["approvable_gpu_ids"])),
                    "received_at": time.time(), "status": "observed"}
        except Exception as error:
            # Connection errors can contain addresses and credentials paths.
            return {**row, "status": "unavailable", "error_type": type(error).__name__}

    with ThreadPoolExecutor(max_workers=2) as pool:
        nodes = list(pool.map(observe, plan.nodes))
    identities = [node.pop("identity", None) for node in nodes]
    distinct = None if None in identities else len(set(identities)) == len(plan.nodes)
    return {"task_id": task["id"], "plan_digest": task["plan_digest"], "scope": "live_host_snapshot",
            "distinct_nodes": distinct, "nodes": nodes, "ready_for_execution": False}
