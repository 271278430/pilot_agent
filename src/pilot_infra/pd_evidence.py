"""Bounded assembly of PD observations; this module does not capture or authenticate them.

The site adapter supplies engine-origin records from the independently bound
observer on each node. This accumulator checks their joint request identity.
"""

import copy
import json
import re

from .pd_participants import reviewed_device_partitions

MAX_EVENT_BYTES = 512 * 1024
MAX_EVENTS = 64


def ready_component_identity(task, node, component):
    """Recover the container and process generation from the original readiness receipt."""
    server_id = node["server_id"]
    report = (task.get("site_readiness") or {}).get(server_id, {}).get(component) or {}
    if (report.get("state") != "ready" or report.get("run_id") != task["run_id"]
            or report.get("server_id") != server_id or report.get("role") != node["role"]
            or report.get("review_digest") != task["review"]["digest"]
            or any(not isinstance(report.get(key), str) or not re.fullmatch("[a-f0-9]{64}", report[key])
                   for key in ("container_id", "runtime_sha256"))):
        raise ValueError("PD 缺少原运行独立就绪时的容器或进程代次")
    return {k: report[k] for k in ("container_id", "runtime_sha256")}


class PDEvidenceAccumulator:
    """Correlate one probe's out-of-order route and per-device observations."""

    def __init__(self, task, *, site_head_slices=False):
        self.task = copy.deepcopy(task)
        if task.get("plan", {}).get("mode") != "sglang_pd":
            raise ValueError("PD evidence requires a PD task")
        if task["plan"].get("pd_parallel") is not None and reviewed_device_partitions(task) is None:
            raise ValueError("Parallel PD needs a reviewed participating-rank inventory")
        nodes = task["plan"].get("nodes", [])
        if len(nodes) != 2 or {node.get("role") for node in nodes} != {"prefill", "decode"}:
            raise ValueError("Invalid PD topology")
        if len(nodes[0]["gpu_ids"]) != len(nodes[1]["gpu_ids"]):
            from .pd_capacity import head_slice_eligible

            if not site_head_slices or not head_slice_eligible(task["plan"], (task.get("review") or {}).get("scope", {}).get("kv_shard_layout")):
                raise ValueError("Unequal TP requires per-request KV head observations across both roles")
        self.nodes = {node["role"]: node for node in nodes}
        self.http = None
        self.routes = {}
        self.sources = {}
        self.destinations = {}
        self.count = 0

    def add(self, kind, record):
        if kind not in {"http", "route", "source", "destination"} or not isinstance(record, dict):
            raise ValueError("Invalid PD observation")
        try:
            encoded = json.dumps(record, allow_nan=False, separators=(",", ":")).encode("utf-8")
        except (TypeError, ValueError, OverflowError, RecursionError) as exc:
            raise ValueError("PD observation is not bounded JSON") from exc
        if len(encoded) > MAX_EVENT_BYTES or self.count >= MAX_EVENTS:
            raise ValueError("PD observation budget exceeded")
        probe = self.task.get("acceptance_probe_id")
        if kind == "http":
            if self.http is not None or record.get("request_id") != probe:
                raise ValueError("Duplicate or foreign HTTP observation")
            self.http = copy.deepcopy(record)
        else:
            if (record.get("run_id") != self.task.get("run_id")
                    or record.get("review_digest") != self.task.get("review", {}).get("digest")):
                raise ValueError("Observation belongs to another run or review")
            if kind == "route":
                role = record.get("role")
                if (not isinstance(role, str) or role not in self.nodes or role in self.routes
                        or record.get("observed_marker") != probe):
                    raise ValueError("Duplicate or foreign route observation")
                self.routes[role] = copy.deepcopy(record)
            else:
                role = "prefill" if kind == "source" else "decode"
                rank, gpu = record.get("rank"), record.get("gpu_id")
                node = self.nodes[role]
                target = self.sources if kind == "source" else self.destinations
                if (type(rank) is not int or not 0 <= rank < len(node["gpu_ids"]) or rank in target
                        or type(gpu) is not int or gpu != node["gpu_ids"][rank]
                        or record.get("server_id") != node["server_id"] or record.get("request_id") != probe):
                    raise ValueError("Duplicate or foreign device observation")
                target[rank] = copy.deepcopy(record)
        self.count += 1

    def finish(self, *, site_generations=None):
        """Return a structurally valid bundle, otherwise retain incomplete status."""
        from .distributed_service import DistributedService

        bundle = {"passed": True, "run_id": self.task.get("run_id"),
                  "review_digest": self.task.get("review", {}).get("digest"), "http": self.http,
                  "kv_transfer": {"backend": "mooncake", "request_id": self.task.get("acceptance_probe_id"),
                                  "route_evidence": list(self.routes.values()),
                                  "source_evidence": list(self.sources.values()),
                                  "destination_evidence": list(self.destinations.values())}}
        if site_generations is not None:
            bundle["site_generations"] = site_generations
        if not DistributedService.verified_evidence(self.task, bundle):
            raise ValueError("PD observations are incomplete or inconsistent")
        return copy.deepcopy(bundle)
