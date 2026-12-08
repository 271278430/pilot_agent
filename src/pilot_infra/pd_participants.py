"""Bind attention DP groups to the physical devices and runtime under review."""

import re


def prefill_state_requirements(manifest, scope, gpus):
    """Bind the independent per-rank state inventory to the reviewed model, image and node."""
    fields = {"schema_version", "inspection_complete", "image_digest", "model_digest", "node_identity", "ranks"}
    pins = {"image_digest": r"sha256:[a-f0-9]{64}", "model_digest": r"[a-f0-9]{64}", "node_identity": r"[a-f0-9]{64}"}
    if (type(manifest) is not dict or set(manifest) != fields or type(manifest["schema_version"]) is not int
            or manifest["schema_version"] != 1 or manifest["inspection_complete"] is not True
            or any(not isinstance(scope.get(k), str) or not re.fullmatch(pattern, scope[k])
                   or manifest[k] != scope[k] for k, pattern in pins.items())
            or type(manifest["ranks"]) is not list or len(manifest["ranks"]) != len(gpus)):
        raise ValueError("Incomplete Prefill model-state inventory")
    result = {}
    for row in manifest["ranks"]:
        if type(row) is not dict or set(row) != {"rank", "gpu_id", "required_types"}:
            raise ValueError("Invalid Prefill rank inventory")
        rank, types = row["rank"], row["required_types"]
        if (type(rank) is not int or not 0 <= rank < len(gpus) or rank in result or type(row["gpu_id"]) is not int
                or row["gpu_id"] != gpus[rank] or type(types) is not list or len(types) > 16
                or any(type(t) is not str or not re.fullmatch("[A-Za-z0-9_.-]{1,64}", t) for t in types)
                or len(set(types)) != len(types)):
            raise ValueError("Invalid Prefill rank or required state types")
        result[rank] = set(types)
    return result


def device_partition(value):
    """Validate a complete, even partition of logical device indices."""
    if not isinstance(value, list) or not 1 <= len(value) <= 8:
        raise ValueError("Expected a bounded DP device partition")
    groups, all_gpus = {}, set()
    for row in value:
        if not isinstance(row, dict) or set(row) != {"attention_dp_rank", "logical_gpus"}:
            raise ValueError("Invalid DP group")
        rank, gpus = row["attention_dp_rank"], row["logical_gpus"]
        if (type(rank) is not int or rank < 0 or rank in groups or not isinstance(gpus, list)
                or not 1 <= len(gpus) <= 8 or any(type(gpu) is not int or not 0 <= gpu < 8 for gpu in gpus)
                or len(set(gpus)) != len(gpus) or all_gpus.intersection(gpus)):
            raise ValueError("Duplicate or invalid DP device")
        groups[rank] = set(gpus)
        all_gpus.update(gpus)
    if (set(groups) != set(range(len(groups)))
            or len({len(gpus) for gpus in groups.values()}) != 1):
        raise ValueError("Incomplete or uneven DP partition")
    return groups


def reviewed_device_partitions(task):
    """Read both inspector inventories from the review, never from transfer evidence."""
    try:
        plan = task["plan"]
        dp_size = plan["pd_parallel"]["dp_size"]
        if plan.get("pd_runtime") is None or type(dp_size) is not int or not 1 <= dp_size <= 8:
            return None
        reviewed = task["review"]["scope"]["nodes"]
        if not isinstance(reviewed, list) or len(reviewed) != 2:
            return None
        partitions = {}
        for node in plan["nodes"]:
            row = next(row for row in reviewed if row["server_id"] == node["server_id"])
            layout = row.get("pd_device_partition")
            if (not isinstance(layout, dict) or type(layout.get("schema_version")) is not int
                    or layout["schema_version"] != 1 or layout.get("inspection_complete") is not True
                    or not isinstance(layout.get("plan_digest"), str)
                    or not re.fullmatch(r"[a-f0-9]{64}", layout["plan_digest"])
                    or layout["plan_digest"] != task["plan_digest"] or layout.get("role") != node["role"]):
                return None
            for field, pattern in (("node_identity", r"[a-f0-9]{64}"), ("model_digest", r"[a-f0-9]{64}"),
                                   ("image_digest", r"sha256:[a-f0-9]{64}"), ("executor_epoch", r"[a-f0-9]{32}")):
                if (not isinstance(row.get(field), str) or not re.fullmatch(pattern, row[field])
                        or layout.get(field) != row[field]):
                    return None
            physical = layout.get("physical_gpu_ids")
            if (not isinstance(physical, list) or any(type(n) is not int for n in physical)
                    or physical != node["gpu_ids"]):
                return None
            groups = device_partition(layout.get("groups"))
            if len(groups) != dp_size or set.union(*groups.values()) != set(range(len(physical))):
                return None
            partitions[node["role"]] = groups
        return partitions if set(partitions) == {"prefill", "decode"} else None
    except (KeyError, TypeError, ValueError, StopIteration):
        return None
