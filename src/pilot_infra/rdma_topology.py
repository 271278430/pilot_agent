"""Compare an explicit mapping to local driver topology, never to peer reachability."""

import re


def mapped_paths(topology, gpu_ids, devices, active_devices):
    if (not isinstance(topology, dict) or topology.get("source") != "mthreads-gmi topo -m"
            or not isinstance(topology.get("gpus"), list) or len(topology["gpus"]) > 128
            or not isinstance(gpu_ids, list) or not isinstance(devices, list)
            or len(gpu_ids) != len(devices) or len(set(gpu_ids)) != len(gpu_ids)):
        return None
    priority = {"SPB": 0, "MPB": 1, "HPB": 2, "NODE": 3, "SYS": 4}
    rows = {}
    for row in topology["gpus"]:
        if not isinstance(row, dict):
            return None
        gpu, paths = row.get("gpu_id"), row.get("paths")
        if (type(gpu) is not int or not 0 <= gpu <= 127 or gpu in rows
                or not isinstance(paths, list) or not 1 <= len(paths) <= 128):
            return None
        paths_by_device = {}
        for path in paths:
            if not isinstance(path, dict):
                return None
            name, distance = path.get("device"), path.get("distance")
            if (not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", name)
                    or name in paths_by_device or not isinstance(distance, str)
                    or not (distance in {*priority, "X", "INT"} or re.fullmatch(r"MT\d+", distance))):
                return None
            paths_by_device[name] = distance
        rows[gpu] = paths_by_device
    result = []
    for logical, (gpu, device) in enumerate(zip(gpu_ids, devices, strict=True)):
        paths = rows.get(gpu, {})
        distance = paths.get(device)
        if distance is None:
            return None
        closer = sorted(name for name, path in paths.items() if name in active_devices
                        and distance in priority and path in priority and priority[path] < priority[distance])
        result.append({"gpu_id": gpu, "logical_gpu": logical, "rdma_device": device,
                       "distance": distance, "closer_active_devices": closer})
    return result
