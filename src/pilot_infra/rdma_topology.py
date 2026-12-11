"""Compare an explicit mapping to local driver topology, never to peer reachability."""

import hashlib
import json
import re

PCI = r"[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]"


def validate_pins(pins):
    if (type(pins) is not dict or set(pins) != {"name", "boot_id", "device", "inode", "hcas"}
            or not isinstance(pins["name"], str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,62}", pins["name"])
            or not isinstance(pins["boot_id"], str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", pins["boot_id"])
            or any(type(pins[k]) is not int or not 0 < pins[k] < 2**64 for k in ("device", "inode"))
            or type(pins["hcas"]) is not dict or not 1 <= len(pins["hcas"]) <= 8):
        raise ValueError("Invalid RDMA namespace registration")
    addresses = set()
    for name, value in pins["hcas"].items():
        if (not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}", name)
                or type(value) is not dict or set(value) != {"pci", "port"} or not re.fullmatch(PCI, str(value["pci"]))
                or type(value["port"]) is not int or not 1 <= value["port"] <= 255 or value["pci"] in addresses):
            raise ValueError("Invalid RDMA VF registration")
        addresses.add(value["pci"])


def validate_verbs(namespace, verbs):
    validate_pins(namespace)
    if type(verbs) is not dict or set(verbs) != set(namespace["hcas"]):
        raise ValueError("Character devices must match the allocated HCAs")
    names, numbers = set(), set()
    for row in verbs.values():
        if (type(row) is not dict or set(row) != {"name", "major_minor"}
                or not isinstance(row["name"], str) or not re.fullmatch(r"uverbs[0-9]{1,4}", row["name"])
                or not isinstance(row["major_minor"], str) or not re.fullmatch(r"(?:0|[1-9][0-9]{0,6}):(?:0|[1-9][0-9]{0,6})", row["major_minor"])
                or row["name"] in names or row["major_minor"] in numbers):
            raise ValueError("Invalid approved VF character device")
        names.add(row["name"])
        numbers.add(row["major_minor"])


def sender_vf_profile(profile):
    if type(profile) is not dict or set(profile) != {"namespace", "verbs"}:
        raise ValueError("Expected the original model VF enrollment")
    ns, verbs = profile["namespace"], profile["verbs"]
    validate_verbs(ns, verbs)
    if len(verbs) != 1:
        raise ValueError("Model queue capture requires one assigned VF")
    hca, = verbs
    checksum = hashlib.sha256(json.dumps(ns, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    return {"hca": hca, "namespace_sha256": checksum, "path": {"port": ns["hcas"][hca]["port"],
            "netns": [ns["device"], ns["inode"]], "major_minor": verbs[hca]["major_minor"]}}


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


def port_gids(port):
    import ipaddress
    import re
    from itertools import islice

    result = []
    try:
        gids = list(islice((port / "gids").iterdir(), 257))
        if len(gids) > 256:
            return None
        for gid in gids:
            if not gid.name.isdecimal():
                continue
            address = ipaddress.IPv6Address(gid.read_text().strip())
            if int(address) == 0:
                continue
            name = (port / "gid_attrs/ndevs" / gid.name).read_text().strip()
            kind = (port / "gid_attrs/types" / gid.name).read_text().strip()
            if re.fullmatch(r"[A-Za-z0-9_.-]{1,15}", name):
                canonical = f"::ffff:{address.ipv4_mapped}" if address.ipv4_mapped is not None else str(address)
                result.append({"index": int(gid.name), "netdev": name, "gid": canonical, "type": kind[:40]})
        return sorted(result, key=lambda item: item["index"])
    except (OSError, ValueError):
        return None
