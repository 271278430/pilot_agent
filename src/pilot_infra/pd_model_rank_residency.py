"""Verify a model rank's dominant physical GPU and bounded owner/node clock observations.

Only a newly frozen model run can opt into this version. Raw node timestamps, context
devices and memory amounts stay in the report; translations are additional intervals.
"""

from __future__ import annotations

import math
import re
import time
from pathlib import Path

from . import pd_model_transport_ports as observed

POLICY = "model_rank_evidence_sha256"
MEMORY_SOURCE = "mthreads-gmi/Processes"
VISIBILITY_SOURCE = "linux/proc/host-pid/environ"
MIN_PRIMARY_MIB = 1024
MAX_SECONDARY_MIB = 256
MIN_PRIMARY_RATIO = 16
MAX_CALIBRATION_SECONDS = 5
MAX_OBSERVATION_SECONDS = 30
MAX_CLOCK_OFFSET_SECONDS = 30


def source_sha256():
    return observed._sha(Path(__file__).read_text(encoding="utf-8").encode())


def _numeric(value):
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def _ordinals(value):
    if value is None:
        return None
    if type(value) is not str or not re.fullmatch(
        r"(?:0|[1-9]\d{0,2})(?:,(?:0|[1-9]\d{0,2})){0,7}", value, re.ASCII
    ):
        raise ValueError("Invalid process-visible device ordinals")
    devices = [int(item) for item in value.split(",")]
    if len(devices) != len(set(devices)) or max(devices) > 127:
        raise ValueError("Repeated or unknown process-visible device")
    return devices


def primary_residency(marker, row, binding):
    """Require the registered rank-to-device assignment, kernel-visible ordering and full GPU process table to agree."""
    devices = binding["gpu_ids"]
    rank, logical = marker.get("rank"), marker.get("local_gpu")
    if (
        not observed._integer(rank, 0, len(devices) - 1)
        or "cuda_visible_devices" not in row
        or "musa_visible_devices" not in row
    ):
        raise ValueError("Missing logical rank or independent process environment")
    cuda = _ordinals(row["cuda_visible_devices"])
    musa = _ordinals(row["musa_visible_devices"])
    visible = row.get("visible_gpu_ids")
    if (
        (cuda is None and musa is None)
        or (cuda is not None and musa is not None and cuda != musa)
        or type(visible) is not list
        or visible != (musa or cuda)
        or any(not observed._integer(i, 0, 127) for i in visible)
        or not set(visible) <= set(devices)
        or not observed._integer(logical, 0, len(visible) - 1)
    ):
        raise ValueError("Physical device visibility disagrees with the registered model process")
    physical = row.get("physical_gpu_ids")
    if (
        type(physical) is not list
        or not 1 <= len(physical) <= len(devices)
        or any(not observed._integer(i, 0, 127) for i in physical)
        or len(set(physical)) != len(physical)
        or not set(physical) <= set(visible)
    ):
        raise ValueError("The complete GPU process table contains an unknown device or measurement")
    primary = devices[rank]
    if primary != visible[logical] or primary not in physical:
        raise ValueError(
            "The tensor rank, process-visible ordinal and registered physical GPU disagree"
        )
    memory_tables = {}
    for key in ("gpu_memory_mib", "gpu_memory_mib_after"):
        memory = row.get(key)
        if (
            type(memory) is not dict
            or set(memory) != {str(i) for i in physical}
            or any(not observed._integer(mib, 1, 2**27) for mib in memory.values())
        ):
            raise ValueError("Incomplete independent GPU memory measurements")
        big = memory[str(primary)]
        runner_up = max((v for k, v in memory.items() if k != str(primary)), default=0)
        if (
            big < MIN_PRIMARY_MIB
            or runner_up > MAX_SECONDARY_MIB
            or big < MIN_PRIMARY_RATIO * runner_up
            or big * 10 < 9 * sum(memory.values())
        ):
            raise ValueError("GPU residency does not establish one dominant physical device")
        memory_tables[key] = dict(memory)
    return {
        "physical_gpu": primary,
        "physical_gpu_ids": list(physical),
        **memory_tables,
        "visible_gpu_ids": list(visible),
        "cuda_visible_devices": row["cuda_visible_devices"],
        "musa_visible_devices": row["musa_visible_devices"],
        "local_gpu": logical,
        "primary_mib": big,
        "largest_secondary_mib": runner_up,
        "memory_source": MEMORY_SOURCE,
        "visibility_source": VISIBILITY_SOURCE,
    }


def _clock(raw, binding, now):
    ids = ("role", "run_id", "node_identity", "boot_id")
    samples = (
        "node_time",
        "owner_sent",
        "owner_received",
        "observation_sent",
        "observation_received",
        "owner_elapsed",
        "observation_elapsed",
    )
    if (
        type(raw) is not dict
        or set(raw) != {*ids, *samples}
        or any(raw[k] != binding[k] for k in ids)
        or any(not _numeric(raw[k]) for k in samples)
    ):
        raise ValueError("Missing authenticated, role-bound owner/node clock samples")
    for sent, received, elapsed, maximum in (
        ("owner_sent", "owner_received", "owner_elapsed", MAX_CALIBRATION_SECONDS),
        (
            "observation_sent",
            "observation_received",
            "observation_elapsed",
            MAX_OBSERVATION_SECONDS,
        ),
    ):
        duration = raw[received] - raw[sent]
        if (
            not 0 < duration <= maximum
            or raw[elapsed] > maximum
            or abs(duration - raw[elapsed]) > 0.1
            or not max(binding["issued_at"], now - 60) <= raw[sent] < raw[received] <= now
            or raw[received] >= binding["deadline"]
        ):
            raise ValueError(
                "Owner observation is stale, unbounded or inconsistent with its monotonic duration"
            )
    minimum = raw["node_time"] - raw["owner_received"]
    maximum = raw["node_time"] - raw["owner_sent"]
    if max(abs(minimum), abs(maximum)) > MAX_CLOCK_OFFSET_SECONDS:
        raise ValueError("Node clock is outside the bounded calibration range")
    return {"raw": dict(raw), "node_minus_owner_seconds": [minimum, maximum]}


def _times(marker, row, clock, binding):
    event, seen = marker.get("at"), row.get("at")
    if not observed._integer(event, 1) or not observed._integer(seen, event):
        raise ValueError("Invalid node initialization or process observation timestamp")
    minimum, maximum = clock["node_minus_owner_seconds"]
    raw = clock["raw"]
    # Marker and row clocks are floored to integer Unix seconds by their producers.
    event_range = [event - maximum, event + 1 - minimum]
    seen_range = [
        max(seen - maximum, raw["observation_sent"]),
        min(seen + 1 - minimum, raw["observation_received"]),
    ]
    if (
        seen_range[0] >= seen_range[1]
        or event_range[0] < binding["issued_at"]
        or event_range[0] > seen_range[1]
        or event_range[1] > binding["deadline"]
    ):
        raise ValueError(
            "Node timestamps are incompatible with the owner read and the approved lease"
        )
    return {
        "initialized_at": event,
        "observed_at": seen,
        "initialized_owner_interval": event_range,
        "observed_owner_interval": seen_range,
    }


def _rank(marker, row, binding, clock):
    if (
        type(marker) is not dict
        or type(row) is not dict
        or row.get("binding") != binding
        or any(marker.get(k) != binding[k] for k in observed.SCOPE_KEYS)
        or any(
            not observed._integer(marker.get(k), 1)
            or not observed._integer(row.get(k), 1)
            or marker[k] != row[k]
            for k in observed.PROCESS_KEYS
        )
        or not observed._integer(marker.get("pid"), 2, 2**31 - 1)
        or not observed._integer(marker.get("tid"), 1, 2**31 - 1)
        or not observed._integer(row.get("host_pid"), 2, 2**31 - 1)
        or row["host_pid"] == binding["container_init_pid"]
        or row.get("container_init_pid") != binding["container_init_pid"]
    ):
        raise ValueError("Model rank process is outside its authenticated owner observation")
    rpc, data = marker.get("rpc"), marker.get("data")
    if (
        not all(observed._endpoint(x, binding["role"]) for x in (rpc, data))
        or rpc["port"] == data["port"]
        or rpc["inode"] == data["inode"]
        or {rpc["port"], data["port"]} & {32002, *binding["control_ports"]}
    ):
        raise ValueError("Invalid or reserved model TCP listeners")
    listeners = row.get("listeners")
    if (
        type(listeners) is not list
        or not 2 <= len(listeners) <= 4096
        or any(type(item) is not dict for item in listeners)
        or any(
            [
                item
                for item in listeners
                if item.get("port") == e["port"] or item.get("inode") == e["inode"]
            ]
            != [e]
            for e in (rpc, data)
        )
    ):
        raise ValueError("Independent model listener ownership is incomplete")
    lines = row.get("native_lines")
    if (
        type(lines) is not list
        or not 1 <= len(lines) <= 1024
        or any(type(line) is not str or len(line) > 4096 for line in lines)
    ):
        raise ValueError("Missing native data-listener event")
    observed.native_data_log(lines, marker)
    return {
        "rank": marker["rank"],
        "tid": marker["tid"],
        "host_pid": row["host_pid"],
        **{k: marker[k] for k in observed.PROCESS_KEYS},
        "rpc": dict(rpc),
        "data": dict(data),
        **primary_residency(marker, row, binding),
        **_times(marker, row, clock, binding),
    }


def verify_evidence(markers, observations, bindings, clocks, *, now=None):
    """Verify both admitted nodes, retaining whole rank/device matrices, identity and uncertainty."""
    now = time.time() if now is None else now
    if not _numeric(now) or any(
        type(v) is not dict or set(v) != set(observed.ROLES)
        for v in (markers, observations, bindings, clocks)
    ):
        raise ValueError("Missing two authenticated roles, observations or clocks")
    version = source_sha256()
    probe = observed._sha(Path(observed.__file__).read_text(encoding="utf-8").encode())
    roles = {}
    for role in observed.ROLES:
        binding = bindings[role]
        if (
            type(binding) is not dict
            or binding.get(POLICY) != version
            or binding.get("role") != role
            or binding.get("probe_sha256") != probe
        ):
            raise ValueError("Unfrozen model residency or process-observation implementation")
        observed._scope({k: v for k, v in binding.items() if k != POLICY}, int(now))
        clock = _clock(clocks[role], binding, now)
        claims, rows = markers[role], observations[role]
        count = len(binding["gpu_ids"])
        if (
            type(claims) is not list
            or type(rows) is not list
            or len(claims) != count
            or len(rows) != count
            or any(
                type(item) is not dict or not observed._integer(item.get("pid"), 2, 2**31 - 1)
                for item in [*claims, *rows]
            )
        ):
            raise ValueError("Incomplete model process or physical device coverage")
        by_pid = {row["pid"]: row for row in rows}
        if len(by_pid) != count or set(by_pid) != {m["pid"] for m in claims}:
            raise ValueError("Duplicated or missing host process inventory")
        ranks = sorted(
            (_rank(m, by_pid[m["pid"]], binding, clock) for m in claims), key=lambda x: x["rank"]
        )
        if (
            [r["rank"] for r in ranks] != list(range(count))
            or [r["physical_gpu"] for r in ranks] != binding["gpu_ids"]
            or len({r["host_pid"] for r in ranks}) != count
            or any(len({r[k] for r in ranks}) != 1 for k in ("net_ns", "pid_ns"))
            or any(
                len({r[e][k] for r in ranks for e in ("rpc", "data")}) != 2 * count
                for k in ("port", "inode")
            )
        ):
            raise ValueError(
                "Model ranks do not uniquely cover the approved GPUs and native sockets"
            )
        report = {
            "schema": 2,
            "binding": {
                **binding,
                "control_ports": list(binding["control_ports"]),
                "gpu_ids": list(binding["gpu_ids"]),
            },
            "clock": clock,
            "ranks": ranks,
        }
        roles[role] = {
            **report,
            "data_ports": [r["data"]["port"] for r in ranks],
            "evidence_sha256": observed._digest_record(report),
        }
    left, right = (bindings[r] for r in observed.ROLES)
    if (
        any(
            left[k] == right[k]
            for k in ("node_identity", "boot_id", "container_id", "recipe_sha256")
        )
        or any(
            left[k] != right[k]
            for k in ("run_id", "native_sha256", "engine_sha256", "probe_sha256", POLICY)
        )
        or len(left["gpu_ids"]) != len(right["gpu_ids"])
    ):
        raise ValueError("Different model leases or duplicate nodes")
    return roles
