"""Match a reviewed SGLang CPU binding algorithm to the Linux CPU set available on a node."""

import inspect
import os
import re
from pathlib import Path


def cpu_ids(value):
    result = set()
    if not isinstance(value, str) or len(value) > 65536 or not value:
        raise ValueError("Unknown Linux CPU list")
    for part in value.strip().split(","):
        match = re.fullmatch(r"([0-9]{1,4})(?:-([0-9]{1,4}))?", part)
        if not match:
            raise ValueError("Invalid Linux CPU list")
        start, end = int(match[1]), int(match[2] or match[1])
        if not 0 <= start <= end < 8192:
            raise ValueError("Unsupported Linux CPU range")
        result.update(range(start, end + 1))
    return sorted(result)


def cpu_ranges(values):
    parts = []
    for number in sorted(set(values)):
        if parts and number == parts[-1][1] + 1:
            parts[-1][1] = number
        else:
            parts.append([number, number])
    return ",".join(str(a) if a == b else f"{a}-{b}" for a, b in parts)


def node_cpu_topology():
    base = Path("/sys/devices/system/cpu")
    online = cpu_ids((base / "online").read_text())
    allowed = sorted(os.sched_getaffinity(0))
    groups = set()
    online_set = set(online)
    for number in online:
        siblings = (
            set(cpu_ids((base / f"cpu{number}/topology/thread_siblings_list").read_text()))
            & online_set
        )
        if number not in siblings:
            raise ValueError("Physical core topology is inconsistent")
        groups.add(tuple(sorted(siblings)))
    if sum(map(len, groups)) != len(online) or not allowed or not set(allowed).issubset(online_set):
        raise ValueError("Incomplete Linux CPU topology")
    return {"physical_cores": len(groups), "logical_cores": len(online), "allowed": allowed}


def rank_cpu_plan(physical, logical, allowed, ranks, budget, effective=None):
    """Each role runs one local TP group. The image maps logical GPU IDs 0 through TP-1 to core blocks."""
    if (
        any(type(v) is not int for v in (physical, logical, ranks, budget))
        or not 1 <= physical <= logical <= 8192
        or not 1 <= ranks <= 8
        or not 1 <= budget <= 256
    ):
        raise ValueError("Unknown engine CPU topology or quota")

    def checked(values):
        if (
            not isinstance(values, (list, tuple, set))
            or not values
            or len(values) > 8192
            or any(type(cpu) is not int or not 0 <= cpu < 8192 for cpu in values)
        ):
            raise ValueError("Unknown effective CPU set")
        return set(values)

    possible = checked(allowed)
    current = None if effective is None else checked(effective)
    width = physical // ranks
    groups, selected, missing = [], [[] for _ in range(ranks)], []
    for rank in range(ranks):
        start = (rank * width) % physical
        block = set(range(start, start + width))
        if physical != logical:
            block.update(cpu + physical for cpu in range(start, start + width))
        groups.append(sorted(block & possible))
        if current is not None and not block.intersection(current):
            missing.append(rank)
    uncovered = [rank for rank, group in enumerate(groups) if not group]
    if not uncovered and budget >= ranks:
        # Fairly share the reviewed quota before assigning any rank a second or third core.
        assigned = 0
        for index in range(max(map(len, groups))):
            for rank, group in enumerate(groups):
                if index < len(group) and assigned < budget:
                    selected[rank].append(group[index])
                    assigned += 1
            if assigned == budget:
                break
    chosen = [cpu for group in selected for cpu in group]
    return {
        "profile": "sglang_physical_blocks",
        "physical_cores": physical,
        "logical_cores": logical,
        "tp_ranks": ranks,
        "cpu_budget": budget,
        "host_uncovered_ranks": uncovered,
        "effective_uncovered_ranks": missing if current is not None else None,
        "recommended_cpuset": cpu_ranges(chosen) or None,
        "per_rank_cpuset": [cpu_ranges(group) for group in selected],
    }


def engine_cpu_policy():
    """Runs inside the previously verified task container, resolving the engine source without importing SGLang."""
    import ast
    import hashlib
    import os
    import sys
    import sysconfig
    from pathlib import Path

    flag = os.environ.get("SGLANG_SET_CPU_AFFINITY")
    if flag is None:
        return {"state": "not_explicit"}
    if flag.strip().lower() in {"false", "0"}:
        return {"state": "disabled"}
    if flag.strip().lower() not in {"true", "1"}:
        return {"state": "unknown_setting"}
    # Python -m starts in the working directory, then considers PYTHONPATH and the installed library paths.
    roots = [
        Path.cwd(),
        *(Path(s) for s in os.environ.get("PYTHONPATH", "").split(":") if s),
        *(Path(s) for s in sys.path if s),
        Path(sysconfig.get_path("purelib")),
    ]
    source = None
    for root in dict.fromkeys(roots):
        if not root.is_absolute() or root.is_file():
            return {"state": "source_unverified"}
        if (root / "sglang.py").exists():
            return {"state": "source_unverified"}
        package = root / "sglang"
        if (package / "__init__.py").is_file():
            source = package / "srt/utils/common.py"
            break
    if source is None or not source.is_file() or source.resolve(strict=True) != source:
        return {"state": "source_unverified"}
    with source.open("rb") as stream:
        raw = stream.read(2**20 + 1)
    if len(raw) > 2**20:
        return {"state": "source_unverified"}
    names = [
        node
        for node in ast.parse(raw).body
        if isinstance(node, ast.FunctionDef) and node.name == "set_gpu_proc_affinity"
    ]
    if len(names) != 1:
        return {"state": "source_unverified"}
    fingerprint = hashlib.sha256(
        ast.dump(names[0], annotate_fields=True, include_attributes=False).encode()
    ).hexdigest()
    # Same measured function on Python versions with and without FunctionDef.type_params in the AST.
    if fingerprint not in {
        "4cf4cb6af673dedebf734ea77722d2655d82e087dd5f16d673b1189238ade469",
        "43bed9a217ea5d708c5c50651f0f86f66e24a629abf54d59bfa98141e52c3149",
    }:
        return {"state": "source_unverified"}
    # Run the image's own core count implementation, as used by the recognized binding function.
    try:
        import psutil
    except ImportError:
        # Isolated Python keeps the host's audit script ahead of runtime packages. The actual
        # engine may obtain psutil from a reviewed /env or /code overlay rather than site-packages.
        sys.path.extend(str(path) for path in roots if path.is_dir() and str(path) not in sys.path)
        try:
            import psutil
        except ImportError:
            return {"state": "recognized_counts_unavailable", "source_ast_sha256": fingerprint}

    return {
        "state": "recognized",
        "source_ast_sha256": fingerprint,
        "physical_cores": psutil.cpu_count(logical=False),
        "logical_cores": psutil.cpu_count(),
    }


def preview_cpu(service, server, node, identity):
    from .pd_owned_run import check_node

    program = "\n".join(
        [
            "import json,os,re,sys",
            "from pathlib import Path",
            inspect.getsource(check_node),
            inspect.getsource(cpu_ids),
            inspect.getsource(node_cpu_topology),
            "check_node(json.load(sys.stdin),require_boot=False)",
            "print(json.dumps(node_cpu_topology()))",
        ]
    )
    try:
        facts = service.assets.transport.exchange(
            server, ["python3", "-B", "-c", program], {"node_identity": identity}, timeout=25
        )
        plan = rank_cpu_plan(
            facts["physical_cores"],
            facts["logical_cores"],
            facts["allowed"],
            len(node.gpu_ids),
            node.limits.cpu_cores,
        )
        return {**plan, "state": "conditional_on_engine_profile"}
    except Exception as exc:
        return {"state": "topology_unavailable", "error_type": type(exc).__name__}
