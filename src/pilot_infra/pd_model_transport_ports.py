"""Read-only attribution of the two listeners created by a model rank's native TCP engine.

The controller supplies a fresh registration, container inspection and physical device
inventory from its authenticated node reader. An engine log alone never grants a port.
This module opens no network connections and changes no process or network settings.
"""

from __future__ import annotations

import hashlib
import ipaddress
import json
import os
import re
import sys
import threading
import time
from pathlib import Path

UPSTREAM_SHA256 = "1db764c5a874ab67f90e9ab73c3e1dd22f0d7139ad6ad7f8e8dddc335c69aa79"
INSTRUMENTED_SHA256 = "9468c073c6d5954609341f10d78eb0f5728e92cb9bff678019ad988fee685591"
ENGINE = Path("sglang/srt/distributed/device_communicators/mooncake_transfer_engine.py")
PROBE = "pd_model_transport_ports.py"
LOG_PREFIX = "PILOT_PD_PORT="
PROCESS_KEYS = ("pid", "start_ticks", "pid_ns", "net_ns")
SCOPE_KEYS = ("run_id", "role", "recipe_sha256", "engine_sha256", "probe_sha256", "native_sha256")
ROLES = {"prefill": "127.0.0.2", "decode": "127.0.0.3"}


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _integer(value, low, high=2**63-1):
    return type(value) is int and low <= value <= high


def _hex(value, size):
    return isinstance(value, str) and len(value) == size and re.fullmatch("[0-9a-f]+", value) is not None


def _read(path, limit):
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("Process observation exceeds its inspection limit")
    return data


def _reviewed_file(path, limit):
    if path.resolve(strict=True) != path or not path.is_file():
        raise ValueError("Model observation file does not match its frozen path")
    return _read(path, limit)


def _identity(path):
    # Field 2 is parenthesized and can contain spaces or closing parentheses.
    stat = _read(path / "stat", 8192).rsplit(b")", 1)[-1].split()
    status = _read(path / "status", 65536)
    match = re.search(rb"^NSpid:[ \t]+([0-9]+(?:[ \t]+[0-9]+)*)[ \t]*$", status, flags=re.M)
    if len(stat) <= 19 or not match:
        raise ValueError("Incomplete process identity")
    return {"pid": int(match[1].split()[-1]), "start_ticks": int(stat[19]),
            "pid_ns": (path / "ns/pid").stat().st_ino, "net_ns": (path / "ns/net").stat().st_ino}


def _socket_inodes(path):
    entries = list((path / "fd").iterdir())
    if len(entries) > 65536:
        raise ValueError("Process file inventory exceeds its inspection limit")
    owned = set()
    for entry in entries:
        try:
            target = os.readlink(entry)
        except FileNotFoundError:
            # Enumerating one's own descriptors produces a short-lived directory FD.
            continue
        match = re.fullmatch(r"socket:\[(\d+)\]", target)
        if match:
            owned.add(int(match[1]))
    return owned


def listen_snapshot(pid, proc_root="/proc"):
    """Return stable, process-owned TCP listeners; reject ambiguous namespace bindings."""
    if not _integer(pid, 1, 2**31-1):
        raise ValueError("Expected a concrete process id")
    path = Path(proc_root) / str(pid)
    process = _identity(path)
    owned = _socket_inodes(path)
    table = []
    for name, width in (("tcp", 8), ("tcp6", 32)):
        file = path / "net" / name
        try:
            lines = _read(file, 4 * 1024**2).decode("ascii").splitlines()
        except FileNotFoundError:
            if name == "tcp6" and (path / "net/tcp").is_file():
                continue  # IPv6 disabled in this kernel.
            raise
        if not lines or "local_address" not in lines[0] or "inode" not in lines[0]:
            raise ValueError("Unrecognized kernel TCP inventory")
        for line in lines[1:]:
            cols = line.split()
            if len(cols) < 10:
                raise ValueError("Incomplete kernel TCP inventory")
            if cols[3] != "0A":
                continue
            address, port = cols[1].split(":")
            if len(address) != width or len(port) != 4:
                raise ValueError("Unrecognized kernel listener address")
            packed = b"".join(int(address[i:i+8], 16).to_bytes(4, sys.byteorder) for i in range(0, width, 8))
            table.append((int(port, 16), str(ipaddress.ip_address(packed)), int(cols[9])))
    current = _socket_inodes(path)
    # Connections can change during inference. Only the ownership of listeners matters.
    if _identity(path) != process or any((ino in owned) != (ino in current) for _, _, ino in table):
        raise ValueError("Listener ownership changed during observation")
    listeners = [{"port": port, "address": addr, "inode": ino} for port, addr, ino in table if ino in owned]
    owned_ports = {value["port"] for value in listeners}
    # Multiple owned addresses, or another process listening on the same address/port
    # (SO_REUSEPORT), prevent unique attribution. Original peer proxies on a different
    # loopback address are legitimate and are never claimed by this process.
    for entry in listeners:
        address = ipaddress.ip_address(entry["address"])
        count = sum(port == entry["port"] and (candidate == str(address) or address.is_unspecified
                    or ipaddress.ip_address(candidate).is_unspecified) for port, candidate, _ in table)
        if count != 1:
            raise ValueError("Ambiguous namespace listener")
    if len(owned_ports) != len(listeners):
        raise ValueError("Multiple process listeners share a port")
    return {**process, "listeners": sorted(listeners, key=lambda item: item["port"])}


def _endpoint(endpoint, role):
    return (type(endpoint) is dict and set(endpoint) == {"port", "inode", "address"}
            and _integer(endpoint["port"], 1024, 65535) and _integer(endpoint["inode"], 1)
            and endpoint["address"] in (ROLES[role], "0.0.0.0", "::"))


def identify_listeners(before, after, rpc_port, role):
    """Classify only a unique RPC/data pair added by one reviewed native initialization."""
    if (role not in ROLES or not _integer(rpc_port, 1024, 65535)
            or any(before[k] != after[k] for k in PROCESS_KEYS)):
        raise ValueError("Model process or RPC port changed")
    items = {item["port"]: item for item in before["listeners"]}
    latest = {item["port"]: item for item in after["listeners"]}
    if (len(items) != len(before["listeners"]) or len(latest) != len(after["listeners"])
            or any(item != latest.get(port) for port, item in items.items())):
        raise ValueError("An existing listener disappeared or changed identity")
    new = set(latest) - set(items)
    if len(new) != 2 or rpc_port not in new or not all(_endpoint(latest[p], role) for p in new):
        raise ValueError("Native initialization did not add exactly its RPC and data listeners")
    data_port, = new - {rpc_port}
    if latest[rpc_port]["inode"] == latest[data_port]["inode"]:
        raise ValueError("RPC and data must have different socket identities")
    return {"rpc": latest[rpc_port], "data": latest[data_port]}


def instrument_engine_source(source, expected_sha256):
    """Wrap only the reviewed upstream initializer with best-effort read-only observation."""
    if type(source) is not str or expected_sha256 != UPSTREAM_SHA256 or _sha(source.encode()) != expected_sha256:
        raise ValueError("Unsupported model transfer engine source")
    first = "        ret_value = self.engine.initialize(\n"
    last = '            raise RuntimeError("Mooncake Transfer Engine initialization failed.")\n'
    if source.count(first) != 1 or source.count(last) != 1:
        raise ValueError("Unexpected model transfer engine initializer")
    start = """        try:
            from pd_model_transport_ports import listen_snapshot, emit_rank_marker
            _pilot_before = listen_snapshot(os.getpid())
        except Exception:
            _pilot_before = None
"""
    end = """        if _pilot_before is not None:
            try:
                emit_rank_marker(_pilot_before, self, __file__, protocol)
            except Exception as exc:
                logger.info("Pilot model port observation unavailable (%s)", type(exc).__name__)
"""
    candidate = source.replace(first, start + first).replace(last, last + end)
    compile(candidate, str(ENGINE), "exec")
    if _sha(candidate.encode()) != INSTRUMENTED_SHA256:
        raise ValueError("Instrumented engine differs from the reviewed source")
    return {"source": candidate, "original_sha256": expected_sha256, "source_sha256": INSTRUMENTED_SHA256}


def emit_rank_marker(before, engine, source_path, protocol):
    """Run in the real model process. A marker is a claim for the node owner to check."""
    after = listen_snapshot(os.getpid())
    from pd_container import ContainerRecipe  # type: ignore[import-not-found]
    from sglang.srt.distributed.parallel_state import get_tensor_model_parallel_rank

    code = Path("/code")
    recipe = ContainerRecipe(**json.loads(_reviewed_file(code / "config.json", 65536))["frozen"])
    source_digest = _sha(_reviewed_file(code / ENGINE, 1024**2))
    probe_digest = _sha(_reviewed_file(code / PROBE, 65536))
    if (Path(source_path) != code / ENGINE or Path(__file__) != code / PROBE
            or recipe.sha256 != os.environ.get("PILOT_FROZEN_SHA256") or recipe.role not in ROLES
            or source_digest != recipe.model_port_source_sha256 or probe_digest != recipe.model_port_probe_sha256
            or recipe.baseline_role or recipe.state_batch_worker_sha256
            or not _hex(recipe.transfer_native_sha256, 64) or time.time() >= recipe.deadline or protocol != "tcp"
            or engine.hostname != ROLES[recipe.role] or os.environ.get("MC_FORCE_TCP") != "1"):
        raise ValueError("Unreviewed model port observation scope")
    rank = get_tensor_model_parallel_rank()
    if not _integer(rank, 0, recipe.tp_size-1) or not _integer(engine.gpu_id, 0, 127):
        raise ValueError("Unverified tensor parallel rank")
    ends = identify_listeners(before, after, engine.engine.get_rpc_port(), recipe.role)
    marker = {"run_id": recipe.run_id, "role": recipe.role, "recipe_sha256": recipe.sha256,
              "engine_sha256": source_digest, "probe_sha256": probe_digest, "native_sha256": recipe.transfer_native_sha256,
              "rank": rank, "local_gpu": engine.gpu_id, "tid": threading.get_native_id(), "at": int(time.time()),
              **{k: after[k] for k in PROCESS_KEYS}, **ends}
    # Single bounded write prevents two ranks' JSON from interleaving in a shared log.
    os.write(1, (LOG_PREFIX + json.dumps(marker, separators=(",", ":")) + "\n").encode("ascii"))


def native_data_log(lines, marker):
    """Match the native TcpTransport's own claimed data port to the initializing thread."""
    native_line = re.compile(r"^I(?:\d{4}|\d{8})\s+\d{2}:\d{2}:\d{2}\.\d{3,9}\s+"
                             r"(\d+)\s+(?:[^\s\]]+/)?tcp_transport\.cpp:\d+\]\s+"
                             r"TcpTransport: listen on port (\d+)\s*$")
    found = []
    for line in lines:
        match = native_line.fullmatch(line)
        if match and int(match[1]) == marker["tid"]:
            found.append(int(match[2]))
    if found != [marker["data"]["port"]]:
        raise ValueError("Missing or ambiguous matching native TCP data-listener log")
    return found[0]


def observe_rank(host_pid, container_init_pid, native_identities, container_pids, *, proc_root="/proc"):
    """Independently read one host PID in the inspected container and its two mapped ELF files."""
    if not _integer(host_pid, 2, 2**31-1) or not _integer(container_init_pid, 2, 2**31-1):
        raise ValueError("Invalid registered container or rank process")
    root = Path(proc_root)
    path = root / str(host_pid)
    parent = _identity(root / str(container_init_pid))
    snapshot = listen_snapshot(host_pid, proc_root)
    nspid = re.search(rb"^NSpid:[ \t]+(\d+)[ \t]+(?:\d+[ \t]+)*(\d+)[ \t]*$",
                      _read(path / "status", 65536), re.M)
    if (not nspid or int(nspid[1]) != host_pid or int(nspid[2]) != snapshot["pid"]
            or parent["pid"] != 1 or any(snapshot[k] != parent[k] for k in ("net_ns", "pid_ns"))):
        raise ValueError("Rank PID is outside the reviewed container")
    if (type(native_identities) is not dict or len(native_identities) != 2 or "libasio.so" not in native_identities
            or sum(re.fullmatch(r"engine\.cpython-310-[\w-]+\.so", n) is not None for n in native_identities) != 1):
        raise ValueError("Expected the two owner-verified native transfer ELF identities")
    mapped = set()
    for line in _read(path / "maps", 8 * 1024**2).decode("utf-8", errors="replace").splitlines():
        fields = line.split(maxsplit=5)
        if len(fields) != 6 or "x" not in fields[1]:
            continue
        library = fields[5].removesuffix(" (deleted)")
        name = library.rsplit("/", 1)[-1]
        if (name not in native_identities and not ("/mooncake/" in library
                and re.match(r"(?:engine(?:\.cpython-[\w-]+)?|libasio)\.so\b", name))):
            continue
        major, minor = (int(x, 16) for x in fields[3].split(":"))
        if library != fields[5] or native_identities.get(name) != (os.makedev(major, minor), int(fields[4])):
            raise ValueError("The model process maps an unreviewed native transfer library")
        mapped.add(name)
    if (type(container_pids) not in (tuple, list) or not 1 <= len(container_pids) <= 2048
            or any(not _integer(p, 1, 2**31-1) for p in container_pids) or len(set(container_pids)) != len(container_pids)
            or host_pid not in container_pids or container_init_pid not in container_pids):
        raise ValueError("Missing registered container process inventory")
    claimed = {entry["inode"] for entry in snapshot["listeners"]}
    shared = set()
    for other_pid in container_pids:
        if other_pid == host_pid:
            continue
        other = root / str(other_pid)
        try:
            other_id = _identity(other)
            if other_id["pid_ns"] != parent["pid_ns"]:
                raise ValueError("Container process inventory changed")
            shared.update(_socket_inodes(other) & claimed)
        except (FileNotFoundError, ProcessLookupError):
            if other.exists():
                raise
    final = _identity(path)
    if mapped != set(native_identities) or any(final[k] != snapshot[k] for k in PROCESS_KEYS):
        raise ValueError("Model rank identity or reviewed native mappings are incomplete")
    return {**snapshot, "listeners": [entry for entry in snapshot["listeners"] if entry["inode"] not in shared],
            "host_pid": host_pid, "container_init_pid": container_init_pid}


def _scope(binding, now):
    fields = {*SCOPE_KEYS, "container_id", "node_identity", "image_id", "boot_id", "started_at",
              "server_revision", "policy_revision", "issued_at", "deadline", "container_init_pid", "gpu_ids", "control_ports"}
    if (type(binding) is not dict or set(binding) != fields or not _integer(now, 1) or not _hex(binding.get("run_id"), 32)
            or binding.get("role") not in ROLES or any(not _hex(binding.get(key), 64) for key in SCOPE_KEYS[2:])
            or not _hex(binding.get("container_id"), 64) or not _hex(binding.get("node_identity"), 64)
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", str(binding.get("image_id")))
            or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", str(binding.get("boot_id")))
            or not isinstance(binding.get("started_at"), str) or not re.fullmatch(
                r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?Z", binding["started_at"])
            or any(not _integer(binding.get(key), 1) for key in ("policy_revision", "server_revision", "issued_at", "deadline"))
            or not binding["issued_at"] <= now < binding["deadline"]
            or not _integer(binding.get("container_init_pid"), 2, 2**31-1)):
        raise ValueError("Unverified or expired registered model container")
    devices = binding.get("gpu_ids")
    if (type(devices) is not list or not 1 <= len(devices) <= 8 or any(not _integer(x, 0, 127) for x in devices)
            or len(set(devices)) != len(devices)):
        raise ValueError("Invalid reviewed tensor-parallel devices")
    ports = binding.get("control_ports")
    if (type(ports) is not list or not 1 <= len(ports) <= 32 or any(not _integer(x, 1024, 65535) for x in ports)):
        raise ValueError("Missing reserved service ports")


def attest_rank(marker, observation, binding, *, now=None):
    """Intersect an engine marker with a fresh owner's observation from the registered node.

    The independent owner supplies the Docker/registration binding, observe_rank result,
    deployed file digests, physical GPU inventory and the raw native startup line(s).
    Re-reading a model's own JSON cannot substitute for an owner observation.
    """
    now = int(time.time()) if now is None else now
    _scope(binding, now)
    if type(marker) is not dict or type(observation) is not dict or observation.get("binding") != binding:
        raise ValueError("Owner observation belongs to a different run or container")
    rank = marker.get("rank")
    if (any(marker.get(k) != binding[k] for k in SCOPE_KEYS)
            or not _integer(rank, 0, len(binding["gpu_ids"])-1)
            or not _integer(marker.get("local_gpu"), 0, len(binding["gpu_ids"])-1)
            or not _integer(marker.get("tid"), 1, 2**31-1)
            or not _integer(marker.get("at"), binding["issued_at"], now)
            or not _integer(observation.get("at"), max(marker["at"], now-60), now)
            or observation.get("physical_gpu_ids") != [binding["gpu_ids"][rank]]
            or binding["gpu_ids"][marker["local_gpu"]] != binding["gpu_ids"][rank]
            or not _integer(observation["physical_gpu_ids"][0], 0, 127)
            or any(not _integer(marker.get(k), 1) or not _integer(observation.get(k), 1)
                   or marker[k] != observation[k] for k in PROCESS_KEYS)
            or not _integer(observation.get("host_pid"), 2, 2**31-1)
            or observation.get("container_init_pid") != binding["container_init_pid"]
            or observation["host_pid"] == binding["container_init_pid"] or marker["pid"] == 1):
        raise ValueError("Model rank, process, physical device or observation time differs")
    rpc, data = marker.get("rpc"), marker.get("data")
    if (not all(_endpoint(entry, binding["role"]) for entry in (rpc, data))
            or rpc["inode"] == data["inode"] or rpc["port"] == data["port"]
            or {rpc["port"], data["port"]} & {32002, *binding["control_ports"]}):
        raise ValueError("Unusable or reserved model listener")
    listeners = observation.get("listeners")
    if (type(listeners) is not list or not 2 <= len(listeners) <= 4096 or any(type(entry) is not dict for entry in listeners)
            or any([item for item in listeners if item.get("port") == end["port"] or item.get("inode") == end["inode"]]
                   != [end] for end in (rpc, data))):
        raise ValueError("Independent kernel socket inventory disagrees with model marker")
    lines = observation.get("native_lines")
    if type(lines) is not list or not 1 <= len(lines) <= 1024 or any(type(s) is not str or len(s)>4096 for s in lines):
        raise ValueError("Unverified native data listener")
    native_data_log(lines, marker)
    return {"rank": rank, "host_pid": observation["host_pid"], "physical_gpu": binding["gpu_ids"][rank],
            **{k: marker[k] for k in PROCESS_KEYS}, "tid": marker["tid"], "rpc": dict(rpc), "data": dict(data),
            "initialized_at": marker["at"], "observed_at": observation["at"]}


def verify_role_ports(markers, observations, binding, *, now=None):
    """Validate complete rank coverage and create a reproducible, reviewable evidence digest."""
    now = int(time.time()) if now is None else now
    _scope(binding, now)
    count = len(binding["gpu_ids"])
    if (type(markers) is not list or type(observations) is not list or len(markers) != count or len(observations) != count
            or any(type(m) is not dict or not _integer(m.get("pid"), 2, 2**31-1) for m in [*markers, *observations])):
        raise ValueError("Incomplete model rank inventory")
    by_pid = {row["pid"]: row for row in observations}
    if set(by_pid) != {row["pid"] for row in markers} or len(by_pid) != count:
        raise ValueError("Duplicated or missing model process")
    ranks = sorted((attest_rank(m, by_pid[m["pid"]], binding, now=now) for m in markers), key=lambda row: row["rank"])
    if ([r["rank"] for r in ranks] != list(range(count)) or len({r["host_pid"] for r in ranks}) != count
            or any(len({r[key] for r in ranks}) != 1 for key in ("pid_ns", "net_ns"))
            or any(len({r[end][k] for r in ranks for end in ("rpc", "data")}) != 2*count for k in ("port", "inode"))):
        raise ValueError("The model role does not uniquely own every rank and endpoint")
    public_binding = {**binding, "gpu_ids": list(binding["gpu_ids"]), "control_ports": list(binding["control_ports"])}
    report = {"schema": 1, "binding": public_binding, "ranks": ranks}
    digest = _digest_record(report)
    return {**report, "evidence_sha256": digest, "data_ports": [row["data"]["port"] for row in ranks]}


def verify_model_port_pair(markers, observations, bindings, *, now=None):
    """Both roles must independently pass before a consumer selects the modeled data class."""
    now = int(time.time()) if now is None else now
    if any(type(v) is not dict or set(v) != set(ROLES) for v in (markers, observations, bindings)):
        raise ValueError("Missing a registered PD model role")
    roles = {r: verify_role_ports(markers[r], observations[r], bindings[r], now=now) for r in ROLES}
    left, right = (roles[r]["binding"] for r in ROLES)
    if (any(b["role"] != r for r, b in bindings.items())
            or any(left[k] != right[k] for k in ("run_id", "native_sha256", "engine_sha256", "probe_sha256"))
            or len(left["gpu_ids"]) != len(right["gpu_ids"])
            or any(left[k] == right[k] for k in ("container_id", "boot_id", "node_identity", "recipe_sha256"))):
        raise ValueError("Invalid cross-node model port pair")
    return roles


def _digest_record(value):
    return _sha(json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False).encode())


def make_model_window_reviews(markers, observations, bindings, *, now=None):
    """Create both authenticated owner review frames only after a complete, current pair check."""
    roles = verify_model_port_pair(markers, observations, bindings, now=now)
    pair_sha256 = _digest_record({r: roles[r]["evidence_sha256"] for r in ROLES})
    return {r: {"type": "model_window_endpoints", "run_id": bindings[r]["run_id"],
                "recipe_sha256": bindings[r]["recipe_sha256"], "pair_sha256": pair_sha256, "roles": roles}
            for r in ROLES}


def read_model_window_review(frame, *, own_role, run_id, role_recipes, native_sha256, engine_sha256, probe_sha256,
                             tp_size, control_ports, now=None):
    """Parse a review received on an authenticated owner channel; it cannot authorize a new endpoint."""
    now = int(time.time()) if now is None else now
    if (own_role not in ROLES or type(frame) is not dict or set(frame) != {"type", "run_id", "recipe_sha256", "pair_sha256", "roles"}
            or frame["type"] != "model_window_endpoints" or frame["run_id"] != run_id
            or type(role_recipes) is not dict or set(role_recipes) != set(ROLES) or frame["recipe_sha256"] != role_recipes[own_role]
            or type(frame["roles"]) is not dict or set(frame["roles"]) != set(ROLES) or not _integer(tp_size, 1, 8)):
        raise ValueError("Unexpected model data window review")
    for role, report in frame["roles"].items():
        if type(report) is not dict or set(report) != {"schema", "binding", "ranks", "data_ports", "evidence_sha256"} or report["schema"] != 1:
            raise ValueError("Unexpected owner model port evidence")
        binding = report["binding"]
        _scope(binding, now)
        scope = (run_id, role, role_recipes[role], engine_sha256, probe_sha256, native_sha256)
        if (tuple(binding[k] for k in SCOPE_KEYS) != scope or len(binding["gpu_ids"]) != tp_size
                or set(control_ports) - set(binding["control_ports"])):
            raise ValueError("Owner port review is outside the frozen role")
        ranks = report["ranks"]
        if type(ranks) is not list or len(ranks) != tp_size:
            raise ValueError("Incomplete model rank review")
        for i, rank in enumerate(ranks):
            if (type(rank) is not dict or rank.get("rank") != i or rank.get("physical_gpu") != binding["gpu_ids"][i]
                    or any(not _integer(rank.get(k), 1) for k in PROCESS_KEYS)
                    or not _integer(rank.get("observed_at"), max(binding["issued_at"], now-60), now)
                    or any(not _endpoint(rank.get(k), role) for k in ("data", "rpc"))):
                raise ValueError("Invalid or stale reviewed model rank")
        ports = [rank[k]["port"] for rank in ranks for k in ("rpc", "data")]
        if (len(set(ports)) != 2*tp_size or set(ports) & {32002, *binding["control_ports"], *control_ports}
                or report["data_ports"] != [rank["data"]["port"] for rank in ranks]
                or report["evidence_sha256"] != _digest_record({k: report[k] for k in ("schema", "binding", "ranks")})):
            raise ValueError("Model endpoint inventory differs from the owner's digest")
    left, right = (frame["roles"][r]["binding"] for r in ROLES)
    if (any(left[k] == right[k] for k in ("container_id", "boot_id", "node_identity", "recipe_sha256"))
            or frame["pair_sha256"] != _digest_record({r: frame["roles"][r]["evidence_sha256"] for r in ROLES})):
        raise ValueError("Model port pair digest or registered nodes differ")
    return frame["roles"]


def revalidate_listener(rank, role, *, proc_root="/proc"):
    """Re-read this role's current process and both inodes at use time. Fail closed on a restart."""
    try:
        current = listen_snapshot(rank["pid"], proc_root)
        return (all(current[k] == rank[k] for k in PROCESS_KEYS)
                and all(_endpoint(rank[k], role) and rank[k] in current["listeners"] for k in ("rpc", "data")))
    except (OSError, ValueError, TypeError, KeyError, IndexError):
        return False


def owns_model_connection(rank, role, local, peer, *, proc_root="/proc"):
    """Match a live connected IPv4 tuple to its actual rank file descriptor on this role.

    The existing site proxy uses AF_INET loopback only. Its accepted socket is the
    reverse of the originating model's socket. An unmatched client stays on base credit.
    """
    try:
        if not revalidate_listener(rank, role, proc_root=proc_root):
            return False
        if (any(len(addr) != 2 or not ipaddress.IPv4Address(addr[0]).is_loopback
                or not _integer(addr[1], 1, 65535) for addr in (local, peer))):
            return False
        path = Path(proc_root) / str(rank["pid"])
        def key(addr):
            encoded = int.from_bytes(ipaddress.IPv4Address(addr[0]).packed, sys.byteorder)
            return f"{encoded:08X}:{addr[1]:04X}"
        src, dst = key(local), key(peer)
        found = []
        for line in _read(path / "net/tcp", 4*1024**2).decode("ascii").splitlines()[1:]:
            cols = line.split()
            if len(cols) >= 10 and cols[3] == "01" and (cols[1], cols[2]) == (src, dst):
                found.append(int(cols[9]))
        # A dual-stack native TCP listener can own IPv4-mapped connected sockets.
        table6 = path / "net/tcp6"
        if table6.is_file():
            prefix = "".join(f"{int.from_bytes(group, sys.byteorder):08X}" for group in
                             (b"\x00"*4, b"\x00"*4, b"\x00\x00\xff\xff"))
            for line in _read(table6, 4*1024**2).decode("ascii").splitlines()[1:]:
                cols = line.split()
                if len(cols) >= 10 and cols[3] == "01" and (cols[1], cols[2]) == (prefix+src, prefix+dst):
                    found.append(int(cols[9]))
        current = _identity(path)
        return (len(found) == 1 and found[0] > 0 and found[0] in _socket_inodes(path)
                and all(current[k] == rank[k] for k in PROCESS_KEYS))
    except (OSError, ValueError, TypeError, KeyError, IndexError):
        return False
