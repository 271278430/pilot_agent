"""Observe one isolated Docker container generation from the host's Linux procfs."""

import hashlib
import json
import os
import re
import select
import sys
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path


def _read(path):
    with path.open("rb") as stream:
        value = stream.read(65537)
    if not value or len(value) > 65536:
        raise ValueError("Invalid PD process observation")
    return value.decode("ascii").strip()


def validate_watch(watch):
    if (type(watch) is not dict or set(watch) != {"init_pid", "role_pids"}
            or type(watch["role_pids"]) is not list or not 1 <= len(watch["role_pids"]) <= 128
            or any(type(n) is not int or not 1 <= n <= 2**31 - 1 for n in [watch["init_pid"], *watch["role_pids"]])
            or len(set(watch["role_pids"])) != len(watch["role_pids"])):
        raise ValueError("Invalid PD role process enrollment")


def _inspect(proc, watch, netns):
    boot = _read(proc / "sys/kernel/random/boot_id")
    if not re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", boot):
        raise ValueError("Invalid Linux boot identity")
    container_ids, starts = set(), {}
    for pid in {watch["init_pid"], *watch["role_pids"]}:
        base = proc / str(pid)
        ns = (base / "ns/net").stat()
        if [ns.st_dev, ns.st_ino] != netns:
            raise ValueError("PD role process network namespace changed")
        groups = set()
        for line in _read(base / "cgroup").splitlines():
            path = line.split(":", 2)[-1]
            for match in re.finditer(r"(?:^|/)(?:docker-([a-f0-9]{64})\.scope|docker/([a-f0-9]{64}))(?=/|$)", path):
                groups.add(match[1] or match[2])
        if len(groups) != 1:
            raise ValueError("PD process cannot be attributed to a single Docker container")
        container_ids.update(groups)
        stat = _read(base / "stat")
        # comm in /proc/pid/stat may itself contain spaces and parentheses.
        rest = stat[stat.rfind(")") + 1:].split()
        if (not stat.startswith(str(pid) + " (") or len(rest) <= 19 or not rest[19].isdecimal()
                or int(rest[19]) < 1 or rest[0] in {"Z", "X"}):
            raise ValueError("PD process start time cannot be verified")
        starts[pid] = int(rest[19])
    ns_pids = re.findall(r"^NSpid:\s*([0-9\t ]+)$", _read(proc / str(watch["init_pid"]) / "status"), re.M)
    if len(ns_pids) != 1 or len(ns_pids[0].split()) < 2 or ns_pids[0].split()[-1] != "1" or len(container_ids) != 1:
        raise ValueError("PD container init identity could not be verified from host procfs")
    container_id = container_ids.pop()
    identity = [container_id, boot, [watch["init_pid"], starts[watch["init_pid"]]],
                [[pid, starts[pid]] for pid in sorted(watch["role_pids"])]]
    material = json.dumps(identity, separators=(",", ":")).encode("ascii")
    return {"container_id": container_id, "runtime_sha256": hashlib.sha256(material).hexdigest()}


@contextmanager
def runtime_watch(watch, netns):
    validate_watch(watch)
    if (not hasattr(os, "pidfd_open") or not isinstance(netns, list) or len(netns) != 2
            or any(type(v) is not int or v <= 0 for v in netns)):
        raise ValueError("Linux pidfd and the original network namespace are required")
    with ExitStack() as stack:
        live = select.poll()
        for pid in {watch["init_pid"], *watch["role_pids"]}:
            handle = os.pidfd_open(pid)
            stack.callback(os.close, handle)
            live.register(handle, select.POLLIN)
        def current():
            result = _inspect(Path("/proc"), watch, netns)
            if live.poll(0):
                raise ValueError("PD role process exited while its generation was being observed")
            return result
        yield current


def observe_runtime(watch, netns):
    with runtime_watch(watch, netns) as current:
        return current()


def _loopback_endpoints(port, ipv4=bytes((127, 0, 0, 1))):
    # Linux renders each 32-bit network address word in host byte order in /proc/net/tcp{,6}.
    def endpoint(raw):
        words = (raw[i:i+4] for i in range(0, len(raw), 4))
        return "".join(f"{int.from_bytes(word, sys.byteorder):08X}" for word in words) + f":{port:04X}"
    return {endpoint(ipv4), endpoint(bytes(10) + b"\xff\xff" + ipv4)}


def _accepted_inode(proc, server_addresses, client_addresses, *, pid="self"):
    """Return the inode of the exact accepted IPv4 connection inside our current netns."""
    inodes = []
    for name in ("tcp", "tcp6"):
        try:
            with (proc / str(pid) / "net" / name).open("rb") as table:
                raw = table.read(2 * 1024**2 + 1)
        except FileNotFoundError:
            if name == "tcp6":
                continue
            raise
        lines = raw.splitlines()
        if len(raw) > 2 * 1024**2 or not lines or b"local_address" not in lines[0] or b"inode" not in lines[0]:
            raise ValueError("Incomplete TCP observation for the PD router")
        for row in lines[1:]:
            fields = row.decode("ascii").split()
            if len(fields) < 10:
                raise ValueError("Invalid TCP observation for the PD router")
            if fields[1] in server_addresses and fields[2] in client_addresses and fields[3] == "01":
                inode = fields[9]
                if not inode.isdecimal():
                    raise ValueError("Invalid accepted TCP socket inode")
                if int(inode) > 0:
                    inodes.append(inode)
    if len(inodes) > 1:
        raise ValueError("Ambiguous PD router TCP connection")
    return inodes[0] if inodes else None


def _role_holds_socket(proc, role_pids, inode):
    target = f"socket:[{inode}]"
    count = 0
    for pid in role_pids:
        with os.scandir(proc / str(pid) / "fd") as entries:
            for fd in entries:
                count += 1
                if count > 65536:
                    raise ValueError("PD router file descriptor inspection exceeded its budget")
                try:
                    if os.readlink(fd.path) == target:
                        return True
                except FileNotFoundError:
                    continue  # A busy worker can close an unrelated descriptor while being observed.
    return False


def verify_router_connection(frozen, channel, expires_at):
    """Prove that a frozen router process accepted this connection before sending the prompt."""
    client, peer = channel.getsockname(), channel.getpeername()
    if (client[0] != "127.0.0.1" or peer != ("127.0.0.1", frozen["router_port"]) or client[1] == peer[1]):
        raise ValueError("PD probe is not connected to its original loopback port")
    proc = Path("/proc")
    server_addresses, client_addresses = _loopback_endpoints(peer[1]), _loopback_endpoints(client[1])
    deadline = time.monotonic() + min(3, expires_at - time.time())
    while time.monotonic() < deadline:
        inode = _accepted_inode(proc, server_addresses, client_addresses)
        if inode and _role_holds_socket(proc, frozen["router_watch"]["role_pids"], inode):
            if observe_runtime(frozen["router_watch"], frozen["router_netns"]) != frozen["router_identity"]:
                raise ValueError("PD router process changed while accepting the connection")
            if time.monotonic() < deadline and time.time() < expires_at:
                return
        time.sleep(max(0, min(0.025, deadline - time.monotonic())))
    raise ValueError("Frozen PD router did not accept this connection within the probe deadline")
