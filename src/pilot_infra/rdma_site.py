import hashlib
import ipaddress
import json
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from functools import cache

from .node_source import node_source
from .pd_site_check import ssh_route_status
from .rdma_topology import PCI, port_gids
from .rdma_topology import validate_pins as validate_pins
from .resource_transport import ConnectionFailure
from .store import digest


def namespace_capture(request):
    import json
    import os
    import re
    import stat
    import subprocess
    from itertools import islice
    from pathlib import Path

    def query(*args):
        process = subprocess.run(list(args), capture_output=True, timeout=3, check=True)
        if len(process.stdout) > 131072:
            raise ValueError("Oversized network inventory")
        return json.loads(process.stdout)

    def entries(path, limit):
        result = list(islice(path.iterdir(), limit + 1))
        if len(result) > limit:
            raise ValueError("Oversized RDMA inventory")
        return result

    def text(path):
        with path.open("rb") as file:
            data = file.read(257)
        if len(data) > 256:
            raise ValueError("Oversized sysfs value")
        return data.decode("ascii").strip()

    sys_class = Path("/sys/class")
    hcas = {}
    verbs = entries(sys_class / "infiniband_verbs", 128)
    for name, selected in request["pins"]["hcas"].items():
        device = sys_class / "infiniband" / name
        pci = (device / "device").resolve(strict=True)
        physical = (pci / "physfn").resolve(strict=True) if (pci / "physfn").is_symlink() else None
        siblings = []
        if physical:
            for link in entries(physical, 2048):
                if re.fullmatch(r"virtfn[0-9]+", link.name) and link.is_symlink() and link.resolve() == pci:
                    siblings.append(int(link.name[6:]))
        endpoints = []
        for entry in verbs:
            if re.fullmatch(r"uverbs[0-9]+", entry.name) and text(entry / "ibdev") == name:
                node = (Path("/dev/infiniband") / entry.name).lstat()
                endpoints.append({"name": entry.name, "sysfs": text(entry / "dev"),
                    "character_device": f"{os.major(node.st_rdev)}:{os.minor(node.st_rdev)}" if stat.S_ISCHR(node.st_mode) else None})
        port = device / "ports" / str(selected["port"])
        hcas[name] = {"pci": pci.name, "physical_function": physical.name if physical else None, "vf_indices": siblings,
                      "verbs": endpoints, "port": selected["port"], "state": text(port / "state"), "gids": port_gids(port)}
    namespace = Path("/proc/self/ns/net").stat()
    interfaces = []
    bound_routes = {}
    selected_pci = {row["pci"] for row in hcas.values()}
    for entry in query("ip", "-j", "-4", "address", "show"):
        name = entry["ifname"]
        if name == "lo" or not re.fullmatch(r"[A-Za-z0-9_.-]{1,15}", name):
            continue
        device = sys_class / "net" / name / "device"
        pci = device.resolve().name if device.is_symlink() else None
        interfaces.append({"name": name, "pci": pci,
                           "addresses": [a["local"] for a in entry["addr_info"] if a.get("family") == "inet"]})
        if len(hcas) > 1 and pci in selected_pci:
            try:
                bound_routes[name] = query("ip", "-j", "-4", "route", "get", request["peer"], "oif", name)
            except subprocess.CalledProcessError:
                bound_routes[name] = []
    return {"netns": [namespace.st_dev, namespace.st_ino], "system": query("rdma", "-j", "system", "show"),
            "links": query("rdma", "-j", "link", "show"), "hcas": hcas, "interfaces": interfaces,
            "route": query("ip", "-j", "-4", "route", "get", request["peer"]), "bound_routes": bound_routes}


def collect(request, inner):
    import hashlib
    import json
    import stat
    import subprocess
    import sys
    from pathlib import Path

    parent = Path("/run/netns")
    handle = parent / request["pins"]["name"]
    for path in (parent, handle):
        row = path.lstat()
        if row.st_uid != 0 or row.st_mode & 0o022 or stat.S_ISLNK(row.st_mode):
            raise ValueError("Untrusted network namespace handle")
    before = handle.stat()
    current = Path("/proc/self/ns/net").stat()
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    expected = [request["pins"]["device"], request["pins"]["inode"]]
    if boot != request["pins"]["boot_id"] or [before.st_dev, before.st_ino] != expected or [current.st_dev, current.st_ino] == expected:
        raise ValueError("RDMA namespace generation changed")
    raw = subprocess.run(["ip", "netns", "exec", handle.name, sys.executable, "-I", "-B", "-c", inner],
                         input=json.dumps(request).encode(), capture_output=True, check=True, timeout=18).stdout
    after = handle.stat()
    if len(raw) > 131072 or [after.st_dev, after.st_ino] != expected:
        raise ValueError("RDMA namespace changed or exceeded observation limit")
    machine_id = Path("/etc/machine-id").read_text().strip()
    try:
        hardware = Path("/sys/class/dmi/id/product_uuid").read_text().strip().lower()
    except OSError:
        hardware = ""
    if set(hardware.replace("-", "")) <= {"0", "f"}:
        hardware = ""
    return {"scope": request["scope"], "node_identity": hashlib.sha256((machine_id + "\0" + hardware).encode()).hexdigest(),
            "boot_id": boot, "host_netns": [current.st_dev, current.st_ino], "namespace": json.loads(raw)}


def check_capture(raw, pins, local, peer, *, vf_routes=None):
    result = dict.fromkeys(("namespace_identity", "exclusive_vf", "verbs_devices", "peer_route"), False)
    try:
        ns = raw["namespace"]
        expected = [pins["device"], pins["inode"]]
        result["namespace_identity"] = (raw["boot_id"] == pins["boot_id"] and ns["netns"] == expected and
            isinstance(raw["host_netns"], list) and len(raw["host_netns"]) == 2 and
            all(type(n) is int and n > 0 for n in raw["host_netns"]) and raw["host_netns"] != expected)
        if not result["namespace_identity"]:
            return result
        system = ns["system"]
        system = system[0] if isinstance(system, list) and len(system) == 1 else system
        hcas = ns["hcas"]
        if not isinstance(system, dict) or set(hcas) != set(pins["hcas"]):
            return result
        links = ns["links"]
        ports = {(p["ifname"], p["port"]): p for p in links}
        if len(links) != len(ports) or set(ports) != {(name, p["port"]) for name, p in pins["hcas"].items()}:
            return result
        selected = {}
        endpoints = set()
        result["exclusive_vf"] = system.get("netns") == "exclusive"
        result["verbs_devices"] = True
        for name, pin in pins["hcas"].items():
            actual, link = hcas[name], ports[name, pin["port"]]
            vf = actual["vf_indices"]
            result["exclusive_vf"] &= (actual["pci"] == pin["pci"] and actual["port"] == pin["port"] and
                re.fullmatch(PCI, str(actual["physical_function"])) is not None and actual["physical_function"] != actual["pci"] and
                len(vf) == 1 and type(vf[0]) is int and vf[0] >= 0 and link["state"] == "ACTIVE" and actual["state"] == "4: ACTIVE")
            verbs = actual["verbs"]
            if len(verbs) == 1 and re.fullmatch(r"uverbs[0-9]+", str(verbs[0]["name"])) and re.fullmatch(r"[0-9]+:[0-9]+", str(verbs[0]["sysfs"])) and verbs[0]["sysfs"] == verbs[0]["character_device"]:
                endpoints.add((verbs[0]["name"], verbs[0]["sysfs"]))
            else:
                result["verbs_devices"] = False
            if link["netdev"] in selected:
                return result
            selected[link["netdev"]] = actual
        result["verbs_devices"] &= len({v[0] for v in endpoints}) == len(hcas) == len({v[1] for v in endpoints})
        interfaces = {i["name"]: i for i in ns["interfaces"]}
        route, = ns["route"]

        def routed(row, dev, source):
            return (type(source) is str and dev in selected and dev in interfaces and row.get("dev") == dev and row.get("dst") == peer
                    and interfaces[dev]["pci"] == selected[dev]["pci"] and source in interfaces[dev]["addresses"]
                    and row.get("prefsrc", row.get("src")) == source and row.get("type", "unicast") == "unicast"
                    and not any(row.get(k) for k in ("gateway", "via", "encap", "multipath"))
                    and any(g["type"] == "RoCE v2" and g["netdev"] == dev and str(ipaddress.IPv6Address(g["gid"]).ipv4_mapped) == source
                            for g in selected[dev]["gids"] or []))

        checked = []
        for hca, pin in sorted(pins["hcas"].items()):
            dev = ports[hca, pin["port"]]["netdev"]
            bound = ns.get("bound_routes", {}).get(dev)
            if bound is None and dev == route["dev"]:
                bound = [route]
            status = "unobserved"
            if bound:
                status = "mismatch"
                if len(bound) == 1:
                    source = bound[0].get("prefsrc", bound[0].get("src"))
                    if (hcas[hca]["pci"] == pin["pci"] and routed(bound[0], dev, source)
                            and (dev != route["dev"] or routed(route, dev, local))):
                        status = "verified"
            checked.append({"hca": hca, "port": pin["port"], "status": status})
        if vf_routes is not None:
            vf_routes.extend(checked)
        result["peer_route"] = routed(route, route["dev"], local) and all(r["status"] == "verified" for r in checked)
    except (AttributeError, IndexError, KeyError, TypeError, ValueError):
        return dict.fromkeys(result, False)
    return result


@cache
def capture_source():
    inner = "\n".join(node_source(fn) for fn in (port_gids, namespace_capture))
    inner += "\nimport json,sys\nprint(json.dumps(namespace_capture(json.load(sys.stdin))))"
    compile(inner, "<pilot:RDMA-namespace>", "exec")
    program = node_source(collect) + "\nimport json,sys\nprint(json.dumps(collect(json.load(sys.stdin)," + repr(inner) + ")))"
    compile(program, "<pilot:RDMA-site>", "exec")
    return program


def node_report(row):
    return {k: row[k] for k in ("role", "server_id", "status", "checks")}


def review_site(service, task, plan, check):
    from .pd_site_adapter import _site_nodes

    if plan.pd_transport != "rdma":
        raise ValueError("RDMA site checks require a saved RDMA plan")
    tid, plan_digest = task["id"], task["plan_digest"]
    nodes = plan.nodes
    peers = {n.server_id: next(o.address for o in nodes if o.server_id != n.server_id) for n in nodes}
    with service.store.db() as db:
        db.execute("CREATE TABLE IF NOT EXISTS pd_rdma_observations(task_id TEXT PRIMARY KEY, observed REAL, sha256 TEXT, data TEXT)")

    def registration(node):
        pin = _site_nodes(service.root, rdma=True).get(node.server_id)
        if pin is None:
            return None, None, None
        server = service.registry.get(node.server_id)
        identity = server.get("last_node_check") or {}
        expected = identity.get("node_identity") if identity.get("server_revision") == server["revision"] else None
        return server, pin, expected

    def matches_registration(node, scope, pins, node_identity):
        try:
            server, current_pins, expected = registration(node)
            return bool(server and server["enabled"] and ssh_route_status(server["connection"]) == "pinned"
                        and server["revision"] == scope["revision"] and server["policy_revision"] == scope["policy_revision"]
                        and expected == node_identity and current_pins == pins)
        except (OSError, ValueError, KeyError, TypeError):
            return False

    def observation(node):
        row = {"role": node.role, "server_id": node.server_id, "status": "unavailable", "checks": {}}
        try:
            server, pins, expected = registration(node)
            if not pins:
                return {**row, "status": "not_registered"}
            if not server["enabled"] or ssh_route_status(server["connection"]) != "pinned":
                return {**row, "status": "untrusted_route"}
            devices = node.rdma_devices or [node.rdma_device]
            if (set(devices) != set(pins["hcas"]) or not re.fullmatch(r"[a-f0-9]{64}", str(expected))):
                return {**row, "status": "registration_changed"}
            scope = {"nonce": uuid.uuid4().hex, "plan_digest": plan_digest, "task_id": tid, "role": node.role,
                     "server_id": node.server_id, "registration_digest": digest(pins), "revision": server["revision"],
                     "policy_revision": server["policy_revision"]}
            source = capture_source()
            scope["source_sha256"] = hashlib.sha256(source.encode()).hexdigest()
            raw = service.assets.transport.observe_files(server, ["python3", "-I", "-B", "-c", source],
                    {"scope": scope, "pins": pins, "peer": peers[node.server_id]}, 26)
            if raw.get("node_identity") != expected or not matches_registration(node, scope, pins, expected):
                return {**row, "status": "registration_changed"}
            if raw.get("scope") != scope or len(json.dumps(raw, allow_nan=False)) > 150000:
                return {**row, "status": "evidence_incomplete"}
            return {**row, "pins": pins, "raw": raw, "scope": scope, "status": "captured"}
        except (OSError, ValueError, RuntimeError, TypeError, KeyError, AttributeError, RecursionError, ConnectionFailure):
            return row

    def summary(record):
        rows = []
        for node, saved in zip(nodes, record["nodes"], strict=True):
            if saved.get("server_id") != node.server_id or saved.get("role") != node.role:
                raise ValueError("RDMA site evidence belongs to a different plan")
            row = node_report(saved)
            if row["status"] == "captured":
                raw, pins, scope = saved["raw"], saved["pins"], saved["scope"]
                if (scope["task_id"] != tid or scope["plan_digest"] != plan_digest or scope["role"] != node.role
                        or scope["server_id"] != node.server_id or scope["registration_digest"] != digest(pins)
                        or raw["scope"] != scope or set(pins["hcas"]) != set(node.rdma_devices or [node.rdma_device])):
                    row.update(status="evidence_incomplete", checks={})
                elif not matches_registration(node, scope, pins, raw["node_identity"]):
                    row.update(status="registration_changed", checks={})
                else:
                    routes = []
                    verify = check_capture(raw, pins, node.address, peers[node.server_id], vf_routes=routes)
                    row.update(checks=verify, status="verified" if all(verify.values()) else "evidence_incomplete")
                    if routes:
                        row["vf_routes"] = routes
            rows.append(row)
        if len({s["raw"]["node_identity"] for s in record["nodes"] if "raw" in s}) == 1 and all("raw" in s for s in record["nodes"]):
            for row in rows:
                row.update(status="registration_changed", checks={})
                row.pop("vf_routes", None)
        return rows

    if check == "rdma_record":
        with service.store.db() as db:
            saved = db.execute("SELECT data,sha256 FROM pd_rdma_observations WHERE task_id=?", (tid,)).fetchone()
        if saved is None:
            record = {"nodes": [{"role": n.role, "server_id": n.server_id, "checks": {}, "status": "no_record"} for n in nodes]}
        else:
            record = json.loads(saved[0])
            if digest(record) != saved[1] or record["task_id"] != tid or record["plan_digest"] != plan_digest:
                raise ValueError("RDMA site evidence changed")
    else:
        stamp = time.time()
        with ThreadPoolExecutor(max_workers=2) as pool:
            samples = list(pool.map(observation, nodes))
        record = {"schema": 1, "task_id": tid, "plan_digest": plan_digest, "observed_at": stamp, "nodes": samples}
        with service.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            current = db.execute("SELECT data FROM pd_tasks WHERE id=?", (tid,)).fetchone()
            if not current or json.loads(current[0])["plan_digest"] != plan_digest:
                raise ValueError("RDMA plan changed during observation")
            db.execute("INSERT INTO pd_rdma_observations VALUES(?,?,?,?) ON CONFLICT(task_id) DO UPDATE SET "
                       "observed=excluded.observed,sha256=excluded.sha256,data=excluded.data WHERE excluded.observed>observed",
                       (tid, stamp, digest(record), json.dumps(record, allow_nan=False)))
    return {"task_id": tid, "plan_digest": plan_digest, "scope": check, "nodes": summary(record),
            "observed_at": record.get("observed_at"), "ready_for_execution": False, "request_transport_verified": False}
