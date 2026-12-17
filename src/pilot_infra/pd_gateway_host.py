"""Forward one reviewed PD request between its two authenticated site gateways."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

from .pd_attention_dp_native import native_listener_identity
from .pd_evidence import ready_component_identity
from .pd_model_transport_ports import PROCESS_KEYS, _hex, _integer
from .pd_peer_data import _length
from .pd_site_mtml import PCI_SBDF, valid_device_uuid
from .store import digest

ROLES = ("prefill", "decode")
HOLDER_FIELDS = {"profile_sha256", "holder_id", "holder_runtime_sha256", "netns"}


def checked_holder(holder, profile):
    if (type(holder) is not dict or set(holder) != HOLDER_FIELDS or holder["profile_sha256"] != profile
            or not all(_hex(holder[k], 64) for k in HOLDER_FIELDS - {"netns"})
            or type(holder["netns"]) is not list or len(holder["netns"]) != 2 or not all(_integer(x, 1) for x in holder["netns"])):
        raise ValueError("PD gateway holder differs from this node's reviewed profile")
    return holder


def checked_ranks(role, devices, ranks):
    fields = {"rank", "gpu_id", "gpu_uuid", "pci_sbdf", "host_pid", "endpoint", "socket_inode", "native_init", "native_listeners"}
    if type(ranks) is not list or len(ranks) != len(devices) or len(ranks) != 2:
        raise ValueError("Both attention ranks must be observed before forwarding")
    for index, row in enumerate(ranks):
        if (type(row) is not dict or set(row) != fields or not _integer(row["rank"], index, index)
                or not _integer(row["gpu_id"], devices[index], devices[index]) or not valid_device_uuid(row["gpu_uuid"])
                or type(row["pci_sbdf"]) is not str or not PCI_SBDF.fullmatch(row["pci_sbdf"])
                or row["native_listeners"] != native_listener_identity(row["native_init"], role, row)
                or not _integer(row["native_init"]["gpu_id"], index, index)):
            raise ValueError("PD gateway ranks differ from the approved devices and original native endpoints")
    for key in ("gpu_uuid", "gpu_id", "pci_sbdf", "host_pid"):
        if ranks[0][key] == ranks[1][key]:
            raise ValueError("The two PD groups must use different workers and devices")
    for key in ("port", "inode"):
        if len({row["native_listeners"][lane][key] for row in ranks for lane in ("manager", "rpc", "data")}) != 6:
            raise ValueError("Each reviewed manager, RPC and data listener must be unique within the site")
    return ranks


def gateway_route(task, *, ready=False):
    marker = task["acceptance_probe_id"]
    review = task["review"]
    rows = {n["role"]: n for n in review["scope"]["nodes"]}
    nodes = {n["role"]: n for n in task["plan"]["nodes"]}
    if (not isinstance(task.get("dp_gateway_holders"), dict) or set(task["dp_gateway_holders"]) != set(ROLES)
            or set(nodes) != set(ROLES) or set(rows) != set(ROLES) or not _hex(marker, 32)
            or task["plan"].get("pd_dp_protocol") != "attention_dp2_gateway_v1" or review["digest"] != digest(review["scope"])
            or review["scope"]["plan_digest"] != task["plan_digest"] or task["plan_digest"] != digest(task["plan"])):
        raise ValueError("The gateway requires the reviewed two-site run")
    holders, ranks = {}, {}
    for role, node in nodes.items():
        if rows[role]["server_id"] != node["server_id"]:
            raise ValueError("Gateway site differs from review")
        startup = task["dp_gateway_startup"][node["server_id"]]
        expected = {"run_id": task["run_id"], "review_digest": review["digest"], "role": role, "server_id": node["server_id"],
                    "node_identity": rows[role]["node_identity"], "image_digest": rows[role]["image_digest"],
                    "model_digest": rows[role]["model_digest"], "gpu_ids": node["gpu_ids"]}
        if (startup.get("state") not in ("loading", "ready") or any(startup.get(k) != v for k, v in expected.items())
                or not all(_hex(startup.get(k), 64) for k in ("container_id", "runtime_sha256"))):
            raise ValueError("Unbound PD model process at gateway startup")
        if ready:
            ready_component_identity(task, node, "engine")
            final = task["site_readiness"][node["server_id"]]["engine"]
            if {**startup, "state": "ready"} != final:
                raise ValueError("Model or listeners changed between gateway startup and inference readiness")
        holders[role] = checked_holder(task["dp_gateway_holders"][role], rows[role]["dp_gateway_profile_sha256"])
        ranks[role] = checked_ranks(role, node["gpu_ids"], startup["dp_gateway_ranks"])
        if any(r["native_init"]["net_ns"] != holders[role]["netns"][1] for r in ranks[role]):
            raise ValueError("Model listeners and gateway holder must use the same network namespace")
    if (holders["prefill"]["holder_id"] == holders["decode"]["holder_id"]
            or {r["gpu_uuid"] for r in ranks["prefill"]} & {r["gpu_uuid"] for r in ranks["decode"]}):
        raise ValueError("Two distinct sites must own the gateway route")
    body = {"request_id": marker, "holders": holders, "ranks": ranks}
    return nodes, body, digest({**body, "task_id": task["id"], "run_id": task["run_id"],
                               "plan_digest": task["plan_digest"], "review_digest": review["digest"]})


def gateway_matches(gateway, holder):
    return (type(gateway) is dict and set(gateway) == HOLDER_FIELDS | {"host_pid", "holder_init_pid", "process", "program_sha256"}
            and all(gateway[k] == holder[k] for k in HOLDER_FIELDS) and _hex(gateway["program_sha256"], 64)
            and _integer(gateway["host_pid"], 2) and _integer(gateway["holder_init_pid"], 2)
            and gateway["holder_init_pid"] != gateway["host_pid"] and type(gateway["process"]) is dict and set(gateway["process"]) == set(PROCESS_KEYS)
            and all(_integer(gateway["process"][k], 1) for k in PROCESS_KEYS) and gateway["process"]["net_ns"] == holder["netns"][1])


def checked_gateway_receipts(task, collection, windows):
    nodes, body, route = gateway_route(task, ready=True)
    control = collection["dp_gateway_receipts"]
    if type(control) is not dict or set(control) != set(nodes):
        return False
    for role in nodes:
        window = windows[role]
        receipt = window.get("gateway_receipt")
        if (type(receipt) is not dict or set(receipt) != {"protocol", "scope", "request_id", "route_sha256", "gateway", "streams"}
                or receipt["protocol"] != "pilot-pd-gateway-stream-v1" or receipt["route_sha256"] != route
                or receipt["scope"] != window["scope"] or receipt["request_id"] != task["acceptance_probe_id"]
                or window["before"]["ranks"] != body["ranks"][role] or not gateway_matches(receipt["gateway"], body["holders"][role])
                or type(receipt["streams"]) is not list or not 1 <= len(receipt["streams"]) <= 256 or receipt != control[role]):
            return False
    return True


def checked_frame(frame):
    if frame is None:
        return
    if type(frame) is dict and frame.get("type") == "open":
        if (set(frame) != {"type", "id", "rank", "service"} or not _hex(frame["id"], 32)
                or not _integer(frame["rank"], 0, 1) or frame["service"] not in ("manager", "rpc", "data")):
            raise ValueError("Unreviewed PD gateway stream destination")
    else:
        _length(frame)


def forward_probe(site, task, generate, record):
    from .pd_site_adapter import SiteReceiptUnavailable

    nodes, body, route = gateway_route(task)
    scope = {"request_id": body["request_id"], "route_sha256": route}
    attempted, gateways, seals = [], {}, {}
    def call(role, action, payload):
        try:
            return site._call(task, nodes[role], action, payload)
        except (TimeoutError, SiteReceiptUnavailable):
            return site._call(task, nodes[role], action, payload)

    def settle():
        errors = []
        for role in attempted:
            try:
                reply = call(role, "dp_gateway_close", scope)
                if (type(reply) is not dict or set(reply) != {*scope, "closed", "gateway_receipt"} or reply["closed"] is not True
                        or any(reply[k] != v for k, v in scope.items()) or type(reply["gateway_receipt"]) is not dict
                        or reply["gateway_receipt"].get("gateway") != gateways.get(role)):
                    raise ValueError("PD gateway did not confirm closure of its original route")
                seals[role] = reply["gateway_receipt"]
                record(dict(seals))
            except (OSError, ValueError, TimeoutError) as exc:
                errors.append(exc)
        if errors:
            raise errors[0]

    stopped = Event()
    with ThreadPoolExecutor(max_workers=1) as sender:
        try:
            for role in ROLES:
                attempted.append(role)
                reply = call(role, "dp_gateway_prepare", body)
                if (type(reply) is not dict or set(reply) != {*scope, "gateway"} or any(reply[k] != v for k, v in scope.items())
                        or not gateway_matches(reply["gateway"], body["holders"][role])):
                    raise ValueError("PD gateway preparation differs from the frozen route")
                gateways[role] = reply["gateway"]
            for role in ROLES:
                observed = call(role, "dp_gateway_observe", {**body, "route_sha256": route, "gateway": gateways[role]})
                if observed != {**scope, "observing": True} or observed["observing"] is not True:
                    raise ValueError("Independent PD observers must confirm the route before forwarding")
            pending = dict.fromkeys(ROLES)
            next_sequence = dict.fromkeys(ROLES, 0)
            request = sender.submit(generate, stopped)
            while site.clock() < task["deadline"]:
                idle = True
                for role, peer in (ROLES, ROLES[::-1]):
                    seq = next_sequence[role]
                    frame = pending.pop(role, None)
                    reply = call(role, "dp_gateway_exchange", {**scope, "sequence": seq, "frame": frame})
                    if (type(reply) is not dict or set(reply) != {*scope, "sequence", "frame"}
                            or any(reply[k] != v for k, v in scope.items()) or not _integer(reply["sequence"], seq, seq)):
                        raise ValueError("Stale PD gateway exchange")
                    outgoing = reply["frame"]
                    checked_frame(outgoing)
                    pending[peer] = outgoing
                    next_sequence[role] += 1
                    idle = idle and frame is None and outgoing is None
                if idle and request.done():
                    return request.result()
                if idle:
                    site.sleep(.05)
            raise TimeoutError("PD gateway route expired")
        finally:
            stopped.set()
            settle()
