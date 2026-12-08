"""Read-only owner diagnostic for the two fixed Linux PD site endpoints."""

import inspect
import re
import time
import uuid

from .fleet_transport import FleetTransport
from .pd_site_protocol import (
    check_peer_uid,
    checked_socket_directory,
    checked_socket_path,
    site_socket_path,
)
from .resource_contracts import ObserveRequest
from .resource_registry import ResourceRegistry
from .resource_transport import ConnectionFailure

ROLES = ("control", "observer")


def ssh_route_status(connection):
    if connection.get("transport") not in {"ssh", "ssh_chain", "existing_tunnel"}:
        return "unsupported"
    endpoints = [*connection.get("jumps", []), connection.get("target")]
    if any(not isinstance(ep, dict) or not re.fullmatch(r"SHA256:[A-Za-z0-9+/]{43}",
           str(ep.get("fingerprint"))) for ep in endpoints):
        return "unverified"
    return "pinned"


def _observe():
    """Fixed remote observation; never writes an application frame."""
    import json
    import socket
    import sys

    request = json.load(sys.stdin)
    endpoints = {}
    for role in ("control", "observer"):
        uid = request["pins"].get(role + "_uid")
        try:
            path = checked_socket_path(role, uid)
            if uid is None:
                endpoints[role] = "unpinned"
                continue
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.settimeout(2)
                client.connect(path)
                check_peer_uid(client, uid)
            endpoints[role] = "verified"
        except FileNotFoundError:
            endpoints[role] = "missing"
        except ValueError:
            endpoints[role] = "untrusted"
        except (OSError, AttributeError):
            endpoints[role] = "unavailable"
    print(json.dumps({"nonce": request["nonce"], "endpoints": endpoints}))


def _pins(root, server_id):
    from .pd_site_adapter import _site_nodes

    try:
        pins = _site_nodes(root).get(server_id)
    except (OSError, ValueError):
        return "invalid", {}
    return ("configured", pins) if pins else ("missing", {})


def check_site(root, args, *, registry=None, transport=None):
    try:
        server_id = ObserveRequest.model_validate(args).server_id
    except ValueError:
        raise ValueError("PD 站点检查只接受已登记节点的 ID") from None
    registry = registry if registry is not None else ResourceRegistry(root)
    server = registry.get(server_id)
    mapping, pins = _pins(root, server_id)
    statuses = dict.fromkeys(ROLES, "unchecked")
    ssh = ssh_route_status(server["connection"]) if server["enabled"] else "disabled"
    if ssh == "pinned":
        transport = transport if transport is not None else FleetTransport(root, bounded_submit=True)
        nonce = uuid.uuid4().hex
        source = "\n".join(inspect.getsource(fn) for fn in (site_socket_path, checked_socket_directory, checked_socket_path, check_peer_uid, _observe))
        command = ["python3", "-I", "-B", "-c", source + "\n_observe()"]
        try:
            reply = transport.observe_files(server, command, {"pins": pins, "nonce": nonce}, 12)
            allowed = {"missing", "untrusted", "unavailable", "verified" if pins else "unpinned"}
            if (type(reply) is not dict or set(reply) != {"nonce", "endpoints"} or reply["nonce"] != nonce
                    or type(reply["endpoints"]) is not dict or set(reply["endpoints"]) != set(ROLES)
                    or any(type(v) is not str or v not in allowed for v in reply["endpoints"].values())):
                raise ValueError("Invalid observation")
            ssh = "verified"
            # Avoid attributing an old route or socket pin to a re-registered node.
            current = registry.get(server_id)
            current_mapping, current_pins = _pins(root, server_id)
            if current["revision"] != server["revision"] or not current["enabled"]:
                ssh = "unverified" if current["enabled"] else "disabled"
            elif (mapping, pins) == (current_mapping, current_pins):
                statuses = reply["endpoints"]
            mapping = current_mapping
        except ConnectionFailure as error:
            ssh = "unverified" if error.result.get("stage") == "host_identity" else "unavailable"
        except Exception:
            # Remote stderr, transport exceptions and unknown fields can contain private data.
            ssh = "unavailable"
    return {"server_id": server_id, "received_at": time.time(), "pins": mapping, "ssh": ssh,
            "endpoints": {role: {"path": site_socket_path(role), "status": status}
                          for role, status in statuses.items()},
            "ready": ssh == "verified" and mapping == "configured" and all(v == "verified" for v in statuses.values())}
