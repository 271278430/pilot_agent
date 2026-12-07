"""Admit a model's observed native data listeners through its existing owner control channels."""

import hashlib
import json
import time
from copy import deepcopy

from .pd_model_transport_ports import ROLES, verify_model_port_pair


def activate_model_peers(channel, roles, expected, reader, challenge, deadline):
    """Verify fresh host observations for both containers before granting a data route."""
    if (not callable(reader) or set(roles) != set(ROLES) or set(expected) != set(ROLES)
            or len(set(roles.values())) != 2 or type(deadline) is not int or time.time() >= deadline):
        raise ValueError("A model data route requires two live registered roles")
    evidence = reader(deepcopy(expected))
    enhanced = any("model_rank_evidence_sha256" in expected[role] for role in ROLES)
    fields = {"markers", "observations", "bindings"}
    if enhanced:
        fields.add("clocks")
    if (type(evidence) is not dict or set(evidence) != fields
            or any(type(v) is not dict or set(v) != set(ROLES) for v in evidence.values())):
        raise ValueError("Missing authenticated model listener observations")
    for role in ROLES:
        registered = expected[role]
        inspected = evidence["bindings"][role]
        if (type(inspected) is not dict or set(inspected) != {*registered, "started_at", "container_init_pid"}
                or any(inspected.get(k) != v for k,v in registered.items())
                or registered.get("role") != role or registered.get("deadline") != deadline):
            raise ValueError("Observed model listeners belong to another registered scope")
    if enhanced:
        from .pd_model_rank_residency import verify_evidence

        verified = verify_evidence(**evidence)
    else:
        verified = verify_model_port_pair(evidence["markers"], evidence["observations"], evidence["bindings"])
    ranks = {role: info["ranks"] for role, info in verified.items()}
    role_digests = {role: hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":"),
                                                    allow_nan=False).encode()).hexdigest() for role,rows in ranks.items()}
    review = channel.review_peer_path(challenge, role_digests)
    for role, node in roles.items():
        channel.send(node, {"type":"peer_data_prepare", "run_id":expected[role]["run_id"], "ranks":ranks,
                            "challenge":challenge, "review_sha256":review})
    remaining = min(30, deadline - time.time())
    if remaining <= 0:
        raise TimeoutError("Model data route expired during admission")
    confirmations = channel.wait_for({(node,"peer_data_prepared") for node in roles.values()}, remaining)
    for role, node in roles.items():
        ack = confirmations[node, "peer_data_prepared"]
        if (ack.get("review_sha256") != review or ack.get("run_id") != expected[role]["run_id"]
                or ack.get("recipe_sha256") != expected[role]["recipe_sha256"]):
            raise ValueError("A model node did not confirm the reviewed data route")
    receipt = {"review_sha256":review, "role_evidence_sha256":role_digests,
            "host_observation_sha256":{role: info["evidence_sha256"] for role,info in verified.items()},
            "verified_ranks":{role:len(rows) for role,rows in ranks.items()}}
    if enhanced:
        receipt["rank_residency"] = verified
    return receipt
