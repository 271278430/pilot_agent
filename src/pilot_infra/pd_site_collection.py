"""Cross-check independently collected auxiliary TCP sends and post-write observations."""

import re

from .pd_site_aux import FIELDS as SAMPLE
from .pd_site_aux import received_buffer
from .store import digest


def _hash(value):
    return type(value) is str and re.fullmatch("[a-f0-9]{64}", value) is not None


def _rid(value):
    return type(value) is str and 0 < len(value) <= 128 and bool(value.strip())


def valid_buffer(row):
    if type(row) is not dict or set(row) != SAMPLE:
        return False
    try:
        received_buffer({"kind": "aux_tcp_written", **row}, row["rank"])
        return row["aux_index"] < 2**31
    except ValueError:
        return False


def _valid_samples(rows, rank, room):
    if not isinstance(rows, list) or not 1 <= len(rows) <= 128:
        return False
    for index, row in enumerate(rows):
        if (not valid_buffer(row) or row["room"] != room or row["rank"] != rank or row["buffer_index"] != index
                or row["buffer_count"] != len(rows) or row["aux_index"] != rows[0]["aux_index"]):
            return False
    return True


def check_prefill_diagnostic(task, node, value):
    fields = {"schema", "scope", "status", "request_id", "producer_tail_verified", "diagnostic_sha256", "route",
              "engine_request_id", "ranks"}
    reviewed = next(r for r in task["review"]["scope"]["nodes"] if r["role"] == "prefill")
    scope = {"run_id": task["run_id"], "task_id": task["id"], "review_digest": task["review"]["digest"],
             "plan_digest": task["plan_digest"], **{k: reviewed[k] for k in (
                 "node_identity", "model_digest", "image_digest", "executor_epoch", "role", "server_id")}}
    if (type(value) is not dict or set(value) != fields or type(value["schema"]) is not int or value["schema"] != 1
            or value["scope"] != scope or value["request_id"] != task["acceptance_probe_id"]
            or type(value["producer_tail_verified"]) is not bool or not _hash(value["diagnostic_sha256"])):
        raise ValueError("Prefill 诊断未绑定原运行、请求或归档摘要")
    if value["status"] == "unconfirmed":
        if value["route"] is not None or value["engine_request_id"] is not None or value["ranks"] != []:
            raise ValueError("未确认的 Prefill 诊断含有未验证的请求证据")
        return
    route = value["route"]
    if (value["status"] != "observed" or not value["producer_tail_verified"] or not _rid(value["engine_request_id"])
            or type(route) is not dict or set(route) != {"marker_source", "observed_marker", "path", "bootstrap_room"}
            or route["path"] != "/v1/chat/completions" or route["marker_source"] != "user"
            or route["observed_marker"] != value["request_id"] or type(route["bootstrap_room"]) is not int or route["bootstrap_room"] <= 0
            or type(value["ranks"]) is not list or len(value["ranks"]) != len(node["gpu_ids"])):
        raise ValueError("Prefill 诊断缺少本次请求的已封存观察")
    flags = {"complete_direct_kv", "reviewed_state_slots_covered", "observed_sync_aux"}
    for i, row in enumerate(value["ranks"]):
        if (type(row) is not dict or set(row) != flags | {"rank", "gpu_id", "aux_tcp_sends"}
                or type(row["rank"]) is not int or row["rank"] != i or type(row["gpu_id"]) is not int
                or row["gpu_id"] != node["gpu_ids"][i] or any(type(row[k]) is not bool for k in flags)
                or row["aux_tcp_sends"] != [] and not _valid_samples(row["aux_tcp_sends"], i, route["bootstrap_room"])):
            raise ValueError("Prefill 诊断的设备或 TCP 发送记录不完整")


def auxiliary_tcp_result(task, prefill, decode):
    """A matching auxiliary write is a separate result from successful inference or full KV transfer."""
    if not prefill or prefill.get("status") != "observed" or not decode or "aux_tcp_writes" not in decode:
        return {"status": "unconfirmed", "reason": "observation_missing"}
    nodes = {node["role"]: node for node in task["plan"]["nodes"]}
    if (len(nodes["prefill"]["gpu_ids"]) != len(nodes["decode"]["gpu_ids"])
            or (task["plan"].get("pd_parallel") or {}).get("dp_size", 1) != 1):
        return {"status": "unconfirmed", "reason": "rank_map"}
    marker = task["acceptance_probe_id"]
    room = prefill["route"]["bootstrap_room"]
    route = decode["route"]
    expected = {"run_id": task["run_id"], "review_digest": task["review"]["digest"],
        "server_id": nodes["decode"]["server_id"], "node_identity": next(r["node_identity"] for r in
            task["review"]["scope"]["nodes"] if r["role"] == "decode")}
    if (any(route.get(k) != v for k, v in expected.items()) or route.get("bootstrap_room") != room
            or type(route.get("bootstrap_room")) is not int or route.get("marker_source") != prefill["route"]["marker_source"]
            or route.get("observed_marker") != marker or route.get("path") != prefill["route"]["path"]):
        return {"status": "unconfirmed", "reason": "request_route"}
    records = decode["ranks"]
    if (not isinstance(records, list) or len(records) != len(nodes["decode"]["gpu_ids"])
            or any(type(r) is not dict or type(r.get("rank")) is not int for r in records)):
        return {"status": "unconfirmed", "reason": "rank_map"}
    # SGLang may allocate a different local RID in each backend. Within a role,
    # every rank must observe one local generation; the forwarded marker and
    # unique bootstrap room join the roles independently of their local RIDs.
    if (not _rid(prefill["engine_request_id"]) or any(not _rid(r.get("engine_request_id")) for r in records)
            or len({r["engine_request_id"] for r in records}) != 1):
        return {"status": "unconfirmed", "reason": "decode_commit"}
    by_rank = {r["rank"]: r for r in records}
    writes = decode["aux_tcp_writes"]
    if (type(writes) is not list or not 0 < len(writes) <= 512 or any(type(s) is not dict or type(s.get("rank")) is not int
            or s["rank"] not in range(len(prefill["ranks"])) for s in writes)):
        return {"status": "unconfirmed", "reason": "write_inventory"}
    all_sends = []
    for rank, src in enumerate(prefill["ranks"]):
        dst = by_rank.get(rank, {})
        if (any(dst.get(k) != v for k, v in expected.items()) or dst.get("request_id") != marker
                or type(dst.get("bootstrap_room")) is not int or dst["bootstrap_room"] != room
                or type(dst.get("gpu_id")) is not int or dst["gpu_id"] != nodes["decode"]["gpu_ids"][rank]
                or dst.get("status") != "committed" or dst.get("metadata_valid") is not True or dst.get("transfer_kind") != "kv"
                or dst.get("fake") is not False or dst.get("aborted") is not False):
            return {"status": "unconfirmed", "reason": "decode_commit"}
        sends, received = src["aux_tcp_sends"], [s for s in writes if s["rank"] == rank]
        if not sends:
            return {"status": "unconfirmed", "reason": "send_inventory"}
        if not _valid_samples(received, rank, room) or sends != received:
            return {"status": "unconfirmed", "reason": "buffer_mismatch"}
        all_sends.extend(sends)
    return {"status": "matched", "ranks": len(by_rank), "buffers": len(all_sends),
            "payload_bytes": sum(s["payload_bytes"] for s in all_sends), "samples_sha256": digest(all_sends)}
