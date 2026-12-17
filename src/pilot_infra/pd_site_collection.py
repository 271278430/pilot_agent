"""Correlate request-scoped Prefill and Decode observations from the two sites."""

import re

from .pd_evidence import ready_component_identity
from .pd_participants import prefill_state_requirements, reviewed_device_partitions
from .pd_rdma_events import check_records, sender_writes
from .pd_rdma_targets import valid_queues, valid_receiver
from .pd_site_aux import FIELDS as SAMPLE
from .pd_site_aux import received_buffer
from .pd_site_content import valid_content, valid_received_tokens, valid_reuse
from .pd_site_prefill import valid_head_transfer
from .pd_site_probe import CONCURRENT_PROTOCOL
from .store import digest


def _hash(value):
    return type(value) is str and re.fullmatch("[a-f0-9]{64}", value) is not None


def _rid(value):
    return type(value) is str and 0 < len(value) <= 128 and bool(value.strip())


def valid_online_window(window, role, attempt, room, ranks):
    if (type(window) is not dict or set(window) != {"version", "attempt", "role", "room", "epoch", "start", "end", "trace_sha256"}
            or window["version"] != CONCURRENT_PROTOCOL or window["attempt"] != attempt or window["role"] != role
            or type(room) is not int or not 0 < room < 2**64 or window["room"] != str(room)
            or type(window["epoch"]) is not str or not re.fullmatch("[0-9a-f]{32}", window["epoch"]) or not _hash(window["trace_sha256"])):
        return False
    start, end = window["start"], window["end"]
    return (type(start) is list and type(end) is list and len(start) == len(end) == 1 + ranks
            and all(type(a) is int and type(b) is int and 0 <= a < b <= 512 for a, b in zip(start, end, strict=True)))


def _valid_vf(vf):
    path = vf.get("path") if type(vf) is dict else None
    return (type(vf) is dict and set(vf) == {"hca", "namespace_sha256", "path"} and _hash(vf["namespace_sha256"])
            and type(vf["hca"]) is str and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}", vf["hca"])
            and type(path) is dict and set(path) == {"port", "major_minor", "netns"} and type(path["port"]) is int and 1 <= path["port"] <= 255
            and type(path["major_minor"]) is str and re.fullmatch(r"[1-9][0-9]{0,6}:(?:0|[1-9][0-9]{0,6})", path["major_minor"])
            and type(path["netns"]) is list and len(path["netns"]) == 2 and all(type(n) is int and 0 < n < 2**64 for n in path["netns"]))


def _vf_matches(vf, node, enrolled, observed):
    return (vf["namespace_sha256"] == enrolled and {vf["hca"]} == set(node.get("rdma_devices") or [node.get("rdma_device")])
            and vf["path"] == observed)


def _managed_rdma_request(task, collection, receipts):
    from .pd_site_adapter import reviewed_rdma_models

    review = task["review"]["scope"]
    models = reviewed_rdma_models(task["plan"], review["nodes"])
    launches = task.get("rdma_launches")
    if (not models or models != review.get("rdma_models") or type(launches) is not dict
            or set(launches) != set(models) or task.get("execution_backend") != "pd_site_v1"
            or collection.get("managed_launch_sha256") != digest(launches)):
        return False
    for node in task["plan"]["nodes"]:
        role = node["role"]
        ready = task["site_readiness"][node["server_id"]]["engine"]
        identity = ready_component_identity(task, node, "engine")
        start = launches[role]
        if (type(start) is not dict or set(start) != {"container_id", "runtime_sha256", "holder_profile_sha256"}
                or not _hash(start["runtime_sha256"]) or start["runtime_sha256"] != ready.get("init_runtime_sha256")
                or start["container_id"] != identity["container_id"] or start["holder_profile_sha256"] != models[role]["holder_profile_sha256"]
                or receipts[role].get("model_elf_sha256") != models[role]["native_elf_sha256"]):
            return False
    return True


def valid_buffer(row, *, ranked=False):
    if type(row) is not dict or set(row) != (SAMPLE | {"source_rank"} if ranked else SAMPLE):
        return False
    try:
        received_buffer({"kind": "aux_tcp_written", **row}, row["rank"], ranked=ranked)
        return row["aux_index"] < 2**31
    except ValueError:
        return False


def _valid_samples(rows, rank, room, *, source_rank=None):
    if not isinstance(rows, list) or not 1 <= len(rows) <= 128:
        return False
    for index, row in enumerate(rows):
        if (not valid_buffer(row, ranked=source_rank is not None) or row.get("source_rank") != source_rank
                or row["room"] != room or row["rank"] != rank or row["buffer_index"] != index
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
    if (type(value) is not dict or set(value) - {"model_elf_sha256", "sender_vf"} != fields or type(value["schema"]) is not int or value["schema"] != 1
            or "model_elf_sha256" in value and (value.get("status") != "observed" or not _hash(value["model_elf_sha256"])
                                                or task["plan"].get("pd_transport", "rdma") != "rdma")
            or value["scope"] != scope or value["request_id"] != task["acceptance_probe_id"]
            or type(value["producer_tail_verified"]) is not bool or not _hash(value["diagnostic_sha256"])):
        raise ValueError("Prefill 诊断未绑定原运行、请求或归档摘要")
    if "sender_vf" in value:
        if "model_elf_sha256" not in value or not _valid_vf(value["sender_vf"]):
            raise ValueError("Prefill 的 VF 观察未绑定获批库或原始设备")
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
    ranked = task["plan"].get("pd_aux_protocol") == "source_rank_v1"
    from .pd_site_prefill import supports_segment_receipt

    pins = (task["review"]["scope"].get("head_slice_sources") or {}).get("prefill")
    flags = {"complete_direct_kv", "reviewed_state_slots_covered", "observed_sync_aux"}
    for i, row in enumerate(value["ranks"]):
        fields = flags | {"rank", "gpu_id", "aux_tcp_sends"}
        proof = fields | {"transfer_source", "destination_location_sha256"}
        if (type(row) is not dict or set(row) - {"chunk_count", "reused_prefix", "rdma_calls", "head_slice_calls", "completed_slices"} not in (fields, proof, fields | {"transfer_blocker"})
                or "completed_slices" in row and (type(row.get("head_slice_calls")) is not int or type(row["completed_slices"]) is not list
                    or not 1 <= len(row["completed_slices"]) <= min(8, row["head_slice_calls"])
                    or any(not valid_head_transfer(edge, i, len(value["ranks"]), ranked=ranked) for edge in row["completed_slices"])
                    or any(not supports_segment_receipt(pins, edge) for edge in row["completed_slices"])
                    or any("aux_sends" in edge and not _valid_samples(edge["aux_sends"], edge["target"], route["bootstrap_room"], source_rank=i if ranked else None)
                           for edge in row["completed_slices"])
                    or len({edge["target"] for edge in row["completed_slices"]}) != len(row["completed_slices"]))
                or "head_slice_calls" in row and (task["plan"].get("pd_transport") != "ssh_tcp" or
                    value["producer_tail_verified"] is not True or row["complete_direct_kv"] is not False or "transfer_source" in row or
                    type(row["head_slice_calls"]) is not int or not 1 <= row["head_slice_calls"] <= 8192)
                or "rdma_calls" in row and task["plan"].get("pd_transport", "rdma") != "rdma"
                or bool({"chunk_count", "reused_prefix"} & row.keys()) and "transfer_source" not in row
                or "transfer_source" in row and (not valid_content(row["transfer_source"]) or not _hash(row["destination_location_sha256"]))
                or "reused_prefix" in row and not valid_reuse(row["reused_prefix"], row["transfer_source"])
                or "chunk_count" in row and (type(row["chunk_count"]) is not int or not 2 <= row["chunk_count"] <= min(32, row["transfer_source"]["pages"]))
                or "transfer_blocker" in row and row["transfer_blocker"] != "prefill_content_unverified"
                or type(row["rank"]) is not int or row["rank"] != i or type(row["gpu_id"]) is not int
                or row["gpu_id"] != node["gpu_ids"][i] or any(type(row[k]) is not bool for k in flags)
                or row["aux_tcp_sends"] != [] and (ranked or not _valid_samples(row["aux_tcp_sends"], i, route["bootstrap_room"]))):
            raise ValueError("Prefill 诊断的设备或 TCP 发送记录不完整")
        if "rdma_calls" in row:
            check_records(row["rdma_calls"])


def _decode_correlation(task, prefill, decode, *, unequal=False):
    nodes = {node["role"]: node for node in task["plan"]["nodes"]}
    if (not unequal and len(nodes["prefill"]["gpu_ids"]) != len(nodes["decode"]["gpu_ids"])
            or (task["plan"].get("pd_parallel") or {}).get("dp_size", 1) != 1):
        return "rank_map"
    marker = task["acceptance_probe_id"]
    room = prefill["route"]["bootstrap_room"]
    route = decode["route"]
    expected = {"run_id": task["run_id"], "review_digest": task["review"]["digest"],
        "server_id": nodes["decode"]["server_id"], "node_identity": next(r["node_identity"] for r in
            task["review"]["scope"]["nodes"] if r["role"] == "decode")}
    if (any(route.get(k) != v for k, v in expected.items()) or route.get("role") != "decode" or route.get("bootstrap_room") != room
            or type(route.get("bootstrap_room")) is not int or route.get("marker_source") != prefill["route"]["marker_source"]
            or route.get("observed_marker") != marker or route.get("path") != prefill["route"]["path"]):
        return "request_route"
    records = decode["ranks"]
    if (not isinstance(records, list) or len(records) != len(nodes["decode"]["gpu_ids"])
            or any(type(r) is not dict or type(r.get("rank")) is not int for r in records)
            or {r["rank"] for r in records} != set(range(len(records)))):
        return "rank_map"
    # SGLang may allocate a different local RID in each backend. Within a role,
    # every rank must observe one local generation; the forwarded marker and
    # unique bootstrap room join the roles independently of their local RIDs.
    if (not _rid(prefill["engine_request_id"]) or any(not _rid(r.get("engine_request_id")) for r in records)
            or len({r["engine_request_id"] for r in records}) != 1):
        return "decode_commit"
    for dst in records:
        rank = dst["rank"]
        if (any(dst.get(k) != v for k, v in expected.items()) or dst.get("request_id") != marker
                or type(dst.get("bootstrap_room")) is not int or dst["bootstrap_room"] != room
                or type(dst.get("gpu_id")) is not int or dst["gpu_id"] != nodes["decode"]["gpu_ids"][rank]
                or dst.get("status") != "committed" or dst.get("metadata_valid") is not True or dst.get("transfer_kind") != "kv"
                or dst.get("fake") is not False or dst.get("aborted") is not False):
            return "decode_commit"
    return None


def auxiliary_tcp_result(task, prefill, decode):
    if not prefill or prefill.get("status") != "observed" or not decode or "aux_tcp_writes" not in decode:
        return {"status": "unconfirmed", "reason": "observation_missing"}
    unequal = len(prefill["ranks"]) != len(decode.get("ranks", []))
    reason = _decode_correlation(task, prefill, decode, unequal=unequal)
    if reason:
        return {"status": "unconfirmed", "reason": reason}
    writes = decode["aux_tcp_writes"]
    if unequal:
        if (len(prefill["ranks"]), len(decode["ranks"])) == (4, 2):
            from .pd_capacity import head_slice_eligible
            from .pd_site_adapter import archived_head_slice_sources

            scope = task["review"]["scope"]
            protocol = task["plan"].get("pd_aux_protocol")
            layout = scope.get("kv_shard_layout")
            if (protocol != "source_rank_v1" or scope.get("pd_aux_protocol") != protocol
                    or not head_slice_eligible(task["plan"], layout)
                    or not archived_head_slice_sources(layout, scope.get("head_slice_sources"), aux_protocol=protocol)):
                return {"status": "unconfirmed", "reason": "write_inventory"}
        evidence = _unequal_result(prefill, decode)
        matched = evidence.get("auxiliary_matched_ranks")
        if not matched:
            return {"status": "unconfirmed", "reason": "write_inventory"}
        return {"status": "matched", "ranks": len(matched), "buffers": len(writes),
                "payload_bytes": sum(s["payload_bytes"] for s in writes), "samples_sha256": digest(writes)}
    if (type(writes) is not list or not 0 < len(writes) <= 512 or any(type(s) is not dict or type(s.get("rank")) is not int
            or s["rank"] not in range(len(prefill["ranks"])) for s in writes)):
        return {"status": "unconfirmed", "reason": "write_inventory"}
    room = prefill["route"]["bootstrap_room"]
    all_sends = []
    for rank, src in enumerate(prefill["ranks"]):
        sends, received = src["aux_tcp_sends"], [s for s in writes if s["rank"] == rank]
        if not sends:
            return {"status": "unconfirmed", "reason": "send_inventory"}
        if not _valid_samples(received, rank, room) or sends != received:
            return {"status": "unconfirmed", "reason": "buffer_mismatch"}
        all_sends.extend(sends)
    return {"status": "matched", "ranks": len(prefill["ranks"]), "buffers": len(all_sends),
            "payload_bytes": sum(s["payload_bytes"] for s in all_sends), "samples_sha256": digest(all_sends)}


def check_decode_receipt(value, *, ranked=None):
    fields = {"engine_identity", "route", "ranks"}
    scope = {"run_id", "review_digest", "server_id", "node_identity"}
    route = scope | {"role", "path", "marker_source", "observed_marker", "bootstrap_room"}
    rank = scope | {"rank", "gpu_id", "request_id", "engine_request_id", "bootstrap_room",
                    "status", "metadata_valid", "fake", "aborted", "transfer_kind"}
    if (type(value) is not dict or set(value) - {"aux_tcp_writes", "model_elf_sha256", "receiver_vf"} != fields
            or "model_elf_sha256" in value and not _hash(value["model_elf_sha256"])
            or "receiver_vf" in value and ("model_elf_sha256" not in value or not _valid_vf(value["receiver_vf"]))
            or type(value["route"]) is not dict or set(value["route"]) != route
            or type(value["ranks"]) is not list or not 1 <= len(value["ranks"]) <= 8
            or any(type(row) is not dict or set(row) - {"received_tokens", "reused_prefix", "receiver_mr", "receiver_queues", "received_head_slices"} not in (rank, rank | {"received_content", "received_location_sha256"})
                   or "received_tokens" in row and ("reused_prefix" in row or not valid_received_tokens(row["received_tokens"], row.get("received_content")))
                   or "receiver_mr" in row and not valid_receiver(row["receiver_mr"], row.get("received_content"))
                   or "receiver_queues" in row and ("receiver_mr" not in row or not valid_queues(row["receiver_queues"]))
                   or "reused_prefix" in row and not valid_reuse(row["reused_prefix"], row.get("received_content"))
                   or "received_content" in row and (not valid_content(row["received_content"])
                                                       or not _hash(row["received_location_sha256"])) for row in value["ranks"])):
        raise ValueError("Decode 观察的请求、设备或内容摘要字段无效")
    for row in [value["route"], *value["ranks"]]:
        if (any(not _rid(row[k]) for k in scope)
                or type(row["bootstrap_room"]) is not int or not 0 < row["bootstrap_room"] < 2**64):
            raise ValueError("Decode 观察的运行或请求身份无效")
    for row in value["ranks"]:
        if "received_head_slices" in row:
            from .pd_site_decode import valid_received_head_slices

            if (ranked is False or "received_content" not in row or {"received_tokens", "reused_prefix", "receiver_mr", "receiver_queues"} & row.keys()
                    or not valid_received_head_slices(row["received_head_slices"], row["rank"])):
                raise ValueError("Decode 合并头范围或分片摘要无效")
    if (value["route"]["role"] != "decode" or value["route"]["path"] != "/v1/chat/completions"
            or value["route"]["marker_source"] != "user" or not _rid(value["route"]["observed_marker"])
            or any(type(row["rank"]) is not int or type(row["gpu_id"]) is not int
                   or not _rid(row["engine_request_id"]) or not _rid(row["request_id"])
                   or row["status"] != "committed" or row["transfer_kind"] != "kv"
                   or any(type(row[key]) is not bool for key in ("metadata_valid", "fake", "aborted"))
                   for row in value["ranks"])):
        raise ValueError("Decode 观察的路由或提交字段无效")
    if "aux_tcp_writes" in value and (type(value["aux_tcp_writes"]) is not list or len(value["aux_tcp_writes"]) > 512
                                      or any(not valid_buffer(s, ranked=ranked if ranked is not None else type(s) is dict and "source_rank" in s) for s in value["aux_tcp_writes"])):
        raise ValueError("PD 辅助缓冲区回执包含未登记字段或超出限额")


def _rank_gap(src, dst, required):
    if not ({"transfer_source", "transfer_blocker"} & src.keys()):
        return "expected_range_missing", "prefill"
    if not src["complete_direct_kv"]:
        return "send_incomplete", "prefill"
    if required not in (set(), {"mamba"}):
        return "unsupported_layout", "prefill"
    if not src["reviewed_state_slots_covered"]:
        return "state_mismatch", "prefill"
    expected, received = src.get("transfer_source"), dst.get("received_content")
    if expected is None:
        return "expected_range_missing", "prefill"
    if bool(required) != bool(expected["state_buffers"]):
        return "state_mismatch", "prefill"
    if received is None:
        return "receive_incomplete", "decode"
    if src["destination_location_sha256"] != dst["received_location_sha256"]:
        return "destination_mismatch", "decode"
    if any(received[key] != expected[key] for key in ("pages", "kv_buffers", "kv_bytes")):
        return "kv_mismatch", "decode"
    if any(received[key] != expected[key] for key in ("state_buffers", "state_bytes")):
        return "state_mismatch", "decode"
    if received != expected:
        return ("content_mismatch" if required else "kv_mismatch"), "decode"
    if src.get("reused_prefix") != dst.get("reused_prefix"):
        return "prefix_mismatch", "decode"
    return None


def _merged_auxiliary_sources(prefill, writes):
    if (type(writes) is not list or not 0 < len(writes) <= 512
            or any(not valid_buffer(frame, ranked=True) or frame["source_rank"] not in range(4)
                   or frame["rank"] != frame["source_rank"] // 2 for frame in writes)):
        return {}
    inventories = {}
    room = prefill.get("route", {}).get("bootstrap_room", writes[0]["room"])
    for row in prefill["ranks"]:
        source = row["rank"]
        target = source // 2
        edges = row.get("completed_slices", [])
        if len(edges) != 1 or edges[0]["target"] != target:
            continue
        sent = edges[0].get("aux_sends")
        received = [frame for frame in writes if frame["source_rank"] == source]
        if sent == received and _valid_samples(received, target, room, source_rank=source):
            inventories[source] = [{k: v for k, v in frame.items() if k != "source_rank"} for frame in received]
    return {target: sorted(source for source in inventories if source // 2 == target) for target in range(2)
            if 2 * target in inventories and inventories[2 * target] == inventories.get(2 * target + 1)}


def _unequal_result(prefill, decode, layout=None):
    calls = [{"rank": r["rank"], "calls": r["head_slice_calls"]} for r in prefill["ranks"] if "head_slice_calls" in r]
    receivers = {r["rank"]: r for r in decode["ranks"]}
    p, d = len(prefill["ranks"]), len(receivers)
    merging = (p, d) == (4, 2)
    gaps = ["prefill_slice_call"] if len(calls) != p else []
    result = {"status": "unconfirmed", "reason": "unequal_head_slices_unconfirmed", "prefill_slice_calls": calls,
              "decode_committed_ranks": sorted(receivers)}
    observed, covered, aux_targets, projected = [], set(), set(), set()
    geometry = set()
    replica_payloads = {}
    projected_edges = set()
    writes = decode.get("aux_tcp_writes", [])
    if any(len({(e["source_location_sha256"], e.get("chunk_locations_sha256")) for e in row.get("completed_slices", [])}) > 1
           for row in prefill["ranks"]):
        gaps.append("source_location_mismatch")
    for row in prefill["ranks"]:
        for edge in row.get("completed_slices", []):
            if edge["target_tp"] != d:
                return {**result, "missing_evidence": ["target_rank_mismatch"]}
            dst = receivers[edge["target"]]
            content = dst.get("received_content")
            geometry.add((edge["heads"], edge["pages"], edge["page_size"], edge["buffers"], edge["head_bytes"], edge.get("input_tokens")))
            located = (isinstance(content, dict) and not content["state_buffers"] and not dst.get("reused_prefix")
                       and edge["destination_location_sha256"] == dst["received_location_sha256"]
                       and (content["pages"], content["kv_buffers"], content["kv_bytes"]) ==
                       (edge["pages"], edge["buffers"], edge["pages"] * edge["page_size"] * edge["buffers"] * edge["head_bytes"] * max(1, edge["heads"] // d)))
            destination = content
            if merging:
                destination = next((part for part in dst.get("received_head_slices", [])
                                    if (part["source_rank"], part["head_start"], part["head_end"]) ==
                                    (row["rank"], edge["head_start"], edge["head_end"])), None)
            matched = bool(located and destination and edge.get("payload_sha256") == destination["payload_sha256"])
            logical = edge.get("payload_sha256")
            if edge["page_size"] > 1:
                logical = edge.get("request_payload_sha256")
                matched = bool(matched and logical and dst.get("received_tokens") == {
                    "request_payload_sha256": logical, "input_tokens": edge.get("input_tokens"), "page_size": edge["page_size"]})
            elif "received_tokens" in dst:
                matched = False
            if matched and edge.get("target_layout_sha256") == destination["layout_sha256"]:
                projected_edges.add((row["rank"], edge["target"]))
                if not merging:
                    projected.add(edge["target"])
                if edge["heads"] < d:
                    key = edge["head_start"], edge["head_end"]
                    replica_payloads.setdefault(key, set()).add((logical, content["layout_sha256"]))
            auxiliary = edge.get("aux_sends")
            if not merging and auxiliary and auxiliary == [s for s in writes if s["rank"] == edge["target"]]:
                aux_targets.add(edge["target"])
            observed.append({"prefill_rank": row["rank"], "decode_rank": edge["target"], "head_start": edge["head_start"],
                             "head_end": edge["head_end"], "completed_bytes": edge["completed_bytes"],
                             "destination_matched": located, "content_matched": matched})
            covered.add((row["rank"], edge["target"]))
    if observed:
        result["completed_slices"] = observed
        intervals = {tuple((s["start"], s["stop"]) for s in e.get("segments", [])) for row in prefill["ranks"] for e in row.get("completed_slices", [])}
        if (len(intervals) > 1 or any(sum(len(e["segments"]) if "segments" in e else 1 for e in row.get("completed_slices", []))
                                      != row.get("head_slice_calls", 0) for row in prefill["ranks"])):
            gaps.append("unresolved_slice_attempts")
        elif intervals and (ranges := next(iter(intervals))):
            result["segments_per_target"] = len(ranges)
    required = {(i,j) for i in range(p) for j in range(d) if i * d < (j+1) * p and j * p < (i+1) * d}
    if merging:
        merged_sources = _merged_auxiliary_sources(prefill, writes)
        aux_targets = set(merged_sources)
        projected = {j for j in receivers if {(2 * j, j), (2 * j + 1, j)} <= projected_edges}
    if len(geometry) != 1 or covered != required:
        gaps.extend(["source_target_head_ranges", "completed_slice_bytes"])
    if not observed or covered != required or len(geometry) != 1 or not all(edge["content_matched"] for edge in observed):
        gaps.append("received_slice_content")
    elif any(len(values) > 1 for values in replica_payloads.values()):
        gaps.append("replica_content_mismatch")
    elif not gaps:
        if aux_targets != set(receivers) or any(w["rank"] not in receivers for w in writes):
            gaps.append("auxiliary_target_writes")
        else:
            result["auxiliary_matched_ranks"] = sorted(aux_targets)
            if projected != set(receivers):
                gaps.append("target_tensor_layout")
            elif layout is None:
                gaps.append("reviewed_head_layout")
            else:
                heads, pages, page, buffers, size, tokens = next(iter(geometry))
                physical = layout["connector"].get("source_rank_by_target")
                replicas = max(1, p // heads)
                expected_sources = [target // (d // p) for target in range(d)] if heads < p < d else None
                required = [(r["prefill_ranks"], r["decode_rank"], r["head_start"], r["head_end"]) for r in layout["routes"]]
                actual = []
                for edge in observed:
                    first = edge["prefill_rank"] // replicas * replicas
                    actual.append((list(range(first, first + replicas)), edge["decode_rank"], edge["head_start"], edge["head_end"]))
                if ((heads, page, buffers, size) != (layout["kv_heads"], layout.get("page_size", 1), 2 * layout["layer_end"], 2 * layout["connector"]["head_dim"])
                        or merging and layout["connector"].get("aux_protocol") != "source_rank_v1"
                        or physical != expected_sources or physical is not None and any(type(rank) is not int for rank in physical)
                        or sorted(required) != sorted(actual)):
                    gaps.append("reviewed_head_layout")
                else:
                    result.pop("reason")
                    return {**result, "status": "verified", "prefill_ranks": p, "verified_ranks": d,
                            **({"pd_aux_protocol": "source_rank_v1", "auxiliary_source_ranks_by_target": [merged_sources[j] for j in sorted(receivers)]} if merging else {}),
                            **({"page_size": page, "input_tokens": tokens, "padding_slots": pages * page - tokens} if page > 1 else {}),
                            **({"prefill_head_replicas": p // heads} if p > heads else {}),
                            **({"decode_head_replicas": d // heads} if d > heads else {}),
                            "target_layout_matched_ranks": sorted(projected)}
    return {**result, "missing_evidence": gaps}


def _attention_dp_collection(task, collection):
    from .pd_attention_dp_runtime import compare_attention_dp_windows
    from .pd_participants import attention_dp_material
    from .pd_site_adapter import PDSiteAdapter
    from .pd_site_probe import verified_probe_reply

    plan, review = task["plan"], task["review"]
    scope = review["scope"]
    material = task["dp_review_material"]
    stop = {"status": "unconfirmed", "reason": "attention_dp_collector_pending"}
    if (task.get("execution_backend") != "pd_site_v1" or plan["pd_dp_protocol"] not in ("attention_dp2_tcp_v1", "attention_dp2_gateway_v1")
            or plan["pd_transport"] != "ssh_tcp" or scope.get("auxiliary_transport") != "tcp"
            or material != attention_dp_material(plan) or scope.get("dp_material_sha256") != digest(material)
            or scope["commands_digest"] != material["commands_sha256"] or plan.get("pd_online_serving")
            or reviewed_device_partitions(task) != {r: {0: {0}, 1: {1}} for r in ("prefill", "decode")}):
        return stop
    if not verified_probe_reply(collection.get("http"), plan["served_model_name"], task["acceptance_probe_id"], None):
        return {**stop, "reason": "request_mismatch"}
    commitment = (task.get("evidence") or {}).get("site_collection_sha256")
    if commitment is not None and commitment != collection_digest(collection):
        return {**stop, "reason": "request_mismatch"}
    windows = {}
    for node in plan["nodes"]:
        role = node["role"]
        row, = [r for r in scope["nodes"] if r["server_id"] == node["server_id"] and r["role"] == role]
        if role == "prefill" and (any(prefill_state_requirements(row["pd_state_manifest"], row, node["gpu_ids"]).values())
                or collection.get("router_identity") != ready_component_identity(task, node, "router")):
            return stop
        part = collection.get(role) or {}
        if part.get("status") != "collected":
            return {**stop, "role": role}
        receipt = part["receipt"]
        expected = {**PDSiteAdapter._scope(task["plan_digest"], node, row), "task_id": task["id"],
                    "run_id": task["run_id"], "review_digest": review["digest"]}
        window = receipt["dp2_diagnostic"]
        identity = ready_component_identity(task, node, "engine")
        if (set(receipt) != {"engine_identity", "dp2_diagnostic"} or not row.get("pd_site_binding")
                or receipt["engine_identity"] != identity or window["engine_identity"] != identity
                or window["pd_dp_protocol"] != plan["pd_dp_protocol"]
                or window["scope"] != expected or window["request_id"] != task["acceptance_probe_id"]
                or [r["gpu_id"] for r in window["before"]["ranks"]] != node["gpu_ids"]):
            return {**stop, "reason": "request_mismatch", "role": role}
        windows[role] = window
    joined = compare_attention_dp_windows(windows["prefill"], windows["decode"])
    if joined["status"] != "matched":
        return {**stop, "reason": "request_mismatch"}
    summary = {k: joined[k] for k in ("prefill_group", "decode_group", "kv_bytes", "aux_buffers")}
    if plan["pd_dp_protocol"] == "attention_dp2_gateway_v1" and joined["formal_acceptance"] is True:
        from .pd_gateway_host import checked_gateway_receipts
        from .pd_participants import attention_dp_gateway_profiles

        if attention_dp_gateway_profiles(task) and checked_gateway_receipts(task, collection, windows):
            return {"status": "verified", "transport": "ssh_tcp", "pd_dp_protocol": plan["pd_dp_protocol"],
                    "verified_ranks": 1, "prefill_ranks": 1, **summary}
    return {"status": "unconfirmed", "reason": "attention_dp_gateway_unconfirmed", **summary}


def transfer_verification(task, collection, *, online_attempt=None):
    missing = {"status": "unconfirmed", "reason": "observation_missing"}
    try:
        review, plan = task["review"], task["plan"]
        if online_attempt is not None:
            from .pd_site_protocol import online_rank_capture

            if (not online_rank_capture(plan) or type(online_attempt) is not str or not re.fullmatch("[0-9a-f]{32}", online_attempt)
                    or online_attempt == task["acceptance_probe_id"]):
                return missing
            task = {**task, "acceptance_probe_id": online_attempt}
        if (type(collection) is not dict or collection.get("request_id") != task["acceptance_probe_id"]
                or collection.get("run_id") != task["run_id"] or collection.get("review_digest") != review["digest"]
                or digest(review["scope"]) != review["digest"] or digest(plan) != task["plan_digest"]
                or review["scope"]["plan_digest"] != task["plan_digest"]):
            return missing
        if plan.get("pd_dp_protocol"):
            return _attention_dp_collection(task, collection) if online_attempt is None else missing
        transport = plan.get("pd_transport", "rdma")
        native = transport == "rdma"
        source = ((collection.get("prefill") or {}).get("receipt") or {}).get("diagnostic") or {}
        if transport != "ssh_tcp" and not (native and any(type(row) is dict and "rdma_calls" in row for row in source.get("ranks", []))):
            return {**missing, "reason": "rdma_request_evidence_missing"}
        commitment = None if online_attempt is not None else (task.get("evidence") or {}).get("site_collection_sha256")
        if native:
            original = collection_digest(collection)
            if collection.get("native_capture_sha256") != original or commitment is not None and commitment != original:
                return missing
        nodes = {n["role"]: n for n in plan["nodes"]}
        unequal = len(nodes["prefill"]["gpu_ids"]) != len(nodes["decode"]["gpu_ids"])
        if (native and unequal
                or plan.get("pd_parallel") is not None and
                (plan["pd_parallel"]["dp_size"] != 1 or reviewed_device_partitions(task) is None)):
            return {**missing, "reason": "unsupported_layout"}
        receipts = {}
        for role, node in nodes.items():
            part = collection.get(role) or {}
            if part.get("status") != "collected":
                reason = part.get("reason")
                if reason in ("request_mismatch", "rank_mismatch"):
                    return {**missing, "role": role, "reason": reason}
                return {**missing, "role": role}
            receipt = part["receipt"]
            if receipt["engine_identity"] != ready_component_identity(task, node, "engine"):
                return {**missing, "reason": "request_mismatch", "role": role}
            if online_attempt is not None and plan.get("pd_online_protocol") == CONCURRENT_PROTOCOL:
                events = receipt["diagnostic"] if role == "prefill" else receipt
                if not valid_online_window(part.get("capture_window"), role, online_attempt, events["route"]["bootstrap_room"], len(node["gpu_ids"])):
                    return {**missing, "reason": "capture_window_mismatch", "role": role}
            elif "capture_window" in part:
                return {**missing, "reason": "capture_window_mismatch", "role": role}
            receipts[role] = receipt
        prefill = receipts["prefill"].get("diagnostic")
        if prefill is None:
            return {**missing, "reason": "expected_range_missing", "role": "prefill"}
        check_prefill_diagnostic(task, nodes["prefill"], prefill)
        if prefill["status"] != "observed":
            return {**missing, "reason": "send_incomplete", "role": "prefill"}
        decode = receipts["decode"]
        ranked = plan.get("pd_aux_protocol") == "source_rank_v1"
        check_decode_receipt(decode, ranked=ranked)
        if not native and ("model_elf_sha256" in decode or any("receiver_mr" in row for row in decode["ranks"])):
            return {**missing, "reason": "request_mismatch", "role": "decode"}
        reason = _decode_correlation(task, prefill, decode, unequal=unequal)
        if reason:
            return {**missing, "reason": {"request_route": "request_mismatch", "rank_map": "rank_mismatch",
                                         "decode_commit": "decode_unconfirmed"}[reason], "role": "decode"}
        if unequal:
            if commitment is not None and commitment != collection_digest(collection):
                return missing
            from .pd_capacity import head_slice_eligible
            from .pd_site_adapter import archived_head_slice_sources

            scope = review["scope"]
            layout = scope.get("kv_shard_layout")
            if layout is not None:
                from .distributed_recipes import review_material

                reviewed = {r["role"]: r for r in scope["nodes"]}
                required = prefill_state_requirements(reviewed["prefill"]["pd_state_manifest"], reviewed["prefill"], nodes["prefill"]["gpu_ids"])
                if (not head_slice_eligible(plan, layout) or any(required.values()) or scope.get("pd_aux_protocol") != plan.get("pd_aux_protocol")
                        or (ranked or plan.get("pd_page_size", 1) != 1) and digest(review_material(plan, site=True)) != scope.get("commands_digest")
                        or not archived_head_slice_sources(layout, scope.get("head_slice_sources"), aux_protocol=plan.get("pd_aux_protocol"))
                        or any(not r.get("pd_site_binding") or r["image_digest"] != layout["image_digest"]
                               or r["model_digest"] != layout["model_manifest_sha256"] for r in reviewed.values())):
                    layout = None
            return _unequal_result(prefill, decode, layout)
        reviewed = next(r for r in review["scope"]["nodes"] if r["role"] == "prefill")
        required = prefill_state_requirements(reviewed["pd_state_manifest"], reviewed, nodes["prefill"]["gpu_ids"])
        destinations = {r["rank"]: r for r in decode["ranks"]}
        prefix = None
        writes = []
        receiver_ranks = []
        target_ranks = []
        bound_ranks = []
        bound_state_ranks = []
        sender_vf_ranks = []
        receiver_vf_ranks, paired_ranks = [], []
        destination = next(r for r in review["scope"]["nodes"] if r["role"] == "decode")
        receiver_vf = decode.get("receiver_vf")
        receiver_ns = (destination.get("pd_site_binding") or {}).get("rdma_namespace_sha256")
        sender_vf = prefill.get("sender_vf")
        enrolled_ns = (reviewed.get("pd_site_binding") or {}).get("rdma_namespace_sha256")
        for rank, src in enumerate(prefill["ranks"]):
            gap = _rank_gap(src, destinations[rank], required[rank])
            if gap:
                return {**missing, "reason": gap[0], "role": gap[1], "rank": rank, "verified_ranks": rank}
            reused = src.get("reused_prefix")
            span = {key: value for key, value in reused.items() if key != "content"} if reused else {}
            if reused and plan.get("pd_decode_radix_cache") is not True or rank and span != prefix:
                return {**missing, "reason": "prefix_mismatch", "role": "decode", "rank": rank, "verified_ranks": rank}
            prefix = span
            if native:
                try:
                    observed = sender_writes(src.get("rdma_calls"), prefill["route"]["bootstrap_room"], rank)
                except (TypeError, ValueError):
                    return {**missing, "reason": "rdma_sender_unconfirmed", "role": "prefill", "rank": rank}
                if any(observed[key] != src["transfer_source"][key] for key in ("kv_bytes", "state_bytes")):
                    return {**missing, "reason": "rdma_sender_mismatch", "role": "prefill", "rank": rank}
                if sender_vf and enrolled_ns and observed.get("sender_path"):
                    if not _vf_matches(sender_vf, nodes["prefill"], enrolled_ns, observed["sender_path"]):
                        return {**missing, "reason": "rdma_sender_vf_mismatch", "role": "prefill", "rank": rank}
                    sender_vf_ranks.append(rank)
                receiver = destinations[rank].get("receiver_mr")
                if receiver:
                    receiver_ranks.append(rank)
                if observed.get("kv_target"):
                    target_ranks.append(rank)
                if receiver and observed.get("kv_target"):
                    if observed["kv_target"] != {k: receiver[k] for k in ("coverage_sha256", "bytes")}:
                        return {**missing, "reason": "rdma_target_mismatch", "role": "decode", "rank": rank}
                    bound_ranks.append(rank)
                if required[rank] and receiver and observed.get("state_target"):
                    state = receiver.get("state")
                    if not state or observed["state_target"] != {k: state[k] for k in ("coverage_sha256", "bytes")}:
                        return {**missing, "reason": "rdma_target_mismatch", "role": "decode", "rank": rank}
                    bound_state_ranks.append(rank)
                queues = destinations[rank].get("receiver_queues")
                if queues and receiver_vf and receiver_ns:
                    if not _vf_matches(receiver_vf, nodes["decode"], receiver_ns, queues["path"]):
                        return {**missing, "reason": "rdma_receiver_vf_mismatch", "role": "decode", "rank": rank}
                    receiver_vf_ranks.append(rank)
                    if (rank in sender_vf_ranks and rank in bound_ranks and observed.get("sender_peers")
                            and (not required[rank] or rank in bound_state_ranks)):
                        peers = {(remote, local) for local, remote, generation in queues["peers"]}
                        if any(tuple(pair) not in peers for pair in observed["sender_peers"]):
                            return {**missing, "reason": "rdma_peer_mismatch", "role": "decode", "rank": rank}
                        paired_ranks.append(rank)
                writes.append(observed)
        if native:
            loaded = [role for role, receipt in (("prefill", prefill), ("decode", decode)) if "model_elf_sha256" in receipt]
            managed = _managed_rdma_request(task, collection, {"prefill": prefill, "decode": decode})
            aux = auxiliary_tcp_result(task, prefill, decode)["status"] == "matched"
            if (managed and aux and paired_ranks == list(range(len(destinations)))
                    and all(not row["aux_bytes"] for row in writes)):
                return {"status": "verified", "verified_ranks": len(destinations), "transport": "rdma",
                        "paired_queue_ranks": paired_ranks, "sender_work_requests": sum(row["work_requests"] for row in writes),
                        **({"matched_state_ranks": bound_state_ranks, "sender_state_bytes": sum(row["state_bytes"] for row in writes)}
                           if bound_state_ranks else {}),
                        "sender_kv_bytes": sum(row["kv_bytes"] for row in writes)}
            return {**missing, "reason": "rdma_request_evidence_missing", "application_content_ranks": len(writes),
                    "sender_work_requests": sum(row["work_requests"] for row in writes),
                    "sender_kv_bytes": sum(row["kv_bytes"] for row in writes),
                    "sender_state_bytes": sum(row["state_bytes"] for row in writes),
                    **({"receiver_mr_ranks": receiver_ranks} if receiver_ranks else {}),
                    **({"sender_kv_target_ranks": target_ranks} if target_ranks else {}),
                    **({"matched_receiver_mr_ranks": bound_ranks} if bound_ranks else {}),
                    **({"sender_vf_ranks": sender_vf_ranks} if sender_vf_ranks else {}),
                    **({"receiver_vf_ranks": receiver_vf_ranks} if receiver_vf_ranks else {}),
                    **({"paired_queue_ranks": paired_ranks} if paired_ranks else {}),
                    **({"model_elf_roles": loaded} if loaded else {}),
                    "missing_evidence": ([] if len(loaded) == 2 else ["loaded_native_elf"])
                    + (["queue_vf_identity"] if len(paired_ranks) != len(writes) else
                       ([] if managed else ["managed_rdma_model_runtime"]) + ([] if aux else ["auxiliary_buffers"]))
                    + (["remote_write_range"] if len(target_ranks) != len(writes) else [])
                    + (["receiver_mr_generation"] if len(receiver_ranks) != len(writes) else [])
                    + (["state_write_target"] if any(row["state_bytes"] and i not in bound_state_ranks for i, row in enumerate(writes)) else [])
                    + (["auxiliary_write_target"] if any(row["aux_bytes"] for row in writes) else [])}
        if auxiliary_tcp_result(task, prefill, decode)["status"] != "matched":
            return {**missing, "reason": "auxiliary_unconfirmed"}
        if commitment is not None and commitment != collection_digest(collection):
            return missing
        verified = {"status": "verified", "verified_ranks": len(destinations)}
        if any("chunk_count" in row for row in prefill["ranks"]):
            verified["chunks_per_rank"] = [row.get("chunk_count", 1) for row in prefill["ranks"]]
        if prefix:
            verified.update(reused_tokens=prefix["tokens"], reused_pages_per_rank=prefix["tokens"] // prefix["page_size"],
                            transferred_pages_per_rank=[row["transfer_source"]["pages"] for row in prefill["ranks"]])
        elif plan.get("pd_decode_radix_cache"):
            verified.update(reused_tokens=0, reused_pages_per_rank=0,
                            transferred_pages_per_rank=[row["transfer_source"]["pages"] for row in prefill["ranks"]])
        return verified
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, StopIteration, RecursionError, OverflowError):
        return missing


def collection_digest(collection):
    fields = ("run_id", "review_digest", "request_id", "http", "router_identity", "prefill", "decode")
    if "managed_launch_sha256" in collection:
        fields += ("managed_launch_sha256",)
    if "dp_gateway_receipts" in collection:
        fields += ("dp_gateway_receipts",)
    return digest({key: collection[key] for key in fields})
