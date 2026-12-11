"""Correlate request-scoped Prefill and Decode observations from the two sites."""

import re

from .pd_evidence import ready_component_identity
from .pd_participants import prefill_state_requirements, reviewed_device_partitions
from .pd_rdma_events import check_records, sender_writes
from .pd_rdma_targets import valid_receiver
from .pd_site_aux import FIELDS as SAMPLE
from .pd_site_aux import received_buffer
from .pd_site_content import valid_content, valid_reuse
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
    if (type(value) is not dict or set(value) - {"model_elf_sha256"} != fields or type(value["schema"]) is not int or value["schema"] != 1
            or "model_elf_sha256" in value and (value.get("status") != "observed" or not _hash(value["model_elf_sha256"])
                                                or task["plan"].get("pd_transport", "rdma") != "rdma")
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
        fields = flags | {"rank", "gpu_id", "aux_tcp_sends"}
        proof = fields | {"transfer_source", "destination_location_sha256"}
        if (type(row) is not dict or set(row) - {"chunk_count", "reused_prefix", "rdma_calls", "head_slice_calls"} not in (fields, proof, fields | {"transfer_blocker"})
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
                or row["aux_tcp_sends"] != [] and not _valid_samples(row["aux_tcp_sends"], i, route["bootstrap_room"])):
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
    reason = _decode_correlation(task, prefill, decode)
    if reason:
        return {"status": "unconfirmed", "reason": reason}
    writes = decode["aux_tcp_writes"]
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


def check_decode_receipt(value):
    fields = {"engine_identity", "route", "ranks"}
    scope = {"run_id", "review_digest", "server_id", "node_identity"}
    route = scope | {"role", "path", "marker_source", "observed_marker", "bootstrap_room"}
    rank = scope | {"rank", "gpu_id", "request_id", "engine_request_id", "bootstrap_room",
                    "status", "metadata_valid", "fake", "aborted", "transfer_kind"}
    if (type(value) is not dict or set(value) - {"aux_tcp_writes", "model_elf_sha256"} != fields
            or "model_elf_sha256" in value and not _hash(value["model_elf_sha256"])
            or type(value["route"]) is not dict or set(value["route"]) != route
            or type(value["ranks"]) is not list or not 1 <= len(value["ranks"]) <= 8
            or any(type(row) is not dict or set(row) - {"reused_prefix", "receiver_mr"} not in (rank, rank | {"received_content", "received_location_sha256"})
                   or "receiver_mr" in row and not valid_receiver(row["receiver_mr"], row.get("received_content"))
                   or "reused_prefix" in row and not valid_reuse(row["reused_prefix"], row.get("received_content"))
                   or "received_content" in row and (not valid_content(row["received_content"])
                                                       or not _hash(row["received_location_sha256"])) for row in value["ranks"])):
        raise ValueError("Decode 观察的请求、设备或内容摘要字段无效")
    for row in [value["route"], *value["ranks"]]:
        if (any(not _rid(row[k]) for k in scope)
                or type(row["bootstrap_room"]) is not int or not 0 < row["bootstrap_room"] < 2**64):
            raise ValueError("Decode 观察的运行或请求身份无效")
    if (value["route"]["role"] != "decode" or value["route"]["path"] != "/v1/chat/completions"
            or value["route"]["marker_source"] != "user" or not _rid(value["route"]["observed_marker"])
            or any(type(row["rank"]) is not int or type(row["gpu_id"]) is not int
                   or not _rid(row["engine_request_id"]) or not _rid(row["request_id"])
                   or row["status"] != "committed" or row["transfer_kind"] != "kv"
                   or any(type(row[key]) is not bool for key in ("metadata_valid", "fake", "aborted"))
                   for row in value["ranks"])):
        raise ValueError("Decode 观察的路由或提交字段无效")
    if "aux_tcp_writes" in value and (type(value["aux_tcp_writes"]) is not list or len(value["aux_tcp_writes"]) > 512
                                      or any(not valid_buffer(s) for s in value["aux_tcp_writes"])):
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


def transfer_verification(task, collection):
    missing = {"status": "unconfirmed", "reason": "observation_missing"}
    try:
        review, plan = task["review"], task["plan"]
        if (type(collection) is not dict or collection.get("request_id") != task["acceptance_probe_id"]
                or collection.get("run_id") != task["run_id"] or collection.get("review_digest") != review["digest"]
                or digest(review["scope"]) != review["digest"] or digest(plan) != task["plan_digest"]
                or review["scope"]["plan_digest"] != task["plan_digest"]):
            return missing
        transport = plan.get("pd_transport", "rdma")
        native = transport == "rdma"
        source = ((collection.get("prefill") or {}).get("receipt") or {}).get("diagnostic") or {}
        if transport != "ssh_tcp" and not (native and any(type(row) is dict and "rdma_calls" in row for row in source.get("ranks", []))):
            return {**missing, "reason": "rdma_request_evidence_missing"}
        commitment = (task.get("evidence") or {}).get("site_collection_sha256")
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
            receipts[role] = receipt
        prefill = receipts["prefill"].get("diagnostic")
        if prefill is None:
            return {**missing, "reason": "expected_range_missing", "role": "prefill"}
        check_prefill_diagnostic(task, nodes["prefill"], prefill)
        if prefill["status"] != "observed":
            return {**missing, "reason": "send_incomplete", "role": "prefill"}
        decode = receipts["decode"]
        check_decode_receipt(decode)
        if not native and ("model_elf_sha256" in decode or any("receiver_mr" in row for row in decode["ranks"])):
            return {**missing, "reason": "request_mismatch", "role": "decode"}
        reason = _decode_correlation(task, prefill, decode, unequal=unequal)
        if reason:
            return {**missing, "reason": {"request_route": "request_mismatch", "rank_map": "rank_mismatch",
                                         "decode_commit": "decode_unconfirmed"}[reason], "role": "decode"}
        if unequal:
            if commitment is not None and commitment != collection_digest(collection):
                return missing
            calls = [{"rank": r["rank"], "calls": r["head_slice_calls"]} for r in prefill["ranks"] if "head_slice_calls" in r]
            gaps = (["prefill_slice_call"] if len(calls) != len(prefill["ranks"]) else [])
            return {**missing, "reason": "unequal_head_slices_unconfirmed", "prefill_slice_calls": calls,
                    "decode_committed_ranks": sorted(r["rank"] for r in decode["ranks"]),
                    "missing_evidence": gaps + ["source_target_head_ranges", "completed_slice_bytes", "received_slice_content"]}
        reviewed = next(r for r in review["scope"]["nodes"] if r["role"] == "prefill")
        required = prefill_state_requirements(reviewed["pd_state_manifest"], reviewed, nodes["prefill"]["gpu_ids"])
        destinations = {r["rank"]: r for r in decode["ranks"]}
        prefix = None
        writes = []
        receiver_ranks = []
        target_ranks = []
        bound_ranks = []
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
                receiver = destinations[rank].get("receiver_mr")
                if receiver:
                    receiver_ranks.append(rank)
                if observed.get("kv_target"):
                    target_ranks.append(rank)
                if receiver and observed.get("kv_target"):
                    if observed["kv_target"] != {k: receiver[k] for k in ("coverage_sha256", "bytes")}:
                        return {**missing, "reason": "rdma_target_mismatch", "role": "decode", "rank": rank}
                    bound_ranks.append(rank)
                writes.append(observed)
        if native:
            loaded = [role for role, receipt in (("prefill", prefill), ("decode", decode)) if "model_elf_sha256" in receipt]
            return {**missing, "reason": "rdma_request_evidence_missing", "application_content_ranks": len(writes),
                    "sender_work_requests": sum(row["work_requests"] for row in writes),
                    "sender_kv_bytes": sum(row["kv_bytes"] for row in writes),
                    "sender_state_bytes": sum(row["state_bytes"] for row in writes),
                    **({"receiver_mr_ranks": receiver_ranks} if receiver_ranks else {}),
                    **({"sender_kv_target_ranks": target_ranks} if target_ranks else {}),
                    **({"matched_receiver_mr_ranks": bound_ranks} if bound_ranks else {}),
                    **({"model_elf_roles": loaded} if loaded else {}),
                    "missing_evidence": ([] if len(loaded) == 2 else ["loaded_native_elf"]) + ["queue_vf_identity"]
                    + (["remote_write_range"] if len(target_ranks) != len(writes) else [])
                    + (["receiver_mr_generation"] if len(receiver_ranks) != len(writes) else [])
                    + (["state_write_target"] if any(row["state_bytes"] for row in writes) else [])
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
    return digest({key: collection[key] for key in ("run_id", "review_digest", "request_id", "http", "router_identity",
                                                     "prefill", "decode")})
