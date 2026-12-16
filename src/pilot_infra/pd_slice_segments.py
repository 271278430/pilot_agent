import hashlib
import re


def _sha(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def valid_segment_manifest(edge, width):
    parts = edge.get("segments")
    if (type(parts) is not list or not 2 <= len(parts) <= 32 or not _sha(edge.get("chunk_locations_sha256"))
            or edge["page_size"] not in (1, 2, 4) or not width < edge["target_tp"] or edge["heads"] % edge["target_tp"]
            or not {"payload_sha256", "target_layout_sha256", "aux_sends"} <= edge.keys()):
        return False
    location = hashlib.sha256()
    cursor = 0
    peer = None
    for part in parts:
        if (type(part) is not dict or set(part) != {"start", "stop", "completed_bytes", "source_location_sha256",
                                                    "destination_location_sha256", "peer_session_sha256"}
                or any(type(part[k]) is not int for k in ("start", "stop", "completed_bytes"))
                or part["start"] != cursor or not cursor < part["stop"] <= edge["pages"]
                or part["completed_bytes"] * edge["pages"] != (part["stop"] - cursor) * edge["completed_bytes"]
                or not _sha(part["source_location_sha256"]) or not _sha(part["peer_session_sha256"])
                or part["destination_location_sha256"] != edge["destination_location_sha256"]
                or peer is not None and part["peer_session_sha256"] != peer):
            return False
        peer = part["peer_session_sha256"]
        location.update(bytes.fromhex(part["source_location_sha256"]))
        cursor = part["stop"]
    return cursor == edge["pages"] and location.hexdigest() == edge["chunk_locations_sha256"]


def _terminal_sends(events, room, rank, target, width):
    from .pd_site_prefill import _component_event, _tcp_sends

    if ([event["kind"] for event in events[:2]] != ["state_layout", "state_skipped"]
            or events[0].get("types") != [] or any(not e["kind"].startswith("aux_") for e in events[2:])
            or any((e.get("target_rank"), e.get("target_tp")) != (target, width) or "source_rank" in e
                   for e in events[2:] if e["kind"] == "aux_tcp_send")):
        return []
    sends = _tcp_sends([_component_event(event) for event in events[2:]], room, rank)
    return [{**frame, "rank": target} for frame in sends]


def completed_segments(events, schedules, binding, sample, room, rank, width):
    from .pd_site_content import valid_content
    from .pd_site_prefill import request_slice_hashes, valid_head_transfer

    summary = sample.get("summary")
    payload = sample.get("head_slices")
    if (not 2 <= len(schedules) <= 32 or binding is not events[0] or binding.get("fake") is not False
            or sample.get("rid") != binding.get("rid") or not _sha(sample.get("location_sha256"))
            or not _sha(sample.get("chunk_locations_sha256")) or not valid_content(summary) or summary["state_buffers"]
            or "reused_prefix" in sample or not schedules[-2]["seq"] < sample["seq"] < schedules[-1]["seq"]
            or type(payload) is not dict or not {"target_tp", "payloads", "target_layout_sha256"} <= payload.keys()
            or not _sha(payload["target_layout_sha256"]) or type(payload["target_tp"]) is not int
            or not width < payload["target_tp"] <= 8 or payload["target_tp"] % width or type(payload["payloads"]) is not dict):
        return []
    fanout = payload["target_tp"] // width
    targets = range(rank * fanout, (rank + 1) * fanout)
    if set(payload["payloads"]) != {str(t) for t in targets} or not all(_sha(v) for v in payload["payloads"].values()):
        return []
    fields = set(payload) - {"target_tp", "payloads", "target_layout_sha256"}
    if fields and fields != {"input_tokens", "request_payloads"}:
        return []
    logical = request_slice_hashes(payload, rank, width) if fields else {}
    if fields and not logical:
        return []
    windows = {}
    cursor = 0
    for schedule in schedules:
        stop = schedule["stop"]
        if (type(stop) is not int or type(schedule["start"]) is not int or schedule["start"] != cursor
                or not cursor < stop <= summary["pages"] or schedule["should_skip"] is not False
                or schedule["step"] not in (None, 1) or schedule["final"] is not (stop == summary["pages"])):
            return []
        windows[cursor, stop, schedule["step"], schedule["final"]] = []
        cursor = stop
    if cursor != summary["pages"]:
        return []
    for event in events:
        if event["kind"] in {"request_binding", "expected_content"}:
            continue
        interval = tuple(event[k] for k in ("start", "stop", "step", "final"))
        if interval not in windows:
            return []
        windows[interval].append(event)
    packets = {t: [] for t in targets}
    edges = {}
    last_return = {}
    for (start, stop, _, final), window in windows.items():
        if not window or window[0]["kind"] != "schedule":
            return []
        peers = set()
        pos = 1
        while pos < len(window):
            if ([e["kind"] for e in window[pos:pos + 3]] != ["peer", "slice", "slice_complete"]
                    or window[pos].get("dummy") is not False):
                return []
            raw = window[pos + 2].get("transfer")
            if type(raw) is not dict or not _sha(raw.get("peer_session_sha256")):
                return []
            part = {k: v for k, v in raw.items() if k != "peer_session_sha256"}
            if (set(part) != {"target", "target_tp", "heads", "head_start", "head_end", "pages", "page_size", "buffers",
                              "head_bytes", "completed_bytes", "source_location_sha256", "destination_location_sha256"}
                    or not valid_head_transfer(part, rank, width) or part["target_tp"] != payload["target_tp"]
                    or part["target"] not in targets or part["target"] in peers or part["pages"] != stop - start
                    or part["page_size"] not in (1, 2, 4) or bool(logical) != (part["page_size"] > 1)
                    or part["heads"] % payload["target_tp"] or part["buffers"] != summary["kv_buffers"]
                    or summary["pages"] * part["page_size"] * part["buffers"] * part["head_bytes"] * (part["heads"] // width) != summary["kv_bytes"]):
                return []
            target = part["target"]
            if last_return.get(target, -1) >= window[pos]["seq"]:
                return []
            last_return[target] = window[pos + 2]["seq"]
            peers.add(target)
            fixed = {k: v for k, v in part.items() if k not in {"pages", "completed_bytes", "source_location_sha256"}}
            if edges.setdefault(target, fixed) != fixed:
                return []
            packets[target].append({"start": start, "stop": stop, **{k: raw[k] for k in (
                "completed_bytes", "source_location_sha256", "destination_location_sha256", "peer_session_sha256")}})
            pos += 3
            if final:
                end = next((i for i in range(pos, len(window)) if window[i]["kind"] == "peer"), len(window))
                sends = _terminal_sends(window[pos:end], room, rank, target, payload["target_tp"])
                if not sends:
                    return []
                edges[target] = {**fixed, "aux_sends": sends}
                pos = end
        if peers != set(targets):
            return []
    result = []
    for target in targets:
        parts = packets[target]
        edge = {**edges[target], "pages": summary["pages"], "source_location_sha256": sample["location_sha256"],
                "completed_bytes": sum(part["completed_bytes"] for part in parts), "payload_sha256": payload["payloads"][str(target)],
                "target_layout_sha256": payload["target_layout_sha256"], "segments": parts,
                "chunk_locations_sha256": sample["chunk_locations_sha256"],
                **({"input_tokens": payload["input_tokens"], "request_payload_sha256": logical[target]} if logical else {})}
        if not valid_head_transfer(edge, rank, width):
            return []
        result.append(edge)
    if len({edge["segments"][0]["peer_session_sha256"] for edge in result}) != fanout:
        return []
    return result
