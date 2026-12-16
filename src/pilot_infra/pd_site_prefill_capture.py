"""Record request-scoped Prefill diagnostics from the site-owned credentialed socket."""

import hashlib
import json
import math
import re
import time

from .pd_site_capture import _SiteCapture, _write_once
from .pd_site_decode import verify_sender_watermarks
from .pd_site_prefill import (
    FULL_TRANSFER_SOURCES,
    PAGED_SLICE_SOURCES,
    PREFILL_CANDIDATE,
    RANKED_SLICE_SOURCES,
    RDMA_SOURCES,
    SINGLE_CHUNK_SOURCES,
    SLICE_SOURCES,
    SLICE_VERSIONS,
    TOKEN_SLICE_SOURCES,
    _sequence_contiguous,
    inspect_site_prefill,
)
from .rdma_topology import sender_vf_profile


def _observed_request(frozen, packets):
    route_pid, ranks, uid = frozen["route_pid"], frozen["rank_pids"], frozen["engine_uid"]
    marker = frozen["acceptance_probe_id"]
    route_events, rank_packets = [], []
    for packet in packets:
        event, pid = packet["event"], packet["pid"]
        if packet["uid"] != uid or pid not in [route_pid, *ranks]:
            raise ValueError("Foreign Prefill producer")
        if "seq" in event:
            raise ValueError("Unexpected self-reported Prefill sequence")
        event = {**event, "seq": packet["sequence"]}
        if pid == route_pid:
            if (set(event) != {"seq", "kind", "room", "path", "marker"} or event["kind"] != "route"
                    or type(event["room"]) is not int or event["room"] <= 0 or type(event["path"]) is not str):
                raise ValueError("Invalid Prefill API route observation")
            route_events.append(event)
        else:
            rank_packets.append({**packet, "event": event})
    routes = [e for e in route_events if e["marker"] == marker]
    if (len(routes) != 1 or routes[0]["path"] != "/v1/chat/completions" or not _sequence_contiguous(route_events)
            or sum(e["room"] == routes[0]["room"] for e in route_events) != 1):
        raise ValueError("Missing or ambiguous Prefill request route")
    room = routes[0]["room"]
    bindings = {}
    for packet in rank_packets:
        event = packet["event"]
        if event["kind"] != "request_binding" or event["room"] != room:
            continue
        rank = ranks.index(packet["pid"])
        if (rank in bindings or type(event.get("rank")) is not int or event["rank"] != rank
                or type(event.get("logical_gpu")) is not int or event["logical_gpu"] != rank
                or event.get("fake") is not False or type(event.get("rid")) is not str
                or not event["rid"].strip() or len(event["rid"]) > 128):
            raise ValueError("Invalid Prefill request-to-rank binding")
        bindings[rank] = event["rid"]
    if set(bindings) != set(range(len(ranks))) or len(set(bindings.values())) != 1:
        raise ValueError("Missing or conflicting original Prefill engine request IDs")
    for pid in ranks:
        if not _sequence_contiguous([p["event"] for p in rank_packets if p["pid"] == pid]):
            raise ValueError("Gap in original Prefill rank sequence")
    return room, bindings[0], rank_packets


def prefill_capture_sources(reviewed):
    if reviewed is not None:
        return (reviewed,) if reviewed in (*SLICE_VERSIONS, RANKED_SLICE_SOURCES) else ()
    return PREFILL_CANDIDATE, SLICE_SOURCES, PAGED_SLICE_SOURCES, TOKEN_SLICE_SOURCES, RDMA_SOURCES


class SitePrefillCapture(_SiteCapture):
    role = "prefill"
    sources = PREFILL_CANDIDATE
    counters = True

    def arm(self, frozen):
        with self.lock:
            if self.frozen is not None or frozen.get("loaded_sources") not in prefill_capture_sources(frozen.get("head_slice_sources")):
                raise ValueError("Original Prefill source generation is unavailable")
            self.sources = dict(frozen["loaded_sources"])
            super().arm(frozen)

    def collect_diagnostic(self, request, *, window=None):
        """Verify all enrolled sender slots independently before correlating the request."""
        with self.lock:
            if self.closed or self.thread is None:
                raise ValueError("Original Prefill diagnostic interval is unavailable")
            until = request.get("expires_at")
            concurrent = window is not None
            marker = window["request_id"] if concurrent else self.marker
            destination = self.folder / ("online-" + marker) if concurrent else self.window_folder
            if (request.get("protocol") != "pilot-pd-site-v1" or request.get("scope") != self.scope
                    or request.get("action") != "collect" or type(request.get("nonce")) is not str
                    or not re.fullmatch(r"[a-f0-9]{32}", request["nonce"]) or type(until) not in (float, int)
                    or not math.isfinite(until) or until <= time.time()
                    or request.get("body") != {"request_id": marker, "engine_identity": self.frozen["engine_identity"]}):
                raise ValueError("Foreign request cannot seal the Prefill capture")
            private = {"scope": self.scope, "request_id": marker, "engine_identity": self.frozen["engine_identity"],
                       "source_sha256": self.sources, "formal_acceptance": False, "producer_tail_verified": False}
            try:
                if window is None:
                    window = self._seal(self.frozen, marker)
                private.update(watermarks=window["watermarks"], packet_count=len(window["packets"]))
                verify_sender_watermarks(self.frozen, window["packets"], window["watermarks"])
                private["producer_tail_verified"] = True
                binding = {**self.frozen, "acceptance_probe_id": marker}
                room, rid, packets = _observed_request(binding, window["packets"])
                diagnostic = inspect_site_prefill(binding, room, lambda *_: {**window, "room": room, "packets": packets})
                diagnostic["missing_evidence"].remove("request_marker_and_engine_rid")
                diagnostic["missing_evidence"].remove("sealed_producer_watermarks")
                if time.time() >= min(until, self.lease):
                    raise TimeoutError("Prefill diagnostic expired")
                private.update(status="observed", engine_request_id=rid,
                               packets_sha256=window["trace_sha256"] if concurrent else diagnostic_digest(window["packets"]), diagnostic=diagnostic)
                if "model_elf_sha256" in window:
                    if (self.sources != RDMA_SOURCES or window["model_elf_sha256"] != self.frozen.get("native_elf_sha256")
                            or not isinstance(window["model_elf_sha256"], str) or not re.fullmatch("[0-9a-f]{64}", window["model_elf_sha256"])):
                        raise ValueError("Prefill process evidence differs from the prelaunch library pin")
                    private["model_elf_sha256"] = window["model_elf_sha256"]
                    if "sender_vf" in window:
                        if window["sender_vf"] != sender_vf_profile(self.frozen.get("rdma_sender_vf")):
                            raise ValueError("Sender VF differs from its original enrollment")
                        private["sender_vf"] = window["sender_vf"]
            except (ValueError, TimeoutError, KeyError, TypeError, OSError):
                private["status"] = "unconfirmed"
            finally:
                if not concurrent:
                    self.finish()
            _write_once(destination, "diagnostic.json", private, reserve=self._reserve_bytes if concurrent else None)
            # Written last. A crash before publication leaves an incomplete capture,
            # including when all diagnostic fields have already reached disk.
            _write_once(destination, "diagnostic-seal.json", {
                "diagnostic_sha256": diagnostic_digest(private), "gpu_ids": self.frozen["gpu_ids"],
            }, reserve=self._reserve_bytes if concurrent else None)
            return private


def diagnostic_digest(record):
    data = json.dumps(record, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()
    return hashlib.sha256(data).hexdigest()


def diagnostic_receipt(record):
    """Expose bounded facts for this request; complete event details remain in the private archive."""
    diagnostic = record.get("diagnostic") or {}
    fields = ("rank", "gpu_id", "complete_direct_kv", "reviewed_state_slots_covered", "observed_sync_aux", "aux_tcp_sends")
    rows = [{k: row[k] for k in fields} for row in diagnostic.get("rank_diagnostics", [])]
    pins = record.get("source_sha256")
    sliced = pins in (*SLICE_VERSIONS, RANKED_SLICE_SOURCES)
    if (sliced or pins in (PREFILL_CANDIDATE, RDMA_SOURCES, FULL_TRANSFER_SOURCES, SINGLE_CHUNK_SOURCES)) and record.get("producer_tail_verified") is True:
        for item, row in zip(rows, diagnostic.get("rank_diagnostics", []), strict=True):
            if (pins == SINGLE_CHUNK_SOURCES and ("chunk_count" in row or len(row.get("chunks", [])) > 1)
                    or not sliced and pins not in (PREFILL_CANDIDATE, RDMA_SOURCES) and "reused_prefix" in row):
                item["transfer_blocker"] = "prefill_content_unverified"
            else:
                item.update({k: row[k] for k in ("transfer_source", "destination_location_sha256", "transfer_blocker", "chunk_count", "reused_prefix") if k in row})
            if pins == RDMA_SOURCES:
                item["rdma_calls"] = row["rdma_calls"]
            elif (sliced or pins == PREFILL_CANDIDATE) and record.get("status") == "observed":
                calls = sum(chunk.get("events", []).count("slice") for chunk in row.get("chunks", []))
                if 0 < calls <= 8192:
                    item["head_slice_calls"] = calls
                    if sliced and row.get("completed_slices"):
                        item["completed_slices"] = row["completed_slices"]
    return {"engine_identity": record["engine_identity"], "diagnostic": {
        "schema": 1, "scope": record["scope"], "status": record["status"], "request_id": record["request_id"],
        "producer_tail_verified": record["producer_tail_verified"], "diagnostic_sha256": diagnostic_digest(record),
        "route": ({"marker_source": "user", "observed_marker": record["request_id"], "path": "/v1/chat/completions",
                   "bootstrap_room": diagnostic["bootstrap_room"]} if diagnostic else None),
        "engine_request_id": record.get("engine_request_id"), "ranks": rows,
        **({"model_elf_sha256": record["model_elf_sha256"]} if pins == RDMA_SOURCES and record.get("status") == "observed"
           and "model_elf_sha256" in record else {}),
        **({"sender_vf": record["sender_vf"]} if pins == RDMA_SOURCES and record.get("status") == "observed"
           and "model_elf_sha256" in record and "sender_vf" in record else {})}}
