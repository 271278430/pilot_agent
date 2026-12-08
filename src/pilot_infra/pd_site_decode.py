"""Opt-in SGLang Decode observations for one verified TP-only site engine."""

import array
import hashlib
import inspect
import json
import math
import os
import re
import socket
import struct
import time

from . import pd_site_aux
from .pd_site_runtime import observe_runtime, validate_watch

CHAT = "srt/entrypoints/openai/serving_chat.py"
DECODE = "srt/disaggregation/decode.py"
ORIGINAL = {
    CHAT: "d6e07a37ca4008981a90bb31ee7e36bd4d765028e0f62542ae700eb57387e4d6",
    DECODE: "825b7b0e0570bb3185a0e5a3be46f84f1c3ad3982745442dc2f7f16588bfc225",
}
CANDIDATE = {
    CHAT: "3bf788dcd4b269ac0ee466954c94f0a7440c0cdc2496bd1bcad31150697ec425",
    DECODE: "5823c7da9b23f1ec645ad035ba20abb4067df4ed5ad8d772a10c864320fe035d",
}
AUX_SOURCES = {**CANDIDATE, pd_site_aux.CONNECTOR: pd_site_aux.RECEIVER_PIN,
               pd_site_aux.CODEC: pd_site_aux.ORIGINAL_CODEC}


def _pilot_emit_site_decode(slot, event):
    """An observer failure must never throw into the running model."""
    page = lock = key = None
    acquired = False
    try:
        import json
        import mmap
        import os
        import socket
        import stat
        import threading
        if slot not in ("route", "rank-0", "rank-1", "rank-2", "rank-3", "rank-4", "rank-5", "rank-6", "rank-7"):
            return
        key = (os.getpid(), slot)
        if key not in _pilot_site_pages:
            fd = os.open("/run/pilot-pd-evidence/" + slot, os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_size != 16:
                    raise ValueError
                pair = mmap.mmap(fd, 16), threading.Lock()
            finally:
                os.close(fd)
            _pilot_site_pages.setdefault(key, pair)
        page, lock = _pilot_site_pages[key]
        if page[0] != 1:
            return
        if key in _pilot_site_loss:
            page[1] = 1
        acquired = lock.acquire(blocking=False)
        if not acquired:
            page[1] = 1
            return
        page[2] = 1
        if page[0] != 1:
            return
        sequence = int.from_bytes(page[8:16], "big") + 1
        page[8:16] = sequence.to_bytes(8, "big")
        if event is None or sequence > 512:
            raise ValueError
        raw = json.dumps({"sequence": sequence, "event": event}, separators=(",", ":"), allow_nan=False).encode()
        if len(raw) > 2048:
            raise ValueError
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as stream:
            stream.setblocking(False)
            if stream.sendto(raw, "/run/pilot-pd-evidence/events.sock") != len(raw):
                raise OSError
    except Exception:
        if key is not None:
            _pilot_site_loss.add(key)
        if page is not None:
            page[1] = 1
    finally:
        if acquired:
            page[2] = 0
            lock.release()


_ROUTE = """        try:
            _pilot_marker = getattr(request, "user", None)
            _pilot_event = {"kind": "route", "room": request.bootstrap_room,
                "path": raw_request.url.path, "marker": _pilot_marker if isinstance(_pilot_marker, str)
                and __import__("re").fullmatch("[a-f0-9]{32}", _pilot_marker) else None}
        except Exception:
            _pilot_event = None
        _pilot_emit_site_decode("route", _pilot_event)
"""
_COMMIT = """        try:
            _pilot_event = {"kind": "committed", "room": expected_room,
                "metadata_room": actual_room, "rank": self.tp_rank, "logical_gpu": self.scheduler.ps.gpu_id,
                "rid": decode_req.req.rid, "output_committed": decode_req.req.output_ids[-1] == committed_output_id,
                "replayed": replayed_boundary, "fake": _is_fake_transfer(decode_req.req, self.scheduler.server_args),
                "aborted": isinstance(decode_req.req.finished_reason, FINISH_ABORT)
                or isinstance(getattr(decode_req.req, "to_finish", None), FINISH_ABORT)}
        except Exception:
            _pilot_event = None
        _pilot_emit_site_decode("rank-" + str(self.tp_rank), _pilot_event)
"""
_pilot_site_pages = {}
_pilot_site_loss = set()


def build_site_decode_sources(originals):
    """Generate two new task-owned files, refusing a different engine or an old trace candidate."""
    if (type(originals) is not dict or set(originals) != set(ORIGINAL)
            or any(not isinstance(s, str) or len(s) > 2_000_000 for s in originals.values())
            or {n: hashlib.sha256(s.encode()).hexdigest() for n, s in originals.items()} != ORIGINAL):
        raise ValueError("Unsupported original SGLang Decode source")
    chat_anchor = "        return adapted_request, request\n"
    commit = "        decode_req.req.time_stats.set_wait_queue_entry_time()\n"
    if originals[CHAT].count(chat_anchor) != 1 or originals[DECODE].count(commit) != 1:
        raise ValueError("Unexpected SGLang Decode commit or route location")
    hooks = {CHAT: (chat_anchor, _ROUTE + chat_anchor), DECODE: (commit, commit + _COMMIT)}
    sources = {}
    for path, (old, new) in hooks.items():
        source = (originals[path].replace(old, new, 1) + "\n\n_pilot_site_pages = {}\n_pilot_site_loss = set()\n\n"
                  + inspect.getsource(_pilot_emit_site_decode))
        if hashlib.sha256(source.encode()).hexdigest() != CANDIDATE[path]:
            raise ValueError("PD site Decode candidate differs from the published source pin")
        compile(source, path, "exec")
        sources[path] = source
    return sources


def read_engine_packet(receiver, *, sequenced=True):
    """Read one bounded Linux SOCK_DGRAM event with the sender identity supplied by the kernel."""
    if (receiver.family != socket.AF_UNIX or receiver.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_DGRAM
            or not receiver.getsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED)):
        raise ValueError("A dedicated credentialed Unix datagram receiver is required")
    raw, ancillary, flags, _ = receiver.recvmsg(2048, socket.CMSG_SPACE(12), socket.MSG_CMSG_CLOEXEC)
    credentials = []
    invalid = bool(flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC))
    for level, kind, data in ancillary:
        if level == socket.SOL_SOCKET and kind == socket.SCM_CREDENTIALS and len(data) == 12:
            credentials.append(struct.unpack("iII", data))
        else:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                fds = array.array("i")
                fds.frombytes(data[:len(data) // fds.itemsize * fds.itemsize])
                for fd in fds:
                    os.close(fd)
            invalid = True
    if invalid or len(credentials) != 1 or credentials[0][0] <= 0:
        raise ValueError("Unverified or truncated PD engine datagram")
    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("Duplicate PD event field")
        return result
    frame = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
    if not sequenced:
        if type(frame) is not dict or type(frame.get("seq")) is not int or frame["seq"] < 0:
            raise ValueError("Invalid Prefill diagnostic event")
        return {"pid": credentials[0][0], "uid": credentials[0][1], "event": frame}
    if (type(frame) is not dict or set(frame) != {"event", "sequence"} or type(frame["event"]) is not dict
            or type(frame["sequence"]) is not int or not 1 <= frame["sequence"] <= 512):
        raise ValueError("Invalid PD sender sequence or event")
    return {"pid": credentials[0][0], "uid": credentials[0][1], **frame}


def verify_sender_watermarks(frozen, packets, marks):
    slots = {frozen["route_pid"]: "route", **{pid: f"rank-{i}" for i, pid in enumerate(frozen["rank_pids"])}}
    counts = {slot: 0 for slot in slots.values()}
    for packet in packets:
        pid = packet.get("pid")
        if (type(pid) is not int or pid not in slots or type(packet.get("uid")) is not int
                or packet["uid"] != frozen["engine_uid"] or type(packet.get("sequence")) is not int
                or packet["sequence"] != counts[slots[pid]] + 1):
            raise ValueError("Unverified PD engine event credentials or sender sequence")
        counts[slots[pid]] += 1
    if type(marks) is not dict or set(marks) != set(counts):
        raise ValueError("Missing independent PD producer watermarks")
    for slot, count in counts.items():
        mark = marks[slot]
        if (type(mark) is not dict or set(mark) != {"attempts", "lost", "busy"}
                or type(mark["attempts"]) is not int or mark["attempts"] != count or count == 0
                or mark["lost"] is not False or mark["busy"] is not False):
            raise ValueError("PD sender reported a gap, failed delivery or unfinished event")


def collect_site_decode(request, lookup_run, read_window):
    """Assemble a sealed observer-owned capture. The RPC cannot supply events or process identities.

    Before the probe, the observer verifies the loaded source and physical card order,
    enrolls live process generations, and starts recording read_engine_packet() on an
    exclusive run socket. read_window(frozen, marker) returns only that complete
    interval after the marked request. Missing/truncated intervals must raise.
    """
    scope = request.get("scope") or {}
    body = request.get("body") or {}
    if (request.get("protocol") != "pilot-pd-site-v1" or request.get("action") != "collect"
            or not re.fullmatch(r"[a-f0-9]{32}", str(request.get("nonce", ""))) or scope.get("role") != "decode"
            or set(body) != {"request_id", "engine_identity"} or not isinstance(body["request_id"], str)
            or not re.fullmatch(r"[a-f0-9]{32}", body["request_id"])):
        raise ValueError("Invalid PD Decode collection request")
    frozen = lookup_run(scope["task_id"], scope["run_id"])
    if (not frozen or frozen["scope"] != scope or frozen["acceptance_probe_id"] != body["request_id"]
            or frozen["engine_identity"] != body["engine_identity"] or frozen["loaded_sources"] not in (CANDIDATE, AUX_SOURCES)):
        raise ValueError("PD Decode capture is outside the original instrumented engine")
    limits = [request.get("expires_at"), frozen.get("lease_deadline")]
    if any(type(t) not in (int, float) or not math.isfinite(t) or t <= time.time() for t in limits):
        raise ValueError("PD Decode capture deadline is invalid or expired")
    watch, role_pid = frozen["engine_watch"], frozen["route_pid"]
    validate_watch(watch)
    gpus, pids = frozen["gpu_ids"], frozen["rank_pids"]
    if (type(gpus) is not list or not 1 <= len(gpus) <= 8
            or any(type(i) is not int or not 0 <= i <= 127 for i in gpus) or len(set(gpus)) != len(gpus)
            or type(pids) is not list or len(pids) != len(gpus) or any(type(i) is not int for i in pids)
            or len(set(pids)) != len(pids) or type(role_pid) is not int or type(frozen["engine_uid"]) is not int
            or role_pid in pids or {role_pid, *pids} != set(watch["role_pids"])
            or type(frozen["parallel"]) is not dict or any(type(v) is not int for v in frozen["parallel"].values())
            or frozen["parallel"] != {"tp": len(gpus), "dp": 1, "pp": 1}):
        raise ValueError("PD Decode collection requires an observed TP-only device and process map")
    identity = observe_runtime(watch, frozen["engine_netns"])
    if identity != frozen["engine_identity"]:
        raise ValueError("Original PD engine generation changed")
    window = read_window(frozen, body["request_id"])
    if (window.get("engine_identity") != identity
            or window.get("scope") != scope or window.get("request_id") != body["request_id"]
            or window.get("complete") is not True or type(window.get("packets")) is not list
            or not 1 <= len(window["packets"]) <= 512 or observe_runtime(watch, frozen["engine_netns"]) != identity):
        raise ValueError("PD engine capture interval or process generation changed")
    routes, commits, writes = [], [], []
    verify_sender_watermarks(frozen, window["packets"], window.get("watermarks"))
    for packet in window["packets"]:
        event, pid = packet["event"], packet["pid"]
        if event.get("kind") == "route" and pid == role_pid and set(event) == {"kind", "marker", "room", "path"}:
            routes.append(event)
        elif (event.get("kind") == "committed" and pid in pids and set(event) == {
                "kind", "room", "metadata_room", "rank", "logical_gpu", "rid", "output_committed", "replayed", "fake", "aborted"}):
            commits.append((pids.index(pid), event))
        elif event.get("kind") == "aux_tcp_written" and pid in pids and frozen["loaded_sources"] == AUX_SOURCES:
            writes.append(pd_site_aux.received_buffer(event, pids.index(pid)))
        else:
            raise ValueError("PD event did not come from its original role process")
    marker = body["request_id"]
    matched = [e for e in routes if e["marker"] == marker]
    if (len(matched) != 1 or matched[0]["path"] != "/v1/chat/completions" or type(matched[0]["room"]) is not int
            or matched[0]["room"] <= 0 or sum(e["room"] == matched[0]["room"] for e in routes) != 1):
        raise ValueError("PD Decode request does not have a unique observed route")
    room = matched[0]["room"]
    common = {k: scope[k] for k in ("run_id", "review_digest", "server_id", "node_identity")}
    route = {**common, "role": "decode", "path": matched[0]["path"], "observed_marker": marker,
             "marker_source": "user", "bootstrap_room": room}
    ranks = {}
    for rank, event in commits:
        if event["room"] != room:
            continue
        if (rank in ranks or any(type(event[k]) is not int for k in ("rank", "logical_gpu", "room", "metadata_room"))
                or event["rank"] != rank or event["logical_gpu"] != rank or event["metadata_room"] != room
                or event["fake"] is not False or event["aborted"] is not False or event["replayed"] is not False
                or event["output_committed"] is not True
                or not isinstance(event["rid"], str) or not 1 <= len(event["rid"]) <= 128 or not event["rid"].strip()):
            raise ValueError("PD Decode commit lacks the original rank, output or metadata")
        ranks[rank] = {**common, "bootstrap_room": room, "request_id": marker, "rank": rank, "gpu_id": gpus[rank],
                       "engine_request_id": event["rid"], "status": "committed", "transfer_kind": "kv",
                       "metadata_valid": event["metadata_room"] == room, "fake": event["fake"], "aborted": event["aborted"]}
    if set(ranks) != set(range(len(gpus))) or len({r["engine_request_id"] for r in ranks.values()}) != 1:
        raise ValueError("PD Decode commits are incomplete or refer to different requests")
    if time.time() >= min(limits):
        raise TimeoutError("PD Decode collection expired")
    result = {"engine_identity": identity, "route": route, "ranks": [ranks[i] for i in range(len(gpus))]}
    if frozen["loaded_sources"] == AUX_SOURCES:
        result["aux_tcp_writes"] = [event for event in writes if event["room"] == room]
    return result
