"""Route payload frames of *already admitted* PD streams between authenticated node channels.

Only the original owner control path may open or dial a connection. This component
has no socket, subprocess, file, host or address-selection API. Emit callbacks must
enqueue or write one frame with a bounded deadline; the site owns both transports.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import threading
import time

ROLES = ("prefill", "decode")
MAX_PACKET = 48 * 1024
BLOCK = 32768
MAX_ACTIVE = 256
MAX_IDS = 4096
MAX_BYTES = 64 * 1024**3
KINDS = {"ready", "data", "ack", "eof", "close"}


def _hex(value, size):
    return isinstance(value, str) and len(value) == size and bool(re.fullmatch("[0-9a-f]+", value))


def _encode(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False).encode("ascii")


def _pair(value):
    return type(value) is dict and set(value) == set(ROLES) and all(_hex(v, 64) for v in value.values())


def review_digest(*, run_id, challenge, recipes, role_evidence_sha256):
    if not _hex(run_id, 32) or not _hex(challenge, 32) or not _pair(recipes) or not _pair(role_evidence_sha256):
        raise ValueError("Incomplete peer data route review")
    if len(set(recipes.values())) != 2 or len(set(role_evidence_sha256.values())) != 2:
        raise ValueError("Expected independent role recipe and evidence digests")
    material = {"schema": 1, "data_path": "peer_ssh_stdio", "run_id": run_id, "challenge": challenge,
                "recipes": recipes, "role_evidence_sha256": role_evidence_sha256}
    return hashlib.sha256(_encode(material)).hexdigest()


def _length(frame):
    if type(frame) is not dict or frame.get("type") not in KINDS or not _hex(frame.get("id"), 32):
        raise ValueError("Invalid admitted payload frame")
    kind = frame["type"]
    fields = {"type", "id"}
    if kind in ("data", "ack"):
        fields.add("seq")
        if type(frame.get("seq")) is not int or not 0 <= frame["seq"] < 2**32:
            raise ValueError("Invalid payload sequence")
    if kind == "data":
        fields.add("data")
    if set(frame) != fields:
        raise ValueError("Unexpected admitted payload fields")
    if kind != "data":
        return 0
    data = frame["data"]
    if not isinstance(data, str) or not 4 <= len(data) <= 4*((BLOCK+2)//3):
        raise ValueError("Payload size exceeds the admitted frame")
    size = len(base64.b64decode(data, validate=True))
    if not 1 <= size <= BLOCK:
        raise ValueError("Invalid payload size")
    return size


class DirectStreams:
    """One role of one reviewed transfer round. Credit is one frame in either direction."""

    def __init__(self, emit_gateway, emit_peer, emit_owner, *, role, run_id, challenge, secret, recipes, deadline,
                 clock=time.time):
        if (role not in ROLES or not _hex(run_id, 32) or not _hex(challenge, 32) or type(secret) is not bytes
                or len(secret) != 32 or not _pair(recipes) or len(set(recipes.values())) != 2
                or any(not callable(f) for f in (emit_gateway, emit_peer, emit_owner, clock))
                or type(deadline) is not int or not 0 < deadline-clock() <= 14400):
            raise ValueError("Invalid run-bound peer data channel")
        self.role, self.peer = role, next(r for r in ROLES if r != role)
        self.run_id, self.challenge, self.recipes = run_id, challenge, dict(recipes)
        self.deadline, self.clock = deadline, clock
        self._secret = secret
        self._gateway, self._peer, self._owner = emit_gateway, emit_peer, emit_owner
        self._lock = threading.RLock()
        self._review = None
        self._active, self._used = {}, set()
        self._ports, self._check = {}, None
        self._closed = False
        self._sent = self._received = self._completed = self._aborted = 0
        self._timer = threading.Timer(deadline-clock(), self.close)
        self._timer.daemon = True
        self._timer.start()

    def activate(self, *, own_data_ports, peer_data_ports, control_ports, review_sha256, check_endpoint):
        def ports(items, maximum):
            if (type(items) not in (list, tuple, set, frozenset) or not 1 <= len(items) <= maximum
                    or any(type(p) is not int or not 1024 <= p <= 65535 for p in items)
                    or len(set(items)) != len(items)):
                raise ValueError("Invalid registered endpoint set")
            return frozenset(items)
        own, peer = ports(own_data_ports, 8), ports(peer_data_ports, 8)
        reserved = ports(control_ports, 64) | {32002}
        if (len(own) != len(peer) or (own | peer) & reserved or not callable(check_endpoint)
                or not _hex(review_sha256, 64)):
            raise ValueError("Peer data ports conflict with the registered scope")
        with self._lock:
            self._live()
            if self._review is not None:
                raise ValueError("The peer review is single-use")
            self._ports = {"source": peer, "destination": own}
            self._check, self._review = check_endpoint, review_sha256

    def _live(self):
        if self._closed or self.clock() >= self.deadline:
            self.close()
            raise ValueError("Peer data lease expired or closed")

    def _eligible(self, side, port, frame):
        if self._review is None or type(port) is not int or port not in self._ports[side]:
            return False
        try:
            return self._check(side, port, dict(frame)) is True
        except (OSError, ValueError, TypeError, KeyError):
            return False

    def _begin(self, ident, origin, port):
        if not _hex(ident, 32) or ident in self._used or len(self._active) >= MAX_ACTIVE or len(self._used) >= MAX_IDS:
            raise ValueError("Reused peer data identity or stream budget exceeded")
        self._used.add(ident)
        self._active[ident] = {"origin": origin, "port": port, "ready": False, "pending": None,
                               "tx_seq": 0, "rx_seq": 0, "tx_ack": 0, "rx_ack": 0,
                               "tx_eof": False, "rx_eof": False}

    def _send(self, frame):
        body = {"type": "pd_peer_data_v1", "run_id": self.run_id, "challenge": self.challenge, "role": self.role,
                "review_sha256": self._review, "frame": frame}
        self._peer({**body, "mac": hmac.digest(self._secret, _encode(body), "sha256").hex()})

    def _end(self, ident, completed=False):
        if self._active.pop(ident, None) is not None:
            if completed:
                self._completed += 1
            else:
                self._aborted += 1

    def _payload(self, frame, outgoing):
        size = _length(frame)
        ident, kind = frame["id"], frame["type"]
        state = self._active.get(ident)
        if state is None or kind == "ready":
            raise ValueError("Payload requires a currently admitted stream")
        if not state["ready"]:
            if outgoing and kind == "close":
                self._owner({"type": "close", "id": ident})
                self._end(ident)
                return
            if not outgoing or state["pending"] is not None or kind not in {"data", "eof"}:
                raise ValueError("Unexpected frame before bilateral admission")
            state["pending"] = dict(frame)
            return
        side, other = ("tx", "rx") if outgoing else ("rx", "tx")
        seq, ack, eof = side+"_seq", side+"_ack", side+"_eof"
        if kind == "data":
            if state[eof] or state[seq] != state[ack] or state[seq] != frame["seq"]:
                raise ValueError("Out-of-order or uncredited peer payload")
            if self._sent + self._received + size > MAX_BYTES:
                raise ValueError("Peer data round exceeded its byte budget")
            state[seq] += 1
        elif kind == "ack":
            seq, ack = other+"_seq", other+"_ack"
            if state[seq] != state[ack]+1 or state[ack] != frame["seq"]:
                raise ValueError("Invalid peer payload acknowledgement")
            state[ack] += 1
        elif kind == "eof":
            if state[eof] or state[seq] != state[ack]:
                raise ValueError("Premature or repeated peer EOF")
            state[eof] = True
        if outgoing:
            self._send(frame)
            self._sent += size
        else:
            self._gateway(frame)
            self._received += size
        if kind == "close":
            self._end(ident)
        elif state["tx_eof"] and state["rx_eof"]:
            self._end(ident, completed=True)

    def from_gateway(self, frame):
        """Route a local gateway event; a new stream always asks its original owner to open it."""
        with self._lock:
            self._live()
            kind, ident = frame.get("type"), frame.get("id")
            if kind == "peer_data_connected":
                state = self._active.get(ident)
                if (not state or state["origin"] or state["ready"] or frame.get("port") != state["port"]
                        or set(frame) not in ({"type","id","port"}, {"type","id","port","source_port"})):
                    raise ValueError("Unmatched local destination confirmation")
                if not self._eligible("destination", state["port"], frame):
                    self._gateway({"type":"close","id":ident})
                    self._owner({"type":"close","id":ident})
                    self._end(ident)
                    return
                self._send({"type": "ready", "id": ident})
                self._activate_stream(ident)
            elif kind == "open":
                if not _hex(ident, 32) or ident in self._used:
                    raise ValueError("Invalid or reused gateway open identity")
                clean = {k: v for k, v in frame.items() if k != "source_port"}
                if set(clean) != {"type", "port", "id"}:
                    raise ValueError("Unrecognized gateway open metadata")
                if self._eligible("source", frame.get("port"), frame):
                    self._begin(ident, True, frame["port"])
                    clean["peer_data_review"] = self._review
                self._owner(clean)
            elif isinstance(ident, str) and ident in self._used and kind in KINDS:
                if ident in self._active:
                    self._payload(frame, True)
                elif kind not in {"close", "eof"}:
                    raise ValueError("Data after the registered stream closed")
            else:
                self._owner(frame)

    def from_owner(self, frame):
        """Only the original, authenticated owner can request a dial. The peer cannot."""
        with self._lock:
            self._live()
            kind, ident = frame.get("type"), frame.get("id")
            if kind == "dial" and "peer_data_review" in frame:
                if (set(frame) != {"type", "port", "id", "peer_data_review"} or not _hex(ident, 32)
                        or ident in self._used):
                    raise ValueError("Invalid admitted owner dial")
                if (not self._review or frame["peer_data_review"] != self._review
                        or not self._eligible("destination", frame["port"], frame)):
                    self._owner({"type": "close", "id": ident})
                    return
                self._begin(ident, False, frame["port"])
                self._gateway({"type": "dial", "id": ident, "port": frame["port"], "peer_data_checked": True})
            elif kind == "dial" and "peer_data_checked" in frame:
                raise ValueError("A remote command cannot manufacture a local admission")
            elif isinstance(ident, str) and ident in self._used:
                if kind != "close":
                    raise ValueError("Owner payload conflicts with a peer data stream")
                if ident in self._active:
                    self._gateway({"type": "close", "id": ident})
                    self._end(ident)
            else:
                self._gateway(frame)

    def _activate_stream(self, ident):
        state = self._active[ident]
        state["ready"] = True
        pending, state["pending"] = state["pending"], None
        if pending is not None:
            self._payload(pending, True)

    def from_peer(self, packet):
        """Accept only authenticated data/credit events for an ID already admitted locally."""
        with self._lock:
            self._live()
            if (not self._review or type(packet) is not dict
                    or set(packet) != {"type", "run_id", "challenge", "role", "review_sha256", "frame", "mac"}
                    or packet["type"] != "pd_peer_data_v1" or packet["run_id"] != self.run_id or packet["role"] != self.peer
                    or packet["challenge"] != self.challenge or packet["review_sha256"] != self._review or not _hex(packet["mac"], 64)):
                raise ValueError("Unreviewed peer data envelope")
            frame = packet["frame"]
            _length(frame)  # Bound all content before hashing. No addresses or control operations.
            signed = _encode({k: v for k,v in packet.items() if k != "mac"})
            if len(signed) + 80 > MAX_PACKET or not hmac.compare_digest(packet["mac"], hmac.digest(self._secret, signed, "sha256").hex()):
                raise ValueError("Peer data envelope authentication failed")
            ident = frame["id"]
            state = self._active.get(ident)
            if not state:
                if ident in self._used and frame["type"] == "close":
                    return
                raise ValueError("Peer cannot establish a new stream")
            if frame["type"] == "ready":
                if not state["origin"] or state["ready"]:
                    raise ValueError("Unexpected peer stream admission")
                self._activate_stream(ident)
            else:
                self._payload(frame, False)

    def close(self):
        with self._lock:
            if self._closed:
                return self.stats()
            self._closed = True
            self._timer.cancel()
            ids = list(self._active)
            self._aborted += len(ids)
            self._active.clear()
            self._secret = b""
            for ident in ids:
                try:
                    self._gateway({"type": "close", "id": ident})
                except (ValueError, OSError):
                    continue
            return self.stats()

    def stats(self):
        with self._lock:
            return {"schema": 1, "data_path": "peer_ssh_stdio", "run_id": self.run_id, "challenge": self.challenge,
                    "role": self.role, "recipe_sha256": self.recipes[self.role], "peer_recipe_sha256": self.recipes[self.peer],
                    "review_sha256": self._review, "bytes_sent": self._sent, "bytes_received": self._received,
                    "streams_opened": len(self._used), "streams_completed": self._completed, "streams_aborted": self._aborted,
                    "active_streams": len(self._active), "closed": self._closed, "deadline": self.deadline}
