"""Ordered, bounded data frames for an authenticated PD channel.

The site gateway owns connected sockets, endpoint admission, lane authentication and
the run deadline. Both ends of a lane must use the same reviewed window size.
"""

import base64
import binascii
import math
import re
import select
import socket
import threading
import time
from collections import deque

FRAME_BYTES = 32768
MAX_WINDOW_FRAMES = 16
MAX_LANE_PAYLOAD_BYTES = 64 * 1024**2


class WindowedRelay:
    """Relay already-connected sockets, granting credit after ordered socket delivery."""

    def __init__(self, emit, max_connections=64, max_streams=4096, *, window_frames=1, ack_timeout=60):
        if (not callable(emit) or type(max_connections) is not int or not 1 <= max_connections <= 256
                or type(max_streams) is not int or not max_connections <= max_streams <= 65536
                or type(window_frames) is not int or not 1 <= window_frames <= MAX_WINDOW_FRAMES
                or max_connections * window_frames * FRAME_BYTES > MAX_LANE_PAYLOAD_BYTES
                or type(ack_timeout) not in (int, float) or not math.isfinite(ack_timeout)
                or not 0 < ack_timeout <= 300):
            raise ValueError("Invalid relay configuration")
        self.emit_frame = emit
        self.max_connections = max_connections
        self.max_streams = max_streams
        self.window_frames = window_frames
        self.ack_timeout = ack_timeout
        self.lock = threading.Lock()
        self.output_lock = threading.Lock()
        self.closed = threading.Event()
        self.connections = {}
        self.used_ids = set()

    def _emit(self, frame):
        # The transport writes one complete frame, with its own bounded I/O deadline.
        with self.output_lock:
            if not self.closed.is_set():
                try:
                    self.emit_frame(frame)
                except Exception:
                    self.close()
                    raise

    @staticmethod
    def _identity(value):
        if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{32}", value):
            raise ValueError("Invalid relay connection identity")
        return value

    def attach(self, connection_id, conn, *, on_registered=None):
        """Take ownership on registration. An optional callback announces the ID before socket reads."""
        connection_id = self._identity(connection_id)
        if not isinstance(conn, socket.socket) or (on_registered is not None and not callable(on_registered)):
            raise ValueError("Relay requires a connected socket and a valid registration callback")
        with self.lock:
            if (self.closed.is_set() or connection_id in self.used_ids
                    or len(self.connections) >= self.max_connections or len(self.used_ids) >= self.max_streams):
                raise ValueError("Relay closed, reused identity or connection limit reached")
            self.used_ids.add(connection_id)
            self.connections[connection_id] = {
                "socket": conn, "next_in": 0, "next_out": 0, "next_ack": 0, "pending": deque(), "incoming": deque(),
                "credit": threading.Condition(self.lock), "delivering": False, "local_eof": False, "peer_eof": False,
            }
        try:
            if on_registered is not None:
                on_registered()
            threading.Thread(target=self._read, args=(connection_id, conn), daemon=True).start()
        except Exception:
            self.close()
            raise

    def _drop(self, connection_id):
        with self.lock:
            state = self.connections.pop(connection_id, None)
            if not state:
                return False
            state["incoming"].clear()
            state["pending"].clear()
            state["credit"].notify()
        try:
            state["socket"].shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        state["socket"].close()
        return True

    def _abort(self, connection_id):
        if self._drop(connection_id):
            self._emit({"type": "close", "id": connection_id})

    def _half_close(self, connection_id, side):
        with self.lock:
            state = self.connections.get(connection_id)
            if not state:
                return
            state[side] = True
            finished = state["local_eof"] and state["peer_eof"]
        if finished:
            self._drop(connection_id)

    def _read(self, connection_id, conn):
        eof = False
        try:
            while not self.closed.is_set():
                with self.lock:
                    state = self.connections.get(connection_id)
                    if not state:
                        return
                    pending = state["pending"]
                    wait = pending[0] + self.ack_timeout - time.monotonic() if pending else None
                    if wait is not None and wait <= 0:
                        raise TimeoutError("Relay acknowledgement expired")
                    if len(pending) == self.window_frames or (eof and pending):
                        state["credit"].wait(wait)
                        continue
                if eof:
                    self._emit({"type": "eof", "id": connection_id})
                    self._half_close(connection_id, "local_eof")
                    return
                # A partially filled window must still expire if the local writer goes silent.
                if wait is not None and not select.select([conn], [], [], wait)[0]:
                    continue
                data = conn.recv(FRAME_BYTES)
                if not data:
                    eof = True
                    continue
                with self.lock:
                    state = self.connections.get(connection_id)
                    if not state:
                        return
                    sequence = state["next_out"]
                    state["next_out"] += 1
                    state["pending"].append(time.monotonic())
                self._emit({"type": "data", "id": connection_id, "seq": sequence,
                            "data": base64.b64encode(data).decode("ascii")})
        except (OSError, ValueError):
            self._abort(connection_id)

    def _deliver(self, connection_id, conn):
        try:
            while True:
                with self.lock:
                    state = self.connections.get(connection_id)
                    if not state:
                        return
                    if not state["incoming"]:
                        state["delivering"] = False
                        return
                    sequence, data = state["incoming"][0]
                conn.sendall(data)
                del data
                with self.lock:
                    state = self.connections.get(connection_id)
                    if not state:
                        return
                    state["incoming"].popleft()
                self._emit({"type": "ack", "id": connection_id, "seq": sequence})
        except (OSError, ValueError):
            self._abort(connection_id)

    def receive(self, frame):
        if (not isinstance(frame, dict) or not isinstance(frame.get("type"), str)
                or frame["type"] not in {"data", "ack", "eof", "close"}):
            raise ValueError("Invalid relay frame")
        connection_id = self._identity(frame.get("id"))
        try:
            self._receive(connection_id, frame)
        except ValueError:
            self._abort(connection_id)
            raise

    def _receive(self, connection_id, frame):
        kind = frame["type"]
        expected = {"type", "id", "seq", "data"} if kind == "data" else (
            {"type", "id", "seq"} if kind == "ack" else {"type", "id"}
        )
        if set(frame) != expected:
            raise ValueError("Invalid relay frame fields")
        with self.lock:
            state = self.connections.get(connection_id)
            if not state:
                if kind == "data":
                    raise ValueError("Data for an unknown or closed relay connection")
                if kind == "ack" and connection_id not in self.used_ids:
                    raise ValueError("Unexpected relay acknowledgement")
                return
            conn = state["socket"]
            if kind == "ack":
                if type(frame["seq"]) is not int or not state["pending"] or frame["seq"] != state["next_ack"]:
                    raise ValueError("Unexpected relay acknowledgement")
                state["pending"].popleft()
                state["next_ack"] += 1
                state["credit"].notify()
                return
            if kind == "data":
                encoded = frame["data"]
                if (not isinstance(encoded, str) or len(encoded) > 4 * ((FRAME_BYTES + 2) // 3)
                        or type(frame["seq"]) is not int or frame["seq"] != state["next_in"]
                        or len(state["incoming"]) >= self.window_frames or state["peer_eof"]):
                    raise ValueError("Invalid or uncredited relay data")
                try:
                    data = base64.b64decode(encoded, validate=True)
                except (ValueError, binascii.Error) as exc:
                    raise ValueError("Invalid relay encoding") from exc
                if not 1 <= len(data) <= FRAME_BYTES:
                    raise ValueError("Invalid relay data length")
                state["next_in"] += 1
                state["incoming"].append((frame["seq"], data))
                if state["delivering"]:
                    return
                state["delivering"] = True
            elif kind == "eof":
                if state["incoming"] or state["peer_eof"]:
                    raise ValueError("Unexpected relay EOF")
        if kind == "data":
            try:
                threading.Thread(target=self._deliver, args=(connection_id, conn), daemon=True).start()
            except Exception:
                self.close()
                raise
        elif kind == "eof":
            try:
                conn.shutdown(socket.SHUT_WR)
            except OSError:
                self._drop(connection_id)
                return
            self._half_close(connection_id, "peer_eof")
        else:
            self._drop(connection_id)

    def close(self):
        self.closed.set()
        with self.lock:
            ids = list(self.connections)
        for connection_id in ids:
            self._drop(connection_id)
