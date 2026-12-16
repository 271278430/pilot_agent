"""One observer-owned Linux datagram capture for one authorized Decode probe."""

import copy
import errno
import hashlib
import json
import math
import mmap
import os
import re
import select
import socket
import stat
import threading
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

from .pd_site_decode import (
    CANDIDATE,
    DECODE_PINS,
    collect_site_decode,
    read_engine_packet,
    verify_sender_watermarks,
)
from .pd_site_model_elf import observe_model_elf
from .pd_site_probe import CONCURRENT_PROTOCOL
from .pd_site_rdma_holder import observe_sender_vf
from .pd_site_runtime import observe_runtime

MAX_PACKETS = 9 * 512
MAX_ONLINE_ARCHIVE_BYTES = 64 << 20


def _sync_directory(folder):
    fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_once(folder, name, value, *, reserve=None):
    data = json.dumps(value, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("ascii")
    if reserve is not None:
        reserve(len(data))
    path = folder / name
    with path.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    _sync_directory(folder)


def _private_root(root):
    root = Path(root).absolute()
    info = root.stat()
    if (root.resolve(strict=True) != root or not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_mode & 0o022):
        raise ValueError("A private, observer-owned PD capture root is required")
    return root


def _unlink_original(path, identity):
    try:
        info = path.lstat()
        if (info.st_dev, info.st_ino) == identity:
            path.unlink()
    except FileNotFoundError:
        pass


def _remove_published_directory(path, identity):
    try:
        info = path.lstat()
        if stat.S_ISDIR(info.st_mode) and (info.st_dev, info.st_ino) == identity:
            path.rmdir()
    except FileNotFoundError:
        pass
    except OSError as exc:
        # A replacement socket, file or unknown child belongs to its new owner.
        if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST):
            raise


def _published_directory(stack, path, mode):
    path.mkdir(mode=mode)
    info = path.lstat()
    stack.callback(_remove_published_directory, path, (info.st_dev, info.st_ino))
    path.chmod(mode)


def _bind(path, writer_gid):
    receiver = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    identity = None
    try:
        receiver.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        receiver.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 256 * 1024)
        receiver.bind(os.fspath(path))
        info = path.lstat()
        identity = (info.st_dev, info.st_ino)
        if writer_gid is not None:
            os.chown(path, -1, writer_gid)
        path.chmod(0o660)
        receiver.setblocking(False)
    except BaseException:
        receiver.close()
        if identity is not None:
            _unlink_original(path, identity)
        raise
    return receiver


class _SiteCapture:
    """Reserve before launch, arm before reporting ready, collect after the router probe.

    Mount channel_dir into just this run's Decode container at /run/pilot-pd-evidence.
    Its engine group may send to the socket and update the fixed-size producer
    counters; only the observer can replace entries in this directory. Never
    truncate counter files while the engine lives. The per-run
    private directory persists as an exclusive claim even after a crash or failed capture.
    An optional separate channel_root exposes only the transport files to the Docker
    control account. Normal close removes the original published names without
    truncating a counter mapped by a running container.
    """

    def __init__(self, root, scope, marker, lease_deadline, *, writer_gid=None, channel_root=None):
        if (not isinstance(scope, dict) or scope.get("role") != self.role
                or any(not isinstance(v, str) or not re.fullmatch(r"[a-f0-9]{32}", v)
                       for v in (scope.get("task_id"), scope.get("run_id"), marker))
                or type(lease_deadline) not in (int, float) or not math.isfinite(lease_deadline)
                or not 0 < lease_deadline - time.time() <= 14400
                or writer_gid is not None and (type(writer_gid) is not int or not 0 <= writer_gid < 2**32 - 1)):
            raise ValueError("Invalid PD capture reservation")
        parent = _private_root(root)
        published = None
        if channel_root is not None:
            if not isinstance(channel_root, (str, Path)) or not Path(channel_root).is_absolute() or not writer_gid:
                raise ValueError("Published Decode channels need a dedicated group and absolute root")
            published = _private_root(channel_root)
            if parent.is_relative_to(published) or published.is_relative_to(parent):
                raise ValueError("Published Decode channels must be separate from the private capture root")
        self.folder = parent / scope["run_id"]
        self.folder.mkdir(mode=0o700)  # Never reuse a previous capture, including after a lost reply.
        self.window_folder = self.folder
        self.keep_channel = False
        self.online_key = self.window_timer = None
        self.online_count = 0
        self.online_archive_bytes = 0
        self.concurrent_limit = 0
        self.attempts = {}
        self.previous_rooms = set()
        self.packet_lock = threading.Lock()
        _sync_directory(parent)
        self.scope, self.marker = copy.deepcopy(scope), marker
        self.lease = lease_deadline
        self.end = time.monotonic() + lease_deadline - time.time()
        _write_once(self.folder, "claim.json", {"scope": scope, "request_id": marker, "lease_deadline": self.lease})
        channel_run = published / scope["run_id"] if published is not None else self.folder
        self.channel_dir = channel_run / "channel"
        self.pages = {}
        self.mark_files = {}
        self.enabled_slots = []
        self.socket_path = self.channel_dir / "events.sock"
        self.lock = threading.RLock()
        self.stop = threading.Event()
        self.thread = None
        self.failed = False
        self.closed = False
        self.frozen = None
        self.packets = []
        self.earlier_rooms = set()
        self.expiry = threading.Timer(max(0, self._left()), self.close)
        self.expiry.daemon = True
        # Keep the exclusive run claim after a partial setup, but release every
        # kernel resource even when allocation fails before __enter__ can run.
        with self.lock, ExitStack() as acquired:
            if published is not None:
                _published_directory(acquired, channel_run, 0o711)
                _published_directory(acquired, self.channel_dir, 0o750)
            else:
                self.channel_dir.mkdir(mode=0o750)
            if writer_gid is not None:
                os.chown(self.channel_dir, -1, writer_gid)
            self.channel_dir.chmod(0o750)
            for slot in (["route", *(f"rank-{i}" for i in range(8))] if self.counters else []):
                path = self.channel_dir / slot
                with path.open("x+b") as stream:
                    info = os.fstat(stream.fileno())
                    self.mark_files[slot] = (info.st_dev, info.st_ino)
                    if published is not None:
                        acquired.callback(_unlink_original, path, self.mark_files[slot])
                    stream.write(bytes(16))
                    stream.flush()
                    if writer_gid is not None:
                        os.chown(path, -1, writer_gid)
                    path.chmod(0o660)
                    self.pages[slot] = acquired.enter_context(mmap.mmap(stream.fileno(), 16))
            self.receiver = acquired.enter_context(_bind(self.socket_path, writer_gid))
            info = self.socket_path.lstat()
            acquired.callback(_unlink_original, self.socket_path, (info.st_dev, info.st_ino))
            acquired.callback(self.expiry.cancel)
            self.expiry.start()
            self.resources = acquired.pop_all()

    def _left(self):
        return min(self.lease - time.time(), self.end - time.monotonic())

    def _packet(self):
        return read_engine_packet(self.receiver)

    def _drain(self, *, earlier=False):
        while True:
            if self._left() <= 0:
                raise TimeoutError("PD capture lease expired")
            try:
                packet = self._packet()
            except BlockingIOError:
                return
            if self.count >= min(MAX_PACKETS, (1 + len(self.frozen["gpu_ids"])) * 512):
                raise ValueError("PD capture exceeded its event budget")
            self.count += 1
            if earlier:
                event = packet["event"]
                if (not isinstance(event, dict) or type(event.get("room")) is not int
                        or event["room"] <= 0 or event.get("marker") == self.marker):
                    raise ValueError("PD capture could not isolate its pre-probe interval")
                self.earlier_rooms.add(event["room"])
                if self.concurrent_limit:
                    self.previous_rooms.add(event["room"])
                    if len(self.previous_rooms) > 8192:
                        self.close()
                        raise ValueError("Online capture exceeded its room history limit")
            else:
                self.packets.append(packet)

    def _record(self):
        try:
            while self._left() > 0 and not self.stop.is_set():
                readable, _, _ = select.select([self.receiver], [], [], min(0.05, max(0, self._left())))
                if readable:
                    with self.packet_lock:
                        self._drain()
            with self.packet_lock:
                self._drain()
        except Exception:
            self.failed = True

    def arm(self, frozen):
        with self.lock:
            if self.closed or self.frozen is not None or self.failed:
                raise ValueError("PD capture cannot be armed twice")
            if (frozen.get("scope") != self.scope or frozen.get("acceptance_probe_id") != self.marker
                    or frozen.get("lease_deadline") != self.lease or frozen.get("loaded_sources") != self.sources
                    or observe_runtime(frozen["engine_watch"], frozen["engine_netns"]) != frozen.get("engine_identity")):
                raise ValueError("PD capture cannot bind the observed original engine")
            try:
                self.frozen = copy.deepcopy(frozen)
                self.start_elf = self._model_elf()
                self.start_vf = self._sender_vf() if self.start_elf else None
                self.count = 0
                self._drain(earlier=True)
                if (not isinstance(frozen.get("gpu_ids"), list) or not 1 <= len(frozen["gpu_ids"]) <= 8
                        or any(page[:] != bytes(16) for page in self.pages.values())):
                    raise ValueError("PD producer watermarks have no clean starting point")
                self.enabled_slots = ["route", *(f"rank-{i}" for i in range(len(frozen["gpu_ids"])))] if self.counters else []
                for slot in self.enabled_slots:
                    self.pages[slot][0] = 1
                self.thread = threading.Thread(target=self._record, daemon=True, name="pilot-pd-capture")
                self.thread.start()
            except BaseException:
                self.failed = True
                self.close()
                raise

    def _model_elf(self):
        if "native_elf_sha256" in self.frozen:
            try:
                return observe_model_elf(self.frozen)
            except (OSError, ValueError):
                return None
        return None

    def _sender_vf(self):
        if "rdma_sender_vf" in self.frozen or "rdma_receiver_vf" in self.frozen:
            try:
                return observe_sender_vf(self.frozen)
            except (OSError, ValueError):
                return None
        return None

    def _seal(self, frozen, marker):
        # Disable new attempts before waiting for any emitter already in its
        # nonblocking critical section, then drain queued datagrams.
        for slot in self.enabled_slots:
            self.pages[slot][0] = 2
        limit = time.monotonic() + min(0.25, max(0, self._left()))
        while any(self.pages[slot][2] for slot in self.enabled_slots) and time.monotonic() < limit:
            time.sleep(0.002)
        self.stop.set()
        self.thread.join(timeout=2)
        if self.thread.is_alive() or self.failed or self._left() <= 0:
            raise ValueError("PD capture interval was lost, exceeded its budget or expired")
        for packet in self.packets:
            event = packet["event"]
            if event.get("kind") == "route" and event.get("marker") == marker and event.get("room") in self.earlier_rooms:
                raise ValueError("PD request room was already in use before capture was armed")
        marks = self._watermarks()
        self.final_marks = marks
        if self.online_key is not None:
            routes = [p["event"] for p in self.packets if p["event"].get("kind") == "route"]
            if (len(routes) != 1 or routes[0].get("marker") != marker or type(routes[0].get("room")) is not int
                    or any(p["event"].get("room") != routes[0]["room"] for p in self.packets)):
                raise ValueError("Online capture did not isolate the original request room")
        result = {"scope": self.scope, "request_id": marker, "engine_identity": frozen["engine_identity"],
                  "complete": True, "packets": self.packets, "watermarks": marks}
        if self.start_elf and self._model_elf() == self.start_elf:
            result["model_elf_sha256"] = self.start_elf
            if self.start_vf and self._sender_vf() == self.start_vf:
                result["receiver_vf" if self.role == "decode" else "sender_vf"] = self.start_vf
        return result

    def _watermarks(self):
        marks = {}
        for slot in self.enabled_slots:
            info = (self.channel_dir / slot).lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_size != 16
                    or (info.st_dev, info.st_ino) != self.mark_files[slot]):
                raise ValueError("PD producer watermark was replaced")
            page = self.pages[slot]
            marks[slot] = {"attempts": int.from_bytes(page[8:16],"big"),
                           "lost": bool(page[1]), "busy": bool(page[2])}
        return marks

    def _start_period(self):
        self.count = 0
        self.earlier_rooms.clear()
        self._drain(earlier=True)
        if self.earlier_rooms or any(self.pages[slot][:3] != bytes((2, 0, 0)) for slot in self.enabled_slots):
            raise ValueError("Original online producer interval did not end cleanly")
        self.stop = threading.Event()
        self.trace_prefix = hashlib.sha256(b"[")
        self.hashed_packets = 0
        for slot in self.enabled_slots:
            self.pages[slot][8:16] = bytes(8)
        for slot in self.enabled_slots:
            self.pages[slot][0] = 1
        self.thread = threading.Thread(target=self._record, daemon=True, name="pilot-pd-capture")
        self.thread.start()

    def start_online(self, key, deadline):
        with self.lock:
            if (not self.keep_channel or self.closed or self.failed or not self.frozen or self._left() <= 0
                    or not time.time() < deadline <= self.lease or key[-1] == self.frozen["acceptance_probe_id"]):
                raise ValueError("Original online capture channel is unavailable")
            if self.thread is not None:
                if self.online_key == key and self.online_deadline == deadline:
                    return
                raise ValueError("Another capture still owns the original channel")
            folder = self._claim_attempt(key)
            try:
                self._start_period()
                self.online_key, self.online_deadline = key, deadline
                self.window_folder, self.marker = folder, key[-1]
                self.window_timer = threading.Timer(max(0, deadline - time.time()), self.expire_online, (key,))
                self.window_timer.daemon = True
                self.window_timer.start()
            except BaseException:
                self.close()
                raise

    def expire_online(self, key):
        with self.lock:
            if self.online_key == key and not self.closed:
                try:
                    self._seal(self.frozen, self.marker)
                except (OSError, RuntimeError, ValueError):
                    pass
                finally:
                    self.finish()

    def _checkpoint(self):
        until = time.monotonic() + min(.25, max(0, self._left()))
        while time.monotonic() < until and not self.failed:
            with self.packet_lock:
                before = self._watermarks()
                self._drain()
                after = self._watermarks()
                if any(mark["lost"] for mark in after.values()):
                    raise ValueError("Online producer lost an event")
                if before == after and not any(mark["busy"] for mark in after.values()):
                    packets = list(self.packets)
                    verify_sender_watermarks(self.frozen, packets, after, allow_empty=True)
                    return packets, after
            time.sleep(.002)
        raise ValueError("No complete online producer checkpoint is available")

    def _claim_attempt(self, key):
        if self.online_count >= 4096 or self.online_archive_bytes >= MAX_ONLINE_ARCHIVE_BYTES:
            raise ValueError("Online capture capacity exhausted")
        folder = self.folder / ("online-" + key[-1])
        folder.mkdir(mode=0o700)
        self.online_count += 1
        _sync_directory(self.folder)
        _write_once(folder, "claim.json", {"scope": self.scope, "key": key, "lease_deadline": self.lease},
                    reserve=self._reserve_bytes if self.concurrent_limit else None)
        return folder

    def _reserve_bytes(self, size):
        if self.online_archive_bytes + size > MAX_ONLINE_ARCHIVE_BYTES:
            raise ValueError("Online capture archive byte limit exceeded")
        self.online_archive_bytes += size

    def _trace_sha256(self, packets):
        for packet in packets[self.hashed_packets:]:
            if self.hashed_packets:
                self.trace_prefix.update(b",")
            self.trace_prefix.update(json.dumps(packet, sort_keys=True, separators=(",", ":"), allow_nan=False).encode())
            self.hashed_packets += 1
        complete = self.trace_prefix.copy()
        complete.update(b"]")
        return complete.hexdigest()

    def arm_attempt(self, key, deadline):
        with self.lock:
            if (not self.keep_channel or not self.concurrent_limit or not self.frozen or self.closed or self.failed
                    or not time.time() < deadline <= self.lease or self._left() <= 0 or key[-1] == self.frozen["acceptance_probe_id"]):
                raise ValueError("Original concurrent capture is unavailable")
            if key in self.attempts and self.attempts[key]["deadline"] == deadline:
                return
            if len(self.attempts) >= self.concurrent_limit or self.thread is not None and not self.attempts:
                raise ValueError("Concurrent capture capacity exhausted")
            folder = self._claim_attempt(key)
            try:
                if not self.attempts:
                    self._start_period()
                    self.epoch = uuid.uuid4().hex
                _, marks = self._checkpoint()
                starts = {slot: mark["attempts"] for slot, mark in marks.items()}
                _write_once(folder, "armed.json", {"epoch": self.epoch, "deadline": deadline, "starts": starts}, reserve=self._reserve_bytes)
                ttl = min(self._left(), deadline - time.time())
                if ttl <= 0:
                    raise ValueError("Online capture expired before enrollment")
                end = time.monotonic() + ttl
                timer = threading.Timer(ttl, self.cancel_attempt, (key,))
                timer.daemon = True
                self.attempts[key] = {"folder": folder, "starts": starts, "deadline": deadline, "end": end, "timer": timer}
                timer.start()
            except BaseException:
                self._finish_attempt(key)
                raise

    def _finish_attempt(self, key):
        attempt = self.attempts.pop(key, None)
        if attempt:
            attempt["timer"].cancel()
        if not self.attempts and self.thread is not None and not self.closed:
            try:
                self._seal(self.frozen, self.frozen["acceptance_probe_id"])
            finally:
                self.finish()

    def cancel_attempt(self, key):
        with self.lock:
            if self.closed:
                return
            attempt = self.attempts.get(key)
            if attempt is None:
                folder = self.folder / ("online-" + key[-1])
                if folder.exists():
                    if json.loads((folder / "claim.json").read_bytes()).get("key") != list(key):
                        raise ValueError("Another request owns this online capture")
                    return
                folder = self._claim_attempt(key)
            else:
                folder = attempt["folder"]
            try:
                _write_once(folder, "cancelled.json", {"key": key}, reserve=self._reserve_bytes)
            finally:
                if attempt:
                    self._finish_attempt(key)

    def collect_attempt(self, key, request):
        with self.lock:
            attempt = self.attempts.get(key)
            if attempt is None:
                return
            try:
                if self.closed or self.failed or time.time() >= attempt["deadline"] or time.monotonic() >= attempt["end"]:
                    raise ValueError("Original concurrent capture expired")
                packets, marks = self._checkpoint()
                routes = [packet["event"] for packet in packets if packet["event"].get("kind") == "route"]
                matches = [event for event in routes if event.get("marker") == key[-1]]
                if len(matches) != 1 or type(room := matches[0].get("room")) is not int or not 0 < room < 2**64 or room in self.previous_rooms:
                    raise ValueError("Original online attempt has no unique new room")
                if sum(event.get("room") == room for event in routes) != 1:
                    raise ValueError("Online attempts share a bootstrap room")
                slots = {self.frozen["route_pid"]: "route", **{pid: f"rank-{i}" for i, pid in enumerate(self.frozen["rank_pids"])}}
                if any(p["sequence"] <= attempt["starts"][slots[p["pid"]]] for p in packets if p["event"].get("room") == room):
                    raise ValueError("Online room predates this sampling request")
                window = {"scope": self.scope, "request_id": key[-1], "engine_identity": self.frozen["engine_identity"],
                          "complete": True, "packets": packets, "watermarks": marks, "trace_sha256": self._trace_sha256(packets)}
                collect = self.collect_diagnostic if self.role == "prefill" else self.collect
                result = collect({**request, "expires_at": min(request["expires_at"], attempt["deadline"])}, window=window)
                if self.role == "prefill" and result["status"] != "observed":
                    return
                if time.time() >= attempt["deadline"] or time.monotonic() >= attempt["end"]:
                    raise ValueError("Original concurrent capture expired before sealing")
                _write_once(attempt["folder"], "window.json", {"version": CONCURRENT_PROTOCOL, "attempt": key[-1], "role": self.role,
                            "room": str(room), "epoch": self.epoch, "start": [attempt["starts"][s] for s in self.enabled_slots],
                            "end": [marks[s]["attempts"] for s in self.enabled_slots], "trace_sha256": window["trace_sha256"]}, reserve=self._reserve_bytes)
            finally:
                self._finish_attempt(key)

    def finish(self):
        marks = getattr(self, "final_marks", None)
        if (not self.keep_channel or self.failed or not marks or any(v["lost"] or v["busy"] for v in marks.values())
                or self.thread is None or self.thread.is_alive()):
            self.close()
            return
        if self.window_timer:
            self.window_timer.cancel()
        if self.concurrent_limit:
            self.previous_rooms.update(p["event"]["room"] for p in self.packets if type(p["event"].get("room")) is int)
            if len(self.previous_rooms) > 8192:
                self.close()
                return
        self.thread = self.online_key = self.window_timer = self.final_marks = None
        self.packets.clear()

    def close(self):
        with self.lock:
            if self.closed:
                return
            self.closed = True
            try:
                for attempt in self.attempts.values():
                    attempt["timer"].cancel()
                self.attempts.clear()
                if self.window_timer:
                    self.window_timer.cancel()
                for page in self.pages.values():
                    page[0] = 2
                self.stop.set()
                if self.thread is not None and self.thread.is_alive():
                    self.thread.join(timeout=2)
            finally:
                self.resources.close()
                self.packets.clear()
                self.previous_rooms.clear()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class SiteDecodeCapture(_SiteCapture):
    role = "decode"
    sources = CANDIDATE
    counters = True

    def arm(self, frozen):
        with self.lock:
            if self.frozen is not None or frozen.get("loaded_sources") not in DECODE_PINS:
                raise ValueError("Original Decode sources are unavailable or have changed")
            self.sources = dict(frozen["loaded_sources"])
            super().arm(frozen)

    def collect(self, request, *, window=None):
        with self.lock:
            if self.closed or self.failed or self.thread is None:
                raise ValueError("PD capture is unavailable for this original run")
            until = request.get("expires_at")
            marker = window["request_id"] if window is not None else self.marker
            destination = self.folder / ("online-" + marker) if window is not None else self.window_folder
            if (request.get("protocol") != "pilot-pd-site-v1" or request.get("scope") != self.scope
                    or request.get("action") != "collect" or not isinstance(request.get("nonce"), str)
                    or not re.fullmatch(r"[a-f0-9]{32}", request["nonce"])
                    or type(until) not in (int, float) or not math.isfinite(until) or until <= time.time()
                    or request.get("body") != {"request_id": marker, "engine_identity": self.frozen["engine_identity"]}):
                raise ValueError("Foreign request cannot seal a PD capture")
            try:
                binding = {**self.frozen, "acceptance_probe_id": marker}
                result = collect_site_decode(request, lambda *_: binding, self._seal if window is None else lambda *_: window)
                packets = window["packets"] if window is not None else self.packets
                marks = window["watermarks"] if window is not None else self.final_marks
                def checksum(value):
                    data = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
                    return hashlib.sha256(data).hexdigest()
                # Keep the independent counts and commitments without retaining other
                # requests' event payloads. Publish the successful result last.
                _write_once(destination, "capture.json", {"scope": self.scope, "request_id": marker,
                            "engine_identity": result["engine_identity"], "source_sha256": self.sources,
                            "watermarks": marks, "received_events": len(packets),
                            "packets_sha256": window["trace_sha256"] if window is not None else checksum(packets),
                            "result_sha256": checksum(result)}, reserve=self._reserve_bytes if window is not None else None)
                _write_once(destination, "result.tmp", result, reserve=self._reserve_bytes if window is not None else None)
                (destination / "result.tmp").replace(destination / "result.json")
                _sync_directory(destination)
                return result
            finally:
                if window is None:
                    self.finish()
