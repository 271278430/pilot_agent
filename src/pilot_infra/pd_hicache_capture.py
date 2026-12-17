"""Observe one opted-in request in the pinned SGLang HiCache direct MHA path."""

import hashlib
import json
import logging
import os
import re
import stat
import sys
import tempfile
from contextvars import ContextVar
from functools import wraps
from pathlib import Path

INSTALLED_SHA256 = {}
SOURCE_RECIPE = None
CURRENT = ContextVar("pilot_decode_host_cache", default=None)
MAX_TOKENS = 64
MAX_LAYERS = 128
MAX_BYTES = 8 * 1024 * 1024


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def vector(values):
    require(len(values) <= MAX_TOKENS, "token_bound")
    if hasattr(values, "detach"):
        require(values.ndim == 1, "index_shape")
        values = values.detach().cpu().tolist()
    items = list(values)
    require(all(type(x) is int and x >= 0 for x in items) and len(set(items)) == len(items), "invalid_indices")
    return items


def row_digest(buffer, slots, limit):
    require(slots and min(slots) >= 0 and max(slots) < len(buffer), "slot_outside_buffer")
    digest = hashlib.sha256()
    if isinstance(buffer, bytearray):
        require(len(slots) <= limit, "content_bound")
        digest.update(bytes(buffer[i] for i in slots))
        return ("cpu", "uint8", [], 1), digest.hexdigest()
    import torch

    require(torch.is_tensor(buffer) and buffer.ndim >= 1 and len(buffer.shape) <= 8, "unsupported_buffer")
    row_bytes = buffer[slots[0]].numel() * buffer.element_size()
    require(0 < row_bytes * len(slots) <= limit, "content_bound")
    for index in slots:
        row = buffer[index].detach().contiguous().reshape(-1).view(torch.uint8)
        digest.update(row.cpu().numpy().tobytes())
    return (str(buffer.device), str(buffer.dtype), list(buffer.shape[1:]), row_bytes), digest.hexdigest()


def file_digest(path):
    with path.open("rb") as source:
        info = os.fstat(source.fileno())
        require(stat.S_ISREG(info.st_mode) and 0 < info.st_size <= 2_000_000, "source_size")
        return hashlib.sha256(source.read(2_000_001)).hexdigest()


def installed_sources():
    require(len(INSTALLED_SHA256) == 5, "missing_source_manifest")
    helper = Path(__file__).resolve()
    base = helper.parents[2]
    for name, digest in INSTALLED_SHA256.items():
        path = base / name
        module = sys.modules.get("sglang." + name[:-3].replace("/", "."))
        require(module is not None and Path(module.__file__).resolve() == path and path.resolve() == path, "source_origin")
        require(file_digest(path) == digest, "source_digest")
    return file_digest(helper)


def same_buffer(left, right):
    if left is right:
        return True
    return (hasattr(left, "data_ptr") and hasattr(right, "data_ptr")
            and left.data_ptr() == right.data_ptr() and left.device == right.device and left.dtype == right.dtype
            and left.shape == right.shape and left.stride() == right.stride())


def publish(path, report):
    require(path.is_absolute() and path.suffix == ".json" and path.parent.resolve(strict=True) == path.parent, "report_path")
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, prefix=".hicache-", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(report, stream, sort_keys=True, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        except BaseException:
            stream.close()
            temporary.unlink(missing_ok=True)
            raise
    try:
        os.link(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


class Capture:
    def __init__(self, path, key, scheduler, request):
        self.path = path
        self.tree = scheduler.tree_cache
        self.target = request.req
        self.row = request.req.req_pool_idx
        self.report = {"schema": 1, "diagnostic": "decode_hicache_direct_mha", "request_sha256": key,
                       "formal_acceptance": False, "source_recipe": SOURCE_RECIPE, "pid": os.getpid(), "layers": []}
        self.finished = False
        self.operation = self.ack = self.event = None
        self.buffers = []
        self.remaining = MAX_BYTES

    def finish(self, status, reason=None):
        if self.finished:
            return
        self.finished = True
        self.report["status"] = status
        if reason:
            self.report["reason"] = reason
        self.buffers.clear()
        controller = getattr(self, "controller", None)
        if controller is not None and getattr(controller, "_pilot_pending_hicache", None) is self:
            del controller._pilot_pending_hicache
        self.tree = self.target = self.controller = self.device_pool = self.restored_node = None
        self.operation = self.ack = self.event = None
        try:
            publish(self.path, self.report)
        except (OSError, ValueError) as error:
            logging.getLogger(__name__).warning("Could not publish the Decode host-cache diagnostic (%s)", type(error).__name__)

    def observe(self, operation, *args):
        if not self.finished:
            try:
                return operation(*args)
            except Exception as error:
                reason = str(error) if type(error) is ValueError and re.fullmatch("[a-z_]{1,50}", str(error)) else "unreadable_evidence"
                self.finish("incomplete", reason)
        return None

    def begin(self, scheduler, request, single):
        require(single, "shared_batch")
        require(request.req is self.target and scheduler.tree_cache is self.tree and request.req.req_pool_idx == self.row, "request_binding")
        if self.operation is None:
            require(not scheduler.tree_cache.cache_controller.load_queue, "shared_queue")
        require(0 <= request.prefix_match.l1_prefix_len < request.prefix_match.decode_prefix_len <= MAX_TOKENS, "prefix_bound")

    def rematch(self, scheduler, request, match, new, restored_node):
        pm = request.prefix_match
        resident, allocated, prefix = vector(match.device_indices), vector(new), vector(pm.prefix_indices)
        require(resident[:len(prefix)] == prefix and len(resident + allocated) == pm.decode_prefix_len
                and len(set(resident + allocated)) == pm.decode_prefix_len, "rematch_coverage")
        self.report.update(resident_slots=resident, allocated_slots=allocated, original_prefix_length=len(prefix))
        self.restored_node = restored_node
        if allocated:
            controller = scheduler.tree_cache.cache_controller
            require(len(controller.load_queue) == 1, "shared_queue")
            op, = controller.load_queue
            require(vector(op.device_indices) == allocated and match.best_match_node is restored_node
                    and op.node_ids == [restored_node.id] and type(op.node_ids[0]) is int and op.node_ids[0] >= 0, "unbound_queue")
            hosts = vector(op.host_indices)
            require(len(hosts) == len(allocated), "queue_slots")
            self.operation = op
            self.report.update(host_slots=hosts, node_id=op.node_ids[0])

    def dispatch(self, controller):
        require(self.operation is not None and len(controller.load_queue) == 1 and controller.load_queue[0] is self.operation,
                "shared_queue")
        require(controller.io_backend == "direct" and controller.mem_pool_host.layout == "layer_first"
                and controller.mem_pool_host.page_size == 1 and not controller.has_draft and 0 < controller.layer_num <= MAX_LAYERS,
                "unsupported_layout")
        self.controller = controller
        self.device_pool = controller.mem_pool_device
        self.report["layer_count"] = controller.layer_num

    def layer(self, host, pool, layer, args):
        require(host is self.controller.mem_pool_host and pool is self.controller.mem_pool_device
                and layer == len(self.buffers) and layer < self.report["layer_count"] and args["page_size"] == 1, "layer_binding")
        src, dst = vector(args["src_indices"]), vector(args["dst_indices"])
        require(list(zip(src, dst, strict=True)) == sorted(zip(self.report["host_slots"], self.report["allocated_slots"], strict=True))
                and len(args["src_layers"]) == len(args["dst_layers"]) == 2, "dispatch_slots")
        if layer == 0:
            self.report.update(dispatch_host_slots=src, dispatch_device_slots=dst)
        evidence, buffers = {}, []
        for channel, source, target in zip(("k", "v"), args["src_layers"], args["dst_layers"], strict=True):
            desc, source_hash = row_digest(source, src, self.remaining)
            target_desc, before = row_digest(target, dst, self.remaining)
            require(desc[0] == "cpu" and target_desc[1:] == desc[1:], "buffer_layout")
            self.remaining -= desc[3] * len(src)
            device = self.report.setdefault("destination_device", target_desc[0])
            require(device == target_desc[0], "mixed_device")
            evidence[channel] = {"source_sha256": source_hash, "before_sha256": before, "row_bytes": desc[3],
                                 "dtype": desc[1], "row_shape": desc[2]}
            buffers.append((target, dst, target_desc))
        self.report["layers"].append(evidence)
        self.buffers.append(buffers)

    def acknowledged(self, controller, index, previous):
        require(type(index) is int and index >= 0 and index == controller.layer_done_counter.producer_index
                and len(controller.ack_load_queue) == previous + 1 and len(self.buffers) == self.report["layer_count"], "incomplete_dispatch")
        ack = controller.ack_load_queue[-1]
        require(ack.node_ids == self.operation.node_ids and ack.num_tokens == len(self.report["allocated_slots"]), "ack_binding")
        self.ack, self.event = ack, controller.layer_done_counter.events[index]
        self.report["consumer_index"] = index
        controller._pilot_pending_hicache = self

    def committed(self, scheduler, request):
        require(request.hicache_restore_status.value == "ready" and "allocated_slots" in self.report, "request_not_ready")
        expected = self.report["resident_slots"] + self.report["allocated_slots"]
        start = self.report["original_prefix_length"]
        row = request.req.req_pool_idx
        pool = scheduler.tree_cache.req_to_token_pool.req_to_token
        require(request.req is self.target and scheduler.tree_cache is self.tree and row == self.row
                and request.req.last_node is request.hicache_restored_node is self.restored_node
                and hashlib.sha256(request.req.rid.encode()).hexdigest() == self.report["request_sha256"], "request_binding")
        require(type(row) is int and 0 <= row < len(pool), "request_row")
        try:
            actual = vector(pool[row, :len(expected)])
        except ValueError as error:
            raise ValueError("request_row") from error
        require(actual == vector(request.req.prefix_indices) == expected
                and vector(request.hicache_restored_kv_indices) == expected[start:], "request_row")
        self.report.update(request_row=row, committed_slots=actual)
        if not self.report["allocated_slots"]:
            self.finish("resident_on_rematch")
            return
        if request.hicache_load_consumer_index < 0 and self.ack is None:
            self.finish("no_consumer")
            return
        index = self.report.get("consumer_index")
        require(self.ack is not None and index == request.hicache_load_consumer_index
                and self.event is self.controller.layer_done_counter.events[index] and self.ack.finish_event.query()
                and len(self.event.load_events) == self.report["layer_count"]
                and all(event.query() for event in self.event.load_events), "completion_unobserved")
        require(scheduler.tree_cache.cache_controller is self.controller and self.device_pool is self.controller.mem_pool_device,
                "destination_binding")
        changed = False
        for layer, (evidence, buffers) in enumerate(zip(self.report["layers"], self.buffers, strict=True)):
            for channel, (target, slots, expected_desc) in zip(("k", "v"), buffers, strict=True):
                require(same_buffer(getattr(self.device_pool, channel + "_buffer")[layer], target), "destination_binding")
                desc, after = row_digest(target, slots, expected_desc[3] * len(slots))
                values = evidence[channel]
                values["after_sha256"] = after
                require(desc == expected_desc and after == values["source_sha256"], "destination_mismatch")
                changed |= after != values["before_sha256"]
        require(changed, "destination_preexisting")
        self.report["device_events_complete"] = True
        self.finish("cpu_copy_replay" if self.report["destination_device"] == "cpu" else "device_copy_observed")


def process(original):
    @wraps(original)
    def run(scheduler, decode_reqs):
        path, key = os.environ.get("PILOT_HICACHE_REPORT"), os.environ.get("PILOT_HICACHE_REQUEST_SHA256")
        if not path or not key or not re.fullmatch("[0-9a-f]{64}", key):
            return original(scheduler, decode_reqs)
        matches = [dr for dr in decode_reqs if isinstance(dr.req.rid, str) and len(dr.req.rid) <= 256
                   and hashlib.sha256(dr.req.rid.encode()).hexdigest() == key]
        if not matches:
            return original(scheduler, decode_reqs)
        request = matches[0]
        state = getattr(request, "_pilot_hicache", None)
        if state is None:
            state = Capture(Path(path.replace("{pid}", str(os.getpid()))), key, scheduler, request)
            request._pilot_hicache = state
            capture_digest = state.observe(installed_sources)
            if capture_digest is not None:
                state.report.update(capture_sha256=capture_digest, installed_sha256=dict(INSTALLED_SHA256))
        state.observe(state.begin, scheduler, request, len(decode_reqs) == 1)
        token = CURRENT.set(state)
        try:
            result = original(scheduler, decode_reqs)
            if request.hicache_restore_status.value == "failed":
                state.finish("incomplete", "restore_failed")
            return result
        except BaseException:
            state.finish("incomplete", "restore_raised")
            raise
        finally:
            CURRENT.reset(token)
    return run


def rematched(scheduler, request, match, new, restored_node):
    state = CURRENT.get()
    if state is not None:
        state.observe(state.rematch, scheduler, request, match, new, restored_node)


def start_loading(original):
    @wraps(original)
    def load(controller):
        state = CURRENT.get()
        pending = getattr(controller, "_pilot_pending_hicache", None)
        if state is not None and not state.finished:
            if pending is not None and pending is not state:
                pending.finish("incomplete", "overlapping_requests")
                state.finish("incomplete", "overlapping_requests")
            state.observe(state.dispatch, controller)
            previous = len(controller.ack_load_queue)
        result = original(controller)
        if pending is not None and pending.report["consumer_index"] == result:
            pending.finish("incomplete", "completion_slot_reused")
        if state is not None and not state.finished:
            state.observe(state.acknowledged, controller, result, previous)
        return result
    return load


def transfer(original, host, pool, layer, **args):
    state = CURRENT.get()
    if state is not None:
        state.observe(state.layer, host, pool, layer, args)
    return original(**args)


def commit(original):
    @wraps(original)
    def save(scheduler, decode_req):
        state = getattr(decode_req, "_pilot_hicache", None)
        try:
            result = original(scheduler, decode_req)
        except BaseException:
            if state is not None:
                state.finish("incomplete", "commit_raised")
            raise
        if state is not None:
            state.observe(state.committed, scheduler, decode_req)
        return result
    return save
