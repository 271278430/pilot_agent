import ctypes
import hashlib
import json
import os
import re
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

import torch
from vllm.distributed.parallel_state import get_dcp_group, get_dp_group, get_pp_group, get_tp_group
from vllm.v1.worker.gpu_worker import Worker

FORWARD_SCOPE = "pilot_layout_forward_to_device_sync"
MAX_CUDA_INTERVALS = 2048


def device_uuid(device):
    raw = (ctypes.c_ubyte * 16)()
    if ctypes.CDLL("libcudart.so.12").cudaDeviceGetUuid(ctypes.byref(raw), device) != 0:
        raise ValueError("CUDA device identity unavailable")
    return "GPU-" + str(uuid.UUID(bytes=bytes(raw)))


def cuda_activity(events, device, gpu_uuid):
    unavailable = {"status": "unavailable", "reason": "invalid_cuda_timeline"}
    try:
        device_type = torch.autograd.DeviceType
        markers = [event for event in events if event.device_type == device_type.CPU and event.name == FORWARD_SCOPE]
        if len(markers) != 1:
            return {"status": "unavailable", "reason": "missing_forward_window"}
        window = markers[0].time_range
        start, end = round(window.start * 1000), round(window.end * 1000)
        if not 0 <= start < end <= 2**53 - 1:
            return unavailable
        intervals = []
        for event in events:
            if event.device_type != device_type.CUDA:
                continue
            if type(event.device_index) is not int or event.device_index < 0:
                return unavailable
            if event.device_index != device:
                continue
            if event.is_user_annotation is True:
                continue
            if event.is_user_annotation is not False:
                return unavailable
            a, b = round(event.time_range.start * 1000), round(event.time_range.end * 1000)
            if not 0 <= a < b <= 2**53 - 1:
                return unavailable
            if b <= start or a >= end:
                continue
            if a < start or b > end:
                return unavailable
            if len(intervals) >= MAX_CUDA_INTERVALS:
                return {"status": "unavailable", "reason": "cuda_event_limit"}
            intervals.append([a, b])
        if not intervals:
            return {"status": "unavailable", "reason": "cuda_events_unavailable"}
        return {"status": "observed", "scope": "rank_forward_to_device_sync", "gpu_uuid": gpu_uuid,
                "window_ns": [start, end], "intervals_ns": intervals}
    except (AttributeError, TypeError, ValueError, OverflowError):
        return unavailable


def activation_hash(value, limit=8 << 20):
    tensors = getattr(value, "tensors", None)
    if not isinstance(tensors, dict) or not tensors:
        return None
    result = hashlib.sha256()
    for key, tensor in sorted(tensors.items()):
        if not torch.is_tensor(tensor) or tensor.numel() * tensor.element_size() > limit:
            return None
        raw = tensor.detach().contiguous().view(torch.uint8).cpu().numpy().tobytes()
        limit -= len(raw)
        result.update(json.dumps([key, str(tensor.dtype), list(tensor.shape), len(raw)]).encode() + raw)
    return result.hexdigest()


def track_expert_collectives(stack, active, moe, routing):
    records = routing["exchange"] = []
    reduce = moe.maybe_all_reduce_tensor_model_parallel

    def reduce_experts(*args, **kwargs):
        prior = active[0]
        active[0] = True
        try:
            return reduce(*args, **kwargs)
        finally:
            active[0] = prior

    stack.callback(delattr, moe, "maybe_all_reduce_tensor_model_parallel")
    moe.maybe_all_reduce_tensor_model_parallel = reduce_experts
    for group in (get_tp_group(), get_dp_group()):
        ranks = list(group.ranks)
        if len(ranks) <= 1:
            continue
        for name in ("all_reduce", "broadcast"):
            original = getattr(group, name)

            def exchange(tensor, *args, call=original, kind=name, members=ranks, **kwargs):
                result = call(tensor, *args, **kwargs)
                if active[0] and tensor.is_cuda and len(records) < 32:
                    source = members[args[0] if args else kwargs.get("src", 0)] if kind == "broadcast" else None
                    output = result if torch.is_tensor(result) else tensor
                    records.append({"operation": kind, "participants": members, "source_rank": source,
                                    "input_bytes": tensor.numel() * tensor.element_size(),
                                    "output_bytes": output.numel() * output.element_size()})
                return result

            stack.callback(delattr, group, name)
            setattr(group, name, exchange)


def observe_forward(runner, original, schedule, args, kwargs, enabled_ep):
    model = runner.model
    decoder = getattr(model, "model", None)
    begin, end = decoder.start_layer, decoder.end_layer
    if type(begin) is not int or type(end) is not int or not 0 <= begin < end <= 4096 or end - begin > 256:
        raise ValueError("Decoder layer boundaries unavailable")
    timers, weights, routing = {}, {}, {}
    input_hash = activation_hash(args[0] if args else kwargs.get("intermediate_tensors"))
    with ExitStack() as stack:
        for index in range(begin, end):
            layer = decoder.layers[index]
            weights[index] = sum(t.numel() * t.element_size() for t in layer.parameters())
            a, b = torch.cuda.Event(enable_timing=True), torch.cuda.Event(enable_timing=True)
            timers[index] = (a, b)
            stack.callback(layer.register_forward_pre_hook(lambda _m, _inputs, event=a: event.record()).remove)
            stack.callback(layer.register_forward_hook(lambda _m, _inputs, _outputs, event=b: event.record()).remove)
        if enabled_ep:
            from vllm.model_executor.layers.fused_moe.layer import FusedMoE

            index, moe = next(((i, sub) for i in range(begin, end) for sub in decoder.layers[i].modules()
                               if isinstance(sub, FusedMoE)), (None, None))
            if moe is not None and moe.expert_map is not None:
                active = [False]
                track_expert_collectives(stack, active, moe, routing)
                owned = [idx for idx, local in enumerate(moe.expert_map.cpu().tolist()) if local >= 0]
                select = FusedMoE.select_experts

                def capture(*values, **options):
                    result = select(*values, **options)
                    if active[0]:
                        ids = result[1].detach().flatten().cpu()
                        routing.update(expert_layer=index, expert_ids=owned, token_counts=torch.bincount(ids.long(), minlength=moe.global_num_experts).tolist())
                    return result

                stack.callback(moe.register_forward_pre_hook(lambda *_: active.__setitem__(0, True)).remove)
                stack.callback(moe.register_forward_hook(lambda *_: active.__setitem__(0, False)).remove)
                stack.callback(setattr, FusedMoE, "select_experts", staticmethod(select))
                FusedMoE.select_experts = staticmethod(capture)
        device = torch.cuda.current_device()
        gpu_uuid = device_uuid(device)
        torch.cuda.synchronize(device)
        start = time.monotonic_ns()
        with torch.profiler.profile(activities=[torch.profiler.ProfilerActivity.CPU, torch.profiler.ProfilerActivity.CUDA]) as trace:
            with torch.profiler.record_function(FORWARD_SCOPE):
                result = original(schedule, *args, **kwargs)
                torch.cuda.synchronize(device)
        end_time = time.monotonic_ns()
    count = schedule.total_num_scheduled_tokens
    positions = runner.positions.np[:count].tolist()
    tables = runner.input_batch.block_table.block_tables
    slots = [[p for p, slot in zip(positions, table.slot_mapping_np[:count], strict=True) if slot >= 0] for table in tables]
    if not slots or not all(row == slots[0] for row in slots):
        raise ValueError("Inconsistent local KV slot maps")
    events = trace.events()
    kernels = sorted({e.name[:160] for e in events if str(e.device_type).endswith("CUDA")
                      and re.search("nccl|all_?reduce|all_?gather|all_?to_?all|reduce_scatter|cross_device_reduce", e.name, re.I)})[:16]
    return result, {"positions": positions, "kv_positions": slots[0], "input_hash": input_hash, "output_hash": activation_hash(result),
        "layers": [[i, int(round(a.elapsed_time(b) * 1e6)), weights[i]] for i, (a, b) in timers.items()],
        "window_ns": end_time - start, "allocator_peak_bytes": torch.cuda.max_memory_allocated(),
        "collective_kernels": kernels, "cuda_activity": cuda_activity(events, device, gpu_uuid), **routing}


class PilotWorker(Worker):
    def init_device(self):
        result = super().init_device()
        original = self.model_runner.execute_model
        candidate = os.environ["PILOT_LAYOUT_CANDIDATE"]
        target = Path("/tmp") / ("pilot-layout-rank-" + str(self.rank) + ".json")
        history = {}

        def forward(schedule, *args, **kwargs):
            requests = schedule.num_scheduled_tokens
            key = next(iter(requests), "")
            match = re.fullmatch("cmpl-(pilot-" + candidate[:16] + "-[a-f0-9]{32})-0", key)
            if not match or len(requests) != 1 or not 0 < requests[key] <= 128:
                return original(schedule, *args, **kwargs)
            latest = match[1]
            entered = finished = False
            output = None

            def execute(*a, **kw):
                nonlocal output, entered, finished
                entered = True
                output = original(*a, **kw)
                finished = True
                return output

            try:
                if history.get("request_id") != latest:
                    history.clear()
                    history.update(request_id=latest, candidate_digest=candidate, rank=self.rank, gpu_uuid=device_uuid(torch.cuda.current_device()),
                                   device_capacity_bytes=torch.cuda.get_device_properties(torch.cuda.current_device()).total_memory,
                                   engine_request_id=key, pp_rank=get_pp_group().rank_in_group, tp_rank=get_tp_group().rank_in_group,
                                   tp_group=list(get_tp_group().ranks), pp_group=list(get_pp_group().ranks), stages=[])
                    if self.parallel_config.decode_context_parallel_size > 1:
                        history["dcp_group"] = list(get_dcp_group().ranks)
                if len(history["stages"]) >= 3:
                    return execute(schedule, *args, **kwargs)
                output, report = observe_forward(self.model_runner, execute, schedule, args, kwargs,
                                                 self.parallel_config.enable_expert_parallel)
                history["stages"].append(report)
                temp = target.with_suffix(".tmp")
                temp.write_text(json.dumps(history, separators=(",", ":")))
                temp.replace(target)
            except Exception:
                if entered and not finished:
                    raise
                if not entered:
                    return original(schedule, *args, **kwargs)
            return output

        self.model_runner.execute_model = forward
        return result
