import hashlib
import importlib.metadata
import json
import os
import re
import sys
from contextlib import ExitStack
from pathlib import Path

import torch
from pilot_cuda_identity import device_uuid
from vllm.distributed.parallel_state import get_tp_group
from vllm.v1.worker.gpu_worker import Worker

SOURCES = {
    "vllm/v1/worker/gpu_model_runner.py": "818c25eb49e9dc1251c630845a25504961257f145851f748ee4b2ea980ed863c",
    "vllm/v1/worker/gpu_worker.py": "8a50c7c633ea5f9e14360029e1551929975a91cdaa750de2be3ae9922bdb1f5f",
    "vllm/distributed/parallel_state.py": "6e84acb9fd2117a10fdad1f7433c04f8b5434710dc936dbba82506731d53240b",
    "vllm/config/scheduler.py": "abc834f0ac14781be70a7cc91e38b0c443c8aa576515bd4777025934e9216b33",
}


def reviewed_runtime():
    try:
        if importlib.metadata.version("vllm") != "0.10.2":
            return False
        for path, checksum in SOURCES.items():
            module = sys.modules[path[:-3].replace("/", ".")]
            source = Path(module.__file__)
            if source.stat().st_size > 2 << 20 or hashlib.sha256(source.read_bytes()).hexdigest() != checksum:
                return False
        return True
    except (KeyError, TypeError, AttributeError, OSError, importlib.metadata.PackageNotFoundError):
        return False


def capture_forward(runner, stack, device, group, count):
    calls, inputs = {}, []
    active = False

    def enter(_model, _args, kwargs):
        nonlocal active
        inputs.append((kwargs.get("positions"), kwargs.get("input_ids")))
        active = True

    def leave(*_args):
        nonlocal active
        active = False

    stack.callback(runner.model.register_forward_pre_hook(enter, with_kwargs=True).remove)
    stack.callback(runner.model.register_forward_hook(leave).remove)
    if group.world_size > 1:
        for name in ("all_reduce", "all_gather", "reduce_scatter"):
            original = getattr(group, name)

            def exchange(*args, call=original, kind=name, **kwargs):
                result = call(*args, **kwargs)
                if active:
                    tensor = args[0] if args else kwargs.get("input_")
                    if (not torch.is_tensor(tensor) or not torch.is_tensor(result) or not tensor.is_cuda or not result.is_cuda
                            or tensor.device.index != device or result.device.index != device):
                        calls["invalid"] = [0, 0, 0]
                    else:
                        row = calls.setdefault(kind, [0, 0, 0])
                        row[0] += 1
                        row[1] += tensor.numel() * tensor.element_size()
                        row[2] += result.numel() * result.element_size()
                return result

            stack.callback(delattr, group, name)
            setattr(group, name, exchange)
    torch.cuda.synchronize(device)
    torch.cuda.reset_peak_memory_stats(device)

    def collect():
        torch.cuda.synchronize(device)
        peak = torch.cuda.max_memory_allocated(device)
        if len(inputs) != 1 or active:
            raise ValueError("prefill_model_forward_unverified")
        positions, tokens = inputs[0]
        if not all(torch.is_tensor(t) and t.is_cuda and t.device.index == device and tuple(t.shape) == (count,)
                   and t.dtype in (torch.int32, torch.int64) for t in (positions, tokens)):
            raise ValueError("prefill_model_inputs_unverified")
        pos = positions.tolist()
        if pos != list(range(pos[0], pos[0] + count)):
            raise ValueError("prefill_model_positions_unverified")
        return {"start": pos[0], "end": pos[-1] + 1, "token_sha256": hashlib.sha256(json.dumps(tokens.tolist()).encode()).hexdigest(),
                "allocator_peak_bytes": peak, "tp_collectives": calls}

    return collect


class PilotWorker(Worker):
    def init_device(self):
        ready = super().init_device()
        runner = self.model_runner
        original = runner.execute_model
        candidate = os.environ["PILOT_LAYOUT_CANDIDATE"]
        target = Path("/tmp") / ("pilot-layout-rank-" + str(self.rank) + ".json")
        history = {}
        verified = reviewed_runtime()

        def forward(schedule, *args, **kwargs):
            requests = schedule.num_scheduled_tokens
            key = next(iter(requests), "")
            match = re.fullmatch("cmpl-(pilot-" + candidate[:16] + "-[a-f0-9]{32})-0", key)
            if not match or len(requests) != 1:
                return original(schedule, *args, **kwargs)
            if history.get("request_id") == match[1] and "error" in history:
                return original(schedule, *args, **kwargs)
            entered = finished = False
            output = None
            try:
                if history.get("request_id") != match[1]:
                    history.clear()
                    config, group = runner.scheduler_config, get_tp_group()
                    history.update(request_id=match[1], engine_request_id=key, candidate_digest=candidate, rank=self.rank,
                                   gpu_uuid=device_uuid(torch.cuda.current_device()), tp_group=list(group.ranks), tp_rank=group.rank_in_group,
                                   max_num_batched_tokens=config.max_num_batched_tokens, max_num_seqs=config.max_num_seqs,
                                   chunked_prefill_enabled=config.chunked_prefill_enabled, stages=[])
                count = requests[key]
                if not verified:
                    raise ValueError("prefill_engine_source_mismatch")
                if not 1 <= count == schedule.total_num_scheduled_tokens <= 16384 or len(history["stages"]) >= 65:
                    raise ValueError("prefill_capture_limit")
                with ExitStack() as stack:
                    collect = capture_forward(runner, stack, torch.cuda.current_device(), get_tp_group(), count)
                    entered = True
                    output = original(schedule, *args, **kwargs)
                    finished = True
                    history["stages"].append(collect())
            except Exception as error:
                if entered and not finished:
                    raise
                history["error"] = str(error)[:160]
            try:
                temp = target.with_suffix(".tmp")
                temp.write_text(json.dumps(history, separators=(",", ":")))
                temp.replace(target)
            except OSError:
                pass
            if not entered:
                return original(schedule, *args, **kwargs)
            return output

        runner.execute_model = forward
        return ready
