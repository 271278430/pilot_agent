import ctypes
import json
import os
import time
import uuid
from pathlib import Path

import ray
import torch
from vllm.v1.worker.gpu_worker import Worker


def device_uuid():
    library = ctypes.CDLL("libcudart.so.12")
    raw = (ctypes.c_ubyte * 16)()
    if library.cudaDeviceGetUuid(ctypes.byref(raw), torch.cuda.current_device()) != 0:
        raise RuntimeError("CUDA device UUID unavailable")
    return "GPU-" + str(uuid.UUID(bytes=bytes(raw)))


class PilotWorker(Worker):
    def init_device(self):
        from ray.util import get_current_placement_group, placement_group_table
        from vllm.v1.worker.gpu_model_runner import GPUModelRunner

        result = super().init_device()
        if not isinstance(self.model_runner, GPUModelRunner):
            raise RuntimeError("Unrecognized vLLM V1 GPU model runner")
        ctx = ray.get_runtime_context()
        placement = get_current_placement_group()
        mapping = placement_group_table(placement)["bundles_to_node_id"]
        bundles = [int(index) for index, node in mapping.items() if node == ctx.get_node_id()]
        if len(bundles) != 1:
            raise RuntimeError("Ray node does not own exactly one placement bundle")
        self.pilot_binding = {**json.loads(Path("/runtime/binding.json").read_text()), "gpu_uuid": device_uuid(),
                              "rank": self.rank, "ray_node_id": ctx.get_node_id(), "worker_id": ctx.get_actor_id(),
                              "placement_group_id": placement.id.hex(), "bundle_index": bundles[0], "pid": os.getpid()}
        original = self.model_runner.execute_model
        target = Path("/runtime/forward-" + str(self.rank) + ".json")
        rid = "cmpl-" + self.pilot_binding["request_id"] + "-0"
        captured = False

        def forward(scheduler_output, *args, **kwargs):
            nonlocal captured
            output = original(scheduler_output, *args, **kwargs)
            tokens = scheduler_output.num_scheduled_tokens.get(rid)
            if not captured and type(tokens) is int and tokens > 0:
                torch.cuda.synchronize()
                row = {**self.pilot_binding, "event": "model_forward", "engine_request_id": rid,
                       "scheduled_tokens": tokens, "completed_at_ns": time.time_ns()}
                temp = target.with_suffix(".tmp")
                with temp.open("x") as stream:
                    json.dump(row, stream)
                temp.replace(target)
                captured = True
            return output

        self.model_runner.execute_model = forward
        return result
