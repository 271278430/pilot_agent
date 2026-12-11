import ctypes
import json
import os
import re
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
        captured = False
        online = Path("/runtime/online")
        serving = online.is_dir()
        version = json.loads(Path("/runtime/online.json").read_text())["version"] if serving else "ray-sse-v1"
        if version not in ("ray-sse-v1", "ray-chat-sse-v1"):
            raise ValueError("Unsupported Ray online protocol")
        chat = version == "ray-chat-sse-v1"
        pattern = re.compile(r"chatcmpl-([a-f0-9]{32})" if chat else r"cmpl-([a-f0-9]{32})-0")
        rid = ("chatcmpl-" + self.pilot_binding["request_id"] if chat else "cmpl-" + self.pilot_binding["request_id"] + "-0")

        def online_event(request, event, **details):
            matched = pattern.fullmatch(request)
            if not matched:
                return
            directory = online / matched[1]
            target = directory / (event + ".json")
            if target.exists():
                return
            try:
                arm = json.loads((directory / "arm.json").read_bytes())
            except FileNotFoundError:
                return
            if arm.get("attempt") != matched[1] or not re.fullmatch("[a-f0-9]{64}", arm.get("wire_sha256", "")):
                return
            torch.cuda.synchronize()
            row = {**self.pilot_binding, "request_id": matched[1], "engine_request_id": request, "completed_at_ns": time.time_ns(),
                   **({"event": "request_finished", "wire_sha256": arm["wire_sha256"]} if event == "finished" else {"event": "model_forward"}), **details}
            pending = target.with_suffix(".tmp")
            pending.write_text(json.dumps(row))
            pending.replace(target)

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
            if serving:
                for request, count in scheduler_output.num_scheduled_tokens.items():
                    if type(count) is int and count > 0:
                        online_event(request, "forward", scheduled_tokens=count)
                finished = getattr(scheduler_output, "finished_req_ids", None)
                if isinstance(finished, (set, frozenset)):
                    for request in finished.difference(scheduler_output.num_scheduled_tokens):
                        if type(request) is str:
                            online_event(request, "finished")
            return output

        self.model_runner.execute_model = forward
        return result
