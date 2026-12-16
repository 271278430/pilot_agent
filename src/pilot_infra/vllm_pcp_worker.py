import hashlib
import json
import os
import re
from contextlib import ExitStack
from pathlib import Path
from threading import get_ident

import torch
import vllm
from pilot_cuda_identity import device_uuid
from vllm.distributed.parallel_state import get_pcp_group, get_tp_group
from vllm.model_executor.layers.attention.mla_attention import MLAAttention
from vllm.v1.worker.gpu_worker import Worker

SOURCE_PINS = {
    "v1/worker/gpu_worker.py": "9dd2f01600643b2d2fbde827113539787998082c7981b2c5aef32fc0a96c159a",
    "v1/worker/gpu/model_runner.py": "8ee0bbf9fbb00e62274df713bab8a926cbf7af42a0081e81d5c02e05e1a49692",
    "v1/worker/gpu/pcp_manager.py": "2847fe8c4a6cf25a5e81122ae6c502a83ca7c75e12cdedf2318d744277e57398",
    "v1/attention/ops/pcp.py": "070ae64768bbe1a864d94a80672c237df01f42242f717d274419612d53d10b79",
    "v1/attention/backends/mla/flashmla.py": "914841f488898145c1b4f84868b9bb7de85a6282c93d7343c583b309ea79fbbf",
    "v1/attention/ops/flashmla.py": "443b0cfd430caf65e20a71868f24bbf0bb02adba4a760ce9e82c57064630263d",
    "distributed/parallel_state.py": "adcaa1bd113227b008e3ea0736155520b3296f122f034f7ee54a73495599a3ee",
    "v1/attention/backend.py": "5b3d3840038819eb1c8ab2c75e1a6bf39af0e593ecc18f809cfa247827d239bc",
    "model_executor/layers/attention/mla_attention.py": "60dc5b61740a358f67c3e769de7cbeded2bfc2df1082a33d4511e522126b1f39",
}


def require(value):
    if not value:
        raise ValueError("Incomplete PCP measurement")


def checked_tensor(value, device, dtype):
    require(torch.is_tensor(value) and value.device == device and value.dtype == dtype)
    return value


def bounded_vector(tensor, count, device):
    require(torch.is_tensor(tensor) and tensor.device == device and tensor.ndim == 1
            and tensor.dtype in (torch.int32, torch.int64) and 0 <= count <= tensor.numel() and count <= 64)
    return tensor[:count].detach().cpu().tolist()


def model_inputs(manager, key, options, device):
    local, global_batch = manager._local_batch, manager.global_batch
    require(global_batch.req_ids == [key] and local.req_ids and all(rid == key for rid in local.req_ids)
            and len(global_batch.is_prefilling_np) == 1 and options["inputs_embeds"] is None)
    phase = "prefill" if global_batch.is_prefilling_np[0] else "decode"
    count = global_batch.num_tokens
    require(count == (32 if phase == "prefill" else 1) and 0 <= local.num_tokens <= count)
    require(options["positions"].data_ptr() == local.positions.data_ptr() and options["input_ids"].data_ptr() == local.input_ids.data_ptr())
    positions = bounded_vector(options["positions"], local.num_tokens, device)
    ids = bounded_vector(options["input_ids"], local.num_tokens, device)
    global_positions = bounded_vector(global_batch.positions, count, device)
    global_ids = bounded_vector(global_batch.input_ids, count, device)
    require(global_positions == (list(range(count)) if phase == "prefill" else [32])
            and len(set(positions)) == len(positions)
            and all(p in global_positions and token == global_ids[global_positions.index(p)] for p, token in zip(positions, ids, strict=True)))
    return {"phase": phase, "positions": positions, "input_ids": ids, "global_positions": global_positions, "global_input_ids": global_ids}


def cached_rows(layer, cache, latent, rope, slots, gathered, manager, report, device):
    require(cache is layer.kv_cache and checked_tensor(cache, device, torch.bfloat16).ndim == 3
            and tuple(cache.shape[1:]) == (64, 576) and cache.shape[0] > 0 and len(gathered) == 2)
    padded = manager._local_batch.num_tokens_after_padding
    require(0 < padded <= 32)
    rows = 2 * padded
    latent = checked_tensor(latent, device, torch.bfloat16)
    rope = checked_tensor(rope, device, torch.bfloat16)
    require(tuple(latent.shape) == (rows, 512) and tuple(rope.shape) == (rows, 1, 64)
            and latent.data_ptr() == gathered[0].data_ptr() and rope.data_ptr() == gathered[1].data_ptr())
    global_table = manager._global_batch_slot_mappings
    require(global_table.ndim == 2 and global_table.shape[0] == 1 and slots.ndim == 1 and slots.numel() == rows)
    global_slots = bounded_vector(global_table[0], len(report["global_positions"]), device)
    written = bounded_vector(slots, rows, device)
    order = bounded_vector(manager._padded_gather_idx, rows, device)
    mask = checked_tensor(manager._gathered_kv_write_mask, device, torch.bool).tolist()
    require(len(mask) == rows and written == [global_slots[i] if keep else -1 for i, keep in zip(order, mask, strict=True)])
    active = [slot for slot in written if slot >= 0]
    require(len(set(global_slots)) == len(global_slots) and sorted(active) == sorted(global_slots)
            and all(0 <= slot < cache.shape[0] * 64 for slot in active) and all(slot >= -1 for slot in written))
    start = manager.pcp_rank * padded
    owned = written[start:start + padded]
    expected = [global_slots[report["global_positions"].index(p)] for p in report["positions"]]
    require(owned == expected + [-1] * (padded - len(expected)))
    indices = [written.index(slot) for slot in global_slots]
    expected_cache = torch.cat((latent[indices], rope[indices, 0]), dim=-1)
    actual = cache[[s // 64 for s in global_slots], [s % 64 for s in global_slots]]
    require(torch.equal(actual, expected_cache))
    return actual.detach().contiguous().view(torch.uint8).cpu().numpy().tobytes()


def replace_method(stack, obj, name, replacement):
    previous = vars(obj).get(name)
    if name in vars(obj):
        stack.callback(setattr, obj, name, previous)
    else:
        stack.callback(delattr, obj, name)
    setattr(obj, name, replacement)


class Phase:
    def __init__(self, worker, key):
        self.device = worker.device
        self.runner = worker.model_runner
        self.manager = self.runner.pcp_manager
        self.group = get_pcp_group()
        self.key = key
        self.owner = get_ident()
        self.report = {}
        self.invalid = False
        self.active = None
        self.layers = {}
        self.cache = {}
        self.backend = None
        self.blocks = None
        self.gather_bytes = [0, 0]

    def install(self, stack):
        manager = self.manager
        require(manager.pcp_world_size == self.group.world_size == 2 and manager.pcp_rank == self.group.rank_in_group
                and manager.dcp_world_size == 1 and manager.shard_decode_requests and get_tp_group().world_size == 1)
        config = self.runner.model_config
        require(config.enforce_eager and config.use_mla and config.architecture in ("DeepseekV2ForCausalLM", "DeepseekV3ForCausalLM")
                and config.dtype == torch.bfloat16 and not hasattr(config.hf_text_config, "index_topk"))
        for module in self.runner.model.modules():
            if isinstance(module, MLAAttention):
                match = re.search(r"(?:^|\.)layers\.(\d+)\.", module.layer_name)
                require(match and int(match[1]) not in self.layers and module.use_pcp and module.pcp_shard_decode_requests
                        and module.kv_sharing_target_layer_name is None and module.hisparse_cache is None and module.kv_cache_dtype == "auto")
                self.layers[int(match[1])] = module
        require(0 < len(self.layers) <= 256 and sorted(self.layers) == list(range(config.hf_text_config.num_hidden_layers)))
        for index, layer in self.layers.items():
            self.watch_layer(stack, index, layer)
        stack.callback(self.runner.model.register_forward_pre_hook(self.on_input, with_kwargs=True).remove)
        original = self.group.all_gather

        def gather(tensor, *args, **kwargs):
            output = original(tensor, *args, **kwargs)
            if self.active is not None and get_ident() == self.owner:
                try:
                    order = len(self.active)
                    width = (512, 64)[order]
                    checked_tensor(tensor, self.device, torch.bfloat16)
                    require(tuple(tensor.shape) == (manager._local_batch.num_tokens_after_padding, width)
                            and (args[0] if args else kwargs.get("dim", -1)) == 0
                            and output.shape == (2 * tensor.shape[0], width)
                            and torch.equal(output.chunk(2, dim=0)[manager.pcp_rank], tensor))
                    self.active.append(output)
                    self.gather_bytes[order] += tensor.numel() * tensor.element_size()
                except Exception:
                    self.invalid = True
            return output

        replace_method(stack, self.group, "all_gather", gather)

    def on_input(self, module, args, kwargs):
        try:
            require(not self.report and not args and get_ident() == self.owner)
            self.report = model_inputs(self.manager, self.key, kwargs, self.device)
        except Exception:
            self.invalid = True

    def watch_layer(self, stack, index, layer):
        update = layer.update_kv_cache
        write = layer.impl.do_kv_cache_update

        def layer_update(*args, **kwargs):
            if get_ident() != self.owner:
                return update(*args, **kwargs)
            if self.active is not None:
                self.invalid = True
            self.active = []
            try:
                return update(*args, **kwargs)
            finally:
                self.active = None

        def layer_written(latent, rope, cache, slots, *args, **kwargs):
            outcome = write(latent, rope, cache, slots, *args, **kwargs)
            if get_ident() == self.owner and not self.invalid:
                try:
                    require(index not in self.cache and self.active is not None)
                    raw = cached_rows(layer, cache, latent, rope, slots, self.active, self.manager, self.report, self.device)
                    name = layer.attn_backend.get_name()
                    require(name == "FLASHMLA" and self.backend in (None, name) and self.blocks in (None, cache.shape[0]))
                    self.backend, self.blocks = name, cache.shape[0]
                    self.cache[index] = hashlib.sha256(raw).digest()
                except Exception:
                    self.invalid = True
            return outcome

        replace_method(stack, layer, "update_kv_cache", layer_update)
        replace_method(stack, layer.impl, "do_kv_cache_update", layer_written)

    def finished(self):
        require(not self.invalid and self.report and self.cache.keys() == self.layers.keys()
                and len(self.cache) > 0 and all(self.gather_bytes))
        return {**self.report, "kv_positions": self.report["global_positions"],
                "cache_sha256": hashlib.sha256(b"".join(self.cache[i] for i in range(len(self.cache)))).hexdigest(),
                "layer_count": len(self.cache), "collectives": [
                    {"input_bytes": size, "output_bytes": 2 * size, "calls": len(self.cache)} for size in self.gather_bytes]}


class PilotWorker(Worker):
    def init_device(self):
        result = super().init_device()
        try:
            from vllm.v1.attention.ops.flashmla import is_flashmla_dense_supported

            root = Path(vllm.__file__).parent
            require(vllm.__version__ == "0.35.0" and all(hashlib.sha256((root / path).read_bytes()).hexdigest() == pin
                                                       for path, pin in SOURCE_PINS.items())
                    and self.device.type == "cuda" and torch.cuda.get_device_capability(self.device)[0] == 9
                    and is_flashmla_dense_supported()[0])
            self._install_probe()
        except Exception:
            pass
        return result

    def _install_probe(self):
        candidate = os.environ["PILOT_LAYOUT_CANDIDATE"]
        require(re.fullmatch("[a-f0-9]{64}", candidate))
        runner = self.model_runner
        execute, sample_tokens, sample = runner.execute_model, runner.sample_tokens, runner.sample
        pending, history = {}, {}
        target = Path("/tmp") / ("pilot-layout-rank-" + str(self.rank) + ".json")

        def run(schedule, *args, **kwargs):
            pending.clear()
            requests = schedule.num_scheduled_tokens
            key = next(iter(requests), "")
            marker = re.fullmatch("cmpl-(pilot-" + candidate[:16] + "-[a-f0-9]{32})-0(?:-[a-f0-9]{8})?", key)
            if len(requests) != 1 or not marker or requests[key] not in (1, 32):
                return execute(schedule, *args, **kwargs)
            with ExitStack() as stack:
                try:
                    phase = Phase(self, key)
                    phase.install(stack)
                except Exception:
                    stack.close()
                    return execute(schedule, *args, **kwargs)
                output = execute(schedule, *args, **kwargs)
                try:
                    report = phase.finished()
                    require(runner.execute_model_state.input_batch is phase.manager._local_batch)
                    pending.update(key=key, marker=marker[1], phase=report, probe=phase,
                                   local=phase.manager._local_batch, global_batch=phase.manager.global_batch)
                except Exception:
                    pass
            return output

        def sampled(hidden, batch, *args, **kwargs):
            outcome = sample(hidden, batch, *args, **kwargs)
            if pending.get("sampling"):
                try:
                    result, counts, rejected = outcome
                    require(batch is pending["global_batch"] and batch.req_ids == [pending["key"]] and "token" not in pending
                            and counts.tolist() == [1] and rejected.tolist() == [0] and result.sampled_token_ids.numel() == 1)
                    pending["token"] = int(result.sampled_token_ids.item())
                except Exception:
                    pending["token"] = None
            return outcome

        def complete(*args, **kwargs):
            pending["sampling"] = bool(pending and runner.execute_model_state is not None
                                       and runner.execute_model_state.input_batch is pending.get("local"))
            output = sample_tokens(*args, **kwargs)
            try:
                if pending["sampling"] and type(pending.get("token")) is int and pending["token"] >= 0:
                    phase = pending["probe"]
                    report = {**pending["phase"], "sampled_token_id": pending["token"]}
                    if report["phase"] == "prefill":
                        history.clear()
                        history.update(request_id=pending["marker"], engine_request_id=pending["key"], candidate_digest=candidate,
                                       gpu_uuid=device_uuid(self.device.index), rank=self.rank, pcp_rank=phase.manager.pcp_rank,
                                       pcp_group=list(phase.group.ranks), backend=phase.backend,
                                       compute_capability=list(torch.cuda.get_device_capability(self.device)),
                                       capacity={"requested_memory": int(self.requested_memory), "model_memory_usage": int(runner.model_memory_usage),
                                                 "peak_activation_memory": int(self.peak_activation_memory),
                                                 "available_kv_cache_memory_bytes": int(self.available_kv_cache_memory_bytes),
                                                 "cache_num_blocks": phase.blocks, "cache_block_size": 64, "cache_dtype": "torch.bfloat16"},
                                       phases=[report])
                    elif (history.get("engine_request_id") == pending["key"] and len(history["phases"]) == 1
                          and history["phases"][0]["sampled_token_id"] == report["global_input_ids"][0]
                          and history["backend"] == phase.backend and history["capacity"]["cache_num_blocks"] == phase.blocks):
                        history["phases"].append(report)
                        temp = target.with_suffix(".tmp")
                        temp.write_text(json.dumps(history, separators=(",", ":")))
                        temp.replace(target)
            except Exception:
                history.clear()
            finally:
                pending.clear()
            return output

        runner.execute_model, runner.sample, runner.sample_tokens = run, sampled, complete
