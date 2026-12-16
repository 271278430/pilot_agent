import ast
import hashlib
import os
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
WORKER = ROOT / "src/pilot_infra/vllm_pcp_worker.py"


def functions(source, names, scope):
    nodes = [n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.FunctionDef) and n.name in names]
    assert sorted(n.name for n in nodes) == sorted(names)
    exec("from __future__ import annotations\n" + "\n".join(ast.unparse(n) for n in nodes), scope)
    return scope


@pytest.fixture(scope="module")
def original():
    root = Path(os.environ.get("PILOT_TEST_VLLM_035_ROOT", ROOT / ".local/vllm-0.35.0/vllm"))
    if not root.is_dir():
        pytest.skip("Set PILOT_TEST_VLLM_035_ROOT to the vllm package from the 0.35.0 sdist")
    tree = ast.parse(WORKER.read_text(encoding="utf-8"))
    pins = ast.literal_eval(next(n.value for n in tree.body if isinstance(n, ast.Assign) and n.targets[0].id == "SOURCE_PINS"))
    sources = {}
    for path, pin in pins.items():
        data = (root / path).read_bytes()
        assert hashlib.sha256(data).hexdigest() == pin
        sources[path] = data.decode()
    return sources


def test_official_worker_executes_partitioned_batch_and_samples_the_restored_global_batch(original):
    runner = original["v1/worker/gpu/model_runner.py"]
    assert "self.pcp_manager.partition_batch(input_batch, batch_desc)" in runner
    assert "model_output = self.model(**model_inputs)" in runner
    assert "self.pcp_manager.restore_for_sampling(hidden_states, aux_hidden_states)" in runner
    assert "self.model_runner.execute_model(" in original["v1/worker/gpu_worker.py"]
    assert "ops.concat_and_cache_mla(" in original["v1/attention/backend.py"]


@pytest.fixture(scope="module")
def replay(original):
    torch = pytest.importorskip("torch")
    np = pytest.importorskip("numpy")
    pcp = functions(original["v1/worker/gpu/pcp_manager.py"], {"replicated_requests", "_iter_rank_chunks"}, {"np": np})
    partition = type("PCP", (), {k: pcp[k] for k in ("replicated_requests", "_iter_rank_chunks")})
    loaded = WORKER.read_text(encoding="utf-8")
    tree = ast.parse(loaded)
    local = {"torch": torch, "hashlib": hashlib}
    exec("import re\nfrom threading import get_ident\n" + "\n".join(ast.unparse(n) for n in tree.body
         if isinstance(n, ast.FunctionDef) or isinstance(n, ast.ClassDef) and n.name == "Phase"), local)
    upstream = functions(original["v1/attention/ops/pcp.py"],
                         {"_gather_prefill_cache_inputs", "maybe_gather_mla_latent_cache_inputs"}, {"torch": torch})
    functions(original["model_executor/layers/attention/mla_attention.py"], {"update_kv_cache"}, upstream)
    return torch, np, partition, local, upstream


@pytest.mark.parametrize("phase", ["prefill", "decode"])
@pytest.mark.parametrize("defect", ["none", "wrong_slot", "partial_copy", "wrong_projection", "foreign_request"])
def test_official_pcp_chunks_and_mla_gathers_match_returned_bf16_cache_rows(replay, phase, defect):
    torch, np, partition, local, upstream = replay
    prefill = phase == "prefill"
    key = "cmpl-probe-0-12345678"
    global_positions = list(range(32)) if prefill else [32]
    count = len(global_positions)
    manager = partition()
    manager.pcp_world_size, manager.dcp_world_size, manager.shard_decode_requests = 2, 1, True
    positions = [[global_positions[offset + i] for _, offset, size in manager._iter_rank_chunks(
        rank, np.array([count]), np.array([prefill])) for i in range(size)] for rank in (0, 1)]
    assert positions == ([list(range(8)) + list(range(24, 32)), list(range(8, 24))] if prefill else [[32], []])
    padded = max(map(len, positions))
    slot = {p: (7 * p + 35) % 127 for p in global_positions}
    slots = torch.tensor([x for order in positions for x in [*[slot[p] for p in order], *([-1] * (padded - len(order)))]])
    manager._global_batch_slot_mappings = torch.tensor([[slot[p] for p in global_positions]])
    manager._padded_gather_idx = torch.tensor([i for order in positions for i in
        [*[global_positions.index(p) for p in order], *([0] * (padded - len(order)))]])
    manager._gathered_kv_write_mask = slots >= 0
    def run_rank(rank):
        manager.pcp_rank = rank
        order = positions[rank]
        def slab(peer, width):
            values = [p + 2 * width // 64 for p in positions[peer]] + [-1] * (padded - len(positions[peer]))
            return torch.tensor(values, dtype=torch.bfloat16).view(-1, 1).expand(padded, width).contiguous()
        def gather(tensor, dim):
            assert dim == 0
            return torch.cat([tensor if i == rank else slab(i, tensor.shape[-1]) for i in (0, 1)])
        group = SimpleNamespace(world_size=2, rank_in_group=rank, ranks=[0, 1], all_gather=gather)
        global_batch = SimpleNamespace(num_tokens=count, req_ids=[key], is_prefilling_np=[prefill],
                                       positions=torch.tensor(global_positions), input_ids=torch.tensor([p + 73 for p in global_positions]))
        batch = SimpleNamespace(num_tokens=len(order), num_tokens_after_padding=padded, req_ids=[key],
                                positions=torch.tensor(order + [0] * (padded-len(order)), dtype=torch.int64),
                                input_ids=torch.tensor([p + 73 for p in order] + [0] * (padded-len(order)), dtype=torch.int64))
        manager.global_batch, manager._local_batch = global_batch, batch
        upstream.update(get_pcp_group=lambda: group, in_piecewise_cudagraph=lambda: False)
        class Attention(torch.nn.Module):
            update_kv_cache = upstream["update_kv_cache"]

            def __init__(self):
                super().__init__()
                self.layer_name = "model.layers.0.self_attn.attn"
                self.use_pcp = self.pcp_shard_decode_requests = True
                self.kv_sharing_target_layer_name = self.hisparse_cache = None
                self.kv_cache_dtype = "auto"
                self.kv_cache = torch.full((2, 64, 576), -88, dtype=torch.bfloat16)
                self.attn_backend = SimpleNamespace(get_name=lambda: "FLASHMLA")
                self.impl = SimpleNamespace(do_kv_cache_update=self.write)
                self._k_scale_float = 1.0

            def write(self, latent, rope, cache, actual_slots, *_):
                require_rows = actual_slots.tolist()
                for index, address in enumerate(require_rows):
                    if address >= 0 and not (defect == "partial_copy" and address == slot[global_positions[0]]):
                        cache[address//64, address%64] = torch.cat([latent[index], rope[index, 0]])
                if defect == "wrong_projection":
                    cache[slot[global_positions[0]]//64, slot[global_positions[0]]%64, 512] += 1

            def forward(self, **kwargs):
                actual_slots = slots.clone()
                if defect == "wrong_slot":
                    actual_slots[:2] = actual_slots[:2].flip(0)
                self.update_kv_cache(slab(rank, 512), slab(rank, 64).unsqueeze(1), self.kv_cache, actual_slots,
                                     SimpleNamespace(num_decode_tokens=0 if prefill else 1), "auto", None)

        model = Attention()
        local.update(MLAAttention=Attention, get_pcp_group=lambda: group, get_tp_group=lambda: SimpleNamespace(world_size=1))
        config = SimpleNamespace(enforce_eager=True, use_mla=True, architecture="DeepseekV2ForCausalLM",
                                 dtype=torch.bfloat16, hf_text_config=SimpleNamespace(num_hidden_layers=1))
        runner = SimpleNamespace(pcp_manager=manager, model=model, model_config=config)
        trace = local["Phase"](SimpleNamespace(model_runner=runner, device=torch.device("cpu")), key)
        if defect == "foreign_request":
            batch.req_ids = ["other"]
        with ExitStack() as stack:
            trace.install(stack)
            model(input_ids=batch.input_ids, positions=batch.positions, inputs_embeds=None)
            if defect != "none":
                with pytest.raises(ValueError):
                    trace.finished()
                return None
            result = trace.finished()
            assert result["phase"] == phase and result["kv_positions"] == global_positions and result["positions"] == order
            assert result["collectives"] == [{"input_bytes": padded * width * 2, "output_bytes": padded * width * 4, "calls": 1}
                                             for width in (512, 64)]
        assert group.all_gather == gather
        return result

    reports = [run_rank(rank) for rank in (0, 1)]
    if defect == "none":
        assert len(reports) == 2 and reports[0]["cache_sha256"] == reports[1]["cache_sha256"]
