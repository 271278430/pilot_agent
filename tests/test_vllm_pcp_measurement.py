import pytest

from pilot_infra import benchmark
from pilot_infra.store import digest
from pilot_infra.vllm_pcp_measurement import pcp_probe_payload, verify_pcp_layout


@pytest.fixture
def pcp_probe():
    layers = 2
    model = "deepseek"
    candidate = "a" * 64
    marker = "pilot-" + candidate[:16] + "-" + "b" * 32
    prompt = benchmark.input_tokens(32, {"cache_mode": "cold", "seed": 17}, "parallel-forward", 8192)
    ids = [24, 32]
    uuids = ["GPU-12345678-1234-1234-1234-00000000000" + str(i) for i in range(2)]
    layout = {"tensor_parallel_size": 1, "prefill_context_parallel_size": 2}
    plan = {"model_asset": model, "serving": {"parallel": layout}}
    geometry = {"world_size": 2, "ranks": [{"rank": i, "prefill_context_rank": i, "tensor_rank": 0, "pipeline_rank": 0,
                "layer_start": 0, "layer_end": layers} for i in range(2)]}
    capacity = {**layout, "layers": layers, "cache_dtype": "torch.bfloat16", "cache_block_size": 64,
                "cache_bytes_per_block_per_rank": 64 * layers * 1152, "required_cache_blocks": 3, "required_kv_bytes_per_rank": 3 * 64 * layers * 1152}
    identity = {"model": model, "id": "cmpl-" + marker}
    choices = [{"text": "four", "prompt_token_ids": prompt, "index": 0, "token_ids": [ids[0]]},
               {"text": " two", "finish_reason": "length", "index": 0, "token_ids": [ids[1]]}]
    sample = {"ok": True, "sse_done": True, "request_payload_sha256": digest({**pcp_probe_payload(model, marker, prompt), "stream": True}),
              "client_request_id": marker, "input_tokens": 32, "output_tokens": 2, "output": "four two",
              "events": [{**identity, "choices": [c]} for c in choices] +
              [{**identity, "choices": [], "usage": {"prompt_tokens": 32, "completion_tokens": 2}}]}
    workers = []
    for rank in range(2):
        row = {"request_id": marker, "candidate_digest": candidate, "engine_request_id": "cmpl-" + marker + "-0-aaaabbbb",
               "gpu_uuid": uuids[rank], "rank": rank, "pcp_rank": rank, "pcp_group": [0, 1], "backend": "FLASHMLA", "compute_capability": [9, 0],
               "capacity": {"model_memory_usage": 1 << 20, "peak_activation_memory": 4096, "requested_memory": 12 << 20,
                            "available_kv_cache_memory_bytes": 4 << 20, "cache_block_size": 64, "cache_num_blocks": 10,
                            "cache_dtype": "torch.bfloat16"}, "phases": []}
        for stage in ("prefill", "decode"):
            prefill = stage == "prefill"
            positions = ((list(range(8)) + list(range(24, 32)) if rank == 0 else list(range(8, 24)))
                         if prefill else ([32] if rank == 0 else []))
            row["phases"].append({"phase": stage, "positions": positions, "global_positions": list(range(32)) if prefill else [32],
                "global_input_ids": prompt if prefill else [ids[0]], "input_ids": [prompt[p] if prefill else ids[0] for p in positions],
                "kv_positions": list(range(32)) if prefill else [32], "cache_sha256": ("a" if prefill else "b") * 64,
                "layer_count": layers, "sampled_token_id": ids[0 if prefill else 1], "collectives": [
                    {"input_bytes": n, "output_bytes": 2 * n, "calls": layers} for n in
                    [width * layers * (16 if prefill else 1) * 2 for width in (512, 64)]]})
        workers.append(row)
    return plan, geometry, candidate, sample, {"workers": workers, "gpu_uuids": uuids}, 8192, capacity


def test_bind_both_original_hopper_ranks_two_sampled_tokens_and_each_full_kv_replica(pcp_probe):
    checked = verify_pcp_layout(*pcp_probe)
    assert checked["status"] == "captured" and checked["pcp_measurement"]["sampled_token_ids"] == [24, 32]
    assert [row["decode_positions"] for row in checked["ranks"]] == [[32], []] and len(checked["rank_budgets"]) == 2


@pytest.mark.parametrize("defect", ["request_digest", "output_token", "prompt_token", "missing_finish", "peer_engine_id", "group", "gpu",
                                   "cache", "decode_owner", "incomplete_decode_replica", "wrong_gather", "missing_layer", "short_budget",
                                   "unloaded_backend", "blackwell", "duplicate_uuid", "wrong_input", "different_sampler", "other_partition"])
def test_rejects_mismatched_placement_stream_cache_budget_and_collective(pcp_probe, defect):
    _, geometry, _, sample, capture, _, _ = pcp_probe
    row = capture["workers"][1]
    prefill, decode = row["phases"]
    if defect == "request_digest":
        sample["request_payload_sha256"] = "0" * 64
    elif defect == "output_token":
        sample["events"][0]["choices"][0]["token_ids"] = [89]
    elif defect == "prompt_token":
        sample["events"][0]["choices"][0]["prompt_token_ids"] = [1] * 32
    elif defect == "missing_finish":
        del sample["events"][1]["choices"][0]["finish_reason"]
    elif defect == "peer_engine_id":
        row["engine_request_id"] = row["engine_request_id"][:-1] + "c"
    elif defect == "group":
        row["pcp_group"] = [1, 0]
    elif defect == "gpu":
        row["gpu_uuid"] = capture["gpu_uuids"][0]
    elif defect == "cache":
        prefill["cache_sha256"] = "7" * 64
    elif defect == "decode_owner":
        decode.update(positions=[32], input_ids=[24])
    elif defect == "incomplete_decode_replica":
        decode["kv_positions"] = []
    elif defect == "wrong_gather":
        decode["collectives"][1]["output_bytes"] //= 2
    elif defect == "missing_layer":
        prefill["layer_count"] -= 1
    elif defect == "short_budget":
        row["capacity"]["cache_num_blocks"] = 1
    elif defect == "unloaded_backend":
        row["backend"] = "TRITON_MLA"
    elif defect == "blackwell":
        row["compute_capability"] = [10, 0]
    elif defect == "duplicate_uuid":
        capture["gpu_uuids"][1] = capture["gpu_uuids"][0]
    elif defect == "wrong_input":
        prefill["input_ids"] = prefill["input_ids"][::-1]
    elif defect == "different_sampler":
        decode["sampled_token_id"] = 24
    elif defect == "other_partition":
        geometry["ranks"][1]["prefill_context_rank"] = 0
    with pytest.raises(ValueError):
        verify_pcp_layout(*pcp_probe)


@pytest.mark.pilot_scenario("resource_selection", workflow="hybrid_rank_evidence")
@pytest.mark.parametrize("defect", ["none", "foreign_gpu", "changed_completion"])
def test_loopback_completion_and_registered_rank_rows_pass_through_measure_layout(pcp_probe, defect):
    import json
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from types import SimpleNamespace

    from pilot_infra.fleet_worker import PCP_FLAGS
    from pilot_infra.parallel_layout import single_layout
    from pilot_infra.parallel_measurement import measure_layout, pcp_capacity_for_plan

    plan, _, candidate, sample, capture, vocabulary, _ = pcp_probe
    plan.update(machine_id="node", gpu_ids=[2, 4], workload={"concurrency": [1], "input_lengths": [32]})
    plan["serving"].update(context_length=128, disable_cuda_graph=True, attention_backend="flashmla")
    config = {"architectures": ["DeepseekV2ForCausalLM"], "model_type": "deepseek_v2", "kv_lora_rank": 512, "qk_rope_head_dim": 64,
              "num_hidden_layers": 2, "num_attention_heads": 8, "max_position_embeddings": 1024, "torch_dtype": "bfloat16"}
    files = [{"path": name, "bytes": 1024, "sha256": "f" * 64} for name in ("config.json", "tokenizer.json", "model.safetensors")]
    model = {"id": plan["model_asset"], "server_id": "node", "manifest_digest": digest(files),
             "manifest": {"digest": digest(files), "bytes": 3072, "config": config, "files": files}}
    image = {"engine": "vllm", "server_id": "node", "platform": "cuda", "digest": "sha256:" + "b" * 64,
             "stack_recipe": {"attention_backends": ["flashmla"]}, "environment": {"packages": {"vllm": "0.35.0"},
                 "cli_checks": {"vllm_server_help": True}, "cli_diagnostics": {"vllm_server_help": {"status": "ok", "available_flags": sorted(PCP_FLAGS)}}}}
    issued = []
    class Endpoint(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            issued.append((self.path, self.headers.get("X-Request-Id"), payload))
            frames = [{**event, "id": "cmpl-" + payload["request_id"]} for event in sample["events"]]
            if defect == "changed_completion":
                frames[1]["choices"][0]["token_ids"] = [17]
            data = ("".join("data: " + json.dumps(event) + "\n\n" for event in frames) + "data: [DONE]\n\n").encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Endpoint) as server:
        serving = threading.Thread(target=server.serve_forever)
        serving.start()
        identity = {"container_id": "a" * 64, "runtime": "docker", "device_uuid_digest": digest(capture["gpu_uuids"])}
        def layout_trace(nonce, actual_identity):
            path, header, payload = issued[0]
            assert actual_identity == identity and path == "/v1/completions" and nonce == header == payload["request_id"]
            assert payload["return_token_ids"] and payload["cache_salt"] == nonce
            for row in capture["workers"]:
                row.update(request_id=nonce, engine_request_id="cmpl-" + nonce + "-0-a1b2c3d4")
            if defect == "foreign_gpu":
                capture["gpu_uuids"].reverse()
            return capture
        engine = SimpleNamespace(candidate={"serving": plan["serving"], "digest": candidate}, task={"plan": plan, "_operation_id": "job"},
                                 model=model, image=image, layout_trace=layout_trace, endpoint=lambda: f"http://127.0.0.1:{server.server_port}")
        try:
            result = measure_layout(engine, identity, None, vocabulary)
        finally:
            server.shutdown()
            serving.join(2)
    assert len(issued) == 1, result
    if defect == "none":
        assert result["status"] == "captured", result
        geometry = single_layout(plan, model, image)
        capacity = pcp_capacity_for_plan(plan, model, image)
        archived = verify_pcp_layout(plan, geometry, candidate, result["sample"], result["raw"], vocabulary, capacity)
        assert all(result[k] == archived[k] for k in ("ranks", "pcp_measurement", "rank_budgets"))
        assert result["raw_sha256"] == digest(capture)
    else:
        assert result["status"] == "unconfirmed"
        assert result["reason"] == ("device_mismatch" if defect == "foreign_gpu" else "pcp_sampled_tokens")
