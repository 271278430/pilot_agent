import re

from . import benchmark
from .inference_stream import GenerationStream
from .resource_assessment import mla_pcp_rank_budgets
from .store import digest


def _require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _tokens(value):
    return type(value) is list and all(type(n) is int and 0 <= n < 2**31 for n in value)


def pcp_probe_payload(model, marker, prompt):
    return {"model": model, "request_id": marker, "prompt": prompt, "temperature": 0, "max_tokens": 2, "ignore_eos": True,
            "stream_options": {"include_usage": True}, "cache_salt": marker, "return_token_ids": True}


def _request_tokens(plan, candidate, sample, vocabulary):
    marker = sample.get("client_request_id")
    _require(type(candidate) is str and re.fullmatch("[a-f0-9]{64}", candidate) and type(marker) is str
             and re.fullmatch("pilot-" + candidate[:16] + "-[a-f0-9]{32}", marker), "probe_identity")
    prompt = benchmark.input_tokens(32, {"cache_mode": "cold", "seed": 17}, "parallel-forward", vocabulary)
    model = plan["model_asset"]
    issued = pcp_probe_payload(model, marker, prompt)
    _require(sample.get("ok") is True and sample.get("sse_done") is True and type(sample.get("input_tokens")) is int
             and sample["input_tokens"] == 32 and type(sample.get("output_tokens")) is int and sample["output_tokens"] == 2
             and sample.get("request_payload_sha256") == digest({**issued, "stream": True}), "pcp_request_unverified")
    events = sample.get("events")
    _require(type(events) is list and 0 < len(events) <= 64, "response_identity")
    stream = GenerationStream(model=model)
    input_ids, generated = [], []
    for event in events:
        _require(type(event) is dict and event.get("id") == "cmpl-" + marker and event.get("model") == model, "response_identity")
        stream.accept(event)
        choices = event["choices"]
        _require(type(choices) is list and len(choices) <= 1, "response_identity")
        for choice in choices:
            _require(type(choice) is dict and type(choice.get("index")) is int and choice["index"] == 0, "response_identity")
            if choice.get("prompt_token_ids") is not None:
                ids = choice["prompt_token_ids"]
                _require(not input_ids and _tokens(ids) and ids == prompt, "pcp_prompt_tokens")
                input_ids = ids
            if choice.get("token_ids") is not None:
                ids = choice["token_ids"]
                _require(_tokens(ids) and len(generated) + len(ids) <= 2, "pcp_sampled_tokens")
                generated.extend(ids)
    _require(input_ids == prompt and len(generated) == 2 and stream.finish == "length" and stream.output and stream.output == sample["output"]
             and stream.usage.get("prompt_tokens") == 32 and stream.usage.get("completion_tokens") == 2, "response_identity")
    return marker, prompt, generated


def verify_pcp_layout(plan, geometry, candidate, sample, capture, vocabulary, capacity):
    layout = plan["serving"]["parallel"]
    _require(type(capacity) is dict and geometry.get("world_size") == 2 and layout.get("prefill_context_parallel_size") == 2
             and all(layout.get(k, 1) == 1 for k in ("tensor_parallel_size", "pipeline_parallel_size", "decode_context_parallel_size"))
             and not layout.get("enable_expert_parallel") and not layout.get("pipeline_layers")
             and capacity.get("cache_block_size") == 64 and capacity.get("cache_dtype") == "torch.bfloat16",
             "pcp_capacity_unverified")
    marker, prompt, generated = _request_tokens(plan, candidate, sample, vocabulary)
    rows, uuids = capture.get("workers"), capture.get("gpu_uuids")
    ranks = geometry.get("ranks")
    _require(type(rows) is list and len(rows) == 2 and type(ranks) is list and len(ranks) == 2
             and type(uuids) is list and len(uuids) == 2 and all(type(v) is str and re.fullmatch(
                 r"GPU-[a-fA-F0-9]{8}(?:-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}", v) for v in uuids)
             and len({v.lower() for v in uuids}) == 2 and all(type(row) is dict and type(row.get("rank")) is int for row in rows),
             "rank_inventory")
    rows = sorted(rows, key=lambda row: row["rank"])
    budget = mla_pcp_rank_budgets(capacity, rows)
    layers = capacity["layers"]
    _require(type(layers) is int and 1 <= layers <= 256, "pcp_layer_inventory")
    for rank, (row, expected) in enumerate(zip(rows, ranks, strict=True)):
        engine_id = row.get("engine_request_id")
        _require(row["rank"] == expected["rank"] == expected["prefill_context_rank"] == rank
                 and expected["tensor_rank"] == expected["pipeline_rank"] == expected["layer_start"] == 0 and expected["layer_end"] == layers
                 and row.get("gpu_uuid") == uuids[rank] and row.get("request_id") == marker and row.get("candidate_digest") == candidate
                 and type(engine_id) is str and re.fullmatch("cmpl-" + marker + "-0(?:-[0-9a-f]{8})?", engine_id)
                 and engine_id == rows[0].get("engine_request_id"), "rank_or_request_mismatch")
        capability = row.get("compute_capability")
        _require(row.get("backend") == "FLASHMLA" and type(capability) is list and len(capability) == 2
                 and _tokens(capability) and capability[0] == 9 and capability[1] < 10, "pcp_dense_flashmla_backend")
        phases = row.get("phases")
        _require(type(phases) is list and len(phases) == 2, "pcp_phase_inventory")
        for step, phase in enumerate(phases):
            global_positions = list(range(32)) if step == 0 else [32]
            positions = ((list(range(8)) + list(range(24, 32)) if rank == 0 else list(range(8, 24)))
                         if step == 0 else ([32] if rank == 0 else []))
            global_ids = prompt if step == 0 else generated[:1]
            local_ids = [global_ids[p - global_positions[0]] for p in positions]
            expected_vectors = {"global_positions": global_positions, "global_input_ids": global_ids,
                                "positions": positions, "input_ids": local_ids, "kv_positions": global_positions}
            _require(type(phase) is dict and phase.get("phase") == ("prefill", "decode")[step] and all(
                _tokens(phase.get(k)) and phase[k] == v for k, v in expected_vectors.items()), "pcp_query_or_kv_positions")
            _require(type(phase.get("sampled_token_id")) is int and phase["sampled_token_id"] == generated[step], "pcp_sampled_tokens")
            _require(type(phase.get("layer_count")) is int and phase["layer_count"] == layers
                     and type(phase.get("cache_sha256")) is str and re.fullmatch("[a-f0-9]{64}", phase["cache_sha256"])
                     and rows[0]["phases"][step]["cache_sha256"] == phase["cache_sha256"], "pcp_cache_replicas")
            transfers = phase.get("collectives")
            _require(type(transfers) is list and len(transfers) == 2, "pcp_latent_collectives")
            for transfer, width in zip(transfers, (512, 64), strict=True):
                size = (16 if step == 0 else 1) * layers * width * 2
                _require(type(transfer) is dict and all(type(v) is int for v in transfer.values())
                         and transfer == {"input_bytes": size, "output_bytes": 2 * size, "calls": layers}, "pcp_latent_collectives")
    return {"status": "captured", "ranks": [{"rank": row["rank"], "gpu_uuid": row["gpu_uuid"],
            "prefill_positions": row["phases"][0]["positions"], "decode_positions": row["phases"][1]["positions"]} for row in rows],
            "pcp_measurement": {"input_tokens": 32, "output_tokens": 2, "sampled_token_ids": generated,
                "decode_owner_rank": 0, "replicated_kv_layers": layers, "kv_replica_ranks": [0, 1],
                "cache_sha256_by_phase": [p["cache_sha256"] for p in rows[0]["phases"]]},
            "rank_budgets": budget}
