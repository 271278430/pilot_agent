import math
import re
import uuid

from .deployment_comparison import require
from .inference_http import request
from .store import digest


def ngram_setting(info, args, serving):
    if (info.get("version") != "0.5.17" or args.get("device") != "cuda"
            or type(args.get("max_running_requests")) is not int or args["max_running_requests"] < 1
            or type(serving.get("max_running_requests")) is not int or args["max_running_requests"] != serving["max_running_requests"]
            or args.get("enable_mixed_chunk") is not False or args.get("enable_dp_attention") is not False
            or type(args.get("disable_overlap_schedule")) is not bool or not isinstance(args.get("attention_backend"), str)
            or args["attention_backend"] != serving.get("attention_backend")
            or type(args.get("page_size")) is not int or args["page_size"] < 1
            or args["page_size"] > 1 and args.get("attention_backend") != "flashinfer"
            or any(key not in args or args[key] is not None for key in ("speculative_draft_model_path", "speculative_ngram_external_corpus_path"))):
        return None
    if "speculative_algorithm" in args and args["speculative_algorithm"] is None:
        return "disabled"
    if args.get("speculative_algorithm") == "NGRAM" and type(args.get("speculative_num_draft_tokens")) is int and args["speculative_num_draft_tokens"] == 16:
        return "NGRAM"
    return None


def probe_payload(request_id):
    return {"rid": request_id, "input_ids": [16, 17, 18, 19] * 8,
            "sampling_params": {"temperature": 0, "max_new_tokens": 32, "ignore_eos": True}}


def measure_ngram(engine, identity, guard):
    nonce = uuid.uuid4().hex
    payload = probe_payload(nonce)
    sample = request(engine.endpoint() + "/generate", payload, sglang_native=True, client_request_id=nonce, guard=guard)
    return {"protocol": "sglang-0.5.17-ngram16", "candidate_digest": engine.candidate["digest"],
            "job_id": engine.task.get("_operation_id"), "container_id": identity["container_id"], "payload": payload, "sample": sample}


def draft_counts(meta, output_tokens):
    error = "speculative_request_unverified"
    require(isinstance(meta, dict) and type(output_tokens) is int and output_tokens > 0
            and isinstance(meta.get("finish_reason"), dict) and meta["finish_reason"].get("type") == "length"
            and type(meta.get("completion_tokens")) is int and meta["completion_tokens"] == output_tokens, error)
    accepted, proposed, steps = (meta.get(k) for k in ("spec_num_correct_drafts", "spec_num_proposed_drafts", "spec_verify_ct"))
    require(all(type(v) is int for v in (accepted, proposed, steps)) and 0 < steps <= output_tokens and proposed == steps * 15
            and 0 <= accepted <= proposed and accepted + steps <= output_tokens + 15 and type(meta.get("spec_accept_rate")) in (int, float)
            and 0 <= meta["spec_accept_rate"] <= 1
            and math.isclose(meta["spec_accept_rate"], accepted / proposed, rel_tol=1e-9, abs_tol=1e-12), error)
    return accepted, proposed, steps


def verified_ngram(probe, candidate_digest, job_id, container_id, other_ids, started, finished):
    error = "speculative_request_unverified"
    require(isinstance(probe, dict) and probe.get("protocol") == "sglang-0.5.17-ngram16" and
            probe.get("candidate_digest") == candidate_digest and probe.get("job_id") == job_id and
            probe.get("container_id") == container_id and bool(container_id) and bool(job_id), error)
    sample = probe.get("sample")
    require(isinstance(sample, dict) and sample.get("ok") is True and bool(sample.get("output")), error)
    nonce = sample.get("client_request_id")
    require(isinstance(nonce, str) and re.fullmatch("[a-f0-9]{12}4[a-f0-9]{3}[89ab][a-f0-9]{15}", nonce)
            and nonce not in other_ids and digest(probe.get("payload")) == digest(probe_payload(nonce)), error)
    require(all(type(sample.get(k)) in (int, float) and math.isfinite(sample[k]) for k in ("started_at", "finished_at"))
            and started <= sample["started_at"] <= sample["finished_at"] <= finished, error)
    events = sample.get("events")
    require(isinstance(events, list) and 0 < len(events) <= 64 and all(isinstance(e, dict) and isinstance(e.get("meta_info"), dict)
            and e["meta_info"].get("id") == nonce for e in events), error)
    require(all(not e.get("error") and e["meta_info"].get("finish_reason") is None for e in events[:-1])
            and not events[-1].get("error") and events[-1].get("text") == sample["output"], error)
    last = events[-1]["meta_info"]
    require(type(last.get("prompt_tokens")) is int and last["prompt_tokens"] == 32
            and all(type(sample.get(k)) is int and sample[k] == 32 for k in ("input_tokens", "output_tokens")), error)
    accepted, proposed, steps = draft_counts(last, 32)
    return {"request_id": nonce, "proposed_drafts": proposed, "accepted_drafts": accepted, "verify_steps": steps,
            "acceptance_rate": accepted / proposed, "draft_tokens_per_step": 16}


def review_ngram(raw, candidate_digest, job_id, container_id, started, other_ids=None):
    require(raw.get("job_id") == job_id and raw.get("candidate_digest") == candidate_digest
            and raw.get("gates", {}).get("speculative_decoding") is True
            and raw.get("runtime_settings", {}).get("speculative_algorithm") == "NGRAM", "speculative_request_unverified")
    if other_ids is None:
        rows = [*raw["quality"], *(row for case in raw["cases"] for row in [*case["warmup"], *case["rows"]])]
        other_ids = {row["client_request_id"] for row in rows}
        other_ids.update(event.get("id") or event.get("meta_info", {}).get("id") for row in rows for event in row["events"])
    stats = verified_ngram(raw.get("speculative_probe"), candidate_digest, job_id, container_id, other_ids, started, raw["observed_at"])
    stats["measured_workload"] = measured_drafts(raw["cases"])
    return stats


def measured_drafts(cases):
    requests, accepted, proposed, steps = 0, 0, 0, 0
    for case in cases:
        for row in case["rows"]:
            events = row.get("events")
            require(row.get("ok") is True and isinstance(events, list) and events and isinstance(events[-1], dict)
                    and row.get("output_tokens") == case["expected_output_tokens"], "speculative_request_unverified")
            a, p, s = draft_counts(events[-1].get("meta_info"), case["expected_output_tokens"])
            requests += 1
            accepted += a
            proposed += p
            steps += s
    require(requests, "speculative_request_unverified")
    return {"requests": requests, "accepted_drafts": accepted, "proposed_drafts": proposed, "verify_steps": steps,
            "acceptance_rate": accepted / proposed}
