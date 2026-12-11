import hashlib
import math
import re


class GenerationStream:
    def __init__(self, native=False, model=None):
        self.native, self.model = native, model
        self.response_id = self.finish = None
        self.output, self.usage = "", {}

    @staticmethod
    def identifier(frame, key, previous):
        if key not in frame:
            return previous
        value = frame[key]
        if not isinstance(value, str) or not value.strip() or len(value) > 512 or previous is not None and value != previous:
            raise ValueError(f"Inconsistent generation {key}")
        return value

    def accept(self, item):
        if not isinstance(item, dict) or item.get("error") is not None:
            raise ValueError("Inference stream reported an engine error")
        meta = item.get("meta_info", {}) if self.native else item
        if not isinstance(meta, dict):
            raise ValueError("Invalid generation metadata")
        self.response_id = self.identifier(meta, "id", self.response_id)
        self.model = self.identifier(item, "model", self.model)
        if self.native:
            text = item.get("text", self.output)
            counters = meta
            finish = meta.get("finish_reason")
            if isinstance(finish, dict):
                finish = finish.get("type", "unknown")
        else:
            choices = item.get("choices", [])
            if not isinstance(choices, list) or len(choices) > 1:
                raise ValueError("Unexpected parallel choices")
            choice = choices[0] if choices else {}
            if not isinstance(choice, dict) or type(choice.get("index", 0)) is not int or choice.get("index", 0) != 0:
                raise ValueError("Invalid generation choice index")
            delta = choice.get("delta", {})
            if not isinstance(delta, dict):
                raise ValueError("Invalid generation delta")
            content = choice.get("text", delta.get("content"))
            if content is None:
                content = ""
            if not isinstance(content, str):
                raise ValueError("Invalid generation content")
            text = self.output + content
            counters = item.get("usage")
            if counters is None:
                counters = {}
            finish = choice.get("finish_reason")
        if not isinstance(text, str) or not isinstance(counters, dict) or len(text) > 65536:
            raise ValueError("Invalid generation length or metadata")
        changed = text != self.output
        if finish not in (None, "stop", "length") or self.finish and (changed or finish not in (None, self.finish)):
            raise ValueError("Engine did not finish the requested text generation")
        usage = self.usage.copy()
        if changed:
            for key in ("completion_tokens", "completion_tokens_details", "total_tokens"):
                usage.pop(key, None)
        usage.update(counters)
        self.output, self.usage, self.finish = text, usage, finish or self.finish
        return changed

    def accept_chat(self, item):
        if not isinstance(item, dict) or item.get("object", "chat.completion.chunk") != "chat.completion.chunk":
            raise ValueError("Expected an OpenAI chat stream")
        choices = item.get("choices", [])
        if not isinstance(choices, list) or any(not isinstance(c, dict) or "text" in c or "message" in c for c in choices):
            raise ValueError("Expected incremental chat content")
        return self.accept(item)

    def completed_chat_usage(self, limit):
        usage = self.usage
        if any(type(usage.get(k)) is not int or usage[k] <= 0 for k in ("prompt_tokens", "completion_tokens")):
            return False
        total = usage["prompt_tokens"] + usage["completion_tokens"]
        return usage["completion_tokens"] <= limit and (
            "total_tokens" not in usage or type(usage["total_tokens"]) is int and usage["total_tokens"] == total)


def matches_protocol(value, expected):
    return (type(value) is dict and value == expected
            and all(type(value[key]) is type(item) for key, item in expected.items()))


def valid_serving_sample(value, text, max_tokens, *, complete=False):
    fields = {"output_chars", "output_sha256", "content_chunks", "ttft_ms", "tpot_estimate_ms", "prompt_tokens", "completion_tokens"}
    return (type(value) is dict and set(value) - {"generation_protocol", "finish_reason"} == fields
            and ("finish_reason" not in value or value["finish_reason"] in ("stop", "length"))
            and type(value["output_chars"]) is int and 0 <= value["output_chars"] <= 65536
            and type(value["output_sha256"]) is str and re.fullmatch("[a-f0-9]{64}", value["output_sha256"])
            and (text is None or type(text) is str and value["output_chars"] == len(text) and value["output_sha256"] == hashlib.sha256(text.encode()).hexdigest())
            and type(value["content_chunks"]) is int and 0 <= value["content_chunks"] <= min(4096, value["output_chars"])
            and bool(value["output_chars"]) == bool(value["content_chunks"]) == (value["ttft_ms"] is not None)
            and all(v is None or type(v) in (int, float) and math.isfinite(v) and 0 <= v <= 300000
                    for v in (value["ttft_ms"], value["tpot_estimate_ms"]))
            and all(v is None or type(v) is int and v >= 0 for v in (value["prompt_tokens"], value["completion_tokens"]))
            and (not complete or value["output_chars"] and value["prompt_tokens"] and value["completion_tokens"])
            and (value["completion_tokens"] is None or value["completion_tokens"] <= max_tokens))
