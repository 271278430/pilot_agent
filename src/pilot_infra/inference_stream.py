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
