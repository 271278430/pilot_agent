"""Frozen synthetic input policy shared across candidates and engine protocols."""

import hashlib
import json
import random
from collections import Counter
from pathlib import Path

from .store import digest


def model_vocabulary(model):
    if model.get("server_id"):
        config = (model.get("manifest") or {}).get("config") or {}
    else:
        if not model.get("path"):
            return None
        path = Path(model["path"]) / "config.json"
        config = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
    if not isinstance(config, dict):
        raise ValueError("Registered model configuration is invalid")
    text = config.get("text_config")
    size = text.get("vocab_size", config.get("vocab_size")) if isinstance(text, dict) else config.get("vocab_size")
    if size is not None and (type(size) is not int or size < 1):
        raise ValueError("Registered model vocabulary size is invalid")
    return size


def input_tokens(length, workload, sample, upper=None):
    mode = workload.get("cache_mode", "legacy_repeated")
    if mode == "legacy_repeated":
        return [min(1024, upper - 1) if upper is not None else 1024] * length
    upper = min(1024, upper) if upper is not None else 1024
    key = f"{workload.get('seed', 17)}:{length}:{sample if mode == 'cold' else 'shared-prefix'}"
    generator = random.Random(int(hashlib.sha256(key.encode()).hexdigest(), 16))
    if upper < 32:
        raise ValueError("Model vocabulary too small for the frozen performance protocol")
    return [generator.randrange(16, upper) for _ in range(length)]


def payload(base, length, workload, sample, upper=None):
    return {**base, "prompt" if "prompt" in base else "input_ids": input_tokens(length, workload, sample, upper)}


def identity(workload):
    return digest({"protocol": "pilot-input-policy-v2", "workload": workload})


def token_count_mismatches(rows):
    mismatches = Counter(
        tuple(row[key] if type(row.get(key)) is int else None for key in ("input_tokens", "output_tokens"))
        for row in rows if row.get("token_count_mismatch")
    )
    return [{"input_tokens": actual_input, "output_tokens": actual_output, "requests": count}
            for (actual_input, actual_output), count in mismatches.items()]
