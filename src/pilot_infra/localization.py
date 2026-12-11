"""Localize maintained product catalogues, never live user configuration."""

import json
from functools import lru_cache
from importlib.metadata import distribution
from pathlib import Path, PurePosixPath

_VALIDATION_REASONS = {
    "missing": "请填写必填字段",
    "extra_forbidden": "请求包含未声明的字段",
    "literal_error": "请选择此字段支持的选项",
    "json_invalid": "请输入有效的 JSON",
}
_VALIDATION_BOUNDS = {
    "greater_than": ("数值超出允许范围", "gt", ">"),
    "greater_than_equal": ("数值超出允许范围", "ge", "≥"),
    "less_than": ("数值超出允许范围", "lt", "<"),
    "less_than_equal": ("数值超出允许范围", "le", "≤"),
    "string_too_short": ("长度超出允许范围", "min_length", "≥"),
    "string_too_long": ("长度超出允许范围", "max_length", "≤"),
    "too_short": ("长度超出允许范围", "min_length", "≥"),
    "too_long": ("长度超出允许范围", "max_length", "≤"),
}


@lru_cache(maxsize=1)
def english_catalog():
    package = Path(__file__).resolve().parent
    path = package.parent.parent / "harness/runtime/plugins/brand/en.json"
    if package.parent.name != "src" or not path.is_file():
        dist = distribution("repopilot-agent")
        shared = PurePosixPath("share/repopilot-agent/brand/en.json")
        # --target installs place data beside site-packages content. Standard
        # wheel installs record the data directory relative to site-packages.
        path = dist.locate_file(shared.as_posix())
        if not path.is_file():
            record = next((p for p in dist.files or () if p.parts[-len(shared.parts):] == shared.parts), None)
            if record is not None:
                path = record.locate()
    return json.loads(path.read_text(encoding="utf-8"))


def english_product_copy(value):
    """Project-owned catalogue values only; callers must exclude user data."""
    if isinstance(value, str):
        return english_catalog().get(value, value)
    if isinstance(value, list):
        return [english_product_copy(item) for item in value]
    if isinstance(value, dict):
        return {key: english_product_copy(item) for key, item in value.items()}
    return value


def public_error(error, *, locale="zh", limit=1):
    from pydantic import BaseModel, ValidationError

    if not isinstance(error, ValidationError):
        return str(error)
    models = [BaseModel]
    fields = {}
    while models:
        model = models.pop()
        if model.__name__ == error.title:
            fields = model.model_fields
            break
        models.extend(model.__subclasses__())
    catalog = english_catalog()
    messages = []
    for item in error.errors(include_input=False, include_url=False)[:limit]:
        kind = item["type"]
        reason = _VALIDATION_REASONS.get(kind, "请检查字段类型、格式和取值")
        suffix = ""
        if kind in _VALIDATION_BOUNDS:
            reason, key, operator = _VALIDATION_BOUNDS[kind]
            bound = item.get("ctx", {}).get(key)
            if type(bound) in (int, float):
                suffix = f" ({operator} {bound})"
        elif kind == "value_error":
            detail = item["msg"].removeprefix("Value error, ")
            if detail in catalog:
                reason = detail
            else:
                reason = next((key for key, value in catalog.items() if value == detail), reason)
        location = item["loc"]
        prefix = f"{location[0]}: " if location and location[0] in fields else ""
        messages.append(prefix + (catalog.get(reason, reason) if locale == "en" else reason) + suffix)
    return "\n".join(messages)
