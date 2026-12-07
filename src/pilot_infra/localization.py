"""Localize maintained product catalogues, never live user configuration."""

import json
from functools import lru_cache
from importlib.metadata import distribution
from pathlib import Path, PurePosixPath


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
