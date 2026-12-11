"""Product translations cover maintained catalogues without translating user data."""

import json
import re
from pathlib import Path
from xml.etree import ElementTree

from pilot_infra.localization import english_catalog
from pilot_infra.service import InfraService


def test_english_catalogue_covers_guide_and_architecture_source():
    root = Path(__file__).resolve().parents[1]
    translations = english_catalog()
    missing = set()

    def visit(value):
        if isinstance(value, str) and re.search(r"[\u3400-\u9fff]", value) and value not in translations:
            missing.add(value)
        elif isinstance(value, list):
            for item in value:
                visit(item)
        elif isinstance(value, dict):
            for item in value.values():
                visit(item)

    for name in ("usage_guide", "architecture"):
        visit(json.loads((root / "src/pilot_infra" / f"{name}.json").read_text(encoding="utf-8")))
    for client in (root / "harness/runtime/plugins").glob("*/client.js"):
        for literal in re.finditer(r"""\bT\(\s*(['"])([^'"\\\n]*)\1\s*\)""", client.read_text(encoding="utf-8")):
            visit(literal.group(2))
    assert not missing, f"Add English translations for {len(missing)} new product strings"


def test_english_guide_and_svg_leave_registered_names_unchanged(tmp_path, monkeypatch):
    infra = InfraService(tmp_path, spawn_jobs=False)
    monkeypatch.setattr(infra.assets, "read", lambda: {"ready": True,
        "machines": [{"id": "machine", "label": "模型设置", "allowed_gpu_ids": [1]}],
        "models": [{"id": "model", "label": "工作区"}], "images": [], "engine_source_profiles": []})
    guide = infra.dispatch("infra-guide", "", "owner", {"locale": "en"})
    assert guide["title"] == "Using Pilot"
    assert guide["configuration"]["models"] == ["工作区"]
    assert guide["configuration"]["execution_quotas"][0]["server"] == "模型设置"
    assert not re.search(r"[\u3400-\u9fff]", guide["features"][0]["summary"])
    drawing = infra.dispatch("infra-architecture", "", "owner", {"locale": "en"})
    root = ElementTree.fromstring(drawing["views"][0]["svg"])
    assert root.get("data-architecture-view") == "system"
    assert not re.search(r"[\u3400-\u9fff]", root.find("{http://www.w3.org/2000/svg}title").text)
