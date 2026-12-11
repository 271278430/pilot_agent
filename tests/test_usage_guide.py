"""Guide availability is a read projection, not execution or a grant."""

import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tomllib
from pathlib import Path
from types import SimpleNamespace
from typing import get_args

import pytest

from pilot_infra.contracts import InfraPlan
from pilot_infra.service import InfraService
from pilot_infra.usage_guide import catalog, current_guide, markdown


def stub(root, recipes=()):
    assets = {"ready": True,
              "machines": [{"id": "machine", "allowed_gpu_ids": [7], "executor_available": True, "password": "secret-sentinel"}],
              "models": [{"id": "model", "path": "/private/model", "api_key": "secret-sentinel"}],
              "images": [{"id": "runtime", "path": "/private/python"}],
              "engine_source_profiles": list(recipes)}
    return SimpleNamespace(root=root, assets=SimpleNamespace(read=lambda: assets))


def availability(guide, identity):
    return next(i["availability"]["state"] for i in guide["features"] if i["id"] == identity)


def test_checkout_guide_uses_the_web_english_catalog(tmp_path, monkeypatch):
    from pilot_infra import architecture
    from pilot_infra.localization import english_catalog, english_product_copy

    root = Path(__file__).resolve().parents[1]
    monkeypatch.chdir(tmp_path)
    web = json.loads((root / "harness/runtime/plugins/brand/en.json").read_text(encoding="utf-8"))
    assert english_catalog() == web
    for source in (catalog(), architecture.catalog()):
        translated = json.dumps(english_product_copy(source), ensure_ascii=False)
        assert not re.search(r"[\u3400-\u9fff]", translated)
    assert current_guide(stub(tmp_path), locale="en")["title"] == web[catalog()["title"]]


@pytest.mark.parametrize("target_install", [False, True], ids=["venv-record", "pip-target"])
def test_installed_english_catalog_uses_the_declared_wheel_data_file(tmp_path, target_install):
    root = Path(__file__).resolve().parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    source = "harness/runtime/plugins/brand/en.json"
    (destination,) = [k for k, paths in project["tool"]["setuptools"]["data-files"].items() if source in paths]
    site = tmp_path / "env/lib/site-packages"
    package = site / "pilot_infra"
    package.mkdir(parents=True)
    for name in ("__init__.py", "localization.py"):
        shutil.copyfile(root / "src/pilot_infra" / name, package / name)
    installed = (site if target_install else tmp_path / "env") / destination / "en.json"
    installed.parent.mkdir(parents=True)
    shutil.copyfile(root / source, installed)
    metadata = site / "repopilot_agent-0.11.0.dist-info"
    metadata.mkdir()
    (metadata / "METADATA").write_text("Name: repopilot-agent\nVersion: 0.11.0\n", encoding="utf-8")
    if not target_install:
        relative = Path(os.path.relpath(installed, site)).as_posix()
        (metadata / "RECORD").write_text(relative + ",,\n", encoding="utf-8")
    code = ("import sys; sys.path.insert(0, sys.argv[1]); "
            "from pilot_infra.localization import english_catalog; "
            "assert english_catalog()[sys.argv[2]] == sys.argv[3]")
    subprocess.run([sys.executable, "-I", "-B", "-c", code, str(site), "使用 Pilot", "Using Pilot"],
                   cwd=tmp_path, check=True)


def test_guide_tracks_recipe_and_executor_registration_without_execution(tmp_path):
    infra = stub(tmp_path)
    assert availability(current_guide(infra), "engine-source") == "unconfigured"
    infra = stub(tmp_path, [{"id": "sglang", "image_id": "runtime"}])
    guide = current_guide(infra)
    assert availability(guide, "engine-source") == "registered"
    assert availability(guide, "workbench") == "unconfigured"
    local = tmp_path / ".local"
    local.mkdir()
    path = local / "workbench-profiles.json"
    path.write_text(json.dumps({"profiles": [{"id": "cpu", "password": "secret-sentinel"}]}))
    assert availability(current_guide(infra), "workbench") == "registered"
    path.write_text('{"profiles":[]}')
    assert availability(current_guide(infra), "workbench") == "unconfigured"
    exported = json.dumps(current_guide(infra))
    assert "secret-sentinel" not in exported and "/private/" not in exported
    assert guide["configuration"]["execution_quotas"][0]["gpu_ids"] == [7]
    assert not (tmp_path / "runs").exists()


def test_image_guide_uses_only_applied_enabled_models_without_credentials(tmp_path):
    from pilot_core.config import host_settings
    from tests.test_host_settings_contract import settings

    local = tmp_path / ".local"
    local.mkdir()
    path = local / "host-settings.json"
    path.write_text(json.dumps(settings(tmp_path)))
    value = host_settings(tmp_path)
    vision = {**value["desired"]["model"], "config_id": "a" * 32, "display_name": "图片诊断", "vision": True}
    value["desired"]["models"].append(vision)
    path.write_text(json.dumps(value))
    assert availability(current_guide(stub(tmp_path)), "image_inputs") == "unconfigured"
    value["applied"]["models"].append(vision)
    path.write_text(json.dumps(value))
    guide = current_guide(stub(tmp_path))
    assert availability(guide, "image_inputs") == "registered"
    assert "credential_ref" not in json.dumps(guide) and "credential_file" not in json.dumps(guide)
    value["applied"]["models"][-1]["enabled"] = False
    path.write_text(json.dumps(value))
    assert availability(current_guide(stub(tmp_path)), "image_inputs") == "unconfigured"


def test_guide_is_owner_read_without_session_tasks_probe_or_execution(tmp_path, monkeypatch):
    infra = InfraService(tmp_path, spawn_jobs=False)
    monkeypatch.setattr(infra, "task", lambda _: pytest.fail("Guide must not resolve a Session"))
    monkeypatch.setattr(infra, "submit", lambda *args: pytest.fail("Guide must not submit Jobs"))
    before = infra.store.list()
    value = infra.dispatch("infra-guide", "deleted-session", "owner", {})
    assert value["features"] and infra.store.list() == before
    assert availability(value, "deploy") == "unconfigured"
    with pytest.raises(ValueError, match="Owner"):
        infra.dispatch("infra-guide", "", "repo-expert", {})


def test_bad_configuration_is_unknown_instead_of_claimed_enabled(tmp_path):
    infra = stub(tmp_path)
    infra.assets.read = lambda: (_ for _ in ()).throw(ValueError("secret-sentinel"))
    (tmp_path / ".local").mkdir()
    (tmp_path / ".local/workbench-profiles.json").write_text("not JSON")
    value = current_guide(infra)
    assert availability(value, "engine-source") == "unconfigured"
    assert availability(value, "workbench") == "unconfigured"
    assert len(value["configuration"]["warnings"]) == 2
    assert "secret-sentinel" not in json.dumps(value)


def test_settings_pages_remain_available_with_damaged_stores_from_the_web_bridge(tmp_path):
    from pilot_host.bridge import HostDomain

    host = HostDomain(tmp_path)
    task_db = tmp_path / "runs/pilot-infra/infra.sqlite3"
    fleet_db = tmp_path / ".local/resources/registry.sqlite3"
    for database in (task_db, fleet_db):
        database.parent.mkdir(parents=True, exist_ok=True)
        database.write_bytes(b"invalid sqlite fixture")
    for endpoint, locale in (("infra-guide", "zh"), ("infra-guide", "en"), ("infra-architecture", "en")):
        page = host.call(endpoint, role="owner", arguments={"locale": locale})
        if endpoint == "infra-guide":
            assert page["quick_start"] and availability(page, "workbench") == "unconfigured"
        else:
            assert page["views"] and page["views"][0]["svg"].startswith("<svg")
        config = page["configuration"]
        assert (config["cpu_executors"], config["node_executors"]) == (0, 0)
        assert len(config["warnings"]) == 3
        assert all(warning.isascii() == (locale == "en") for warning in config["warnings"])
        assert str(tmp_path) not in json.dumps(config, ensure_ascii=False)
        with pytest.raises(ValueError, match="Owner"):
            host.call(endpoint, role="infra-expert")
    assert all(db.read_bytes() == b"invalid sqlite fixture" for db in (task_db, fleet_db))


def test_guide_keeps_independently_readable_recipe_sources_and_handles_locked_database(tmp_path):
    from contextlib import closing

    from pilot_host.bridge import HostDomain

    root = tmp_path / "workspace # with spaces"
    host = HostDomain(root)
    db_path = root / "runs/pilot-infra/infra.sqlite3"
    path = root / ".local/workbench-profiles.json"
    def request():
        return host.call("infra-guide", role="owner", arguments={"locale": "en"})["configuration"]

    assert request()["warnings"] == [] and not db_path.exists()
    assert not (root / ".local/resources/registry.sqlite3").exists()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('{"profiles":[null]}', encoding="utf-8")
    db_path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(db_path)) as db:
        db.execute("CREATE TABLE software_recipes(data TEXT)")
        db.execute("INSERT INTO software_recipes VALUES (?)", ('{"id":"database-recipe"}',))
        db.commit()
        config = request()
        assert config["cpu_executors"] == 1 and len(config["warnings"]) == 1
        path.write_text('{"profiles":[{"id":"database-recipe"},{"id":"file-recipe"}]}', encoding="utf-8")
        config = request()
        assert config["cpu_executors"] == 2 and config["warnings"] == []
        db.execute("BEGIN EXCLUSIVE")
        config = request()
        assert config["cpu_executors"] == 2 and len(config["warnings"]) == 1
        db.rollback()
        assert request()["warnings"] == []


def test_catalogue_covers_actual_business_kinds_and_generated_guide():
    value = catalog()
    assert {i["business_kind"] for i in value["features"] if "business_kind" in i} == set(get_args(InfraPlan.model_fields["kind"].annotation))
    assert len({i["id"] for i in value["features"]}) == len(value["features"])
    for item in value["features"]:
        assert set(item["workflow"]) == {"scenario", "actors", "resources", "decisions", "outputs", "failure"}
        assert all(item["workflow"].values())
    steps = value["environment_setup"]["steps"]
    stages = ("接入", "整机预检", "宿主准备", "执行器", "选栈", "镜像", "模型", "源码与依赖",
              "assets fetch-wheel", "assets inspect-wheel", "verify-transfer-fixture",
              "登记与计划", "审批与部署", "验收", "退出")
    positions = [next(index for index, step in enumerate(steps) if marker in step) if marker.isascii()
                 else next(index for index, step in enumerate(steps) if step.startswith(marker + "："))
                 for marker in stages]
    assert positions == sorted(set(positions))
    assert "历史记录 → 历史评测" in next(i["entry"] for i in value["features"] if i["id"] == "domain-evaluation")
    guide = Path(__file__).resolve().parents[1] / "docs/CURRENT_GUIDE.md"
    assert guide.read_text(encoding="utf-8") == markdown()
