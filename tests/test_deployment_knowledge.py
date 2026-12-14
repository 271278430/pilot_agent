import json
import sqlite3

import pytest

from pilot_infra.deployment_knowledge import lookup
from pilot_infra.store import digest

MODEL = "d" * 64
IMAGE = "sha256:" + "a" * 64
NODE = "c" * 64


@pytest.fixture
def db():
    connection = sqlite3.connect(":memory:")
    connection.executescript("""
        CREATE TABLE fleet_assets(id TEXT PRIMARY KEY,revision INTEGER,data TEXT);
        CREATE TABLE fleet_operations(id TEXT PRIMARY KEY,request_id TEXT UNIQUE,asset_id TEXT,data TEXT);
    """)
    try:
        yield connection
    finally:
        connection.close()


def node(platform="musa", server_id="node-a"):
    return {
        "id": server_id, "revision": 1, "observed_platform": platform,
        "last_node_check": {"ready": True, "server_revision": 1, "node_identity": NODE, "platform": "Linux"},
    }


def settle(db, ordinal=1, ok=False, *, model=MODEL, server="node-a", asset="engine-a", platform="musa", detail=None, packages=None,
           runtime=None, toolkits=None):
    op = f"{ordinal:032x}"
    key = "sglang_model_class_import"
    environment = {
        "modules": {"sglang": True}, "packages": {"sglang": "0.5.17"}, "probe_profile": "sglang_pd",
        "probe_model": {"manifest_digest": model, "architectures": ["FixtureForGeneration"]},
        "python_path": "/private/engine", "cli_checks": {key: ok},
        "cli_diagnostics": {key: detail if detail is not None else {
            "status": "ok" if ok else "failed", "exit_code": 0 if ok else 1,
            "missing_modules": [] if ok else ["einops"],
        }},
    }
    if packages is not None:
        environment["runtime_packages_sha256"] = packages
    if toolkits is not None:
        environment["toolkits"] = toolkits
    if runtime is not None:
        environment["cli_checks"]["sglang_runtime_import"], environment["cli_diagnostics"]["sglang_runtime_import"] = runtime
    result = {"digest": IMAGE, "environment": environment}
    operation = {"id": op, "asset_id": asset, "revision": 1, "server_id": server, "status": "completed",
                 "executor_snapshot": {"platform": platform, "node_identity": NODE, "server_revision": 1},
                 "node": {"result": result}}
    db.execute("""
        INSERT INTO fleet_operations VALUES(?,?,?,?)
        ON CONFLICT(id) DO UPDATE SET data=excluded.data
        """, (op, op, asset, json.dumps(operation)))
    db.execute("INSERT OR REPLACE INTO fleet_assets VALUES(?,?,?)", (asset, 1, json.dumps(
        {"kind": "image", "server_id": server, "status": "ready", "prepared": result})))
    return {"id": asset, "server_id": server, "digest": IMAGE, "engine": "sglang", "platform": platform,
            "environment": environment, "fleet_asset_revision": 1}


def find(db, image, server=None):
    return lookup(db, model_digest=MODEL, images=[image] if image else [], servers=[server or node()])


@pytest.mark.parametrize("version,guide", [("4.3.4", "4.3.x"), ("5.2.0", "5.2.0"), ("5.2.1", None), ("4.30.1", None)])
def test_vendor_guides_bind_the_toolkit_to_each_current_image_independently(db, version, guide):
    a = settle(db, toolkits={"musa_toolkit_package": version, "cuda_version_json": "12.4.1"})
    b = settle(db, ordinal=2, server="node-b", asset="engine-b", platform="cuda", toolkits={"cuda_version_json": "12.4.1"})
    servers = [{**node(), "observed_drivers": ["2.8.0"]}, {**node("cuda", "node-b"), "observed_drivers": ["550.90.07"]}]
    def scopes():
        return lookup(db, model_digest=None, images=[a,b], servers=servers)["version_scopes"]
    first, second = scopes()
    assert first["toolkit_version"] == version and first["toolkit_source"] == "musa_toolkit_package"
    assert first.get("guide_version") == guide and first["drivers"] == ["2.8.0"] and first["engine_version"] == "0.5.17"
    assert second["guide_url"] == "https://docs.nvidia.com/cuda/archive/12.4.1/" and second["drivers"] == ["550.90.07"]
    servers[0]["last_node_check"]["node_identity"] = "e" * 64
    first, retained = scopes()
    assert "guide_url" not in first and "toolkit_version" not in first and retained == second


def test_drivers_engines_and_other_vendor_evidence_cannot_supply_a_missing_toolkit_version(db):
    image = settle(db, toolkits={"cuda_version_json": "12.4.1"})
    image["environment"]["packages"]["sglang"] = "5.2.0"
    result = find(db, image, {**node(), "observed_drivers": ["5.2.0"]})
    scope, = result["version_scopes"]
    assert "guide_url" not in scope and "toolkit_version" not in scope and "engine_version" not in scope
    assert result["experience"][0]["reason"] == "environment_changed"
    assert result["method"] == "controlled_baseline" and len(result["references"]) == 1


def test_gpu_import_experience_needs_the_original_driver_while_image_docs_follow_the_image(db):
    image = settle(db, ok=True, toolkits={"musa_toolkit_package":"4.3.2"})
    image["environment"]["probe_accelerator"] = "musa"
    db.execute("UPDATE fleet_operations SET data=json_set(data,'$.probe_gpu_id',0,'$.probe_driver','2.7.1',"
               "'$.node.result.probe_gpu_id',0,'$.node.result.environment.probe_accelerator','musa','$.executor_snapshot.machine_identity',?)", ("b"*64,))
    db.execute("UPDATE fleet_assets SET data=json_set(data,'$.prepared.probe_gpu_id',0,'$.prepared.environment.probe_accelerator','musa')")
    for drivers, status in [({0:"2.7.1"}, "observed_success"), ({0:"2.8.0"}, "needs_revalidation"), ({}, "needs_revalidation")]:
        result = find(db, image, {**node(), "gpu_drivers": drivers, "observed_machine":"b"*64})
        assert result["experience"][0]["status"] == status and result["version_scopes"][0]["guide_version"] == "4.3.x"


def test_image_toolkit_receipts_use_the_installed_products_only(tmp_path, monkeypatch):
    import subprocess
    import sys
    from types import SimpleNamespace

    from pilot_infra.fleet_worker import TOOLKIT_PROBE

    funcs = {}
    exec(TOOLKIT_PROBE, funcs)
    manifest = tmp_path / "version.json"
    manifest.write_text(json.dumps({"cuda": {"name": "CUDA SDK", "version": "12.4.1"}, "cuda_nvcc": {"version": "12.4.131"}}))
    proc = SimpleNamespace(returncode=0, stdout=b"installed 4.3.3-1")
    def query(cmd, **kwargs):
        assert cmd[-1] == "musa-toolkit" and kwargs["timeout"] == 2
        return proc
    monkeypatch.setattr(subprocess,"run",query)
    assert funcs["image_toolkits"](manifest, sys.executable) == {"cuda_version_json":"12.4.1", "musa_toolkit_package":"4.3.3"}
    manifest.write_text('{"cuda_nvcc":{"version":"12.4.1"}}')
    for bad in (b"config-files 5.2.0", b"installed 5.2.0~rc1", b"installed private-value"):
        proc.stdout = bad
        assert funcs["image_toolkits"](manifest, sys.executable) == {}


def test_completed_probe_records_are_read_only_bounded_and_cite_the_original_without_secrets(db):
    image = settle(db)
    settle(db)
    db.execute("PRAGMA query_only=ON")
    result = find(db, image)
    assert result["method"] == "controlled_baseline"
    assert result["platforms"] == ["musa"]
    assert result["references"][0]["guidance"] == "musa_stack_and_device_mapping"
    assert result["next_step"] == "check_model_dependency" and result["experience_count"] == 1
    fact, = result["experience"]
    assert fact["status"] == "observed_failure" and fact["missing_modules"] == ["einops"]
    assert fact["operation_id"] == f"{1:032x}"
    assert fact["evidence_sha256"] == digest({"digest": IMAGE, "environment": image["environment"]})
    assert "/private/" not in json.dumps(result) and "throughput" not in json.dumps(result)
    assert find(db, image) == result


@pytest.mark.pilot_scenario("resource_selection", workflow="knowledge_revalidation")
def test_latest_counterexample_replaces_the_current_fact_and_preserves_the_previous_receipt(db):
    settle(db)
    passed = settle(db, ordinal=2, ok=True)
    result = find(db, passed)
    assert result["next_step"] == "repeat_runtime_probe" and result["experience_count"] == 1
    assert "runtime_import" not in result["experience"][0]
    assert result["experience"][0]["status"] == "observed_success" and "einops" not in json.dumps(result)
    assert db.execute("SELECT count(*) FROM fleet_operations").fetchone()[0] == 2
    later = settle(db, ordinal=3, detail={"status": "timeout", "exit_code": None, "missing_modules": []})
    result = find(db, later)
    assert result["next_step"] == "repeat_import_probe" and result["experience"][0]["reason"] == "probe_inconclusive"
    assert db.execute("SELECT count(*) FROM fleet_operations").fetchone()[0] == 3


@pytest.mark.parametrize(("kind", "name"), [
    ("missing_modules", "torch_musa.core"), ("missing_distributions", "example-pkg"),
    ("missing_libraries", "libexample_c++.so.12.1"), ("incompatible_imports", "sgl_kernel.gelu_and_mul"),
])
def test_native_import_failure_preserves_its_kind_and_hides_raw_frame(db, kind, name):
    detail = {"status": "failed", "exit_code": 1, "exception": "ImportError", "missing_flags": [], "missing_modules": [],
              "missing_libraries": [], "missing_distributions": [], "incompatible_imports": [],
              "last_frame": {"file": "example_private/probe.py", "line": 23, "function": "<module>"}}
    detail[kind] = [name, name]
    fact, = find(db, settle(db, detail=detail))["experience"]
    assert fact["status"] == "observed_failure" and fact["next_step"] == "check_model_dependency"
    assert fact[kind] == [name] and "example_private" not in json.dumps(fact)
    assert not ({"missing_modules", "incompatible_imports", "missing_libraries", "missing_distributions"} - {kind}) & fact.keys()
    later = find(db, settle(db, ordinal=2, detail={"status": "ok", "exit_code": 0, "missing_modules": []}, ok=True))
    assert later["experience"][0]["status"] == "observed_success" and name not in json.dumps(later)


def test_distinct_dependency_kinds_remain_scoped_to_current_assets(db):
    detail = {"status": "failed", "exit_code": 1, "missing_libraries": ["libmusa.so"],
              "incompatible_imports": ["sample.ops.kernel"]}
    image = settle(db, detail=detail)
    current, = find(db, image)["experience"]
    assert (current["missing_libraries"], current["incompatible_imports"]) == (["libmusa.so"], ["sample.ops.kernel"])
    prior, = find(db, None)["experience"]
    assert prior["reason"] == "asset_unverified" and "libmusa.so" not in json.dumps(prior) and "sample.ops.kernel" not in json.dumps(prior)


@pytest.mark.parametrize("case", ["success", "failure", "stale", "foreign_overlay", "forged_extension", "extra_key"])
def test_verified_kernel_origins_reach_the_operation_view_and_matching_experience(db, case):
    from pilot_infra.asset_service import AssetService

    success = case == "success"
    probe = {"schema": 1, "package": {"source": "pilot_packages", "sha256": "4" * 64}, "gelu_and_mul": success,
             "native_modules": [{"name": "sgl_kernel._C", "source": "image", "sha256": "5" * 64}]}
    if case == "forged_extension":
        probe["native_modules"][0]["name"] = "/private/extension.so"
    if case == "extra_key":
        probe["package"]["path"] = "/private/kernel"
    detail = {"status": "ok" if success else "failed", "exit_code": 0 if success else 1, "missing_modules": [],
              "loaded_kernel": probe, "incompatible_imports": [] if success else ["sgl_kernel.gelu_and_mul"]}
    image = settle(db, ok=success, detail=detail, packages=None if case == "foreign_overlay" else "3" * 64)
    raw = json.loads(db.execute("SELECT data FROM fleet_operations").fetchone()[0])["node"]["result"]
    public = AssetService.agent_prepared(raw)["environment"]["diagnostics"]["sglang_model_class_import"]
    projected, = find(db, None if case == "stale" else image)["experience"]
    if case in ("success", "failure"):
        assert projected["status"] == ("observed_success" if success else "observed_failure")
        assert projected["loaded_kernel"] == public["loaded_kernel"] == probe
    else:
        assert projected["status"] == "needs_revalidation" and "loaded_kernel" not in projected
        assert ("loaded_kernel" in public) == (case == "stale")


@pytest.mark.parametrize("changed", [
    {"missing_modules": ["safe", "/private/path"]}, {"missing_distributions": ["demo", "demo @ https://private/"]},
    {"missing_libraries": ["libsample.so", "../private.so"]}, {"missing_libraries": ["not_a_library"]},
    {"incompatible_imports": ["sample.fn", "missing_symbol_without_module"]},
    {"missing_modules": ["safe"] * 4}, {"incompatible_imports": "not_a_list"},
    {"missing_flags": ["--private"]}, {"raw_stderr": "/private/path"},
    {"last_frame": {"file": "/private/path.py", "line": 2, "function": "run"}},
    {"exception": "failure at /private/path"}, {"exit_code": -9}, {"exit_code": True},
])
def test_valid_dependency_does_not_promote_a_malformed_or_interrupted_probe(db, changed):
    detail = {"status": "failed", "exit_code": 1, "incompatible_imports": ["sgl_kernel.gelu_and_mul"], **changed}
    entry, = find(db, settle(db, detail=detail))["experience"]
    assert entry["reason"] == "probe_inconclusive" and entry["next_step"] == "repeat_import_probe"
    assert not ({"missing_modules", "incompatible_imports", "missing_libraries", "missing_distributions"} & entry.keys())
    assert "/private/" not in json.dumps(entry)


@pytest.mark.parametrize(("changed", "expected"), [
    ("image", "image_changed"), ("environment", "environment_changed"), ("physical", "node_changed"),
    ("asset", "asset_unverified"), ("busy", "asset_unverified"), ("version", "environment_changed"),
    ("observed_after_lookup", "environment_changed"), ("legacy_environment", "environment_changed"),
    ("new_registration", "node_changed"),
])
def test_scope_changes_require_new_evidence(db, changed, expected):
    image = settle(db)
    server = node()
    if changed == "image":
        image["digest"] = "sha256:" + "b" * 64
    elif changed == "environment":
        image["environment"]["packages"]["sglang"] = "0.6"
    elif changed == "physical":
        server["last_node_check"]["node_identity"] = "f" * 64
    elif changed == "new_registration":
        server["revision"] = server["last_node_check"]["server_revision"] = 2
    elif changed == "version":
        image["fleet_asset_revision"] = 2
    elif changed == "asset":
        image = None
    elif changed == "busy":
        db.execute("UPDATE fleet_assets SET data=json_set(data,'$.operation_id','other-operation')")
    elif changed == "legacy_environment":
        db.execute("UPDATE fleet_assets SET data=json_set(data,'$.prepared.environment','unknown')")
    else:
        db.execute("UPDATE fleet_assets SET data=json_set(data,'$.prepared.environment.packages.sglang','changed')")
    entry, = find(db, image, server)["experience"]
    assert (entry["status"], entry["reason"]) == ("needs_revalidation", expected)
    assert entry["next_step"] == "repeat_import_probe" and "missing_modules" not in entry


@pytest.mark.parametrize(("flag", "detail"), [
    (True, {"status": "failed", "exit_code": 1, "missing_modules": ["einops"]}),
    (False, {"status": "failed", "missing_modules": ["einops"]}),
    (True, {"status": "ok", "exit_code": True, "missing_modules": []}),
    (True, {"status": "ok", "exit_code": 0, "missing_modules": [], "incompatible_imports": ["pkg.symbol"]}),
    (False, {"status": "failed", "exit_code": 1, "missing_modules": ["/private/path"]}),
    (False, {"status": "failed", "exit_code": 1, "missing_modules": []}),
])
def test_ambiguous_import_receipts_do_not_become_dependency_or_performance_advice(db, flag, detail):
    item = find(db, settle(db, ok=flag, detail=detail))["experience"][0]
    assert item["reason"] == "probe_inconclusive" and "/private/" not in json.dumps(item)


def test_changed_vendor_removed_registration_and_unrelated_models_never_leak_history(db):
    image = settle(db)
    gpu_changed = node("cuda")
    assert find(db, image, gpu_changed)["experience"] == []
    assert find(db, image, gpu_changed)["platforms"] == ["cuda"]
    assert find(db, image, node(server_id="other"))["experience"] == []
    settle(db, ordinal=2, model="f" * 64)
    entry, = find(db, image)["experience"]
    assert entry["reason"] == "environment_changed"
    db.execute("DELETE FROM fleet_assets")
    assert find(db, None)["experience"] == []


def test_each_node_keeps_its_own_findings_and_next_experiment(db):
    musa, cuda = node(), node("cuda", "node-b")
    a = settle(db)
    b = settle(db, ordinal=2, ok=True, platform="cuda", server="node-b", asset="engine-b",
               runtime=(True, {"status": "ok", "exit_code": 0, "missing_modules": []}))
    result = lookup(db, model_digest=MODEL, servers=[musa, cuda], images=[a, b])
    assert result["platforms"] == ["cuda", "musa"] and result["next_step"] == "verify_environment"
    assert {item["server_id"]: item["next_step"] for item in result["experience"]} == {
        "node-a": "check_model_dependency", "node-b": "measure_baseline",
    }
    assert {r["guidance"] for r in result["references"]} == {"cuda_driver_and_topology", "musa_stack_and_device_mapping"}


@pytest.mark.parametrize(("field", "value"), [
    ("missing_modules", "jsonschema"), ("missing_distributions", "example-pkg"),
    ("missing_libraries", "libexample.so.1"), ("incompatible_imports", "example.lib"),
])
def test_runtime_and_model_class_results_share_one_receipt_and_expire_together(db, field, value):
    failure = (False, {"status": "failed", "exit_code": 1, field: [value]})
    image = settle(db, ok=True, runtime=failure)
    result = find(db, image)
    item, = result["experience"]
    assert result["experience_count"] == 1 and item["operation_id"] == f"{1:032x}"
    assert item["status"] == "observed_success" and field not in item
    assert item["runtime_import"] == {"status": "observed_failure", field: [value]}
    assert item["next_step"] == result["next_step"] == "check_runtime_dependency"
    stale, = find(db, None)["experience"]
    assert "runtime_import" not in stale and value not in json.dumps(stale)
    later, = find(db, settle(db, ordinal=2, ok=True))["experience"]
    assert later["next_step"] == "repeat_runtime_probe" and "runtime_import" not in later


@pytest.mark.parametrize(("runtime", "runtime_status"), [
    ((True, {"status": "ok", "exit_code": 0, "missing_modules": []}), "observed_success"),
    ((False, {"status": "timeout", "exit_code": None, "missing_modules": []}), "unknown"),
    ((False, {"status": "failed", "exit_code": 1, "missing_modules": ["jsonschema", "/private/module"]}), "unknown"),
    ((False, {"status": "failed", "exit_code": -9, "missing_modules": ["jsonschema"]}), "unknown"),
    ((False, {"status": "failed", "exit_code": 1, "loaded_kernel": {}, "missing_modules": ["jsonschema"]}), "unknown"),
    ((False, {"status": "ok", "exit_code": 0, "missing_modules": []}), "unknown"),
])
def test_combined_import_advice_requires_two_current_verified_successes(db, runtime, runtime_status):
    item, = find(db, settle(db, ok=True, runtime=runtime))["experience"]
    assert item["runtime_import"] == {"status": runtime_status}
    assert item["next_step"] == ("measure_baseline" if runtime_status == "observed_success" else "repeat_runtime_probe")
    assert "private" not in json.dumps(item) and "jsonschema" not in json.dumps(item)
    model_failed, = find(db, settle(db, ordinal=2, runtime=runtime))["experience"]
    assert model_failed["runtime_import"] == {"status": runtime_status}
    assert model_failed["next_step"] == "check_model_dependency" and model_failed["missing_modules"] == ["einops"]


def test_unknown_platform_and_old_registry_support_generic_fallback(db):
    db.execute("DROP TABLE fleet_operations")
    db.execute("PRAGMA query_only=ON")
    result = lookup(db, model_digest=MODEL, images=[], servers=[node("unknown")], platforms=["unknown"])
    assert result == {"method": "controlled_baseline", "platforms": [], "experience": [], "experience_count": 0,
                      "references": [], "next_step": "verify_environment"}
    assert lookup(None, model_digest=None, images=[], servers=[], platforms=["cuda"])["references"][0]["platform"] == "cuda"
