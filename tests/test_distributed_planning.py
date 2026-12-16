"""Two-node topology and authorization preflight must fail closed."""

import copy
import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from pilot_infra.distributed_contracts import DistributedPlan
from pilot_infra.distributed_recipes import render_commands, render_environment
from pilot_infra.distributed_service import DistributedService
from pilot_infra.resource_service import ResourceService
from pilot_infra.store import digest
from tests.test_pilot_infra import setup


def plan(mode="sglang_pd"):
    roles = ("prefill", "decode") if mode == "sglang_pd" else ("head", "worker")
    ports = (
        ({"api": 31001, "bootstrap": 31002, "router": 31003}, {"api": 31001})
        if mode == "sglang_pd" else
        ({"gcs": 31001, "api": 31002, "nccl": 31003, "dashboard": 31004, "ray_client": 31005,
          "node_manager": 31006, "object_manager": 31007, "agent_http": 31008, "agent_grpc": 31009,
          "runtime_env": 31010, "metrics": 31011, "worker_1": 31012, "worker_2": 31013,
          "worker_3": 31014, "worker_4": 31015},
         {"node_manager": 31006, "object_manager": 31007, "agent_http": 31008, "agent_grpc": 31009,
          "runtime_env": 31010, "metrics": 31011, "worker_1": 31012, "worker_2": 31013,
          "worker_3": 31014, "worker_4": 31015})
    )
    return {
        "request_id": "distributed-123", "title": "双节点推理", "mode": mode,
        "served_model_name": "fixture", "context_length": 512,
        "nodes": [{"server_id": f"node-{index}", "role": role,
                   "address": f"10.0.0.{index+1}", "gpu_ids": [index],
                   "model_asset": f"model-{index}", "image_asset": f"image-{index}",
                   "rdma_device": "mlx5_0" if mode == "sglang_pd" else None, "ports": ports[index]}
                  for index, role in enumerate(roles)],
    }


def tcp_plan(topology=None):
    value = plan() if topology is None else topology
    value["pd_transport"] = "ssh_tcp"
    for node in value["nodes"]:
        node["rdma_device"] = None
        node.pop("rdma_devices", None)
    return value


def test_preflight_and_agent_report_node_disk_and_lease_gaps_with_executor_disabled(tmp_path):
    from tests.test_resource_authority import fixture
    infra, resources, _ = fixture(tmp_path)
    server = resources.registry.catalog()[0]
    value = plan()
    value["nodes"][0].update(server_id=server["id"], limits={"disk_gib": 11, "duration_seconds": 4000})
    service = DistributedService(infra)
    task = service.create(value)
    agent = service.inspect_for_agent({"task_id": task["id"]})["nodes"][0]["authority"]
    checked = service.preflight(task["plan"])["nodes"][0]
    assert agent == checked["authority"]
    assert agent["insufficient_limits"]["max_disk_gib"]["required"] == 11
    assert agent["insufficient_limits"]["max_duration_seconds"]["required"] == 4000
    assert set(agent["missing_port_roles"]) == {"api", "router", "bootstrap"}
    assert checked["issues"]


def test_topology_rejects_duplicate_nodes_missing_ports_and_unsupported_addresses():
    value = plan()
    assert DistributedPlan.model_validate(value).nodes[0].role == "prefill"
    for mutate in (
        lambda v: v["nodes"][1].update(server_id=v["nodes"][0]["server_id"]),
        lambda v: v["nodes"][1].update(address=v["nodes"][0]["address"]),
        lambda v: v["nodes"][0].update(address="127.0.0.1"),
        lambda v: v["nodes"][0]["ports"].pop("bootstrap"),
        lambda v: v["nodes"][0]["ports"].update(router=31001),
        lambda v: v["nodes"][1].update(gpu_ids=[1, 1]),
    ):
        changed = copy.deepcopy(value)
        mutate(changed)
        with pytest.raises(ValidationError):
            DistributedPlan.model_validate(changed)


@pytest.mark.parametrize("mode,flag", [("sglang_ray", None), ("vllm_ray", None),
                                      ("sglang_pd", "pd_online_serving"), ("sglang_pd", "pd_decode_radix_cache")])
def test_unequal_widths_require_a_planning_only_pd_draft(mode, flag):
    topology = tcp_plan() if flag else plan(mode)
    topology["nodes"][1]["gpu_ids"] = [3, 1]
    if flag:
        topology[flag] = True
    with pytest.raises(ValidationError):
        DistributedPlan.model_validate(topology)


def test_decode_prefix_cache_is_frozen_only_in_the_reviewed_ssh_tcp_role():
    topology = {**plan(), "pd_transport": "ssh_tcp"}
    for node in topology["nodes"]:
        node["rdma_device"] = None
    assert DistributedPlan.model_validate(topology).model_dump() == DistributedPlan.model_validate(
        {**topology, "pd_decode_radix_cache": False}).model_dump()
    enabled = {**topology, "pd_decode_radix_cache": True}
    assert DistributedPlan.model_validate(enabled).model_dump()["pd_decode_radix_cache"] is True
    assert [k for k, args in render_commands(enabled).items() if "--disaggregation-decode-enable-radix-cache" in args] == ["decode"]
    for invalid in ({**plan(), "pd_decode_radix_cache": True}, {**plan("vllm_ray"), "pd_decode_radix_cache": True},
                    {**topology, "pd_decode_radix_cache": "true"}):
        with pytest.raises(ValidationError):
            DistributedPlan.model_validate(invalid)


def test_agent_distributed_readiness_never_uses_stale_or_unknown_gpu_occupancy(tmp_path):
    from tests.test_resource_authority import fixture

    infra, resources, observation = fixture(tmp_path)
    result = infra.call_tool("distributed_readiness", "agent-root", "infra-lead", {})
    node = result["nodes"][0]
    assert node["observation_status"] == "current"
    assert node["observed_free_gpu_ids"] == list(range(1, 8))
    assert node["approvable_gpu_ids"] == [7]
    assert result["ready_for_execution"] is False and result["execution_blockers"]
    assert not infra.store.list()
    observation["gpu_processes_known"] = False
    resources.observe({"server_id": "a100-server"})
    assert infra.call_tool("distributed_readiness", "agent-root", "infra-lead", {})["nodes"][0]["observed_free_gpu_ids"] is None
    resources.clock = lambda: time.time() + 601
    stale = infra.call_tool("distributed_readiness", "agent-root", "infra-lead", {})["nodes"][0]
    assert stale["observation_status"] == "stale" and stale["observed_free_gpu_ids"] is None
    selected = infra.call_tool("distributed_readiness", "agent-root", "infra-lead", {"server_ids": ["a100-server"]})
    assert [row["server_id"] for row in selected["nodes"]] == ["a100-server"]
    with pytest.raises(ValidationError):
        infra.call_tool("distributed_readiness", "agent-root", "infra-lead", {"server_ids": ["same", "same"]})
    with pytest.raises(ValueError, match="Server is not registered"):
        infra.call_tool("distributed_readiness", "agent-root", "infra-lead", {"server_ids": ["a100-server", "missing"]})


def test_registered_model_advice_reaches_agent_and_owner_cli_without_creating_work(tmp_path, capsys):
    from pilot_host.business_cli import main
    from pilot_infra.asset_service import AssetService
    from pilot_infra.presets import tools
    from pilot_infra.service import READ_ONLY
    from tests.test_fleet_assets import model_request
    from tests.test_resource_authority import fixture

    infra, _, _ = fixture(tmp_path)
    assets = AssetService(tmp_path)
    requested = model_request("a100-server")
    assets.save(requested)
    draft_count = DistributedService(infra).list()
    initial_asset = assets.asset(requested["asset_id"])
    query = {"model_asset": requested["asset_id"], "server_ids": ["a100-server"], "context_length": 2048,
             "concurrency": 2, "objective": "throughput", "pd_transport": "rdma", "ttft_slo_ms": 275.5}
    agent = infra.call_tool("distributed_readiness", "agent-session", "infra-lead", query)
    tool = next(tool for tool in tools("infra-lead") if tool["name"] == "infra_distributed_readiness")
    assert "distributed_readiness" in READ_ONLY and "deployment_advice" in tool["description"]
    assert set(query) <= set(tool["parameters"])
    assert not agent["ready_for_execution"] and agent["deployment_advice"]["blocking_checks"]
    assert agent["deployment_advice"]["experiment_protocol"]["ttft_slo_ms"] == 275.5
    knowledge = agent["deployment_advice"]["knowledge"]
    assert knowledge["method"] == "controlled_baseline" and knowledge["next_step"] == "verify_environment"
    assert knowledge["experience"] == knowledge["performance"] == []
    assert infra.dispatch("infra-distributed-readiness", "", "owner", query)["deployment_advice"] == agent["deployment_advice"]
    args = ["--root", str(tmp_path), "distributed"]
    main([*args, "recommend", "--model-asset", query["model_asset"], "--server-id", "a100-server",
          "--context-length", "2048", "--concurrency", "2", "--objective", "throughput", "--pd-transport", "rdma",
          "--ttft-slo-ms", "275.5"])
    assert json.loads(capsys.readouterr().out)["deployment_advice"] == agent["deployment_advice"]
    filters = tmp_path / "filters.json"
    filters.write_text(json.dumps(query), encoding="utf-8")
    main([*args, "readiness", "--file", str(filters)])
    assert json.loads(capsys.readouterr().out)["deployment_advice"] == agent["deployment_advice"]
    assert assets.asset(query["model_asset"]) == initial_asset and DistributedService(infra).list() == draft_count
    assert not infra.store.list()
    with pytest.raises(SystemExit):
        main([*args, "recommend", "--file", str(filters), "--objective", "throughput"])
    with pytest.raises(SystemExit):
        main([*args, "site-check", "--server-id", "a100-server", "--server-id", "another-node"])
    for invalid in ("0", "nan", "600001"):
        with pytest.raises(SystemExit):
            main([*args, "recommend", "--model-asset", query["model_asset"], "--ttft-slo-ms", invalid])


def test_agent_readiness_does_not_call_an_expired_or_mismatched_node_check_current(tmp_path):
    from tests.test_resource_authority import fixture

    infra, resources, _ = fixture(tmp_path)
    now = time.time()
    server = resources.registry.get("a100-server")
    server["last_node_check"] = {"ready": True, "server_revision": server["revision"],
                                 "node_identity": "node-a", "received_at": now,
                                 "paths": {"root": {"ready": True, "path": "/data/pilot-node", "device": 3},
                                           "asset_root": {"ready": True, "path": "/data/pilot-node/assets", "device": 3}}}
    service = DistributedService(infra, clock=lambda: now)
    service.registry = SimpleNamespace(catalog=lambda: [server])
    executor = {"server_id": server["id"], "node_identity": "node-a", "machine_identity": "f" * 64, "root": "/data/pilot-node",
                "asset_root": "/data/pilot-node/assets", "storage_devices": {"root": 3, "asset_root": 3}}
    service.assets = SimpleNamespace(node_readiness=lambda: [{"server_id": server["id"],
        "executor_registered": True, "node_check_current": True, "reasons": []}],
        rows=lambda _: [], executors=lambda: [executor])
    assert service.readiness({})["nodes"][0]["node_check_current"] is True
    executor["machine_identity"] = "e" * 64
    mismatch = service.readiness({})["nodes"][0]
    assert mismatch["observation_status"] == "identity_mismatch" and mismatch["observed_free_gpu_ids"] is None
    executor["machine_identity"] = "f" * 64
    server["last_node_check"]["received_at"] = now - 601
    stale = service.readiness({})["nodes"][0]
    assert not stale["node_check_current"] and any("过期" in item for item in stale["registered_blockers"])
    server["last_node_check"]["received_at"] = now
    executor["node_identity"] = "node-b"
    assert not service.readiness({})["nodes"][0]["node_check_current"]
    executor["node_identity"] = "node-a"
    server["last_node_check"]["paths"]["root"]["path"] = "/data/pilot-other"
    assert not service.readiness({})["nodes"][0]["node_check_current"]


def test_agent_readiness_reports_bounded_image_checks_without_raw_diagnostics(tmp_path):
    from tests.test_resource_authority import fixture

    infra, _, _ = fixture(tmp_path)
    service = DistributedService(infra)
    service.assets.rows = lambda _: [{"server_id": "a100-server", "kind": "image", "status": "ready",
        "asset_id": "image-a", "prepared": {"environment": {"modules": {"mooncake": True},
        "cli_checks": {"sglang_router_help": False}, "cli_diagnostics": {"sglang_router_help": {
            "missing_modules": ["setproctitle", "private:credential"], "raw": "private text"}}}}},
        {"server_id": "a100-server", "kind": "model", "status": "ready", "asset_id": "model-a",
         "prepared": {"manifest": {"config": {"model_type": "hybrid", "text_config": {
             "layer_types": ["linear_attention", "full_attention"]}},
             "files": [{"path": "model.safetensors", "bytes": 2000}]}}}]
    node = service.readiness({})["nodes"][0]
    result = node["ready_image_checks"]
    assert result == [{"asset_id": "image-a", "mooncake_module": True, "router_help": False,
                       "router_engine": None, "server_help": None, "mapping_source": None, "mapping_import": None,
                       "probe_profile": None, "router_missing_modules": ["setproctitle"]}]
    assert "private" not in json.dumps(result)
    assert node["ready_model_checks"][0]["capacity_estimate_known"] is False
    assert "额外状态" in node["ready_model_checks"][0]["capacity_reason"]


def test_image_probe_runs_in_isolated_python_and_reports_distributed_modules():
    from pilot_infra.fleet_worker import IMAGE_PROBE

    result = subprocess.run([sys.executable, "-I", "-c", IMAGE_PROBE], capture_output=True,
                            text=True, timeout=30, check=True)
    value = json.loads(result.stdout)
    assert {"ray", "sglang_ray", "sglang_router", "mooncake"} <= set(value["modules"])
    assert all(type(value["modules"][name]) is bool for name in ("ray", "sglang_ray", "sglang_router", "mooncake"))
    assert all(type(value["cli_checks"][name]) is bool for name in ("sglang_router_help", "sglang_router_engine", "ray_start_help"))


@pytest.mark.parametrize("case", ["standard", "missing_dependency", "missing_flag", "complete"])
def test_pd_image_probe_checks_real_server_help_and_collects_options(tmp_path, case):
    from pilot_infra.fleet_worker import IMAGE_PROBE

    package = tmp_path / "sglang"
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    flags = ["--model-path", "--served-model-name", "--host", "--port", "--disaggregation-mode",
             "--disaggregation-transfer-backend", "--disaggregation-bootstrap-port", "--tp-size",
             "--context-length", "--mem-fraction-static", "--max-running-requests", "--dp-size"]
    program = ("import pilot_missing_server_dependency\n" if case == "missing_dependency" else
               "print(" + repr(" ".join(flag for flag in flags if case != "missing_flag" or flag != "--tp-size")) + ")\n")
    (package / "launch_server.py").write_text(program, encoding="utf-8")
    (tmp_path / "transformers.py").write_text(
        "import pilot_missing_tokenizer\n" if case == "missing_dependency" else "AutoConfig = PretrainedConfig = object\n",
        encoding="utf-8")
    (tmp_path / "xgrammar.py").write_text(
        "raise RuntimeError('Cannot find library libxgrammar_bindings.so; searched directories: private-location')"
        if case == "missing_dependency" else "",encoding="utf-8")
    if case != "missing_flag":
        sampling = package / "srt/sampling/custom_logit_processor.py"
        sampling.parent.mkdir(parents=True)
        sampling.write_text("import pilot_missing_sampler_dependency\n" if case == "missing_dependency" else "",
                            encoding="utf-8")
    env = {**os.environ, "PYTHONPATH": str(tmp_path),
           "PILOT_IMAGE_PROBE_PROFILE": "standard" if case == "standard" else "sglang_pd"}
    result = subprocess.run([sys.executable, "-B", "-c", IMAGE_PROBE], capture_output=True, text=True,
                            timeout=30, check=True, env=env)
    value = json.loads(result.stdout)
    detail = value["cli_diagnostics"]["sglang_server_help"]
    config = value["cli_diagnostics"]["transformers_config_import"]
    sampler = value["cli_diagnostics"]["sglang_sampling_import"]
    assert sampler["status"] == {"standard":"not_checked","missing_dependency":"failed",
                                 "missing_flag":"not_checked","complete":"ok"}[case]
    assert config["status"] == ("not_checked" if case == "standard" else "failed" if case == "missing_dependency" else "ok")
    if case == "missing_dependency":
        assert config["missing_modules"] == ["pilot_missing_tokenizer"]
        assert sampler["missing_modules"] == ["pilot_missing_sampler_dependency"]
        grammar = value["cli_diagnostics"]["xgrammar_import"]
        assert grammar["missing_libraries"] == ["libxgrammar_bindings.so"] and "private-location" not in str(grammar)
    assert value["cli_checks"]["sglang_server_help"] is (case == "complete")
    if case == "standard":
        assert detail["status"] == "not_checked"
    elif case == "missing_dependency":
        assert detail["missing_modules"] == ["pilot_missing_server_dependency"]
    elif case == "missing_flag":
        assert detail["missing_flags"] == ["--tp-size"] and "available_flags" not in detail
    else:
        assert detail["available_flags"] == sorted(flags)


@pytest.mark.parametrize("case", ["valid", "missing", "fallback", "no_target", "standard"])
def test_native_model_import_probes_the_selected_class_independently_of_help(tmp_path, case):
    from pilot_infra.fleet_worker import IMAGE_PROBE

    files = {
        "sglang/__init__.py": "",
        "sglang/srt/entrypoints/http_server.py": "def launch_server(): pass",
        "sglang/srt/managers/scheduler.py": "class Scheduler: pass",
        "sglang/launch_server.py": "print('--model-path --served-model-name --host --port --disaggregation-mode "
            "--disaggregation-transfer-backend --disaggregation-bootstrap-port --tp-size --context-length "
            "--mem-fraction-static --max-running-requests')",
        "sglang/srt/models/qwen3_5.py": ("import einops\n" if case == "missing" else "")
            + "class Qwen3_5MoeForConditionalGeneration: pass\nEntryClass = [Qwen3_5MoeForConditionalGeneration]",
        "einops.py": "raise ModuleNotFoundError(\"No module named 'einops'\")",
        "sglang/srt/models/registry.py": (
            "class ModelRegistry:\n"
            "    @staticmethod\n"
            "    def resolve_model_cls(names):\n"
            "        import sys\n"
            '        print("ModuleNotFoundError: No module named \'unrelated_optional_backend\'", file=sys.stderr)\n'
            "        try: from .qwen3_5 import Qwen3_5MoeForConditionalGeneration as cls\n"
            "        except ImportError: raise ValueError('model unavailable') from None\n"
            "        return cls, " + ("'AutomaticFallback'" if case == "fallback" else "names[0]")),
    }
    for filename, code in files.items():
        path = tmp_path / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(code + "\n", encoding="utf-8")
    env = {**os.environ, "PYTHONPATH": str(tmp_path),
           "PILOT_IMAGE_PROBE_PROFILE": "standard" if case == "standard" else "sglang_pd",
           "PILOT_PD_MODEL_ARCHITECTURES": json.dumps([] if case == "no_target" else ["Qwen3_5MoeForConditionalGeneration"])}
    process = subprocess.run([sys.executable, "-B", "-c", IMAGE_PROBE], capture_output=True,
                             text=True, timeout=30, check=True, env=env)
    probe = json.loads(process.stdout)
    assert probe["cli_checks"]["sglang_server_help"] is (case != "standard")
    assert probe["cli_checks"]["sglang_runtime_import"] is (case != "standard")
    detail = probe["cli_diagnostics"]["sglang_model_class_import"]
    assert detail["status"] == {"valid":"ok", "missing":"failed", "fallback":"failed",
                                "no_target":"not_checked", "standard":"not_checked"}[case]
    assert detail["missing_modules"] == (["einops"] if case == "missing" else [])
    assert "unrelated_optional_backend" not in process.stdout and str(tmp_path) not in process.stdout


@pytest.mark.parametrize("profile,missing,expected_status", [
    ("standard", False, "not_checked"), ("sglang_pd", True, "failed"), ("sglang_pd", False, "ok"),
])
def test_extended_pd_probe_distinguishes_source_check_from_full_import(tmp_path, profile, missing, expected_status):
    from pilot_infra.fleet_worker import IMAGE_PROBE

    module = tmp_path / "sglang/srt/distributed/device_communicators"
    module.mkdir(parents=True)
    for directory in (tmp_path / "sglang", tmp_path / "sglang/srt", tmp_path / "sglang/srt/distributed", module):
        (directory / "__init__.py").write_text("", encoding="utf-8")
    source = ("import json\n" + ("import pilot_missing_pd_dependency\n" if missing else "") +
        "def parse_ib_device_config(value):\n    return json.loads(value)\n"
        "def get_ib_devices_for_gpu(value, gpu):\n"
        "    values = parse_ib_device_config(value)\n"
        "    if str(gpu) not in values: raise ValueError('missing')\n"
        "    return values[str(gpu)]\n")
    (module / "mooncake_transfer_engine.py").write_text(source, encoding="utf-8")
    env = {**os.environ, "PYTHONPATH": str(tmp_path), "PILOT_IMAGE_PROBE_PROFILE": profile}
    result = subprocess.run([sys.executable, "-B", "-c", IMAGE_PROBE], capture_output=True, text=True,
                            timeout=30, check=True, env=env)
    value = json.loads(result.stdout)
    assert value["cli_checks"]["sglang_rdma_map_source"] is True
    assert value["cli_checks"]["sglang_rdma_map_import"] is (expected_status == "ok")
    detail = value["cli_diagnostics"]["sglang_rdma_map_import"]
    assert detail["status"] == expected_status
    if missing:
        assert detail["missing_modules"] == ["pilot_missing_pd_dependency"]


@pytest.mark.parametrize("case", ["missing_dependency", "missing_flag", "missing_engine", "complete"])
def test_image_probe_checks_router_command_not_just_module_presence(tmp_path, case):
    from pilot_infra.fleet_worker import IMAGE_PROBE

    package = tmp_path / "sglang_router"
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    if case == "missing_dependency":
        program = "import sys\nprint('private diagnostic text',file=sys.stderr)\nimport pilot_nonexistent_router_dependency\n"
    else:
        flags = ["--prefill", "--decode", "--host", "--port"]
        if case in {"complete", "missing_engine"}:
            flags.append("--pd-disaggregation")
        program = "import argparse\np=argparse.ArgumentParser()\n" + "".join(
            f"p.add_argument({flag!r})\n" for flag in flags
        ) + "p.parse_args()\n"
    (package / "launch_router.py").write_text(program, encoding="utf-8")
    if case == "complete":
        (package / "router.py").write_text("class Router: pass\n", encoding="utf-8")
    result = subprocess.run([sys.executable, "-B", "-c", IMAGE_PROBE], capture_output=True, text=True,
                            timeout=30, check=True, env={**os.environ, "PYTHONPATH": str(tmp_path)})
    value = json.loads(result.stdout)
    assert value["modules"]["sglang_router"] is True
    assert value["cli_checks"]["sglang_router_help"] is (case in {"complete", "missing_engine"})
    assert value["cli_checks"]["sglang_router_engine"] is (case == "complete")
    details = value["cli_diagnostics"]
    assert "private diagnostic text" not in result.stdout
    if case == "missing_dependency":
        assert details["sglang_router_help"]["missing_modules"] == ["pilot_nonexistent_router_dependency"]
        assert details["sglang_router_engine"]["status"] == "not_checked"
    if case == "missing_flag":
        assert details["sglang_router_help"]["missing_flags"] == ["--pd-disaggregation"]
    if case == "missing_engine":
        assert details["sglang_router_engine"]["status"] == "failed"


@pytest.mark.parametrize("case", ["missing_dependency", "missing_flag", "complete"])
def test_image_probe_checks_ray_start_command_and_required_ports(tmp_path, case):
    from pilot_infra.fleet_worker import IMAGE_PROBE

    package = tmp_path / "ray" / "scripts"
    package.mkdir(parents=True)
    (package.parent / "__init__.py").write_text("", encoding="utf-8")
    (package / "__init__.py").write_text("", encoding="utf-8")
    if case == "missing_dependency":
        program = "import pilot_nonexistent_ray_dependency\n"
    else:
        flags = ["--block", "--head", "--port", "--address", "--node-ip-address", "--num-cpus",
                 "--num-gpus", "--temp-dir", "--node-manager-port", "--object-manager-port",
                 "--dashboard-agent-listen-port", "--dashboard-agent-grpc-port", "--runtime-env-agent-port",
                 "--metrics-export-port", "--worker-port-list", "--include-dashboard", "--dashboard-host",
                 "--dashboard-port"]
        if case == "complete":
            flags.append("--ray-client-server-port")
        program = "import argparse\np=argparse.ArgumentParser()\np.add_argument('action')\n" + "".join(
            f"p.add_argument({flag!r})\n" for flag in flags
        ) + "p.parse_args()\n"
    (package / "scripts.py").write_text(program, encoding="utf-8")
    result = subprocess.run([sys.executable, "-B", "-c", IMAGE_PROBE], capture_output=True, text=True,
                            timeout=30, check=True, env={**os.environ, "PYTHONPATH": str(tmp_path)})
    value = json.loads(result.stdout)
    assert value["modules"]["ray"] is True
    assert value["cli_checks"]["ray_start_help"] is (case == "complete")


def test_fixed_commands_use_recorded_pd_topology_and_bounded_ray_ports():
    pd = render_commands(plan())
    assert pd["prefill"][pd["prefill"].index("--disaggregation-mode") + 1] == "prefill"
    assert pd["decode"][pd["decode"].index("--disaggregation-bootstrap-port") + 1] == "31002"
    for role in ("prefill", "decode"):
        assert pd[role][pd[role].index("--mem-fraction-static") + 1] == "0.18"
    assert pd["router"][pd["router"].index("--host") + 1] == "127.0.0.1"
    ray = render_commands(plan("sglang_ray"))
    assert ray["worker"][ray["worker"].index("--address") + 1] == "10.0.0.1:31001"
    assert ray["head"][ray["head"].index("--worker-port-list") + 1] == "31012,31013,31014,31015"
    assert ray["serve"][ray["serve"].index("--nnodes") + 1] == "2"
    assert all(isinstance(part, str) for command in pd.values() for part in command)


def test_pd_tcp_recipe_uses_isolated_addresses_and_binds_tcp_environment():
    value = plan()
    value["pd_transport"] = "ssh_tcp"
    for node in value["nodes"]:
        node["rdma_device"] = None
    commands = render_commands(value)
    environment = render_environment(value)
    assert commands["prefill"][commands["prefill"].index("--host") + 1] == "127.0.0.2"
    assert commands["decode"][commands["decode"].index("--host") + 1] == "127.0.0.3"
    assert all("--disaggregation-ib-device" not in commands[role] for role in ("prefill", "decode"))
    assert "http://127.0.0.3:31001" in commands["router"]
    assert environment["prefill"]["MC_FORCE_TCP"] == "1"
    assert environment["decode"]["SGLANG_HOST_IP"] == "127.0.0.3"
    value["nodes"][0]["rdma_device"] = "mlx5_0"
    with pytest.raises(ValidationError, match="不使用RDMA"):
        DistributedPlan.model_validate(value)


def parallel_requirements():
    return {"dp_size": 8, "ep_size": 8, "dp_attention": True, "dp_lm_head": True,
            "moe_a2a_backend": "deepep", "prefill_memory_fraction": 0.8,
            "decode_memory_fraction": 0.85, "prefill_max_running_requests": 64,
            "decode_max_running_requests": 32, "decode_nextn": True}


def parallel_plan():
    value = plan()
    for node in value["nodes"]:
        node["gpu_ids"] = list(range(8))
    value["pd_parallel"] = parallel_requirements()
    return value


def test_multi_dp_requirements_are_recorded_but_cannot_render_legacy_recipe(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch)
    value = parallel_plan()
    task = service.create(value)
    assert task["plan"]["pd_parallel"] == parallel_requirements()
    assert service.create(value)["id"] == task["id"]
    result = service.preflight(value)
    assert not result["ready_for_review"] and not result["ready_for_execution"]
    review = result["cross_dp_review"]
    assert review["dp_size"] == 8 and not review["runtime_configured"]
    assert all(row["reviewed_groups"] is None and row["configured_gpu_ids"] == list(range(8)) for row in review["roles"])
    assert "cross_dp_review" not in service.preflight(plan())
    assert "cross_dp_review" not in service.preflight({**value, "pd_parallel": {**value["pd_parallel"], "dp_size": 1}})
    assert any("逐请求参与设备" in issue for issue in result["issues"])
    with pytest.raises(ValueError, match="仅记录需求"):
        render_commands(value)
    # A future or test adapter cannot accidentally use the old all-rank rule.
    service.adapter = SimpleNamespace(fence_and_stop=lambda *_: None)
    with pytest.raises(ValueError, match="逐请求参与设备验收"):
        service.start(task["id"], "a" * 64)
    assert service.get(task["id"])["status"] == "draft"


def test_agent_inspects_one_draft_without_exposing_connections_or_mutating_it(tmp_path, monkeypatch):
    from pilot_infra.presets import tools

    infra = setup(tmp_path)
    service = DistributedService(infra)
    request = parallel_plan()
    task = service.create(request)
    snapshot = service.get(task["id"])
    monkeypatch.setattr("pilot_infra.asset_service.AssetService.rows", lambda _self, _table: [
        {"asset_id": "model-0", "server_id": "node-0", "kind": "model", "label": "35B fixture",
         "status": "registered", "source": {"location": "/private/model"}}] if _table == "fleet_assets" else [])
    result = infra.call_tool("distributed_inspect", "agent-root", "infra-lead", {"task_id": task["id"]})
    assert infra.dispatch("infra-distributed-inspect", "", "owner", {"task_id": task["id"]}) == result
    preparations = [{r["check"]: r for r in node["preparation"]} for node in result["nodes"]]
    assert preparations[0]["model"]["action"] == "verify_local_asset"
    assert preparations[1]["model"]["action"] == "register_asset"
    assert preparations[0]["authority"]["action"] == "register_server"
    assert preparations[0]["server_cli"]["action"] == "complete_runtime_recipe"
    assert "router_cli" in preparations[0] and "router_cli" not in preparations[1]
    assert result["integrity"] and result["pd_parallel"] == parallel_requirements()
    assert not result["cross_dp_review"]["runtime_configured"]
    assert result["status"] == "draft" and result["ready_for_execution"] is False
    assert "正式启动和独立验收" in result["formal_execution_blocker"]
    assert result["nodes"][0]["registered_model_label"] == "35B fixture"
    assert result["nodes"][0]["registered_model_status"] == "registered"
    encoded = json.dumps(result)
    assert "10.0.0." not in encoded and "31001" not in encoded and "address" not in encoded and "/private/model" not in encoded
    assert service.get(task["id"]) == snapshot
    assert any(tool["name"] == "infra_distributed_inspect" for tool in tools("infra-lead"))
    with pytest.raises(ValidationError):
        infra.call_tool("distributed_inspect", "agent-root", "infra-lead", {"task_id": task["id"], "extra": "x"})
    snapshot["plan"]["pd_parallel"]["dp_size"] = 1
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(snapshot), task["id"]))
    assert infra.call_tool("distributed_inspect", "agent-root", "infra-lead", {"task_id": task["id"]}) == {
        "task_id": task["id"], "integrity": False, "ready_for_execution": False}


@pytest.fixture
def cleaned_image_draft(tmp_path):
    from tests.test_fleet_assets import recipe

    infra = setup(tmp_path)
    service = DistributedService(infra)
    assets = service.assets
    server = assets.registry.catalog()[0]
    hardware = "b" * 64
    assets.registry.node_check_result(server["id"], server["revision"], {"node_identity": hardware, "ready": True})
    stack = {**recipe(), "capabilities": ["pd"], "image_probe_profile": "sglang_pd", "python_path": "/private/code"}
    assets.save_stack({"recipe": stack})
    image_id = "sha256:" + "c" * 64
    ref = "private.invalid/pd@sha256:" + "a" * 64
    packages = {"container_id": "1" * 64, "image_id": image_id, "entries": ["sentencepiece"],
                "site_packages": "/private/site-packages", "manifest_sha256": "d" * 64, "max_bytes": 1024}
    asset = assets.save({"asset_id": "image-0", "request_id": "fixed-image", "label": "fixed PD", "kind": "image",
                         "server_id": server["id"], "source": {"kind": "oci", "location": ref},
                         "stack_id": stack["id"], "runtime_packages": packages})
    request = plan()
    request["nodes"][0]["server_id"] = server["id"]
    task_id = service.create(request)["id"]
    commands = render_commands(request)
    flags = {key: sorted({arg for arg in cmd if arg.startswith("--")}) for key, cmd in commands.items()}
    env = {"probe_profile": "sglang_pd", "probe_accelerator": "musa", "python_path": stack["python_path"],
           "modules": {"sglang": True}, "runtime_packages_sha256": packages["manifest_sha256"],
           "cli_checks": {"sglang_server_help": True, "sglang_router_help": True, "sglang_router_engine": True,
                          "private-address": True},
           "cli_diagnostics": {"sglang_server_help": {"status": "ok", "available_flags": flags["prefill"]},
                               "sglang_router_help": {"status": "ok", "available_flags": flags["router"]}}}
    op = {"status": "completed", "revision": 1, "asset_id": "removed-temporary-registration", "probe_gpu_id": 1,
          "server_id": server["id"], "executor_snapshot": {"node_identity": hardware, "root": "/private/executor"},
          "node": {"result": {"digest": image_id, "repository_digests": [ref], "probe_gpu_id": 1, "environment": env}}}
    def insert(operation, index):
        op_id = f"{index:032x}"
        with assets.registry.db() as db:
            db.execute("INSERT INTO fleet_operations VALUES(?,?,?,?)", (
                op_id, "request-" + op_id, operation["asset_id"], json.dumps({**operation, "id": op_id})))
        return op_id
    return infra, task_id, asset, op, insert


def test_owner_cli_and_agent_find_prior_gpu_probe_after_cleanup(cleaned_image_draft, tmp_path, capsys):
    from pilot_host.business_cli import main

    infra, task_id, asset, op, insert = cleaned_image_draft
    op_id = insert(op, 1)
    def inspect():
        return infra.call_tool("distributed_inspect", "agent-root", "infra-lead", {"task_id": task_id})
    summary = inspect()
    assert summary == infra.dispatch("infra-distributed-inspect", "", "owner", {"task_id": task_id})
    main(["--root", str(tmp_path), "distributed", "inspect", "--task-id", task_id])
    assert json.loads(capsys.readouterr().out) == summary
    assert not summary["ready_for_execution"] and summary["nodes"][1]["historical_image_probe"] is None
    node = summary["nodes"][0]
    assert all(row["status"] == "unknown" for row in node["preparation"]
               if row["check"] in {"image", "server_cli", "router_cli"})
    history = node["historical_image_probe"]
    assert (history["scope"], history["operation_id"], history["match"], history["probe_gpu_id"]) == (
        "historical", op_id, "pinned_image_and_packages", 1)
    assert [(r["check"], r["status"]) for r in history["preparation"]] == [("server_cli", "passed"), ("router_cli", "passed")]
    raw = json.dumps(summary)
    for private in ("private.invalid", "/private", "removed-temporary-registration", "private-address", "available_flags"):
        assert private not in raw

    # A successful --help can coexist with an explicitly failed server dependency.
    env = op["node"]["result"]["environment"]
    env["cli_checks"]["xgrammar_import"] = False
    env["cli_diagnostics"]["xgrammar_import"] = {"status": "failed", "missing_libraries": ["libxgrammar.so"]}
    insert(op, 2)
    failed_import = inspect()["nodes"][0]["historical_image_probe"]
    assert failed_import["cli_checks"]["sglang_server_help"] is True
    assert failed_import["preparation"][0]["status"] == "blocked"
    assert failed_import["preparation"][0]["missing_libraries"] == ["libxgrammar.so"]

    # The newest matching completed operation can also have failed CLI evidence.
    del env["cli_diagnostics"]["xgrammar_import"]
    op["asset_id"] = asset["asset_id"]
    op["node"]["result"]["environment"]["cli_checks"]["sglang_server_help"] = False
    op["node"]["result"]["environment"]["cli_diagnostics"]["sglang_server_help"] = {
        "status": "failed", "missing_modules": ["sentencepiece", "/private/secret"]}
    op_id = insert(op, 3)
    newest = inspect()["nodes"][0]["historical_image_probe"]
    assert newest["operation_id"] == op_id and newest["match"] == "asset_revision"
    assert newest["preparation"][0]["status"] == "blocked"
    assert newest["preparation"][0]["missing_modules"] == ["sentencepiece"]
    env["cli_checks"].update(sglang_runtime_import=True, sglang_model_class_import=True)
    env["cli_diagnostics"].update(sglang_runtime_import={"status": "ok"}, sglang_model_class_import={"status": "ok"})
    insert(op, 4)
    imported = {row["check"]: row for row in inspect()["nodes"][0]["historical_image_probe"]["preparation"]}
    assert imported["sglang_runtime_import"]["status"] == "passed"
    assert imported["sglang_model_class_import"]["status"] == "unknown"


@pytest.mark.parametrize("field,value", [
    ("status", "unknown"), ("server_id", "another-node"), ("executor_snapshot.node_identity", "9" * 64),
    ("node.result.digest", "sha256:" + "9" * 64), ("node.result.repository_digests", []),
    ("node.result.environment.runtime_packages_sha256", "9" * 64), ("node.result.environment.runtime_packages_sha256", None),
    ("node.result.environment.python_path", "/different"), ("node.result.environment.probe_profile", "standard"),
    ("probe_gpu_id", True), ("node.result.probe_gpu_id", 0), ("node.result.environment.probe_accelerator", None),
])
def test_historical_probe_requires_exact_identity_even_for_same_registration(cleaned_image_draft, field, value):
    infra, task_id, asset, op, insert = cleaned_image_draft
    op["asset_id"] = asset["asset_id"]
    target = op
    *parents, key = field.split(".")
    for parent in parents:
        target = target[parent]
    target[key] = value
    insert(op, 1)
    result = infra.call_tool("distributed_inspect", "agent-root", "infra-lead", {"task_id": task_id})
    assert result["nodes"][0]["historical_image_probe"] is None


@pytest.mark.parametrize("change", ["none", "revision", "hardware", "directory", "manifest", "pending"])
def test_historical_model_capacity_needs_same_registration_node_and_manifest(cleaned_image_draft, change):
    from pilot_infra.store import digest

    infra, task_id, image, original, insert = cleaned_image_draft
    service = DistributedService(infra)
    asset = service.assets.save({"kind": "model", "asset_id": "model-0", "label": "example",
        "request_id": "existing-model", "server_id": image["server_id"], "max_bytes": 1024**3,
        "source": {"kind": "existing", "location": "/data/private/model"}})
    files = [{"path": "weights.safetensors", "bytes": 1024, "sha256": "a" * 64}]
    result = {"path": asset["source"]["location"], "manifest": {"files": files, "digest": digest(files),
              "config": {"num_attention_heads": 8, "num_key_value_heads": 2, "hidden_size": 64, "num_hidden_layers": 4}}}
    op = {**original, "asset_id": asset["asset_id"], "node": {"result": result}}
    if change == "revision":
        op["revision"] = asset["revision"] + 1
    elif change == "hardware":
        op["executor_snapshot"]["node_identity"] = "f" * 64
    elif change == "directory":
        result["path"] += "-other"
    elif change == "manifest":
        result["manifest"]["files"][0]["bytes"] += 1
    elif change == "pending":
        op["status"] = "unknown"
    operation_id = insert(op, 1)
    details = service.inspect_for_agent({"task_id": task_id})
    assert not details["ready_for_execution"]
    node = details["nodes"][0]
    assert next(row for row in node["preparation"] if row["check"] == "model")["status"] == "unknown"
    report = node["capacity_advice"]
    if change == "none":
        assert report["basis"] == "historical_model_estimate" and report["operation_id"] == operation_id
        assert "static_budget_bytes" not in report and report["next_checks"][0] == "verify_local_asset"
        assert report["single_request_full_kv_bytes_per_rank_fp16"] > 0
    else:
        assert report["next_checks"] == ["verify_local_asset"]
    assert "/data/private" not in json.dumps(report)


@pytest.mark.parametrize("field,changed", [
    ("dp_size", True), ("ep_size", 3), ("dp_attention", False),
    ("prefill_memory_fraction", float("nan")), ("decode_memory_fraction", 1),
    ("decode_max_running_requests", 0), ("decode_nextn", "true"),
])
def test_multi_dp_requirements_reject_invalid_or_ambiguous_values(field, changed):
    value = parallel_plan()
    value["pd_parallel"][field] = changed
    with pytest.raises(ValidationError):
        DistributedPlan.model_validate(value)


def test_parallel_requirements_do_not_apply_to_ray_or_accept_freeform_options():
    value = plan("sglang_ray")
    value["pd_parallel"] = parallel_requirements()
    with pytest.raises(ValidationError, match="只适用于在线PD"):
        DistributedPlan.model_validate(value)
    value = parallel_plan()
    value["pd_parallel"]["extra_args"] = "--arbitrary"
    with pytest.raises(ValidationError):
        DistributedPlan.model_validate(value)


def _fixture_pd_manifest(node, reviewed):
    return {"schema_version": 1, "inspection_complete": True,
            "node_identity": reviewed["node_identity"], "model_digest": reviewed["model_digest"],
            "image_digest": reviewed["image_digest"],
            "ranks": [{"rank": rank, "gpu_id": gpu, "required_types": []}
                      for rank, gpu in enumerate(node["gpu_ids"])]}


def preflight_fixture(tmp_path, monkeypatch, *, simulated_state_inspector=True, transport="local"):
    now = time.time()
    servers, observations, executors, models, images = {}, {}, {}, [], []
    for index, node in enumerate(plan()["nodes"]):
        key = node["server_id"]
        executor = {"root": "/data/pilot-executor", "asset_root": "/data/pilot-executor/assets",
                    "storage_devices": {"root": 42, "asset_root": 42}, "node_identity": str(index) * 64,
                    "machine_identity": "a" * 64, "platform": "musa",
                    "probe": {"executor_epoch": str(index + 1) * 32}}
        executors[key] = executor
        server = {"id": key, "revision": 1, "policy_revision": 1, "enabled": True,
                  "connection": {"transport": transport},
                  "last_node_check": {"ready": True, "server_revision": 1, "received_at": now,
                                      "node_identity": executor["node_identity"],
                                      "paths": {"root": {"ready": True, "path": executor["root"], "device": 42},
                                                "asset_root": {"ready": True, "path": executor["asset_root"], "device": 42}},
                                      "network_interfaces": [{"address": node["address"], "interface": "eth0"}],
                                      "rdma_inventory_known": True,
                                      "rdma_hcas": [{"device": "mlx5_0", "state": "4: ACTIVE", "interfaces": ["eth0"]}]},
                  "policy": {"mode": "review", "operations": ["network", "inference", "containers"],
                             "approvable_gpu_ids": node["gpu_ids"], "network_ports": list(node["ports"].values()),
                             "max_cpu_cores": 8, "max_memory_gib": 32, "max_disk_gib": 16,
                             "max_duration_seconds": 3600, "allow_source_edit": False}}
        servers[key] = server
        observations[key] = {
            "id": f"obs-{index}", "server_id": key, "digest": f"digest-{index}", "server_revision": 1,
            "schema_version": 1, "scope": "whole-machine", "identity": {"machine_fingerprint": "a" * 64},
            "accelerator_platform": "musa",
            "policy_revision": 1, "received_at": now, "gpu_processes_known": True,
            "gpu_processes": [], "gpus": [{"index": index, "uuid": f"gpu-{index}",
                                            "platform": "musa", "total_mib": 32768, "free_mib": 30000}],
            "cpu": {"affinity_cores": 32}, "memory": {"available_bytes": 64 * 1024**3},
            "disks": [{"mount": "/data", "available_bytes": 64 * 1024**3}],
        }
        config = {"model_type": "fixture", "architectures": ["FixtureForGeneration"], "num_hidden_layers": 4, "num_key_value_heads": 4,
                  "hidden_size": 256, "num_attention_heads": 8}
        models.append({"id": node["model_asset"], "server_id": key, "path": "/data/model",
                       "manifest_digest": "f" * 64,
                       "manifest": {"config": config, "files": [{"path": "model.safetensors", "bytes": 1024**3}]}})
        commands = render_commands(plan())
        server_flags = sorted({argument for argument in commands["prefill"] if argument.startswith("--")})
        router_flags = sorted({argument for argument in commands["router"] if argument.startswith("--")})
        images.append({"id": node["image_asset"], "server_id": key, "digest": "sha256:" + "a" * 64,
                       "backend": "docker", "platform": "musa", "engine": "sglang",
                       "stack_recipe": {"capabilities": ["pd", "tensor_parallel"], "model_types": ["fixture"]},
                       "environment": {"modules": {"sglang": True, "sglang_router": True, "ray": True,
                                                     "sglang_ray": True, "mooncake": True},
                                       "probe_profile": "sglang_pd",
                                       "probe_model": {"manifest_digest": "f" * 64, "architectures": ["FixtureForGeneration"]},
                                       "cli_checks": {"sglang_router_help": True, "sglang_router_engine": True,
                                                      "sglang_runtime_import": True, "sglang_model_class_import": True,
                                                      "sglang_server_help": True, "ray_start_help": True},
                                       "cli_diagnostics": {
                                           "sglang_runtime_import": {"status": "ok"},
                                           "sglang_model_class_import": {"status": "ok"},
                                           "sglang_server_help": {"status": "ok", "available_flags": server_flags},
                                           "sglang_router_help": {"status": "ok", "available_flags": router_flags}}}})
    infra = setup(tmp_path)
    class Resources:
        root = tmp_path
        clock = staticmethod(lambda: now)
        within_policy = ResourceService.within_policy
        fresh = ResourceService.fresh
        def latest(self, key, required=True):
            return observations[key]
    infra.resources = Resources()
    infra.assets = SimpleNamespace(read=lambda: {"models": models, "images": images})
    service = DistributedService(infra, clock=lambda: now)
    service.registry = SimpleNamespace(get=lambda key: servers[key], db=service.registry.db)
    service.assets = SimpleNamespace(executor=lambda key: executors[key])
    if transport == "ssh":
        monkeypatch.setattr("pilot_infra.asset_service.AssetService.executor", lambda self, key: executors[key])
    monkeypatch.setattr("pilot_infra.distributed_service.worker_current", lambda _: True)
    monkeypatch.setattr("pilot_infra.distributed_preparation.worker_current", lambda _: True)
    if simulated_state_inspector:
        # Test-only substitute for the future independent engine inspector.
        original = service.preflight
        def preflight_with_fixture(args):
            checked = original(args)
            if checked["plan"]["mode"] == "sglang_pd":
                node = next(n for n in checked["plan"]["nodes"] if n["role"] == "prefill")
                row = next(n for n in checked["nodes"] if n["server_id"] == node["server_id"])
                row["pd_state_manifest"] = _fixture_pd_manifest(node, row)
            return checked
        service.preflight = preflight_with_fixture
    return service, servers, observations, models, images


def test_saved_draft_checks_only_the_selected_devices_and_asset_revisions(tmp_path, monkeypatch):
    service, _, observations, models, images = preflight_fixture(tmp_path, monkeypatch)
    assets = [{"server_id": item["server_id"], "kind": kind, "asset_id": item["id"], "status": "ready"}
              for kind, group in (("model", models), ("image", images)) for item in group]
    service.assets.rows = lambda _: assets
    service.assets.projected = lambda: (models, images)
    task = service.create(plan())
    def selected(index):
        result = service.inspect_for_agent({"task_id": task["id"]})
        return {r["check"]: r for r in result["nodes"][index]["preparation"]}
    assert all(v["status"] == "passed" for v in selected(0).values())
    observations["node-0"]["gpu_processes"] = [{"gpu_uuid": "gpu-0"}]
    observations["node-1"]["received_at"] -= 601
    assert selected(0)["devices"] == {"check": "devices", "status": "blocked", "action": "wait_for_idle_gpus", "busy_gpu_ids": [0]}
    assert selected(1)["devices"]["status"] == selected(1)["observation"]["status"] == "unknown"
    observations["node-0"]["identity"] = {"machine_fingerprint": "e" * 64}
    assert selected(0)["devices"] == {"check": "devices", "status": "unknown", "action": "verify_node"}
    env = images[0]["environment"]
    env["cli_diagnostics"]["sglang_sampling_import"] = {"status": "timeout"}
    assert selected(0)["server_cli"]["status"] == "unknown"
    env["cli_diagnostics"]["sglang_sampling_import"] = {"status": "failed", "missing_modules": ["dill"]}
    assert selected(0)["server_cli"] == {"check": "server_cli", "status": "blocked", "action": "fix_image_dependencies",
                                         "missing_modules": ["dill"]}
    del env["cli_diagnostics"]["sglang_sampling_import"]
    env["cli_checks"]["sglang_server_help"] = False
    env["cli_diagnostics"]["sglang_server_help"] = {"status": "failed", "device_initialization": "musa"}
    assert selected(0)["server_cli"]["action"] == "verify_on_idle_gpu"
    env["cli_diagnostics"]["xgrammar_import"] = {"status": "failed", "missing_libraries": ["libxgrammar.so", "/private/secret"]}
    assert selected(0)["server_cli"] == {"check": "server_cli", "status": "blocked", "action": "fix_image_dependencies",
                                          "missing_libraries": ["libxgrammar.so"]}
    env["cli_diagnostics"]["sglang_router_help"]["available_flags"].remove("--decode")
    assert selected(0)["router_cli"]["missing_flags"] == ["--decode"]
    assets[-2]["operation_id"] = "unsettled"
    assert selected(0)["image"]["action"] == "settle_asset_operation"
    assert selected(0)["server_cli"]["status"] == "unknown"


def test_preflight_requires_two_matching_assets_and_exclusive_device(tmp_path, monkeypatch):
    service, servers, observations, models, images = preflight_fixture(tmp_path, monkeypatch)
    ready = service.preflight(plan())
    assert ready["ready_for_review"] and not ready["ready_for_execution"]
    assert any("额外状态" in blocker for blocker in ready["execution_blockers"])
    assert ready["execution_blockers"]
    models[1]["manifest_digest"] = "e" * 64
    images[1]["digest"] = "sha256:" + "b" * 64
    observations["node-1"]["gpu_processes_known"] = False
    servers["node-0"]["policy"]["network_ports"].remove(31002)
    value = service.preflight(plan())
    assert not value["ready_for_review"]
    issues = " ".join(value["issues"])
    assert "模型/分词器" in issues and "镜像" in issues and "占用未知" in issues and "端口" in issues


def test_pd_preflight_uses_sglang_static_budget(tmp_path, monkeypatch):
    service, _, _, models, _ = preflight_fixture(tmp_path, monkeypatch)
    for model in models:
        model["manifest"]["files"][0]["bytes"] = 8 * 1024**3
    checked = service.preflight(plan())
    assert not checked["ready_for_review"]
    assert any("静态显存预算不足" in issue for issue in checked["issues"])


def _different_image_ids_with_matching_fingerprints(images):
    images[1]["digest"] = "sha256:" + "b" * 64
    for image in images:
        image["runtime_fingerprint"] = {"schema_version": 1, "image_digest": image["digest"],
                                        "runtime_sha256": "c" * 64}


@pytest.mark.parametrize("defect,check,expected,action", [
    ("missing_dependency", "sglang_model_class_import", "blocked", "fix_image_dependencies"),
    ("different_manifest", "sglang_model_class_import", "unknown", "verify_model_import"),
    ("different_order", "sglang_model_class_import", "unknown", "verify_model_import"),
    ("historical_cli_only", "sglang_model_class_import", "unknown", "verify_model_import"),
    ("runtime_failed", "sglang_runtime_import", "blocked", "verify_runtime_import"),
])
def test_pd_preflight_binds_native_imports_to_the_reviewed_model(tmp_path, monkeypatch, defect, check, expected, action):
    from pilot_infra.distributed_preparation import runtime_preparation

    service, _, _, models, images = preflight_fixture(tmp_path, monkeypatch)
    env = images[0]["environment"]
    if defect == "missing_dependency":
        env["cli_diagnostics"][check] = {"status": "failed", "missing_modules": ["einops", "/private/detail"]}
        env["cli_checks"][check] = False
    elif defect == "different_manifest":
        env["probe_model"]["manifest_digest"] = "c" * 64
    elif defect == "different_order":
        models[0]["manifest"]["config"]["architectures"].append("AlternateModel")
        env["probe_model"]["architectures"] = list(reversed(models[0]["manifest"]["config"]["architectures"]))
    elif defect == "historical_cli_only":
        del env["probe_model"]
        del env["cli_diagnostics"][check]
    else:
        env["cli_diagnostics"][check] = {"status": "failed"}
        env["cli_checks"][check] = False
    result = service.preflight(plan())
    assert env["cli_checks"]["sglang_server_help"]
    assert not result["ready_for_review"] and not result["ready_for_execution"]
    row = next(row for row in runtime_preparation(env, models[0]) if row["check"] == check)
    assert (row["status"], row["action"]) == (expected, action)
    assert any(("服务运行时导入" if check == "sglang_runtime_import" else "所选模型类导入") in reason for reason in result["issues"])
    if defect == "missing_dependency":
        assert row["missing_modules"] == ["einops"] and any("einops" in reason for reason in result["issues"])
        assert "/private/" not in json.dumps(result)


def test_preflight_allows_matching_runtime_fingerprints_but_not_execution(tmp_path, monkeypatch):
    service, _, _, _, images = preflight_fixture(tmp_path, monkeypatch)
    # Older assets with the same fixed image ID need no new evidence.
    assert service.preflight(plan())["ready_for_review"]
    _different_image_ids_with_matching_fingerprints(images)
    checked = service.preflight(plan())
    assert checked["ready_for_review"] and not checked["ready_for_execution"]
    assert [node["image_digest"] for node in checked["nodes"]] == [image["digest"] for image in images]
    assert [node["image_runtime_fingerprint"] for node in checked["nodes"]] == [
        image["runtime_fingerprint"] for image in images
    ]
    assert any("当前资源授权和匹配的节点执行器" in reason for reason in checked["execution_blockers"])


@pytest.mark.parametrize("defect", ["missing", "not_object", "schema_bool", "wrong_schema",
                                    "wrong_image", "missing_hash", "invalid_hash", "different_hash",
                                    "extra_field"])
def test_preflight_rejects_unbound_or_different_runtime_fingerprints(tmp_path, monkeypatch, defect):
    service, _, _, _, images = preflight_fixture(tmp_path, monkeypatch)
    _different_image_ids_with_matching_fingerprints(images)
    fingerprint = images[1]["runtime_fingerprint"]
    if defect == "missing":
        del images[1]["runtime_fingerprint"]
    elif defect == "not_object":
        images[1]["runtime_fingerprint"] = []
    elif defect == "schema_bool":
        fingerprint["schema_version"] = True
    elif defect == "wrong_schema":
        fingerprint["schema_version"] = 2
    elif defect == "wrong_image":
        fingerprint["image_digest"] = images[0]["digest"]
    elif defect == "missing_hash":
        fingerprint.pop("runtime_sha256")
    elif defect == "invalid_hash":
        fingerprint["runtime_sha256"] = "z" * 64
    elif defect == "extra_field":
        fingerprint["config"] = "private-fixture-value"
    else:
        fingerprint["runtime_sha256"] = "d" * 64
    checked = service.preflight(plan())
    assert not checked["ready_for_review"] and not checked["ready_for_execution"]
    assert any("两节点镜像" in issue for issue in checked["issues"])
    assert "private-fixture-value" not in json.dumps(checked)


def test_runtime_fingerprint_change_invalidates_review_before_launch(tmp_path, monkeypatch):
    service, _, _, _, images = preflight_fixture(tmp_path, monkeypatch)
    _different_image_ids_with_matching_fingerprints(images)
    adapter = service.adapter = Adapter()
    task = service.create(plan())
    review = service.review(task["id"])
    assert review["review_digest"]
    # Both new hashes still match one another, but no longer match the review.
    for image in images:
        image["runtime_fingerprint"]["runtime_sha256"] = "d" * 64
    with pytest.raises(ValueError, match="重新审阅"):
        service.start(task["id"], review["review_digest"])
    assert not adapter.launched and lock_count(service) == 0


def test_preflight_requires_the_current_executor_epoch(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch)
    executor = service.assets.executor("node-0")
    executor["probe"].pop("executor_epoch")
    checked = service.preflight(plan())
    assert not checked["ready_for_review"]
    assert any("运行代次" in issue for issue in checked["issues"])


def test_preflight_rejects_node_check_for_another_directory_or_disk(tmp_path, monkeypatch):
    service, servers, *_ = preflight_fixture(tmp_path, monkeypatch)
    check = servers["node-0"]["last_node_check"]
    assert service.preflight(plan())["ready_for_review"]
    check["paths"]["root"]["path"] = "/data/pilot-other"
    assert not service.preflight(plan())["ready_for_review"]
    check["paths"]["root"]["path"] = "/data/pilot-executor"
    check["paths"]["asset_root"]["device"] = 99
    assert not service.preflight(plan())["ready_for_review"]
    service.assets.executor("node-0")["storage_devices"]["asset_root"] = 1
    check["paths"]["asset_root"]["device"] = True
    assert not service.preflight(plan())["ready_for_review"]


def test_pd_tcp_preflight_requires_ssh_not_an_active_rdma_device(tmp_path, monkeypatch):
    service, servers, *_ = preflight_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr("pilot_infra.asset_service.AssetService.executor",
                        lambda _self, key: service.assets.executor(key))
    value = plan()
    value["pd_transport"] = "ssh_tcp"
    for node in value["nodes"]:
        node["rdma_device"] = None
        server = servers[node["server_id"]]
        server["connection"]["transport"] = "ssh"
        server["last_node_check"]["rdma_inventory_known"] = False
    checked = service.preflight(value)
    assert checked["ready_for_review"] and not checked["ready_for_execution"], checked["issues"]
    assert any("SSH/TCP" in item and "专用通道" in item and "端点身份" in item
               for item in checked["limitations"])
    assert any("RDMA" in item and "独立验收" in item for item in checked["limitations"])
    servers["node-0"]["connection"]["transport"] = "local"
    assert any("SSH接入" in issue for issue in service.preflight(value)["issues"])


@pytest.mark.parametrize("total,free", [(0, 30000), (1024, 2048), (32768, float("nan")),
                                        (32768, True)])
def test_preflight_rejects_invalid_gpu_capacity_observations(tmp_path, monkeypatch, total, free):
    service, _, observations, *_ = preflight_fixture(tmp_path, monkeypatch)
    observations["node-0"]["gpus"][0].update(total_mib=total, free_mib=free)
    result = service.preflight(plan())
    assert not result["ready_for_review"] and "显存读数未知" in " ".join(result["issues"])


@pytest.mark.parametrize("field,value", [("cpu", True), ("memory", float("nan")),
                                         ("disk", float("nan"))])
def test_preflight_rejects_invalid_host_capacity_observations(tmp_path, monkeypatch, field, value):
    service, _, observations, *_ = preflight_fixture(tmp_path, monkeypatch)
    observation = observations["node-0"]
    if field == "cpu":
        observation["cpu"]["affinity_cores"] = value
    elif field == "memory":
        observation["memory"]["available_bytes"] = value
    else:
        observation["disks"][0]["available_bytes"] = value
    result = service.preflight(plan())
    assert not result["ready_for_review"] and any("未知" in issue for issue in result["issues"])


def test_pd_requires_active_hca_matching_selected_interface(tmp_path, monkeypatch):
    service, servers, *_ = preflight_fixture(tmp_path, monkeypatch)
    assert service.preflight(plan())["ready_for_review"]
    servers["node-1"]["last_node_check"]["rdma_hcas"][0]["interfaces"] = ["other-interface"]
    result = service.preflight(plan())
    assert not result["ready_for_review"] and "RDMA设备" in " ".join(result["issues"])


@pytest.mark.parametrize("field,observation", [("sglang_router_help", False), ("sglang_router_help", None),
                                                ("sglang_router_engine", False), ("sglang_router_engine", None)])
def test_pd_preflight_requires_router_cli_not_only_discoverable_module(tmp_path, monkeypatch, field, observation):
    service, _, _, _, images = preflight_fixture(tmp_path, monkeypatch)
    assert service.preflight(plan())["ready_for_review"]
    images[0]["environment"]["cli_checks"][field] = observation
    result = service.preflight(plan())
    assert not result["ready_for_review"] and "路由器的非root命令检查" in " ".join(result["issues"])


def test_pd_preflight_surfaces_cpu_dependency_before_asking_for_a_gpu(tmp_path, monkeypatch):
    service, _, _, _, images = preflight_fixture(tmp_path, monkeypatch)
    environment = images[0]["environment"]
    environment["cli_checks"]["sglang_server_help"] = False
    diagnostics = environment["cli_diagnostics"]
    diagnostics["sglang_server_help"] = {"device_initialization": "musa"}
    diagnostics["transformers_config_import"] = {"status": "failed", "missing_modules": ["transformers", "raw:private"]}
    result = service.preflight(plan())
    issues = " ".join(result["issues"])
    assert not result["ready_for_review"] and "PD镜像缺少Python模块：transformers" in issues
    assert "raw:private" not in issues and "获批空闲GPU复测" not in issues


@pytest.mark.parametrize("index", [0, 1])
@pytest.mark.parametrize("defect", ["missing_check", "old_profile", "missing_flags", "unsupported_flag", "invalid_flags"])
def test_pd_preflight_rejects_unverified_server_or_incompatible_recipe(tmp_path, monkeypatch, index, defect):
    service, _, _, _, images = preflight_fixture(tmp_path, monkeypatch)
    assert service.preflight(plan())["ready_for_review"]
    environment = images[index]["environment"]
    if defect == "missing_check":
        environment["cli_checks"].pop("sglang_server_help")
    elif defect == "old_profile":
        environment["probe_profile"] = "standard"
    elif defect == "missing_flags":
        environment["cli_diagnostics"]["sglang_server_help"].pop("available_flags")
    elif defect == "unsupported_flag":
        environment["cli_diagnostics"]["sglang_server_help"]["available_flags"].remove("--tp-size")
    else:
        environment["cli_diagnostics"]["sglang_server_help"]["available_flags"] = ["--tp-size", "private:credential"]
    result = service.preflight(plan())
    assert not result["ready_for_review"]
    assert any("SGLang服务" in issue for issue in result["issues"])
    assert "private:credential" not in json.dumps(result["issues"])


def test_pd_preflight_checks_the_router_options_of_the_actual_recipe(tmp_path, monkeypatch):
    service, _, _, _, images = preflight_fixture(tmp_path, monkeypatch)
    images[0]["environment"]["cli_diagnostics"]["sglang_router_help"]["available_flags"].remove("--prefill")
    result = service.preflight(plan())
    assert not result["ready_for_review"]
    assert any("路由器缺少方案所需参数：--prefill" in issue for issue in result["issues"])


@pytest.mark.parametrize("observation", [False, None])
def test_ray_preflight_requires_start_cli_not_only_discoverable_module(tmp_path, monkeypatch, observation):
    service, servers, _, _, images = preflight_fixture(tmp_path, monkeypatch)
    value = plan("sglang_ray")
    for node in value["nodes"]:
        servers[node["server_id"]]["policy"]["network_ports"] = list(node["ports"].values())
    assert service.preflight(value)["ready_for_review"]
    images[0]["environment"]["cli_checks"]["ray_start_help"] = observation
    result = service.preflight(value)
    assert not result["ready_for_review"] and "Ray的非root启动命令检查" in " ".join(result["issues"])


def test_s5000_routed_addresses_require_explicit_owner_network_and_verified_interface(tmp_path, monkeypatch):
    service, servers, *_ = preflight_fixture(tmp_path, monkeypatch)
    value = plan()
    for index, node in enumerate(value["nodes"]):
        node["address"] = f"100.63.105.{index + 2}"
        servers[node["server_id"]]["last_node_check"]["network_interfaces"][0]["address"] = node["address"]
    assert DistributedPlan.model_validate(value)
    assert "所有者允许的跨机网段" in " ".join(service.preflight(value)["issues"])
    for server in servers.values():
        server["policy"]["distributed_networks"] = ["100.63.105.0/24"]
    assert service.preflight(value)["ready_for_review"]
    servers["node-1"]["last_node_check"]["network_interfaces"][0]["address"] = "100.63.105.4"
    assert "不在节点已核验接口" in " ".join(service.preflight(value)["issues"])


def test_owner_network_policy_rejects_invalid_and_overbroad_ranges():
    from pilot_infra.resource_contracts import Authority

    assert Authority(distributed_networks=["100.63.105.0/24"]).distributed_networks == ["100.63.105.0/24"]
    for value in (["192.0.2.17/24"], ["0.0.0.0/0"], ["2001:db8::/32"],
                  ["100.63.105.0/24", "100.63.105.0/24"]):
        with pytest.raises(ValidationError):
            Authority(distributed_networks=value)


def test_network_authority_change_invalidates_review_before_any_effect(tmp_path, monkeypatch):
    service, servers, *_ = preflight_fixture(tmp_path, monkeypatch)
    adapter = service.adapter = Adapter()
    value = plan()
    for index, node in enumerate(value["nodes"]):
        node["address"] = f"100.63.105.{index + 2}"
        server = servers[node["server_id"]]
        server["last_node_check"]["network_interfaces"][0]["address"] = node["address"]
        server["policy"]["distributed_networks"] = ["100.63.105.0/24"]
    task = service.create(value)
    review = service.review(task["id"])
    servers["node-1"]["policy"]["distributed_networks"] = []
    servers["node-1"]["policy_revision"] += 1
    with pytest.raises(ValueError, match="重新审阅"):
        service.start(task["id"], review["review_digest"])
    assert not adapter.launched and lock_count(service) == 0


def test_preflight_blocks_observe_mode_stale_snapshot_and_missing_ray(tmp_path, monkeypatch):
    service, servers, observations, _, images = preflight_fixture(tmp_path, monkeypatch)
    servers["node-0"]["policy"]["mode"] = "observe"
    observations["node-1"]["received_at"] -= 601
    images[1]["environment"]["modules"]["ray"] = False
    value = plan("sglang_ray")
    for node in value["nodes"]:
        servers[node["server_id"]]["policy"]["network_ports"] = list(node["ports"].values())
    result = service.preflight(value)
    assert not result["ready_for_review"]
    assert "仅允许观察" in " ".join(result["issues"])
    assert "观测已过期" in " ".join(result["issues"])
    assert "Ray" in " ".join(result["issues"])
    assert "设备映射、实际调度与请求执行" in " ".join(result["limitations"])


def test_draft_is_idempotent_and_request_id_cannot_be_rebound(tmp_path):
    service = DistributedService(setup(tmp_path))
    request = plan()
    first = service.create(request)
    assert service.create(request)["id"] == first["id"]
    changed = copy.deepcopy(request)
    changed["title"] = "不同任务"
    with pytest.raises(ValueError, match="不同拓扑"):
        service.create(changed)
    assert service.get(first["id"])["status"] == "draft"


def test_old_draft_without_transport_default_remains_idempotent(tmp_path):
    service = DistributedService(setup(tmp_path))
    request = plan()
    first = service.create(request)
    first["plan"].pop("pd_transport")
    first["plan_digest"] = digest(first["plan"])
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(first), first["id"]))
    assert service.create(request)["id"] == first["id"]
    assert "pd_transport" not in service.get(first["id"])["plan"]


def simulated_evidence(task):
    """Stand-in records for coordinator tests, not a real engine collector."""
    identities = {node["server_id"]: node["node_identity"] for node in task["review"]["scope"]["nodes"]}
    probe_id = task["acceptance_probe_id"]
    evidence = {
        "passed": True, "run_id": task["run_id"], "review_digest": task["review"]["digest"],
        "http": {"status": 200, "model": "fixture", "output": "ok", "request_id": probe_id,
                 "path": "/v1/chat/completions"},
    }
    if task["plan"]["mode"] == "sglang_pd":
        transfer = {"backend": "mooncake", "request_id": probe_id, "route_evidence": []}
        for node in task["plan"]["nodes"]:
            source = node["role"] == "prefill"
            transfer["route_evidence"].append({
                "run_id": task["run_id"], "review_digest": task["review"]["digest"],
                "marker_source": "user", "observed_marker": probe_id,
                "server_id": node["server_id"], "node_identity": identities[node["server_id"]],
                "role": node["role"], "path": "/v1/chat/completions", "bootstrap_room": 123,
            })
            transfer["source_evidence" if source else "destination_evidence"] = [
                {"run_id": task["run_id"], "request_id": probe_id, "server_id": node["server_id"],
                 "review_digest": task["review"]["digest"], "engine_request_id": "engine-" + node["role"],
                 "node_identity": identities[node["server_id"]], "rank": rank,
                 "gpu_id": node["gpu_ids"][rank], "bootstrap_room": 123,
                 **({"bytes": 128, "return_code": 0, "transfer_kind": "kv", "complete": True,
                     "chunks": [{"index": 0, "bytes": 64, "return_code": 0, "skipped": False,
                                 "fake": False, "final": False},
                                {"index": 1, "bytes": 64, "return_code": 0, "skipped": False,
                                 "fake": False, "final": True}],
                     "additional_state": {"inspection_complete": True, "required_types": [], "transfers": []}}
                    if source else {"status": "committed", "transfer_kind": "kv", "metadata_valid": True,
                                    "fake": False, "aborted": False})}
                for rank in range(len(node["gpu_ids"]))
            ]
        evidence["kv_transfer"] = transfer
    else:
        evidence["ray"] = {"workers": [
            {"run_id": task["run_id"], "server_id": node["server_id"],
             "review_digest": task["review"]["digest"], "request_id": probe_id, "event": "model_forward",
             "model_digest": "f" * 64, "engine_request_id": "engine-ray-request",
             "node_identity": identities[node["server_id"]], "gpu_id": gpu,
             "worker_id": f"worker-{node['server_id']}-{gpu}", "ray_node_id": f"ray-{node['server_id']}"}
            for node in task["plan"]["nodes"] for gpu in node["gpu_ids"]
        ]}
    return evidence


class Adapter:
    def __init__(self):
        self.launched, self.stopped = [], []
        self.fail_launch = None
        self.fail_cleanup = False
        self.spoof = False

    def preflight(self, task, checked):
        assert checked["ready_for_review"]

    def launch(self, task, node):
        self.launched.append(node["server_id"])
        if node["server_id"] == self.fail_launch:
            raise TimeoutError("launch acknowledgement lost")

    def verify(self, task):
        if self.spoof:
            return {"passed": True}
        return simulated_evidence(task)

    def fence_and_stop(self, task, node):
        self.stopped.append(node["server_id"])
        if self.fail_cleanup:
            raise TimeoutError("node state unknown")
        return {"restored": True, "fenced": True, "run_id": task["run_id"], "server_id": node["server_id"]}


def test_transport_environment_change_invalidates_the_review(tmp_path, monkeypatch):
    service, servers, *_ = preflight_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr("pilot_infra.asset_service.AssetService.executor",
                        lambda _self, key: service.assets.executor(key))
    adapter = service.adapter = Adapter()
    value = plan()
    value["pd_transport"] = "ssh_tcp"
    for node in value["nodes"]:
        node["rdma_device"] = None
        servers[node["server_id"]]["connection"]["transport"] = "ssh"
    task = service.create(value)
    review = service.review(task["id"])
    assert review["review_digest"]
    monkeypatch.setattr("pilot_infra.distributed_service.render_environment", lambda _plan: {})
    with pytest.raises(ValueError, match="重新审阅"):
        service.start(task["id"], review["review_digest"])
    assert not adapter.launched and lock_count(service) == 0


def lock_count(service):
    with service.store.db() as db:
        return db.execute("SELECT COUNT(*) FROM locks").fetchone()[0]


def test_unknown_model_state_inventory_blocks_before_any_launch(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, simulated_state_inspector=False)
    adapter = service.adapter = Adapter()
    task = service.create(plan())
    review = service.review(task["id"])
    assert review["review_digest"]
    with pytest.raises(ValueError, match="额外状态"):
        service.start(task["id"], review["review_digest"])
    assert adapter.launched == [] and lock_count(service) == 0


def test_tampered_review_content_blocks_before_any_launch(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch)
    adapter = service.adapter = Adapter()
    task = service.create(plan())
    review = service.review(task["id"])
    changed = service.get(task["id"])
    changed["review"]["scope"]["nodes"][0]["pd_state_manifest"]["ranks"][0]["required_types"] = ["MAMBA"]
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(changed), task["id"]))
    with pytest.raises(ValueError, match="摘要不一致"):
        service.start(task["id"], review["review_digest"])
    assert adapter.launched == [] and lock_count(service) == 0


@pytest.mark.parametrize("mode", ["sglang_pd", "sglang_ray", "vllm_ray"])
def test_preflight_memory_fraction_matches_recipe_and_old_review_goes_stale(tmp_path, monkeypatch, mode):
    from pilot_infra.distributed_recipes import render_environment

    service, servers, _, _, images = preflight_fixture(tmp_path, monkeypatch)
    adapter = service.adapter = Adapter()
    raw = plan(mode)
    for node, image in zip(raw["nodes"], images, strict=True):
        servers[node["server_id"]]["policy"]["network_ports"] = list(node["ports"].values())
        if mode == "vllm_ray":
            image["engine"] = "vllm"
    fractions = []
    monkeypatch.setattr("pilot_infra.distributed_service.check_capacity",
                        lambda _observation, mini_plan, *_, **_kwargs: fractions.append(mini_plan["serving"]["mem_fraction_static"]))
    task = service.create(raw)
    assert "ray_gpu_memory_utilization" not in task["plan"]
    assert service.create(task["plan"])["plan_digest"] == task["plan_digest"]
    review = service.review(task["id"])
    assert review["review_digest"] and fractions == [0.18, 0.18]
    old_commands = render_commands(task["plan"])
    for role in (("prefill", "decode") if mode == "sglang_pd" else ("serve",)):
        for flag in (("--gpu-memory-utilization", "--max-num-seqs") if mode == "vllm_ray" else ("--mem-fraction-static",)):
            command = old_commands[role]
            index = command.index(flag)
            del command[index:index + 2]
    changed = service.get(task["id"])
    scope = changed["review"]["scope"]
    scope["commands_digest"] = digest({"commands": old_commands, "environment": render_environment(task["plan"])})
    changed["review"]["digest"] = digest(scope)
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(changed), task["id"]))
    with pytest.raises(ValueError, match="请重新审阅"):
        service.start(task["id"], changed["review"]["digest"])
    assert adapter.launched == [] and lock_count(service) == 0
    assert service.review(task["id"])["review_digest"] != changed["review"]["digest"]


@pytest.mark.parametrize("mode", ["sglang_ray", "vllm_ray"])
def test_ray_capacity_uses_cross_node_tensor_width_and_checks_each_local_gpu(tmp_path, monkeypatch, mode):
    service, servers, observations, models, images = preflight_fixture(tmp_path, monkeypatch)
    raw = {**plan(mode), "max_concurrency": 3}
    fraction = 0.25 if mode == "vllm_ray" else 0.18
    if mode == "vllm_ray":
        raw["ray_gpu_memory_utilization"] = fraction
    for node, model, image in zip(raw["nodes"], models, images, strict=True):
        servers[node["server_id"]]["policy"]["network_ports"] = list(node["ports"].values())
        model["manifest"]["files"][0]["bytes"] = 8 * 1024**3
        image["engine"] = "vllm" if mode == "vllm_ray" else "sglang"
    ready = service.preflight(raw)
    assert ready["ready_for_review"], ready["issues"]
    for node in ready["nodes"]:
        assert node["capacity_inputs"] == {"attention_tp_size": 2, "context_length": 512,
                                           "max_running_requests": 3, "mem_fraction_static": fraction}
    observations["node-1"]["gpus"][0]["free_mib"] = 2048
    blocked = service.preflight(raw)
    assert not blocked["ready_for_review"] and not blocked["nodes"][0]["issues"]
    assert any("GPU 1" in issue for issue in blocked["nodes"][1]["issues"])
    flags = ("--gpu-memory-utilization", "--max-num-seqs") if mode == "vllm_ray" else ("--mem-fraction-static", "--max-running-requests")
    argv = render_commands(raw)["serve"]
    for flag, value in zip(flags, [str(fraction), "3"], strict=True):
        assert argv.count(flag) == 1 and argv[argv.index(flag) + 1] == value


@pytest.mark.parametrize(("mode", "fraction"), [("sglang_pd", 0.7), ("sglang_ray", 0.7),
                         *(("vllm_ray", v) for v in (0, 1, True, -0.01, "0.3", float("nan"), float("inf")))])
def test_ray_gpu_memory_utilization_rejects_invalid_values_and_engines(mode, fraction):
    with pytest.raises(ValidationError):
        DistributedPlan.model_validate({**plan(mode), "ray_gpu_memory_utilization": fraction})


def test_tampered_plan_blocks_before_any_launch(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch)
    adapter = service.adapter = Adapter()
    task = service.create(plan())
    review = service.review(task["id"])
    changed = service.get(task["id"])
    changed["plan"]["served_model_name"] = "different-model"
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(changed), task["id"]))
    with pytest.raises(ValueError, match="拓扑与摘要不一致"):
        service.start(task["id"], review["review_digest"])
    assert adapter.launched == [] and lock_count(service) == 0


def evidence_task(mode):
    value = tcp_plan() if mode == "sglang_pd" else plan(mode)
    for node in value["nodes"]:
        node["gpu_ids"].append(node["gpu_ids"][0] + 2)
    reviewed = [{"server_id": node["server_id"], "node_identity": str(index) * 64,
                 "model_digest": "f" * 64, "image_digest": "sha256:" + "a" * 64}
                for index, node in enumerate(value["nodes"])]
    if mode == "sglang_pd":
        node = next(n for n in value["nodes"] if n["role"] == "prefill")
        row = next(n for n in reviewed if n["server_id"] == node["server_id"])
        row["pd_state_manifest"] = _fixture_pd_manifest(node, row)
    plan_digest = digest(value)
    scope = {"nodes": reviewed, "plan_digest": plan_digest}
    return {"plan": value, "run_id": "a" * 32, "acceptance_probe_id": "d" * 32,
            "plan_digest": plan_digest, "review": {"digest": digest(scope), "scope": scope}}


def test_parallel_pd_never_uses_legacy_all_rank_evidence():
    from pilot_infra.pd_evidence import PDEvidenceAccumulator

    task = evidence_task("sglang_pd")
    task["plan"]["pd_parallel"] = parallel_requirements()
    # Even an otherwise self-consistent old-style fixture is not acceptable.
    task["plan_digest"] = digest(task["plan"])
    task["review"]["scope"]["plan_digest"] = task["plan_digest"]
    task["review"]["digest"] = digest(task["review"]["scope"])
    evidence = simulated_evidence(task)
    assert not DistributedService.verified_evidence(task, evidence)
    with pytest.raises(ValueError, match="participating-rank"):
        PDEvidenceAccumulator(task)


def test_all_rank_receipts_do_not_establish_unequal_width_shard_transfers():
    from pilot_infra.pd_evidence import PDEvidenceAccumulator

    task = evidence_task("sglang_pd")
    task["plan"]["nodes"][1]["gpu_ids"].append(4)
    task["plan_digest"] = task["review"]["scope"]["plan_digest"] = digest(task["plan"])
    task["review"]["digest"] = digest(task["review"]["scope"])
    assert not DistributedService.verified_evidence(task, simulated_evidence(task))
    with pytest.raises(ValueError, match="KV head"):
        PDEvidenceAccumulator(task)


@pytest.mark.parametrize("defect", [
    "old_run", "old_review", "old_source", "request", "room", "return_code", "zero_bytes",
    "missing_rank", "duplicate_rank", "foreign_identity", "unstructured_log", "decode_failure",
    "missing_route", "wrong_route_request", "wrong_route_room", "duplicate_route", "old_route",
    "wrong_route_review", "wrong_route_node", "wrong_route_path", "missing_engine_id", "old_rank_review",
    "malformed_route_role", "all_routes_wrong_room", "old_probe", "different_marker_sources", "missing_marker_source",
    "inconsistent_engine_id", "missing_chunk", "failed_chunk", "skipped_chunk", "fake_chunk",
    "duplicate_chunk", "no_final_chunk", "wrong_total", "fake_commit", "invalid_metadata", "aborted_commit",
    "missing_gpu", "wrong_gpu", "duplicate_gpu", "boolean_gpu",
])
def test_pd_acceptance_rejects_uncorrelated_or_incomplete_transfer(defect):
    task = evidence_task("sglang_pd")
    evidence = simulated_evidence(task)
    assert DistributedService.verified_evidence(task, evidence)
    source = evidence["kv_transfer"]["source_evidence"]
    destination = evidence["kv_transfer"]["destination_evidence"]
    route = evidence["kv_transfer"]["route_evidence"]
    if defect == "old_run":
        evidence["run_id"] = "c" * 32
    elif defect == "old_review":
        evidence["review_digest"] = "c" * 64
    elif defect == "old_source":
        source[0]["run_id"] = "c" * 32
    elif defect == "request":
        destination[0]["request_id"] = "another-request"
    elif defect == "room":
        destination[0]["bootstrap_room"] += 1
    elif defect == "return_code":
        source[0]["return_code"] = 1
    elif defect == "zero_bytes":
        source[0]["bytes"] = 0
    elif defect == "missing_rank":
        source.pop()
    elif defect == "duplicate_rank":
        source[1]["rank"] = source[0]["rank"]
    elif defect == "foreign_identity":
        destination[0]["node_identity"] = "f" * 64
    elif defect == "unstructured_log":
        evidence["kv_transfer"]["source_evidence"] = "log line"
    elif defect == "decode_failure":
        destination[0]["status"] = "failed"
    elif defect == "missing_route":
        evidence["kv_transfer"].pop("route_evidence")
    elif defect == "wrong_route_request":
        route[0]["observed_marker"] = "other-probe"
    elif defect == "wrong_route_room":
        route[0]["bootstrap_room"] += 1
    elif defect == "duplicate_route":
        route[1] = copy.deepcopy(route[0])
    elif defect == "old_route":
        route[0]["run_id"] = "c" * 32
    elif defect == "wrong_route_review":
        route[0]["review_digest"] = "c" * 64
    elif defect == "wrong_route_node":
        route[0]["node_identity"] = "f" * 64
    elif defect == "wrong_route_path":
        route[0]["path"] = "/generate"
    elif defect == "missing_engine_id":
        source[0].pop("engine_request_id")
    elif defect == "old_rank_review":
        destination[0]["review_digest"] = "c" * 64
    elif defect == "malformed_route_role":
        route[0]["role"] = []
    elif defect == "all_routes_wrong_room":
        route[0]["bootstrap_room"] = route[1]["bootstrap_room"] = 124
    elif defect == "old_probe":
        old = "e" * 32
        evidence["http"]["request_id"] = evidence["kv_transfer"]["request_id"] = old
        for item in route:
            item["observed_marker"] = old
        for item in source + destination:
            item["request_id"] = old
    elif defect == "different_marker_sources":
        route[0]["marker_source"] = "x-request-id"
    elif defect == "missing_marker_source":
        route[0].pop("marker_source")
    elif defect == "inconsistent_engine_id":
        source[1]["engine_request_id"] = "other-engine-request"
    elif defect == "missing_chunk":
        source[0]["chunks"].pop(0)
    elif defect == "failed_chunk":
        source[0]["chunks"][0]["return_code"] = 1
    elif defect == "skipped_chunk":
        source[0]["chunks"][0]["skipped"] = True
    elif defect == "fake_chunk":
        source[0]["chunks"][0]["fake"] = True
    elif defect == "duplicate_chunk":
        source[0]["chunks"][1]["index"] = 0
    elif defect == "no_final_chunk":
        source[0]["chunks"][-1]["final"] = False
    elif defect == "wrong_total":
        source[0]["bytes"] += 1
    elif defect == "fake_commit":
        destination[0]["fake"] = True
    elif defect == "invalid_metadata":
        destination[0]["metadata_valid"] = False
    elif defect == "aborted_commit":
        destination[0]["aborted"] = True
    elif defect == "missing_gpu":
        source[0].pop("gpu_id")
    elif defect == "wrong_gpu":
        destination[0]["gpu_id"] = 99
    elif defect == "duplicate_gpu":
        source[1]["gpu_id"] = source[0]["gpu_id"]
    elif defect == "boolean_gpu":
        source[0]["gpu_id"] = True
    assert not DistributedService.verified_evidence(task, evidence)


def test_pd_acceptance_can_correlate_different_probe_and_engine_ids():
    task = evidence_task("sglang_pd")
    evidence = simulated_evidence(task)
    transfer = evidence["kv_transfer"]
    assert transfer["source_evidence"][0]["engine_request_id"] != evidence["http"]["request_id"]
    assert transfer["source_evidence"][0]["engine_request_id"] != transfer["destination_evidence"][0]["engine_request_id"]
    assert DistributedService.verified_evidence(task, evidence)


@pytest.mark.pilot_scenario("cross_node")
@pytest.mark.parametrize("explicit_transport", [True, False])
def test_legacy_mooncake_records_remain_readable_without_attesting_rdma(tmp_path, monkeypatch, explicit_transport):
    service, *_ = preflight_fixture(tmp_path, monkeypatch)
    service.adapter = Adapter()
    task = service.create(plan())
    if not explicit_transport:
        task["plan"].pop("pd_transport")
        task["plan_digest"] = digest(task["plan"])
        with service.store.db() as db:
            db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(task), task["id"]))
    task = service.review(task["id"])["task"]
    task.update(run_id="a" * 32, acceptance_probe_id="b" * 32, status="stopped")
    task["evidence"] = simulated_evidence(task)
    assert not service.verified_evidence(task, task["evidence"])
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(task), task["id"]))
    assert service.get(task["id"])["evidence"] == task["evidence"]
    result = service.inspect_for_agent({"task_id": task["id"], "run_id": task["run_id"]})
    assert result["integrity"] and not result["ready_for_execution"]
    assert result["formal_run"] == {"run_id": task["run_id"], "status": "stopped", "request_verified": False,
                                    "transfer_verification": {"status": "unconfirmed", "reason": "rdma_request_evidence_missing"}}


@pytest.mark.parametrize("defect", [
    "old_run", "old_review", "old_worker", "wrong_device", "foreign_identity", "duplicate_worker",
    "same_ray_node", "missing_worker", "other_probe", "old_worker_review", "no_model_forward",
    "different_model", "no_engine_request", "review_model_changed",
])
def test_ray_acceptance_rejects_stale_or_unmatched_model_workers(defect):
    task = evidence_task("sglang_ray")
    evidence = simulated_evidence(task)
    assert DistributedService.verified_evidence(task, evidence)
    workers = evidence["ray"]["workers"]
    if defect == "old_run":
        evidence["run_id"] = "c" * 32
    elif defect == "old_review":
        evidence["review_digest"] = "c" * 64
    elif defect == "old_worker":
        workers[0]["run_id"] = "c" * 32
    elif defect == "wrong_device":
        workers[0]["gpu_id"] = 99
    elif defect == "foreign_identity":
        workers[0]["node_identity"] = "f" * 64
    elif defect == "duplicate_worker":
        workers[1]["worker_id"] = workers[0]["worker_id"]
    elif defect == "same_ray_node":
        for worker in workers[2:]:
            worker["ray_node_id"] = workers[0]["ray_node_id"]
    elif defect == "missing_worker":
        workers.pop()
    elif defect == "other_probe":
        workers[0]["request_id"] = "other-probe"
    elif defect == "old_worker_review":
        workers[0]["review_digest"] = "c" * 64
    elif defect == "no_model_forward":
        workers[0]["event"] = "worker_started"
    elif defect == "different_model":
        workers[0]["model_digest"] = "e" * 64
    elif defect == "no_engine_request":
        workers[0].pop("engine_request_id")
    elif defect == "review_model_changed":
        task["review"]["scope"]["nodes"][0]["model_digest"] = "e" * 64
    assert not DistributedService.verified_evidence(task, evidence)


def test_old_acceptance_evidence_fails_start_and_releases_after_cleanup(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    class OldEvidenceAdapter(Adapter):
        def verify(self, task):
            evidence = simulated_evidence(task)
            evidence["run_id"] = "c" * 32
            return evidence
    adapter = service.adapter = OldEvidenceAdapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    result = service.start(task["id"], review["review_digest"])
    assert result["status"] == "failed" and result["restored"]
    assert adapter.stopped == ["node-1", "node-0"] and lock_count(service) == 0


def test_reviewed_start_reserves_both_nodes_and_stop_releases_locks(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    adapter = service.adapter = Adapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    assert review["review_digest"]
    running = service.start(task["id"], review["review_digest"])
    assert running["status"] == "running" and lock_count(service) == 6
    assert len(running["acceptance_probe_id"]) == 32 and running["acceptance_probe_id"] != running["run_id"]
    assert service.get(task["id"])["acceptance_probe_id"] == running["acceptance_probe_id"]
    assert adapter.launched == ["node-0", "node-1"]
    with pytest.raises(ValueError, match="待执行"):
        service.start(task["id"], review["review_digest"])
    assert service.stop(task["id"])["restored"]
    assert adapter.stopped == ["node-1", "node-0"] and lock_count(service) == 0


def test_live_pd_listener_snapshot_requires_complete_kernel_tables(tmp_path):
    from pilot_infra.distributed_probe import listening_ports

    ipv4, ipv6 = tmp_path / "tcp", tmp_path / "tcp6"
    header = "sl local_address rem_address st\n"
    ipv4.write_text(header + "0: 0100007F:7919 00000000:0000 0A\n1: 0100007F:0001 00000000:0000 01\n")
    ipv6.write_text(header + "0: " + "0" * 32 + ":791A " + "0" * 32 + ":0000 0A\n")
    assert listening_ports([ipv4, ipv6]) == {31001, 31002}
    ipv6.write_text(header + "partial table\n")
    assert listening_ports([ipv4, ipv6]) is None
    ipv6.unlink()
    assert listening_ports([ipv4, ipv6]) is None


def test_readonly_agent_site_check_is_bound_to_a_visible_pd_plan(tmp_path):
    infra = setup(tmp_path, machine_id="node-0")
    distributed = DistributedService(infra)
    task = distributed.create(plan(), session_id="original-root")
    query = {"task_id": task["id"], "check": "site_services"}
    result = infra.call_tool("distributed_probe", "original-root", "infra-lead", query)
    first, second = result["nodes"]
    assert result["scope"] == "site_services" and result["ready_for_execution"] is False
    assert first["server_id"] == "node-0" and first["ssh"] == "unsupported" and first["pins"] == "missing"
    assert first["endpoints"] == {"control": "unchecked", "observer": "unchecked"}
    assert second == {"server_id": "node-1", "role": "decode", "status": "unavailable"}
    assert "address" not in json.dumps(result) and distributed.get(task["id"]) == task
    for check in ("site_services", "resources"):
        with pytest.raises(ValueError, match="another session"):
            infra.call_tool("distributed_probe", "unrelated-root", "infra-lead", {**query, "check": check})
    with pytest.raises(ValidationError):
        infra.call_tool("distributed_probe", "original-root", "infra-lead", {**query, "server_id": "other"})


@pytest.mark.parametrize("change", ["none", "duplicate", "unreachable", "revision", "identity", "disabled"])
def test_live_pd_role_probe_reports_partial_results_without_mutation(tmp_path, change):
    from pilot_infra.distributed_probe import probe_plan

    topology = plan()
    nodes = topology["nodes"]
    recorded = {node["server_id"]: {"enabled": True, "revision": 1, "policy_revision": 1,
                "last_node_check": {"server_revision": 1, "node_identity": str(i + 1) * 64},
                "policy": {"approvable_gpu_ids": [0]}} for i, node in enumerate(nodes)}
    second = recorded["node-1"]
    if change == "duplicate":
        second["last_node_check"]["node_identity"] = "1" * 64
    if change == "disabled":
        second["enabled"] = False

    def exchange(server, command, request, timeout):
        assert command[:3] == ["python3", "-B", "-c"] and timeout == 90
        compile(command[3], "distributed-probe", "exec")
        assert set(request) == {"gpu_ids", "ports", "address", "rdma_devices", "storage"}
        identity = server["last_node_check"]["node_identity"]
        if request["gpu_ids"] == [1]:
            if change == "unreachable":
                raise OSError("private-host-and-account")
            if change == "revision":
                second["revision"] += 1
            if change == "identity":
                identity = "f" * 64
            assert change != "disabled"
        return {"node_identity": identity, "devices": [], "platform": "musa", "address_present": True,
                "rdma": None, "tcp_ports": {"api": "listening"}, "debug": "private-host-and-account"}

    service = SimpleNamespace(root=tmp_path, registry=SimpleNamespace(get=lambda sid: copy.deepcopy(recorded[sid])),
                              assets=SimpleNamespace(transport=SimpleNamespace(exchange=exchange)))
    task = {"id": "a" * 32, "plan": topology, "plan_digest": digest(topology)}
    report = probe_plan(service, task)
    first, peer = report["nodes"]
    assert first["status"] == "observed" and first["registered_identity_match"] and first["received_at"] > 0
    assert peer["status"] == {"none": "observed", "duplicate": "observed", "unreachable": "unavailable",
                              "revision": "registration_changed", "identity": "node_identity_changed",
                              "disabled": "disabled"}[change]
    assert report["distinct_nodes"] is (True if change == "none" else False if change == "duplicate" else None)
    assert report["ready_for_execution"] is False and "private-host-and-account" not in json.dumps(report)
    assert all(str(i + 1) * 64 not in json.dumps(report) for i in range(2))
    if peer["status"] == "observed":
        assert peer["missing_review_gpu_ids"] == [1]
    task["plan"]["title"] += "changed"
    with pytest.raises(ValueError, match="摘要"):
        probe_plan(service, task)


def test_launch_and_cleanup_follow_roles_even_if_plan_nodes_are_reversed(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    adapter = service.adapter = Adapter()
    value = tcp_plan()
    value["nodes"].reverse()
    task = service.create(value)
    review = service.review(task["id"])
    assert service.start(task["id"], review["review_digest"])["status"] == "running"
    assert adapter.launched == ["node-0", "node-1"]
    service.stop(task["id"])
    assert adapter.stopped == ["node-1", "node-0"]


def test_ray_head_precedes_worker_when_plan_order_is_reversed(tmp_path, monkeypatch):
    service, servers, *_ = preflight_fixture(tmp_path, monkeypatch)
    value = plan("sglang_ray")
    for node in value["nodes"]:
        servers[node["server_id"]]["policy"]["network_ports"] = list(node["ports"].values())
    value["nodes"].reverse()
    adapter = service.adapter = Adapter()
    task = service.create(value)
    review = service.review(task["id"])
    assert service.start(task["id"], review["review_digest"])["status"] == "running"
    assert adapter.launched == ["node-0", "node-1"]
    service.stop(task["id"])
    assert adapter.stopped == ["node-1", "node-0"]


def test_expiry_during_acceptance_cleans_instead_of_reporting_running(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    class ExpiringAdapter(Adapter):
        def verify(self, task):
            evidence = super().verify(task)
            service.clock = lambda: task["deadline"]
            return evidence
    adapter = service.adapter = ExpiringAdapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    result = service.start(task["id"], review["review_digest"])
    assert result["status"] == "failed" and result["restored"]
    assert result["error_type"] == "TimeoutError"
    assert adapter.stopped == ["node-1", "node-0"] and lock_count(service) == 0


def test_lost_launch_ack_and_unknown_cleanup_keep_all_locks_until_confirmed(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    adapter = service.adapter = Adapter()
    adapter.fail_launch, adapter.fail_cleanup = "node-1", True
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    value = service.start(task["id"], review["review_digest"])
    assert value["status"] == "unknown" and lock_count(service) == 6
    assert value["started_nodes"] == ["node-0", "node-1"]
    adapter.fail_cleanup = False
    assert service.stop(task["id"])["status"] == "failed"
    assert lock_count(service) == 0


def test_recovery_fences_even_unsubmitted_nodes_before_releasing_locks(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    entered, resume = threading.Event(), threading.Event()
    class FencedAdapter(Adapter):
        def __init__(self):
            super().__init__()
            self.fenced, self.effects = set(), []

        def launch(self, task, node):
            entered.set()
            assert resume.wait(timeout=10)
            if node["server_id"] in self.fenced:
                raise ValueError("original run fenced")
            self.effects.append(node["server_id"])

        def fence_and_stop(self, task, node):
            self.fenced.add(node["server_id"])
            return super().fence_and_stop(task, node)

    adapter = service.adapter = FencedAdapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(service.start, task["id"], review["review_digest"])
        assert entered.wait(timeout=10)
        assert lock_count(service) == 6
        recovered = service.recover(task["id"])
        assert recovered["status"] == "failed" and recovered["restored"]
        assert adapter.fenced == {"node-0", "node-1"} and lock_count(service) == 0
        resume.set()
        assert pending.result(timeout=10)["status"] == "failed"
    assert not adapter.effects


def test_recovery_keeps_locks_when_fencing_is_unconfirmed(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    class UnconfirmedAdapter(Adapter):
        def fence_and_stop(self, task, node):
            return {"restored": True, "fenced": False}
    adapter = service.adapter = UnconfirmedAdapter()
    adapter.fail_launch = "node-1"
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    assert service.start(task["id"], review["review_digest"])["status"] == "unknown"
    assert service.recover(task["id"])["status"] == "unknown"
    assert lock_count(service) == 6
    service.adapter = Adapter()
    assert service.recover(task["id"])["status"] == "failed"
    assert lock_count(service) == 0


def test_foreign_run_cleanup_receipt_cannot_release_reservations(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    class ForeignReceiptAdapter(Adapter):
        def fence_and_stop(self, task, node):
            return {"restored": True, "fenced": True, "run_id": "other", "server_id": node["server_id"]}
    adapter = service.adapter = ForeignReceiptAdapter()
    adapter.fail_launch = "node-1"
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    assert service.start(task["id"], review["review_digest"])["status"] == "unknown"
    assert lock_count(service) == 6
    service.adapter = Adapter()
    assert service.recover(task["id"])["status"] == "failed"
    assert lock_count(service) == 0


def test_recovery_takes_over_interrupted_stopping_without_replaying(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    adapter = service.adapter = Adapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    running = service.start(task["id"], review["review_digest"])
    running.update(status="stopping", stop_id="interrupted", stop_failed=False)
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(running), task["id"]))
    adapter.fail_cleanup = True
    assert service.recover(task["id"])["status"] == "unknown" and lock_count(service) == 6
    adapter.fail_cleanup = False
    result = service.recover(task["id"])
    assert result["status"] == "stopped" and result["restored"] and lock_count(service) == 0
    assert adapter.launched == ["node-0", "node-1"]


def test_failed_start_recovery_remains_failed_after_cleanup_retry(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    adapter = service.adapter = Adapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    running = service.start(task["id"], review["review_digest"])
    running.update(status="starting", error=None)
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(running), task["id"]))
    adapter.fail_cleanup = True
    assert service.recover(task["id"])["status"] == "unknown"
    adapter.fail_cleanup = False
    assert service.stop(task["id"])["status"] == "failed"
    assert lock_count(service) == 0


def test_spoofed_success_or_changed_scope_never_leaves_a_running_service(tmp_path, monkeypatch):
    service, servers, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    adapter = service.adapter = Adapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    servers["node-1"]["revision"] += 1
    with pytest.raises(ValueError, match="重新审阅"):
        service.start(task["id"], review["review_digest"])
    assert not adapter.launched and lock_count(service) == 0
    servers["node-1"]["revision"] -= 1
    adapter.spoof = True
    value = service.start(task["id"], review["review_digest"])
    assert value["status"] == "failed" and value["restored"] and lock_count(service) == 0


def test_asset_path_or_recipe_change_requires_new_review(tmp_path, monkeypatch):
    service, _, _, models, images = preflight_fixture(tmp_path, monkeypatch)
    adapter = service.adapter = Adapter()
    task = service.create(plan())
    review = service.review(task["id"])
    models[1]["path"] = "/data/different-location"
    with pytest.raises(ValueError, match="重新审阅"):
        service.start(task["id"], review["review_digest"])
    models[1]["path"] = "/data/model"
    images[0]["stack_recipe"]["model_types"].append("other")
    with pytest.raises(ValueError, match="重新审阅"):
        service.start(task["id"], review["review_digest"])
    assert not adapter.launched and lock_count(service) == 0


def test_active_or_uncertain_cross_node_run_keeps_both_nodes_assets_immutable(tmp_path, monkeypatch):
    from pilot_infra.asset_service import AssetService
    from tests.test_fleet_assets import model_request, recipe

    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    adapter = service.adapter = Adapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    assert service.start(task["id"], review["review_digest"])["status"] == "running"
    assets = AssetService(tmp_path)
    for asset_id in ("model-0", "image-0", "model-1", "image-1"):
        with pytest.raises(ValueError, match="跨机任务"):
            assets.require_not_in_use(asset_id)
        with pytest.raises(ValueError, match="跨机任务"), assets.idle_assets([asset_id]):
            pytest.fail("active asset must not be edited")
    assets.require_not_in_use("unrelated")
    edit = model_request("node-0")
    edit["asset_id"] = "model-0"
    with pytest.raises(ValueError, match="跨机任务"):
        assets.save(edit)
    with assets.registry.db() as db:
        db.execute("INSERT INTO fleet_assets VALUES(?,?,?)", (
            "image-0", 1, json.dumps({"asset_id": "image-0", "stack_id": "sglang-musa"})
        ))
    with pytest.raises(ValueError, match="跨机任务"):
        assets.prepare({"asset_id": "image-0", "expected_revision": 1, "request_id": "prepare-image"})
    with pytest.raises(ValueError, match="跨机任务"):
        assets.save_stack({"expected_revision": 0, "recipe": recipe()})
    adapter.fail_cleanup = True
    assert service.stop(task["id"])["status"] == "unknown"
    with pytest.raises(ValueError, match="跨机任务"):
        assets.require_not_in_use("model-0")
    adapter.fail_cleanup = False
    assert service.recover(task["id"])["restored"]
    with assets.idle_assets(["model-0", "image-1"]):
        pass


def test_asset_edit_between_preflight_and_claim_invalidates_review(tmp_path, monkeypatch):
    from pilot_infra.asset_service import AssetService

    service, _, _, models, _ = preflight_fixture(tmp_path, monkeypatch)
    checked = threading.Event()

    class PausingAdapter(Adapter):
        def preflight(self, task, result):
            super().preflight(task, result)
            checked.set()

    adapter = service.adapter = PausingAdapter()
    task = service.create(plan())
    review = service.review(task["id"])
    with ThreadPoolExecutor(max_workers=1) as pool:
        with AssetService(tmp_path).idle_assets(["model-0"]):
            pending = pool.submit(service.start, task["id"], review["review_digest"])
            assert checked.wait(timeout=10)
            models[0]["path"] = "/data/changed-during-admission"
        with pytest.raises(ValueError, match="重新审阅"):
            pending.result(timeout=10)
    assert not adapter.launched and lock_count(service) == 0


def test_unconfigured_runtime_cannot_reserve_or_start(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch)
    task = service.create(plan())
    review = service.review(task["id"])
    with pytest.raises(ValueError, match="执行器尚未接入"):
        service.start(task["id"], review["review_digest"])
    assert service.get(task["id"])["status"] == "draft" and lock_count(service) == 0


def test_owner_api_requires_review_digest_and_configured_site_to_start(tmp_path):
    infra = setup(tmp_path)
    with pytest.raises(ValueError, match="Owner"):
        infra.dispatch("infra-distributed-create", "", "infra-lead", plan())
    task = infra.dispatch("infra-distributed-create", "", "owner", plan())
    assert infra.dispatch("infra-distributed-view", "", "owner", {"task_id": task["id"]})["status"] == "draft"
    target = {"task_id": task["id"], "expected_digest": "0" * 64}
    with pytest.raises(ValueError, match="Owner"):
        infra.dispatch("infra-distributed-start", "", "infra-lead", target)
    with pytest.raises(ValidationError, match="expected_digest"):
        infra.dispatch("infra-distributed-start", "", "owner", {"task_id": task["id"]})
    with pytest.raises(ValueError, match="执行器尚未接入"):
        infra.dispatch("infra-distributed-start", "", "owner", target)
    assert infra.dispatch("infra-distributed-view", "", "owner", {"task_id": task["id"]})["status"] == "draft"
    assert lock_count(infra) == 0


def test_concurrent_start_admits_only_one_coordinator(tmp_path, monkeypatch):
    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    barrier = threading.Barrier(2)
    class CompetingAdapter(Adapter):
        def preflight(self, task, checked):
            barrier.wait(timeout=10)
    adapter = service.adapter = CompetingAdapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])

    def run():
        try:
            return service.start(task["id"], review["review_digest"])["status"]
        except ValueError:
            return "rejected"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: run(), range(2)))
    assert sorted(results) == ["rejected", "running"]
    assert adapter.launched == ["node-0", "node-1"] and lock_count(service) == 6
