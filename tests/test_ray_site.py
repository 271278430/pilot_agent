import copy
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra.distributed_contracts import DistributedPlan
from pilot_infra.distributed_recipes import render_commands
from pilot_infra.distributed_service import DistributedService
from pilot_infra.ray_node import checked_network, container_args
from pilot_infra.ray_site import RaySiteAdapter, source_digests
from tests.test_distributed_planning import plan, preflight_fixture

SITE = {"network_id": "b" * 25, "head_address": "10.40.0.3", "worker_address": "10.40.0.4"}


def test_network_registration_binds_isolation_members_and_container_addresses():
    info = {"Id": SITE["network_id"], "Name": "pilot", "Scope": "swarm", "Driver": "overlay", "Internal": True,
            "Attachable": True, "Ingress": False, "Options": {"encrypted": ""}, "IPAM": {"Config": [{"Subnet": "10.40.0.0/24"}]},
            "Labels": {"pilot.ray.members": "a,b"}, "Containers": {"lb-pilot": {"Name": "pilot-endpoint"}}}
    checked_network(info, SITE, ["b", "a"])
    for change in ({"Internal": False}, {"Options": {}}, {"Labels": {}}, {"Containers": {"unrelated": {"Name": "shared"}}},
                   {"IPAM": {"Config": [{"Subnet": "10.10.0.0/24"}]}}):
        with pytest.raises(ValueError):
            checked_network({**info, **change}, SITE, ["b", "a"])
    with pytest.raises(ValueError):
        DistributedPlan.model_validate({**plan("vllm_ray"), "ray_site": {**SITE, "head_address": "8.8.8.8"}})
    data = {"limits": {"cpu_cores": 2, "memory_gib": 4.5}, "model_path": "/models/bound", "site": SITE,
            "image_digest": "sha256:" + "f" * 64, "deadline": 100, "bootstrap": "trusted"}
    argv = container_args(data, "owned", "GPU-uuid", {"pilot.ray.task": "bound"}, {"address": SITE["worker_address"]},
                          SimpleNamespace(LEASE_SUPERVISOR="lease"))
    assert argv[0] == "create" and "--privileged" not in argv and "--publish" not in argv
    assert argv[argv.index("--network") + 1] == SITE["network_id"]
    assert argv[argv.index("--gpus") + 1] == "device=GPU-uuid" and "--read-only" in argv
    assert argv[argv.index("--memory") + 1] == str(int(4.5 * 1024**3))
    assert argv[argv.index("--mount") + 1] == "type=bind,src=/models/bound,dst=/model,readonly"


@pytest.mark.pilot_scenario
def test_managed_ray_review_run_and_restore_through_normal_service(tmp_path, monkeypatch):
    service, servers, observations, models, images = preflight_fixture(tmp_path, monkeypatch, simulated_state_inspector=False)
    raw = {**plan("vllm_ray"), "ray_site": dict(SITE), "ray_gpu_memory_utilization": 0.4, "max_concurrency": 4}
    commands = render_commands(raw)
    assert SITE["head_address"] in commands["head"] and SITE["worker_address"] in commands["worker"]
    assert commands["serve"][commands["serve"].index("--worker-cls") + 1] == "pilot_ray_worker.PilotWorker"
    executors = {key: service.assets.executor(key) for key in servers}
    service.assets.executor = lambda key, cleanup=False: executors[key]
    monkeypatch.setattr("pilot_infra.asset_service.AssetService.executor", lambda self, key, cleanup=False: executors[key])
    for index, (node, image) in enumerate(zip(raw["nodes"], images, strict=True)):
        key = node["server_id"]
        servers[key].update(connection={"transport": "ssh", "target": {"fingerprint": "SHA256:" + "A" * 43}})
        servers[key]["policy"]["network_ports"] = list(node["ports"].values())
        executors[key].update(server_id=key, platform="cuda")
        observations[key]["accelerator_platform"] = "cuda"
        observations[key]["gpus"][0].update(platform="cuda", uuid=f"GPU-00000000-0000-0000-0000-{index:012d}")
        image.update(engine="vllm", platform="cuda")
        image["environment"].update(packages={"vllm": "0.10.2"}, modules={"ray": True, "vllm": True},
                                    cli_checks={"vllm_server_help": True, "ray_start_help": True},
                                    cli_diagnostics={"vllm_server_help": {"status": "ok",
                                        "available_flags": sorted(a for a in commands["serve"] if a.startswith("--"))}})
    events, receipts = [], {}

    def exchange(self, server, executor, data, timeout=50):
        key = server["id"]
        action = data["action"]
        events.append((key, action))
        if action == "inspect":
            return {"gpu_uuid": observations[key]["gpus"][0]["uuid"], "network_id": SITE["network_id"]}
        if action == "launch":
            cfg = data["config"]
            assert cfg["ray"] == commands[data["role"]] and cfg["deadline"] == data["deadline"]
            assert bool(cfg["serve"]) == (data["role"] == "head")
            if cfg["serve"]:
                for flag, value in (("--gpu-memory-utilization", "0.4"), ("--max-num-seqs", "4")):
                    assert cfg["serve"].count(flag) == 1 and cfg["serve"][cfg["serve"].index(flag) + 1] == value
            assert source_digests().keys() == {"ray_node", "ray_bootstrap", "ray_worker_probe", "ray_site"}
            receipts[key] = {**cfg["binding"], "gpu_uuid": data["gpu_uuid"], "rank": int(data["role"] == "worker"),
                    "bundle_index": int(data["role"] == "worker"), "container_id": "c" * 64, "host_gpu_pid": 1234,
                    "event": "model_forward", "scheduled_tokens": 12, "pid": 512, "worker_id": "worker-" + key,
                    "ray_node_id": "ray-" + key, "placement_group_id": "f" * 18, "engine_request_id": "cmpl-" + cfg["binding"]["request_id"] + "-0"}
            return {"container_id": "c" * 64}
        if action == "probe":
            probe = data["probe"]
            return {"request_id": probe["request"], "engine_response_id": "cmpl-" + probe["request"], "status": 200, "model": probe["model"],
                    "path": "/v1/completions", "output": "4", "prompt_tokens": 12, "completion_tokens": 1}
        if action == "collect":
            return [receipts[key]]
        assert action in {"fence", "settle"}
        return {"fenced": True, "restored": action == "settle", "run_id": data["scope"]["run_id"]}

    monkeypatch.setattr(RaySiteAdapter, "exchange", exchange)
    for model in models:
        model["manifest"]["digest"] = model["manifest_digest"]
    catalog = [{"server_id": item["server_id"], "kind": kind, "asset_id": item["id"], "status": "ready", "revision": 1,
                "prepared": {"manifest": item["manifest"]} if kind == "model" else {"digest": item["digest"]}}
               for kind, group in (("model", models), ("image", images)) for item in group]
    service.assets.rows = lambda _: catalog
    service.assets.projected = lambda: (models, images)
    service.registry.catalog = lambda: list(servers.values())
    query = {"model_asset": "model-0", "context_length": 512, "concurrency": 4}

    def advice(**filters):
        reply = service.readiness({**query, **filters})
        assert not reply["ready_for_execution"] and not events
        assert not any(value in json.dumps(reply) for value in (*SITE.values(), "private-ray-draft", "private-session", "hidden-operator-name"))
        return reply["deployment_advice"]

    def ray_choices(result):
        return [option for option in [result["preferred"], *result["alternatives"]] if option and option["topology"] == "vllm_ray"]

    private = service.create({**raw, "request_id": "private-ray-draft", "title": "private-ray-draft"}, session_id="private-session")
    service.create({**plan("vllm_ray"), "request_id": "unconfigured-ray", "max_concurrency": 4})
    absent = advice()
    assert not ray_choices(absent) and "prepare_ray_site" in absent["blocking_checks"]
    assert private["id"] not in json.dumps(absent)
    images[1]["environment"]["modules"]["ray"] = False
    assert "prepare_ray_site" not in advice()["blocking_checks"]
    images[1]["environment"]["modules"]["ray"] = True
    raw["title"] = "hidden-operator-name"
    task = service.create(raw)
    for key in ("node-0:port:31002", "node-1:gpu:1", "ray-network:" + SITE["network_id"]):
        with service.store.db() as db:
            db.execute("INSERT INTO locks VALUES(?,?)", (key, "unrelated-owner"))
        reserved = advice()
        assert not ray_choices(reserved) and "wait_ray_reservation" in reserved["blocking_checks"]
        assert "unrelated-owner" not in json.dumps(reserved)
        with service.store.db() as db:
            db.execute("DELETE FROM locks WHERE resource=?", (key,))
    observations["node-0"]["gpu_processes"] = [{"gpu_uuid": observations["node-0"]["gpus"][0]["uuid"]}]
    busy = advice()
    assert not ray_choices(busy) and "wait_for_idle_gpus" in busy["blocking_checks"]
    observations["node-0"]["gpu_processes"] = []
    gpu = observations["node-1"]["gpus"][0]
    uuid = gpu["uuid"]
    gpu["uuid"] = observations["node-0"]["gpus"][0]["uuid"]
    assert not ray_choices(advice()) and not service.preflight(raw)["ready_for_review"]
    gpu["uuid"] = uuid
    servers["node-0"]["policy"]["network_ports"].remove(31002)
    denied = advice()
    assert not ray_choices(denied) and "inspect_ray_draft" in denied["blocking_checks"]
    servers["node-0"]["policy"]["network_ports"].append(31002)
    for filters in ({"context_length": 1024}, {"concurrency": 5}, {"server_ids": ["node-0"]}, {"pd_transport": "rdma"}):
        assert not ray_choices(advice(**filters))
    selected, = ray_choices(advice())
    assert selected["source_task_id"] == task["id"] and selected["static_review_passed"] and not selected["ready_for_execution"]
    assert selected["required_checks"] == ["review_ray_site"] and selected["mem_fraction_static"] == 0.4
    assert [r["role"] for r in selected["nodes"]] == ["head", "worker"]
    assert all(set(row) == {"model_asset", "image_asset", "gpu_ids", "server_id", "role"} for row in selected["nodes"])
    larger = service.create({**raw, "request_id": "larger-ray", "context_length": 1024, "ray_gpu_memory_utilization": 0.6})
    assert [row["source_task_id"] for row in ray_choices(advice())] == [task["id"], larger["id"]]
    assert "ray_model_run" not in service.inspect_for_agent({"task_id": task["id"]})
    assert not events
    review = service.review(selected["source_task_id"])
    assert review["preflight"]["ready_for_execution"], review["preflight"]["issues"]
    capacity = service.inspect_for_agent({"task_id": task["id"]})["ray_capacity"]
    assert capacity == {"attention_tp_size": 2, "context_length": 512, "max_running_requests": 4, "mem_fraction_static": 0.4}
    assert all(row["capacity_inputs"] == capacity for row in review["task"]["review"]["scope"]["nodes"])
    running = service.start(task["id"], review["review_digest"])
    assert running["status"] == "running", (running.get("error"), running.get("cleanup_errors"))
    assert running["execution_backend"] == "vllm_ray_cuda_v1"
    summary = service.inspect_for_agent({"task_id": task["id"]})["ray_model_run"]
    assert summary == {"run_id": running["run_id"], "request_id": running["acceptance_probe_id"], "restored": False,
                       "prompt_tokens": 12, "completion_tokens": 1, "workers": [
                           {"rank": i, "server_id": n["server_id"], "gpu_id": n["gpu_ids"][0], "bundle_index": i,
                            "scheduled_tokens": 12} for i, n in enumerate(raw["nodes"])]}
    assert sum(a == "launch" for _, a in events) == 2 and sum(a == "probe" for _, a in events) == 1
    for change in ({"gpu_uuid": "wrong"}, {"placement_group_id": "a" * 18}, {"rank": 1}, {"engine_request_id": "wrong"}):
        evidence = copy.deepcopy(running["evidence"])
        evidence["ray"]["workers"][0].update(change)
        assert not DistributedService.verified_evidence(running, evidence)
    monkeypatch.setattr("pilot_infra.distributed_service.DistributedService", lambda infra: service)
    stopped = service.infra.dispatch("infra-distributed-stop", "", "owner", {"task_id": task["id"]})
    assert stopped["restored"] and stopped["status"] == "stopped"
    assert service.inspect_for_agent({"task_id": task["id"]})["ray_model_run"] == {**summary, "restored": True}
    assert events[-4:] == [("node-1", "fence"), ("node-0", "fence"), ("node-1", "settle"), ("node-0", "settle")]
    assert service.infra.dispatch("infra-distributed-recover", "", "owner", {"task_id": task["id"]}) == stopped


def test_ray_compiled_dag_records_only_completed_model_runner_forward(tmp_path, monkeypatch):
    class Runner:
        def execute_model(self, schedule):
            if getattr(schedule, "error", False):
                raise ValueError("forward failed")
            return "forward output"
    class Worker:
        rank = 1
        def init_device(self):
            self.model_runner = Runner()
            return "device initialized"
    ctx = SimpleNamespace(get_node_id=lambda: "node", get_actor_id=lambda: "actor")
    group = SimpleNamespace(id=SimpleNamespace(hex=lambda: "a" * 32))
    sync = []
    for name, module in {"torch": SimpleNamespace(cuda=SimpleNamespace(synchronize=lambda: sync.append(True))),
        "ray": SimpleNamespace(get_runtime_context=lambda: ctx), "ray.util": SimpleNamespace(get_current_placement_group=lambda: group,
        placement_group_table=lambda g: {"bundles_to_node_id": {0: "other", 1: "node"}}),
        "vllm.v1.worker.gpu_worker": SimpleNamespace(Worker=Worker),
        "vllm.v1.worker.gpu_model_runner": SimpleNamespace(GPUModelRunner=Runner)}.items():
        monkeypatch.setitem(sys.modules, name, module)
    file = Path(__file__).parents[1] / "src/pilot_infra/ray_worker_probe.py"
    spec = importlib.util.spec_from_file_location("pilot_test_ray_worker", file)
    runtime = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runtime)
    monkeypatch.setattr(runtime, "Path", lambda p: tmp_path / Path(p).name)
    monkeypatch.setattr(runtime, "device_uuid", lambda: "GPU-from-CUDA")
    (tmp_path / "binding.json").write_text(json.dumps({"request_id": "nonce"}))
    worker = runtime.PilotWorker()
    assert worker.init_device() == "device initialized"
    forward = worker.model_runner.execute_model
    assert forward(SimpleNamespace(num_scheduled_tokens={"cmpl-other-0": 10})) == "forward output"
    sample = {"cmpl-nonce-0": 12}
    with pytest.raises(ValueError, match="forward failed"):
        forward(SimpleNamespace(num_scheduled_tokens=sample, error=True))
    receipt = tmp_path / "forward-1.json"
    assert not sync and not receipt.exists()
    assert forward(SimpleNamespace(num_scheduled_tokens=sample)) == "forward output"
    assert forward(SimpleNamespace(num_scheduled_tokens=sample)) == "forward output"
    row = json.loads(receipt.read_text())
    assert sync == [True] and row["gpu_uuid"] == "GPU-from-CUDA" and row["scheduled_tokens"] == 12
    assert row["rank"] == row["bundle_index"] == 1 and row["ray_node_id"] == "node" and row["worker_id"] == "actor"
