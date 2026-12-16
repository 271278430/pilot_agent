import base64
import copy
import hashlib
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
from types import SimpleNamespace

import pytest

from pilot_infra import ray_online
from pilot_infra.distributed_contracts import DistributedPlan
from pilot_infra.distributed_recipes import render_commands
from pilot_infra.distributed_service import DistributedService
from pilot_infra.ray_node import HEALTH, PROBE, checked_network, completion_receipt, container_args
from pilot_infra.ray_site import RaySiteAdapter, source_digests
from tests.test_distributed_planning import plan, preflight_fixture

SITE = {"network_id": "b" * 25, "head_address": "10.40.0.3", "worker_address": "10.40.0.4"}


@contextmanager
def loopback_endpoint(answer="4", prompt_tokens=12):
    calls, faults = [], []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            calls.append((self.path, None))
            self.send_response(200 if self.path == "/health" else 404)
            self.end_headers()

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            nonce = self.headers["X-Request-Id"]
            calls.append((self.path, payload))
            choice = {"text": "4", "index": 0, "finish_reason": "stop", "stop_reason": None}
            body = {"id": "cmpl-" + nonce, "model": payload["model"], "object": "text_completion", "choices": [choice],
                    "usage": {"prompt_tokens": 12, "completion_tokens": 1, "total_tokens": 13}}
            chat = self.path == "/v1/chat/completions"
            if chat:
                assert payload["chat_template_kwargs"] == {"enable_thinking": False} and "prompt" not in payload
                choice["message"] = {"role": "assistant", "content": choice.pop("text")}
                body.update(id="chatcmpl-" + nonce, object="chat.completion")
            body["usage"].update(prompt_tokens=prompt_tokens, total_tokens=prompt_tokens + 1)
            metadata = {"request_id_header": nonce, "status": 200, "type": "application/json"}
            if payload.get("stream"):
                if chat:
                    choice.pop("message")
                    choice["delta"] = {"content": answer}
                    body["object"] = "chat.completion.chunk"
                else:
                    choice["text"] = answer
                metadata["type"] = "text/event-stream"
                metadata["wire"] = b"data: " + json.dumps(body).encode() + b"\n\ndata: [DONE]\n\n"
                if payload.get("prompt") == "prefix-check":
                    before = {**body, "choices": [{**choice, "text": "蓝", "finish_reason": None}], "usage": None}
                    tail = {**body, "choices": [{**choice, "text": "天"}], "usage": {"prompt_tokens": 12, "completion_tokens": 2, "total_tokens": 14}}
                    metadata["first"] = b"data: " + json.dumps(before).encode() + b"\n\n"
                    metadata["wire"] = metadata["first"] + b"data: " + json.dumps(tail).encode() + b"\n\ndata: [DONE]\n\n"
            for change in faults:
                change(body, choice, metadata)
            if metadata.get("disconnect"):
                self.close_connection = True
                return
            wire = metadata.get("wire", json.dumps(body).encode())
            self.send_response(metadata["status"])
            self.send_header("Content-Type", metadata["type"])
            if metadata["request_id_header"] is not None:
                self.send_header("X-Request-Id", metadata["request_id_header"])
            self.send_header("Content-Length", str(metadata.get("length", len(wire))))
            self.end_headers()
            if first := metadata.get("first"):
                self.wfile.write(first)
                self.wfile.flush()
                if not metadata["prefix_gate"].wait(6):
                    return
                wire = wire[len(first):]
            self.wfile.write(wire[:65537])

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
    thread.start()
    try:
        yield server.server_port, calls, faults
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


@pytest.fixture
def loopback_vllm():
    with loopback_endpoint() as endpoint:
        yield endpoint


def execute_probe(code, probe):
    result = subprocess.run([sys.executable, "-I", "-B", "-c", code, json.dumps(probe)], capture_output=True,
                            check=True, text=True, timeout=12)
    return json.loads(result.stdout)


def test_network_registration_binds_isolation_members_and_container_addresses():
    from pilot_infra import fleet_worker
    from pilot_infra.ray_site import source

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
    data["vllm_uuid_compat"] = source("vllm_compat")
    argv = container_args(data, "owned", "GPU-uuid", {"pilot.ray.task": "bound"}, {"address": SITE["worker_address"]}, fleet_worker)
    assert argv.index(data["vllm_uuid_compat"]) < argv.index(data["bootstrap"])
    assert argv[0] == "create" and "--privileged" not in argv and "--publish" not in argv
    assert argv[argv.index("--network") + 1] == SITE["network_id"]
    assert argv[argv.index("--gpus") + 1] == "device=GPU-uuid" and "--read-only" in argv
    assert argv[argv.index("--memory") + 1] == str(int(4.5 * 1024**3))
    assert argv[argv.index("--mount") + 1] == "type=bind,src=/models/bound,dst=/model,readonly"


def managed_ray_site(tmp_path, monkeypatch, loopback_vllm, online=True, *, chat=False, manifest=None, extra_devices=False):
    service, servers, observations, models, images = preflight_fixture(tmp_path, monkeypatch, simulated_state_inspector=False)
    raw = {**plan("vllm_ray"), "ray_site": dict(SITE), "ray_gpu_memory_utilization": 0.4, "max_concurrency": 4, "ray_online_serving": online}
    port, http_calls, faults = loopback_vllm
    next(n for n in raw["nodes"] if n["role"] == "head")["ports"]["api"] = port
    if chat:
        raw["ray_online_protocol"] = "ray-chat-sse-v1"
    commands = render_commands(raw)
    assert SITE["head_address"] in commands["head"] and SITE["worker_address"] in commands["worker"]
    assert commands["serve"][commands["serve"].index("--worker-cls") + 1] == "pilot_ray_worker.PilotWorker"
    executors = {key: service.assets.executor(key) for key in servers}
    service.assets.executor = lambda key, cleanup=False: executors[key]
    monkeypatch.setattr("pilot_infra.asset_service.AssetService.executor", lambda self, key, cleanup=False: executors[key])
    for index, (node, image) in enumerate(zip(raw["nodes"], images, strict=True)):
        key = node["server_id"]
        if extra_devices:
            node["gpu_ids"] = [index + 8]
            observations[key]["gpus"][0]["index"] = index + 8
            servers[key]["policy"]["approvable_gpu_ids"] = list(node["gpu_ids"])
            node["ports"] = {k: p if k == "api" else p + 400 for k, p in node["ports"].items()}
        servers[key].update(connection={"transport": "ssh", "target": {"fingerprint": "SHA256:" + "A" * 43}})
        servers[key]["policy"]["network_ports"] = list(node["ports"].values())
        executors[key].update(server_id=key, platform="cuda", enabled=True)
        observations[key]["accelerator_platform"] = "cuda"
        observations[key]["gpus"][0].update(platform="cuda", uuid=f"GPU-00000000-0000-0000-0000-{index:012d}")
        image.update(engine="vllm", platform="cuda")
        image["environment"].update(packages={"vllm": "0.10.2"}, modules={"ray": True, "vllm": True},
                                    cli_checks={"vllm_server_help": True, "ray_start_help": True},
                                    cli_diagnostics={"vllm_server_help": {"status": "ok",
                                        "available_flags": sorted(a for a in commands["serve"] if a.startswith("--"))}})
    commands = render_commands(raw)
    events, receipts = [], {}
    configs, streams, loss = {}, [], {"generate": True}
    calls_by_network = {SITE["network_id"]: http_calls}
    commands_by_network = {SITE["network_id"]: commands}
    if sys.platform == "win32":
        monkeypatch.setitem(sys.modules, "fcntl", SimpleNamespace(LOCK_EX=1, flock=lambda *_: None))

    def exchange(self, server, executor, data, timeout=50):
        key = server["id"]
        action = data["action"]
        events.append((key, action))
        if action == "inspect":
            device = next(gpu for gpu in observations[key]["gpus"] if gpu["index"] == data["gpu_id"])
            return {"gpu_uuid": device["uuid"], "network_id": data["site"]["network_id"],
                    **({"online_protocol": data["online_protocol"]} if data.get("online") else {})}
        run = data["scope"]["run_id"]
        identity = (run, key)
        root = tmp_path / run / key
        if action == "launch":
            cfg = data["config"]
            if online:
                configs[identity] = cfg["online"]
                root.mkdir(parents=True)
            assert cfg["ray"] == commands_by_network[data["site"]["network_id"]][data["role"]] and cfg["deadline"] == data["deadline"]
            assert bool(cfg["serve"]) == (data["role"] == "head")
            if cfg["serve"]:
                for flag, value in (("--gpu-memory-utilization", "0.4"), ("--max-num-seqs", "4")):
                    assert cfg["serve"].count(flag) == 1 and cfg["serve"][cfg["serve"].index(flag) + 1] == value
            assert source_digests().keys() == {"ray_node", "ray_bootstrap", "ray_worker_probe", "ray_site", "vllm_compat"}
            cid = hashlib.sha256((run + key).encode()).hexdigest()
            receipts[identity] = {**cfg["binding"], "gpu_uuid": data["gpu_uuid"], "rank": int(data["role"] == "worker"),
                    "bundle_index": int(data["role"] == "worker"), "container_id": cid, "host_gpu_pid": 1234,
                    "event": "model_forward", "scheduled_tokens": 12, "pid": 512, "worker_id": "worker-" + key,
                    "ray_node_id": "ray-" + key, "placement_group_id": "f" * 18, "engine_request_id": "chatcmpl-" + cfg["binding"]["request_id"] if chat else "cmpl-" + cfg["binding"]["request_id"] + "-0"}
            if online:
                receipts[identity].update(host_gpu_start_ticks=126, container_started_at="2026-01-01T00:00:00Z")
            return {"container_id": cid}
        if action in {"probe", "health"}:
            probe = data["probe"]
            if action == "health":
                return execute_probe(HEALTH, probe)
            return completion_receipt(probe, execute_probe(PROBE, probe))
        if action == "collect":
            return [receipts[identity]]
        if action.startswith("online_"):
            op, value = action.removeprefix("online_"), data["request"]
            assert online and data["expected_container"] == receipts[identity]["container_id"]
            attempt = value["attempt"]
            def rpc():
                return ray_online.dispatch(root, configs[identity], op, value)
            if op == "generate":
                def detached():
                    try:
                        rpc()
                    except (ValueError, OSError):
                        pass
                thread = Thread(target=detached, daemon=True)
                thread.start()
                streams.append(thread)
                if loss.pop("generate", False):
                    raise TimeoutError("lost submit response")
                return {"submitted": True}
            if op == "arm" and key == "node-1" and loss.get("revoke"):
                servers[key]["policy"]["approvable_gpu_ids"] = []
            if op == "forward":
                assert any(body and body.get("stream") and body["request_id"] == attempt for _, body in calls_by_network[data["site"]["network_id"]])
                path = root / attempt / "forward.json"
                if not path.exists():
                    ray_online.save(path, {**receipts[identity], "request_id": attempt, "engine_request_id": "chatcmpl-" + attempt if chat else "cmpl-" + attempt + "-0",
                                           "completed_at_ns": time.time_ns(), "scheduled_tokens": 4})
                row = rpc()
                if loss.get("rank") == key:
                    return {**row, "engine_request_id": "cmpl-wrong-0"}
                return row
            if op == "finished":
                directory = root / attempt
                if loss.get("missing_finished") == key:
                    raise FileNotFoundError("Rank has not recorded completion")
                assert any(body and body.get("stream") and body["request_id"] == attempt for _, body in calls_by_network[data["site"]["network_id"]])
                if not (directory / "finished.json").exists():
                    row = {k: v for k, v in receipts[identity].items() if k != "scheduled_tokens"}
                    ray_online.save(directory / "finished.json", {**row, "request_id": attempt, "engine_request_id": "chatcmpl-" + attempt if chat else "cmpl-" + attempt + "-0",
                                    "event": "request_finished", "wire_sha256": ray_online.load(directory / "arm.json")["wire_sha256"],
                                    "completed_at_ns": time.time_ns()})
                return {**rpc(), **(loss.get("wrong_finished", {}) if key == "node-1" else {})}
            result = rpc()
            if op == "release_terminal" and key == "node-1" and loss.pop("lost_release", False):
                raise TimeoutError("Lost acknowledgement after releasing the second rank")
            if op == "poll" and value["request_id"] == "lost-prefix" and result.get("sample", {}).get("output_chars") == 1:
                loss["prefix_gate"].set()
            if op == "poll" and value["request_id"] == "owner-cancel" and result.get("sample", {}).get("output_chars") == 1:
                loss["prefix_seen"].set()
            if op == "poll" and loss.get("terminal_poll") and result["status"] == "succeeded":
                del loss["terminal_poll"]
                raise TimeoutError("lost terminal read")
            return result
        assert action in {"fence", "settle"}
        return {"fenced": True, "restored": action == "settle", "run_id": data["scope"]["run_id"]}

    monkeypatch.setattr(RaySiteAdapter, "exchange", exchange)
    for model in models:
        if manifest:
            model["manifest_digest"] = manifest
        model["manifest"]["digest"] = model["manifest_digest"]
    catalog = [{"server_id": item["server_id"], "kind": kind, "asset_id": item["id"], "status": "ready", "revision": 1,
                "prepared": {"manifest": item["manifest"]} if kind == "model" else {"digest": item["digest"]}}
               for kind, group in (("model", models), ("image", images)) for item in group]
    service.assets.rows = lambda _: catalog
    service.assets.projected = lambda: (models, images)
    service.registry.catalog = lambda: list(servers.values())
    return SimpleNamespace(service=service, raw=raw, servers=servers, observations=observations, images=images, configs=configs, events=events,
                           streams=streams, loss=loss, calls_by_network=calls_by_network, commands_by_network=commands_by_network)


def second_ray_topology(site, endpoint):
    port, calls, _ = endpoint
    plan = copy.deepcopy(site.raw)
    plan.update(request_id="second-ray-pair", ray_site={**SITE, "network_id": "c" * 25})
    for node in plan["nodes"]:
        policy = site.servers[node["server_id"]]["policy"]
        devices = site.observations[node["server_id"]]["gpus"]
        gpu = node["gpu_ids"][0] + 4
        devices.append({**devices[0], "index": gpu, "uuid": f"GPU-00000000-0000-0000-0000-{gpu:012d}"})
        node["gpu_ids"] = [gpu]
        policy["approvable_gpu_ids"].append(gpu)
        node["ports"] = {k: port if k == "api" else p + 200 for k, p in node["ports"].items()}
        policy["network_ports"].extend(node["ports"].values())
    site.calls_by_network[plan["ray_site"]["network_id"]] = calls
    site.commands_by_network[plan["ray_site"]["network_id"]] = render_commands(plan)
    return plan


def test_ray_draft_uses_each_selected_card_driver_and_budget(tmp_path, monkeypatch, loopback_vllm):
    site = managed_ray_site(tmp_path, monkeypatch, loopback_vllm)
    for index, (obs, image) in enumerate(zip(site.observations.values(), site.images, strict=True)):
        image["stack_recipe"]["minimum_driver"] = "535.1.0"
        gpu = obs["gpus"][0]
        gpu.update(name=f"fixture-{index}", driver=("535.1", "536.2")[index], total_mib=(32768, 40960)[index])
        obs["gpus"].insert(0, {**gpu, "index": 11, "uuid": f"GPU-00000000-0000-0000-0001-{index:012d}", "driver": "400"})
    task = site.service.create(site.raw)
    def choices():
        advice = site.service.readiness({"model_asset": "model-0", "context_length": 512})["deployment_advice"]
        return [r for r in [advice["preferred"], *advice["alternatives"]] if r and r["topology"] == "vllm_ray"]
    assert site.service.preflight(site.raw)["ready_for_review"] and choices()[0]["source_task_id"] == task["id"]
    selected = site.observations["node-1"]["gpus"][1]
    selected["free_mib"] = 4096
    assert not site.service.preflight(site.raw)["ready_for_review"] and not choices()
    selected.update(free_mib=30000, driver="535.0")
    site.observations["node-1"]["gpus"][0]["driver"] = "550"
    checked = site.service.preflight(site.raw)
    assert not checked["ready_for_review"] and any("驱动" in issue for issue in checked["issues"]) and not choices()


def test_ray_online_source_change_preserves_original_run_and_requires_new_review(tmp_path, monkeypatch, loopback_vllm):
    from pilot_infra import ray_site

    site = managed_ray_site(tmp_path, monkeypatch, loopback_vllm)
    service = site.service
    pending = service.create({**site.raw, "request_id": "pending-ray-review"})["id"]
    started = service.create(site.raw)["id"]
    current_source = ray_site.source
    with monkeypatch.context() as old:
        old.setattr(ray_site, "source", lambda name: current_source(name) + ("\n" if name == "ray_online" else ""))
        frozen = source_digests(online=True)
        offline = source_digests()
        grant = service.review(pending)["review_digest"]
        running = service.start(started, service.review(started)["review_digest"])
        assert running["status"] == "running"
    assert source_digests() == offline
    assert [name for name, value in source_digests(online=True).items() if value != frozen[name]] == ["ray_online"]
    assert service.stop(started)["restored"]
    original = service.inspect_for_agent({"task_id": started})["ray_model_run"]
    assert original["restored"] and original["run_id"] == running["run_id"] and len(original["workers"]) == 2
    with pytest.raises(ValueError, match="请重新审阅"):
        service.start(pending, grant)
    assert sum(action == "launch" for _, action in site.events) == 2
    assert service.review(pending)["review_digest"] != grant


@pytest.mark.pilot_scenario("cross_node", workflow="ray_worker_restore")
@pytest.mark.parametrize("online", [False, True])
def test_managed_ray_review_run_and_restore_through_normal_service(tmp_path, monkeypatch, loopback_vllm, online, record_property):
    site = managed_ray_site(tmp_path, monkeypatch, loopback_vllm, online)
    service, raw, servers, images, observations = site.service, site.raw, site.servers, site.images, site.observations
    port, http_calls, faults = loopback_vllm
    configs, events, streams, loss = site.configs, site.events, site.streams, site.loss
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
    for key in (f"node-0:port:{port}", "node-1:gpu:1", "ray-network:" + SITE["network_id"]):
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
    servers["node-0"]["policy"]["network_ports"].remove(port)
    denied = advice()
    assert not ray_choices(denied) and "inspect_ray_draft" in denied["blocking_checks"]
    servers["node-0"]["policy"]["network_ports"].append(port)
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
    assert http_calls == [("/health", None), ("/v1/completions", {"model": raw["served_model_name"],
        "prompt": "Answer with one digit. What is 2+2?", "request_id": running["acceptance_probe_id"],
        "temperature": 0, "max_tokens": 8, "n": 1, "stream": False})]
    original = running["evidence"]
    for missing in ("completion_response", "output", "completion_tokens"):
        evidence = copy.deepcopy(original)
        evidence["http"].pop(missing)
        assert not DistributedService.verified_evidence(running, evidence)
    evidence = copy.deepcopy(original)
    evidence["http"]["completion_response"]["body"]["choices"][0]["finish_reason"] = "length"
    assert not DistributedService.verified_evidence(running, evidence)
    from pilot_infra.store import digest

    legacy = copy.deepcopy(running)
    for node in legacy["review"]["scope"]["nodes"]:
        node["ray_site_binding"].pop("completion_protocol")
    old = legacy["evidence"]
    old["http"].pop("completion_response")
    old["review_digest"] = legacy["review"]["digest"] = digest(legacy["review"]["scope"])
    for worker in old["ray"]["workers"]:
        worker["review_digest"] = old["review_digest"]
    assert DistributedService.verified_evidence(legacy, old) is (not online)
    for change in ({"gpu_uuid": "wrong"}, {"placement_group_id": "a" * 18}, {"rank": 1}, {"engine_request_id": "wrong"}):
        evidence = copy.deepcopy(running["evidence"])
        evidence["ray"]["workers"][0].update(change)
        assert not DistributedService.verified_evidence(running, evidence)
    if online:
        from pilot_infra.serving_control import ServingControl

        control = ServingControl(service.infra)
        control.replicas._distributed = service
        task_id, sid = task["id"], "chat"
        assert control.task_scope(task_id)["kind"] == "distributed_ray"
        installed = control.call("create", {"task_id": task_id, "service_id": sid})
        assert installed["members"][0]["backend"] == "vllm_ray_cuda_v1"
        assert installed["input_protocol"] == installed["members"][0]["input_protocol"] == "openai_text_completion_v1"
        with pytest.raises(ValueError, match="Retire"):
            service.stop(task_id)
        request = {"service_id": sid, "request_id": "live", "prompt": "请给出一位数", "expected_output": "4", "max_tokens": 3}
        received = control.call("generate", request)
        assert received["status"] == "succeeded", received
        assert received["quality_passed"] and received["text"] == "4" and received["completion_tokens"] == 1
        assert received["generation_protocol"]["path"] == "/v1/completions" and received["generation_protocol"]["max_tokens"] == 3
        assert received["generation_protocol"]["wire_sha256"] == hashlib.sha256(ray_online.encoded(http_calls[-1][1])).hexdigest()
        assert {w["rank"] for w in received["ray_workers"]} == {0, 1} and received["ray_attempt_settled"]
        repeated = control.call("generate", request)
        assert repeated["attempt_id"] == received["attempt_id"] and request["prompt"] not in json.dumps(repeated, ensure_ascii=False)
        assert sum(action == "online_generate" for _, action in events) == 1 and len(http_calls) == 3
        loss["rank"] = "node-1"
        missing = {**request, "request_id": "rank-unconfirmed"}
        uncertain = control.call("generate", missing)
        assert uncertain["status"] == "unknown" and "ray_workers" not in uncertain
        assert control.call("generate", missing)["attempt_id"] == uncertain["attempt_id"]
        assert control.call("reconcile", {"service_id": sid})["members"][0]["phase"] == "uncertain"
        del loss["rank"]
        assert control.call("reconcile", {"service_id": sid})["members"][0]["phase"] == "ready"
        recovered = control.call("view", {"service_id": sid, "request_id": missing["request_id"]})["receipt"]
        assert recovered["status"] == "unknown" and recovered["ray_attempt_settled"] and len(recovered["ray_workers"]) == 2
        assert sum(action == "online_generate" for _, action in events) == 2 and len(http_calls) == 4
        from tests.test_serving_control import route_ids

        with loopback_endpoint(answer="8") as endpoint:
            second = second_ray_topology(site, endpoint)
            other = service.create(second)["id"]
            grant = service.review(other)
            deployed = service.start(other, grant["review_digest"])
            assert deployed["status"] == "running", deployed.get("error")
            version = installed["revision"]
            with monkeypatch.context() as mismatch:
                accepted = control.replicas.freeze(other)
                mismatch.setattr(control.replicas, "freeze", lambda task_id, **_: {k: v for k, v in accepted.items() if k != "backend"})
                for operation, args in (("release", {"candidate_task_id": other}), ("scale", {"task_ids": [task_id, other]})):
                    with pytest.raises(ValueError, match="input protocol"):
                        control.call(operation, {"service_id": sid, "expected_revision": version, "request_id": "mix-" + operation, **args})
            release = control.call("release", {"service_id": sid, "expected_revision": version, "request_id": "rollout",
                                               "candidate_task_id": other, "steps": [50, 100], "min_samples": 1, "min_quality_rate": 1.})
            assert all(m["input_protocol"] == "openai_text_completion_v1" for m in release["members"])
            for lane, rid in route_ids().items():
                out = control.call("generate", {**request, "request_id": rid})
                assert out["status"] == "succeeded" and out["lane"] == lane and len(out["ray_workers"]) == 2
                assert out["task_id"] == (task_id if lane == "baseline" else other) and out["quality_passed"] == (lane == "baseline")
            assert control.call("reconcile", {"service_id": sid})["release"]["reason"] == "quality_rate"
            rolled = control.call("reconcile", {"service_id": sid})
            assert next(m for m in rolled["members"] if m["task_id"] == other)["phase"] == "released" and service.get(other)["restored"]
            assert control.call("generate", {**request, "request_id": "after-rollback"})["task_id"] == task_id
            assert sum(a == "online_generate" for _, a in events) == 5
        loss["terminal_poll"] = True
        loss["prefix_gate"] = Event()
        faults.append(lambda _b, _c, meta: meta.update(prefix_gate=loss["prefix_gate"]))
        incomplete = control.call("generate", {**request, "request_id": "lost-prefix", "prompt": "prefix-check"})
        assert incomplete["status"] == "unknown" and incomplete["output_chars"] == 1 and incomplete["output_sha256"] == hashlib.sha256("蓝".encode()).hexdigest()
        with control.infra.store.db() as db:
            db.execute("UPDATE serving_requests SET evidence=json_set(evidence,'$.output_sha256',?) WHERE request_id='lost-prefix'", ("0" * 64,))
        quarantined = control.call("reconcile", {"service_id": sid})
        assert next(m for m in quarantined["members"] if m["task_id"] == task_id)["phase"] == "uncertain"
        with control.infra.store.db() as db:
            db.execute("UPDATE serving_requests SET evidence=json_set(evidence,'$.output_sha256',?) WHERE request_id='lost-prefix'", (incomplete["output_sha256"],))
        control.call("reconcile", {"service_id": sid})
        confirmed = control.call("view", {"service_id": sid, "request_id": "lost-prefix"})["receipt"]
        assert confirmed["ray_attempt_settled"] and confirmed["ray_settlement"]["output_sha256"] == hashlib.sha256("蓝天".encode()).hexdigest()
        assert sum(a == "online_generate" for _, a in events) == 6
        check_ray_terminal_recovery(control, request, task_id, loss, http_calls, faults, streams)
        dispatches = sum(a == "online_generate" for _, a in events)
        http_count = len(http_calls)
        loss["revoke"] = True
        denied = control.call("generate", {**request, "request_id": "revoked"})
        assert denied["status"] == "failed" and not denied.get("ray_dispatch_intent")
        assert sum(action == "online_generate" for _, action in events) == dispatches and len(http_calls) == http_count
        key = {"attempt": denied["attempt_id"], "service_id": sid, "request_id": "revoked"}
        for server in servers:
            directory = tmp_path / running["run_id"] / server
            assert (directory / key["attempt"] / "disarmed.json").is_file() and not (directory / key["attempt"] / "arm.json").exists()
            assert ray_online.dispatch(directory, configs[(running["run_id"], server)], "disarm", key) == {"disarmed": True}
        control.call("retire", {"service_id": sid, "expected_revision": rolled["revision"], "request_id": "finished"})
        retired = control.call("reconcile", {"service_id": sid})
        assert retired["lifecycle"] == "retired"
        ledger = next(m["task_allocation"] for m in retired["members"] if m["task_id"] == task_id)
        assert ledger["status"] == "settled" and ledger["intervals"] == 2 and ledger["gpu_seconds"] > 0
        online_counts = ledger["online_requests"]
        assert online_counts["assigned"] == online_counts["succeeded"] + online_counts["unsuccessful"] + online_counts["unresolved"]
        for thread in streams:
            thread.join(3)
            assert not thread.is_alive()
        stopped = service.get(task_id)
        record_property("pilot_checks", "review,rank_forward,online_stream,request_recovery,retirement")
    else:
        monkeypatch.setattr("pilot_infra.distributed_service.DistributedService", lambda infra: service)
        stopped = service.infra.dispatch("infra-distributed-stop", "", "owner", {"task_id": task["id"]})
    assert stopped["restored"] and stopped["status"] == "stopped"
    assert service.inspect_for_agent({"task_id": task["id"]})["ray_model_run"] == {**summary, "restored": True}
    assert events[-4:] == [("node-1", "fence"), ("node-0", "fence"), ("node-1", "settle"), ("node-0", "settle")]
    assert service.recover(task["id"]) == stopped


@pytest.mark.pilot_scenario("cross_node")
def test_ray_chat_requires_reviewed_chat_admission_and_both_original_workers(tmp_path, monkeypatch, loopback_vllm):
    from pilot_infra.serving_control import ServingControl

    site = managed_ray_site(tmp_path, monkeypatch, loopback_vllm, chat=True)
    service, raw = site.service, site.raw
    with pytest.raises(ValueError, match="explicit online"):
        DistributedPlan.model_validate({**raw, "ray_online_serving": False})
    task = service.create(raw)
    review = service.review(task["id"])
    running = service.start(task["id"], review["review_digest"])
    assert running["status"] == "running", running.get("error")
    evidence = running["evidence"]
    assert evidence["http"]["path"] == "/v1/chat/completions"
    assert all(w["engine_request_id"] == "chatcmpl-" + running["acceptance_probe_id"] for w in evidence["ray"]["workers"])
    for wrong in ("cmpl-" + running["acceptance_probe_id"] + "-0", "chatcmpl-" + running["acceptance_probe_id"] + "-0"):
        changed = copy.deepcopy(evidence)
        changed["ray"]["workers"][0]["engine_request_id"] = wrong
        assert not DistributedService.verified_evidence(running, changed)
    control = ServingControl(service.infra)
    control.replicas._distributed = service
    group = control.call("create", {"service_id": "ray-chat", "task_id": task["id"]})
    assert group["input_protocol"] == "openai_chat_messages_v1"
    request = {"service_id": "ray-chat", "request_id": "checked", "prompt": "Four?", "expected_output": "4", "max_tokens": 3}
    reply = control.call("generate", request)
    assert reply["status"] == "succeeded", reply
    assert reply["quality_passed"] and reply["finish_reason"] == "stop" and reply["ray_attempt_settled"]
    assert len(reply["ray_workers"]) == 2 and all(r["engine_request_id"] == "chatcmpl-" + reply["attempt_id"] for r in reply["ray_workers"])
    assert reply["generation_protocol"]["path"] == "/v1/chat/completions" and reply["generation_protocol"]["enable_thinking"] is False
    assert [path for path, _ in loopback_vllm[1]] == ["/health", "/v1/chat/completions", "/v1/chat/completions"]
    assert loopback_vllm[1][-1][1]["messages"] == [{"role": "user", "content": "Four?"}]
    assert control.call("generate", request)["attempt_id"] == reply["attempt_id"]
    control.call("retire", {"service_id": "ray-chat", "expected_revision": group["revision"], "request_id": "finished"})
    assert control.call("reconcile", {"service_id": "ray-chat"})["lifecycle"] == "retired" and service.get(task["id"])["restored"]
    for thread in site.streams:
        thread.join(3)
        assert not thread.is_alive()


@pytest.mark.pilot_scenario("online_optimization")
@pytest.mark.parametrize("chat,failed_admission", [
    pytest.param(False, False, marks=pytest.mark.pilot_scenario("online_optimization", workflow="ray_cold_standby")),
    pytest.param(True, False, marks=pytest.mark.pilot_scenario("online_optimization", workflow="ray_cold_standby")),
    pytest.param(True, True, marks=pytest.mark.pilot_scenario("online_optimization", workflow="ray_failed_admission"))])
def test_reviewed_ray_standby_starts_on_load_and_settles_both_ranks(tmp_path, monkeypatch, loopback_vllm, chat, failed_admission):
    from concurrent.futures import ThreadPoolExecutor

    from pilot_infra import serving_pd_standby
    from pilot_infra.serving_control import CandidateLookup, ServingControl

    site = managed_ray_site(tmp_path, monkeypatch, loopback_vllm, chat=chat)
    service, sid = site.service, "elastic-ray"
    base = service.create(site.raw)["id"]
    accepted = service.start(base, service.review(base)["review_digest"])
    control = ServingControl(service.infra)
    control.replicas._distributed = service
    def call(action, **args):
        return control.call(action, {"service_id": sid, **args})
    installed = call("create", task_id=base, policy={"max_gpus": 4, "max_replicas": 2, "max_concurrency": 1,
        "max_queue": 0, "cooldown_seconds": 3, "idle_seconds": 3, "queue_threshold": 1})
    with loopback_endpoint() as spare:
        draft = service.create(second_ray_topology(site, spare))["id"]
        review = service.review(draft)["review_digest"]
        query = CandidateLookup(task_id=draft, service_id=sid, expected_revision=installed["revision"])
        proof = serving_pd_standby.target(control, query, None)
        assert proof["input_protocol"] == installed["input_protocol"] and proof["backend"] == "vllm_ray_cuda_v1"
        args = {"task_ids": [base], "standby_task_ids": [draft], "expected_revision": query.expected_revision, "request_id": "approve-spare"}
        with pytest.raises(ValueError, match="review changed"):
            call("scale", **args, standby_reviews={draft: "0" * 64})
        enrolled = call("scale", **args, standby_reviews={draft: proof["standby_pin"]})
        assert enrolled["members"][1]["phase"] == "cold" and control.task_scope(draft)["ray_standby"]
        assert service.get(draft).get("run_id") is None and not spare[1]
        with pytest.raises(ValueError, match="standby"):
            service.start(draft, review)
        entered, resume = Event(), Event()
        original = RaySiteAdapter.exchange
        def hold(adapter, server, executor, payload, timeout=50):
            if payload["action"] == "online_poll" and payload["request"]["request_id"] == "held":
                entered.set()
                assert resume.wait(12)
            return original(adapter, server, executor, payload, timeout)
        with service.store.db() as db:
            db.execute("UPDATE serving_services SET last_scale=last_scale-4 WHERE service_id=?", (sid,))
        request = {"prompt": "Four?", "expected_output": "4", "max_tokens": 3}
        with monkeypatch.context() as patch, ThreadPoolExecutor(1) as pool:
            patch.setattr(RaySiteAdapter, "exchange", hold)
            held = pool.submit(call, "generate", request_id="held", **request)
            try:
                assert entered.wait(12)
                assert call("generate", request_id="full", **request)["reason"] == "queue_full"
                assert call("reconcile")["members"][1]["role"] == "baseline"
            finally:
                resume.set()
            assert held.result(12)["task_id"] == base
        if failed_admission:
            spare[2].append(lambda body, choice, metadata: metadata.update(status=503))
        call("reconcile")
        member = call("reconcile")["members"][1]
        attempt = service.get(draft)
        assert attempt["deadline"] == proof["deadline"] and attempt["run_id"] != accepted["run_id"]
        if failed_admission:
            assert member["phase"] == "released" and member["reason"] == "acceptance_failed"
            assert call("generate", request_id="still-live", **request)["task_id"] == base
        else:
            assert member["phase"] == "ready" and service.verified_evidence(attempt, attempt["evidence"])
            replies = [call("generate", request_id=f"served-{n}", **request) for n in range(2)]
            assert {r["task_id"] for r in replies} == {base, draft}
            assert all(r["quality_passed"] and len(r["ray_workers"]) == 2 for r in replies)
            with monkeypatch.context() as later:
                later.setattr("pilot_infra.serving_control.time", SimpleNamespace(time=lambda: time.time() + 10))
                assert call("reconcile")["members"][1]["role"] == "drain"
                assert call("reconcile")["members"][1]["phase"] == "released"
        restored = service.get(draft)
        assert restored["restored"] and set(restored["cleanup_receipts"]) == set(site.servers)
        assert service.get(base)["run_id"] == accepted["run_id"] and service.get(base)["status"] == "running"
        active = call("view")
        call("retire", expected_revision=active["revision"], request_id="finish")
        assert call("reconcile")["lifecycle"] == "retired" and service.get(base)["restored"]
        with service.store.db() as db:
            assert not db.execute("SELECT 1 FROM locks").fetchone()
        for thread in site.streams:
            thread.join(3)
            assert not thread.is_alive()


def check_ray_terminal_recovery(control, request, task_id, loss, calls, faults, streams):
    group = {"service_id": request["service_id"]}
    def phase():
        status = control.call("reconcile", group)
        return next(member["phase"] for member in status["members"] if member["task_id"] == task_id)

    before = control.call("view", group)["metrics"]
    count = len(calls)
    error = {**request, "request_id": "engine-error"}
    faults.append(lambda body, choice, meta: meta.update(wire=b"data: " + json.dumps({**body, "choices": [{**choice, "finish_reason": "error"}]}).encode() + b"\n\n"))
    failed = control.call("generate", error)
    faults.pop()
    assert failed["status"] == "unknown" and failed["ray_dispatch_intent"]
    loss["missing_finished"] = "node-1"
    assert phase() == "uncertain"
    del loss["missing_finished"]
    for changed in ({"engine_request_id": "cmpl-other-0"}, {"wire_sha256": "1" * 64}, {"host_gpu_start_ticks": 127}):
        loss["wrong_finished"] = changed
        assert phase() == "uncertain"
    del loss["wrong_finished"]
    loss["lost_release"] = True
    assert phase() == "uncertain"
    assert phase() == "ready"
    settled = control.call("generate", error)
    assert settled["attempt_id"] == failed["attempt_id"] and settled["status"] == "failed" and settled["ray_attempt_settled"]
    assert settled["ray_settlement"] == {"status": "failed", "terminal_event": "engine_error"}
    assert len(settled["ray_finished_workers"]) == 2 and "text" not in settled and not settled["quality_passed"] and len(calls) == count + 1

    cancel = {**request, "request_id": "owner-cancel", "prompt": "prefix-check"}
    loss.update(prefix_gate=Event(), prefix_seen=Event(), missing_finished="node-0")
    result = []
    thread = Thread(target=lambda: result.append(control.call("generate", cancel)))
    thread.start()
    try:
        assert loss["prefix_seen"].wait(6)
        assert control.call("cancel", {**group, "request_id": cancel["request_id"]})["cancel_requested"]
        thread.join(6)
        assert not thread.is_alive() and result[0]["status"] == "cancelled"
        assert phase() == "uncertain"
        assert not control.call("generate", cancel).get("ray_attempt_settled")
        loss["prefix_gate"].set()
        streams[-1].join(3)
        assert not streams[-1].is_alive() and phase() == "uncertain"
        del loss["missing_finished"]
        assert phase() == "ready"
    finally:
        loss["prefix_gate"].set()
        thread.join(6)
    settled = control.call("generate", cancel)
    assert settled["ray_settlement"] == {"status": "cancelled", "terminal_event": "client_cancelled"}
    assert settled["attempt_id"] == result[0]["attempt_id"] and settled["status"] == "cancelled" and settled["ray_attempt_settled"]
    assert settled["output_chars"] == 1 and settled["output_scope"] == "confirmed_prefix" and "text" not in settled and len(calls) == count + 2
    after = control.call("view", group)["metrics"]
    assert after["counts"]["succeeded"] == before["counts"]["succeeded"] and after["completion_tokens"] == before["completion_tokens"]
    assert control.call("generate", {**request, "request_id": "after-terminal-recovery"})["status"] == "succeeded" and len(calls) == count + 3


@pytest.mark.parametrize("name,change", [
    ("valid", None),
    ("two_choices", lambda body, c, m: body["choices"].append(dict(c))),
    ("index", lambda b, c, m: c.update(index=1)),
    ("boolean_index", lambda b, c, m: c.update(index=False)),
    ("length", lambda b, c, m: c.update(finish_reason="length")),
    ("unfinished", lambda b, c, m: c.pop("finish_reason")),
    ("abort", lambda b, c, m: c.update(finish_reason="abort")),
    ("refusal", lambda b, c, m: c.update(refusal="refused")),
    ("error", lambda b, c, m: b.update(error={"message": "failed"})),
    ("answer", lambda b, c, m: c.update(text="wrong")),
    ("model", lambda b, c, m: b.update(model="different")),
    ("engine_id", lambda b, c, m: b.update(id="cmpl-other")),
    ("header", lambda b, c, m: m.update(request_id_header="other")),
    ("missing_header", lambda b, c, m: m.update(request_id_header=None)),
    ("wrong_http_status", lambda b, c, m: m.update(status=503)),
    ("tokens", lambda b, c, m: b["usage"].update(completion_tokens=9, total_tokens=21)),
    ("type", lambda b, c, m: b["usage"].update(completion_tokens=True)),
    ("total", lambda b, c, m: b["usage"].update(total_tokens=99)),
    ("wrong_body_type", lambda b, c, m: m.update(type="text/event-stream")),
    ("duplicate_keys", lambda b, c, m: m.update(wire=b'{"id":null,' + json.dumps(b).encode()[1:])),
    ("truncated_http", lambda b, c, m: m.update(length=50000)),
    ("oversized_http", lambda b, c, m: m.update(wire=b"x"*65537)),
    ("disconnect", lambda b, c, m: m.update(disconnect=True))])
def test_ray_probe_dispatch_records_on_node_and_never_regenerates_unknown_requests(tmp_path, monkeypatch, loopback_vllm, name, change):
    from pilot_infra import fleet_worker, ray_node

    if sys.platform == "win32":
        monkeypatch.setitem(sys.modules, "fcntl", SimpleNamespace(LOCK_EX=1, flock=lambda *_: None))
    port, calls, faults = loopback_vllm
    if change:
        faults.append(change)
    scope = {"task_id": "1"*32, "run_id": "2"*32, "scope_digest": "3"*64}
    probe = {"port": port, "model": "reviewed-model", "request": "4"*32}
    data = {"action": "probe", "role": "head", "gpu_id": 0, "image_digest": "sha256:"+"c"*64,
            "node_identity": "head", "site": SITE, "members": ["head","worker"], "scope": scope, "deadline": 2**32, "probe": probe}
    container = {"Id": "b"*64, "State": {"Running": True}, "Image": data["image_digest"]}
    journal = tmp_path / "ray-runs" / (scope["run_id"] + ".json")
    fleet_worker.atomic(journal, {"scope": scope, "container_id": container["Id"], "expected_probe": probe})
    fleet_worker.atomic(tmp_path / "locks/cuda-0.json", scope)
    worker = SimpleNamespace(node_identity=lambda: "head", distributed_scope=lambda _, s: s, path_in=lambda root, p: root / p,
                             inspect=lambda _: container, owned_container=lambda *_: True, distributed_fenced=lambda *_: False,
                             atomic=fleet_worker.atomic, docker=lambda args, timeout: SimpleNamespace(stdout=json.dumps(
                                 execute_probe(args[-2], json.loads(args[-1])))))
    assert ray_node.dispatch(worker, tmp_path, {**data, "action": "health"}) == {"ready": True}
    with pytest.raises(ValueError, match="original head"):
        ray_node.dispatch(worker, tmp_path, {**data, "probe": {**probe, "model": "other"}})
    if name == "valid":
        receipt = ray_node.dispatch(worker, tmp_path, data)
        assert receipt["output"] == "4" and ray_node.dispatch(worker, tmp_path, data) == receipt
        assert json.loads(journal.read_bytes())["completion_receipt"] == receipt
        state = json.loads(journal.read_bytes())
        fleet_worker.atomic(journal, {**state, "online": {"role": "worker", "run_id": scope["run_id"], "deadline": data["deadline"]}})
        terminal = {**data, "role": "worker", "action": "online_finished", "expected_container": container["Id"], "request": {}}
        record = {"pid": 19, "gpu_uuid": "GPU-reviewed", "event": "request_finished"}
        process = tmp_path / "proc" / "4711"
        process.mkdir(parents=True)
        (process / "status").write_text("NSpid:\t4711\t19\n")
        (process / "stat").write_text("4711 (ray worker) " + " ".join(["S", *(["0"] * 18), "307"]))
        container["State"]["StartedAt"] = "original-start"
        worker.docker = lambda args: SimpleNamespace(stdout="PID\n4711\n")
        monkeypatch.setattr(ray_node, "Path", lambda p: tmp_path / p.lstrip("/"))
        monkeypatch.setattr(ray_node, "online_action", lambda *args: record)
        monkeypatch.setattr(ray_node.subprocess, "run", lambda *args, **kw: SimpleNamespace(stdout="GPU-reviewed, 4711\n"))
        assert ray_node.dispatch(worker, tmp_path, terminal) == {**record, "host_gpu_pid": 4711, "host_gpu_start_ticks": 307,
                                                               "container_id": container["Id"], "container_started_at": "original-start"}
        record["pid"] = 20
        with pytest.raises(ValueError, match="did not match"):
            ray_node.dispatch(worker, tmp_path, terminal)
        with pytest.raises(ValueError, match="approved head"):
            ray_node.dispatch(worker, tmp_path, {**terminal, "action": "online_read"})
    else:
        with pytest.raises((ValueError, subprocess.CalledProcessError)):
            ray_node.dispatch(worker, tmp_path, data)
        with pytest.raises(ValueError, match="already dispatched"):
            ray_node.dispatch(worker, tmp_path, data)
        assert "completion_receipt" not in json.loads(journal.read_bytes())
    assert [path for path, _ in calls] == ["/health", "/v1/completions"]


@pytest.mark.parametrize("chat", [False, True])
def test_ray_compiled_dag_records_only_completed_model_runner_forward(tmp_path, monkeypatch, chat):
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
    online = tmp_path / "online"
    online.mkdir()
    (tmp_path / "online.json").write_text(json.dumps({"version": "ray-chat-sse-v1" if chat else "ray-sse-v1"}))
    worker = runtime.PilotWorker()
    assert worker.init_device() == "device initialized"
    forward = worker.model_runner.execute_model
    assert forward(SimpleNamespace(num_scheduled_tokens={"cmpl-other-0": 10})) == "forward output"
    sample = {"chatcmpl-nonce" if chat else "cmpl-nonce-0": 12}
    with pytest.raises(ValueError, match="forward failed"):
        forward(SimpleNamespace(num_scheduled_tokens=sample, error=True))
    receipt = tmp_path / "forward-1.json"
    assert not sync and not receipt.exists()
    assert forward(SimpleNamespace(num_scheduled_tokens=sample)) == "forward output"
    assert forward(SimpleNamespace(num_scheduled_tokens=sample)) == "forward output"
    row = json.loads(receipt.read_text())
    assert sync == [True] and row["gpu_uuid"] == "GPU-from-CUDA" and row["scheduled_tokens"] == 12
    assert row["rank"] == row["bundle_index"] == 1 and row["ray_node_id"] == "node" and row["worker_id"] == "actor"
    attempt = "b" * 32
    key = "chatcmpl-" + attempt if chat else "cmpl-" + attempt + "-0"
    assert forward(SimpleNamespace(num_scheduled_tokens={key: 3})) == "forward output"
    directory = online / attempt
    directory.mkdir()
    ray_online.save(directory / "arm.json", {"attempt": attempt, "wire_sha256": "c" * 64})
    other_protocol = "cmpl-" + attempt + "-0" if chat else "chatcmpl-" + attempt
    forward(SimpleNamespace(num_scheduled_tokens={other_protocol: 3}))
    assert not (directory / "forward.json").exists()
    with pytest.raises(ValueError):
        forward(SimpleNamespace(num_scheduled_tokens={key: 3}, error=True))
    assert not (directory / "forward.json").exists()
    for _ in range(2):
        assert forward(SimpleNamespace(num_scheduled_tokens={key: 3})) == "forward output"
    captured = ray_online.load(directory / "forward.json")
    assert captured["engine_request_id"] == key and captured["request_id"] == attempt and captured["scheduled_tokens"] == 3
    assert sync == [True, True] and json.loads(receipt.read_text()) == row
    terminal = directory / "finished.json"
    for scheduled, finished in (({}, {"cmpl-other-0"}), ({key: 4}, {key}), ({}, key), ({}, [key])):
        forward(SimpleNamespace(num_scheduled_tokens=scheduled, finished_req_ids=finished))
    with pytest.raises(ValueError):
        forward(SimpleNamespace(num_scheduled_tokens={}, finished_req_ids={key}, error=True))
    assert not terminal.exists()
    schedule = SimpleNamespace(num_scheduled_tokens={}, finished_req_ids={key})
    for _ in range(2):
        assert forward(schedule) == "forward output"
    finished = ray_online.load(terminal)
    assert finished["event"] == "request_finished" and finished["wire_sha256"] == "c" * 64 and finished["engine_request_id"] == key
    assert finished["rank"] == 1 and finished["gpu_uuid"] == captured["gpu_uuid"] and sync == [True] * 3


@pytest.fixture
def ray_registration(tmp_path, monkeypatch):
    if sys.platform == "win32":
        monkeypatch.setitem(sys.modules, "fcntl", SimpleNamespace(LOCK_EX=1, flock=lambda *_: None))
    config = {"version": ray_online.TEXT, "role": "head", "model": "fixture", "deadline": time.time() + 60, "max_tokens": 3, "max_concurrency": 1}

    def request(char):
        attempt = char * 32
        body = ray_online.request_body("fixture", attempt, "one", 1)
        return {"service_id": "ray", "request_id": char, "attempt": attempt, "deadline": config["deadline"],
                "max_tokens": 1, "wire_sha256": ray_online.generation_protocol(body)["wire_sha256"]}

    def call(action, value):
        return ray_online.dispatch(tmp_path, config, action, value)

    return call, request


@pytest.mark.parametrize(("action", "partial_write"), [("arm", False), ("arm", True), ("disarm", False), ("disarm", True)])
def test_interrupted_ray_registration_does_not_block_other_requests(tmp_path, monkeypatch, ray_registration, action, partial_write):
    call, request = ray_registration
    first = request("a")
    identity = {k: first[k] for k in ("attempt", "request_id", "service_id")}
    directory = tmp_path / first["attempt"]

    def interrupt(path, value):
        if partial_write:
            path.with_suffix(".pending").write_bytes(b"{")
        raise OSError("interrupted before publication")

    with monkeypatch.context() as crash:
        crash.setattr(ray_online, "save", interrupt)
        with pytest.raises(OSError, match="interrupted before publication"):
            call(action, first if action == "arm" else identity)
    assert directory.is_dir() and not (directory / "arm.json").exists()
    assert call("arm", request("b")) == {"armed": True}
    with pytest.raises(ValueError, match="concurrency exhausted"):
        call("arm", request("c"))
    with pytest.raises(FileNotFoundError):
        call("generate", {**identity, "prompt": "one"})
    with pytest.raises(ValueError):
        call("arm", first)
    assert call("disarm", identity) == call("disarm", identity) == {"disarmed": True}
    with pytest.raises(ValueError):
        call("arm", first)
    assert not (directory / "claim").exists()


def test_published_ray_registration_and_withdrawal_survive_lost_acknowledgements(tmp_path, monkeypatch, ray_registration):
    call, request = ray_registration
    first = request("a")
    identity = {k: first[k] for k in ("attempt", "request_id", "service_id")}
    directory = tmp_path / first["attempt"]
    save = ray_online.save

    def lose_acknowledgement(path, value):
        save(path, value)
        raise OSError("lost acknowledgement")

    for action, value in (("arm", first), ("disarm", identity)):
        with monkeypatch.context() as crash:
            crash.setattr(ray_online, "save", lose_acknowledgement)
            with pytest.raises(OSError, match="lost acknowledgement"):
                call(action, value)
        assert ray_online.load(directory / "arm.json") == first
        if action == "arm":
            assert (directory / "renew").is_file() and call("arm", first) == {"armed": True}
    with pytest.raises(ValueError, match="withdrawn before dispatch"):
        call("generate", {**identity, "prompt": "one"})
    assert call("arm", request("b")) == {"armed": True}
    assert call("disarm", identity) == {"disarmed": True}
    assert not (directory / "arm.json").exists() and not (directory / "claim").exists()


@pytest.mark.parametrize("record", ["claim", "forward.tmp", "forward.json", "finished.json", "receipt.json"])
def test_ray_dispatch_evidence_survives_a_missing_registration(tmp_path, ray_registration, record):
    call, request = ray_registration
    first = request("a")
    directory = tmp_path / first["attempt"]
    directory.mkdir()
    evidence = directory / record
    evidence.write_bytes(b"original")
    (directory / "arm.pending").write_bytes(b"{")
    with pytest.raises(ValueError):
        call("arm", request("b"))
    with pytest.raises(ValueError):
        call("disarm", {k: first[k] for k in ("attempt", "request_id", "service_id")})
    assert evidence.read_bytes() == b"original" and not (directory / "disarmed.json").exists()
    assert not (tmp_path / request("b")["attempt"]).exists()


def test_original_ray_registration_can_finish_its_first_renewal(tmp_path, ray_registration):
    call, request = ray_registration
    first = request("a")
    directory = tmp_path / first["attempt"]
    directory.mkdir()
    ray_online.save(directory / "arm.json", first)
    renew = directory / "renew"
    with pytest.raises(ValueError):
        call("arm", {**first, "request_id": "different"})
    assert not renew.exists()
    claim = directory / "claim"
    claim.touch()
    with pytest.raises(ValueError):
        call("arm", first)
    assert not renew.exists() and claim.is_file()
    claim.unlink()
    assert call("arm", first) == {"armed": True} and renew.is_file()
    os.utime(renew, (1, 1))
    timestamp = renew.stat().st_mtime_ns
    assert call("arm", first) == {"armed": True} and renew.stat().st_mtime_ns == timestamp


def test_ray_online_failure_keeps_a_single_claim_and_redacted_receipt(tmp_path, monkeypatch, loopback_vllm):
    if sys.platform == "win32":
        monkeypatch.setitem(sys.modules, "fcntl", SimpleNamespace(LOCK_EX=1, flock=lambda *_: None))
    port, calls, faults = loopback_vllm
    config = {"version": "ray-sse-v1", "role": "head", "port": port, "model": "fixture", "deadline": time.time() + 10,
              "max_tokens": 8, "max_concurrency": 1}
    attempt, prompt = "c" * 32, "请给出一位数"
    key = {"service_id": "ray", "request_id": "one", "attempt": attempt}
    proof = ray_online.generation_protocol(ray_online.request_body("fixture", attempt, prompt, 3))
    arm = {**key, "max_tokens": 3, "deadline": config["deadline"], "wire_sha256": proof["wire_sha256"]}
    def call(action, value):
        return ray_online.dispatch(tmp_path, config, action, value)
    assert call("arm", arm) == call("arm", arm) == {"armed": True}
    for bad in ({**arm, "max_tokens": 9}, {**arm, "attempt": "b" * 32}, {**arm, "service_id": "other"}):
        with pytest.raises(ValueError):
            call("arm", bad)
    def wrong_header(_body, _choice, metadata):
        metadata["request_id_header"] = "d" * 32
    faults.append(wrong_header)
    with pytest.raises(ValueError, match="different HTTP identity"):
        call("generate", {**key, "prompt": prompt})
    stored = call("read", key)
    assert stored["status"] == "failed" and stored["sample"]["generation_protocol"] == proof
    assert "terminal_event" not in stored and call("cancel", key) == stored
    assert "text" not in stored and not (tmp_path / attempt / "sample.json").exists()
    assert all(prompt.encode() not in p.read_bytes() for p in (tmp_path / attempt).iterdir())
    with pytest.raises(FileExistsError):
        call("generate", {**key, "prompt": prompt})
    with pytest.raises(ValueError):
        call("release", key)
    ray_online.save(tmp_path / attempt / "finished.json", {"event": "request_finished", "request_id": attempt,
                    "engine_request_id": "cmpl-" + attempt + "-0", "completed_at_ns": 42, "wire_sha256": proof["wire_sha256"]})
    for event in ray_online.TERMINAL_STATUS:
        with pytest.raises(ValueError, match="head has no matching terminal receipt"):
            call("release_terminal", {**key, "finished_at_ns": 42, "wire_sha256": proof["wire_sha256"], "terminal_event": event})
    assert not (tmp_path / attempt / "settled").exists()
    assert len(calls) == 1


def test_ray_error_requires_the_original_response_and_explicit_engine_failure():
    error = {"message": "generation aborted", "type": "InternalServerError", "code": 500}
    assert ray_online.engine_error({"error": error}, "one", "fixture")
    assert ray_online.engine_error({"object": "error", **error}, "one", "fixture")
    for frame in ({"error": {**error, "id": "cmpl-other"}}, {"object": "error", **error, "model": "other"},
                  {"error": {}}, {"status": "cancelled"}, {"choices": [{"index": 0, "finish_reason": "abort"}]}):
        assert not ray_online.engine_error(frame, "one", "fixture")


def test_ray_request_keeps_prompt_out_of_process_arguments_and_closes_the_input_handle(monkeypatch, tmp_path):
    from pilot_infra import ray_node

    prompt = "秘密需求\n" + "\x00" * 64000
    args = {"request_id": "specific", "service_id": "ray", "attempt": "b" * 32, "prompt": prompt}
    handles = []
    def docker(argv, timeout):
        assert argv[0:3] == ["exec", "--detach", "--env-file"] and argv[-1] == "generate"
        assert prompt not in " ".join(argv) and "specific" not in " ".join(argv)
        fd = int(argv[3].rsplit("/", 1)[1])
        handles.append(fd)
        if sys.platform == "linux":
            data = Path(argv[3]).read_bytes()
        else:
            data = ray_node.os.read(fd, 100000)
        name, envelope = data.split(b"=", 1)
        assert name == b"PILOT_RAY_REQUEST" and base64.b64decode(json.loads(envelope)["prompt"]).decode() == prompt
        return SimpleNamespace(stdout="")
    with ExitStack() as stack:
        if not hasattr(ray_node.os, "memfd_create"):
            backing = stack.enter_context(tempfile.TemporaryFile(dir=tmp_path))
            monkeypatch.setattr(ray_node.os, "memfd_create", lambda *_: ray_node.os.dup(backing.fileno()), raising=False)
            monkeypatch.setattr(ray_node.os, "MFD_CLOEXEC", 1, raising=False)
        assert ray_node.online_action(SimpleNamespace(docker=docker), "c" * 64, "generate", args) == {"submitted": True}
        with pytest.raises(OSError):
            ray_node.os.fstat(handles[0])
