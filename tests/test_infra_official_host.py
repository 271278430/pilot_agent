"""Installed official Preset/Subagent/Web integration with a scripted model."""

import json
import os
import socket
import subprocess
import time
import uuid
from pathlib import Path

import httpx
import pytest

from pilot_host.cli import composition
from repopilot.harness import dsh_executable
from repopilot.mock_model import ScriptedModel
from tests.intent_fixture import with_intent_fixture
from tests.test_pilot_infra import plan, setup


def seed_browser_image_history(root, draft):
    """Store a past probe in the disposable registry; the node has no active executor."""
    from pilot_infra.asset_service import AssetService
    from pilot_infra.distributed_recipes import render_commands
    from pilot_infra.fleet_worker import model_manifest
    from tests.test_fleet_assets import recipe

    assets = AssetService(root)
    registry = assets.registry
    node = draft["nodes"][0]
    server = registry.get(node["server_id"])
    registry.save({"request_id": uuid.uuid4().hex, "server_id": "browser-candidate", "label": "Browser candidate",
                   "connection": {"transport": "manual"}})
    model = assets.save({"request_id": uuid.uuid4().hex, "asset_id": "browser-model", "kind": "model",
                 "server_id": server["id"], "label": "Browser test model",
                 "source": {"kind": "existing", "location": "/models/browser-fixture"}})
    hybrid = assets.save({"request_id": uuid.uuid4().hex, "asset_id": "browser-hybrid", "kind": "model",
                          "server_id": server["id"], "label": "Browser hybrid fixture",
                          "source": {"kind": "existing", "location": "/models/browser-hybrid"}})
    checkpoint = root / "browser-hybrid"
    checkpoint.mkdir()
    (checkpoint / "config.json").write_text(json.dumps({"num_hidden_layers": 8, "num_attention_heads": 8,
        "hidden_size": 512, "num_key_value_heads": 2, "layer_types": ["linear_attention"] * 6 + ["full_attention"] * 2}))
    (checkpoint / "tokenizer.json").write_text("{}")
    (checkpoint / "model.safetensors").write_bytes(b"fixture")
    hybrid.update(status="ready", prepared={"path": hybrid["source"]["location"], "manifest": model_manifest(checkpoint)})
    node_id = "a" * 64
    registry.node_check_result(server["id"], server["revision"], {
        "ready": True, "node_identity": node_id, "received_at": time.time() - 86400,
        "server_revision": server["revision"],
    })
    stack = {**recipe(), "capabilities": ["pd"], "image_probe_profile": "sglang_pd"}
    assets.save_stack({"expected_revision": 0, "recipe": stack})
    image_id = "sha256:" + "d" * 64
    image = assets.save({"request_id": uuid.uuid4().hex, "asset_id": node["image_asset"], "kind": "image",
                         "server_id": server["id"], "label": "Browser test image", "stack_id": stack["id"],
                         "source": {"kind": "existing", "location": image_id}})
    commands = render_commands(draft)
    diagnostics = {}
    for name, role in (("sglang_server_help", "prefill"), ("sglang_router_help", "router")):
        flags = {flag for flag in commands[role] if flag.startswith("--")}
        if role == "prefill":
            flags.remove("--context-length")
        diagnostics[name] = {"status": "ok", "available_flags": sorted(flags)}
    environment = {"modules": {"sglang": True}, "python_path": None, "probe_profile": "sglang_pd", "probe_accelerator": "musa",
                   "cli_checks": dict.fromkeys([*diagnostics, "sglang_router_engine"], True),
                   "cli_diagnostics": diagnostics}
    op_id = uuid.uuid4().hex
    operation = {"id": op_id, "asset_id": image["asset_id"], "server_id": server["id"], "status": "completed",
                 "revision": image["revision"], "probe_gpu_id": 7, "executor_snapshot": {"node_identity": node_id},
                 "node": {"result": {"probe_gpu_id": 7, "digest": image_id, "environment": environment}}}
    with registry.db() as db:
        db.execute("UPDATE fleet_assets SET data=? WHERE id=?", (json.dumps(hybrid), hybrid["asset_id"]))
        db.execute("INSERT INTO fleet_operations VALUES(?,?,?,?)",
                   (op_id, uuid.uuid4().hex, image["asset_id"], json.dumps(operation)))
    return model["asset_id"], hybrid["asset_id"]


def record_browser_pd_runs(root, monkeypatch):
    from tests.test_distributed_planning import tcp_plan as distributed_plan
    from tests.test_pd_host_lifecycle import prepare_host_site

    examples = []
    with monkeypatch.context() as patch:
        call, _, site, pins = prepare_host_site(root, patch)
        def wrong_destination(action, reply):
            if action == "collect" and reply["scope"]["role"] == "decode":
                reply["result"]["ranks"][0]["received_location_sha256"] = "0" * 64

        for case in ("verified", "destination_mismatch"):
            title = "Browser PD " + case
            task = call("create", **{**distributed_plan(), "request_id": "browser-" + case, "title": title})
            if case == "destination_mismatch":
                site.mutate = wrong_destination
            review = call("review", task_id=task["id"])
            running = call("start", task_id=task["id"], expected_digest=review["review_digest"])
            if case == "verified":
                assert running["status"] == "running"
                assert call("stop", task_id=task["id"])["restored"]
            else:
                assert running["status"] == "failed" and running["restored"]
            result = call("inspect", task_id=task["id"], run_id=running["run_id"])["formal_run"]
            assert result["request_verified"] == (case == "verified") and all(result["restored_roles"].values())
            if case == "destination_mismatch":
                assert result["transfer_verification"]["reason"] == case
            examples.append({"title": title, "run": result})
        pins.unlink()
    return examples


@pytest.mark.parametrize(
    "repo_repair,chat_plan",
    [(False, False), (True, False), pytest.param("both", False, marks=pytest.mark.pilot_scenario("resource_selection", workflow="expert_delegation")),
     (False, True), (False, "workbench"),
     pytest.param(False, "owner-optimization", marks=pytest.mark.pilot_scenario("online_optimization", workflow="tuning_canary_rollback")),
     pytest.param(False, "distributed", marks=pytest.mark.pilot_scenario("cross_node")),
     pytest.param(False, "current-service", marks=pytest.mark.pilot_scenario("online_optimization", workflow="browser_business_quality")),
     pytest.param(False, "calibration", marks=pytest.mark.pilot_scenario("resource_selection", workflow="browser_calibration_delivery"))],
)
def test_native_machine_task_and_optional_expert_keep_one_root(tmp_path, repo_repair, chat_plan, monkeypatch):
    if chat_plan in ("current-service", "calibration") and not os.environ.get("PILOT_TEST_PLAYWRIGHT"):
        pytest.skip("Chromium and Playwright are required for the Owner acceptance workflow")
    project = Path(__file__).resolve().parents[1]
    if chat_plan == "calibration":
        from tests.test_deployment_advice import calibration_fleet

        domain, *_ = calibration_fleet(tmp_path, monkeypatch, [0, 1], free_mib=29500)
        service = domain.infra
    elif chat_plan == "distributed" and os.environ.get("PILOT_TEST_PLAYWRIGHT"):
        from pilot_infra.service import InfraService

        formal_examples = record_browser_pd_runs(tmp_path, monkeypatch)
        service = InfraService(tmp_path)
    else:
        service = setup(tmp_path)
    if chat_plan == "workbench":
        from tests.test_build_workbench import service as build_fixture

        builds = build_fixture(tmp_path)
    home = tmp_path / ".local/harness-web"
    home.mkdir(parents=True)
    inbox = tmp_path / "runs/harness-inbox"
    inbox.mkdir(parents=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    seen, counts = [], {"root": 0, "expert": 0}
    root_id = None
    task_id = None
    source_hash = None
    stage = 1
    trace_observations = []

    def respond(body):
        names = {t["function"]["name"] for t in body.get("tools", [])}
        # Delegation tools are intentionally hidden while only drafting or
        # observing. Identify the caller by its actual session context.
        root_marker = f"Session: {root_id}; parent:"
        role = "root" if root_id and any(root_marker in json.dumps(m) for m in body.get("messages", [])) else "expert"
        counts[role] += 1
        seen.append((role, names))
        if chat_plan:
            if chat_plan == "calibration":
                return None
            if chat_plan == "distributed":
                return ("pilot_infra_distributed_readiness", {}) if counts[role] == 1 else None
            if chat_plan == "workbench":
                from tests.test_build_workbench import plan as build_plan

                if counts[role] == 1:
                    return ("pilot_infra_workbench_plan", build_plan())
                if counts[role] == 2:
                    return ("pilot_infra_workbench_status", {})
                return None
            return ("pilot_infra_plan", {"request_id": "native-chat-plan", "plan": plan()})
        if counts[role] == 1:
            return "pilot_infra_status", {}
        if role == "root" and counts[role] == 2:
            return "repo_specialist" if repo_repair and (
                repo_repair != "both" or stage == 2
            ) else "infra_specialist", {
                "description": "Analyze current approved scope",
                "prompt": "Read pilot_infra_status and send the observed machine/quota to the parent. No deployment.",
            }
        if not repo_repair and role == "expert" and counts[role] == 2:
            return "session_trace", {"session_id": root_id}
        if not repo_repair and role == "expert" and counts[role] == 3:
            trace_observations.append(body["messages"][-1])
            return "send_message", {
                "agent_id": root_id,
                "message": "Same-root history verified after execution cwd change; GPU quota remains [7].",
            }
        repair = repo_repair and "pilot_infra_source_write" in names
        if role == "expert" and repair and counts[role] == 2:
            return "pilot_infra_source_write", {
                "expected_sha256": source_hash,
                "content": "def build_options():\n    return {}\n",
            }
        if role == "expert" and counts[role] == (3 if repair else 2):
            return "send_message", {
                "agent_id": root_id,
                "message": "Whole-machine business scope; admitted execution GPUs are [7]. No GPU action performed.",
            }
        return None

    def rpc(client, endpoint, args, channel="api"):
        r = client.post(
            f"http://127.0.0.1:{port}/{channel}/{endpoint}",
            json={
                "type": "client-request",
                "rpcId": uuid.uuid4().hex,
                "method": endpoint,
                "payload": {"args": args} if channel == "api" else args,
            },
        )
        r.raise_for_status()
        result = r.json()["result"]
        assert result["ok"], result
        return result["value"]

    with ScriptedModel([], responder=with_intent_fixture(respond)) as model:
        patch = composition(
            project,
            {
                "REPOPILOT_MODEL": "scripted-infra",
                "REPOPILOT_BASE_URL": model.url,
                "PILOT_CLIENT_URL": f"http://127.0.0.1:{port}",
            },
        settings_root=tmp_path,
        )
        for row in patch[-1]["insert"]:
            if "root" in row.get("config", {}):
                row["config"]["root"] = str(tmp_path)
        for row in patch:
            if row.get("id") == "working-directory":
                row["config"]["defaultDirectory"] = str(inbox)
        (home / "patch.json").write_text(json.dumps(patch), encoding="utf-8")
        cmd = [
            dsh_executable(),
            "--profile",
            "web",
            "--patch",
            str(home / "patch.json"),
            "--no-open",
            "--port",
            str(port),
        ]
        if os.name == "nt":
            cmd = ["cmd.exe", "/c", *cmd]
        with (home / "host.log").open("wb") as log:
            process = subprocess.Popen(
                cmd,
                cwd=inbox,
                stdout=log,
                stderr=log,
                env={
                    **os.environ,
                    "DSH_HOME": str(home),
                    "REPOPILOT_API_KEY": "fixture-key",
                    "PYTHONPATH": str(project / "src"),
                    **({"DOCKER_HOST": "tcp://127.0.0.1:1", "DOCKER_CONTEXT": ""} if chat_plan == "current-service" else {}),
                },
            )
        client = httpx.Client(follow_redirects=True, timeout=90)
        try:
            html = None
            startup_deadline = time.monotonic() + 90
            while time.monotonic() < startup_deadline:
                assert process.poll() is None, (home / "host.log").read_text(errors="replace")
                if (home / "entry.json").is_file():
                    try:
                        html = client.get(json.loads((home / "entry.json").read_text())["url"])
                        if html.status_code == 200:
                            break
                    except httpx.TransportError:
                        pass
                time.sleep(0.2)
            assert html is not None and html.status_code == 200, "The isolated Pilot Host did not serve its entry within 90 seconds"
            assert "@pilot/infra-domain" in html.text
            assert "@deepseek-ai/dsh-client-hmr" not in html.text
            if chat_plan == "owner-optimization":
                from pilot_infra.contracts import IDLE_PAUSE_REASON

                root = rpc(client, "create", {"request_id": "owner-settlement", "plan": plan()}, "pilot-infra-api")
                session, tid = root["sessionId"], root["task"]["id"]
                experiment = "f" * 32
                service.store.update(tid, status="running", phase="optimization", deadline_epoch=time.time() + 240,
                                     execution_mode="manual", owner_optimization_id=experiment)
                control = rpc(client, "create", {"request_id": "agent-settlement", "plan": plan(title="Settlement control")}, "pilot-infra-api")
                service.store.update(control["task"]["id"], status="running", phase="inspect", deadline_epoch=time.time() + 240, execution_mode="agent")
                deadline = time.monotonic() + 50
                while service.store.get(control["task"]["id"])["state"]["status"] != "paused" and time.monotonic() < deadline:
                    time.sleep(0.2)
                assert service.store.get(control["task"]["id"])["state"]["error"] == IDLE_PAUSE_REASON
                state = rpc(client, "view", {"session_id": session, "verify_service": False}, "pilot-infra-api")["task"]["state"]
                assert state["status"] == "running" and state["owner_optimization_id"] == experiment and not seen
                return
            if chat_plan == "calibration":
                from pilot_infra.worker import run
                from tests.test_capacity_calibration import (
                    eligible_calibration_traces,
                    install_calibration_node,
                )
                from tests.test_deployment_advice import (
                    activate_review_template,
                    run_calibrated_trial_fixture,
                )
                from tests.test_pilot_infra import start

                browser = ["node", str(project / "tests/calibration_browser.mjs")]
                entry = json.loads((home / "entry.json").read_text())["url"]
                def visit(**stage):
                    subprocess.run(browser, input=json.dumps({"url": entry, **stage}), text=True, check=True, timeout=140)

                def current_advice():
                    return domain.readiness({"model_asset": "model-0"}, owner=True)["deployment_advice"]

                def activate(template):
                    root = rpc(client, "new-session", {}, "pilot-infra-api")["sessionId"]
                    return activate_review_template(domain, root, template)

                visit()
                with service.store.db() as db:
                    proposals = [json.loads(row[0]) for row in db.execute("SELECT data FROM resource_proposals")]
                    assert len(proposals) == 1 and proposals[0]["status"] == "activated"
                    task = service.store.get(proposals[0]["task_id"])
                    assert task["plan"]["kind"] == "capacity_calibration" and task["state"]["status"] == "draft"
                    assert task["state"]["session_id"] == proposals[0]["root_session"]
                    assert db.execute("SELECT COUNT(*) FROM operations").fetchone()[0] == 0
                assert not model.requests
                install_calibration_node(monkeypatch, eligible_calibration_traces)
                job = start(service, task)["state"]["active_job"]
                result = run(tmp_path, job)
                assert result.get("passed") is True, result
                memory = result["observations"]["phase_memory_samples"]
                visit(measurement={"job": job, **{phase: memory[phase]["sampled_max_used_mib"][0] for phase in ("loaded", "generated")}})
                with service.store.db() as db:
                    reviewed = [json.loads(row[0]) for row in db.execute("SELECT data FROM resource_proposals WHERE id<>?", (proposals[0]["id"],))]
                assert len(reviewed) == 1 and reviewed[0]["status"] == "activated"
                assert reviewed[0]["recommendation_evidence"]["calibration"]["job_id"] == job
                trial = service.store.get(reviewed[0]["task_id"])
                assert trial["state"]["status"] == "draft" and trial["plan"]["kind"] == "deploy_verify"
                assert trial["state"]["session_id"] != task["state"]["session_id"]
                assert trial["plan"]["authorization_id"] != task["plan"]["authorization_id"]
                assert not service.store.operations(trial["id"]) and len(service.store.operations(task["id"])) == 1
                assert not model.requests
                first_job = run_calibrated_trial_fixture(domain, trial, monkeypatch)
                target = next(t for t in current_advice()["calibration"]["targets"] if t["gpu_ids"] == [0, 1])
                second_calibration = activate(target["proposal_template"])
                second_job = start(service, second_calibration)["state"]["active_job"]
                assert run(tmp_path, second_job)["passed"]
                advice = current_advice()
                second_trial = next(o for o in [advice["preferred"], *advice["alternatives"]] if o["tensor_parallel_size"] == 2)
                paired = activate(second_trial["proposal_template"])
                paired_job = run_calibrated_trial_fixture(domain, paired, monkeypatch)
                report = current_advice()["layout_comparison"]
                assert report["status"] == "measured" and report["winner"], report
                assert [r["job_id"] for r in report["results"]] == [first_job, paired_job]
                trial_jobs = set()
                for tested in (trial, paired):
                    wait = rpc(client, "session/wait", {"request": {"sessionId": tested["state"]["session_id"], "timeoutMs": 30000}})
                    assert wait["reason"] == "idle"
                    trial_jobs.update(op["id"] for op in service.store.operations(tested["id"]))
                for body in model.requests:
                    notices = [json.dumps(m["content"], ensure_ascii=False) for m in body["messages"]
                               if m["role"] == "user" and "The bounded Infra Job settled." in str(m["content"])]
                    assert notices and any(job in notices[-1] for job in trial_jobs)
                before_review = len(model.requests)
                visit(decision={"jobs": [first_job, paired_job]})
                with service.store.db() as db:
                    assert [row[0] for row in db.execute("SELECT id FROM deployment_decisions")] == [report["evidence_sha256"]]
                    assert not db.execute("SELECT 1 FROM locks").fetchone()
                    assert not db.execute("SELECT 1 FROM deployment_decision_shares").fetchone()
                assert len(model.requests) == before_review
                return
            if chat_plan == "current-service":
                from pilot_infra.worker import run
                from tests.test_pilot_infra import FakeEngine, start

                entry = json.loads((home / "entry.json").read_text())["url"]
                subprocess.run(["node", str(project / "tests/calibration_browser.mjs")],
                               input=json.dumps({"url": entry, "businessQuality": True}), text=True, check=True, timeout=210)
                quality_task, = service.store.list()
                assert quality_task["plan"]["title"] == "Browser quality acceptance" and quality_task["state"]["status"] == "draft"
                assert "quality_cases" not in quality_task["plan"]["workload"] and not service.store.operations(quality_task["id"])
                title = "Browser service acceptance"
                created = rpc(client, "create", {"request_id": "browser-service", "plan": plan(title=title)}, "pilot-infra-api")
                task, session = created["task"], created["sessionId"]
                task = start(service, service.store.get(task["id"]))
                candidate = service.candidate(task, {"request_id": "browser-frozen", "serving": task["plan"]["serving"], "reason": title})
                launch = service.submit(task, "launch", candidate["id"])["job_id"]
                monkeypatch.setattr("pilot_infra.worker.machine_probe", lambda: {"scripted": True})
                run(tmp_path, launch, FakeEngine)
                service.control(task["id"], "pause", {"request_id": "browser-pause", "expected_revision": task["revision"]})
                before = rpc(client, "view", {"session_id": session}, "pilot-infra-api")
                assert "test-current-service" in before["actions"] and before["service_launch_job_id"] == launch
                subprocess.run(["node", str(project / "tests/current_service_browser.mjs")],
                               input=json.dumps({"url": json.loads((home / "entry.json").read_text())["url"], "title": title}),
                               text=True, check=True, timeout=100)
                expected = {"candidate_id": candidate["id"], "launch_job_id": launch, "session_id": session}
                submitted = [e["data"] for e in service.store.events(task["id"]) if e["kind"] == "job_submitted" and e["data"]["action"] == "test"]
                assert len(submitted) == 1 and submitted[0]["owner_launch_job_id"] == launch
                job = submitted[0]["id"]
                assert rpc(client, "test-current-service", expected, "pilot-infra-api")["job_id"] == job
                deadline = time.monotonic() + 35
                while service.store.operation(job)["status"] in {"submitted", "running"} and time.monotonic() < deadline:
                    time.sleep(0.2)
                assert service.store.operation(job)["status"] == "failed"
                after = rpc(client, "view", {"session_id": session}, "pilot-infra-api")
                assert sum(e["kind"] == "job_submitted" and e["data"]["action"] == "test" for e in after["events"]) == 1
                assert after["task"]["state"]["status"] == "paused" and after["budget"] == before["budget"] and not seen
                assert "test-current-service" not in after["actions"]
                task = service.store.update(task["id"], execution_mode="manual")
                rpc(client, "resource-session-permission", {"session_id": session, "mode": "review"}, "pilot-infra-api")
                resume = {"session_id": session, "request_id": "verify-fixture", "expected_revision": task["revision"]}
                task = rpc(client, "resume", resume, "pilot-infra-api")["task"]
                assert task["state"]["execution_mode"] == "manual" and not seen
                recorded = service.submit(task, "test", candidate["id"])["job_id"]
                run(tmp_path, recorded, FakeEngine, lambda *args: {})
                task = service.store.get(task["id"])
                service.control(task["id"], "pause", {"request_id": "pause-verified-fixture", "expected_revision": task["revision"]})
                receipt = rpc(client, "view", {"session_id": session, "verify_service": False}, "pilot-infra-api")["current_acceptance"]
                assert receipt["verification"] == "recorded" and receipt["job_id"] == recorded
                subprocess.run(["node", str(project / "tests/current_service_browser.mjs")],
                               input=json.dumps({"url": json.loads((home / "entry.json").read_text())["url"], "title": title, "recordedJob": recorded}),
                               text=True, check=True, timeout=210)
                assert not seen
                return
            if chat_plan:
                root_id = rpc(client, "new-session", {}, "pilot-infra-api")["sessionId"]
                if chat_plan == "distributed":
                    rpc(client, "resource-session-permission", {"session_id": root_id, "mode": "observe"}, "pilot-infra-api")
                rpc(
                    client,
                    "session/prompt",
                    {
                        "request": {
                            "sessionId": root_id,
                            "requestId": "native-chat-input",
                            "mode": "queue",
                            "content": [
                                {
                                    "type": "text",
                                    "text": (
                                        "只读检查跨机 PD 的登记状态和执行阻塞，不创建任务。"
                                        if chat_plan == "distributed"
                                        else "请创建登记源码配方的隔离编译方案，保存草稿等Owner准备。"
                                        if chat_plan == "workbench"
                                        else "请为登记模型创建推理部署和验证方案，保存草稿等Owner开始。"
                                    ),
                                }
                            ],
                        }
                    },
                )
                deadline = time.monotonic() + 60
                while time.monotonic() < deadline:
                    idle = rpc(
                        client,
                        "session/wait",
                        {"request": {"sessionId": root_id, "timeoutMs": 5000}},
                    )
                    if chat_plan == "distributed":
                        if counts["root"] >= 2 and idle.get("reason") == "idle":
                            break
                        time.sleep(0.1)
                        continue
                    if chat_plan == "workbench":
                        build = builds.bound(root_id)
                        if build:
                            sessions = rpc(client, "session/list", {"_request": {}})["items"]
                            row = next(s for s in sessions if s["sessionId"] == root_id)
                            if not row["running"]:
                                break
                        time.sleep(0.1)
                        continue
                    view = rpc(client, "view", {"session_id": root_id}, "pilot-infra-api")
                    if view.get("task") and idle.get("reason") == "idle":
                        break
                    time.sleep(0.3)
                if chat_plan == "distributed":
                    assert counts == {"root": 2, "expert": 0}, (counts, idle)
                    assert "pilot_infra_distributed_readiness" in seen[0][1]
                    events = rpc(client, "session/events", {"request": {"address": {"kind": "session", "sessionId": root_id}, "maxMessages": 100}})["records"]
                    results = [event["event"]["data"]["message"] for event in events if event["event"]["type"] == "tool/result"]
                    assert len(results) == 1 and results[0]["isError"] is False
                    result = json.loads(results[0]["content"][0]["text"])
                    assert result["ready_for_execution"] is False and result["execution_blockers"]
                    assert not service.store.list()
                    if os.environ.get("PILOT_TEST_PLAYWRIGHT"):
                        from tests.test_distributed_planning import plan as distributed_plan

                        draft = distributed_plan()
                        draft["title"] = "Browser PD readiness"
                        draft["nodes"][0]["server_id"] = "a100-server"
                        model_asset, hybrid_asset = seed_browser_image_history(tmp_path, draft)
                        asset_ids = {row["asset_id"] for row in rpc(client, "asset-catalog", {}, "pilot-infra-api")["assets"]}
                        experiment_label = "Browser experiment model"
                        proposal = service.call_tool("asset_propose", root_id, "infra-lead", {
                            "request_id": "browser-experiment-proposal", "asset_id": "browser-experiment-model",
                            "kind": "model", "server_id": draft["nodes"][0]["server_id"], "label": experiment_label,
                            "source": {"kind": "existing", "location": "/models/browser-experiment"},
                        })
                        task = rpc(client, "distributed-create", draft, "pilot-infra-api")
                        inspection = rpc(client, "distributed-inspect", {"task_id": task["id"]}, "pilot-infra-api")
                        assert inspection["integrity"] and not inspection["ready_for_execution"]
                        first = inspection["nodes"][0]["authority"]
                        assert first["missing_gpu_ids"] == [0] and len(first["missing_port_roles"]) == 3
                        history = inspection["nodes"][0]["historical_image_probe"]
                        assert history["scope"] == "historical" and history["probe_gpu_id"] == 7
                        assert history["preparation"][0]["missing_flags"] == ["--context-length"]
                        artifacts = tmp_path / "browser-readiness"
                        artifacts.mkdir()
                        subprocess.run(
                            ["node", str(project / "tests/distributed_readiness_browser.mjs")],
                            input=json.dumps({"url": json.loads((home / "entry.json").read_text())["url"],
                                              "inspection": inspection, "modelAsset": model_asset, "hybridAsset": hybrid_asset,
                                              "experimentLabel": experiment_label, "formalExamples": formal_examples,
                                              "artifacts": str(artifacts)}),
                            text=True, check=True, timeout=240,
                        )
                        after = rpc(client, "asset-catalog", {}, "pilot-infra-api")
                        assert {row["asset_id"] for row in after["assets"]} == asset_ids
                        assert next(p for p in after["proposals"] if p["id"] == proposal["id"])["status"] == "retired"
                    return
                assert counts["root"] == 1, (counts, idle)
                if chat_plan == "workbench":
                    assert build["status"] == "draft" and not build["active_operation"]
                    assert (
                        "pilot_infra_workbench_plan" in seen[0][1]
                        and "pilot_infra_workbench_patch" not in seen[0][1]
                    )
                    sessions = rpc(client, "session/list", {"_request": {}})["items"]
                    row = next(s for s in sessions if s["sessionId"] == root_id)
                    assert row["projections"]["values"]["title"] == build["plan"]["title"]
                    builds.prepare(build["id"])
                    rpc(
                        client,
                        "session/prompt",
                        {
                            "request": {
                                "sessionId": root_id,
                                "requestId": "native-workbench-review",
                                "mode": "queue",
                                "content": [
                                    {
                                        "type": "text",
                                        "text": "Read the prepared workbench status only. Do not build or delegate.",
                                    }
                                ],
                            }
                        },
                    )
                    deadline = time.monotonic() + 60
                    while time.monotonic() < deadline:
                        idle = rpc(
                            client,
                            "session/wait",
                            {"request": {"sessionId": root_id, "timeoutMs": 5000}},
                        )
                        if counts["root"] >= 3:
                            sessions = rpc(client, "session/list", {"_request": {}})["items"]
                            row = next(s for s in sessions if s["sessionId"] == root_id)
                            if not row["running"]:
                                break
                    assert counts == {"root": 3, "expert": 0}, (counts, idle)
                    assert not row["running"], idle
                    # Official context deltas become model messages, while
                    # first-turn facts remain history. Check the latest domain
                    # block without assuming its provider transport role.
                    workbench_contexts = [
                        [
                            json.dumps(message)
                            for message in request.get("messages", [])
                            if f"Session: {root_id}; parent:" in json.dumps(message)
                        ]
                        for request in [
                            r
                            for r in model.requests
                            if not any(
                                "PILOT_BUSINESS_INTENT_CLASSIFIER" in json.dumps(m)
                                for m in r.get("messages", [])
                            )
                        ][1:]
                    ]
                    assert all(messages for messages in workbench_contexts)
                    current_contexts = [messages[-1] for messages in workbench_contexts]
                    assert all("Prepared node software workbench" in text for text in current_contexts)
                    assert all(
                        "No task is approved" not in text and "Planning only:" not in text
                        for text in current_contexts
                    )
                    assert all("not_validated" in text for text in current_contexts)
                    assert not builds.task(build["id"])["results"]
                    return
                assert view["task"]["state"]["session_id"] == root_id
                assert view["task"]["state"]["status"] == "draft"
                assert not view["task"]["state"]["active_job"]
                sessions = rpc(client, "session/list", {"_request": {}})["items"]
                row = next(s for s in sessions if s["sessionId"] == root_id)
                assert row["projections"]["values"]["title"] == plan()["title"]
                return
            result = rpc(
                client,
                "create",
                {"request_id": "native-infra-plan", "plan": plan(strategy="multi")},
                "pilot-infra-api",
            )
            root_id = str(result["sessionId"])
            t = result["task"]
            task_id = t["id"]
            if repo_repair:
                from hashlib import sha256

                source = service.workspace(t) / "adapter.py"
                source.write_text('def build_options():\n    return {"temperature": 1}\n')
                source_hash = sha256(source.read_bytes()).hexdigest()
                fixture_id = "a" * 32
                service.store.event(
                    task_id,
                    "job_settled",
                    {
                        "id": fixture_id,
                        "action": "adapter_check",
                        "status": "failed",
                        "candidate_id": "c1",
                        "evidence": f"jobs/{fixture_id}/result.json",
                        "result": {"passed": False, "failure_layer": "adapter"},
                    },
                )
                service.store.update(task_id, notified_jobs=[fixture_id])
                if repo_repair == "both":
                    infra_fixture_id = "b" * 32
                    service.store.event(
                        task_id,
                        "job_settled",
                        {
                            "id": infra_fixture_id,
                            "action": "launch",
                            "status": "failed",
                            "candidate_id": "c1",
                            "evidence": f"jobs/{infra_fixture_id}/result.json",
                            "result": {
                                "passed": False,
                                "failure_layer": "runtime",
                                "error": "CUDA out of memory",
                            },
                        },
                    )
                    service.store.update(task_id, notified_jobs=[fixture_id, infra_fixture_id])
            rpc(
                client,
                "start",
                {
                    "session_id": root_id,
                    "request_id": "native-infra-start",
                    "expected_revision": t["revision"],
                },
                "pilot-infra-api",
            )
            # Official root idle can precede child notification and the domain
            # settlement timer. Wait for business settlement, not a fixed number
            # of immediate session/wait responses (eight could take only 2.4 s).
            deadline = time.monotonic() + (180 if os.name == "nt" else 60)
            while time.monotonic() < deadline:
                rpc(client, "session/wait", {"request": {"sessionId": root_id, "timeoutMs": 5000}})
                view = rpc(client, "view", {"session_id": root_id}, "pilot-infra-api")
                if view["task"]["state"]["status"] == "paused":
                    break
                time.sleep(0.3)
            assert counts["expert"] >= 2, (counts, seen)
            if not repo_repair:
                assert trace_observations and root_id in json.dumps(trace_observations)
                assert not any("Error:" in json.dumps(value) for value in trace_observations)
            if repo_repair == "both":
                assert view["task"]["state"]["strategy"]["experts"] == [
                    "infra-expert",
                    "repo-expert",
                ]
                stage = 2
                counts.update(root=0, expert=0)
                rpc(
                    client,
                    "resume",
                    {
                        "session_id": root_id,
                        "request_id": "native-second-expert",
                        "expected_revision": view["task"]["revision"],
                    },
                    "pilot-infra-api",
                )
                deadline = time.monotonic() + (180 if os.name == "nt" else 60)
                while time.monotonic() < deadline:
                    rpc(
                        client,
                        "session/wait",
                        {"request": {"sessionId": root_id, "timeoutMs": 5000}},
                    )
                    view = rpc(client, "view", {"session_id": root_id}, "pilot-infra-api")
                    if view["task"]["state"]["status"] == "paused":
                        break
                    time.sleep(0.3)
                assert counts["expert"] >= 3, (counts, seen)
                experts = [names for role, names in seen if role == "expert"]
                assert any("pilot_infra_source_write" in names for names in experts)
                assert any("pilot_infra_source_write" not in names for names in experts)
            assert view["task"]["id"] == t["id"] and view["task"]["state"]["session_id"] == root_id
            assert view["task"]["state"]["status"] == "paused", view
            assert not view["task"]["state"]["experiments"]
            assert all("bash" not in names for _, names in seen)
            assert all(
                "pilot_infra_launch" not in names for role, names in seen if role == "expert"
            )
            if repo_repair:
                assert source.read_text() == "def build_options():\n    return {}\n"
                assert any(e["kind"] == "source_edit" for e in service.store.events(task_id))
        finally:
            client.close()
            if os.name == "nt":
                subprocess.run(
                    ["taskkill", "/PID", str(process.pid), "/T", "/F"],
                    capture_output=True,
                    check=False,
                )
            else:
                process.terminate()
            process.wait(timeout=15)
