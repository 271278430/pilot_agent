"""Check native expert completion and domain settlement without real devices."""

import json
import os
import socket
import subprocess
import time
import uuid
from pathlib import Path

import httpx

from pilot_host.cli import composition, prepare_profile
from pilot_infra.engine import model_manifest
from pilot_infra.service import InfraService
from repopilot.harness import dsh_executable
from repopilot.mock_model import ScriptedModel
from tests.test_host_settings import wait_for_host


def test_expert_finishes_before_business_task_pauses(tmp_path):
    model_dir = tmp_path / "models/fixture"
    model_dir.mkdir(parents=True)
    (model_dir / "config.json").write_text('{"vocab_size":152000}')
    (model_dir / "model.safetensors").write_bytes(b"fixture, not real weights")
    local = tmp_path / ".local"
    local.mkdir()
    (local / "infra-assets.json").write_text(json.dumps({
        "machines": [{"id": "a100-server", "allowed_gpu_ids": [7], "observed_gpu_ids": list(range(8))}],
        "models": [{"id": "fixture", "path": str(model_dir), "manifest_digest": model_manifest(model_dir)["digest"]}],
        "images": [{"id": "sglang-fixture", "digest": "sha256:" + "a" * 64}],
        "adapter_image": "sha256:" + "b" * 64,
    }))
    service = InfraService(tmp_path, spawn_jobs=False)
    project = Path(__file__).resolve().parents[1]
    home = local / "harness-web"
    home.mkdir()
    inbox = tmp_path / "runs/harness-inbox"
    inbox.mkdir(parents=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    counts = {"root": 0, "expert": 0}
    root_id = None
    child = None
    continued = set()

    def respond(body):
        names = {item["function"]["name"] for item in body.get("tools", [])}
        role = "root" if names & {"infra_specialist", "repo_specialist"} else "expert"
        counts[role] += 1
        if child:
            if role in continued:
                return None
            continued.add(role)
            return "send_message", {"agent_id": child if role == "root" else root_id,
                                    "message": "Recheck prior findings." if role == "root" else "Resumed inspection complete."}
        if counts[role] == 1:
            return "pilot_infra_status", {}
        if role == "root" and counts[role] == 2:
            return "infra_specialist", {"description": "Inspect approved scope", "prompt": "Read status only; do not deploy."}
        if role == "expert" and counts[role] == 2:
            return "send_message", {"agent_id": root_id, "message": "Read-only inspection complete; no GPU action."}
        return None

    with ScriptedModel([], responder=respond) as model:
        patch = composition(project, {"REPOPILOT_MODEL": "scripted-infra", "REPOPILOT_BASE_URL": model.url,
                                      "PILOT_CLIENT_URL": f"http://127.0.0.1:{port}"}, settings_root=tmp_path)
        for item in patch[-1]["insert"]:
            if "root" in item.get("config", {}):
                item["config"]["root"] = str(tmp_path)
        for item in patch:
            if item.get("id") == "working-directory":
                item["config"]["defaultDirectory"] = str(inbox)
        path = home / "patch.json"
        path.write_text(json.dumps(patch), encoding="utf-8")
        prepare_profile(home, path)
        command = [dsh_executable(), "--profile", "web", "--no-open", "--port", str(port)]
        if os.name == "nt":
            command = ["cmd.exe", "/c", *command]
        client = httpx.Client(follow_redirects=True, timeout=60, trust_env=False)
        process = None

        def launch():
            nonlocal process
            with (home / "host.log").open("ab") as log:
                process = subprocess.Popen(command, cwd=inbox, stdout=log, stderr=log,
                    env={**os.environ, "DSH_HOME": str(home), "REPOPILOT_API_KEY": "fixture-key",
                         "PYTHONPATH": str(project / "src")})
            wait_for_host(home, process, client)

        def stop():
            nonlocal process
            if process is None:
                return
            if os.name == "nt":
                subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True, check=False)
            else:
                process.terminate()
            process.wait(timeout=20)
            process = None

        try:
            launch()

            def rpc(method, args, channel="pilot-infra-api"):
                response = client.post(f"http://127.0.0.1:{port}/{channel}/{method}", json={
                    "type": "client-request", "rpcId": uuid.uuid4().hex, "method": method,
                    "payload": {"args": args} if channel == "api" else args})
                response.raise_for_status()
                result = response.json()["result"]
                assert result["ok"], result.get("error", {}).get("message", "RPC failure")
                return result["value"]

            def settled():
                deadline = time.monotonic() + 180
                while time.monotonic() < deadline:
                    rpc("session/wait", {"request": {"sessionId": root_id, "timeoutMs": 5000}}, "api")
                    view = rpc("view", {"session_id": root_id})
                    if view["task"]["state"]["status"] == "paused":
                        return view["task"]
                    time.sleep(.3)
                raise AssertionError("Expert and root did not settle")

            def returns():
                records = rpc("session/events", {"request": {"address": {"kind": "session", "sessionId": root_id},
                                                             "maxMessages": 200}}, "api")["records"]
                return [row["event"]["data"] for row in records if row.get("event", {}).get("type") == "user/message"
                        and row["event"]["data"].get("source", {}).get("kind") == "agent-message"]

            draft = rpc("create", {"request_id": "expert-fixture", "plan": {
                "title": "推理部署测试", "goal": "验证登记服务的身份和输出协议",
                "model_asset": "fixture", "image_asset": "sglang-fixture", "strategy": "multi"}})
            root_id = str(draft["sessionId"])
            task = draft["task"]
            rpc("start", {"session_id": root_id, "request_id": "expert-start", "expected_revision": task["revision"]})
            task = settled()
            assert counts["expert"] >= 2, counts
            assert not service.store.get(task["id"])["state"]["active_job"]
            returned = returns()
            assert len(returned) == 1 and "Read-only inspection complete" in json.dumps(returned[0])
            child = returned[0]["source"]["senderSessionId"]
            assert child != root_id
            meters = tmp_path / "runs/harness-policy"
            assert not (meters / child / "meter.json").exists()
            meter = json.loads((meters / root_id / "meter.json").read_text())
            assert meter["calls"] == len(model.requests) == sum(counts.values())
            assert (meter["input_tokens"], meter["output_tokens"]) == (100 * meter["calls"], 20 * meter["calls"])
            assert not meter["estimated"] and not meter.get("unreported_calls")
            stop()
            launch()
            assert json.loads((meters / root_id / "meter.json").read_text()) == meter
            rpc("resume", {"session_id": root_id, "request_id": "expert-resume", "expected_revision": task["revision"]})
            settled()
            returned = returns()
            assert len(returned) == 2 and "Resumed inspection complete" in json.dumps(returned[-1])
            assert returned[-1]["source"]["senderSessionId"] == child and continued == {"root", "expert"}
            resumed = json.loads((meters / root_id / "meter.json").read_text())
            assert resumed["calls"] > meter["calls"] and resumed["calls"] == len(model.requests)
            assert (resumed["input_tokens"], resumed["output_tokens"]) == (100 * resumed["calls"], 20 * resumed["calls"])
            assert not (meters / child / "meter.json").exists() and not resumed.get("unreported_calls")
        finally:
            client.close()
            stop()
