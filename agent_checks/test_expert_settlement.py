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

    def respond(body):
        names = {item["function"]["name"] for item in body.get("tools", [])}
        role = "root" if names & {"infra_specialist", "repo_specialist"} else "expert"
        counts[role] += 1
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
        with (home / "host.log").open("wb") as log:
            process = subprocess.Popen(command, cwd=inbox, stdout=log, stderr=log,
                env={**os.environ, "DSH_HOME": str(home), "REPOPILOT_API_KEY": "fixture-key",
                     "PYTHONPATH": str(project / "src")})
        client = httpx.Client(follow_redirects=True, timeout=60, trust_env=False)
        try:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                assert process.poll() is None
                if (home / "entry.json").is_file():
                    try:
                        if client.get(json.loads((home / "entry.json").read_text())["url"]).status_code == 200:
                            break
                    except httpx.TransportError:
                        pass
                time.sleep(.2)
            else:
                raise AssertionError("Fixture Host startup timed out")

            def rpc(method, args, channel="pilot-infra-api"):
                response = client.post(f"http://127.0.0.1:{port}/{channel}/{method}", json={
                    "type": "client-request", "rpcId": uuid.uuid4().hex, "method": method,
                    "payload": {"args": args} if channel == "api" else args})
                response.raise_for_status()
                result = response.json()["result"]
                assert result["ok"], result.get("error", {}).get("message", "RPC failure")
                return result["value"]

            draft = rpc("create", {"request_id": "expert-fixture", "plan": {
                "title": "推理部署测试", "goal": "验证登记服务的身份和输出协议",
                "model_asset": "fixture", "image_asset": "sglang-fixture", "strategy": "multi"}})
            root_id = str(draft["sessionId"])
            task = draft["task"]
            rpc("start", {"session_id": root_id, "request_id": "expert-start", "expected_revision": task["revision"]})
            deadline = time.monotonic() + 180
            while time.monotonic() < deadline:
                rpc("session/wait", {"request": {"sessionId": root_id, "timeoutMs": 5000}}, "api")
                view = rpc("view", {"session_id": root_id})
                if view["task"]["state"]["status"] == "paused":
                    break
                time.sleep(.3)
            assert counts["expert"] >= 2, counts
            assert view["task"]["state"]["status"] == "paused", (counts, view["task"]["state"]["status"])
            assert not service.store.get(task["id"])["state"]["active_job"]
        finally:
            client.close()
            if os.name == "nt":
                subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True, check=False)
            else:
                process.terminate()
            process.wait(timeout=20)
