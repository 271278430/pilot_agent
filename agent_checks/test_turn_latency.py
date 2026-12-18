"""Exercise short, read-only turns through an isolated native host."""

import json
import os
import socket
import subprocess
import time
import uuid
from pathlib import Path

import httpx

from pilot_host.cli import composition, prepare_profile
from pilot_infra.service import InfraService
from repopilot.harness import dsh_executable
from repopilot.mock_model import ScriptedModel


def test_short_turns_avoid_unnecessary_models_and_keep_business_help(tmp_path):
    project = Path(__file__).resolve().parents[1]
    InfraService(tmp_path)
    home = tmp_path / ".local/harness-web"
    home.mkdir(parents=True)
    inbox = tmp_path / "runs/harness-inbox"
    inbox.mkdir(parents=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with ScriptedModel([], responder=lambda _: "Pilot can help deploy and verify inference services.") as model:
        patch = composition(project, {"REPOPILOT_MODEL": "fixture", "REPOPILOT_BASE_URL": model.url,
                                      "PILOT_CLIENT_URL": f"http://127.0.0.1:{port}"}, settings_root=tmp_path)
        for row in patch[-1]["insert"]:
            if "root" in row.get("config", {}):
                row["config"]["root"] = str(tmp_path)
        for row in patch:
            if row.get("id") == "working-directory":
                row["config"]["defaultDirectory"] = str(inbox)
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
                assert process.poll() is None, "Isolated host exited"
                if (home / "entry.json").is_file():
                    try:
                        if client.get(json.loads((home / "entry.json").read_text())["url"]).status_code == 200:
                            break
                    except httpx.TransportError:
                        pass
                time.sleep(.2)
            else:
                raise AssertionError("Isolated host startup timed out")

            def rpc(method, args, channel="api"):
                response = client.post(f"http://127.0.0.1:{port}/{channel}/{method}", json={
                    "type": "client-request", "rpcId": uuid.uuid4().hex, "method": method,
                    "payload": {"args": args} if channel == "api" else args})
                response.raise_for_status()
                result = response.json()["result"]
                assert result["ok"], result.get("error", {}).get("message", "RPC failed")
                return result["value"]

            sid = rpc("session/create", {"request": {"cwd": str(inbox), "agentPreset": "infra-lead"}})["sessionId"]

            def records(session_id):
                return rpc("session/events", {"request": {"address": {"kind": "session", "sessionId": session_id},
                                                         "maxMessages": 300}})["records"]

            def turn(session_id, prompt, expected_end="completed"):
                first = len(records(session_id))
                start = time.monotonic()
                rpc("session/prompt", {"request": {"sessionId": session_id, "requestId": uuid.uuid4().hex,
                    "mode": "queue", "content": [{"type": "text", "text": prompt}]}})
                while time.monotonic() - start < 60:
                    rpc("session/wait", {"request": {"sessionId": session_id, "timeoutMs": 5000}})
                    events = [r['event'] for r in records(session_id)[first:]]
                    if any(e['type'] == 'turn/end' for e in events):
                        break
                else:
                    raise AssertionError(f'Turn did not complete: {prompt}')
                assert any(e['type'] == 'turn/end' and e['data']['reason']['kind'] == expected_end for e in events)
                assert not any(e['type'] == 'tool/call' for e in events)
                if expected_end == "error":
                    assert "401" in json.dumps(events)
                    return
                message = next(e['data']['message'] for e in reversed(events) if e['type'] == 'assistant/message')
                answer = ''.join(b['text'] for b in message['content'] if b['type'] == 'text')
                return answer, time.monotonic() - start

            stages = rpc("runtime-diagnostics", {}, "pilot-infra-api")["stages"]
            for prompt in ["你好", "能告诉我一些物理知识吗", "1+1等于几？", "再解释一遍", "请写一首诗"]:
                answer, elapsed = turn(sid, prompt)
                assert '推理' in answer and len(answer) < 320, (prompt, answer)
                assert not model.requests, prompt
                print(f"{prompt} {elapsed:.2f}s, 0 provider calls, 0 tool calls", flush=True)
            after = rpc("runtime-diagnostics", {}, "pilot-infra-api")["stages"]
            for stage in ["intent_classification", "model_stream"]:
                assert stages[stage]["counts"] == after[stage]["counts"], stage

            turn(sid, "你会些什么")
            assert len(model.requests) == 1, "A clear capability question should skip auxiliary classification"
            capability_request = json.dumps(model.requests[-1], ensure_ascii=False)
            assert "Answer project questions using this current developer-maintained help" in capability_request
            for detailed, question in [
                (False, "请解释 Pilot 主控和专家的职责，说明能力边界；只解释，不创建任务或修改资源。"),
                (True, "Explain the responsibilities of Pilot’s lead and specialists in detail, with examples."),
            ]:
                # A fresh session keeps previous guide snapshots out of the asserted provider payload.
                role_session = rpc("session/create", {"request": {"cwd": str(inbox), "agentPreset": "infra-lead"}})["sessionId"]
                before = rpc("runtime-diagnostics", {}, "pilot-infra-api")["stages"]
                prior_requests = len(model.requests)
                turn(role_session, question)
                after = rpc("runtime-diagnostics", {}, "pilot-infra-api")["stages"]
                assert len(model.requests) == prior_requests + 1
                assert after["intent_classification"]["counts"] == before["intent_classification"]["counts"]
                assert after["model_stream"]["counts"]["ok"] == before["model_stream"]["counts"]["ok"] + 1
                payload = json.dumps(model.requests[-1]["messages"], ensure_ascii=False)
                assert "只读分析整机和任务证据" in payload and "在获准工作副本中读取" in payload
                assert "Answer the role question" in payload
                assert ("one short sentence per requested role" in payload) == (not detailed)
                assert ("在手动填写方案选择协作偏好" in payload) == detailed
                assert "在「设置 → 模型设置」保存供应商连接" not in payload
            assert not InfraService(tmp_path).store.list()
            diagnostics = rpc("runtime-diagnostics", {}, "pilot-infra-api")
            assert diagnostics["stages"]["read_queue"]["samples"] > 0
            assert diagnostics["stages"]["read_execution"]["samples"] > 0
            assert diagnostics["stages"]["model_stream"]["counts"]["ok"] == 3
            assert diagnostics["stages"]["model_first_text"]["samples"] >= 1
            assert diagnostics["stages"]["model_first_text"]["p95_ms"] is None
            model.mode = "unauthorized"
            before = diagnostics["stages"]["model_stream"]
            requests_before = len(model.requests)
            turn(sid, "仅根据给定部署规划计算：Prefill 占用 3 张 GPU，Decode 占用 2 张 GPU，共需几张？只输出阿拉伯数字。", "error")
            after = rpc("runtime-diagnostics", {}, "pilot-infra-api")["stages"]["model_stream"]
            assert len(model.requests) == requests_before + 1
            assert after["counts"]["error"] == before["counts"]["error"] + 1
            assert after["counts"]["ok"] == before["counts"]["ok"]
            assert after["samples"] == before["samples"]
        finally:
            client.close()
            if os.name == "nt":
                subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True, check=False)
            else:
                process.terminate()
            process.wait(timeout=20)
