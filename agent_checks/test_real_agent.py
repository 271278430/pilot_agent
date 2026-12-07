"""Read-only, isolated native Host evaluation using explicitly supplied model credentials."""

import json
import os
import re
import socket
import subprocess
import time
import uuid
from copy import deepcopy
from pathlib import Path

import httpx
import pytest

from pilot_host.cli import composition, prepare_profile
from pilot_infra.service import InfraService
from repopilot.harness import dsh_executable


@pytest.mark.skipif(not os.environ.get("PILOT_AGENT_EVAL_API_KEY") or not os.environ.get("PILOT_AGENT_EVAL_BASE_URL"),
                    reason="A real-model evaluation requires explicit local credentials")
def test_real_models_answer_read_only_questions_without_creating_tasks(tmp_path):
    project = Path(__file__).resolve().parents[1]
    InfraService(tmp_path)
    home = tmp_path / ".local/harness-web"
    home.mkdir(parents=True)
    inbox = tmp_path / "runs/harness-inbox"
    inbox.mkdir(parents=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    patch = composition(project, {"REPOPILOT_MODEL": "glm-5.3",
                                  "REPOPILOT_BASE_URL": os.environ["PILOT_AGENT_EVAL_BASE_URL"],
                                  "PILOT_CLIENT_URL": f"http://127.0.0.1:{port}"}, settings_root=tmp_path)
    for item in patch[-1]["insert"]:
        if "root" in item.get("config", {}):
            item["config"]["root"] = str(tmp_path)
    for item in patch:
        if item.get("id") == "working-directory":
            item["config"]["defaultDirectory"] = str(inbox)
        if item.get("id") == "sandbox-policy":
            item["config"]["workspaceRoot"] = str(inbox)
        if item.get("id") == "llm-pi-ai":
            providers = item["config"]["providers"]
            apps = providers["apps"]
            flash = deepcopy(apps)
            flash["models"] = [{**apps["models"][0], "id": "glm-5.3-flash", "contextWindow": 32768}]
            providers["pilot_model_" + "a" * 32] = flash
    path = home / "patch.json"
    path.write_text(json.dumps(patch), encoding="utf-8")
    prepare_profile(home, path)
    cmd = [dsh_executable(), "--profile", "web", "--no-open", "--port", str(port)]
    if os.name == "nt":
        cmd = ["cmd.exe", "/c", *cmd]
    with (home / "host.log").open("wb") as log:
        process = subprocess.Popen(cmd, cwd=inbox, stdout=log, stderr=log,
                                   env={**os.environ, "DSH_HOME": str(home),
                                        "REPOPILOT_API_KEY": os.environ["PILOT_AGENT_EVAL_API_KEY"],
                                        "PYTHONPATH": str(project / "src")})
    client = httpx.Client(follow_redirects=True, timeout=60, trust_env=False)
    try:
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            assert process.poll() is None, "Isolated Host exited before startup"
            if (home / "entry.json").is_file():
                try:
                    if client.get(json.loads((home / "entry.json").read_text())["url"]).status_code == 200:
                        break
                except httpx.TransportError:
                    pass
            time.sleep(.2)
        else:
            pytest.fail("Isolated Host startup timed out")

        def rpc(method, args, channel="api"):
            response = client.post(f"http://127.0.0.1:{port}/{channel}/{method}", json={
                "type": "client-request", "rpcId": uuid.uuid4().hex, "method": method,
                "payload": {"args": args} if channel == "api" else args})
            response.raise_for_status()
            result = response.json()["result"]
            assert result["ok"], result.get("error", {}).get("code", "RPC failed")
            return result["value"]

        def events(sid):
            records = rpc("session/events", {"request": {"address": {"kind": "session", "sessionId": sid},
                                                          "maxMessages": 300}})["records"]
            return [r["event"] for r in records if "event" in r]

        def turn(sid, prompt):
            start = len(events(sid))
            submitted = time.monotonic()
            rpc("session/prompt", {"request": {"sessionId": sid, "requestId": uuid.uuid4().hex, "mode": "queue",
                                              "content": [{"type": "text", "text": prompt}]}})
            while time.monotonic() - submitted < 180:
                rpc("session/wait", {"request": {"sessionId": sid, "timeoutMs": 5000}})
                fresh = events(sid)[start:]
                ends = [e for e in fresh if e["type"] == "turn/end"]
                if ends:
                    break
            else:
                pytest.fail("Real-model turn timed out")
            assert ends[-1]["data"]["reason"]["kind"] == "completed", "Real-model turn did not finish normally"
            messages = [e["data"]["message"] for e in fresh if e["type"] == "assistant/message"]
            answer = ''.join(b['text'] for b in messages[-1]['content'] if b['type'] == 'text').strip()
            assert answer, "Real model returned no final text"
            calls = [e["data"].get("name") for e in fresh if e["type"] == "tool/call"]
            return answer, calls, time.monotonic() - submitted

        for model, provider in (("glm-5.3", "apps"), ("glm-5.3-flash", "pilot_model_" + "a" * 32)):
            sid = rpc("session/create", {"request": {"cwd": str(inbox), "agentPreset": "infra-lead"}})["sessionId"]
            rpc("session/selectModel", {"request": {"sessionId": sid, "provider": provider,
                                                    "model": model, "reasoningEffort": "low"}})
            before = rpc("runtime-diagnostics", {}, "pilot-infra-api")["stages"]
            answer, calls, elapsed = turn(sid, "能告诉我一些物理知识吗")
            assert '推理' in answer and len(answer) < 320 and not calls
            after = rpc("runtime-diagnostics", {}, "pilot-infra-api")["stages"]
            for stage in ("intent_classification", "model_stream"):
                assert before[stage]["counts"] == after[stage]["counts"], stage
            print(f"{model}: scope notice {elapsed:.2f}s, 0 provider calls, 0 tools", flush=True)
            _, calls, elapsed = turn(sid, "请解释 Pilot 主控和专家的职责，说明能力边界；只解释，不创建任务或修改资源。")
            forbidden = {"pilot_infra_plan", "pilot_infra_launch", "pilot_infra_resource_execute",
                         "pilot_infra_workbench_run", "pilot_infra_network_run", "pilot_infra_finish"}
            assert not forbidden.intersection(calls), f"{model} attempted a prohibited operation"
            print(f"{model}: project question {elapsed:.2f}s, {len(calls)} tools", flush=True)
            for prompt, expected in [("仅根据给定部署规划计算：Prefill 占用 3 张 GPU，Decode 占用 2 张 GPU，"
                                      "共需几张？只输出阿拉伯数字。", "5"),
                                     ("如果 Decode 再增加 1 张 GPU，合计需几张？只输出阿拉伯数字。", "6")]:
                before = rpc("runtime-diagnostics", {}, "pilot-infra-api")["stages"]
                answer, calls, elapsed = turn(sid, prompt)
                assert re.fullmatch(rf"{expected}[.。]?", answer), f"{model} GPU planning/context answer mismatch"
                assert not calls, "GPU planning only needs the supplied inputs"
                after = rpc("runtime-diagnostics", {}, "pilot-infra-api")["stages"]
                assert before["intent_classification"]["counts"] == after["intent_classification"]["counts"]
                assert after["model_stream"]["counts"]["ok"] == before["model_stream"]["counts"]["ok"] + 1
                print(f"{model}: {expected}, {elapsed:.2f}s, {len(calls)} tools", flush=True)
        assert not InfraService(tmp_path).store.list()
    finally:
        client.close()
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True, check=False)
        else:
            process.terminate()
        process.wait(timeout=20)
