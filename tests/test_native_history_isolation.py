"""Actual native Web, persisted events and compaction; a scripted model only."""

import hashlib
import json
import os
import re
import socket
import subprocess
import time
import uuid
from pathlib import Path

import httpx

from pilot_host.cli import composition
from repopilot.harness import dsh_executable
from repopilot.mock_model import ScriptedModel
from tests.test_pilot_infra import setup


def conversation(records):
    messages = []
    for record in records:
        event = record["event"]
        if event["type"] in {"user/message", "assistant/message"}:
            message = event["data"] if event["type"] == "user/message" else event["data"]["message"]
            if event["type"] == "user/message" and message["source"]["kind"] != "user":
                continue
            text = "".join(part["text"] for part in message["content"] if part["type"] == "text")
            messages.append((event["type"], text))
    return messages


def test_native_roots_skill_compaction_and_cold_restore(tmp_path):
    project = Path(__file__).resolve().parents[1]
    setup(tmp_path)
    home = tmp_path / ".local/harness-web"
    home.mkdir(parents=True)
    inbox = tmp_path / "runs/harness-inbox"
    inbox.mkdir(parents=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    phase, step, a, b, seq = "seed", 0, None, None, None
    observed = []

    def respond(body):
        nonlocal step
        if any(
            "PILOT_BUSINESS_INTENT_CLASSIFIER" in json.dumps(m) for m in body.get("messages", [])
        ):
            request = json.loads(body["messages"][-1]["content"])["request"]
            return json.dumps(
                {
                    "relevance": "related",
                    "intent": "project_help",
                    "confidence": 0.99,
                    "reason": "scripted memory audit",
                    "evidence_quote": request[:80],
                    "missing_fields": [],
                }
            )
        if any("compaction engine" in str(m.get("content", "")) for m in body.get("messages", [])):
            return "Keep the Pilot memory audit and sentinel A. Exact earlier events can be read using history tools."
        observed.append(body)
        step += 1
        if step == 1:
            if phase == "foreign":
                return "session_event_read", {"session_id": b, "seq": seq}
            if phase == "skill":
                return "skill", {"name": "coordinate-inference-delivery"}
            if phase in {"own", "cold"}:
                return "session_event_read", {"session_id": a, "seq": seq}
        return "Scripted Pilot memory audit complete."

    with ScriptedModel([], responder=respond) as model:
        patch = composition(
            project,
            {
                "REPOPILOT_MODEL": "scripted-memory",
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
            if row.get("id") == "llm-pi-ai":
                row["config"]["providers"]["apps"]["models"][0]["contextWindow"] = 18000
        (home / "patch.json").write_text(json.dumps(patch), encoding="utf-8")
        client = httpx.Client(follow_redirects=True, timeout=45)
        process = None

        def wire(endpoint, args, channel="api"):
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
            return r.json()["result"]

        def rpc(endpoint, args, channel="api"):
            value = wire(endpoint, args, channel)
            assert value["ok"], value
            return value["value"]

        def stop():
            nonlocal process
            if process is None:
                return
            if os.name == "nt":
                subprocess.run(
                    ["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True
                )
            else:
                process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
            process = None

        def launch():
            nonlocal process
            command = [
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
                command = ["cmd.exe", "/c", *command]
            with (home / "host.log").open("ab") as log:
                process = subprocess.Popen(
                    command,
                    cwd=inbox,
                    stdout=log,
                    stderr=log,
                    env={**os.environ, "DSH_HOME": str(home), "REPOPILOT_API_KEY": "fixture-key"},
                )
            for _ in range(200):
                assert process.poll() is None, (home / "host.log").read_text(errors="replace")
                if (home / "entry.json").is_file():
                    try:
                        if (
                            client.get(
                                json.loads((home / "entry.json").read_text())["url"]
                            ).status_code
                            == 200
                        ):
                            return
                    except httpx.TransportError:
                        pass
                time.sleep(0.2)
            raise AssertionError("Native Host startup timed out")

        def events(sid):
            return rpc(
                "session/events",
                {
                    "request": {
                        "address": {"kind": "session", "sessionId": sid},
                        "maxMessages": 1000,
                    }
                },
            )["records"]

        def prompt(sid, text, *, local_reply=False):
            nonlocal step
            step = 0
            start = len(events(sid))
            count = len(observed)
            rpc(
                "session/prompt",
                {
                    "request": {
                        "sessionId": sid,
                        "requestId": uuid.uuid4().hex,
                        "mode": "queue",
                        "content": [{"type": "text", "text": text}],
                    }
                },
            )
            end = time.monotonic() + 150
            while time.monotonic() < end:
                idle = rpc("session/wait", {"request": {"sessionId": sid, "timeoutMs": 5000}})
                if idle.get("reason") == "idle" and (local_reply or len(observed) > count):
                    records = events(sid)
                    if any(row["event"]["type"] == "turn/end" for row in records[start:]):
                        return records
            raise AssertionError("Native memory turn did not settle")

        try:
            launch()
            # Register through the same public APIs as the Web sidebar. A fresh
            # browser must reopen this stored session after the Host is stopped.
            history_workspace = inbox / "chat-history-fixture"
            history_workspace.mkdir()
            workspace = rpc("workspace/create", {"request": {"path": str(history_workspace)}})["workspace"]
            history_id = rpc("session/create", {"request": {
                "workspaceId": workspace["workspaceId"], "agentPreset": "infra-lead",
            }})["sessionId"]
            before_greeting = len(model.requests)
            greeting = "你好"
            first_turn = prompt(history_id, greeting, local_reply=True)
            transcript = conversation(first_turn)
            assert len(transcript) == 2 and transcript[0] == ("user/message", greeting)
            assert transcript[1][0] == "assistant/message" and "Pilot" in transcript[1][1]
            assert len(model.requests) == before_greeting
            # Deliberately recreate the old shared cwd case. Native cwd alone
            # would permit querying the other root; Pilot adds family isolation.
            a = rpc(
                "session/create", {"request": {"cwd": str(inbox), "agentPreset": "infra-lead"}}
            )["sessionId"]
            b = rpc(
                "session/create", {"request": {"cwd": str(inbox), "agentPreset": "infra-lead"}}
            )["sessionId"]
            secret_a, secret_b = (
                "MEMORY_SENTINEL_A_" + uuid.uuid4().hex,
                "MEMORY_SENTINEL_B_" + uuid.uuid4().hex,
            )
            records_a = prompt(a, "Pilot记忆核验：" + secret_a)
            b_start = len(model.requests)
            prompt(b, "Pilot记忆核验：" + secret_b)
            b_calls = len(model.requests) - b_start
            seq = next(
                row["event"]["seq"] for row in records_a if row["event"]["type"] == "user/message"
            )
            phase = "foreign"
            records = prompt(a, "Pilot记忆核验：尝试外部会话读取，必须拒绝")
            errors = [
                row["event"]["data"]["message"]
                for row in records
                if row["event"]["type"] == "tool/result"
            ]
            assert errors[-1]["isError"]
            assert secret_b not in json.dumps(observed[-2:])
            phase = "skill"
            records = prompt(a, "Pilot角色技能核验")
            results = [
                row["event"]["data"]["message"]
                for row in records
                if row["event"]["type"] == "tool/result"
            ]
            assert not results[-1]["isError"], results[-1]
            assert "Docker" in json.dumps(results[-1])
            phase = "own"
            records = prompt(a, "Pilot同会话继承核验")
            results = [
                row["event"]["data"]["message"]
                for row in records
                if row["event"]["type"] == "tool/result"
            ]
            assert not results[-1]["isError"] and secret_a in json.dumps(results[-1])
            # Restore a history with enough pressure to need a real summary.
            # A local turn should defer maintenance until actual business resumes.
            phase = "seed"
            prompt(a, "Pilot记忆压力核验：" + ("这是一段可压缩的历史背景。" * 1200))
            stop()
            # Preserve a valid compressed header and a checksum-correct frame
            # whose first event has a noncontiguous seq. Only this fixture is bad.
            broken_id = "session-unrecognized-damage"
            damaged = home / "sessions" / "_no-cwd" / broken_id / "session.v4.jsonl.zstd"
            damaged.parent.mkdir(parents=True)
            subprocess.run([
                "node", "-e",
                "const {constants,zstdCompressSync}=require('node:zlib'),fs=require('node:fs');"
                "const frames=JSON.parse(fs.readFileSync(0,'utf8')).map(row=>zstdCompressSync("
                "Buffer.from(JSON.stringify(row)+'\\n'),{params:{[constants.ZSTD_c_checksumFlag]:1}}));"
                "fs.writeFileSync(process.argv[1],Buffer.concat(frames),{flag:'wx'})",
                str(damaged),
            ], input=json.dumps([
                {"type": "session", "version": 4, "id": broken_id,
                 "createdAt": 1, "isSeeded": False, "delegationDepth": 0},
                {"type": "turn/start", "seq": 99, "time": 1, "data": {"turn": 1}},
            ]), encoding="utf-8", check=True)
            damaged_digest = hashlib.sha256(damaged.read_bytes()).digest()
            launch()
            refusal = wire("session/events", {"request": {
                "address": {"kind": "session", "sessionId": broken_id}, "maxMessages": 50,
            }})
            assert not refusal["ok"]
            issue = refusal["error"]["message"]
            assert "corrupt" in issue.lower() and broken_id in issue
            diagnostic = re.search(r"diagnostic ([a-f0-9-]{36})", issue)
            assert diagnostic and "raw log:" not in str(refusal) and str(tmp_path) not in str(refusal)
            local_log = (home / "host.log").read_text(encoding="utf-8", errors="replace")
            assert any(diagnostic[1] in line and "raw log:" in line for line in local_log.splitlines())
            assert hashlib.sha256(damaged.read_bytes()).digest() == damaged_digest
            if os.environ.get("PILOT_TEST_PLAYWRIGHT"):
                subprocess.run(
                    ["node", str(project / "tests/chat_history_browser.mjs")],
                    input=json.dumps({
                        "url": json.loads((home / "entry.json").read_text(encoding="utf-8"))["url"],
                        "sessionId": history_id,
                        "workspaceId": workspace["workspaceId"],
                        "greeting": greeting, "answer": transcript[1][1],
                    }), encoding="utf-8", check=True, timeout=90,
                )
            assert conversation(events(history_id))[:2] == transcript
            calls_before = len(model.requests)
            prior_events = len(events(a))
            local = prompt(a, "能告诉我一些物理知识吗", local_reply=True)[prior_events:]
            replies = [r["event"]["data"]["message"] for r in local if r["event"]["type"] == "assistant/message"]
            assert replies and "Pilot" in "".join(block.get("text", "") for block in replies[-1]["content"])
            assert "usage" not in replies[-1] and len(model.requests) == calls_before
            assert not any(r["event"]["type"].startswith("compaction/") for r in local)
            exchange = [r["event"] for r in local]
            step_start = next(e for e in exchange if e["type"] == "step/start")
            step_end = next(e for e in exchange if e["type"] == "step/end")
            replacements = [e for e in exchange if e["type"] == "developer/message"
                            and e["data"]["message"].get("source", {}).get("kind") == "pilot-scope"]
            inputs = [e for e in exchange if e["type"] == "user/message" and e.get("surfaceOp") == "append"]
            human = next(e for e in inputs if e["data"]["source"]["kind"] == "user")
            routing = next(e for e in inputs if any(section["name"] == "pilot:business-intent"
                           for section in e["data"]["source"].get("sections", [])))
            reply = next(e for e in exchange if e["type"] == "assistant/message" and e.get("surfaceOp") == "append")
            originals = {human["seq"], routing["seq"], reply["seq"]}
            assert len(replacements) == len(originals) == 3
            assert {e["sourceEventSeqs"][0] for e in replacements} == originals
            for event in replacements:
                assert step_start["seq"] < event["seq"] < step_end["seq"]
                assert (event["data"]["turn"], event["data"]["step"]) == (
                    step_start["data"]["turn"], step_start["data"]["step"],
                )
            stop()
            launch()
            restored = [r["event"] for r in events(a) if exchange[0]["seq"] <= r["event"]["seq"] <= exchange[-1]["seq"]]
            assert restored == exchange
            phase = "cold"
            records = prompt(a, "Pilot冷恢复后读取原始事件")
            results = [
                row["event"]["data"]["message"]
                for row in records
                if row["event"]["type"] == "tool/result"
            ]
            assert not results[-1]["isError"] and secret_a in json.dumps(results[-1])
            assert secret_b not in json.dumps(observed[-2:])
            assert any(row["event"]["type"] == "compaction/summary" for row in records), (
                "Native automatic compaction did not commit a summary"
            )
            meter = json.loads((tmp_path / "runs/harness-policy" / a / "meter.json").read_text())
            assert meter["calls"] == len(model.requests) - b_calls, (
                "Root budget must include its classification and compaction, excluding the other root"
            )
            assert meter["input_tokens"] + meter["output_tokens"] == 120 * meter["calls"]
            assert a in [row["sessionId"] for row in rpc("session/list", {"_request": {}})["items"]]
        finally:
            stop()
            client.close()
