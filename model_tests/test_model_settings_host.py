"""Model setup and per-session protocol selection through an isolated native Host."""
import json
import os
import socket
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import pytest

from pilot_host.cli import composition, prepare_profile
from pilot_host.settings_cli import main as settings_main
from pilot_infra.service import InfraService
from repopilot.harness import dsh_executable
from repopilot.mock_model import ScriptedModel


def with_intent_fixture(responder):
    def respond(body):
        if any("PILOT_BUSINESS_INTENT_CLASSIFIER" in json.dumps(m, ensure_ascii=False)
               for m in body.get("messages", []) if m.get("role") == "system"):
            request = json.loads(body["messages"][-1]["content"])["request"]
            return json.dumps({"relevance": "related", "intent": "domain_question", "confidence": 0.99,
                               "reason": "fixture", "evidence_quote": request, "missing_fields": []}, ensure_ascii=False)
        return responder(body)
    return respond

class MessagesFixture:
    """Local Anthropic-compatible server that records actual native requests."""

    def __init__(self):
        self.requests = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                if urlsplit(self.path).path != "/anthropic/v1/models":
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"data":[{"id":"claude-fixture"}]}')

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                owner.requests.append({"path": self.path, "key": self.headers.get("x-api-key"),
                                       "version": self.headers.get("anthropic-version"), "body": body})
                if "PILOT_BUSINESS_INTENT_CLASSIFIER" in json.dumps(body, ensure_ascii=False):
                    answer = json.dumps({"relevance": "related", "intent": "domain_question", "confidence": 0.99,
                                         "reason": "fixture", "evidence_quote": "你能部署Qwen吗", "missing_fields": []}, ensure_ascii=False)
                else:
                    answer = "原生消息协议已接收"
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream" if body.get("stream") else "application/json")
                self.end_headers()
                if not body.get("stream"):
                    self.wfile.write(json.dumps({"content": [{"type": "text", "text": answer}],
                                                 "usage": {"input_tokens": 10, "output_tokens": 1}}).encode())
                    return
                events = [
                    {"type": "message_start", "message": {"id": "fixture-message", "type": "message",
                        "role": "assistant", "model": body["model"], "content": [], "stop_reason": None,
                        "stop_sequence": None, "usage": {"input_tokens": 10, "output_tokens": 1}}},
                    {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
                    {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": answer}},
                    {"type": "content_block_stop", "index": 0},
                    {"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                     "usage": {"output_tokens": 1}},
                    {"type": "message_stop"},
                ]
                for event in events:
                    self.wfile.write(("event: " + event["type"] + "\ndata: " + json.dumps(event, ensure_ascii=False) + "\n\n").encode())
                self.wfile.flush()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server.server_port}/anthropic"

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


def test_fresh_host_can_configure_model_before_first_conversation(tmp_path, capsys):
    """A fresh Web host must expose settings without contacting a placeholder provider."""
    project = Path(__file__).resolve().parents[1]
    InfraService(tmp_path)
    home = tmp_path / ".local/harness-web"
    home.mkdir(parents=True)
    inbox = tmp_path / "runs/harness-inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    with ScriptedModel([], responder=with_intent_fixture(lambda _: "Pilot模型连接成功")) as model:
        patch = composition(project, {"REPOPILOT_MODEL": "", "REPOPILOT_BASE_URL": "",
                                      "PILOT_CLIENT_URL": f"http://127.0.0.1:{port}"},
                            settings_root=tmp_path)
        # This profile supplies Pilot's model settings in place of the stock
        # model UI, whose own onboarding remains available to other profiles.
        assert any(row.get("id") == "ui-settings-models" and row.get("disabled") for row in patch)
        for row in patch[-1]["insert"]:
            if "root" in row.get("config", {}):
                row["config"]["root"] = str(tmp_path)
        for row in patch:
            if row.get("id") == "working-directory":
                row["config"]["defaultDirectory"] = str(inbox)
            if row.get("id") == "sandbox-policy":
                row["config"]["workspaceRoot"] = str(inbox)
        patch_path = home / "patch.json"
        patch_path.write_text(json.dumps(patch), encoding="utf-8")
        prepare_profile(home, patch_path)
        command = [dsh_executable(), "--profile", "web", "--no-open", "--port", str(port)]
        if os.name == "nt":
            command = ["cmd.exe", "/c", *command]
        log = (home / "host.log").open("wb")
        process = subprocess.Popen(command, cwd=inbox, stdout=log, stderr=log,
                                   env={**os.environ, "DSH_HOME": str(home),
                                        "REPOPILOT_API_KEY": "", "PYTHONPATH": str(project / "src")})
        client = httpx.Client(follow_redirects=True, timeout=60, trust_env=False)

        def rpc(method, payload, channel="pilot-host-settings-api"):
            if channel == "api":
                payload = {"args": payload}
            response = client.post(f"http://127.0.0.1:{port}/{channel}/{method}", json={
                "type": "client-request", "rpcId": uuid.uuid4().hex, "method": method, "payload": payload})
            assert response.status_code == 200
            return response.json()["result"]

        try:
            for _ in range(200):
                assert process.poll() is None, (home / "host.log").read_text(errors="replace")
                if (home / "entry.json").is_file():
                    try:
                        if client.get(json.loads((home / "entry.json").read_text())["url"]).status_code == 200:
                            break
                    except httpx.TransportError:
                        pass
                time.sleep(0.2)
            else:
                raise AssertionError("Fresh Web host did not become ready")

            view = rpc("view", {})
            assert view["ok"] and view["value"]["desired"]["model"]["setup_required"] is True
            assert not view["value"]["pending"], "Fresh settings must not report a synchronization change before an edit"
            settings_main(["--root", str(tmp_path), "view"])
            assert json.loads(capsys.readouterr().out)["desired"]["model"]["setup_required"]
            with pytest.raises(ValueError, match="does not match"):
                settings_main(["--root", str(tmp_path), "--port", str(2 if port == 1 else 1), "view"])
            assert not rpc("sync", {"expected_revision": 0})["ok"]
            session_id = "fresh-setup"
            assert rpc("session/create", {"request": {"sessionId": session_id, "cwd": str(inbox),
                                                    "agentPreset": "supervisor"}}, "api")["ok"]
            assert rpc("session/prompt", {"request": {"sessionId": session_id, "requestId": "before-setup",
                                                    "mode": "queue", "content": [{"type": "text", "text": "你好"}]}}, "api")["ok"]
            assert rpc("session/wait", {"request": {"sessionId": session_id}}, "api")["ok"]
            events = rpc("session/events", {"request": {"address": {"kind": "session", "sessionId": session_id},
                                                        "maxMessages": 100}}, "api")
            assert "请先在“模型设置”中配置并同步模型" in json.dumps(events, ensure_ascii=False)
            assert not model.requests

            provider = {"id": "apps", "display_name": "Fixture provider", "base_url": model.url,
                        "auth_required": True, "api_key": "fixture-provider-key"}
            saved = rpc("save", {"section": "provider", "provider": provider, "expected_revision": 0})
            assert saved["ok"] and "fixture-provider-key" not in json.dumps(saved)
            config = {"config_id": "apps", "model_id": "fresh-fixture", "base_url": model.url,
                      "context_window": 32768, "max_output_tokens": 4096, "auth_required": True, "api_key": ""}
            assert rpc("test-model", {"provider_id": "apps", "model": config})["value"]["passed"] is True
            assert rpc("save", {"section": "model", "provider_id": "apps", "model": config,
                                "expected_revision": 1})["ok"]
            applied = rpc("sync", {"expected_revision": 2})
            assert applied["ok"] and not applied["value"]["pending"]
            assert not applied["value"]["desired"]["model"].get("setup_required")
            before = len(model.requests)
            assert rpc("session/prompt", {"request": {"sessionId": session_id, "requestId": "after-setup",
                                                    "mode": "queue", "content": [{"type": "text", "text": "你好"}]}}, "api")["ok"]
            assert rpc("session/wait", {"request": {"sessionId": session_id}}, "api")["ok"]
            assert len(model.requests) > before and model.requests[-1]["model"] == "fresh-fixture"
            second = {**config, "model_id": "second-fixture"}
            second.pop("config_id")
            saved = rpc("save", {"section": "model", "provider_id": "apps", "add_new": True,
                                 "model": second, "expected_revision": 2})
            assert saved["ok"] and len(saved["value"]["desired"]["providers"][0]["model_ids"]) == 2
            assert rpc("sync", {"expected_revision": 3})["ok"]
            from pilot_core.config import host_settings

            stored = host_settings(tmp_path)
            assert len(stored["applied"]["models"]) == 2
            assert len({item["credential_ref"] for item in stored["applied"]["models"]}) == 1
            assert "fixture-provider-key" not in (tmp_path / ".local/host-settings.json").read_text()
            with MessagesFixture() as messages:
                provider = {"display_name": "Messages fixture", "base_url": messages.url,
                            "protocol": "anthropic-messages", "enabled": True, "auth_required": False, "api_key": ""}
                added = rpc("save", {"section": "provider", "provider": provider,
                                     "add_new": True, "expected_revision": 3})
                assert added["ok"]
                group = next(p for p in added["value"]["desired"]["providers"] if p["display_name"] == "Messages fixture")
                query = tmp_path / "discovery.json"
                query.write_text(json.dumps({"provider_id": group["id"]}), encoding="utf-8")
                settings_main(["--root", str(tmp_path), "discover-models", "--file", str(query)])
                assert json.loads(capsys.readouterr().out)["models"] == [{"id": "claude-fixture"}]
                anthro = {"model_id": "claude-fixture", "display_name": "Claude fixture",
                          "base_url": messages.url, "context_window": 32768, "max_output_tokens": 4096,
                          "auth_required": False, "api_key": "", "reasoning": "off"}
                assert rpc("test-model", {"provider_id": group["id"], "model": anthro})["value"]["passed"]
                added = rpc("save", {"section": "model", "provider_id": group["id"], "model": anthro,
                                     "add_new": True, "expected_revision": 4})
                assert added["ok"]
                chosen = next(m for m in added["value"]["desired"]["models"] if m["model_id"] == "claude-fixture")
                assert rpc("sync", {"expected_revision": 5})["ok"]
                assert rpc("session/selectModel", {"request": {"sessionId": session_id,
                           "provider": chosen["provider"], "model": chosen["model_id"]}}, "api")["ok"]
                assert rpc("session/prompt", {"request": {"sessionId": session_id, "requestId": "anthropic-turn",
                           "mode": "queue", "content": [{"type": "text", "text": "你能部署Qwen吗"}]}}, "api")["ok"]
                assert rpc("session/wait", {"request": {"sessionId": session_id}}, "api")["ok"]
                streamed = [r for r in messages.requests if r["body"].get("stream")]
                assert streamed and all(r["body"]["model"] == "claude-fixture" for r in streamed)
                assert all(urlsplit(r["path"]).path == "/anthropic/v1/messages" and r["version"] == "2023-06-01" for r in messages.requests), [(r["path"], r["version"]) for r in messages.requests]
                assert all(r["key"] == "pilot-local-no-auth" for r in streamed)
                # Switching an existing OpenAI route to Anthropic must replace
                # its old compatibility block, rather than merge it forward.
                switched = {"id": "apps", "display_name": "Switched fixture", "base_url": messages.url,
                            "protocol": "anthropic-messages", "enabled": True,
                            "auth_required": True, "api_key": "fixture-provider-key"}
                assert rpc("save", {"section": "provider", "provider": switched, "expected_revision": 5})["ok"]
                glm = {**config, "model_id": "GLM-5.3", "display_name": "GLM-5.3", "base_url": messages.url,
                       "reasoning": "low", "context_window": 1000000, "max_output_tokens": 32768}
                assert rpc("save", {"section": "model", "provider_id": "apps", "model": glm,
                                    "expected_revision": 6})["ok"]
                assert rpc("sync", {"expected_revision": 7})["ok"]
                assert rpc("session/selectModel", {"request": {"sessionId": session_id,
                           "provider": "apps", "model": "GLM-5.3", "reasoningEffort": "low"}}, "api")["ok"]
                assert rpc("session/prompt", {"request": {"sessionId": session_id, "requestId": "switched-turn",
                           "mode": "queue", "content": [{"type": "text", "text": "你能部署Qwen吗"}]}}, "api")["ok"]
                assert rpc("session/wait", {"request": {"sessionId": session_id}}, "api")["ok"]
                assert any(r["body"].get("stream") and r["body"]["model"] == "GLM-5.3"
                           and r["key"] == "fixture-provider-key" for r in messages.requests)
                if os.environ.get("PILOT_TEST_PLAYWRIGHT"):
                    browser_workspace = inbox / "model-browser-fixture"
                    browser_workspace.mkdir()
                    assert rpc("workspace/create", {"request": {"path": str(browser_workspace)}}, "api")["ok"]
                    before_browser = len(messages.requests)
                    subprocess.run(
                        ["node", str(project / "model_tests/model_settings_browser.mjs")],
                        input=(home / "entry.json").read_text(encoding="utf-8"),
                        text=True, check=True, timeout=110,
                    )
                    assert any(r["body"].get("stream") and r["body"]["model"] == "second-fixture"
                               for r in messages.requests[before_browser:])
        finally:
            if os.name == "nt":
                subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True)
            else:
                process.terminate()
            process.wait(timeout=20)
            log.close()
            client.close()
