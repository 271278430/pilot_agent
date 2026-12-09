"""Actual installed Host registry, blank Sessions, CLI and cold restoration."""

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

from pilot_core.config import credentials
from pilot_host.cli import composition, prepare_profile
from pilot_host.settings_cli import main as settings_main
from pilot_host.workspace_cli import main as workspace_main
from repopilot.harness import dsh_executable
from repopilot.mock_model import ScriptedModel
from tests.intent_fixture import with_intent_fixture
from tests.test_pilot_infra import setup


def wait_for_host(home, process, client, *, ready=None):
    """Probe the actual Web entry within one bounded cold-start window."""
    deadline = time.monotonic() + (120 if os.name == "nt" else 60)
    entry = home / "entry.json"
    status = None
    while (remaining := deadline - time.monotonic()) > 0:
        assert process.poll() is None, f"Host exited with status {process.returncode}"
        try:
            url = json.loads(entry.read_text(encoding="utf-8"))["url"]
            status = client.get(url, timeout=min(remaining, 1.0)).status_code
            if status == 200 and (ready is None or ready(min(5.0, remaining))):
                return
        except (FileNotFoundError, json.JSONDecodeError, httpx.TransportError):
            pass
        time.sleep(min(remaining, 0.2))
    target = ready.__name__ if ready else "Web entry"
    raise AssertionError(f"Host startup timed out waiting for {target} (entry={entry.is_file()}, last HTTP status={status})")


class MessagesFixture:
    """Local Anthropic-compatible server that records actual native requests."""

    def __init__(self):
        self.requests = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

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


def test_native_settings_shared_credentials_paths_cli_and_restart(tmp_path, capsys, monkeypatch):
    project = Path(__file__).resolve().parents[1]
    setup(tmp_path)
    home = tmp_path / ".local/harness-web"
    home.mkdir(parents=True)
    inbox = tmp_path / "runs/harness-inbox"
    inbox.mkdir(parents=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with ScriptedModel([], responder=with_intent_fixture(lambda _: "Pilot模型连接已恢复")) as model:
        patch = composition(
            project,
            {
                "REPOPILOT_MODEL": "scripted-workspaces",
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
            if row.get("id") == "sandbox-policy":
                row["config"]["workspaceRoot"] = str(inbox)
        (home / "patch.json").write_text(json.dumps(patch), encoding="utf-8")
        process = None
        client = httpx.Client(follow_redirects=True, timeout=30, trust_env=False)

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
            process.wait(timeout=20)
            process = None

        def launch():
            nonlocal process
            prepare_profile(home, home / "patch.json")
            command = [
                dsh_executable(),
                "--profile",
                "web",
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
                    env={**os.environ, "DSH_HOME": str(home), "REPOPILOT_API_KEY": "fixture-only"},
                )
            wait_for_host(home, process, client)

        def rpc(method, payload, channel="pilot-infra-api"):
            if channel == "api" and "args" not in payload:
                payload = {"args": payload}
            value = client.post(
                f"http://127.0.0.1:{port}/{channel}/{method}",
                json={
                    "type": "client-request",
                    "rpcId": str(uuid.uuid4()),
                    "method": method,
                    "payload": payload,
                },
            ).json()["result"]
            assert value["ok"], value
            return value["value"]

        def cli(*args):
            workspace_main(["--root", str(tmp_path), "--port", str(port), *args])
            return json.loads(capsys.readouterr().out)

        try:
            launch()

            def setting(op, payload=None):
                return rpc(op, payload or {}, "pilot-host-settings-api")

            original = cli("create", "--name", "已有工作区")
            view = setting("view")
            assert view["applied"]["workspace_root"] == str(inbox)
            new_root = tmp_path / "workspaces"
            view = setting(
                "save",
                {
                    "section": "workspace",
                    "workspace_root": str(new_root),
                    "create_missing": True,
                    "expected_revision": 0,
                },
            )
            assert view["pending"] and view["applied"]["workspace_root"] == str(inbox)
            view = setting("sync", {"expected_revision": 1})
            assert not view["pending"]
            created = cli("create", "--name", "新主目录中的工作区")
            assert Path(created["workspace"]["path"]).parent == new_root
            assert (
                cli("open", "--path", original["workspace"]["path"])["workspace"]["id"]
                == original["workspace"]["id"]
            )
            config = {
                "model_id": "scripted-settings-new",
                "base_url": model.url,
                "context_window": 16384,
                "max_output_tokens": 4096,
                "auth_required": True,
                "api_key": "native-fixture-private",
            }
            view = setting("save", {"section": "model", "model": config, "expected_revision": 1})
            assert view["pending"] and view["live_model"]["model_id"] == "scripted-workspaces"
            assert "native-fixture-private" not in json.dumps(view)
            assert (
                "native-fixture-private" not in (tmp_path / ".local/host-settings.json").read_text()
            )
            result = setting(
                "test-model", {"model": {k: v for k, v in config.items() if k != "api_key"}}
            )
            assert result["passed"] and len(model.requests) == 1
            assert model.requests[0]["max_tokens"] == 64
            view = setting("sync", {"expected_revision": 2})
            assert not view["pending"] and view["live_model"]["model_id"] == config["model_id"]
            monkeypatch.setenv("PILOT_HOST_ROOT", str(tmp_path))
            shared = credentials()
            assert shared["REPOPILOT_API_KEY"] == config["api_key"]
            assert shared["REPOPILOT_MODEL"] == config["model_id"]
            settings_main(["--root", str(tmp_path), "--port", str(port), "view"])
            assert json.loads(capsys.readouterr().out)["revision"] == 2
            stop()
            # Cold composition restores the applied provider and root, without moving history.
            cold = composition(
                tmp_path, {"REPOPILOT_MODEL": "old", "REPOPILOT_BASE_URL": model.url}
            )
            native = next(r for r in cold if r.get("id") == "llm-pi-ai")["config"]["providers"][
                "apps"
            ]
            assert (
                native["models"][0]["id"] == config["model_id"]
                and native["models"][0]["contextWindow"] == 16384
            )
            for row in patch:
                if row.get("id") == "llm-pi-ai":
                    row["config"]["providers"]["apps"] = native
                elif row.get("id") == "agent-default-model":
                    row["config"]["model"] = config["model_id"]
                elif row.get("id") == "working-directory":
                    row["config"]["defaultDirectory"] = str(new_root)
                elif row.get("id") == "sandbox-policy":
                    row["config"]["workspaceRoot"] = str(new_root)
            (home / "patch.json").write_text(json.dumps(patch))
            launch()
            view = setting("view")
            assert (
                view["revision"] == 2
                and not view["pending"]
                and view["desired"]["model"]["key_configured"]
            )
            assert len(cli("list")["workspaces"]) == 2
            assert (
                cli("open", "--path", original["workspace"]["path"])["workspace"]["id"]
                == original["workspace"]["id"]
            )
            before_calls = len(model.requests)
            rpc(
                "session/prompt",
                {
                    "request": {
                        "sessionId": original["sessionId"],
                        "requestId": uuid.uuid4().hex,
                        "mode": "queue",
                        "content": [{"type": "text", "text": "你能部署Qwen吗"}],
                    }
                },
                "api",
            )
            for _ in range(160):
                items = rpc("session/list", {"args": {"_request": {}}}, "api")["items"]
                if len(model.requests) > before_calls and not any(s.get("running") for s in items):
                    break
                time.sleep(0.2)
            else:
                raise AssertionError("Cold restored root did not complete its scripted turn")
            assert all(
                body["model"] == config["model_id"] for body in model.requests[before_calls:]
            )
            noauth = {**config, "auth_required": False, "api_key": ""}
            view = setting("save", {"section": "model", "model": noauth, "expected_revision": 2})
            view = setting("sync", {"expected_revision": 3})
            assert (
                not view["pending"] and credentials()["REPOPILOT_API_KEY"] == "pilot-local-no-auth"
            )
            assert len(model.requests) > before_calls
        finally:
            stop()
            client.close()


def test_fresh_host_can_configure_model_before_first_conversation(tmp_path):
    """A fresh Web host must expose settings without contacting a placeholder provider."""
    project = Path(__file__).resolve().parents[1]
    setup(tmp_path)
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
            wait_for_host(home, process, client)

            view = rpc("view", {})
            assert view["ok"] and view["value"]["desired"]["model"]["setup_required"] is True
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
        finally:
            if os.name == "nt":
                subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True)
            else:
                process.terminate()
            process.wait(timeout=20)
            log.close()
            client.close()
