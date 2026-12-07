"""Validate actual serialized semantic requests after changing model generation."""
import json

import httpx
import pytest

from pilot_collab.semantic import SemanticRouter
from pilot_core.config import native_model_profile
from pilot_core.model_protocol import reasoning_options
from pilot_delivery.preview_contract import PreviewRequest
from pilot_host.cli import composition
from pilot_projects.api_engine import generate_api


def test_uppercase_glm_profile_retains_model_id_and_thinking_settings():
    model = {"model_id": "GLM-5.3-Flash", "display_name": "Flash", "reasoning": "auto",
             "credential_ref": "FIXTURE_KEY", "base_url": "https://fixture.invalid/v1",
             "vision": False, "context_window": 32768, "max_output_tokens": 4096}
    profile = native_model_profile(model)
    assert profile["models"][0]["id"] == "GLM-5.3-Flash"
    assert profile["reasoning"] == "low"
    assert profile["compat"]["thinkingFormat"] == "zai"


@pytest.mark.parametrize("model,capacity,effort", [("glm-5", 200000, "off"), ("glm-5.3", 1000000, "low"), ("GLM-5.3", 1000000, "low"), ("scripted", 32768, "off")])
def test_host_uses_provider_capacity_and_compatible_initial_effort(tmp_path, model, capacity, effort):
    patch=composition(tmp_path, {"REPOPILOT_MODEL":model,"REPOPILOT_BASE_URL":"https://fixture.invalid/v1"})
    provider=next(p for p in patch if p['id']=='llm-pi-ai')['config']['providers']['apps']
    default=next(p for p in patch if p['id']=='agent-default-model')['config']
    assert provider['models'][0]['contextWindow']==capacity
    assert provider['models'][0]['maxTokens']==6000
    assert default['reasoningEffort']==effort
    assert provider == native_model_profile({
        "model_id": model, "display_name": model, "reasoning": "auto",
        "credential_ref": "REPOPILOT_API_KEY", "base_url": "https://fixture.invalid/v1",
        "vision": False, "context_window": capacity, "max_output_tokens": 6000,
    })


@pytest.mark.parametrize("model", ["glm-5", "glm-5.3", "GLM-5.3-Flash"])
def test_semantic_and_harness_share_compatible_reasoning(model, monkeypatch):
    bodies = []

    def receive(request):
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"choices": [{"message": {"content": '{"ok":true}'}}]})

    client = httpx.Client
    monkeypatch.setattr("pilot_collab.semantic.httpx.Client", lambda **kwargs: client(
        transport=httpx.MockTransport(receive), **kwargs))
    router = SemanticRouter({"REPOPILOT_BASE_URL": "https://fixture.invalid/v1",
                             "REPOPILOT_MODEL": model, "REPOPILOT_API_KEY": "fixture-key"})
    assert json.loads(router.complete("Return JSON", {"query": "只读资源"}))["ok"]
    body = bodies[0]
    profile = reasoning_options(model)
    if model.lower().startswith("glm-5.3"):
        assert body["thinking"]["type"] == "enabled" and body["reasoning_effort"] == "low"
        assert profile["reasoning"] == "low" and "off" not in profile["reasoningEfforts"]
        assert body["max_tokens"] >= 2048
    else:
        assert body["thinking"]["type"] == "disabled" and "reasoning_effort" not in body
        assert profile["reasoning"] == "off"


def test_anthropic_protocol_restores_native_profile_and_serves_application(tmp_path, monkeypatch):
    model = {"config_id": "apps", "display_name": "Claude", "model_id": "claude-fixture",
             "base_url": "https://fixture.invalid/anthropic", "context_window": 32768,
             "max_output_tokens": 4096, "auth_required": False, "credential_ref": "PILOT_MODEL_NOAUTH",
             "credential_file": str(tmp_path / ".local/credentials.yaml"), "enabled": True,
             "vision": True, "reasoning": "off"}
    group = {"id": "apps", "display_name": "Provider", "base_url": model["base_url"],
             "protocol": "anthropic-messages", "enabled": True, "auth_required": False,
             "credential_ref": model["credential_ref"], "credential_file": model["credential_file"],
             "model_ids": ["apps"]}
    section = {"workspace_root": str(tmp_path), "models": [model], "model": model,
               "default_model_id": "apps", "provider_groups": [group]}
    local = tmp_path / ".local"
    local.mkdir()
    (local / "host-settings.json").write_text(json.dumps({"version": 2, "revision": 1,
        "applied_revision": 1, "desired": section, "applied": section}))
    patch = composition(tmp_path, {"REPOPILOT_MODEL": "x", "REPOPILOT_BASE_URL": "https://fixture.invalid/v1"})
    profile = next(r for r in patch if r.get("id") == "llm-pi-ai")["config"]["providers"]["apps"]
    assert profile["api"] == "anthropic-messages" and profile["displayName"] == "Provider"
    monkeypatch.setenv("PILOT_HOST_ROOT", str(tmp_path))
    seen = []
    def receive(request):
        seen.append(request)
        return httpx.Response(200, json={"content": [{"type": "text", "text": "真实响应格式"}],
            "usage": {"input_tokens": 4, "output_tokens": 5}, "stop_reason": "end_turn"})
    with httpx.Client(transport=httpx.MockTransport(receive)) as client:
        result = generate_api({"model_id": "claude-fixture"}, PreviewRequest(messages=[{"role": "user", "content": "问题"}]), client)
    assert result["text"] == "真实响应格式" and result["completion_tokens"] == 5
    assert seen[0].url.path == "/anthropic/v1/messages" and seen[0].headers["anthropic-version"] == "2023-06-01"
