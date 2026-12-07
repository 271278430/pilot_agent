"""Native scripted fixtures must not consume the user's live model catalogue."""
import json

import pytest

from pilot_host.cli import composition


def test_composition_can_separate_bundle_root_and_settings_root(tmp_path):
    project = tmp_path / "project"
    (project / ".local").mkdir(parents=True)
    model = {"config_id": "apps", "display_name": "saved", "model_id": "saved-model",
        "base_url": "https://saved.invalid/v1", "context_window": 8192,
        "max_output_tokens": 1024, "auth_required": False, "credential_ref": "PILOT_MODEL_NOAUTH",
        "credential_file": str(project / ".local/credentials.yaml"),
        "enabled": True, "vision": False, "reasoning": "off"}
    applied = {"workspace_root": str(project / "runs/inbox"), "models": [model],
               "model": model, "default_model_id": "apps"}
    (project / ".local/host-settings.json").write_text(json.dumps({"version": 2,
        "revision": 1, "applied_revision": 1, "desired": applied, "applied": applied}))
    config = {"REPOPILOT_MODEL": "fixture-model", "REPOPILOT_BASE_URL": "https://fixture.invalid/v1"}
    saved = composition(project, config)
    isolated = composition(project, config, settings_root=tmp_path / "isolated")
    assert next(r for r in saved if r.get("id") == "agent-default-model")["config"]["model"] == "saved-model"
    assert next(r for r in isolated if r.get("id") == "agent-default-model")["config"]["model"] == "fixture-model"
    assert next(r for r in isolated if r.get("id") == "llm-pi-ai")["config"]["providers"]["apps"]["baseURL"] == config["REPOPILOT_BASE_URL"]


@pytest.mark.parametrize("model,url", [("", ""), ("configured-model", ""), ("", "https://fixture.invalid/v1")])
def test_partial_environment_uses_isolated_setup_profile_without_existing_credentials(tmp_path, model, url):
    patch = composition(tmp_path, {"REPOPILOT_MODEL": model, "REPOPILOT_BASE_URL": url})
    provider = next(r for r in patch if r.get("id") == "llm-pi-ai")["config"]["providers"]["apps"]
    default = next(r for r in patch if r.get("id") == "agent-default-model")["config"]
    assert provider["baseURL"] == "http://127.0.0.1:1/v1"
    assert provider["apiKeyEnv"] == "PILOT_MODEL_NOAUTH"
    assert default["model"] == provider["models"][0]["id"] == "pilot-unconfigured"
