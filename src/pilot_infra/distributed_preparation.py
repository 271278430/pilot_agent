"""Read-only, role-specific preparation checks for saved distributed plans."""

import re

from .fleet_transport import worker_current
from .node_authority import current_node_check
from .resource_assessment import gpu_occupancy_known


def missing_help_flags(environment, check, command):
    """Compare fixed generated options to bounded, successful help output."""
    details = environment.get("cli_diagnostics") or {}
    row = details.get(check) if isinstance(details, dict) else None
    found = row.get("available_flags") if isinstance(row, dict) else None
    if (not isinstance(row, dict) or row.get("status") != "ok"
            or not isinstance(found, list) or len(found) > 1024
            or any(not isinstance(flag, str) or not re.fullmatch(r"--[a-z][a-z0-9-]{0,79}", flag)
                   for flag in found) or len(set(found)) != len(found)):
        return None
    return sorted({item for item in command if item.startswith("--")}.difference(found))


def _row(check, status, action=None, **details):
    return {"check": check, "status": status, "action": action, **details}


def import_findings(diagnostics):
    result = {}
    for key in ("missing_modules", "missing_libraries", "missing_distributions", "incompatible_imports"):
        findings = {name for detail in diagnostics for name in (detail[key][:3] if isinstance(detail.get(key), list) else [])
                    if isinstance(name, str) and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.+-]{0,159}", name)}
        if findings:
            result[key] = sorted(findings)[:6]
    return result


def runtime_preparation(environment, model):
    """Keep --help, the actual server imports, and this model's class independently visible."""
    diagnostics = environment.get("cli_diagnostics") or {}
    checks = environment.get("cli_checks") or {}
    target = environment.get("probe_model") or {}
    model = model or {}
    architectures = ((model.get("manifest") or {}).get("config") or {}).get("architectures")
    result = []
    for key, action in (("sglang_runtime_import", "verify_runtime_import"),
                        ("sglang_model_class_import", "verify_model_import")):
        detail = diagnostics.get(key) if isinstance(diagnostics, dict) else None
        bound = (key == "sglang_runtime_import" or isinstance(target, dict)
                 and re.fullmatch("[a-f0-9]{64}", str(model.get("manifest_digest")))
                 and target.get("manifest_digest") == model["manifest_digest"]
                 and isinstance(architectures, list) and 1 <= len(architectures) <= 8
                 and all(isinstance(n, str) and re.fullmatch("[A-Za-z][A-Za-z0-9_]{0,119}", n) for n in architectures)
                 and target.get("architectures") == architectures)
        if environment.get("probe_profile") != "sglang_pd" or not bound or not isinstance(detail, dict):
            result.append(_row(key, "unknown", action))
        elif detail.get("status") == "ok" and isinstance(checks, dict) and checks.get(key) is True:
            result.append(_row(key, "passed"))
        elif detail.get("status") == "failed" and (findings := import_findings([detail])):
            result.append(_row(key, "blocked", "fix_image_dependencies", **findings))
        elif detail.get("device_initialization") == "musa" and not environment.get("probe_accelerator"):
            result.append(_row(key, "unknown", "verify_on_idle_gpu"))
        else:
            result.append(_row(key, "blocked" if detail.get("status") == "failed" else "unknown", action))
    return result


def cli_preparation(check, environment, command):
    if command is None:
        return _row(check, "unknown", "complete_runtime_recipe")
    if environment.get("probe_profile") != "sglang_pd":
        return _row(check, "unknown", "verify_image_cli")
    diagnostics = environment.get("cli_diagnostics")
    checks = environment.get("cli_checks")
    if not isinstance(diagnostics, dict) or not isinstance(checks, dict):
        return _row(check, "unknown", "verify_image_cli")
    help_name = "sglang_server_help" if check == "server_cli" else "sglang_router_help"
    relevant = ([help_name, "transformers_config_import", "sglang_sampling_import", "xgrammar_import"]
                if check == "server_cli" else [help_name, "sglang_router_engine"])
    diagnostics = {name: item for name in relevant if isinstance(item := diagnostics.get(name), dict)}
    failed = {name for name, item in diagnostics.items() if item.get("status") == "failed"}
    incomplete = any(item.get("status") in {"timeout", "unavailable"} for item in diagnostics.values())
    if (checks.get(help_name) is not True or (check == "router_cli" and checks.get("sglang_router_engine") is not True)
            or failed or incomplete):
        details = import_findings(diagnostics.values())
        if details:
            return _row(check, "blocked", "fix_image_dependencies", **details)
        detail = diagnostics.get(help_name) or {}
        if (detail.get("device_initialization") == "musa" and not environment.get("probe_accelerator")
                and not failed.difference({help_name})):
            return _row(check, "unknown", "verify_on_idle_gpu")
        return _row(check, "blocked" if failed else "unknown", "verify_image_cli")
    missing = missing_help_flags(environment, help_name, command)
    if missing is None:
        return _row(check, "unknown", "verify_image_cli")
    if missing:
        return _row(check, "blocked", "align_image_flags", missing_flags=missing[:64])
    return _row(check, "passed")


def historical_image_probe(assets, node, server, image_asset, commands, model=None):
    """Compare historical CLI evidence to the draft without changing current preparation."""
    if node.role not in {"prefill", "decode"} or not server or not image_asset or not image_asset.get("stack_id"):
        return None
    result = assets.historical_gpu_image_probe(image_asset, server)
    if not result:
        return None
    env = result["environment"]
    checks = env.get("cli_checks")
    if not isinstance(checks, dict):
        return None
    selected = [("server_cli", node.role)]
    if node.role == "prefill":
        selected.append(("router_cli", "router"))
    preparation = []
    for check, role in selected:
        command = commands.get(role)
        row = cli_preparation(check, env, command)
        if command is not None:
            row["requested_flag_count"] = len({arg for arg in command if arg.startswith("--")})
        preparation.append(row)
    diagnostics = env.get("cli_diagnostics") or {}
    for row in runtime_preparation(env, model):
        if isinstance(diagnostics, dict) and row["check"] in diagnostics:
            preparation.append(row)
    return {
        "scope": "historical", "operation_id": result["operation_id"], "match": result["match"],
        "probe_gpu_id": result["probe_gpu_id"], "preparation": preparation,
        "cli_checks": {key: checks[key] for key in (
            "sglang_server_help", "sglang_router_help", "sglang_router_engine", "sglang_rdma_map_import",
            "transformers_config_import", "sglang_sampling_import", "xgrammar_import") if type(checks.get(key)) is bool},
    }


def fresh_observation(resources, server, observation=None):
    observation = observation or resources.latest(server["id"], required=False)
    if (not isinstance(observation, dict) or observation.get("server_id") != server["id"]
            or observation.get("schema_version") != 1 or observation.get("scope") != "whole-machine"
            or not isinstance(observation.get("identity"), dict)
            or not re.fullmatch(r"[a-f0-9]{64}", str(observation["identity"].get("machine_fingerprint")))):
        return None
    try:
        resources.fresh(server, observation)
    except (ValueError, KeyError, TypeError):
        return None
    return observation


def current_observation(server, executor, resources, now):
    if not server:
        return None, "register_server", "register_server"
    probe = (executor or {}).get("probe")
    epoch = probe.get("executor_epoch") if isinstance(probe, dict) else None
    executor_action = None
    if not executor or not worker_current(executor) or not isinstance(epoch, str) or not re.fullmatch(r"[a-f0-9]{32}", epoch):
        executor_action = "prepare_executor"
    elif not current_node_check(server, executor, now):
        executor_action = "verify_node"
    observation = fresh_observation(resources, server)
    if not observation or not observation.get("accelerator_platform"):
        return None, "refresh_observation", executor_action
    if executor and ((observation["identity"]["machine_fingerprint"], observation["accelerator_platform"])
                     != (executor.get("machine_identity"), executor.get("platform"))):
        return None, "verify_node", executor_action or "verify_node"
    if executor_action:
        return None, executor_action if gpu_occupancy_known(observation) else "refresh_observation", executor_action
    return observation, None, None


def device_preparation(node, observation, action=None):
    if observation is None:
        action = action or "refresh_observation"
        status = _row("observation", "passed") if action == "prepare_executor" else _row("observation", "unknown", action)
        return [status, _row("devices", "unknown", action)]
    rows = [_row("observation", "passed")]
    if not gpu_occupancy_known(observation):
        rows.append(_row("devices", "unknown", "refresh_observation"))
    else:
        by_id = {g["index"]: g["uuid"] for g in observation["gpus"]}
        busy = {p["gpu_uuid"] for p in observation["gpu_processes"]}
        missing = sorted(set(node.gpu_ids).difference(by_id))
        occupied = sorted(i for i in node.gpu_ids if by_id.get(i) in busy)
        if missing:
            rows.append(_row("devices", "blocked", "check_selected_gpus", missing_gpu_ids=missing, busy_gpu_ids=occupied))
        elif occupied:
            rows.append(_row("devices", "blocked", "wait_for_idle_gpus", busy_gpu_ids=occupied))
        else:
            rows.append(_row("devices", "passed"))
    return rows


def prepare_node(node, authority, server, executor_action, assets, projected, commands, observation, observation_action):
    if not server:
        rows = [_row("authority", "blocked", "register_server")]
    elif (not authority["enabled"] or authority["mode"] != "review" or any(authority[key] for key in
          ("missing_gpu_ids", "missing_operations", "missing_port_roles", "insufficient_limits"))):
        rows = [_row("authority", "blocked", "review_policy")]
    else:
        rows = [_row("authority", "passed")]
    if executor_action:
        rows.append(_row("executor", "unknown" if executor_action == "verify_node" else "blocked", executor_action))
    else:
        rows.append(_row("executor", "passed"))
    rows.extend(device_preparation(node, observation, observation_action))
    image = None
    for kind, asset_id in (("model", node.model_asset), ("image", node.image_asset)):
        asset = assets.get((node.server_id, kind, asset_id))
        candidate = projected.get((node.server_id, kind, asset_id))
        if asset is None:
            rows.append(_row(kind, "blocked", "register_asset"))
        elif asset.get("operation_id"):
            rows.append(_row(kind, "unknown", "settle_asset_operation"))
        elif (asset.get("status") != "ready" or not candidate or not re.fullmatch(
                r"[a-f0-9]{64}" if kind == "model" else r"sha256:[a-f0-9]{64}",
                str(candidate.get("manifest_digest" if kind == "model" else "digest")))):
            rows.append(_row(kind, "unknown", "verify_local_asset"))
        else:
            rows.append(_row(kind, "passed"))
            if kind == "image":
                image = candidate
    if node.role in {"prefill", "decode"}:
        env = (image or {}).get("environment") or {}
        rows.append(cli_preparation("server_cli", env, commands.get(node.role)))
        rows.extend(runtime_preparation(env, projected.get((node.server_id, "model", node.model_asset))))
        if node.role == "prefill":
            rows.append(cli_preparation("router_cli", env, commands.get("router")))
    return rows
