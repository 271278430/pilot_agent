import json
import re

from .distributed_preparation import import_findings
from .fleet_worker import checked_loaded_kernel
from .store import digest

REFERENCES = {
    "cuda": {
        "title": "NVIDIA CUDA Best Practices Guide",
        "url": "https://docs.nvidia.com/cuda/cuda-c-best-practices-guide/index.html",
        "guidance": "cuda_driver_and_topology",
    },
    "musa": {
        "title": "Moore Threads MUSA SDK",
        "url": "https://docs.mthreads.com/musa-sdk/musa-sdk-doc-online/",
        "guidance": "musa_stack_and_device_mapping",
    },
}

TOOLKIT_SOURCES = {"cuda": "cuda_version_json", "musa": "musa_toolkit_package"}
VERSIONED_GUIDES = {
    "cuda": {v: f"https://docs.nvidia.com/cuda/archive/{v}/" for v in ("12.4.0", "12.4.1", "12.8.0", "12.8.1", "12.8.2")},
    "musa": {v: f"https://docs.mthreads.com/musa-sdk/version-{v}/introduction/" for v in ("4.3.x", "5.1.0", "5.2.0")},
}


def _records(db, model_digest, nodes, *, current_images=False):
    if not db or not nodes or not current_images and not re.fullmatch(r"[a-f0-9]{64}", str(model_digest)):
        return []
    tables = db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('fleet_operations','fleet_assets')")
    if len(tables.fetchall()) != 2:
        return []
    return db.execute("""
        WITH probes AS (
          SELECT o.rowid AS record,
                 row_number() OVER (
                    PARTITION BY o.asset_id, json_extract(o.data,'$.server_id')
                    ORDER BY o.rowid DESC
                 ) AS position
          FROM fleet_operations o
          WHERE json_valid(o.data)
            AND json_type(o.data,'$.node.result')='object'
            AND json_extract(o.data,'$.server_id') IN (SELECT value FROM json_each(?))
            AND (? OR (json_extract(o.data,'$.node.result.environment.probe_model.manifest_digest')=?
                       AND json_extract(o.data,'$.node.result.environment.probe_profile')='sglang_pd'))
            AND json_extract(o.data,'$.status')='completed'
        )
        SELECT o.id, o.asset_id, json_extract(o.data,'$.server_id'),
               json_extract(o.data,'$.revision'), json_extract(o.data,'$.executor_snapshot.platform'),
               json_extract(o.data,'$.executor_snapshot.node_identity'), json_extract(o.data,'$.executor_snapshot.server_revision'),
               json_extract(o.data,'$.node.result'),
               json_extract(o.data,'$.probe_gpu_id'), a.revision, json_extract(a.data,'$.status'),
               json_extract(a.data,'$.operation_id'), json_extract(a.data,'$.prepared.digest'),
               CASE WHEN json_type(a.data,'$.prepared.environment')='object' THEN json_extract(a.data,'$.prepared.environment') END,
               json_extract(o.data,'$.probe_driver'), json_extract(o.data,'$.executor_snapshot.machine_identity')
        FROM probes p JOIN fleet_operations o ON o.rowid=p.record JOIN fleet_assets a ON a.id=o.asset_id
        WHERE p.position=1 AND json_valid(a.data) AND json_extract(a.data,'$.kind')='image'
          AND json_extract(a.data,'$.server_id')=json_extract(o.data,'$.server_id')
          AND json_extract(o.data,'$.asset_id')=o.asset_id AND json_extract(o.data,'$.id')=o.id
        ORDER BY o.asset_id
        """, (json.dumps(sorted(nodes)), current_images, model_digest))


_MODULE_NAME = r"[A-Za-z_][A-Za-z0-9_]*"
_IMPORT_NAMES = {
    "missing_modules": rf"{_MODULE_NAME}(?:\.{_MODULE_NAME})*",
    "incompatible_imports": rf"{_MODULE_NAME}(?:\.{_MODULE_NAME})+",
    "missing_distributions": r"[A-Za-z0-9](?:[A-Za-z0-9_.-]{0,98}[A-Za-z0-9])?",
    "missing_libraries": r"[A-Za-z0-9_][A-Za-z0-9_+-]*\.so(?:\.[0-9]+)*",
}


def _valid_import_detail(detail):
    allowed = {"status", "exit_code", "missing_flags", "exception", "last_frame", "device_unavailable",
               "device_initialization", "loaded_kernel"}
    if not isinstance(detail, dict) or set(detail).difference(allowed, _IMPORT_NAMES) or detail.get("missing_flags", []) != []:
        return False
    for key, pattern in _IMPORT_NAMES.items():
        values = detail.get(key, [])
        if not isinstance(values, list) or len(values) > 3 or not all(
            isinstance(name, str) and len(name) <= 160 and re.fullmatch(pattern, name) for name in values
        ):
            return False
    exception = detail.get("exception")
    if exception is not None and (not isinstance(exception, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,79}", exception)):
        return False
    if "last_frame" in detail:
        frame = detail["last_frame"]
        if (not isinstance(frame, dict) or set(frame) != {"file", "function", "line"}
                or not isinstance(frame["file"], str) or not re.fullmatch(r"[A-Za-z0-9_]{1,255}/[A-Za-z0-9_]{1,252}\.py", frame["file"])
                or not isinstance(frame["function"], str) or not re.fullmatch(r"[A-Za-z0-9_<>]{1,160}", frame["function"])
                or type(frame["line"]) is not int or not 1 <= frame["line"] <= 2**31-1):
            return False
    return (("device_unavailable" not in detail or detail["device_unavailable"] is True)
            and ("device_initialization" not in detail or detail["device_initialization"] == "musa"))


def _import_outcome(environment, key):
    checks = environment.get("cli_checks")
    diagnostics = environment.get("cli_diagnostics")
    target = environment.get("probe_model")
    if not all(isinstance(field, dict) for field in (target, diagnostics, checks)):
        return None, {}
    arches = target.get("architectures")
    if not isinstance(arches, list) or not 1 <= len(arches) <= 8 or not all(
        isinstance(name, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,119}", name) for name in arches
    ):
        return None, {}
    detail = diagnostics.get(key)
    if not _valid_import_detail(detail):
        return None, {}
    code = detail.get("exit_code")
    if type(code) is not int:
        return None, {}
    metadata = {}
    if "loaded_kernel" in detail:
        if key != "sglang_model_class_import":
            return None, {}
        has_overlay = re.fullmatch("[0-9a-f]{64}", str(environment.get("runtime_packages_sha256"))) is not None
        observed = checked_loaded_kernel(detail["loaded_kernel"], package_mount=has_overlay)
        if observed is None:
            return None, {}
        metadata["loaded_kernel"] = observed
    findings = import_findings([detail])
    if (checks.get(key) is True and detail.get("status") == "ok" and code == 0
            and detail.get("missing_modules") == [] and not findings
            and not any(detail.get(field) for field in ("exception", "last_frame", "device_unavailable", "device_initialization"))):
        return "observed_success", metadata
    if checks.get(key) is False and detail.get("status") == "failed" and 1 <= code <= 255 and findings:
        return "observed_failure", {**findings, **metadata}
    return None, {}


def _import_evidence(environment):
    status, evidence = _import_outcome(environment, "sglang_model_class_import")
    if not status:
        return None, "repeat_import_probe", {}
    key = "sglang_runtime_import"
    runtime_status, findings = _import_outcome(environment, key)
    if key in environment["cli_diagnostics"] or key in environment["cli_checks"]:
        evidence["runtime_import"] = {"status": runtime_status or "unknown", **findings}
    if status == "observed_failure":
        return status, "check_model_dependency", evidence
    next_step = {None: "repeat_runtime_probe", "observed_failure": "check_runtime_dependency",
                 "observed_success": "measure_baseline"}[runtime_status]
    return status, next_step, evidence


def _image_evidence(row, nodes, images):
    (op, asset, server_id, revision, platform, identity, server_revision, raw, gpu, current_revision, asset_status,
     pending, registered_digest, registered_env, probe_driver, machine_identity) = row
    if (platform not in REFERENCES or not re.fullmatch(r"[a-f0-9]{32}", str(op))
            or not re.fullmatch(r"[a-f0-9]{64}", str(identity)) or not isinstance(raw, str)):
        return None
    result = json.loads(raw)
    env = result.get("environment")
    if not isinstance(env, dict) or not re.fullmatch(r"sha256:[a-f0-9]{64}", str(result.get("digest"))):
        return None
    server = nodes[server_id]
    node_check = server.get("last_node_check") or {}
    current = images.get((server_id, asset))
    if ((server.get("observed_platform") and server["observed_platform"] != platform)
            or (current and current.get("platform") != platform)):
        return None
    reason = None
    if (node_check.get("ready") is not True or node_check.get("node_identity") != identity
            or type(server.get("revision")) is not int
            or server_revision != server.get("revision")
            or node_check.get("server_revision") != server.get("revision")):
        reason = "node_changed"
    elif not current or pending or asset_status != "ready":
        reason = "asset_unverified"
    elif result["digest"] != current.get("digest") or registered_digest != result["digest"]:
        reason = "image_changed"
    elif (type(revision) is not int or revision != current_revision or current.get("fleet_asset_revision") != revision
            or current.get("environment") != env
            or not isinstance(registered_env, str) or json.loads(registered_env) != env):
        reason = "environment_changed"
    elif (gpu != result.get("probe_gpu_id") or (gpu is None) != (env.get("probe_accelerator") is None)
          or (gpu is not None and (type(gpu) is not int or not 0 <= gpu <= 127 or env["probe_accelerator"] != platform))):
        reason = "probe_inconclusive"
    return ({"server_id": server_id, "image_asset": asset, "platform": platform, "operation_id": op, "evidence_sha256": digest(result)},
            env, current, reason, gpu, probe_driver, machine_identity)


def _experience(row, nodes, images):
    if not (verified := _image_evidence(row, nodes, images)):
        return None
    scope, env, image, reason, gpu, probe_driver, machine_identity = verified
    node = nodes[scope["server_id"]]
    if not reason and gpu is not None and (not machine_identity or machine_identity != node.get("observed_machine")
                                            or not probe_driver or probe_driver != node.get("gpu_drivers", {}).get(gpu)):
        reason = "environment_changed"
    if not reason and (image.get("engine") != "sglang" or not isinstance(env.get("modules"), dict) or env["modules"].get("sglang") is not True):
        reason = "probe_inconclusive"
    status, next_step, evidence = (None, "repeat_import_probe", {}) if reason else _import_evidence(env)
    if not status:
        status = "needs_revalidation"
        reason = reason or "probe_inconclusive"
    return {
        **scope, "engine": "sglang", "check": "model_class_import", "status": status,
        "next_step": next_step,
        **({"reason": reason} if reason else {}),
        **evidence,
        **({"probe_gpu_id": gpu} if type(gpu) is int and 0 <= gpu <= 127 else {}),
    }


def _version_scopes(db, nodes, images):
    scopes = {}
    for key, image in images.items():
        platform = nodes[key[0]].get("observed_platform") or image.get("platform")
        if platform in REFERENCES:
            scopes[key] = {"server_id": key[0], "image_asset": key[1], "platform": platform}
    covered_servers = {key[0] for key in scopes}
    for sid, node in nodes.items():
        if node.get("observed_platform") in REFERENCES and sid not in covered_servers:
            scopes[sid, ""] = {"server_id": sid, "platform": node["observed_platform"]}
    if images:
        for row in _records(db, None, nodes, current_images=True):
            verified = _image_evidence(row, nodes, images)
            if not verified:
                continue
            evidence, env, image, reason, *_ = verified
            scope = scopes.get((evidence["server_id"], evidence["image_asset"]))
            if reason or not scope:
                continue
            scope.update(evidence)
            platform, engine = scope["platform"], image.get("engine")
            packages = env.get("packages")
            if (engine in {"sglang", "vllm"} and isinstance(packages, dict) and isinstance(packages.get(engine), str)
                    and re.fullmatch(r"[0-9][0-9A-Za-z.+_-]{0,39}", packages[engine])):
                scope.update(engine=engine, engine_version=packages[engine])
            source = TOOLKIT_SOURCES[platform]
            observed = env["toolkits"].get(source) if isinstance(env.get("toolkits"), dict) else None
            if isinstance(observed, str) and re.fullmatch(r"[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}", observed):
                scope.update(toolkit_version=observed, toolkit_source=source)
                match = "4.3.x" if platform == "musa" and observed.startswith("4.3.") else observed
                if url := VERSIONED_GUIDES[platform].get(match):
                    scope.update(guide_version=match, guide_url=url)
    for scope in scopes.values():
        scope["drivers"] = nodes[scope["server_id"]].get("observed_drivers", [])
    return [scopes[key] for key in sorted(scopes)]


def lookup(db, *, model_digest, images, servers, platforms=()):
    nodes = servers if isinstance(servers, dict) else {s["id"]: s for s in servers}
    current = {(i["server_id"], i["id"]): i for i in images if i["server_id"] in nodes}
    experience = [entry for row in _records(db, model_digest, nodes) if (entry := _experience(row, nodes, current))]
    known = sorted(set(REFERENCES).intersection(
        set(platforms) | {s.get("observed_platform") for s in nodes.values()}
        | {nodes[i["server_id"]].get("observed_platform") or i.get("platform") for i in current.values()}
    ))
    steps = {e["next_step"] for e in experience}
    covered = {(e["server_id"], e["image_asset"]) for e in experience}
    if {e["server_id"] for e in experience} != set(nodes) or set(current).difference(covered):
        steps.add("verify_environment")
    versions = _version_scopes(db, nodes, current)
    return {
        "method": "controlled_baseline", "platforms": known,
        "references": [{"platform": platform, **REFERENCES[platform]} for platform in known],
        "experience": experience[:8], "experience_count": len(experience),
        **({"version_scopes": versions} if versions else {}),
        "next_step": steps.pop() if len(steps) == 1 else "verify_environment",
    }
