"""Compare model-matched serving placements and PD drafts against current resources."""

import json
import math
import re
from itertools import combinations, product

from pydantic import ValidationError

from .asset_service import validated_runtime_fingerprint
from .contracts import target_tokens
from .deployment_advice import advice_result, image_import_checks, pd_option, single_node_candidates
from .deployment_knowledge import lookup
from .distributed_contracts import DistributedPlan
from .distributed_preparation import (
    current_observation,
    device_preparation,
    fresh_observation,
    missing_help_flags,
)
from .distributed_recipes import pd_site_check
from .node_authority import allowed_operations
from .pd_baseline_history import baseline_target, matching_baselines, performance_experience
from .pd_capacity import (
    asset_kv_shard_layout,
    frozen_fractions,
    head_slice_eligible,
    pd_capacity_advice,
    pd_kv_shard_layout,
    sglang_attention_layout,
    weight_review_tp_widths,
)
from .resource_assessment import (
    GIB,
    check_capacity,
    gpu_occupancy_known,
    hybrid_capacity,
    manifest_weight_bytes,
    model_requirements,
    rank_static_mib,
    suggested_host_limits,
    workspace_disk,
)
from .stack_catalog import check_selected_devices, device_groups, select_stacks, supported_devices
from .store import digest


def _model_evidence(assets, server, asset):
    if asset.get("operation_id"):
        return None
    if asset["status"] == "ready":
        manifest = (asset.get("prepared") or {}).get("manifest") or {}
        if re.fullmatch(r"[a-f0-9]{64}", str(manifest.get("digest"))) and isinstance(manifest.get("config"), dict):
            return {"basis": "current", "manifest": manifest}
    if historical := assets.historical_model_manifest(asset, server):
        return {"basis": "historical", "manifest": historical[1]["manifest"]}
    return None


def _available(observed, required):
    return type(observed) in (int, float) and math.isfinite(observed) and observed >= required


def _checkpoint_shortfall(server, observation, row, weight_bytes, count, *, config, owner):
    if (not weight_bytes or not observation or not row["model_assets"] or "verify_node" in row["next_checks"]
            or not server["enabled"] or server["policy"]["mode"] != "review"
            or not {"inference", "containers"} <= allowed_operations(server["policy"])
            or observation.get("digest") != digest({k: v for k, v in observation.items() if k != "digest"})):
        return
    ids = set(server["policy"]["approvable_gpu_ids"])
    if not ids or not gpu_occupancy_known(observation):
        return
    sizes = {g["index"]: math.ceil(g["total_mib"] * 1024**2) for g in observation["gpus"]
             if g.get("platform") == observation.get("accelerator_platform") and _available(g.get("total_mib"), 1)
             and g["total_mib"] <= 2**32}
    if not ids <= sizes.keys():
        return
    selected = sorted((sizes[i] for i in ids), reverse=True)[:count]
    capacity = sum(selected)
    if weight_bytes <= capacity:
        return
    gap = {"server_id": server["id"], "gpu_count": len(selected), "nominal_bytes": capacity,
           "weight_bytes": weight_bytes, "observation_sha256": observation["digest"],
           "manifest_basis": "current" if any(m["basis"] == "current" for m in row["model_assets"]) else "historical"}
    if owner and len(sizes) == len(observation["gpus"]):
        total = 0
        minimum = None
        for cards, size in enumerate(sorted(sizes.values(), reverse=True), 1):
            total += size
            if minimum is None and total >= weight_bytes:
                minimum = cards
        gap["whole_node"] = {"gpu_count": len(sizes), "nominal_bytes": total, "minimum_weight_gpu_count": minimum}
        if minimum is not None:
            widths = weight_review_tp_widths(config, minimum, len(sizes))
            if widths is not None:
                gap["whole_node"]["attention_tp_widths"] = widths
    return gap


def _node_inventory(service, server, executor, model_assets, images, signature, locks):
    node_id = server["id"]
    policy = server["policy"]
    observation, observation_action, executor_action = current_observation(server, executor, service.infra.resources, service.clock())
    checks = []
    if not server["enabled"] or policy["mode"] != "review" or not {"network", "inference", "containers"} <= allowed_operations(policy):
        checks.append("review_policy")
    if executor_action:
        checks.append(executor_action)
    eligible = None
    if observation and gpu_occupancy_known(observation):
        busy = {p["gpu_uuid"] for p in observation["gpu_processes"]}
        eligible = sorted(g["index"] for g in observation["gpus"] if g["uuid"] not in busy
                          and g["index"] in policy["approvable_gpu_ids"] and f"{node_id}:gpu:{g['index']}" not in locks)
        if not eligible:
            checks.append("no_available_devices")
    elif (action := observation_action or "refresh_observation") not in checks:
        checks.append(action)
    matches = {k: item for k, item in model_assets.items() if item["server_id"] == node_id}
    if not matches:
        checks.append("verify_peer_model")
    elif not any(item["basis"] == "current" for item in matches.values()):
        checks.append("verify_local_asset")
    config = signature["manifest"]["config"]
    model_type = config.get("model_type")
    quantization = config.get("quantization_config") or {}
    quant = quantization.get("quant_method", "none") if isinstance(quantization, dict) else None
    stack_ids = []
    import_checks = set()
    for image in images:
        stack = image.get("stack_recipe") or {}
        if (image["server_id"] == node_id and image.get("engine") == "sglang" and "pd" in stack.get("capabilities", [])
                and model_type in stack.get("model_types", []) and quant in stack.get("quantizations", ["none"])
                and (not observation or image.get("platform") == observation["accelerator_platform"])):
            if observation:
                if issues := image_import_checks(image, signature):
                    import_checks.update(issues)
                    continue
                try:
                    cards = supported_devices(image, [g for g in observation["gpus"] if g["index"] in policy["approvable_gpu_ids"]])
                    if not cards:
                        continue
                    candidates = select_stacks([stack], {**observation, "gpus": cards}, config, ("pd",))
                except (KeyError, TypeError, ValueError):
                    continue
                if not candidates[0]["matched"]:
                    continue
            stack_ids.append(image["id"])
    if not stack_ids:
        checks.append("verify_pd_image")
        checks.extend(sorted(import_checks))
    return {"server_id": node_id, "model_assets": [{"id": k, "basis": v["basis"]} for k, v in sorted(matches.items())],
            "registered_pd_image_ids": sorted(stack_ids), "idle_authorized_gpu_ids": eligible, "next_checks": checks}, observation


def _last_device_sizes(service, server, executor):
    # Nominal capacity may disqualify an estimate even if the last observation
    # is too old for occupancy. Never publish the old free-memory value.
    obs = service.infra.resources.latest(server["id"], required=False) if executor else None
    if (not obs or not executor.get("machine_identity") or obs.get("schema_version") != 1 or obs.get("scope") != "whole-machine"
            or obs.get("accelerator_platform") != executor.get("platform")
            or (obs.get("identity") or {}).get("machine_fingerprint") != executor["machine_identity"]):
        return {}
    rows = obs.get("gpus")
    if not isinstance(rows, list) or not all(isinstance(g, dict) and type(g.get("index")) is int
            and g.get("platform") == executor["platform"] and _available(g.get("total_mib"), 1) for g in rows):
        return {}
    sizes = {g["index"]: g["total_mib"] * 1024**2 for g in rows}
    return sizes if len(sizes) == len(rows) else {}


def _role_checks(plan, node, inventory, observation, server, executor, evidence, locks, sizes, image):
    from .distributed_service import authority_for_node

    steps = list(inventory["next_checks"])
    scope = authority_for_node(server, node)
    if any(scope[key] for key in ("missing_gpu_ids", "missing_operations", "missing_port_roles", "insufficient_limits")):
        steps.append("review_policy")
    if node.image_asset not in inventory["registered_pd_image_ids"]:
        steps.append("verify_pd_image")
    if evidence["basis"] != "current":
        steps.append("verify_local_asset")
    if any(f"{node.server_id}:port:{port}" in locks for port in node.ports.values()):
        steps.append("wait_for_resource_release")
    if observation:
        idle = inventory["idle_authorized_gpu_ids"]
        if idle is not None and not set(node.gpu_ids) <= set(idle):
            steps.append("check_selected_gpus")
        if image:
            try:
                check_selected_devices(observation, node.gpu_ids, image)
            except ValueError:
                steps.append("check_selected_gpus")
        if not _available(observation.get("cpu", {}).get("affinity_cores"), node.limits.cpu_cores):
            steps.append("verify_cpu_capacity")
        if not _available(observation.get("memory", {}).get("available_bytes"), node.limits.memory_gib * GIB):
            steps.append("verify_host_memory")
        disk = workspace_disk(observation.get("disks") or [], executor["root"])
        if not _available((disk or {}).get("available_bytes"), node.limits.disk_gib * GIB):
            steps.append("verify_workspace_space")
    model = {"server_id": node.server_id, "manifest": evidence["manifest"], "manifest_digest": evidence["manifest"]["digest"]}
    current = evidence["basis"] == "current"
    layout = sglang_attention_layout(plan, node, model, image) if current else None
    advice = pd_capacity_advice(plan, node, model, observation if current else None, attention_layout=layout)
    if (advice.get("even_shard_weight_bytes") and all(i in sizes for i in node.gpu_ids)
            and advice["even_shard_weight_bytes"] * len(node.gpu_ids) >
            sum(sizes[i] for i in node.gpu_ids) * advice["mem_fraction_static"]):
        steps.append("static_budget_below_weights")
    for step in advice["next_checks"]:
        if step not in {"measure_rank_peaks", "measure_draft_buffers", "refresh_observation"}:
            steps.append(step)
    if "static_budget_bytes" in advice and advice["observed_min_free_mib"] * (1-advice["mem_fraction_static"]) < 2048:
        steps.append("review_weight_placement")
    return {"role": node.role, "server_id": node.server_id, "model_asset": node.model_asset, "image_asset": node.image_asset,
            "gpu_ids": node.gpu_ids, "model_basis": evidence["basis"], "draft_mem_fraction_static": advice.get("mem_fraction_static"),
            "fraction_source": advice.get("fraction_source"), "next_checks": list(dict.fromkeys(steps)),
            **({"attention_layout": layout} if layout else {})}


def _pd_groups(image, idle, requirements, context, concurrency, obs, limits, model, root):
    best = {}
    for priority, group in device_groups(supported_devices(image, idle)):
        cards = sorted(group, key=lambda g: (-g["free_mib"], g["index"]))
        limit = min(len(cards), 8) if "tensor_parallel" in image["stack_recipe"]["capabilities"] else 1
        for tp in range(1, limit + 1):
            ids = sorted(g["index"] for g in cards[:tp])
            lowest = cards[tp - 1]["free_mib"]
            try:
                fraction = max(0.18, math.ceil(1000 * rank_static_mib(requirements, tp) / lowest) / 1000)
                seed = {"gpu_ids": ids, "serving": {"context_length": context, "mem_fraction_static": fraction},
                        "workload": {"concurrency": [concurrency]}}
                check_capacity(obs, seed, limits, model, root, "sglang")
            except ValueError:
                continue
            choice = (priority if tp > 1 else 0, -lowest, ids, fraction)
            if tp not in best or choice < best[tp]:
                best[tp] = choice
    for tp, (_, negative_free, ids, fraction) in best.items():
        yield tp, ids, fraction, -negative_free


def _seed_widths(viable, allow_unequal):
    widths = {width for _, width in viable}
    pairs = [(p, d) for p in widths for d in widths if p == d or allow_unequal and (p < d and d % p == 0 or (p, d) == (4, 2))]
    nodes = {w: sorted((n for n, tp in viable if tp == w), key=lambda n: (-max(row[2] for row in viable[n, w].values()), n)) for w in widths}
    for p, d in sorted(pairs, key=lambda pair: (sum(pair), pair[0] != pair[1], pair)):
        yield p, d, combinations(nodes[p], 2) if p == d else product(nodes[p], nodes[d])


def _seed_head_slices(roles, images, models, context, aux_protocol):
    placements, assets = {}, {}
    for node, image in zip(roles, images, strict=True):
        role = node["role"]
        if missing_help_flags(image["environment"], "sglang_server_help", ("--page-size", "--dtype")) != []:
            return False
        placements[role] = {k: node[k] for k in ("server_id", "gpu_ids")}
        assets[role] = (models.get((node["server_id"], node["model_asset"])), image, len(node["gpu_ids"]))
    layout = asset_kv_shard_layout(context, "ssh_tcp", placements, assets, aux_protocol=aux_protocol)
    return head_slice_eligible({"mode": "sglang_pd", "pd_transport": "ssh_tcp", "nodes": roles, "pd_aux_protocol": aux_protocol}, layout)


def _seed_roles(request, inventory, observations, servers, executors, matches, models, images):
    context, concurrency = request.effective_context, request.concurrency or 1
    try:
        _, output = target_tokens(context, "sglang", **request.workload_selection)
    except ValueError:
        return None, ["workload_context_exceeded"]
    if request.workload_selection and output > 256:
        return None, ["distributed_output_limit"]
    viable = {}
    images_by_id = {image["id"]: image for image in images}
    models_by_id = {(m.get("server_id"), m["id"]): m for m in models
                    if m["id"] in matches and m.get("manifest_digest") == matches[m["id"]]["manifest"]["digest"]}
    findings = set()
    node_limits = {}
    for node_id, row in inventory.items():
        obs, executor = observations[node_id], executors[node_id]
        if row["next_checks"] or not obs or not executor:
            if row["model_assets"]:
                findings.update(row["next_checks"])
            continue
        policy = servers[node_id]["policy"]
        asset = next(model["id"] for model in row["model_assets"] if model["basis"] == "current")
        model = {"server_id": node_id, "manifest": matches[asset]["manifest"]}
        requirements = model_requirements(model, context, concurrency)
        if not requirements["known"]:
            findings.add(requirements.get("check") or ("measure_state_pool" if requirements.get("attention_geometry") else "inspect_cache_layout"))
            continue
        if request.pd_transport == "ssh_tcp" and servers[node_id]["connection"]["transport"] not in {"ssh", "ssh_chain", "existing_tunnel"}:
            findings.add("review_peer_network")
            continue
        if request.pd_transport == "rdma" and not any(h.get("state")=="4: ACTIVE" for h in (servers[node_id].get("last_node_check") or {}).get("rdma_hcas", [])):
            findings.add("review_peer_network")
            continue
        idle = [g for g in obs["gpus"] if g["index"] in row["idle_authorized_gpu_ids"]
                and _available(g.get("free_mib"), 1) and _available(g.get("total_mib"), g["free_mib"])]
        disk = workspace_disk(obs.get("disks") or [], executor["root"])
        limits = suggested_host_limits(policy, obs.get("cpu") or {}, obs.get("memory") or {}, disk)
        if not limits:
            findings.add("verify_host_limits")
            continue
        node_limits[node_id] = limits
        for image_id in row["registered_pd_image_ids"]:
            image = images_by_id[image_id]
            for tp, ids, fraction, lowest in _pd_groups(image, idle, requirements, context, concurrency, obs, limits, model, executor["root"]):
                role = {"server_id": node_id, "model_asset": asset, "gpu_ids": ids}
                viable.setdefault((node_id, tp), {})[image_id] = (role, fraction, lowest)
        if not any(key[0] == node_id for key in viable):
            findings.add("verify_rank_capacity")
    musa_ssh_nodes = {node for node, observation in observations.items()
                      if (observation or {}).get("accelerator_platform") == "musa"
                      and servers[node]["connection"]["transport"] in {"ssh", "ssh_chain", "existing_tunnel"}}
    fallback = None
    fallback_priority = -1
    port_counts = {node: len(set(server["policy"].get("network_ports", []))) for node, server in servers.items()}
    for prefill_tp, decode_tp, pairs in _seed_widths(viable, request.pd_transport in (None, "ssh_tcp")):
        unequal = prefill_tp != decode_tp
        protocol = "source_rank_v1" if prefill_tp > decode_tp else None
        for left, right in pairs:
            musa_tcp_pair = left in musa_ssh_nodes and right in musa_ssh_nodes
            if left == right or unequal and not musa_tcp_pair:
                continue
            if not unequal and port_counts[left] < 3 <= port_counts[right]:
                left, right = right, left
            if executors[left].get("node_identity") == executors[right].get("node_identity"):
                findings.add("verify_node")
                continue
            matching_images = False
            for a, (p, p_fraction, p_free) in viable[left, prefill_tp].items():
                for b, (d, d_fraction, d_free) in viable[right, decode_tp].items():
                    pair = [images_by_id[a], images_by_id[b]]
                    if pair[0].get("platform") != pair[1].get("platform"):
                        continue
                    ids = [i.get("digest") for i in pair]
                    if not all(re.fullmatch("sha256:[a-f0-9]{64}", str(i)) for i in ids):
                        continue
                    if not pair[0].get("environment") or pair[0]["environment"] != pair[1].get("environment"):
                        continue
                    fingerprints = [validated_runtime_fingerprint(i.get("runtime_fingerprint"), i["digest"]) for i in pair]
                    if ids[0] != ids[1] and (not all(fingerprints) or fingerprints[0]["runtime_sha256"] != fingerprints[1]["runtime_sha256"]):
                        continue
                    matching_images = True
                    fraction = max(p_fraction, d_fraction)
                    if min(p_free, d_free) * (1 - fraction) < 2048:
                        findings.add("verify_rank_capacity")
                        continue
                    transport = request.pd_transport or ("ssh_tcp" if musa_tcp_pair else None)
                    backend = pd_site_check(transport, (i.get("platform") for i in pair))
                    roles = [{**p, "role": "prefill", "image_asset": a}, {**d, "role": "decode", "image_asset": b}]
                    if unequal and not _seed_head_slices(roles, pair, models_by_id, context, protocol):
                        findings.add("verify_unequal_tp_transfer")
                        continue
                    widths = ({"tensor_ranks_by_role": {"prefill": prefill_tp, "decode": decode_tp}}
                              if unequal else {"tensor_ranks_per_node": prefill_tp})
                    suggestion = {"basis": "registered_asset_estimate", **widths, "context_length": context,
                            **({"pd_aux_protocol": protocol} if protocol else {}),
                            "max_concurrency": concurrency, "mem_fraction_static": fraction,
                            **({"max_new_tokens": output, **request.workload_selection} if request.workload_selection else {}),
                            "limits_per_node": {k: min(node_limits[left][k], node_limits[right][k]) for k in node_limits[left]},
                            "requested_transport": request.pd_transport, "proposed_transport": transport,
                            "roles": roles,
                            "next_checks": [backend, "review_peer_network", "review_runtime_limits", "compose_pair_draft"]}
                    priority = 2 * int(backend == "review_musa_tcp_site" or request.pd_transport == "rdma") + int(
                        port_counts[left] >= 3 and port_counts[right] >= 1)
                    if priority == 3:
                        return suggestion, []
                    if priority > fallback_priority:
                        fallback, fallback_priority = suggestion, priority
            if not matching_images:
                findings.add("verify_matching_images")
    return (fallback, []) if fallback else (None, sorted(findings))


def adoption_digest(proposal, query, nodes):
    keys = ("server_id", "server_revision", "policy_revision", "node_identity", "executor_epoch", "observation_digest",
            "model_digest", "model_revision", "image_digest", "image_revision", "stack_digest", "environment_digest")
    return digest([query, {k: v for k, v in proposal.items() if k != "adoption_sha256"},
                   [{k: node.get(k) for k in keys} for node in nodes]])


def _owner_drafts(db, request, matches, mode="sglang_pd"):
    """Filter by exact asset identities before loading and ranking a bounded set of distinct recipes."""
    if request.single_node_gpu_count:
        return [], False
    selected = json.dumps(list(matches))
    try:
        _, output = target_tokens(request.effective_context, "sglang" if mode == "sglang_pd" else "vllm", **request.workload_selection)
    except ValueError:
        return [], False
    rows = db.execute("""
        SELECT id, json_extract(data,'$.plan'), json_extract(data,'$.plan_digest') FROM pd_tasks
        WHERE json_extract(data,'$.status')='draft' AND json_extract(data,'$.plan.mode')=?
          AND (?='sglang_pd' OR json_type(data,'$.plan.ray_site')='object')
          AND json_extract(data,'$.session_id') IS NULL
          AND json_extract(data,'$.plan.nodes[0].model_asset') IN (SELECT value FROM json_each(?))
          AND json_extract(data,'$.plan.nodes[1].model_asset') IN (SELECT value FROM json_each(?))
          AND (? IS NULL OR coalesce(json_extract(data,'$.plan.pd_transport'),'rdma')=?)
          AND coalesce(json_extract(data,'$.plan.context_length'),4096)>=?
          AND coalesce(json_extract(data,'$.plan.max_new_tokens'),32)>=?
          AND coalesce(json_extract(data,'$.plan.max_concurrency'),2)>=?
        ORDER BY rowid DESC""", (mode, mode, selected, selected, request.pd_transport, request.pd_transport,
                                  request.effective_context if request.workload_selection or mode == "vllm_ray" else request.context_length or 0,
                                  output if request.workload_selection else 0, request.concurrency or 0))
    seen, drafts = set(), []
    for index, (task_id, raw, checksum) in enumerate(rows):
        if index == 1000:
            return drafts, True
        source = json.loads(raw)
        if digest(source) != checksum:
            continue
        try:
            plan = DistributedPlan.model_validate(source)
        except ValidationError:
            continue
        if any(n.model_asset not in matches or matches[n.model_asset]["server_id"] != n.server_id for n in plan.nodes):
            continue
        identity = digest(plan.model_dump(exclude={"request_id", "title"}))
        if identity not in seen:
            if len(drafts) == 48:
                return drafts, True
            drafts.append((task_id, plan))
            seen.add(identity)
    return drafts, False


def _ray_advice(service, drafts, matches, images, inventory, observations, executors, locks):
    if not drafts and sum((obs or {}).get("accelerator_platform") == "cuda" for obs in observations.values()) < 2:
        return [], set()
    from .ray_site import native_cuda_image

    options, checks = [], set()
    for task_id, plan in drafts:
        raw = plan.model_dump()
        if locks.intersection(service.resources({"plan": raw})):
            checks.add("wait_ray_reservation")
            continue
        if any(matches[n.model_asset]["basis"] != "current" or (n.server_id, n.image_asset) not in images for n in plan.nodes):
            checks.add("verify_ray_assets")
            continue
        pending = {step for n in plan.nodes for step in inventory[n.server_id]["next_checks"]
                   if step in {"prepare_executor", "verify_node", "refresh_observation"}}
        if pending:
            checks.update(pending)
            continue
        pending = {row["action"] for node in plan.nodes for row in device_preparation(node, observations[node.server_id])
                   if row["status"] != "passed"}
        if pending:
            checks.update(pending)
            continue
        checked = service.preflight(raw)
        if (not checked["ready_for_review"] or
                any(row.get("model_digest") != matches[n.model_asset]["manifest"]["digest"]
                    or row.get("image_digest") != images[n.server_id, n.image_asset].get("digest")
                    for n, row in zip(plan.nodes, checked["nodes"], strict=True))):
            checks.add("inspect_ray_draft")
            continue
        options.append({"topology": "vllm_ray", "engine": "vllm", "basis": "reviewed_draft", "source_task_id": task_id,
                        "static_review_passed": True, "ready_for_execution": False, "required_checks": ["review_ray_site"],
                        "nodes": [n.model_dump(include={"role", "server_id", "gpu_ids", "model_asset", "image_asset"}) for n in plan.nodes],
                        "context_length": plan.context_length, "max_concurrency": plan.max_concurrency,
                        "tensor_parallel_size": plan.ray_tensor_parallel_size, "total_gpus": sum(len(n.gpu_ids) for n in plan.nodes),
                        "mem_fraction_static": plan.ray_memory_fraction, "memory_parameter": "--gpu-memory-utilization"})
    if options or drafts:
        return options, checks if not options else set()
    current = {m["server_id"]: m["manifest"]["config"] for m in matches.values() if m["basis"] == "current"}
    peers = {}
    for (server, _), image in images.items():
        config = current.get(server)
        recipe = image.get("stack_recipe") or {}
        quantization = (config or {}).get("quantization_config") or {}
        if (not config or (observations.get(server) or {}).get("accelerator_platform") != "cuda" or not native_cuda_image(image)
                or config.get("model_type") not in recipe.get("model_types", []) or "tensor_parallel" not in recipe.get("capabilities", [])
                or not isinstance(quantization, dict) or quantization.get("quant_method", "none") not in recipe.get("quantizations", ["none"])):
            continue
        allowed = inventory[server]["idle_authorized_gpu_ids"] or []
        if not supported_devices(image, [gpu for gpu in observations[server]["gpus"] if gpu["index"] in allowed]):
            continue
        identity = executors[server].get("node_identity")
        if re.fullmatch(r"[a-f0-9]{64}", str(identity)) and re.fullmatch(r"sha256:[a-f0-9]{64}", str(image.get("digest"))):
            peers.setdefault(image["digest"], set()).add(identity)
    if any(len(nodes) >= 2 for nodes in peers.values()):
        checks.add("prepare_ray_site")
    return options, checks


def _deployment_knowledge(service, advice, servers, model_digest=None, images=(), observations=None, baseline_targets=()):
    nodes = {}
    for key, server in servers.items():
        obs = fresh_observation(service.infra.resources, server, (observations or {}).get(key)) or {}
        drivers = {gpu["index"]: gpu["driver"] for gpu in obs.get("gpus", []) if isinstance(gpu, dict) and type(gpu.get("index")) is int
                   and isinstance(gpu.get("driver"), str) and re.fullmatch(r"[0-9][0-9A-Za-z.+_-]{0,39}", gpu["driver"])}
        nodes[key] = {**server, "observed_platform": obs.get("accelerator_platform"), "gpu_drivers": drivers,
                      "observed_machine": (obs.get("identity") or {}).get("machine_fingerprint"), "observed_drivers": sorted(set(drivers.values()))}
    platforms = {key: node["observed_platform"] for key, node in nodes.items()}
    with service.registry.db() as db:
        knowledge = lookup(db, model_digest=model_digest, images=images, servers=nodes)
    available_images = {(image["server_id"], image["id"]) for image in images}
    matched = []
    if baseline_targets and advice.get("input_tokens") is None and advice.get("output_tokens") is None:
        with service.store.db() as db:
            matched = matching_baselines(db, baseline_targets, context_length=advice["context_length"], concurrency=advice["concurrency"],
                                         gpu_count=advice.get("single_node_gpu_count"))
    knowledge["performance"] = performance_experience(service, matched, platforms)
    for item in knowledge["performance"]:
        item["current_image_prepared"] = (item["server_id"], item["image_asset"]) in available_images
    return knowledge


def _calibration(service, choices, targets, executors, images, namespace):
    from .pd_baseline_report import calibration_observation

    selected = sorted(choices, key=lambda c: (not c.get("proposal_template"), len(c["gpu_ids"]), c["server_id"], c["image_asset"]))[:8]
    registered = {(t["server_id"], t["model_asset"], t["image_asset"]): t for t in targets if t}
    with service.store.db() as db:
        db.execute("BEGIN")
        for choice in selected:
            node, model, image = (choice[key] for key in ("server_id", "model_asset", "image_asset"))
            current = registered.get((node, model, image))
            boot = (executors[node].get("probe") or {}).get("boot_id")
            packages = images[node, image]["environment"].get("runtime_packages_sha256")
            if not current or not boot or current["image_id"] != choice["image_digest"] or current["runtime_packages_sha256"] != packages:
                continue
            matches = matching_baselines(db, [{**current, "gpu_ids": choice["gpu_ids"]}],
                                         context_length=choice["context_length"], concurrency=choice["concurrency"], state_pool=True)
            for match in matches:
                try:
                    observed = calibration_observation(db, match, choice, boot, namespace)
                except (AttributeError, IndexError, KeyError, TypeError, ValueError):
                    continue
                if observed:
                    choice["state_pool_observation"] = observed
                    break
    return {"targets": selected, "target_count": len(choices), "ready_for_execution": False,
            "required_measurements": ["linear_state_pool", "rank_device_mapping", "runtime_peak_memory"],
            "phases": ["load", "warmup", "request"],
            "execution_blockers": [] if any(c.get("proposal_template") for c in selected)
            else sorted({c["review_blocker"] for c in selected})}


def recommend(service, request, servers, *, owner=False, session_id=None):
    """Expose bounded public summaries. Selection never claims resources or creates a task."""
    target = request.model_asset
    registered = {s["id"]: s for s in servers}
    registered_assets = service.assets.rows("fleet_assets")
    assets = {a["asset_id"]: a for a in registered_assets if a["kind"] == "model"}
    result = {"model_asset": target, "nodes": [], "candidates": [], "ready_for_execution": False}
    asset = assets.get(target)
    signature = None
    if asset:
        target_server = registered.get(asset["server_id"]) or service.registry.get(asset["server_id"])
        signature = _model_evidence(service.assets, target_server, asset)
    if not signature:
        checks = ["verify_local_asset" if asset else "select_registered_model"]
        advice = advice_result(request, checks=checks)
        advice["knowledge"] = _deployment_knowledge(service, advice, registered)
        return {**result, "next_checks": checks, "deployment_advice": advice}
    model_digest = signature["manifest"]["digest"]
    result["model_manifest_digest"] = model_digest
    matches = {}
    for key, other in assets.items():
        server = registered.get(other["server_id"])
        if server:
            evidence = signature if key == target else _model_evidence(service.assets, server, other)
            if evidence and evidence["manifest"]["digest"] == model_digest:
                matches[key] = {**evidence, "server_id": server["id"], "revision": other.get("revision")}
    models, images = service.assets.projected()
    for model in models:
        match = matches.get(model["id"])
        if match and match["server_id"] == model["server_id"]:
            match["manifest_digest"] = model.get("manifest_digest")
    pending = {a["asset_id"] for a in registered_assets if a.get("operation_id")}
    images = [i for i in images if i["id"] not in pending]
    images_by_node = {(image["server_id"], image["id"]): image for image in images}
    has_peer_model = not request.single_node_gpu_count and len({m["server_id"] for m in matches.values()}) >= 2
    with service.store.db() as db:
        locks = {key for (key,) in db.execute("SELECT resource FROM locks")}
        drafts, result["scan_truncated"] = _owner_drafts(db, request, matches)
        ray_drafts, ray_scan_truncated = [], False
        if not request.pd_transport and has_peer_model:
            ray_drafts, ray_scan_truncated = _owner_drafts(db, request, matches, "vllm_ray")
        failures = [] if request.single_node_gpu_count else _native_trial_history(db, model_digest, matches, request.pd_transport)
        if failures:
            result["prior_native_failures"] = failures
        targets = [baseline_target(registered[m["server_id"]], key, model_digest, image)
                   for key, m in matches.items() for image in registered_assets
                   if image["kind"] == "image" and image["server_id"] == m["server_id"]]
        baselines = matching_baselines(db, targets, gpu_count=request.single_node_gpu_count)
        if baselines:
            result["prior_single_node_baselines"] = baselines
        namespace = digest(str(service.root))
        transfers, requests = ([], []) if request.single_node_gpu_count else _paired_transfer_history(db, targets, model_digest, request.pd_transport, namespace)
        if transfers:
            result["prior_pd_transfers"] = transfers
        if not request.single_node_gpu_count and request.pd_transport in (None, "ssh_tcp"):
            from .pd_transport_benchmark import previous_benchmarks

            benchmarks = previous_benchmarks(db, targets, namespace)
            if benchmarks:
                result["prior_transport_benchmarks"] = benchmarks
    inventory, observations, executors, sizes = {}, {}, {}, {}
    for node_id, server in registered.items():
        try:
            executor = service.assets.executor(node_id)
        except ValueError:
            executor = None
        row, obs = _node_inventory(service, server, executor, matches, images, signature, locks)
        inventory[node_id], observations[node_id], executors[node_id] = row, obs, executor
        sizes[node_id] = _last_device_sizes(service, server, executor)
    result["nodes"] = list(inventory.values())
    candidates = []
    from .pd_transport_benchmark import advice_for_draft

    for task_id, plan in drafts:
        shards = pd_kv_shard_layout(plan, models, images)
        roles = [_role_checks(plan, n, inventory[n.server_id], observations[n.server_id], registered[n.server_id],
                              executors[n.server_id], matches[n.model_asset], locks, sizes[n.server_id],
                              images_by_node.get((n.server_id, n.image_asset))) for n in plan.nodes]
        if shards and not head_slice_eligible(plan.model_dump(), shards):
            for role in roles:
                if shards.get("connector", {}).get("status") == "incompatible":
                    role["next_checks"].append("select_aligned_kv_shards")
                role["next_checks"].append(shards.get("connector", {}).get("request_blocker", "verify_unequal_tp_transfer"))
        gaps = sum(len(n["next_checks"]) for n in roles)
        checked = not gaps and service.preflight(plan.model_dump())["ready_for_review"]
        backend = pd_site_check(plan.pd_transport, ((observations[n.server_id] or {}).get("accelerator_platform") for n in plan.nodes))
        path_advice = None if shards else advice_for_draft(plan, result.get("prior_transport_benchmarks", []))
        candidates.append({"source_task_id": task_id, "title": plan.title, "pd_transport": plan.pd_transport,
                           "context_length": plan.context_length, "max_concurrency": plan.max_concurrency,
                           "roles": roles, "condition_gaps": gaps, "static_review_passed": bool(checked),
                           "backend_check": backend, "next_checks": [backend] if checked else ["inspect_saved_plan", backend],
                           **({"kv_shard_layout": shards} if shards else {}),
                           **({"transport_advice": path_advice} if path_advice else {})})
    candidates.sort(key=lambda c: (not c["static_review_passed"], c["backend_check"] != "review_musa_tcp_site",
                                   any("static_budget_below_weights" in role["next_checks"] for role in c["roles"]),
                                   c["condition_gaps"]))
    result["candidate_count"] = len(candidates)
    result["candidates"] = candidates[:5]
    for candidate in result["candidates"]:
        task_id = candidate["source_task_id"]
        plan_digest = service.get(task_id)["plan_digest"]
        path = candidate.get("transport_advice")
        if path and path["action"] == "verify_model_request_on_pair" and requests:
            benchmark = next(b for b in benchmarks if b["run_id"] == path["source_run_id"])
            plan = next(p for key, p in drafts if key == task_id)
            with service.store.db() as db:
                advice = _next_request_step(db, task_id, plan_digest, plan, benchmark, requests, namespace)
            if advice:
                path.update(advice)
        for receipt in service.rehearsal_runs(task_id):
            if settings := frozen_fractions(receipt, task_id, plan_digest):
                candidate["last_frozen_memory_fractions"] = settings
                break
    result["next_checks"] = ["inspect_saved_plan"] if candidates else ["verify_peer_model"]
    if has_peer_model and not any(c["static_review_passed"] and (request.pd_transport or c["backend_check"] == "review_musa_tcp_site") for c in candidates):
        proposal, steps = _seed_roles(request, inventory, observations, registered, executors, matches, models, images)
        if owner and proposal and proposal["proposed_transport"] in {"ssh_tcp", "rdma"}:
            projected_models = {(model["server_id"], model["id"]): model for model in models if model.get("server_id")}
            inputs = []
            for role in proposal["roles"]:
                node = role["server_id"]
                image = images_by_node[node, role["image_asset"]]
                model = projected_models.get((node, role["model_asset"]))
                observation = observations[node]
                epoch = (executors[node].get("probe") or {}).get("executor_epoch")
                if (not model or not model.get("manifest_digest") or not observation.get("digest")
                        or not epoch or not executors[node].get("node_identity")):
                    break
                inputs.append({"server_id": node, "server_revision": registered[node]["revision"],
                               "policy_revision": registered[node]["policy_revision"], "node_identity": executors[node]["node_identity"],
                               "executor_epoch": epoch, "observation_digest": observation["digest"],
                               "model_digest": model["manifest_digest"], "model_revision": model.get("fleet_asset_revision"),
                               "image_digest": image["digest"], "image_revision": image.get("fleet_asset_revision"),
                               "stack_digest": digest(image["stack_recipe"]), "environment_digest": digest(image["environment"])})
            if len(inputs) == 2:
                proposal["adoption_sha256"] = adoption_digest(proposal, request.model_dump(exclude_none=True), inputs)
        result["asset_proposal"] = proposal
        result["next_checks"] = ["inspect_saved_plan"] if candidates else []
        result["next_checks"].extend(["compose_pair_draft"] if proposal else steps)
    current_model = next((model for model in matches.values() if model["basis"] == "current"), None)
    capacity = hybrid_capacity(current_model, request.effective_context, request.concurrency or 1)
    options, exploratory, blocked, calibration = [], [], set(), []
    ray_checks = set()
    if has_peer_model and request.output_tokens and request.output_tokens > 256:
        blocked.add("distributed_output_limit")
    elif not request.pd_transport and has_peer_model:
        ray_options, ray_checks = _ray_advice(service, ray_drafts, matches, images_by_node, inventory, observations, executors, locks)
        options.extend(ray_options)
        blocked.update(ray_checks)
    prefill_context_checks = []
    for node_id, row in inventory.items():
        single, checks, measurements = single_node_candidates(request, registered[node_id], row, observations[node_id],
                                                             executors[node_id], matches, images, service.root, prefill_context_checks=prefill_context_checks)
        options.extend(single)
        calibration.extend(measurements)
        blocked.update(checks)
    for draft in candidates:
        if (draft["static_review_passed"] and draft["context_length"] >= request.effective_context
                and draft["max_concurrency"] >= (request.concurrency or 1)):
            target = options if draft["backend_check"] == "review_musa_tcp_site" else exploratory
            target.append(pd_option(draft["roles"], "reviewed_draft", source_task_id=draft["source_task_id"],
                                    pd_transport=draft["pd_transport"], context_length=draft["context_length"],
                                    max_concurrency=draft["max_concurrency"], required_checks=[draft["backend_check"]]))
            if target is exploratory:
                blocked.add(draft["backend_check"])
        else:
            blocked.update(step for role in draft["roles"] for step in role["next_checks"])
    if proposal := result.get("asset_proposal"):
        roles = [{**r, "draft_mem_fraction_static": proposal["mem_fraction_static"]} for r in proposal["roles"]]
        exploratory.append(pd_option(roles, "capacity_estimate", pd_transport=proposal["proposed_transport"],
                                     required_checks=proposal["next_checks"]))
        blocked.update(proposal["next_checks"])
    if request.workload_selection:
        for option in (*options, *exploratory):
            if option["topology"] in {"prefill_decode", "vllm_ray"}:
                option["required_checks"] = [*option["required_checks"], "measure_distributed_workload"]
    if not registered:
        blocked.add("register_server")
    measurement_plan = _calibration(service, calibration, targets, executors, images_by_node, namespace) if capacity else None
    if measurement_plan:
        from .deployment_advice import calibrated_trial
        from .deployment_history import attach_calibration_observations

        attach_calibration_observations(service, measurement_plan, observations, executors, matches, images_by_node,
                                        owner=owner, session_id=session_id, pid_limit=request.calibration_pid_limit)
        for target in measurement_plan["targets"]:
            option, gap = calibrated_trial(target, matches[target["model_asset"]], observations[target["server_id"]], request.ttft_slo_ms)
            if option:
                options.append(option)
            if gap:
                target["trial_blocker"] = gap
                blocked.add(gap)
    advice = advice_result(request, options, blocked, exploratory, hybrid_capacity=capacity, calibration=measurement_plan)
    weights = manifest_weight_bytes(signature["manifest"])
    if weights and not advice["preferred"]:
        shortfalls = []
        for node, row in inventory.items():
            observed = observations[node] or fresh_observation(service.infra.resources, registered[node])
            if gap := _checkpoint_shortfall(registered[node], observed, row, weights, request.single_node_gpu_count,
                                            config=signature["manifest"]["config"], owner=owner):
                shortfalls.append(gap)
        if shortfalls:
            advice["checkpoint_capacity"] = {"model_manifest_sha256": model_digest, "nodes": shortfalls}
    if prefill_context_checks:
        advice["prefill_context_checks"] = prefill_context_checks
    if ray_scan_truncated:
        advice["ray_scan_truncated"] = True
    if advice["preferred"]:
        if advice["preferred"]["topology"] == "vllm_ray":
            advice["next_experiment"] = "review_ray_site"
        if ray_checks:
            advice["ray_preparation"] = sorted(ray_checks)
    from .deployment_history import attach_observations

    attach_observations(service, advice, matches, images_by_node, observations, executors, registered,
                        owner=owner, session_id=session_id)
    if session_id and not owner and registered:
        from .deployment_decision import shared_decision

        if shared := shared_decision(service, session_id, request, model_digest, advice, images_by_node, observations, executors):
            advice["shared_layout_decision"] = shared
    advice["knowledge"] = _deployment_knowledge(service, advice, registered, model_digest, images, observations, targets if baselines else ())
    result["deployment_advice"] = advice
    if request.single_node_gpu_count:
        result["next_checks"] = advice["blocking_checks"]
    if request.workload_selection:
        for group in ("prior_single_node_baselines", "prior_pd_transfers", "prior_native_failures", "prior_transport_benchmarks"):
            for item in result.get(group, []):
                item["workload_match"] = "unverified"
        for candidate in result["candidates"]:
            if path := candidate.get("transport_advice"):
                path["workload_match"] = "unverified"
                path.pop("workload_observation_ids", None)
    return result


def _native_trial_history(db, model_digest, matches, transport):
    """Keep failed trial evidence advisory, scoped to compatible registered nodes and the transport filter."""
    from .pd_trial import NEXT_CHECK

    selected = json.dumps(list(matches))
    rows = db.execute("""
        SELECT t.id,t.task_id,t.summary,json_extract(p.data,'$.plan'),json_extract(p.data,'$.plan_digest')
        FROM pd_trials t JOIN pd_tasks p ON p.id=t.task_id
        WHERE json_extract(p.data,'$.session_id') IS NULL AND json_extract(p.data,'$.plan.mode')='sglang_pd'
          AND json_extract(t.summary,'$.model_manifest_sha256')=?
          AND json_extract(t.summary,'$.stage') IN ('native_crash_with_pending_extra_state','engine_native_crash')
          AND json_extract(p.data,'$.plan.nodes[0].model_asset') IN (SELECT value FROM json_each(?))
          AND json_extract(p.data,'$.plan.nodes[1].model_asset') IN (SELECT value FROM json_each(?))
          AND (? IS NULL OR coalesce(json_extract(p.data,'$.plan.pd_transport'),'rdma')=?)
        ORDER BY t.rowid DESC LIMIT 3""", (model_digest, selected, selected, transport, transport))
    history = []
    for run_id, task_id, raw, saved, checksum in rows:
        summary, plan = json.loads(raw), json.loads(saved)
        if (summary.get("run_id") != run_id or summary.get("plan_digest") != checksum or digest(plan) != checksum
                or any(matches[node["model_asset"]]["server_id"] != node["server_id"] for node in plan["nodes"])):
            continue
        history.append({"run_id": run_id, "source_task_id": task_id, "stage": summary["stage"],
                        "native_failure": summary["native_failure"], "pd_transport": plan.get("pd_transport", "rdma"),
                        "tensor_ranks": {n["role"]: len(n["gpu_ids"]) for n in plan["nodes"]},
                        "next_checks": [NEXT_CHECK[summary["stage"]], "verify_single_node_then_same_request_pd"],
                        "formal_acceptance": False, "provenance": summary["provenance"]})
    return history


def _paired_transfer_history(db, targets, model_digest, transport, namespace):
    """Carry settled two-node request evidence into planning for the same physical nodes and base images."""
    selected = {(t["server_id"], t["model_asset"], t["image_asset"], t["node_identity"], t["image_id"])
                for t in targets if t}
    if len({item[0] for item in selected}) < 2:
        return [], []
    nodes = json.dumps(sorted({item[0] for item in selected}))
    rows = db.execute("""
        SELECT t.id,t.task_id,t.summary,json_extract(p.data,'$.plan'),json_extract(p.data,'$.plan_digest')
        FROM pd_trials t JOIN pd_tasks p ON p.id=t.task_id JOIN pd_rehearsal_runs r ON r.id=t.id AND r.task_id=t.task_id
        WHERE json_extract(p.data,'$.session_id') IS NULL AND json_extract(p.data,'$.plan.mode')='sglang_pd'
          AND json_extract(t.summary,'$.model_manifest_sha256')=? AND json_extract(t.summary,'$.owner_request.dispatch_basis')='owner_response'
          AND (json_type(t.summary,'$.route_correlated')='true' OR json_extract(t.summary,'$.stage')='request_kv_observed'
               OR json_type(t.summary,'$.owner_request.response_sha256')='text')
          AND json_extract(r.receipt,'$.execution_mode')='disaggregated_pair' AND json_type(r.receipt,'$.container_cleanup_confirmed')='true'
          AND json_extract(p.data,'$.plan.nodes[0].server_id') IN (SELECT value FROM json_each(?))
          AND json_extract(p.data,'$.plan.nodes[1].server_id') IN (SELECT value FROM json_each(?))
          AND (? IS NULL OR coalesce(json_extract(p.data,'$.plan.pd_transport'),'rdma')=?)
        ORDER BY t.rowid DESC LIMIT 48""", (model_digest, nodes, nodes, transport, transport)).fetchall()
    if not rows:
        return [], []
    from .pd_owned_run import _stored_run
    from .pd_transfer_material import read_transfer_material
    from .pd_trial import followup

    history, requests = [], []
    for run_id, task_id, raw, saved, checksum in rows:
        summary, plan = json.loads(raw), json.loads(saved)
        if (summary.get("run_id") != run_id or summary.get("plan_digest") != checksum or digest(plan) != checksum
                or summary.get("stage") == "model_manifest_mismatch"):
            continue
        try:
            run, bindings = _stored_run(db, task_id, run_id)
        except (ValueError, KeyError, TypeError):
            continue
        observed = set()
        for node in plan["nodes"]:
            proof = bindings.get(node["server_id"], {})
            observed.add((node["server_id"], node["model_asset"], node["image_asset"],
                          proof.get("node_identity"), proof.get("binding", {}).get("image_id")))
        if run.get("plan_digest") != checksum or len(observed) != 2 or not observed <= selected:
            continue
        fields = ("stage", "run_id", "probe_id", "http_status", "generation_observed", "prefill_ranks", "decode_ranks", "owner_request",
                  "extra_state_returns", "aux_returns", "request_transfer_failures", "request_transfer_pending", "prefill_timeout_log", "cleanup_confirmed")
        item = {**{key: summary[key] for key in fields if key in summary}, "source_task_id": task_id,
                        "pd_transport": plan.get("pd_transport", "rdma"), "tensor_ranks": {n["role"]:len(n["gpu_ids"]) for n in plan["nodes"]},
                        "provenance": summary["provenance"], "next_checks": followup(summary)["next_checks"], "formal_acceptance": False}
        try:
            material = read_transfer_material(db, task_id, run_id)
        except (KeyError, TypeError, ValueError):
            continue
        if material and material["plan_digest"] == checksum and all(
                material["role_recipe_sha256"].get(n["role"]) == bindings[n["server_id"]]["binding"]["recipe_sha256"] for n in plan["nodes"]):
            item["observed_transfer_settings"] = material["settings"]
            item["transfer_evidence_sha256"] = material["evidence_sha256"]
            if material.get("relay_settings"):
                item["observed_transfer_settings"] = {**material["settings"], **material["relay_settings"]}
                item["relay_evidence_sha256"] = material["relay_evidence_sha256"]
                if material["relay_settings"].get("data_path") == "peer_ssh_stdio":
                    from .pd_peer_report import path_observation

                    item["peer_path"] = path_observation(db, run, material["role_recipe_sha256"])
            profile = _model_profile(plan, run, bindings, material, namespace)
            if profile and _has_request_receipt(run, summary, item.get("peer_path")):
                requests.append((item, profile))
        if len(history) < 3:
            history.append(item)
    return history, requests


def _model_profile(plan, run, bindings, material, namespace):
    """Describe the witnessed model conditions. Source digests and settings are safe to present."""
    from typing import get_args

    from .pd_workload import Tuning

    scope = run.get("workload_scope") or {}
    if (not material or run.get("execution_mode") != "disaggregated_pair" or run.get("formal_acceptance") is not False
            or not isinstance(scope, dict) or material.get("plan_digest") != run.get("plan_digest")
            or scope.get("plan_digest") != run["plan_digest"]
            or not isinstance(scope.get("settings"), dict) or not scope["settings"]
            or not set(scope["settings"]).issubset(get_args(Tuning))
            or any(type(v) not in (bool, int, float) or not math.isfinite(v) for v in scope["settings"].values())
            or not re.fullmatch(r"[a-f0-9]{64}", str(scope.get("environment_sha256")))
            or any(proof.get("workspace", {}).get("owner_namespace") != namespace for proof in bindings.values())):
        return None
    try:
        plan = DistributedPlan.model_validate(plan)
        recipes = {n.role: bindings[n.server_id]["binding"]["recipe_sha256"] for n in plan.nodes}
        roles = {n.role: (bindings[n.server_id]["node_identity"], bindings[n.server_id]["binding"]["image_id"])
                 for n in plan.nodes}
    except (KeyError, TypeError, ValueError):
        return None
    if recipes != material["role_recipe_sha256"] or plan.pd_transport != "ssh_tcp":
        return None
    transfer = {**material["settings"], **material.get("relay_settings", {})}
    if (not re.fullmatch(r"[a-f0-9]{64}", str(transfer.get("transfer_native_sha256")))
            or transfer.get("transfer_batch_blocks") != scope["settings"].get("transfer_batch_blocks")
            or transfer.get("data_path") not in (None, "peer_ssh_stdio")):
        return None
    return {"plan": digest(plan.model_dump(exclude={"title", "request_id"})), "roles": roles, "transfer": transfer,
            "settings": scope["settings"], "environment_sha256": scope["environment_sha256"]}


def _has_request_receipt(run, summary, peer):
    """Require the original owner response, including its probe and digest, before advancing advice."""
    from .pd_trial import NEXT_CHECK

    probe, owner = summary.get("probe_id"), summary.get("owner_request") or {}
    manifest = summary.get("model_manifest_sha256")
    if (run.get("workspace_cleanup") != "verified_absent" or run.get("container_cleanup_confirmed") is not True
            or not re.fullmatch(r"[a-f0-9]{64}", str(manifest))
            or summary.get("model_manifests") != {"prefill": manifest, "decode": manifest}
            or not re.fullmatch(r"[a-f0-9]{32}", str(probe)) or owner.get("dispatch_basis") != "owner_response"
            or not re.fullmatch(r"[a-f0-9]{64}", str(owner.get("response_sha256")))
            or summary.get("matches_planned_alias") is not True or summary.get("formal_acceptance") is not False):
        return False
    stages = [s for s in run["stages"] if s.get("stage") in
              {"send_probe", "probe_dispatched", "generation_failed", "generation_observed"}]
    terminal = owner.get("terminal_stage")
    if (terminal not in {"generation_failed", "generation_observed"}
            or [s.get("stage") for s in stages] != ["send_probe", "probe_dispatched", terminal]
            or any(s.get("probe_id") != probe for s in stages)
            or stages[-1].get("response_sha256") != owner["response_sha256"]
            or type(summary.get("http_status")) is not int
            or not (summary["http_status"] == owner.get("http_status") == stages[-1].get("http_status"))
            or summary.get("generation_observed") is not (terminal == "generation_observed")):
        return False
    positive = summary["stage"] == "request_kv_observed"
    if positive and (terminal != "generation_observed" or summary["http_status"] != 200
                     or summary.get("route_correlated") is not True):
        return False
    if peer is not None:
        window = peer.get("request_window") or {}
        rounds = peer.get("rounds") or []
        if (len(rounds) != 1 or rounds[0].get("challenge") != probe or window.get("probe_id") != probe
                or window.get("state") not in {"reconciled", "unreconciled"}):
            return False
        # The request snapshots bracket this response. Persistent model connections
        # can still be open after all its KV bytes have been received and committed.
        if positive and window["state"] != "reconciled":
            return False
    return positive or summary["stage"] in NEXT_CHECK


def _next_request_step(db, task_id, checksum, plan, benchmark, requests, namespace):
    from .pd_owned_run import _stored_run
    from .pd_transfer_material import read_transfer_material

    signature = digest(plan.model_dump(exclude={"title", "request_id"}))
    anchor = db.execute("SELECT id FROM pd_rehearsal_runs WHERE task_id=? AND "
                        "json_extract(receipt,'$.execution_mode')='disaggregated_pair' ORDER BY rowid DESC LIMIT 1",
                        (task_id,)).fetchone()
    profile = None
    if anchor:
        try:
            run, bindings = _stored_run(db, task_id, anchor[0])
            material = read_transfer_material(db, task_id, anchor[0])
            profile = _model_profile(plan.model_dump(), run, bindings, material, namespace)
        except (KeyError, TypeError, ValueError):
            return None
        if not profile or run["plan_digest"] != checksum:
            return None
    for request, witnessed in requests:
        values = witnessed["transfer"]
        if (witnessed["plan"] != signature or profile is not None and witnessed != profile
                or values["transfer_native_sha256"] != benchmark["native_sha256"]
                or any(values.get(k) != benchmark.get(k) for k in (
                    "data_path", "data_path_source_sha256", "relay_window_frames", "relay_source_sha256"))):
            continue
        positive = request["stage"] == "request_kv_observed"
        rounds = (request.get("peer_path") or {}).get("rounds") or []
        settlement = ({"whole_path_clean_completion": rounds[0].get("clean_completion")} if rounds else {})
        return {"action": "retest_target_workload" if positive else "inspect_model_request_stage",
                "model_run_id": request["run_id"], "model_task_id": request["source_task_id"],
                "probe_id": request["probe_id"], "request_stage": request["stage"],
                "request_checks": request["next_checks"], "response_sha256": request["owner_request"]["response_sha256"],
                "workload_observation_ids": _workload_ids(db, request, witnessed),
                "settings_basis": "draft_freeze" if profile else "suggested_from_history",
                "model_conditions_sha256": digest(witnessed), "frozen_model_settings": witnessed["settings"],
                "frozen_transfer_settings": values, **settlement, "formal_acceptance": False}
    return None


def _workload_ids(db, request, witnessed):
    from .pd_workload import run_environment, verified_batches

    task, run = request["source_task_id"], request["run_id"]
    rows = db.execute("""
        SELECT w.id,w.sha256,w.raw,b.measured_digest,b.raw,r.receipt,t.summary
        FROM pd_workloads w JOIN pd_runner_batches b ON b.task_id=w.task_id AND b.id=?
        JOIN pd_rehearsal_runs r ON r.id=b.id AND r.task_id=b.task_id
        JOIN pd_trials t ON t.id=r.id AND t.task_id=r.task_id
        WHERE w.task_id=? AND json_extract(w.raw,'$.run_id')=?
        ORDER BY w.rowid DESC LIMIT 8""", (run, task, run))
    result = []
    for observation_id, checksum, raw, measured, channel, history, trial in rows:
        try:
            evidence, stored = json.loads(raw), json.loads(history)
            if (digest(evidence) != checksum or evidence["task_id"] != task or evidence["observation_id"] != observation_id
                    or not re.fullmatch(r"[a-f0-9]{32}", str(observation_id)) or evidence["settings"] != witnessed["settings"]
                    or evidence["plan_digest"] != stored["plan_digest"] or not stored.get("sampler_batches_sha256")
                    or evidence["environment_sha256"] != run_environment(stored["workload_scope"], json.loads(trial), run)):
                continue
            batches = verified_batches(channel, measured, stored)
            if batches["measured"] == {k: evidence[k] for k in ("samples", "elapsed_ms", "concurrency")}:
                result.append(observation_id)
        except (KeyError, TypeError, ValueError):
            continue
    return result
