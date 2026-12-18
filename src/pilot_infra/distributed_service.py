"""Reviewable two-node topology and evidence-based admission checks."""

import copy
import ipaddress
import json
import re
import time
import uuid
from pathlib import Path

from .asset_service import AssetService, validated_runtime_fingerprint
from .distributed_contracts import (
    DistributedAdoption,
    DistributedDraftCopy,
    DistributedInspection,
    DistributedPlan,
    DistributedProbe,
    DistributedReadiness,
)
from .distributed_preparation import (
    cli_preparation,
    current_observation,
    historical_image_probe,
    missing_help_flags,
    prepare_node,
    runtime_preparation,
)
from .distributed_recipes import (
    PD_SITE_CHECKS,
    pd_site_check,
    render_commands,
    render_environment,
    review_material,
)
from .distributed_recovery import node_restoration
from .fleet_transport import worker_current
from .fleet_worker import validate_image_python_path
from .node_authority import allowed_operations, current_node_check, require_operation
from .parallel_layout import ray_layout, verified_ray_layout
from .pd_baseline_history import baseline_target, matching_baselines
from .pd_capacity import (
    UNEQUAL_TP_BLOCKER,
    UNEQUAL_TP_CROSSING,
    frozen_fractions,
    full_kv_geometry,
    head_slice_eligible,
    pd_capacity_advice,
    pd_kv_shard_layout,
    role_capacity_inputs,
    sglang_attention_layout,
    shard_transfer_blocker,
)
from .pd_participants import (
    ATTENTION_DP_GATEWAY_REQUIRED,
    ATTENTION_DP_PENDING,
    CROSS_DP_SITE_SCOPE,
    attention_dp_gateway_profiles,
    attention_dp_material,
    cross_dp_review,
    reviewed_device_partitions,
    reviewed_node_partition,
)
from .pd_site_probe import ONLINE_PROTOCOL
from .rdma_topology import mapped_paths
from .resource_assessment import (
    check_capacity,
    check_gpu_occupancy,
    gpu_occupancy_known,
    model_requirements,
)
from .resource_registry import ResourceRegistry
from .stack_catalog import check_selected_devices
from .store import digest

FORMAL_EXECUTOR_UNAVAILABLE = "本站 PD 执行器尚未接入。正式启动和独立验收需要登记两端的控制与观察服务。"
_CONFIGURED_ADAPTER = object()


def current_review_material(raw, *, site=False):
    return review_material(raw, commands=render_commands(raw), environment=render_environment(raw), site=site)


def authority_for_node(server, node):
    policy = server["policy"]
    limits = node.limits.model_dump()
    return {
        "registered": True, "server_revision": server["revision"], "enabled": server["enabled"],
        "mode": policy["mode"], "missing_gpu_ids": sorted(set(node.gpu_ids) - set(policy["approvable_gpu_ids"])),
        "missing_operations": sorted({"network", "inference", "containers"} - allowed_operations(policy)),
        "missing_port_roles": sorted(name for name, port in node.ports.items() if port not in policy.get("network_ports", [])),
        "insufficient_limits": {
            "max_" + name: {"required": requested, "configured": policy["max_" + name]}
            for name, requested in limits.items() if requested > policy["max_" + name]
        },
    }


class DistributedService:
    def __init__(self, infra, clock=time.time, adapter=_CONFIGURED_ADAPTER):
        self.infra, self.root, self.store = infra, Path(infra.root), infra.store
        self.registry = ResourceRegistry(self.root)
        self.select_site_adapter = adapter is _CONFIGURED_ADAPTER
        self.assets = AssetService(self.root)
        self.clock = clock
        self.adapter_error = None
        if adapter is _CONFIGURED_ADAPTER:
            from .pd_site_adapter import load_pd_site_adapter

            try:
                adapter = load_pd_site_adapter(self.root)
            except (ValueError, OSError):
                # A broken site configuration must not hide drafts or archived receipts.
                self.adapter_error = "本站 PD 执行器配置无效，请核对本机站点登记。"
                adapter = None
        self.adapter = adapter
        with self.store.db() as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS pd_tasks(id TEXT PRIMARY KEY,request_id TEXT UNIQUE,data TEXT)"
            )
            db.execute("CREATE TABLE IF NOT EXISTS pd_trials(id TEXT PRIMARY KEY,task_id TEXT,summary TEXT)")
            db.execute("CREATE TABLE IF NOT EXISTS pd_rehearsal_runs(id TEXT PRIMARY KEY, task_id TEXT NOT NULL, receipt TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS pd_rehearsal_bindings(id TEXT PRIMARY KEY, data TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS pd_trial_inputs(id TEXT PRIMARY KEY,input_digest TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS pd_transfer_materials(id TEXT PRIMARY KEY,task_id TEXT NOT NULL,"
                       "sha256 TEXT NOT NULL,raw TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS pd_relay_profiles(id TEXT PRIMARY KEY,task_id TEXT NOT NULL,"
                       "sha256 TEXT NOT NULL,raw TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS pd_peer_paths(run_id TEXT NOT NULL,challenge TEXT NOT NULL,"
                       "task_id TEXT NOT NULL,review TEXT NOT NULL,final TEXT,PRIMARY KEY(run_id,challenge))")
            db.execute("CREATE TABLE IF NOT EXISTS pd_peer_probe_windows(run_id TEXT NOT NULL,probe_id TEXT NOT NULL,"
                       "point TEXT NOT NULL,task_id TEXT NOT NULL,raw TEXT NOT NULL,sha256 TEXT NOT NULL,"
                       "PRIMARY KEY(run_id,probe_id,point))")
            db.execute("CREATE TABLE IF NOT EXISTS pd_workloads(id TEXT PRIMARY KEY,task_id TEXT NOT NULL,"
                       "sha256 TEXT NOT NULL,raw TEXT NOT NULL,summary TEXT NOT NULL)")
            db.execute("CREATE INDEX IF NOT EXISTS pd_workloads_task ON pd_workloads(task_id)")
            db.execute("CREATE INDEX IF NOT EXISTS pd_workloads_run ON pd_workloads(task_id,json_extract(raw,'$.run_id')) "
                       "WHERE json_valid(raw)")
            db.execute("CREATE TABLE IF NOT EXISTS pd_workload_requests(request_id TEXT PRIMARY KEY,observation_id TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS pd_runner_batches(id TEXT PRIMARY KEY,task_id TEXT NOT NULL,"
                       "measured_digest TEXT NOT NULL,warm_ok INTEGER NOT NULL,raw TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS pd_weight_contents(sha256 TEXT PRIMARY KEY,raw TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS pd_weight_brackets(id TEXT PRIMARY KEY,task_id TEXT NOT NULL,"
                       "content_sha256 TEXT NOT NULL,sha256 TEXT NOT NULL,raw TEXT NOT NULL)")

    def ray_service(self, task):
        if task["plan"].get("ray_site") and self.select_site_adapter:
            from .ray_site import RaySiteAdapter

            service = copy.copy(self)
            service.select_site_adapter = False
            service.adapter = RaySiteAdapter(self.root, assets=self.assets, registry=self.registry)
            return service
        return None

    @property
    def execution_blocker(self):
        required = ("preflight", "launch", "verify", "fence_and_stop")
        if callable(getattr(self.adapter, "inspect_node", None)):
            required += ("capture_baselines", "wait_ready", "fence", "settle")
        if any(not callable(getattr(self.adapter, method, None)) for method in required):
            return self.adapter_error or FORMAL_EXECUTOR_UNAVAILABLE
        return None

    def _planning_blockers(self):
        blockers = ["静态预检只供审阅。启动需要当前资源授权和匹配的节点执行器。",
                    "启动前核验本次运行的端口隔离，运行后按请求检查两端证据。"]
        if reason := self.execution_blocker:
            blockers.insert(0, reason)
        return blockers

    def readiness(self, args, *, owner=False, session_id=None):
        """Summarize registered facts without contacting or mutating nodes.

        This is intentionally weaker than a plan-specific preflight: it does
        not establish asset compatibility, network isolation or permission to
        stop an existing service. Stale occupancy is never reported as free.
        """
        request = DistributedReadiness.model_validate(args)
        if request.calibration_pid_limit is not None and owner is not True:
            raise ValueError("一次性 PID 配额对照需要 Owner 明确选择")
        servers = ([self.registry.get(server_id) for server_id in request.server_ids]
                   if request.server_ids else self.registry.catalog())
        if request.model_asset is not None:
            from .pd_recommend import recommend

            return recommend(self, request, servers, owner=owner, session_id=session_id)
        readiness = {item["server_id"]: item for item in self.assets.node_readiness()}
        assets = self.assets.rows("fleet_assets")
        executors = {item["server_id"]: item for item in self.assets.executors()}
        nodes = []
        for server in servers:
            node_id = server["id"]
            node_assets = [a for a in assets if a.get("server_id") == node_id and a.get("status") == "ready"]
            registered = readiness.get(node_id, {})
            executor = executors.get(node_id) or {}
            observation = self.infra.resources.latest(node_id, required=False)
            observation_status = "missing"
            free = None
            if observation:
                try:
                    self.infra.resources.fresh(server, observation)
                except (KeyError, TypeError, ValueError):
                    observation_status = "stale"
                else:
                    observation_status = "current"
                    if registered.get("executor_registered") and (
                        not executor.get("machine_identity")
                        or (observation.get("identity") or {}).get("machine_fingerprint") != executor["machine_identity"]
                    ):
                        observation_status = "identity_mismatch"
                    elif gpu_occupancy_known(observation):
                        busy = {p["gpu_uuid"] for p in observation["gpu_processes"]}
                        free = sorted(g["index"] for g in observation["gpus"] if g["uuid"] not in busy)
            policy = server["policy"]
            node_check_current = bool(
                registered.get("executor_registered") and registered.get("node_check_current")
                and current_node_check(server, executor, self.clock())
            )
            blockers = list(registered.get("reasons", []))
            if not node_check_current and "节点目录核验缺失、过期或与执行器身份不匹配" not in blockers:
                blockers.append("节点目录核验缺失、过期或与执行器身份不匹配")
            image_checks = []
            for asset in (a for a in node_assets if a.get("kind") == "image"):
                environment = (asset.get("prepared") or {}).get("environment") or {}
                modules, checks = environment.get("modules") or {}, environment.get("cli_checks") or {}
                detail = (environment.get("cli_diagnostics") or {}).get("sglang_router_help") or {}
                missing = detail.get("missing_modules")
                missing = ([value for value in missing if isinstance(value, str)
                            and re.fullmatch(r"[A-Za-z0-9_.]{1,80}", value)][:3]
                           if isinstance(missing, list) else None)
                image_checks.append({
                    "asset_id": asset["asset_id"],
                    "mooncake_module": modules.get("mooncake") if type(modules.get("mooncake")) is bool else None,
                    "router_help": checks.get("sglang_router_help") if type(checks.get("sglang_router_help")) is bool else None,
                    "router_engine": checks.get("sglang_router_engine") if type(checks.get("sglang_router_engine")) is bool else None,
                    "server_help": checks.get("sglang_server_help") if type(checks.get("sglang_server_help")) is bool else None,
                    "mapping_source": checks.get("sglang_rdma_map_source") if type(checks.get("sglang_rdma_map_source")) is bool else None,
                    "mapping_import": checks.get("sglang_rdma_map_import") if type(checks.get("sglang_rdma_map_import")) is bool else None,
                    "probe_profile": environment.get("probe_profile") if environment.get("probe_profile") in {"standard", "sglang_pd"} else None,
                    "router_missing_modules": missing,
                })
            model_checks = []
            for asset in (a for a in node_assets if a.get("kind") == "model"):
                manifest = (asset.get("prepared") or {}).get("manifest") or {}
                config = manifest.get("config")
                result = model_requirements({"server_id": node_id, "path": "", "manifest": manifest}, 1024, 1)
                model_checks.append({
                    "asset_id": asset["asset_id"],
                    "model_type": config.get("model_type") if isinstance(config, dict) else None,
                    "capacity_estimate_known": result["known"],
                    "capacity_reason": result["reason"],
                    **({"attention_geometry": result["attention_geometry"]} if "attention_geometry" in result else {}),
                    "sample_context_length": 1024,
                    "sample_concurrency": 1,
                })
            nodes.append({
                "server_id": node_id, "label": server["label"], "enabled": server["enabled"],
                "permission_mode": policy["mode"], "approvable_gpu_ids": policy["approvable_gpu_ids"],
                "executor_registered": registered.get("executor_registered", False),
                "node_check_current": node_check_current,
                "registered_blockers": blockers,
                "ready_model_count": sum(a.get("kind") == "model" for a in node_assets),
                "ready_model_checks": model_checks[:50],
                "ready_image_count": sum(a.get("kind") == "image" for a in node_assets),
                "ready_image_checks": image_checks[:50],
                "observation_status": observation_status,
                "accelerator_platform": observation.get("accelerator_platform") if observation else None,
                "observed_free_gpu_ids": free,
            })
        return {
            "nodes": nodes,
            "ready_for_execution": False,
            "execution_blockers": [*self._planning_blockers(), "PD 试跑需要核验本次模型的额外状态清单和各设备的传输回执。"],
            "limitations": ["仅汇总登记与最近观测，不检查指定拓扑、模型/镜像兼容性或真实连通性。",
                            "未知或过期的设备占用不代表空闲；不得据此停止现有服务或启动任务。"],
        }

    def preflight(self, args):
        plan = DistributedPlan.model_validate(args)
        projected = self.infra.assets.read()
        nodes, issues = [], []
        shards = pd_kv_shard_layout(plan, projected["models"], projected["images"])
        if shards:
            if shards.get("connector", {}).get("status") == "incompatible":
                issues.append(UNEQUAL_TP_CROSSING)
            if not head_slice_eligible(plan.model_dump(), shards):
                issues.append(shard_transfer_blocker(shards))
        pd_commands = (render_commands(plan.model_dump()) if plan.mode == "sglang_pd"
                       and (plan.pd_parallel is None or plan.pd_runtime or plan.pd_dp_protocol) else None)
        if pd_commands and head_slice_eligible(plan.model_dump(), shards):
            pd_commands = review_material(plan.model_dump(), commands=pd_commands, site=True)["commands"]
        if plan.pd_parallel is not None and not (plan.pd_runtime or plan.pd_dp_protocol):
            issues.append("PD并行配置仅记录部分需求；运行配方与逐请求参与设备验收尚未实现")
        for node in plan.nodes:
            report = {"server_id": node.server_id, "role": node.role, "issues": []}
            problems = report["issues"]
            try:
                server = self.registry.get(node.server_id)
                report["authority"] = authority_for_node(server, node)
                executor = self.assets.executor(node.server_id)
                from .fleet_contracts import require_shared_backend

                require_shared_backend(executor)
                if not re.fullmatch(r"[a-f0-9]{64}", executor.get("node_identity", "")):
                    problems.append("节点硬件身份未知，不能绑定跨机任务")
                if not worker_current(executor):
                    problems.append("持久执行器版本已变化，需空闲时重新准备")
                probe = executor.get("probe")
                epoch = probe.get("executor_epoch") if isinstance(probe, dict) else None
                if not isinstance(epoch, str) or not re.fullmatch(r"[a-f0-9]{32}", epoch):
                    problems.append("节点执行器缺少有效运行代次，需空闲时重新准备")
                for operation in ("network", "inference", "containers"):
                    try:
                        require_operation(server, operation)
                    except ValueError as exc:
                        problems.append(str(exc))
                if not set(node.ports.values()).issubset(server["policy"].get("network_ports", [])):
                    problems.append("所需端口未全部包含在节点授权范围")
                limits = node.limits.model_dump()
                sizing = role_capacity_inputs(plan, node)
                attention_tp = sizing["attention_tp_size"]
                mini_plan = {
                    "gpu_ids": node.gpu_ids,
                    "engine_source_profile": None,
                    "serving": {"context_length": plan.context_length, "mem_fraction_static": sizing["mem_fraction_static"]},
                    "workload": {"concurrency": [sizing["max_running_requests"]]},
                }
                if plan.mode != "sglang_pd":
                    mini_plan["serving"]["parallel"] = plan.ray_parallel.model_dump() if plan.ray_parallel else {"tensor_parallel_size": attention_tp}
                if plan.pd_runtime or plan.pd_dp_protocol or plan.mode != "sglang_pd":
                    report["capacity_inputs"] = sizing
                try:
                    self.infra.resources.within_policy(server, mini_plan, limits, distributed_role=True)
                except ValueError as exc:
                    problems.append(str(exc))
                check = server.get("last_node_check") or {}
                if not current_node_check(server, executor, self.clock()):
                    problems.append("节点身份或目录检查过期，请重新核验")
                if node.address not in {item.get("address") for item in check.get("network_interfaces", [])}:
                    problems.append("指定地址不在节点已核验接口中")
                # Older policies implicitly allow the RFC 1918 ranges. Other
                # routed addresses require an explicit per-node owner policy.
                # This is only admission, not proof of network isolation.
                permitted = ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
                try:
                    permitted += tuple(server["policy"].get("distributed_networks", []))
                    ip = ipaddress.ip_address(node.address)
                    if not any(ip in ipaddress.ip_network(cidr) for cidr in permitted):
                        problems.append("节点地址不在所有者允许的跨机网段中")
                except (TypeError, ValueError):
                    problems.append("节点跨机网段配置无效")
                if plan.mode == "sglang_pd" and plan.pd_transport == "rdma":
                    names = {item.get("interface") for item in check.get("network_interfaces", [])
                             if item.get("address") == node.address}
                    devices = node.rdma_devices or [node.rdma_device]
                    active = [item for item in check.get("rdma_hcas", []) if item.get("state") == "4: ACTIVE"]
                    selected_ports = [item for item in active if item.get("device") in devices]
                    exact_port = any(names.intersection(item.get("port_interfaces") or []) for item in selected_ports)
                    report["rdma_address_port_match"] = exact_port if exact_port or all(
                        isinstance(item.get("port_interfaces"), list) for item in selected_ports) else None
                    if (check.get("rdma_inventory_known") is not True
                            or not set(devices).issubset({item.get("device") for item in active})
                            or (len(devices) == 1 and (report["rdma_address_port_match"] is False or
                                not any(names.intersection(item.get("interfaces") or []) for item in selected_ports)))):
                        problems.append("RDMA设备不可用或与所选网络接口不匹配，请重新核验")
                    if len(devices) > 1:
                        problems.append("多RDMA设备与GPU的映射及两节点通信尚未独立核验")
                    if (plan.pd_runtime and plan.pd_runtime.environment
                            and plan.pd_runtime.environment.disaggregation_gpu_mapping):
                        report["rdma_gpu_paths"] = mapped_paths(
                            check.get("rdma_gpu_topology"), node.gpu_ids, devices,
                            {item.get("device") for item in active})
                if (plan.mode == "sglang_pd" and plan.pd_transport == "ssh_tcp"
                        and server["connection"]["transport"] not in {"ssh", "ssh_chain", "existing_tunnel"}):
                    problems.append("SSH/TCP方案要求两节点使用已登记的SSH接入")
                observation = self.infra.resources.latest(node.server_id)
                identity_matches = (observation.get("schema_version") == 1 and observation.get("scope") == "whole-machine"
                                    and executor.get("machine_identity") and executor.get("platform")
                                    and observation.get("identity", {}).get("machine_fingerprint") == executor["machine_identity"]
                                    and observation.get("accelerator_platform") == executor["platform"])
                if not identity_matches:
                    problems.append("整机观测的节点身份或设备平台不匹配")
                current = None
                try:
                    self.infra.resources.fresh(server, observation)
                    current = observation if identity_matches else None
                    # Distributed execution is exclusive even if the general node
                    # policy permits sharing; never start beside another workload.
                    check_gpu_occupancy(observation, node.gpu_ids)
                except ValueError as exc:
                    problems.append(str(exc))
                model = next((m for m in projected["models"] if m["id"] == node.model_asset
                              and m.get("server_id") == node.server_id), None)
                image = next((i for i in projected["images"] if i["id"] == node.image_asset
                              and i.get("server_id") == node.server_id), None)
                if current and image:
                    try:
                        check_selected_devices(current, node.gpu_ids, image)
                    except ValueError as exc:
                        problems.append(str(exc))
                if plan.ray_site:
                    from .ray_site import site_issues

                    problems.extend(site_issues(plan, image, server, node, current))
                    if current:
                        report["ray_gpu_uuid"] = next((gpu.get("uuid") for gpu in current["gpus"] if gpu["index"] in node.gpu_ids), None)
                if plan.ray_parallel:
                    try:
                        report["parallel_layout"] = ray_layout(plan, model, image)
                    except ValueError as exc:
                        problems.append(str(exc))
                if plan.mode == "sglang_pd":
                    layout = sglang_attention_layout(plan, node, model, image)
                    if plan.pd_dp_protocol and (not layout or layout["attention_tp_size"] != 1 or layout["issues"]
                            or layout["architecture"] not in {"Qwen3ForCausalLM", "Qwen3MoeForCausalLM"}
                            or image.get("platform") != "musa" or not full_kv_geometry(model, plan.context_length)):
                        problems.append("跨 DP 双组协议需要 MUSA、SGLang 0.5.17 和经核验的原生 Qwen3 全注意力 KV 模型")
                    if layout:
                        attention_tp = sizing["attention_tp_size"] = layout["attention_tp_size"]
                        problems.extend(layout["issues"])
                    report["capacity_advice"] = pd_capacity_advice(plan, node, model, current, attention_layout=layout,
                        observation_action="verify_node" if not identity_matches else None)
                if not model:
                    problems.append("目标节点没有已核验的指定模型")
                if not image:
                    problems.append("目标节点没有已核验的指定镜像")
                if model:
                    if not re.fullmatch(r"[a-f0-9]{64}", model.get("manifest_digest", "")):
                        problems.append("模型清单摘要缺失或格式无效")
                    try:
                        check_capacity(observation, mini_plan, limits, model, executor["root"],
                                       image.get("engine") if image else None, attention_tp_size=attention_tp)
                    except ValueError as exc:
                        problems.append(str(exc))
                if image:
                    if plan.mode == "sglang_pd":
                        fixed = validate_image_python_path(image.get("stack_recipe", {}).get("python_path"))
                        if fixed != (image.get("environment") or {}).get("python_path"):
                            problems.append("SGLang 镜像内 Python 搜索路径与已核验的兼容栈不一致")
                        elif fixed:
                            report["image_python_path"] = fixed
                    required_engine = "vllm" if plan.mode == "vllm_ray" else "sglang"
                    required_capability = "pd" if plan.mode == "sglang_pd" else "tensor_parallel"
                    if image.get("engine") != required_engine or required_capability not in image.get("stack_recipe", {}).get("capabilities", []):
                        problems.append("引擎或兼容栈未声明所需能力")
                    if image.get("platform") != executor.get("platform"):
                        problems.append("镜像平台与节点设备不匹配")
                    if image.get("backend") != "docker" or not re.fullmatch(
                        r"sha256:[a-f0-9]{64}", image.get("digest", "")
                    ):
                        problems.append("节点镜像必须绑定已核验的固定Docker摘要")
                    if model:
                        config = model.get("manifest", {}).get("config", {})
                        recipe = image.get("stack_recipe", {})
                        if config.get("model_type") not in recipe.get("model_types", []):
                            problems.append("模型类型不在镜像兼容栈范围")
                        quantization = (config.get("quantization_config") or {}).get("quant_method", "none")
                        if quantization not in recipe.get("quantizations", ["none"]):
                            problems.append("模型量化方式不在镜像兼容栈范围")
                    if plan.mode != "sglang_pd" and not image.get("environment", {}).get("modules", {}).get("ray"):
                        problems.append("镜像尚未核验Ray模块，请重新核验资产")
                    if (plan.mode != "sglang_pd"
                            and image.get("environment", {}).get("cli_checks", {}).get("ray_start_help") is not True):
                        problems.append("镜像中Ray的非root启动命令检查未通过，请核验依赖和参数")
                    if plan.mode == "sglang_ray" and not image.get("environment", {}).get("modules", {}).get("sglang_ray"):
                        problems.append("镜像尚未核验SGLang的Ray执行器")
                    if plan.mode == "sglang_pd" and not image.get("environment", {}).get("modules", {}).get("mooncake"):
                        problems.append("镜像尚未核验Mooncake传输模块")
                    if plan.mode == "sglang_pd":
                        environment = image.get("environment") or {}
                        for row in runtime_preparation(environment, model):
                            if row["status"] != "passed":
                                findings = [name for key in ("missing_modules", "missing_libraries", "missing_distributions",
                                            "incompatible_imports") for name in row.get(key, [])]
                                label = "SGLang 服务运行时导入" if row["check"] == "sglang_runtime_import" else "所选模型类导入"
                                problems.append(label + "尚未核验通过" + ("：" + ", ".join(findings) if findings else ""))
                        cli = cli_preparation("server_cli", environment, (pd_commands or {}).get(node.role))
                        if cli["action"] == "fix_image_dependencies":
                            for key, description in (("missing_modules", "PD镜像缺少Python模块"),
                                                     ("missing_libraries", "PD镜像缺少动态库"),
                                                     ("missing_distributions", "PD镜像缺少包元数据"),
                                                     ("incompatible_imports", "PD镜像导入不兼容")):
                                if cli.get(key):
                                    problems.append(description + "：" + ", ".join(cli[key]))
                        elif cli["action"] == "verify_on_idle_gpu":
                            problems.append("SGLang服务入口在无GPU容器中进入MUSA设备初始化，需要获批空闲GPU复测")
                        elif cli["action"] == "align_image_flags":
                            problems.append("镜像SGLang服务缺少方案所需参数：" + ", ".join(cli["missing_flags"]))
                        elif cli["action"] == "verify_image_cli":
                            problems.append("镜像中SGLang服务启动命令未通过PD完整核验，请核验依赖和参数")
                    if plan.mode == "sglang_pd" and node.role == "prefill" and not image.get("environment", {}).get("modules", {}).get("sglang_router"):
                        problems.append("镜像尚未核验SGLang PD路由器，请重新核验资产")
                    if (plan.mode == "sglang_pd" and node.role == "prefill"
                            and any(image.get("environment", {}).get("cli_checks", {}).get(name) is not True
                                    for name in ("sglang_router_help", "sglang_router_engine"))):
                        problems.append("镜像中PD路由器的非root命令检查或引擎导入未通过，请核验依赖和参数")
                    elif plan.mode == "sglang_pd" and node.role == "prefill" and pd_commands is not None:
                        missing = missing_help_flags(image.get("environment") or {}, "sglang_router_help", pd_commands["router"])
                        if missing is None:
                            problems.append("镜像缺少PD路由器参数核验结果，请重新核验资产")
                        elif missing:
                            problems.append("镜像PD路由器缺少方案所需参数：" + ", ".join(missing))
                    if (plan.pd_runtime and plan.pd_runtime.environment
                            and plan.pd_runtime.environment.disaggregation_gpu_mapping
                            and image.get("environment", {}).get("cli_checks", {}).get("sglang_rdma_map_source") is not True):
                        problems.append("镜像尚未核验SGLang逐GPU RDMA映射源码行为，请重新核验资产")
                    if (plan.pd_runtime and plan.pd_runtime.environment
                            and plan.pd_runtime.environment.disaggregation_gpu_mapping
                            and (image.get("environment", {}).get("probe_profile") != "sglang_pd"
                                 or image.get("environment", {}).get("cli_checks", {}).get("sglang_rdma_map_import") is not True)):
                        problems.append("镜像尚未完成SGLang逐GPU RDMA映射的完整导入核验，请使用PD镜像核验方案")
                report.update({
                    "server_revision": server["revision"],
                    "policy_revision": server["policy_revision"],
                    "node_identity": executor.get("node_identity"),
                    "observation_id": observation["id"],
                    "observation_digest": observation["digest"],
                    "model_digest": model.get("manifest_digest") if model else None,
                    "model_path": model.get("path") if model else None,
                    "model_revision": model.get("fleet_asset_revision") if model else None,
                    "image_digest": image.get("digest") if image else None,
                    "image_runtime_fingerprint": validated_runtime_fingerprint(
                        image.get("runtime_fingerprint"), image.get("digest")
                    ) if image else None,
                    "image_revision": image.get("fleet_asset_revision") if image else None,
                    "stack_digest": digest(image.get("stack_recipe", {})) if image else None,
                    "environment_digest": digest(image.get("environment", {})) if image else None,
                    "executor_digest": digest(executor),
                    "executor_epoch": epoch,
                    "platform": image.get("platform") if image else None,
                })
                if plan.mode == "sglang_pd" and image and (image.get("environment") or {}).get("runtime_packages_sha256"):
                    from .pd_site_packages import reviewed_material

                    report["runtime_packages"] = reviewed_material(image, self.assets.asset(node.image_asset), node)
                if plan.mode == "sglang_pd" and node.role == "prefill":
                    # Only an explicit Owner review may collect the site's inventory.
                    report["pd_state_manifest"] = None
            except (ValueError, KeyError, TypeError) as exc:
                problems.append(str(exc)[:300] or type(exc).__name__)
            report["issues"] = list(dict.fromkeys(problems))
            issues.extend(f"{node.server_id}: {problem}" for problem in report["issues"])
            nodes.append(report)
        for key, label in (("node_identity", "硬件身份"), ("model_digest", "模型/分词器"),
                           ("environment_digest", "运行环境"),
                           ("platform", "设备平台")):
            values = [node.get(key) for node in nodes]
            if all(values):
                if (key == "node_identity" and len(set(values)) != 2) or (key != "node_identity" and len(set(values)) != 1):
                    issues.append(f"两节点{label}不符合固定拓扑要求")
        image_ids = [node.get("image_digest") for node in nodes]
        if plan.ray_site:
            uuids = [node.get("ray_gpu_uuid") for node in nodes]
            if all(isinstance(uuid, str) for uuid in uuids) and len({uuid.lower() for uuid in uuids}) != len(uuids):
                issues.append("两端 Ray 角色须分别绑定不同的物理 CUDA 卡")
        if all(image_ids) and len(set(image_ids)) != 1:
            fingerprints = [node.get("image_runtime_fingerprint") for node in nodes]
            valid = all(value is not None for value in fingerprints)
            if not valid or len({value["runtime_sha256"] for value in fingerprints}) != 1:
                issues.append("两节点镜像不符合固定拓扑要求")
        limitations = ["只检查已登记的观测、权限与资产；不证明实际KV传输或Ray集群可用。",
                       "当前仅校验已列出的固定端口；动态KV/通信端口及隔离仍需执行器核验。"]
        if plan.mode == "sglang_pd" and plan.pd_transport == "ssh_tcp":
            limitations.append("此草稿使用 SSH/TCP。试跑前需核验本次运行的专用通道与端点身份。RDMA 配方需要独立验收。")
        if plan.mode != "sglang_pd" and any(node.get("platform") == "musa" for node in nodes):
            limitations.append("Ray 模型推理需要核对设备映射、实际调度与请求执行。")
        if plan.mode == "sglang_pd":
            backend_check = pd_site_check(plan.pd_transport, (node.get("platform") for node in nodes))
            blockers = [PD_SITE_CHECKS[backend_check], *self._planning_blockers(),
                        "PD 试跑需要核验本次模型的额外状态清单和各设备的传输回执。"]
        elif plan.ray_site:
            blockers = ["启动前由登记节点核对独占加密网络和物理 CUDA 卡。"]
        else:
            blockers = ["Ray 模型推理需要选用已登记的 CUDA Ray 站点。"]
        if plan.pd_parallel is not None:
            blockers.append(ATTENTION_DP_GATEWAY_REQUIRED if plan.pd_dp_protocol == "attention_dp2_gateway_v1" else ATTENTION_DP_PENDING if plan.pd_dp_protocol else "执行并行配方需要核验本次环境、角色分组及每个请求实际参与的设备。")
        raw = plan.model_dump()
        return {"plan": raw, "nodes": nodes, "issues": issues, **cross_dp_review(raw),
                **({"kv_shard_layout": shards} if shards else {}),
                "ready_for_review": not issues, "ready_for_execution": False,
                "execution_blockers": blockers,
                "limitations": limitations}

    def adopt(self, args):
        adoption = DistributedAdoption.model_validate(args)
        query = adoption.query.model_dump(exclude_none=True)
        with self.store.db() as db:
            existing = db.execute("SELECT 1 FROM pd_tasks WHERE request_id=?", (adoption.plan.request_id,)).fetchone()
        proposal = None if existing else self.readiness(query, owner=True).get("asset_proposal")
        return self.create(adoption.plan.model_dump(), adoption={"query": query, "sha256": adoption.expected_digest},
                           proposal=proposal)

    def _check_adoption(self, db, plan, adoption, proposal):
        from .pd_recommend import adoption_digest

        stale = "双机资源建议已变化，请重新比较后采纳。"
        if not proposal or proposal.get("adoption_sha256") != adoption["sha256"]:
            raise ValueError(stale)
        nodes = [{**role, "limits": proposal["limits_per_node"],
                  **{k: supplied[k] for k in ("address", "ports", "rdma_device", "rdma_devices")}}
                 for role, supplied in zip(proposal["roles"], plan["nodes"], strict=True)]
        expected = {k: plan[k] for k in ("request_id", "title", "served_model_name")}
        expected.update(mode="sglang_pd", pd_transport=proposal["proposed_transport"], nodes=nodes,
                        context_length=proposal["context_length"], max_concurrency=proposal["max_concurrency"],
                        pd_memory_fraction=proposal["mem_fraction_static"], duration_seconds=proposal["limits_per_node"]["duration_seconds"])
        if "max_new_tokens" in proposal:
            expected["max_new_tokens"] = proposal["max_new_tokens"]
        if "pd_aux_protocol" in proposal:
            expected["pd_aux_protocol"] = proposal["pd_aux_protocol"]
        for option in ("pd_decode_radix_cache", "pd_online_serving"):
            if plan.get(option) is True:
                expected[option] = True
        if "pd_online_protocol" in plan:
            expected["pd_online_protocol"] = plan["pd_online_protocol"]
        if "pd_page_size" in plan:
            expected["pd_page_size"] = plan["pd_page_size"]
        if DistributedPlan.model_validate(expected).model_dump() != plan:
            raise ValueError("草稿布局、负载或限额与采纳的双机建议不符。")
        current = self.preflight(plan)
        if not current["ready_for_review"]:
            raise ValueError(current["issues"][0] if current["issues"] else stale)
        if adoption_digest(proposal, adoption["query"], current["nodes"]) != adoption["sha256"]:
            raise ValueError(stale)
        if any(db.execute("SELECT 1 FROM locks WHERE resource=?", (key,)).fetchone() for key in self.resources({"plan": plan})):
            raise ValueError("设备或端口已由其他Pilot任务预留")

    def create(self, args, session_id=None, *, adoption=None, proposal=None):
        topology = DistributedPlan.model_validate(args)
        plan = topology.model_dump()
        shards = None
        if topology.unequal_pd_widths:
            projected = self.infra.assets.read()
            shards = pd_kv_shard_layout(topology, projected["models"], projected["images"])
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT data FROM pd_tasks WHERE request_id=?", (plan["request_id"],)).fetchone()
            if row:
                task = json.loads(row[0])
                if "pd_online_protocol" in task["plan"] and plan.get("pd_online_serving"):
                    plan.setdefault("pd_online_protocol", ONLINE_PROTOCOL)
                # Older drafts predate the defaulted PD transport field. Keep
                # their original digest while comparing normalized semantics.
                if (task["plan_digest"] != digest(task["plan"])
                        or DistributedPlan.model_validate(task["plan"]).model_dump() != plan):
                    raise ValueError("任务请求ID已用于不同拓扑")
                if adoption and (task.get("adoption") != adoption or task.get("session_id")):
                    raise ValueError("任务请求ID已用于其他资源建议。")
                if session_id and task.get("session_id") != session_id:
                    raise ValueError("跨机草稿属于其他会话")
                return task
            if plan.get("pd_online_serving"):
                plan.setdefault("pd_online_protocol", ONLINE_PROTOCOL)
            self.store.require_available_assets(*(node[k] for node in plan["nodes"] for k in ("image_asset", "model_asset")))
            if adoption:
                self._check_adoption(db, plan, adoption, proposal)
            task = {"id": uuid.uuid4().hex, "plan": plan, "plan_digest": digest(plan),
                    "server_ids": [n["server_id"] for n in plan["nodes"]], "status": "draft",
                    "restored": True, "created_at": self.clock()}
            if topology.pd_dp_protocol:
                task["dp_review_material"] = attention_dp_material(plan)
            if shards:
                task.update(kv_shard_layout=shards, kv_shard_sha256=digest([task["plan_digest"], shards]))
            if adoption:
                task["adoption"] = adoption
            if session_id:
                task["session_id"] = session_id
            db.execute("INSERT INTO pd_tasks VALUES(?,?,?)",
                       (task["id"], plan["request_id"], json.dumps(task)))
        return task

    def get(self, task_id):
        with self.store.db() as db:
            row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (task_id,)).fetchone()
        if not row:
            raise ValueError("分布式任务不存在")
        return self._read_record(row[0])

    @staticmethod
    def _read_record(data):
        task = json.loads(data)
        collection = task.get("site_collection")
        if (task.get("execution_backend") == "pd_site_v1" and isinstance(collection, dict)
                and ("transfer_verification" in collection or {"decode", "prefill"} <= collection.keys())):
            from .pd_site_collection import transfer_verification

            collection["transfer_verification"] = transfer_verification(task, collection)
        return task

    def probe(self, args, *, session_id=None):
        from .distributed_probe import probe_plan

        request = DistributedProbe.model_validate(args)
        task = self.get(request.task_id)
        if session_id is not None and task.get("session_id") not in (None, session_id):
            raise ValueError("The distributed task belongs to another session")
        return probe_plan(self, task, check=request.check)

    def copy_for_agent(self, args, session_id):
        request = DistributedDraftCopy.model_validate(args)
        source = self.get(request.source_task_id)
        if source.get("status") != "draft" or source.get("plan_digest") != digest(source.get("plan")):
            raise ValueError("只能复制完整且尚未启动的跨机草稿")
        if source.get("session_id"):
            raise ValueError("只能从 Owner 保存的草稿创建会话方案")
        plan = {**source["plan"], "request_id": request.request_id}
        return self.create(plan, session_id=session_id)

    def list(self):
        with self.store.db() as db:
            return [self._read_record(r[0]) for r in db.execute("SELECT data FROM pd_tasks ORDER BY rowid DESC")]

    def _formal_run_summary(self, task):
        from .pd_site_collection import transfer_verification
        from .pd_site_probe import expected_word

        run_id = task.get("run_id")
        if not re.fullmatch(r"[a-f0-9]{32}", str(run_id)):
            return None
        evidence = task.get("evidence")
        if task.get("execution_backend") != "pd_site_v1":
            if (task.get("execution_backend") is None and task["plan"].get("mode") == "sglang_pd"
                    and task["plan"].get("pd_transport", "rdma") == "rdma" and isinstance(evidence, dict)
                    and evidence.get("run_id") == run_id and isinstance(evidence.get("kv_transfer"), dict)
                    and evidence.get("review_digest") == (task.get("review") or {}).get("digest")
                    and evidence["kv_transfer"].get("backend") == "mooncake"
                    and evidence["kv_transfer"].get("request_id") == task.get("acceptance_probe_id")):
                return {"run_id": run_id, "status": task["status"], "request_verified": False,
                        "transfer_verification": {"status": "unconfirmed", "reason": "rdma_request_evidence_missing"}}
            return None
        accepted = (self.verified_evidence(task, evidence)
                    and evidence["http"]["output"].strip() == expected_word(task["acceptance_probe_id"]))
        settlement = {}
        receipts = task.get("cleanup_receipts") or {}
        for node in task["plan"]["nodes"]:
            receipt = receipts.get(node["server_id"], {})
            settled = (isinstance(receipt, dict) and receipt.get("server_id") == node["server_id"]
                       and receipt.get("task_id") == task["id"] and receipt.get("run_id") == run_id
                       and receipt.get("review_digest") == (task.get("review") or {}).get("digest")
                       and receipt.get("fenced") is True and receipt.get("restored") is True)
            if settled:
                try:
                    node_restoration(task, node["server_id"], receipt, required=True)
                except ValueError:
                    settled = False
            settlement[node["role"]] = settled
        summary = {"run_id": run_id, "status": task["status"], "request_verified": accepted,
                   "restored_roles": settlement}
        collection = task.get("site_collection") or {}
        summary["transfer_verification"] = transfer_verification(task, collection)
        if (collection.get("run_id") == run_id and collection.get("request_id") == task.get("acceptance_probe_id")
                and collection.get("review_digest") == (task.get("review") or {}).get("digest")):
            summary["collected_roles"] = {role: (collection.get(role) or {}).get("status") == "collected"
                                          for role in ("prefill", "decode")}
            if "auxiliary_tcp" in collection:
                summary["auxiliary_tcp"] = collection["auxiliary_tcp"]
        if accepted:
            proof = summary["transfer_verification"]
            ranks = proof["verified_ranks"]
            summary.update(request_id=task["acceptance_probe_id"], evidence_sha256=digest(evidence),
                           prefill_ranks=proof.get("prefill_ranks", ranks), decode_ranks=ranks)
            if "generation_protocol" in evidence["http"]:
                summary["generation_protocol"] = evidence["http"]["generation_protocol"]
        return summary

    def inspect_for_agent(self, args, *, session_id=None):
        """Give the agent a bounded summary without node addresses or paths."""
        from .pd_site_adapter import PDSiteAdapter, last_site_review

        request = DistributedInspection.model_validate(args)
        task = self.get(request.task_id)
        if session_id is not None and task.get("session_id") not in (None, session_id):
            raise ValueError("The distributed task belongs to another session")
        if task.get("plan_digest") != digest(task.get("plan")):
            return {"task_id": request.task_id, "integrity": False, "ready_for_execution": False}
        if request.comparison:
            from .pd_workload import details

            result = details(self, {"task_id": request.task_id, **request.comparison.model_dump(exclude_none=True)})
            return {"task_id": request.task_id, "integrity": True, "ready_for_execution": False,
                    "report_sha256": result["sha256"],
                    "baseline_run_id": result["baseline"]["run_id"], "run_id": result["candidate"]["run_id"],
                    "requests_per_setting": [result[key]["requests"] for key in ("baseline", "candidate")],
                    **{key: result[key] for key in ("comparison", "limitations", "retest", "formal_acceptance") if key in result}}
        plan = DistributedPlan.model_validate(task["plan"])
        formal = self._formal_run_summary(task)
        options = {key: True for key in ("pd_decode_radix_cache", "pd_online_serving") if getattr(plan, key)}
        if plan.pd_page_size != 1:
            options["pd_page_size"] = plan.pd_page_size
        if plan.pd_dp_protocol:
            options["pd_dp_protocol"] = plan.pd_dp_protocol
        if plan.pd_aux_protocol:
            options["pd_aux_protocol"] = plan.pd_aux_protocol
        if plan.pd_online_protocol:
            options["pd_online_protocol"] = plan.pd_online_protocol
        if request.run_id:
            if plan.mode != "sglang_pd":
                raise ValueError("A historical PD inspection requires a PD plan")
            if formal and formal["run_id"] == request.run_id:
                return {"task_id": request.task_id, "selected_run_id": request.run_id, "integrity": True,
                        "mode": plan.mode, "pd_transport": plan.pd_transport, "formal_run": formal, "ready_for_execution": False, **options}
            return {"task_id": request.task_id, "selected_run_id": request.run_id, "integrity": True,
                    "title": plan.title, "mode": plan.mode, "served_model_name": plan.served_model_name,
                    "ready_for_execution": False, **options, **self._archived_observations(request, task, plan)}
        assets = {(a["server_id"], a["kind"], a["asset_id"]): a for a in self.assets.rows("fleet_assets")}
        models, images = self.assets.projected()
        shards = pd_kv_shard_layout(plan, models, images)
        if shards:
            saved = task.get("kv_shard_layout")
            valid_saved = task.get("kv_shard_sha256") == digest([task["plan_digest"], saved])
            matches = valid_saved and isinstance(saved, dict) and (saved == shards or
                not plan.pd_aux_protocol and "connector" not in saved and saved == {k: v for k, v in shards.items() if k != "connector"})
            shards = {**shards, "matches_saved_layout": matches, **({"saved_layout": saved} if valid_saved and not matches else {})}
        projected = {(a["server_id"], kind, a["id"]): a for kind, group in (("model", models), ("image", images)) for a in group}
        commands = (render_commands(task["plan"]) if plan.mode == "sglang_pd"
                    and (plan.pd_parallel is None or plan.pd_runtime or plan.pd_dp_protocol) else {})
        nodes = []
        baseline_targets = []
        for node in plan.nodes:
            model = assets.get((node.server_id, "model", node.model_asset))
            try:
                server = self.registry.get(node.server_id)
            except ValueError:
                server = None
                authority = {"registered": False}
            else:
                authority = authority_for_node(server, node)
            try:
                executor = self.assets.executor(node.server_id) if server else None
            except ValueError:
                executor = None
            observation, observation_action, executor_action = current_observation(server, executor, self.infra.resources, self.clock())
            projection = projected.get((node.server_id, "model", node.model_asset))
            if (not model or model.get("status") != "ready" or model.get("operation_id") or not projection
                    or not re.fullmatch(r"[a-f0-9]{64}", str(projection.get("manifest_digest")))):
                projection = None
            image_projection = projected.get((node.server_id, "image", node.image_asset))
            parallel = {}
            if plan.ray_parallel:
                try:
                    parallel["parallel_layout"] = ray_layout(plan, projection, image_projection)
                except ValueError as exc:
                    parallel["parallel_layout_issue"] = str(exc)
            layout = sglang_attention_layout(plan, node, projection, image_projection)
            advice = pd_capacity_advice(plan, node, projection, observation, attention_layout=layout, observation_action=observation_action)
            model_sha = projection.get("manifest_digest") if projection else None
            if advice and not projection and server and model and model.get("status") == "registered":
                historical = self.assets.historical_model_manifest(model, server)
                if historical:
                    operation_id, previous = historical
                    model_sha = previous["manifest"]["digest"]
                    advice = pd_capacity_advice(plan, node, previous, None, observation_action=observation_action or "verify_local_asset")
                    advice.update(basis="historical_model_estimate", operation_id=operation_id,
                                  model_manifest_digest=previous["manifest"]["digest"])
                    if "verify_local_asset" not in advice["next_checks"]:
                        advice["next_checks"].insert(0, "verify_local_asset")
            if plan.mode == "sglang_pd" and model_sha:
                baseline_targets.append(baseline_target(server, node.model_asset, model_sha,
                    assets.get((node.server_id, "image", node.image_asset)), node.gpu_ids))
            nodes.append({"server_id": node.server_id, "role": node.role, "gpu_ids": node.gpu_ids,
                          "authority": authority,
                          **parallel,
                          **({"capacity_advice": advice} if advice else {}),
                          "preparation": prepare_node(node, authority, server, executor_action, assets, projected,
                                                      commands, observation, observation_action),
                          "historical_image_probe": historical_image_probe(
                              self.assets, node, server, assets.get((node.server_id, "image", node.image_asset)), commands,
                              projected.get((node.server_id, "model", node.model_asset))),
                          "model_asset": node.model_asset, "image_asset": node.image_asset,
                          "registered_model_label": model.get("label") if model else None,
                          "registered_model_status": model.get("status") if model else None})
        with self.store.db() as db:
            baselines = matching_baselines(db, baseline_targets)
        archived = self._archived_observations(request, task, plan)
        site_review = last_site_review(task)
        cross_dp = {}
        if task.get("status") == "draft" and plan.pd_parallel and plan.pd_parallel.dp_size > 1:
            review = task.get("review")
            scope = review.get("scope") if isinstance(review, dict) else None
            inventories = []
            if isinstance(scope, dict) and scope.get("plan_digest") == task["plan_digest"] and review.get("digest") == digest(scope):
                if isinstance(scope.get("nodes"), list) and len(scope["nodes"]) == 2:
                    inventories = scope["nodes"]
            elif site_review:
                saved = task["last_site_review"].get("dp_inventories")
                verified = [r["server_id"] for r in site_review["site_checks"] if r["inventory"] == "verified"]
                if isinstance(saved, list) and len(saved) <= 2:
                    inventories = [r for r in saved if isinstance(r, dict) and r.get("server_id") in verified]
            cross_dp = cross_dp_review(task["plan"], task["plan_digest"], inventories)
        if plan.pd_dp_protocol and cross_dp and task.get("dp_review_material") != attention_dp_material(task["plan"]):
            cross_dp["cross_dp_review"]["builtin_site_scope"] = "跨 DP 双组草稿的冻结参数或上游源码摘要已变化，请重新建案"
        cross_dp_blocker = (cross_dp["cross_dp_review"]["builtin_site_scope"] if plan.pd_dp_protocol and cross_dp else
                            CROSS_DP_SITE_SCOPE if cross_dp and type(self.adapter) is PDSiteAdapter else None)
        if plan.pd_dp_protocol == "attention_dp2_gateway_v1" and task.get("review") and attention_dp_gateway_profiles(task):
            cross_dp_blocker = None
        ray_result = {}
        if plan.ray_site and self.verified_evidence(task, task.get("evidence")):
            records = task["evidence"]["ray"]["workers"]
            http = task["evidence"]["http"]
            ray_result["ray_model_run"] = {"run_id": task["run_id"], "request_id": task["acceptance_probe_id"],
                "prompt_tokens": http["prompt_tokens"], "completion_tokens": http["completion_tokens"],
                "restored": task.get("restored") is True, "workers": [{k: r[k] for k in
                    ("rank", "server_id", "gpu_id", "bundle_index", "scheduled_tokens")} for r in records]}
        return {
            "task_id": request.task_id,
            "title": plan.title,
            "integrity": True,
            "status": task["status"] if task.get("status") in {
                "draft", "starting", "running", "stopping", "stopped", "failed", "unknown"
            } else "unknown",
            "mode": plan.mode,
            "served_model_name": plan.served_model_name,
            "pd_transport": plan.pd_transport if plan.mode == "sglang_pd" else None,
            "nodes": nodes,
            **({"last_site_review": site_review} if site_review is not None else {}),
            **cross_dp,
            **({"kv_shard_layout": shards} if shards else {}),
            **ray_result,
            **archived,
            **({"formal_run": formal} if formal else {}),
            **({"prior_single_node_baselines": baselines} if baselines else {}),
            "pd_parallel": plan.pd_parallel.model_dump() if plan.pd_parallel else None,
            "pd_runtime": plan.pd_runtime.model_dump() if plan.pd_runtime else None,
            **options,
            **({"ray_parallel": plan.ray_parallel.model_dump()} if plan.ray_parallel else {}),
            **({"ray_capacity": role_capacity_inputs(plan, plan.nodes[0])} if plan.mode != "sglang_pd" else {}),
            "ready_for_execution": False,
            "formal_execution_blocker": ("需要审阅独占 Ray 网络和 CUDA 卡。" if plan.ray_site else
                                         "Ray 模型推理需要选用已登记的 CUDA Ray 站点。" if plan.mode != "sglang_pd"
                                          else shard_transfer_blocker(shards) if shards and not head_slice_eligible(task["plan"], shards)
                                          else self.execution_blocker or cross_dp_blocker),
            "limitations": ["准备检查使用已登记资产和整机观测；模型标签是当前登记名称。",
                            "试跑回执用于诊断；正式部署还需受管启动和独立请求验收。"],
        }

    def _archived_observations(self, request, task, plan):
        from .pd_rehearsal import archived_state_pool_log
        from .pd_trial import followup
        from .pd_workload import Observation, comparison_summary
        from .pd_workload_timing import timing_summary

        with self.store.db() as db:
            db.execute("BEGIN")
            if request.run_id:
                params = (request.task_id, request.run_id)
                rehearsal = db.execute("SELECT receipt FROM pd_rehearsal_runs WHERE task_id=? AND id=?", params).fetchone()
                receipts = [json.loads(rehearsal[0])] if rehearsal else []
                trial_rows = db.execute("SELECT summary FROM pd_trials WHERE task_id=? AND id=?", params)
                workload_query = ("SELECT summary,id,sha256,raw FROM pd_workloads WHERE task_id=? "
                                  "AND json_valid(raw) AND json_extract(raw,'$.run_id')=? ORDER BY "
                                  "(json_extract(summary,'$.source')='pilot_router_channel') DESC,rowid DESC LIMIT 3")
                if receipts:
                    history = receipts[0]
                    if (history.get("task_id"), history.get("run_id"), history.get("plan_digest")) != (*params, task["plan_digest"]):
                        raise ValueError("Archived rehearsal does not match this plan and run")
                    has_binding = db.execute("SELECT 1 FROM pd_rehearsal_bindings WHERE id=?", (request.run_id,)).fetchone()
                    if has_binding or "binding_digest" in history or "workspace_digest" in history:
                        from .pd_owned_run import _stored_run

                        _, bindings = _stored_run(db, *params)
                        if any(p.get("workspace", {}).get("owner_namespace") != digest(str(self.root)) for p in bindings.values()):
                            raise ValueError("Archived rehearsal belongs to another Owner workspace")
            else:
                params = (request.task_id,)
                receipts = [json.loads(row[0]) for row in db.execute(
                    "SELECT receipt FROM pd_rehearsal_runs WHERE task_id=? ORDER BY rowid DESC LIMIT 3", params)]
                trial_rows = db.execute("SELECT summary FROM pd_trials WHERE task_id=? ORDER BY rowid DESC LIMIT 3", params)
                workload_query = "SELECT summary,id,sha256,raw FROM pd_workloads WHERE task_id=? ORDER BY rowid DESC LIMIT 3"
            pool_logs = {r["run_id"]: log for r in receipts
                         if (log := archived_state_pool_log(db, task, plan, r, digest(str(self.root)))) is not None}
            trials = [followup(json.loads(row[0])) for row in trial_rows]
            if request.run_id and any((row.get("run_id"), row.get("plan_digest")) != (request.run_id, task["plan_digest"]) for row in trials):
                raise ValueError("Archived trial does not match this plan and run")
            workloads = []
            for raw, observation_id, checksum, receipt in db.execute(workload_query, params):
                item = json.loads(raw)
                if request.run_id or item.get("run_id") and item.get("comparison"):
                    sample = json.loads(receipt)
                    if (digest(sample) != checksum or sample.get("observation_id") != observation_id
                            or sample.get("task_id") != request.task_id):
                        raise ValueError("Stored workload receipt digest or identity mismatch")
                    if request.run_id and (sample.get("run_id") != request.run_id or item.get("run_id") != request.run_id
                                           or sample.get("plan_digest") != task["plan_digest"] or item.get("observation_id") != observation_id):
                        raise ValueError("Archived workload does not match this plan and run")
                    item = comparison_summary(db, Observation.model_validate(sample), item, refresh=True)
                if timing := timing_summary(db, request.task_id, observation_id, checksum):
                    item["transfer_timing"] = timing
                workloads.append(item)
        runs = []
        if request.run_id and not (receipts or trials or workloads):
            raise ValueError("No archived PD run found on this task")
        for receipt in receipts:
            stages = receipt.get("stages") or []
            last = stages[-1] if stages else {}
            fractions = frozen_fractions(receipt, request.task_id, task["plan_digest"])
            fixtures = next((s.get("cases", {}) for s in reversed(stages) if s.get("stage") == "native_transfer_fixtures_verified"), {})
            writes = {kind: {key: row[key] for key in ("bytes", "native_status_bytes", "write_protocol", "payload_sha256",
                                                       "destination_readback_verified") if key in row}
                      for kind, row in fixtures.items() if kind in ("cpu", "musa") and isinstance(row, dict)
                      and row.get("run_id") == receipt["run_id"] and row.get("memory") == kind}
            single = {}
            if receipt.get("execution_mode") == "single_node_baseline":
                probe = next((s for s in reversed(stages) if s.get("stage") in {"generation_failed", "generation_observed"}), {})
                single = {"execution_mode": "single_node_baseline", "server_id": receipt.get("server_id"),
                          "baseline_role": receipt.get("baseline_role"), "gpu_ids": receipt.get("gpu_ids", []),
                          "probe": {k: probe[k] for k in ("stage", "probe_id", "http_status", "output") if k in probe},
                          "metrics": last.get("metrics"), "warmup_verified": last.get("warmup_verified")}
                if receipt["run_id"] in pool_logs:
                    single["state_pool_log"] = pool_logs[receipt["run_id"]]
            diagnostic = {}
            if receipt.get("execution_mode") == "state_batch_diagnostic":
                from .pd_transport_benchmark import reviewed_benchmark

                diagnostic["execution_mode"] = "state_batch_diagnostic"
                try:
                    with self.store.db() as db:
                        report = reviewed_benchmark(db, task, receipt["run_id"], digest(str(self.root)))
                except (ValueError, TypeError, KeyError):
                    report = None
                if report:
                    diagnostic["transport_benchmark"] = report
            elif "peer_path_collection" in receipt:
                from .pd_owned_run import _stored_run
                from .pd_peer_report import path_observation

                with self.store.db() as db:
                    stored, proofs = _stored_run(db, request.task_id, receipt["run_id"])
                    if all(p.get("workspace", {}).get("owner_namespace") == digest(str(self.root)) for p in proofs.values()):
                        recipes = {n.role: proofs[n.server_id]["binding"]["recipe_sha256"] for n in plan.nodes}
                        diagnostic["peer_path"] = path_observation(db, stored, recipes)
            if receipt.get("execution_mode") == "disaggregated_pair" and receipt.get("container_cleanup_confirmed") is True:
                materials = receipt.get("model_role_recipes")
                diagnostic["paired_retest"] = {"max_duration_seconds": plan.duration_seconds,
                                               "materials_retained": isinstance(materials, dict) and set(materials) == {"prefill", "decode"}}
            runs.append({"run_id": receipt["run_id"], "stage": last.get("stage", "claimed"),
                         **single,
                         **diagnostic,
                         **({"transfer_fixtures": writes} if writes else {}),
                         **({"frozen_memory_fractions": fractions} if fractions else {}),
                         "elapsed_s": last.get("elapsed_s"), "failed_stage": last.get("failed_stage"),
                         **({"workspace_cleanup": receipt["workspace_cleanup"]} if receipt.get("workspace_cleanup") in
                            {"verified_absent", "remaining", "unconfirmed"} else {}),
                         "container_cleanup_confirmed": receipt.get("container_cleanup_confirmed") is True})
        return {"trial_observations": trials, "workload_observations": workloads, "rehearsal_runs": runs}

    def rehearsal_runs(self, task_id):
        with self.store.db() as db:
            return [json.loads(row[0]) for row in db.execute(
                "SELECT receipt FROM pd_rehearsal_runs WHERE task_id=? ORDER BY rowid DESC LIMIT 8", (task_id,))]

    @staticmethod
    def _scope(task, checked):
        from .pd_site_adapter import head_slice_scope, reviewed_rdma_models

        site = task["plan"]["mode"] == "sglang_pd" and any("pd_site_binding" in n for n in checked["nodes"])
        models = reviewed_rdma_models(task["plan"], checked["nodes"]) if site else {}
        return {"plan_digest": task["plan_digest"], "nodes": checked["nodes"],
                **({"dp_material_sha256": digest(attention_dp_material(task["plan"]))} if task["plan"].get("pd_dp_protocol") else {}),
                "commands_digest": digest(current_review_material(task["plan"], site=site)),
                **({"auxiliary_transport": "tcp"} if site else {}),
                **({"rdma_models": models} if models else {}),
                **(head_slice_scope(checked["kv_shard_layout"], aux_protocol=task["plan"].get("pd_aux_protocol"))
                   if site and all(n.get("pd_site_binding") for n in checked["nodes"])
                   and head_slice_eligible(task["plan"], checked.get("kv_shard_layout")) else {})}

    def _inspect_site(self, task, checked, *, report_checks=False):
        """Add independent observations only after local preflight, outside the DB transaction."""
        from .pd_site_adapter import SiteRegistrationMissing, site_check_row

        if task["plan"].get("ray_site") and checked["ready_for_review"]:
            observer = getattr(self.adapter, "observe_binding", None)
            if not callable(observer):
                raise ValueError("The selected site has no enrolled Ray observer")
            by_id = {n["server_id"]: n for n in task["plan"]["nodes"]}
            return {**checked, "nodes": [{**row, "ray_site_binding": observer(task["plan"], by_id[row["server_id"]], row)}
                                         for row in checked["nodes"]]}
        inspect = getattr(self.adapter, "inspect_node", None)
        if not checked["ready_for_review"] or task["plan"]["mode"] != "sglang_pd" or not callable(inspect):
            return checked
        reports = {row["server_id"]: row for row in checked["nodes"]}
        observed = {}
        checks = []
        for node in task["plan"]["nodes"]:
            row = reports[node["server_id"]]
            fields = {"pd_site_binding"}
            if node["role"] == "prefill":
                fields.add("pd_state_manifest")
            if task["plan"].get("pd_parallel") is not None:
                fields.add("pd_device_partition")
            try:
                facts = inspect(task["plan"], node, row)
                if isinstance(facts, dict) and "rdma_model" in facts and task["plan"].get("pd_transport") == "rdma":
                    fields.add("rdma_model")
                if (task["plan"].get("pd_dp_protocol") == "attention_dp2_gateway_v1" and isinstance(facts, dict)
                        and "dp_gateway_profile_sha256" in facts and re.fullmatch("[0-9a-f]{64}", str(facts["dp_gateway_profile_sha256"]))):
                    fields.add("dp_gateway_profile_sha256")
                if (not isinstance(facts, dict) or set(facts) != fields
                        or not isinstance(facts["pd_site_binding"], dict) or not facts["pd_site_binding"]):
                    raise ValueError("站点独立观测缺少审阅所需的身份或清单")
                if checked.get("cross_dp_review") and reviewed_node_partition(
                        task["plan_digest"], task["plan"]["pd_parallel"]["dp_size"], node, {**row, **facts}) is None:
                    raise ValueError("站点独立观测的模型状态或设备分组与当前草稿不匹配")
            except (KeyError, OSError, ValueError) as error:
                if not report_checks:
                    raise
                if isinstance(error, SiteRegistrationMissing):
                    checks.append(site_check_row(node, "unchecked", issue_code="registration_missing"))
                else:
                    checks.append(site_check_row(node, "unconfirmed", issue_code="inventory_unconfirmed"))
                continue
            observed[node["server_id"]] = facts
            checks.append(site_check_row(node, "verified"))
        if len(observed) != len(reports):
            nodes = [{**row, "pd_device_partition": observed[row["server_id"]]["pd_device_partition"]}
                     if checked.get("cross_dp_review") and row["server_id"] in observed else row for row in checked["nodes"]]
            return {**checked, "nodes": nodes, "site_checks": checks, "ready_for_execution": False,
                    "execution_blockers": list(dict.fromkeys(r["issue"] for r in checks if "issue" in r))}
        return {**checked, **({"site_checks": checks} if report_checks else {}),
                "nodes": [{**row, **observed[row["server_id"]]} for row in checked["nodes"]]}

    def review(self, task_id):
        from .pd_site_adapter import (
            PDSiteAdapter,
            SiteAdmissionPending,
            UnsupportedSiteObservation,
            site_check_row,
        )

        if service := self.ray_service(self.get(task_id)):
            return service.review(task_id)
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (task_id,)).fetchone()
            if not row:
                raise ValueError("分布式任务不存在")
            task = json.loads(row[0])
            if task["status"] != "draft":
                raise ValueError("只能审阅尚未启动的拓扑")
            # Invalidate the old grant before contacting a site. A failed or
            # interrupted refresh must not leave it available to another caller.
            task.pop("review", None)
            task.pop("last_site_review", None)
            task["review_revision"] = task.get("review_revision", 0) + 1
            db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(task), task_id))
        if task.get("plan_digest") != digest(task["plan"]):
            raise ValueError("任务拓扑与摘要不一致，不能审阅")
        checked = self.preflight(task["plan"])
        configured_pd = self.select_site_adapter and task["plan"]["mode"] == "sglang_pd"
        if not checked["ready_for_review"] or configured_pd and self.adapter is None:
            if configured_pd:
                from .pd_site_registration import checked_nodes

                try:
                    pins = checked_nodes(self.root)
                    missing = "registration_missing"
                except (OSError, ValueError):
                    pins = {}
                    missing = "registration_invalid"
                checks = [site_check_row(n, "unchecked", issue_code=None if n["server_id"] in pins else missing)
                          for n in task["plan"]["nodes"]]
                checked = {**checked, "site_checks": checks, "ready_for_execution": False,
                           "execution_blockers": list(dict.fromkeys([*(r["issue"] for r in checks if "issue" in r),
                                                                      *checked.get("execution_blockers", [])]))}
            return self._finish_review(task, checked)
        checked = self._inspect_site(task, checked, report_checks=True)
        if any(row["inventory"] != "verified" for row in checked.get("site_checks", [])):
            return self._finish_review(task, checked)
        scope = self._scope(task, checked)
        if checked.get("kv_shard_layout") and "kv_shard_layout" not in scope:
            return self._finish_review(task, {**checked, "ready_for_execution": False, "execution_blockers": [UNEQUAL_TP_BLOCKER]})
        review_digest = digest(scope)
        review = {"digest": review_digest, "scope": scope, "created_at": self.clock()}
        enrollment = None
        supported = True
        if task["plan"].get("ray_site") and checked["ready_for_review"]:
            self.adapter.preflight({**task, "review": review}, checked)
            checked = {**checked, "ready_for_execution": True, "execution_blockers": []}
        if task["plan"].get("pd_dp_protocol"):
            if task.get("dp_review_material") != attention_dp_material(task["plan"]):
                raise ValueError("跨 DP 双组草稿的冻结参数或上游源码摘要已变化，请重新建案")
            candidate = {**task, "review": review}
            pending = ATTENTION_DP_GATEWAY_REQUIRED if task["plan"]["pd_dp_protocol"] == "attention_dp2_gateway_v1" else ATTENTION_DP_PENDING
            requirements = self.reviewed_pd_state_requirements(candidate)
            if requirements is not None and any(requirements.values()):
                pending = "跨 DP 双组协议需要逐卡核验为纯 K/V 的 Prefill 状态清单"
            if not isinstance(self.adapter, PDSiteAdapter) or not attention_dp_gateway_profiles(candidate):
                if isinstance(self.adapter, PDSiteAdapter) and attention_dp_gateway_profiles(candidate, allow_missing=True):
                    enrollment = self.adapter.site_enrollment(candidate, gateway_enrollment=True)
                return self._finish_review(task, {**checked, "ready_for_execution": False, "execution_blockers": [pending]}, enrollment=enrollment)
        if any("pd_site_binding" in row for row in scope["nodes"]):
            candidate = {**task, "review": review}
            if (self.reviewed_pd_state_requirements(candidate) is None
                    or task["plan"].get("pd_parallel") is not None and reviewed_device_partitions(candidate) is None):
                raise ValueError("站点独立观测的模型状态或设备分组与当前草稿不匹配")
            if self.execution_blocker:
                raise ValueError(self.execution_blocker)
            try:
                site_checks = self.adapter.preflight(candidate, checked)
            except UnsupportedSiteObservation as error:
                supported = False
                checked = {**checked, "ready_for_execution": False, "execution_blockers": [str(error)]}
                planned = {(n["role"], n["server_id"]) for n in task["plan"]["nodes"]}
                inspected = {(n["role"], n["server_id"]) for n in scope["nodes"]
                             if n.get("pd_site_binding") and n.get("platform") == "musa" and not n.get("issues")}
                prepare = getattr(self.adapter, "site_enrollment", None)
                if (task["plan"].get("pd_transport") == "rdma" and len(scope["nodes"]) == len(planned) == 2
                        and {role for role, _ in planned} == {"prefill", "decode"} and planned == inspected and callable(prepare)):
                    profiles = prepare(candidate)
                    if (profiles["review_digest"] != review_digest or len(profiles["nodes"]) != 2
                            or {(n["role"], n["server_id"]) for n in profiles["nodes"]} != planned
                            or any(n["review_digest"] != review_digest or n["plan_digest"] != task["plan_digest"]
                                   or n["task_id"] != task_id for n in profiles["nodes"])):
                        raise ValueError("站点独立观测缺少审阅所需的身份或清单") from None
                    purpose = "rdma_runtime_qualification"
                    enrollment = {**profiles, "purpose": purpose, "requires_site_approval": True,
                                  "model_launch_authorized": False, "nodes": [{**n, "purpose": purpose} for n in profiles["nodes"]]}
            except SiteAdmissionPending as pending:
                # The control profile pins this very digest. Let the Owner take the
                # material to each site without installing a startable review.
                if any(row.get("issue_code") in {"online_protocol", "gateway_visibility"} for row in pending.checks):
                    supported = False
                else:
                    enrollment = {**self.adapter.site_enrollment(candidate), "unconfirmed_server_id": pending.server_id}
                    if pending.reason:
                        enrollment["issue_code"] = pending.reason
                checked = {**checked, "site_checks": pending.checks, "ready_for_execution": False,
                           "execution_blockers": list(dict.fromkeys(r["issue"] for r in pending.checks if "issue" in r))}
            else:
                checked = {**checked, **({"site_checks": site_checks} if site_checks is not None else {}),
                           "ready_for_execution": True, "execution_blockers": []}
        return self._finish_review(task, checked, review=review if supported and enrollment is None else None, enrollment=enrollment)

    def _finish_review(self, task, checked, *, review=None, enrollment=None):
        from .pd_site_adapter import last_site_review

        checked = {**checked, **cross_dp_review(task["plan"], task["plan_digest"], checked.get("nodes", ()))}
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            current = json.loads(db.execute("SELECT data FROM pd_tasks WHERE id=?", (task["id"],)).fetchone()[0])
            if (current["status"] != "draft" or current.get("review_revision") != task["review_revision"]
                    or current["plan_digest"] != task["plan_digest"]
                    or digest(current["plan"]) != current["plan_digest"]):
                raise ValueError("任务状态已变化，请重新审阅")
            if "site_checks" in checked:
                current["last_site_review"] = {"task_id": current["id"], "plan_digest": current["plan_digest"],
                    "review_revision": current["review_revision"], "checked_at": self.clock(), "site_checks": checked["site_checks"]}
                if review is None and checked.get("cross_dp_review"):
                    fields = ("server_id", "node_identity", "model_digest", "image_digest", "executor_epoch", "pd_device_partition")
                    current["last_site_review"]["dp_inventories"] = [
                        {key: row[key] for key in fields} for row in checked["nodes"] if row.get("pd_device_partition")]
                if last_site_review(current) is None:
                    raise ValueError("站点独立观测缺少审阅所需的身份或清单")
            if review is not None:
                rows = review["scope"]["nodes"]
                if checked.get("ready_for_execution") and any("pd_site_binding" in row for row in rows):
                    if confirm_pins := getattr(self.adapter, "confirm_pins", None):
                        confirm_pins(rows)
                current["review"] = review
            db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(current), current["id"]))
        return {"task": current, "preflight": checked, "review_digest": review["digest"] if review else None,
                **({"site_enrollment": enrollment} if enrollment is not None else {})}

    @staticmethod
    def resources(task):
        return sorted({
            *(f"{node['server_id']}:gpu:{gpu}" for node in task["plan"]["nodes"] for gpu in node["gpu_ids"]),
            *(f"{node['server_id']}:port:{port}" for node in task["plan"]["nodes"] for port in node["ports"].values()),
            *(["ray-network:" + task["plan"]["ray_site"]["network_id"]] if task["plan"].get("ray_site") else []),
        })

    @staticmethod
    def launch_order(task):
        nodes = {node["role"]: node for node in task["plan"]["nodes"]}
        roles = ("prefill", "decode") if task["plan"]["mode"] == "sglang_pd" else ("head", "worker")
        return [nodes[role] for role in roles]

    @staticmethod
    def reviewed_pd_state_requirements(task):
        """Read the reviewed per-rank inventory; never infer an empty one.

        Site transport authenticates the inspector before these fields enter the review.
        """
        try:
            nodes = task["plan"]["nodes"]
            prefill = next(node for node in nodes if node["role"] == "prefill")
            reviewed = next(node for node in task["review"]["scope"]["nodes"]
                            if node["server_id"] == prefill["server_id"])
            manifest = reviewed["pd_state_manifest"]
            model, image, identity = (reviewed.get("model_digest"), reviewed.get("image_digest"),
                                      reviewed.get("node_identity"))
            if (not isinstance(manifest, dict) or type(manifest.get("schema_version")) is not int
                    or manifest["schema_version"] != 1 or manifest.get("inspection_complete") is not True
                    or not isinstance(model, str) or not re.fullmatch(r"[a-f0-9]{64}", model)
                    or not isinstance(image, str) or not re.fullmatch(r"sha256:[a-f0-9]{64}", image)
                    or not isinstance(identity, str) or not re.fullmatch(r"[a-f0-9]{64}", identity)
                    or manifest.get("model_digest") != model or manifest.get("image_digest") != image
                    or manifest.get("node_identity") != identity):
                return None
            rows = manifest.get("ranks")
            gpus = prefill["gpu_ids"]
            if not isinstance(rows, list) or len(rows) != len(gpus):
                return None
            result = {}
            for row in rows:
                if not isinstance(row, dict):
                    return None
                rank, gpu, required = row.get("rank"), row.get("gpu_id"), row.get("required_types")
                if (type(rank) is not int or not 0 <= rank < len(gpus) or rank in result
                        or type(gpu) is not int or gpu != gpus[rank]
                        or not isinstance(required, list) or len(required) > 16
                        or any(not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", name)
                               for name in required)
                        or len(set(required)) != len(required)):
                    return None
                result[rank] = set(required)
            return result if set(result) == set(range(len(gpus))) else None
        except (KeyError, TypeError, StopIteration):
            return None

    @staticmethod
    def verified_additional_state(value, reviewed_required):
        """Check a collector's per-request extra-state transfer accounting.

        ``inspection_complete`` must come from an authenticated runtime
        collector; this structural check cannot establish its provenance.
        """
        if not isinstance(value, dict) or value.get("inspection_complete") is not True:
            return False
        required, transfers = value.get("required_types"), value.get("transfers")
        if (not isinstance(reviewed_required, set) or not isinstance(required, list) or len(required) > 16
                or any(not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", name)
                       for name in required)
                or len(set(required)) != len(required)
                or set(required) != reviewed_required
                or not isinstance(transfers, list) or len(transfers) > 4096):
            return False
        observed = set()
        for item in transfers:
            if (not isinstance(item, dict) or not isinstance(item.get("type"), str)
                    or item["type"] not in required or type(item.get("bytes")) is not int
                    or item["bytes"] <= 0 or type(item.get("return_code")) is not int
                    or item["return_code"] != 0 or item.get("complete") is not True
                    or item.get("skipped") is not False or item.get("fake") is not False):
                return False
            observed.add(item["type"])
        return observed == set(required)

    @staticmethod
    def verified_evidence(task, evidence):
        """Check correlation of adapter observations; this is not a collector.

        The site adapter obtains separate observations for each role.
        """
        if not isinstance(evidence, dict) or evidence.get("passed") is not True:
            return False
        if (task.get("plan") or {}).get("pd_dp_protocol") and (task.get("execution_backend") != "pd_site_v1" or not attention_dp_gateway_profiles(task)):
            return False
        run_id = task.get("run_id")
        review = task.get("review")
        if not isinstance(review, dict):
            return False
        review_digest = review.get("digest")
        if (not isinstance(run_id, str) or not re.fullmatch(r"[a-f0-9]{32}", run_id)
                or not isinstance(review_digest, str) or not re.fullmatch(r"[a-f0-9]{64}", review_digest)
                or evidence.get("run_id") != run_id or evidence.get("review_digest") != review_digest):
            return False
        http = evidence.get("http")
        if not isinstance(http, dict):
            return False
        request_id = http.get("request_id")
        probe_id = task.get("acceptance_probe_id")
        if (type(http.get("status")) is not int or http["status"] != 200
                or http.get("model") != task["plan"]["served_model_name"]
                or not isinstance(http.get("output"), str) or not http["output"].strip()
                or not isinstance(probe_id, str) or not re.fullmatch(r"[a-f0-9]{32}", probe_id)
                or request_id != probe_id):
            return False
        scope = review.get("scope")
        if not isinstance(scope, dict):
            return False
        try:
            if (digest(scope) != review_digest or scope.get("plan_digest") != task.get("plan_digest")
                    or task.get("plan_digest") != digest(task["plan"])):
                return False
        except (KeyError, TypeError, ValueError, OverflowError, RecursionError):
            return False
        reviewed_nodes = scope.get("nodes")
        nodes = task["plan"]["nodes"]
        if not isinstance(reviewed_nodes, list) or len(reviewed_nodes) != 2 or len(nodes) != 2:
            return False
        identities = {}
        for node in reviewed_nodes:
            if not isinstance(node, dict):
                return False
            server_id, identity = node.get("server_id"), node.get("node_identity")
            if (not isinstance(server_id, str) or server_id in identities
                    or not isinstance(identity, str) or not re.fullmatch(r"[a-f0-9]{64}", identity)):
                return False
            identities[server_id] = identity
        if set(identities) != {node["server_id"] for node in nodes} or len(set(identities.values())) != len(nodes):
            return False
        if task["plan"]["mode"] == "sglang_pd":
            unequal = len(nodes[0]["gpu_ids"]) != len(nodes[1]["gpu_ids"])
            site_run = task.get("execution_backend") == "pd_site_v1" or any("pd_site_binding" in node for node in reviewed_nodes)
            if (task["plan"].get("pd_transport", "rdma") != "ssh_tcp" and
                    (task["plan"].get("pd_transport") != "rdma" or not site_run or not scope.get("rdma_models")) or unequal and
                    (not site_run or not head_slice_eligible(task["plan"], scope.get("kv_shard_layout")))):
                return False
            requirements = DistributedService.reviewed_pd_state_requirements(task)
            if requirements is None:
                return False
            if http.get("path") != "/v1/chat/completions":
                return False
            by_role = {node["role"]: node for node in nodes}
            if site_run:
                from .pd_evidence import ready_component_identity
                from .pd_site_collection import collection_digest, transfer_verification
                from .pd_site_probe import verified_probe_reply

                try:
                    expected = {role: ready_component_identity(task, node, "engine") for role, node in by_role.items()}
                    expected["router"] = ready_component_identity(task, by_role["prefill"], "router")
                    collection = task["site_collection"]
                    return (evidence.get("site_generations") == expected and collection["router_identity"] == expected["router"]
                            and http == collection["http"] and verified_probe_reply(
                                http, task["plan"]["served_model_name"], probe_id, task["plan"].get("pd_online_protocol"))
                            and transfer_verification(task, collection)["status"] == "verified"
                            and evidence.get("site_collection_sha256") == collection_digest(collection))
                except (ValueError, KeyError, AttributeError, TypeError, RecursionError, OverflowError):
                    return False
            transfer = evidence.get("kv_transfer")
            if (not isinstance(transfer, dict) or transfer.get("backend") != "mooncake"
                    or transfer.get("request_id") != request_id):
                return False
            partitions = None
            if task["plan"].get("pd_parallel") is not None:
                partitions = reviewed_device_partitions(task)
                if partitions is None:
                    return False
            # The default router can drop rid. A collector must bind the
            # probe marker actually forwarded to both backends to the room;
            # an engine-generated rid is a separate identity.
            routes = transfer.get("route_evidence")
            if not isinstance(routes, list) or len(routes) != 2:
                return False
            route_rooms, roles, marker_sources = set(), set(), set()
            selected_groups = {}
            for record in routes:
                if not isinstance(record, dict):
                    return False
                role, room, marker_source = record.get("role"), record.get("bootstrap_room"), record.get("marker_source")
                if (not isinstance(role, str) or role not in by_role or role in roles or type(room) is not int
                        or room <= 0 or marker_source not in ("user", "x-request-id")):
                    return False
                node = by_role[role]
                if (record.get("run_id") != run_id or record.get("review_digest") != review_digest
                        or record.get("observed_marker") != request_id or record.get("path") != http["path"]
                        or record.get("server_id") != node["server_id"]
                        or record.get("node_identity") != identities[node["server_id"]]):
                    return False
                if partitions is not None:
                    dp = record.get("attention_dp_rank")
                    if (type(dp) is not int or dp not in partitions[role]
                            or record.get("room_request_markers") != [request_id]):
                        return False
                    selected_groups[role] = dp
                roles.add(role)
                route_rooms.add(room)
                marker_sources.add(marker_source)
            if roles != {"prefill", "decode"} or len(route_rooms) != 1 or len(marker_sources) != 1:
                return False
            rooms = set()
            for role, field in (("prefill", "source_evidence"), ("decode", "destination_evidence")):
                node = by_role[role]
                records = transfer.get(field)
                expected_ranks = (partitions[role][selected_groups[role]] if partitions is not None
                                  else set(range(len(node["gpu_ids"]))))
                if not isinstance(records, list) or len(records) != len(expected_ranks):
                    return False
                ranks, engine_ids = set(), set()
                for record in records:
                    if not isinstance(record, dict):
                        return False
                    rank, room = record.get("rank"), record.get("bootstrap_room")
                    gpu_id = record.get("gpu_id")
                    engine_id = record.get("engine_request_id")
                    if (type(rank) is not int or rank in ranks or type(room) is not int or room <= 0
                            or rank not in expected_ranks
                            or type(gpu_id) is not int or gpu_id != node["gpu_ids"][rank]
                            or not isinstance(engine_id, str) or not 1 <= len(engine_id) <= 128
                            or not engine_id.strip() or record.get("run_id") != run_id
                            or record.get("review_digest") != review_digest or record.get("request_id") != request_id
                            or record.get("server_id") != node["server_id"]
                            or record.get("node_identity") != identities[node["server_id"]]):
                        return False
                    if partitions is not None and (type(record.get("attention_dp_rank")) is not int
                                                    or record["attention_dp_rank"] != selected_groups[role]):
                        return False
                    if role == "prefill":
                        if (type(record.get("bytes")) is not int or record["bytes"] <= 0
                                or type(record.get("return_code")) is not int or record["return_code"] != 0
                                or record.get("transfer_kind") != "kv" or record.get("complete") is not True):
                            return False
                        # An aggregate success alone can hide a failed, skipped,
                        # missing or fake chunk. Require an ordered, complete
                        # accounting of the actual KV bytes for every rank.
                        chunks = record.get("chunks")
                        if not isinstance(chunks, list) or not 1 <= len(chunks) <= 4096:
                            return False
                        total = 0
                        for index, chunk in enumerate(chunks):
                            if (not isinstance(chunk, dict) or type(chunk.get("index")) is not int
                                    or chunk["index"] != index or type(chunk.get("bytes")) is not int
                                    or chunk["bytes"] < 0 or type(chunk.get("return_code")) is not int
                                    or chunk["return_code"] != 0 or chunk.get("skipped") is not False
                                    or chunk.get("fake") is not False
                                    or chunk.get("final") is not (index == len(chunks) - 1)):
                                return False
                            total += chunk["bytes"]
                        if total != record["bytes"]:
                            return False
                        if not DistributedService.verified_additional_state(record.get("additional_state"), requirements[rank]):
                            return False
                        if partitions is not None:
                            aux = record.get("auxiliary_transfer")
                            if (not isinstance(aux, dict) or type(aux.get("bytes")) is not int or aux["bytes"] <= 0
                                    or type(aux.get("return_code")) is not int or aux["return_code"] != 0
                                    or aux.get("complete") is not True or aux.get("fake") is not False
                                    or aux.get("skipped") is not False):
                                return False
                    elif (record.get("status") != "committed" or record.get("transfer_kind") != "kv"
                          or record.get("metadata_valid") is not True or record.get("fake") is not False
                          or record.get("aborted") is not False):
                        return False
                    ranks.add(rank)
                    engine_ids.add(engine_id)
                    rooms.add(room)
                if ranks != expected_ranks or len(engine_ids) != 1:
                    return False
            return len(rooms) == 1 and rooms == route_rooms

        ray = evidence.get("ray")
        if not isinstance(ray, dict) or not isinstance(ray.get("workers"), list):
            return False
        expected = {(node["server_id"], gpu) for node in nodes for gpu in node["gpu_ids"]}
        model_digests = {node["server_id"]: node.get("model_digest") for node in reviewed_nodes}
        if any(not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value)
               for value in model_digests.values()):
            return False
        workers = ray["workers"]
        if len(workers) != len(expected):
            return False
        seen, worker_ids, ray_nodes, engine_ids = set(), set(), {}, set()
        for worker in workers:
            if not isinstance(worker, dict):
                return False
            server_id, gpu = worker.get("server_id"), worker.get("gpu_id")
            worker_id, ray_node_id = worker.get("worker_id"), worker.get("ray_node_id")
            engine_id = worker.get("engine_request_id")
            if (not isinstance(server_id, str) or type(gpu) is not int or (server_id, gpu) not in expected
                    or (server_id, gpu) in seen or worker.get("run_id") != run_id
                    or worker.get("review_digest") != review_digest or worker.get("request_id") != request_id
                    or worker.get("event") != "model_forward" or worker.get("model_digest") != model_digests[server_id]
                    or not isinstance(engine_id, str) or not 1 <= len(engine_id) <= 128 or not engine_id.strip()
                    or worker.get("node_identity") != identities[server_id]
                    or not isinstance(worker_id, str) or not 1 <= len(worker_id) <= 128
                    or worker_id in worker_ids or not isinstance(ray_node_id, str)
                    or not 1 <= len(ray_node_id) <= 128):
                return False
            if server_id in ray_nodes and ray_nodes[server_id] != ray_node_id:
                return False
            ray_nodes[server_id] = ray_node_id
            seen.add((server_id, gpu))
            worker_ids.add(worker_id)
            engine_ids.add(engine_id)
        if seen != expected or len(set(ray_nodes.values())) != len(nodes) or len(engine_ids) != 1:
            return False
        if task["plan"].get("ray_site"):
            from .ray_site import verified_site_workers

            return verified_site_workers(task, evidence)
        return not task["plan"].get("ray_parallel") or verified_ray_layout(task, evidence)

    def start(self, task_id, expected_digest, *, standby_service=None):
        if service := self.ray_service(self.get(task_id)):
            return service.start(task_id, expected_digest, standby_service=standby_service)
        if self.adapter is None:
            raise ValueError(self.execution_blocker)
        if not callable(getattr(self.adapter, "fence_and_stop", None)):
            raise ValueError("执行器未提供原运行隔离与清理能力")
        task = self.get(task_id)
        if task["plan"].get("pd_dp_protocol"):
            from .pd_site_adapter import PDSiteAdapter

            if not isinstance(self.adapter, PDSiteAdapter) or not attention_dp_gateway_profiles(task):
                raise ValueError(ATTENTION_DP_PENDING)
        if task["plan"].get("pd_parallel") is not None and reviewed_device_partitions(task) is None:
            raise ValueError("PD并行配置缺少逐请求参与设备验收所需的两端实测分组清单")
        review = task.get("review") or {}
        if task["status"] != "draft" or review.get("digest") != expected_digest:
            raise ValueError("任务不是待执行状态或审阅摘要已变化")
        if task.get("plan_digest") != digest(task["plan"]):
            raise ValueError("任务拓扑与摘要不一致；请重新审阅")
        if not isinstance(review.get("scope"), dict) or digest(review["scope"]) != expected_digest:
            raise ValueError("审阅内容与摘要不一致；请重新审阅")
        local_check = self.preflight(task["plan"])
        local_nodes_digest = digest(local_check["nodes"])
        checked = self._inspect_site(task, local_check)
        current_scope = self._scope(task, checked)
        if (task["plan"]["mode"] == "sglang_pd" and len({len(n["gpu_ids"]) for n in task["plan"]["nodes"]}) > 1
                and not head_slice_eligible(task["plan"], current_scope.get("kv_shard_layout"))):
            raise ValueError(shard_transfer_blocker(local_check.get("kv_shard_layout")))
        if not checked["ready_for_review"] or digest(current_scope) != expected_digest:
            raise ValueError("节点观测、授权或资产变化；请重新审阅")
        if task["plan"]["mode"] == "sglang_pd" and self.reviewed_pd_state_requirements(task) is None:
            raise ValueError("模型额外状态的逐设备独立核验尚未接入；不能启动在线PD")
        # Adapter readiness must be read-only and precede any resource lock.
        if self.execution_blocker:
            raise ValueError(self.execution_blocker)
        self.adapter.preflight(task, checked)
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            current = json.loads(db.execute("SELECT data FROM pd_tasks WHERE id=?", (task_id,)).fetchone()[0])
            if current["status"] != "draft" or current.get("review", {}).get("digest") != expected_digest:
                raise ValueError("任务已启动或审阅摘要已变化")
            if current.get("plan_digest") != digest(current["plan"]):
                raise ValueError("任务拓扑与摘要不一致；请重新审阅")
            if (not isinstance(current["review"].get("scope"), dict)
                    or digest(current["review"]["scope"]) != expected_digest):
                raise ValueError("审阅内容与摘要不一致；请重新审阅")
            # Asset and stack edits acquire the same task-store write lock.
            # Recheck after taking it, so a change between the initial check
            # and this claim cannot start a task with a stale review.
            locked_check = self.preflight(current["plan"])
            material = current_review_material(current["plan"], site=current_scope.get("auxiliary_transport") == "tcp")
            if confirm_pins := getattr(self.adapter, "confirm_pins", None):
                confirm_pins(current_scope["nodes"])
            # External observations are already authenticated and compared above.
            # Under the lock compare every local input again without contacting a node.
            if (not locked_check["ready_for_review"] or digest(locked_check["nodes"]) != local_nodes_digest
                    or "kv_shard_layout" in current_scope and locked_check.get("kv_shard_layout") != current_scope["kv_shard_layout"]
                    or digest(material) != current_scope["commands_digest"]):
                raise ValueError("节点观测、授权或资产变化；请重新审阅")
            cold = None
            if standby_service:
                from . import serving_pd_standby

                cold = serving_pd_standby.claim(db, current, standby_service, self.clock())
            elif self.store.online_member(db, task_id):
                raise ValueError("An enrolled standby must start through its serving service")
            for key in self.resources(current):
                holder = db.execute("SELECT task_id FROM locks WHERE resource=?", (key,)).fetchone()
                if holder:
                    raise ValueError("设备或端口已由其他Pilot任务预留")
                db.execute("INSERT INTO locks VALUES(?,?)", (key, task_id))
            current.pop("last_site_review", None)
            current.update(status="starting", restored=False, started_nodes=[], run_id=uuid.uuid4().hex,
                           acceptance_probe_id=uuid.uuid4().hex,
                           deadline=cold["deadline"] if cold else self.clock() + current["plan"]["duration_seconds"])
            if cold:
                serving_pd_standby.bind_start(db, current, standby_service, cold, self.clock())
            if any("pd_site_binding" in row for row in current_scope["nodes"]):
                current["execution_backend"] = "pd_site_v1"
            if current["plan"].get("ray_site"):
                current["execution_backend"] = "vllm_ray_cuda_v1"
            db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(current), task_id))
        failure_stage = "cold_start_failed"
        try:
            if current.get("execution_backend") == "pd_site_v1":
                baselines = self.adapter.capture_baselines(current)
                if (not isinstance(baselines, dict) or set(baselines) != set(current["server_ids"])
                        or any(not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value)
                               for value in baselines.values())):
                    raise ValueError("未取得两端可复核的运行前状态")
                current["site_baselines"] = baselines
                self._save(current, expected="starting")
            # Record each intended effect before submission. Lost replies never
            # cause a new operation to be submitted on retry.
            for node in self.launch_order(current):
                if self.clock() >= current["deadline"]:
                    raise TimeoutError("分布式任务已到期")
                current["started_nodes"].append(node["server_id"])
                self._save(current, expected="starting")
                launched = self.adapter.launch(current, node)
                if current["plan"].get("pd_dp_protocol") == "attention_dp2_gateway_v1":
                    from .pd_gateway_host import checked_holder

                    profile = attention_dp_gateway_profiles(current)[node["role"]]
                    current.setdefault("dp_gateway_holders", {})[node["role"]] = checked_holder(launched, profile)
                if current.get("execution_backend") == "pd_site_v1" and current_scope.get("rdma_models"):
                    if not isinstance(launched, dict):
                        raise ValueError("RDMA 受管容器与本次启动审批不匹配")
                    current.setdefault("rdma_launches", {})[node["role"]] = launched
                if current.get("execution_backend") == "vllm_ray_cuda_v1":
                    if not isinstance(launched, dict) or not re.fullmatch("[0-9a-f]{64}", str(launched.get("container_id"))):
                        raise ValueError("Ray 启动没有返回本次容器身份")
                    current.setdefault("ray_containers", {})[node["server_id"]] = launched["container_id"]
                    self._save(current, expected="starting")
                if current.get("execution_backend") == "pd_site_v1":
                    current.setdefault("site_submissions", []).append(node["server_id"])
                    self._save(current, expected="starting")
                if self.clock() >= current["deadline"]:
                    raise TimeoutError("分布式任务已到期")
            finish_readiness = None
            if current.get("execution_backend") == "pd_site_v1":
                failure_stage = "cold_readiness_failed"
                def still_starting():
                    latest = self.get(task_id)
                    if latest.get("run_id") != current["run_id"] or latest["status"] != "starting":
                        return False
                    if cold:
                        with self.store.db() as db:
                            return serving_pd_standby.selected(db, current)
                    return True

                def save_readiness(observed):
                    current["site_readiness"] = observed
                    current["site_readiness_at"] = self.clock()
                    self._save(current, expected="starting")

                if current["plan"].get("pd_dp_protocol") == "attention_dp2_gateway_v1":
                    listeners = self.adapter.wait_ready(current, still_starting, on_change=save_readiness, gateway_listeners=True)
                    current["dp_gateway_startup"] = {key: parts["engine"] for key, parts in listeners.items()}
                    self._save(current, expected="starting")
                    def finish_readiness(stopped):
                        from .pd_gateway_host import gateway_route

                        self.adapter.wait_ready(current, lambda: not stopped.is_set() and still_starting(), on_change=save_readiness)
                        gateway_route(current, ready=True)
                else:
                    self.adapter.wait_ready(current, still_starting, on_change=save_readiness)
                if not still_starting() or self.clock() >= current["deadline"]:
                    raise ValueError("原运行已中断或到期")
            failure_stage = "acceptance_failed"
            collect = getattr(self.adapter, "verify_and_record", None)
            if current.get("execution_backend") == "pd_site_v1" and callable(collect):
                def save_collection(observed):
                    current["site_collection"] = observed
                    self._save(current, expected="starting")
                evidence = collect(current, save_collection, finish_readiness=finish_readiness) if finish_readiness else collect(current, save_collection)
            else:
                evidence = self.adapter.verify(current)
            if self.clock() >= current["deadline"]:
                raise TimeoutError("分布式任务验收时已到期")
            if not self.verified_evidence(current, evidence):
                if isinstance(evidence, dict) and evidence.get("status") == "diagnostic_only":
                    raise ValueError("已保存本次请求的双端诊断，完整 KV 交付仍待验收")
                raise ValueError("分布式服务独立验收未通过")
            current.update(status="running", evidence=evidence)
            self._save(current, expected="starting")
            return current
        except Exception as exc:
            current.update(error_type=type(exc).__name__, error=str(exc)[:500])
            if cold:
                with self.store.db() as db:
                    db.execute("BEGIN IMMEDIATE")
                    db.execute("UPDATE pd_tasks SET data=json_set(data,'$.error_type',?,'$.error',?) WHERE id=? "
                               "AND json_extract(data,'$.run_id')=? AND json_extract(data,'$.status')='starting'",
                               (current["error_type"], current["error"], task_id, current["run_id"]))
                    db.execute("UPDATE serving_members SET phase='cleanup',reason=? WHERE service_id=? "
                               "AND task_id=? AND json_extract(snapshot,'$.run_id')=? AND phase='launching'",
                               (failure_stage, standby_service, task_id, current["run_id"]))
                return self.get(task_id)
            try:
                return self._stop(current, failed=True)
            except ValueError:
                # Recovery may have fenced this run while the coordinator was
                # waiting on a node. Never overwrite its newer cleanup result.
                latest = self.get(task_id)
                if latest.get("run_id") == current.get("run_id") and latest["status"] in {
                    "stopping", "stopped", "failed", "unknown"
                }:
                    return latest
                raise

    def _save(self, task, expected):
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            previous = json.loads(db.execute("SELECT data FROM pd_tasks WHERE id=?", (task["id"],)).fetchone()[0])
            if (previous["status"] != expected or previous.get("run_id") != task.get("run_id")
                    or (expected == "stopping" and previous.get("stop_id") != task.get("stop_id"))):
                raise ValueError("任务操作已变化，不覆盖当前状态")
            if expected == "starting" and previous.get("serving_start_worker"):
                from .serving_pd_standby import selected

                if not selected(db, task):
                    raise ValueError("Standby activation was withdrawn")
            db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(task), task["id"]))

    def _stop(self, task, failed=False, recovering=False, serving_member=None):
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            current = json.loads(db.execute("SELECT data FROM pd_tasks WHERE id=?", (task["id"],)).fetchone()[0])
            if self.store.online_member(db, task["id"]):
                from os import getpid

                from repopilot.environment import process_running, process_start_id

                member = db.execute("SELECT * FROM serving_members WHERE task_id=? AND phase!='released'", (task["id"],)).fetchone()
                frozen = json.loads(member["snapshot"])
                if (not serving_member or serving_member[0] != member["service_id"] or member["role"] != "drain" and member["phase"] != "cleanup"
                        or frozen.get("run_id") != current.get("run_id") or frozen.get("digest") != current["review"]["digest"]):
                    raise ValueError("Retire the online PD member through its serving service")
                if current["status"] in {"stopped", "failed"} and current.get("restored") is True:
                    return current
                worker = current.get("serving_stop_worker")
                if (worker and process_running(worker["pid"], worker["start"]) or db.execute(
                        "SELECT 1 FROM serving_requests WHERE service_id=? AND task_id=? AND status='running'",
                        (member["service_id"], task["id"])).fetchone()):
                    return current
                current["serving_stop_worker"] = {"ticket": serving_member[1], "pid": getpid(), "start": process_start_id(getpid())}
            elif serving_member:
                raise ValueError("Original online PD member changed during retirement")
            allowed = ({"starting", "stopping", "unknown"} if recovering else
                       {"starting", "unknown"} if failed else {"running", "unknown"})
            if current["status"] not in allowed or current.get("run_id") != task.get("run_id"):
                raise ValueError("任务已有其他操作，不能并发清理")
            failed = bool(failed or current.get("stop_failed") or (recovering and current["status"] == "starting"))
            review = current.get("review") or {}
            if (not isinstance(review.get("scope"), dict) or digest(review["scope"]) != review.get("digest")
                    or review["scope"].get("plan_digest") != current.get("plan_digest")
                    or digest(current["plan"]) != current.get("plan_digest")):
                raise ValueError("无法核实原运行的审阅范围，保留设备和端口锁")
            # Preserve the launch error recorded by the starting caller.
            if failed:
                current.update(error=task.get("error") or current.get("error"),
                               error_type=task.get("error_type") or current.get("error_type"))
            task = current
            task.update(status="stopping", stop_id=uuid.uuid4().hex, stop_failed=failed)
            db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(task), task["id"]))
        errors = []
        # Fence every planned node, including nodes for which the coordinator
        # crashed before persisting an intent. The adapter must durably reject
        # late submissions for this run, then wait for and remove owned effects.
        binding = {"task_id": task["id"], "run_id": task["run_id"], "review_digest": review["digest"]}
        site_receipt = task.get("execution_backend") == "pd_site_v1" or any(
            "pd_site_binding" in node for node in review["scope"]["nodes"])
        previous = task.get("cleanup_receipts")
        receipts = {}
        ordered = []
        for node in reversed(self.launch_order(task)):
            server_id = node["server_id"]
            prior = previous.get(server_id) if isinstance(previous, dict) else None
            if (isinstance(prior, dict) and prior.get("server_id") == server_id and prior.get("fenced") is True
                    and type(prior.get("restored")) is bool and all(prior.get(k) == v for k, v in binding.items())):
                if prior["restored"]:
                    try:
                        node_restoration(task, server_id, prior, required=site_receipt)
                    except ValueError:
                        pass  # A partial observation must be obtained again from the original node.
                    else:
                        receipts[server_id] = prior
                        continue
                else:
                    receipts[server_id] = prior
            ordered.append(node)
        task["cleanup_receipts"] = receipts

        def checkpoint(server_id, restored, observation=None):
            receipts[server_id] = {**binding, "server_id": server_id, "fenced": True,
                                   "restored": restored, "confirmed_at": self.clock(), **(observation or {})}
            self._save(task, expected="stopping")

        two_phase = callable(getattr(self.adapter, "fence", None)) and callable(getattr(self.adapter, "settle", None))
        fenced = []
        if two_phase:
            # Fence every node before waiting for any cleanup. A delayed launch
            # on the other node must not slip through while Docker settles.
            for node in ordered:
                server_id = node["server_id"]
                if server_id not in receipts:
                    try:
                        result = self.adapter.fence(task, node)
                        if (not isinstance(result, dict) or result.get("fenced") is not True
                                or result.get("run_id") != task["run_id"] or result.get("server_id") != server_id):
                            raise ValueError("节点运行隔离未确认")
                    except Exception as exc:
                        errors.append({"server_id": server_id, "error_type": type(exc).__name__})
                        continue
                    checkpoint(server_id, False)
                fenced.append(node)
        split_settlement = (site_receipt and two_phase and callable(getattr(self.adapter, "settle_control", None))
                           and callable(getattr(self.adapter, "observe_restoration", None)))
        control_results = {}
        if split_settlement:
            # Release owned work on both nodes before waiting for either observer.
            for node in fenced:
                try:
                    control_results[node["server_id"]] = self.adapter.settle_control(task, node)
                except Exception as exc:
                    errors.append({"server_id": node["server_id"], "error_type": type(exc).__name__})
        for node in fenced if two_phase else ordered:
            server_id = node["server_id"]
            if split_settlement and server_id not in control_results:
                continue
            try:
                if split_settlement:
                    result = self.adapter.observe_restoration(task, node, control_results[server_id])
                else:
                    result = self.adapter.settle(task, node) if two_phase else self.adapter.fence_and_stop(task, node)
                if (not isinstance(result, dict) or result.get("fenced") is not True
                        or result.get("restored") is not True or result.get("run_id") != task["run_id"]
                        or result.get("server_id") != server_id):
                    raise ValueError("节点运行隔离或清理未确认")
                observation = node_restoration(task, server_id, result, required=site_receipt)
            except Exception as exc:
                errors.append({"server_id": server_id, "error_type": type(exc).__name__})
                continue
            checkpoint(server_id, True, observation)
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            current = json.loads(db.execute("SELECT data FROM pd_tasks WHERE id=?", (task["id"],)).fetchone()[0])
            if current["status"] != "stopping" or current.get("stop_id") != task["stop_id"]:
                raise ValueError("清理操作已变化，保留设备和端口锁")
            if errors:
                task.update(status="unknown", restored=False, cleanup_errors=errors)
            else:
                task.update(status="failed" if failed else "stopped", restored=True, cleanup_errors=[])
                db.execute("DELETE FROM locks WHERE task_id=?", (task["id"],))
            db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(task), task["id"]))
        return task

    def stop(self, task_id):
        task = self.get(task_id)
        if service := self.ray_service(task):
            return service.stop(task_id)
        if task["status"] in {"stopped", "failed"} and task.get("restored"):
            return task
        if self.adapter is None:
            raise ValueError("跨机执行器不可用，不能推断节点已清理")
        if task["status"] not in {"running", "unknown"}:
            raise ValueError("任务没有可清理的已启动操作")
        return self._stop(task, failed=bool(task.get("error") or task.get("stop_failed")))

    def recover(self, task_id):
        """Fence a stranded run; never replay its launches or infer cleanup.

        The adapter must implement durable run fencing and idempotent cleanup
        for *both* nodes. The registered recovery adapter cannot launch services.
        """
        task = self.get(task_id)
        if service := self.ray_service(task):
            return service.recover(task_id)
        if task["status"] in {"stopped", "failed"} and task.get("restored"):
            return task
        if (not callable(getattr(self.adapter, "fence_and_stop", None))
                and not all(callable(getattr(self.adapter, method, None)) for method in ("fence", "settle"))):
            raise ValueError("跨机执行器不能隔离并恢复原运行")
        if task["status"] not in {"starting", "stopping", "unknown"}:
            raise ValueError("任务没有需要恢复的未结算操作")
        return self._stop(task, failed=bool(task.get("error") or task.get("stop_failed")), recovering=True)
