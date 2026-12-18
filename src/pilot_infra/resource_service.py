"""Resource decisions and bounded task authority shared by native tools and Web."""

import hashlib
import json
import math
import re
import time
import uuid

from repopilot.storage import now

from .contracts import DEFAULT_DEPLOYMENT_MEMORY_LIMIT, CreateTask, InfraPlan
from .fleet_worker import (
    check_pcp_instance_budget,
    checked_page_size,
    deployment_pid_binding,
    jit_compile_jobs,
    layout_observer_available,
    mla_pcp_placement,
    pid_budget,
    sglang_page_size,
    uses_mla_pcp,
)
from .parallel_layout import single_layout
from .resource_assessment import (
    assess,
    calibration_devices,
    check_capacity,
    check_gpu_occupancy,
    check_host_capacity,
    hybrid_capacity,
    suggested_host_limits,
    workspace_disk,
)
from .resource_contracts import (
    PROPOSAL_SCOPE_FIELDS,
    AssessRequest,
    ObserveRequest,
    ProposalTarget,
    ResourceDecision,
    ResourceObservationRequest,
    ResourceProposal,
    RevokeGrant,
    SingleNodeHostLimits,
    check_cpu_affinity,
    deployment_memory_limit,
)
from .resource_registry import ResourceRegistry, ResourceVault
from .resource_transport import ConnectionFailure, ResourceTransport
from .stack_catalog import check_selected_devices
from .store import deployment_assets, digest

RESOURCE_READ = {"resource_catalog", "resource_observe", "resource_assess", "resource_review"}
RESOURCE_WRITE = {"resource_propose", "resource_request_approval", "resource_execute"}
SGLANG_CAPACITY_RULE = "sglang-static-budget-v1"
VLLM_CAPACITY_RULE = "vllm-instance-budget-v1"
VLLM_MLA_PCP_CAPACITY_RULE = "vllm-035-mla-pcp-budget-v1"
CALIBRATION_CAPACITY_RULE = "sglang-hybrid-calibration-v1"
CALIBRATED_TRIAL_RULE = "sglang-calibrated-trial-v1"


def capacity_rule(kind, calibration, engine, *, mla_pcp=False):
    if engine == "vllm":
        return VLLM_MLA_PCP_CAPACITY_RULE if mla_pcp else VLLM_CAPACITY_RULE
    if calibration:
        return CALIBRATED_TRIAL_RULE
    return CALIBRATION_CAPACITY_RULE if kind == "capacity_calibration" else SGLANG_CAPACITY_RULE


def observed_pcp_placement(observation, plan):
    return mla_pcp_placement((observation.get("identity") or {}).get("machine_fingerprint"), plan["gpu_ids"], observation["gpus"])


class ResourceService:
    def __init__(self, infra, transport=None, clock=time.time):
        self.infra = infra
        self.root, self.store, self.assets = infra.root, infra.store, infra.assets
        self.registry = ResourceRegistry(self.root)
        self.transport = transport or ResourceTransport(self.root)
        self.clock = clock
        with self.store.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS resource_observations(id TEXT PRIMARY KEY, server_id TEXT, data TEXT);
                CREATE TABLE IF NOT EXISTS resource_proposals(id TEXT PRIMARY KEY, request_id TEXT UNIQUE, root_session TEXT, data TEXT);
                CREATE TABLE IF NOT EXISTS resource_grants(id TEXT PRIMARY KEY, proposal_id TEXT UNIQUE, task_id TEXT UNIQUE, data TEXT);
                CREATE UNIQUE INDEX IF NOT EXISTS resource_collector_replay_attempt ON resource_proposals(
                    json_extract(data,'$.recommendation_evidence.calibration_replay.task_id'),
                    json_extract(data,'$.recommendation_evidence.calibration_replay.job_id'), json_extract(data,'$.recommendation_evidence.collector_sha256'),
                    coalesce(json_extract(data,'$.recommendation_evidence.calibration_replay_after.task_id'),''))
                    WHERE json_extract(data,'$.status')='activated' AND json_type(data,'$.recommendation_evidence.calibration_replay')='object';
                CREATE TABLE IF NOT EXISTS resource_audit(seq INTEGER PRIMARY KEY AUTOINCREMENT, server_id TEXT, kind TEXT, data TEXT, created TEXT);
            """)

    def audit(self, server_id, kind, data, db=None):
        if db is None:
            with self.store.db() as connection:
                return self.audit(server_id, kind, data, connection)
        db.execute(
            "INSERT INTO resource_audit(server_id,kind,data,created) VALUES(?,?,?,?)",
            (server_id, kind, json.dumps(data, ensure_ascii=False), now()),
        )

    def catalog(self, session_id="", owner=False):
        with self.store.db() as db:
            rows = db.execute(
                "SELECT data FROM resource_proposals "
                + ("" if owner else "WHERE root_session=? ")
                + "ORDER BY rowid DESC LIMIT 40",
                () if owner else (session_id,),
            ).fetchall()
            audit = (
                [
                    {**dict(r), "data": json.loads(r["data"])}
                    for r in db.execute("SELECT * FROM resource_audit ORDER BY seq DESC LIMIT 80")
                ]
                if owner
                else []
            )
        servers = self.registry.catalog()
        from .asset_service import AssetService

        readiness = {v["server_id"]: v for v in AssetService(self.root).node_readiness(include_model_ids=owner)}
        registered = self.assets.read()
        executors = {m["id"]: m.get("executor_available", False) for m in registered["machines"]}
        for server in servers:
            observation = self.latest(server["id"], required=False)
            server["observation"] = (
                {k: v for k, v in observation.items() if k != "raw"} if observation else None
            )
            server["executor_available"] = executors.get(server["id"], False)
            server["node_readiness"] = readiness.get(server["id"])
        if not owner:
            # Native tools send this value to a model provider. Keep the owner
            # UI's full configuration separate from that model-facing view.
            # An allowlist also prevents future connection fields from leaking.
            visible = {"id", "label", "enabled", "revision", "policy_revision", "policy",
                       "observation", "executor_available", "node_readiness"}
            servers = [{key: value for key, value in server.items() if key in visible} for server in servers]
            for server in servers:
                server["policy"] = {key: value for key, value in server["policy"].items()
                                    if key not in {"distributed_networks", "deployment_pid_parent"}}
                if server["observation"]:
                    server["observation"].pop("pid_headroom", None)
        return {
            "servers": servers,
            "proposals": [json.loads(r[0]) for r in rows],
            "audit": audit,
            "credentials": ResourceVault(self.root).catalog() if owner else [],
            "assets": registered,
            "quota_enforcement": {
                "docker": "CPU与内存硬限制；工作区占用监测",
                "process": "CPU亲和性与单文件大小限制；自有进程组RSS和工作区占用监测（非宿主内存/磁盘硬隔离）",
            },
        }

    def latest(self, server_id, required=True):
        with self.store.db() as db:
            row = db.execute(
                "SELECT data FROM resource_observations WHERE server_id=? ORDER BY rowid DESC LIMIT 1",
                (server_id,),
            ).fetchone()
        if not row:
            if required:
                raise ValueError("先执行整机观测，再制定资源方案")
            return None
        return json.loads(row[0])

    def context(self, session_id):
        with self.store.db() as db:
            rows = db.execute(
                "SELECT data FROM resource_proposals WHERE root_session=? ORDER BY rowid DESC LIMIT 3",
                (session_id,),
            ).fetchall()
        return [
            {
                k: v[k]
                for k in (
                    "id",
                    "digest",
                    "status",
                    "decision",
                    "plan",
                    "limits",
                    "review_expires_at",
                    "task_id",
                )
            }
            for row in rows
            for v in [json.loads(row[0])]
        ]

    def pid_comparison_source(self, server_id, task_id):
        from .calibration_evidence import verified_pid_limit_failure
        from .deployment_comparison import approved_environment

        with self.store.db() as db:
            row = db.execute("""SELECT t.plan,t.state,o.data FROM tasks t JOIN operations o
                ON o.task_id=t.id AND o.id=json_extract(t.state,'$.outcome.job_id') AND o.action='calibrate'
                WHERE t.id=? AND json_extract(t.plan,'$.machine_id')=? AND json_extract(t.plan,'$.kind')='capacity_calibration'
                AND json_extract(t.plan,'$.serving.weight_load_mode')='sequential'""", (task_id, server_id)).fetchone()
            if row:
                plan, state, job = (json.loads(v) for v in row)
                if job.get("started_epoch"):
                    approved_environment(db, task_id, plan, job["started_epoch"])
                    source = verified_pid_limit_failure(self.store, db, task_id, state, include_target=True)
                    if source and source["pid_limit"] == 512:
                        return source
        raise ValueError("无法核验此节点原容器的 PID 限额失败记录")

    def observe(self, args, *, owner=False):
        request = ResourceObservationRequest.model_validate(args)
        server = self.registry.get(request.server_id)
        if not server["enabled"]:
            raise ValueError("该服务器已停用")
        options = {}
        previous = self.latest(server["id"], required=False)
        keep_parent = (previous and previous.get("deployment_pid_observed") is True
                       and previous.get("policy_revision") == server["policy_revision"] and previous.get("server_revision") == server["revision"])
        if request.deployment_pid_headroom or keep_parent and not request.pid_limit_failure_task_id:
            if request.pid_limit_failure_task_id:
                raise ValueError("每次观测仅选择一个 PID 父级来源")
            if parent := server["policy"].get("deployment_pid_parent"):
                options["pid_target"] = {"docker_parent": parent}
            else:
                from .resource_pid import archived_pid_target

                with self.store.db() as db:
                    options["pid_target"] = archived_pid_target(self.store, db, server["id"])
                if not options["pid_target"] and not request.deployment_pid_headroom:
                    options.clear()
                elif not options["pid_target"]:
                    raise ValueError("未找到已核验的容器父级，请由节点所有者登记现有 Docker 父级后重新观测")
        elif request.pid_limit_failure_task_id:
            if owner is not True:
                raise ValueError("原容器父级 PID 观测需要 Owner 明确选择")
            options["pid_target"] = self.pid_comparison_source(server["id"], request.pid_limit_failure_task_id)["pid_target"]
        try:
            observation = self.transport.observe(server, **options)
        except ConnectionFailure as error:
            self.registry.connection_result(server["id"], server["revision"], error.result)
            self.audit(server["id"], "observation_failed", error.result)
            return {"ready": False, "connection": error.result}
        if observation.get("scope") != "whole-machine" or observation.get("schema_version") != 1:
            raise ValueError("整机观测格式无法核验")
        # Freshness uses Host receipt time, never a remote clock.
        value = {
            **observation,
            **({"deployment_pid_observed": True} if options and not request.pid_limit_failure_task_id else {}),
            "id": uuid.uuid4().hex,
            "server_id": server["id"],
            "received_at": self.clock(),
            "server_revision": server["revision"],
            "policy_revision": server["policy_revision"],
        }
        value["digest"] = digest(value)
        with self.store.db() as db:
            db.execute(
                "INSERT INTO resource_observations VALUES(?,?,?)",
                (value["id"], server["id"], json.dumps(value)),
            )
            self.audit(
                server["id"],
                "observed",
                {"observation_id": value["id"], "digest": value["digest"]},
                db,
            )
        if request.deployment_pid_headroom and not owner:
            return {"ready": True, "server_id": server["id"], "observation_id": value["id"], "observation_digest": value["digest"],
                    "pid_headroom_status": (value.get("pid_headroom") or {}).get("status")}
        policy = server["policy"] if owner else {k: v for k, v in server["policy"].items() if k != "deployment_pid_parent"}
        visible = {k: v for k, v in value.items() if k != "pid_headroom"} if not owner and value.get("deployment_pid_observed") else value
        return {"ready": True, "observation": visible, "policy": policy}

    def assessment(self, args):
        request = AssessRequest.model_validate(args)
        server = self.registry.get(request.server_id)
        execution_root = self.root
        worker_is_current = True
        if server["connection"]["transport"] != "local":
            from .asset_service import AssetService
            from .fleet_transport import worker_current

            try:
                executor = AssetService(self.root).executor(server["id"])
                execution_root = executor["root"]
                worker_is_current = worker_current(executor)
            except ValueError:
                execution_root = None
        observation = self.latest(server["id"])
        result = assess(
            server,
            observation,
            self.assets.read(),
            request.model_asset,
            request.context_length,
            request.concurrency,
            execution_root,
        )
        try:
            self.fresh(server, observation)
        except ValueError:
            result["recommendation_ready"] = False
            result["limitations"].append("观测已过期或配置已变，需重新观测后制定资源方案")
        if not worker_is_current:
            result["recommendation_ready"] = False
            result["limitations"].append("节点执行器版本需更新；空闲后重新核验并准备")
        return result

    def fresh(self, server, observation):
        if (
            observation["server_revision"] != server["revision"]
            or observation["policy_revision"] != server["policy_revision"]
        ):
            raise ValueError("服务器配置或权限已变化，需重新观测和制定方案")
        age = self.clock() - observation["received_at"]
        if not 0 <= age <= 600:
            raise ValueError("整机观测已过期，需重新观测和制定方案")

    def check_pid_parent(self, server, observation, evidence):
        if not (evidence or {}).get("single_node_pid_limit"):
            return
        binding = deployment_pid_binding(observation.get("pid_headroom"), evidence["single_node_pid_limit"],
                                         (observation.get("identity") or {}).get("machine_fingerprint"))
        if (not binding or digest(binding) != evidence.get("pid_parent_sha256")
                or server["policy"].get("deployment_pid_parent") not in (None, binding["docker_parent"])
                or server["connection"]["transport"] == "local"):
            raise ValueError("当前宿主机或容器父级 PID 余量不足，或父级身份与方案不一致")
        return binding

    def within_policy(self, server, plan, limits, observation=None, *, distributed_role=False, pid_comparison=False, requested_host=None):
        from .node_authority import require_operation

        require_operation(server, "inference")
        require_operation(server, "containers")
        jit_compile_jobs(plan["serving"], limits["cpu_cores"])
        if limits.get("cpu_ids") is not None:
            current = observation if observation is not None else self.latest(server["id"])
            check_cpu_affinity(limits, current.get("cpu"))
        policy = server["policy"]
        if not server["enabled"] or policy["mode"] != "review":
            raise ValueError("该服务器仅允许观测或已停用")
        if not distributed_role and plan["serving"]["mem_fraction_static"] > deployment_memory_limit(policy):
            raise ValueError("单机部署显存比例超过节点所有者上限")
        quota = policy.get("max_pid_limit")
        one_off = (pid_comparison and not distributed_role and quota is None and plan.get("kind") == "capacity_calibration"
                   and plan["serving"].get("weight_load_mode") == "sequential" and limits.get("pid_limit") == 640)
        if pid_budget(limits.get("pid_limit")) > pid_budget(quota) and not one_off:
            raise ValueError("容器 pid_limit 超过所有者上限，请重新制定资源方案")
        if plan.get("engine_source_profile") and not policy["allow_source_edit"]:
            raise ValueError("所有者未允许引擎源码任务")
        if not set(plan["gpu_ids"]).issubset(policy["approvable_gpu_ids"]):
            raise ValueError("GPU超出所有者设置的可审批范围；Agent不能修改此范围")
        for limit, maximum in (
            ("cpu_cores", "max_cpu_cores"),
            ("memory_gib", "max_memory_gib"),
            ("disk_gib", "max_disk_gib"),
            ("duration_seconds", "max_duration_seconds"),
        ):
            if limits[limit] > policy[maximum]:
                raise ValueError("申请配额超过所有者上限：" + limit)
        root = self.root
        if server["connection"]["transport"] != "local":
            from .asset_service import AssetService

            executor = AssetService(self.root).executor(server["id"])
            if requested_host:
                root = executor["root"]
        if requested_host:
            current = observation if observation is not None else self.latest(server["id"])
            selected = SingleNodeHostLimits.model_validate(requested_host)
            disk = workspace_disk(current.get("disks") or [], root)
            if not suggested_host_limits(policy, current.get("cpu") or {}, current.get("memory") or {}, disk, selected):
                raise ValueError("所选主机配额超出当前可用资源或节点上限")

    def snapshot_assets(self, plan):
        assets = self.assets.read()
        _, model, image = deployment_assets(
            assets, plan["machine_id"], plan["model_asset"], plan["image_asset"]
        )
        if not model or not image:
            raise ValueError("执行方案必须选择已登记模型和引擎")
        if plan["serving"].get("speculative_algorithm") or plan["serving"].get("prefill_token_budget") is not None:
            from .fleet_worker import scheduler_args

            scheduler_args(plan["serving"], image.get("engine"), image)
        if plan["serving"].get("weight_load_mode") and image.get("engine", "sglang") != "sglang":
            raise ValueError("串行权重加载仅支持 SGLang")
        sglang_page_size(plan["serving"].get("page_size"), image.get("engine", "sglang"))
        value = {"model": model, "image": image, "adapter_image": assets.get("adapter_image")}
        if plan["serving"].get("prefill_token_budget") is not None and image.get("server_id"):
            from .asset_service import AssetService

            probe = AssetService(self.root).executor(plan["machine_id"])["probe"]
            if type(probe.get("vllm_prefill_budget")) is not int or probe["vllm_prefill_budget"] != 1:
                raise ValueError("Node executor lacks the reviewed vLLM prefill budget recipe")
            value["prefill_executor"] = {key: probe[key] for key in ("executor_epoch", "worker_sha256")}
        if (plan.get("workload") or {}).get("operator_profile") and image.get("server_id"):
            from .asset_service import AssetService
            from .fleet_transport import worker_current

            executor = AssetService(self.root).executor(plan["machine_id"])
            probe = executor["probe"]
            marker = probe.get("sglang_service_profile")
            if image["engine"] != "sglang" or not worker_current(executor) or type(marker) is not int or marker != 1:
                raise ValueError("当前远端镜像或执行器不能采集 SGLang 服务热点")
            value["service_profile_executor"] = {key: probe[key] for key in ("executor_epoch", "worker_sha256")}
        if layout := single_layout(plan, model, image):
            value["parallel_layout"] = layout
        if plan.get("engine_source_profile"):
            from .engine_source import profile

            value["engine_source_profile"] = profile(self.root, plan["engine_source_profile"])
            if image.get("server_id"):
                from .remote_operator import check_image

                check_image(value["engine_source_profile"], image)
                machine = next(m for m in assets["machines"] if m["id"] == plan["machine_id"])
                if not value.get("service_profile_executor") or machine.get("operator_module_supported") is not True:
                    raise ValueError("Remote operator module requires approved source editing and service profiling")
        return value

    def check_calibration_capacity(self, server, plan, limits, assets, observation, executor, *, task_id=None, trial=False):
        from .deployment_advice import (
            _compatible_image,
            calibration_static_mib,
            image_import_checks,
        )

        image, model = assets["image"], {**assets["model"], "basis": "current"}
        if (plan["kind"] != ("deploy_verify" if trial else "capacity_calibration") or server["connection"]["transport"] not in {"ssh", "ssh_chain", "existing_tunnel"}
                or not executor or observation.get("schema_version") != 1 or observation.get("scope") != "whole-machine"
                or observation.get("accelerator_platform") != executor.get("platform")
                or executor.get("platform") not in {"cuda", "musa"}
                or (observation.get("identity") or {}).get("machine_fingerprint") != executor.get("machine_identity")
                or any(a.get("server_id") != server["id"] for a in (image, model))):
            raise ValueError("校准需要同一已登记节点、设备与容器资产的整机观测")
        check_gpu_occupancy(observation, plan["gpu_ids"])
        identities = calibration_devices(observation, plan["gpu_ids"])
        if identities[0][0] != executor["platform"] or len({(d[0], *d[2:]) for d in identities}) != 1:
            raise ValueError("校准需要同一平台、型号、驱动和容量的设备")
        if plan.get("authorization_id"):
            from .deployment_comparison import approved_environment

            with self.store.db() as db:
                _, _, original = approved_environment(db, task_id, plan, self.clock())
                if plan["serving"].get("weight_load_mode") and not trial:
                    from .calibration_evidence import verified_weight_loader_failure

                    receipt = db.execute("""
                        SELECT p.data FROM resource_grants g JOIN resource_proposals p ON p.id=g.proposal_id
                        WHERE g.id=? AND g.task_id=?
                        """, (plan["authorization_id"], task_id)).fetchone()
                    evidence = json.loads(receipt[0])["recommendation_evidence"] if receipt else {}
                    weight = evidence.get("calibration_failure")
                    row = db.execute("SELECT state FROM tasks WHERE id=?", (weight["task_id"],)).fetchone() if weight else None
                    replay = evidence.get("calibration_replay")
                    if replay:
                        from .deployment_history import (
                            calibration_replay_history,
                            calibration_replay_source,
                        )

                        after, blocker = calibration_replay_history(self, db, replay, executor["probe"]["worker_sha256"], task_id)
                        if (blocker or after != evidence.get("calibration_replay_after")
                                or calibration_replay_source(self, db, plan, limits, evidence, observation, executor, model, image, replay) != replay):
                            raise ValueError("采集器复测绑定的来源或原审批已变化")
                    elif not row or verified_weight_loader_failure(self.store, db, weight["task_id"], json.loads(row[0])) != weight:
                        raise ValueError("原校准失败证据已变化，无法提交这次校准")
                    pid = evidence.get("pid_limit_failure")
                    if pid:
                        from .resource_probe import pid_headroom

                        proof = self.pid_comparison_source(server["id"], pid["task_id"])
                        if {k: v for k, v in proof.items() if k != "pid_target"} != pid or not pid_headroom(observation, proof, limits["pid_limit"], previous=original):
                            raise ValueError("执行前无法核验宿主机与原容器父级的 PID 余量")
            if identities != calibration_devices(original, plan["gpu_ids"]):
                raise ValueError("当前物理 GPU 与批准时的设备身份不同")
        devices = [g for g in observation["gpus"] if g["index"] in plan["gpu_ids"]]
        capacity = hybrid_capacity(model, plan["serving"]["context_length"], plan["workload"]["concurrency"][0])
        if (not capacity or model["manifest_digest"] != capacity["model_manifest_sha256"]
                or not _compatible_image(image, {**observation, "gpus": devices}, model["manifest"]["config"], model["manifest_digest"])
                or image_import_checks(image, model, require_collector=True)
                or plan["serving"]["attention_backend"] != image["stack_recipe"]["attention_backends"][0]
                or len(devices) > 1 and "tensor_parallel" not in image["stack_recipe"]["capabilities"]):
            raise ValueError("校准与当前混合注意力模型、镜像或采集能力不匹配")
        static = calibration_static_mib(model, capacity, len(devices))
        fraction = plan["serving"]["mem_fraction_static"]
        minimum_free_mib = math.ceil(max(static / fraction, 2048 / (1 - fraction)))
        for gpu in devices:
            free = gpu.get("free_mib")
            if (type(free) not in (int, float) or not math.isfinite(free)
                    or not minimum_free_mib <= free <= gpu["total_mib"]):
                raise ValueError("校准设备不匹配或各 rank 的已知显存下界与动态余量不足")
        check_cpu_affinity(limits, observation.get("cpu"))
        check_host_capacity(observation, limits, executor["root"])
        return minimum_free_mib

    def calibration_review(self, server, plan, limits, assets, observation, evidence, *, owner=False, session_id=None, task_id=None):
        from .asset_service import AssetService
        from .deployment_advice import single_node_candidates
        from .deployment_history import apply_calibration_history
        from .distributed_contracts import DistributedReadiness
        from .fleet_transport import worker_current
        from .node_authority import current_node_check

        if task_id is None:
            self.fresh(server, observation)
        if (observation["digest"] != evidence["observation_digest"]
                or digest({k: v for k, v in observation.items() if k != "digest"}) != observation["digest"]):
            raise ValueError("推荐依据已变化，请重新观测并生成校准建议")
        fleet = AssetService(self.root)
        executor = fleet.executor(server["id"])
        if not worker_current(executor) or not current_node_check(server, executor, self.clock()):
            raise ValueError("校准执行器或节点核验已过期")
        reference = evidence.get("calibration")
        self.check_calibration_capacity(server, plan, limits, assets, observation, executor, task_id=task_id, trial=bool(reference))
        for kind, item in (("model", assets["model"]), ("image", assets["image"])):
            registered = fleet.asset(item["id"])
            if (registered["kind"] != kind or registered["server_id"] != server["id"] or registered["status"] != "ready"
                    or registered.get("operation_id") or registered["revision"] != item.get("fleet_asset_revision")):
                raise ValueError("校准需要已核验且未被其他操作占用的已登记模型和镜像")
        with self.store.db() as db:
            locks = {key for key, holder in db.execute("SELECT resource,task_id FROM locks") if holder != task_id}
        busy = {p["gpu_uuid"] for p in observation["gpu_processes"]}
        available = [g["index"] for g in observation["gpus"] if g["index"] in server["policy"]["approvable_gpu_ids"]
                     and g["uuid"] not in busy and f"{server['id']}:gpu:{g['index']}" not in locks]
        model = {**assets["model"], "basis": "current", "revision": assets["model"]["fleet_asset_revision"]}
        request = DistributedReadiness(model_asset=model["id"], context_length=plan["serving"]["context_length"],
                                      concurrency=plan["workload"]["concurrency"][0],
                                      single_node_gpu_count=len(plan["gpu_ids"]) if evidence.get("single_node_host_limits") or evidence.get("single_node_pid_limit") else None,
                                      single_node_pid_limit=evidence.get("single_node_pid_limit"),
                                      single_node_host_limits=evidence.get("single_node_host_limits"),
                                      input_tokens=evidence.get("input_tokens"), output_tokens=evidence.get("output_tokens"))
        row = {"next_checks": [], "model_assets": [model], "idle_authorized_gpu_ids": available}
        _, _, targets = single_node_candidates(request, server, row, observation, executor,
                                               {model["id"]: model}, [assets["image"]], executor["root"])
        target = next((t for t in targets if t["gpu_ids"] == plan["gpu_ids"] and t.get("proposal_template")), None)
        template = target["proposal_template"] if target else None
        trial = None
        if target and (reference or evidence.get("calibration_failure") or evidence.get("calibration_replay")):
            with self.store.db() as db:
                db.execute("BEGIN")
                try:
                    trial = apply_calibration_history(self, db, target, observation, executor, model, assets["image"], owner, session_id,
                                                      limits.get("pid_limit") if evidence.get("pid_limit_failure") else None, task_id,
                                                      ttft_slo_ms=plan.get("ttft_slo_ms"))
                except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError) as error:
                    raise ValueError("校准原件或其授权已变化，请重新生成建议") from error
            template = target.get("proposal_template")
        if reference and target:
            template = trial["proposal_template"] if trial else None
        if (not template or evidence != template["recommendation_evidence"] or limits != template["limits"]
                or {**plan, "authorization_id": None} != InfraPlan.model_validate(template["plan"]).model_dump()):
            raise ValueError("校准方案、资源限额或执行器与当前推荐依据不匹配，请重新生成建议")
        return trial if reference else None

    def trial_launch_devices(self, task, grant, observation, executor):
        from .deployment_comparison import approved_environment

        plan = task["plan"]
        server = self.registry.get(plan["machine_id"])
        with self.store.db() as db:
            assets, limits, previous = approved_environment(db, task["id"], plan, self.clock())
            proposal = json.loads(db.execute("SELECT data FROM resource_proposals WHERE id=?", (grant["proposal_id"],)).fetchone()[0])
        self.within_policy(server, plan, limits, observation)
        trial = self.calibration_review(server, plan, limits, assets, previous, proposal["recommendation_evidence"],
                                        owner=True, task_id=task["id"])
        self.check_calibration_capacity(server, plan, limits, assets, observation, executor, task_id=task["id"], trial=True)
        cards = {gpu["index"]: gpu for gpu in observation["gpus"]}
        if any(cards[i]["free_mib"] < floor for i, floor in zip(plan["gpu_ids"], trial["required_free_mib"], strict=True)):
            raise ValueError("当前设备剩余显存低于校准试跑所需余量")
        return {"gpu_uuids": [cards[i]["uuid"] for i in plan["gpu_ids"]], "min_free_mib": trial["required_free_mib"],
                "boot_id": executor["probe"]["boot_id"]}

    def propose(self, args, session_id, *, owner=False):
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,120}", session_id):
            raise ValueError("资源方案必须绑定官方根会话")
        with self.store.db() as db:
            previous = db.execute(
                "SELECT root_session,data FROM resource_proposals WHERE request_id=?",
                (args.get("request_id") if isinstance(args.get("request_id"), str) else None,),
            ).fetchone()
        saved = json.loads(previous["data"]) if previous else None
        if previous and previous["root_session"] != session_id:
            raise ValueError("资源请求ID冲突或跨会话使用")
        supplied_plan = args.get("plan")
        if isinstance(supplied_plan, dict) and supplied_plan.get("kind") == "capacity_calibration":
            request = ResourceProposal.model_validate(args)
        else:
            request = ResourceProposal.model_validate({**args, "plan": self.assets.place_plan(
                supplied_plan, saved["plan"] if saved else None)})
        payload = request.model_dump()
        if request.recommendation_evidence is None:
            # Existing request digests were calculated before this optional field existed.
            del payload["recommendation_evidence"]
        else:
            payload["recommendation_evidence"] = request.recommendation_evidence.model_dump(exclude_none=True)
        if (payload.get("recommendation_evidence") or {}).get("calibration_replay") and owner is not True:
            raise ValueError("采集器复测需要 Owner 单独提交")
        if previous:
            for key in ("memory_gib", "disk_gib"):
                if payload["limits"][key] == saved["limits"][key]:
                    payload["limits"][key] = saved["limits"][key]
            if saved["request_digest"] != digest(payload):
                raise ValueError("资源请求ID冲突或跨会话使用")
            return saved
        if self.store.binding(session_id):
            raise ValueError("当前会话已有任务，资源方案请使用新会话")
        from .build_service import BuildService

        if BuildService(self.root).bound(session_id):
            raise ValueError("当前会话已有源码任务，请使用新会话")
        plan, limits = payload["plan"], payload["limits"]
        server = self.registry.get(plan["machine_id"])
        observation = self.latest(server["id"])
        self.fresh(server, observation)
        evidence = payload.get("recommendation_evidence")
        pid_comparison = bool((evidence or {}).get("pid_limit_failure"))
        if pid_comparison and owner is not True:
            raise ValueError("一次性 PID 配额对照需要 Owner 明确提交")
        self.within_policy(server, plan, limits, observation, pid_comparison=pid_comparison,
                           requested_host=(evidence or {}).get("single_node_host_limits"))
        frozen = self.snapshot_assets(plan)
        selected = limits.get("pid_limit")
        automatic = (evidence and (evidence.get("calibration") or evidence.get("pid_limit_failure")
                     or selected is not None and selected < 512 and selected == server["policy"].get("max_pid_limit")))
        if (selected is not None and not (evidence or {}).get("single_node_pid_limit") and not automatic
                and server["connection"]["transport"] != "local"):
            binding = deployment_pid_binding(observation.get("pid_headroom"), selected, (observation.get("identity") or {}).get("machine_fingerprint"))
            if not binding or observation.get("deployment_pid_observed") is not True:
                raise ValueError("申请单机 PID 配额前，请刷新宿主机与 Docker 父级的 PID 余量")
            evidence = {**(evidence or {"model_manifest_sha256": frozen["model"]["manifest_digest"], "image_digest": frozen["image"]["digest"],
                                       "observation_digest": observation["digest"]}),
                        "single_node_pid_limit": selected, "pid_parent_sha256": digest(binding)}
        self.check_pid_parent(server, observation, evidence)
        if evidence:
            current = {"model_manifest_sha256": frozen["model"].get("manifest_digest"),
                       "image_digest": frozen["image"].get("digest"), "observation_digest": observation["digest"],
                       "model_revision": frozen["model"].get("fleet_asset_revision"),
                       "image_revision": frozen["image"].get("fleet_asset_revision")}
            changed = [key for key, value in evidence.items() if key in current and (type(current[key]) is not type(value) or current[key] != value)]
            if changed:
                raise ValueError("推荐依据已变化，请重新生成部署建议：" + "、".join(changed))
        trial = (evidence or {}).get("calibration")
        capacity = {}
        if plan["kind"] == "capacity_calibration" or trial:
            self.calibration_review(server, plan, limits, frozen, observation, evidence, owner=owner, session_id=session_id)
        else:
            capacity = self.check_deployment_capacity(server, observation, plan, limits, frozen)
        scope = {
            "plan": plan,
            "limits": limits,
            "server_id": server["id"],
            "server_revision": server["revision"],
            "policy_revision": server["policy_revision"],
            "observation_id": observation["id"],
            "observation_digest": observation["digest"],
            "assets": frozen,
            "root_session": session_id,
        }
        if evidence:
            scope["recommendation_evidence"] = evidence
        if "pipeline_memory" in capacity:
            scope["pipeline_memory"] = capacity["pipeline_memory"]
        if "mla_pcp_capacity" in capacity:
            scope.update(mla_pcp_capacity=capacity["mla_pcp_capacity"], mla_pcp_placement=observed_pcp_placement(observation, plan))
        scope["capacity_rule"] = capacity_rule(plan["kind"], trial, frozen["image"].get("engine", "sglang"),
                                               mla_pcp=uses_mla_pcp(frozen["image"], plan["serving"]))
        value = {
            "id": uuid.uuid4().hex,
            **scope,
            "digest": digest(scope),
            "reason": request.reason,
            "request_digest": digest(payload),
            "status": "pending",
            "decision": None,
            "created_at": self.clock(),
            "review_expires_at": observation["received_at"] + 600,
            "grant_id": None,
            "task_id": None,
        }
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            concurrent = db.execute("SELECT root_session,data FROM resource_proposals WHERE request_id=?",
                                    (request.request_id,)).fetchone()
            if concurrent:
                stored = json.loads(concurrent["data"])
                if concurrent["root_session"] == session_id and stored["request_digest"] == value["request_digest"]:
                    return stored
                raise ValueError("资源请求ID冲突或跨会话使用")
            if any(frozen[k].get("server_id") for k in ("model", "image")):
                with self.registry.db() as registry:
                    from .asset_service import AssetService

                    for asset in (plan["model_asset"], plan["image_asset"]):
                        AssetService.require_available_registration(registry, "asset", asset)
            if db.execute(
                "SELECT 1 FROM resource_proposals WHERE root_session=? AND json_extract(data,'$.status') IN ('pending','approved','activated')",
                (session_id,),
            ).fetchone():
                raise ValueError("该会话已有资源方案；审阅原方案或使用新会话")
            db.execute(
                "INSERT INTO resource_proposals VALUES(?,?,?,?)",
                (value["id"], request.request_id, session_id, json.dumps(value)),
            )
            self.audit(
                server["id"],
                "proposed",
                {"proposal_id": value["id"], "digest": value["digest"], "root_session": session_id},
                db,
            )
        return value

    def proposal(self, args, session_id="", owner=False, db=None):
        request = ProposalTarget.model_validate(args)
        if db is None:
            with self.store.db() as connection:
                return self.proposal(args, session_id, owner, connection)
        row = db.execute(
            "SELECT root_session,data FROM resource_proposals WHERE id=?", (request.proposal_id,)
        ).fetchone()
        if not row or (not owner and row["root_session"] != session_id):
            raise ValueError("资源方案不存在或属于其他会话")
        value = json.loads(row["data"])
        if value["digest"] != request.expected_digest:
            raise ValueError("资源方案摘要不匹配，请重新审阅")
        return value

    def check_deployment_capacity(self, server, observation, plan, limits, assets):
        root = self.root
        pcp = uses_mla_pcp(assets["image"], plan["serving"])
        if server["connection"]["transport"] != "local" or pcp:
            from .asset_service import AssetService
            from .fleet_transport import worker_current

            executor = AssetService(self.root).executor(server["id"])
            if not worker_current(executor):
                raise ValueError("节点执行器版本需更新；先在空闲状态重新核验并准备")
            if pcp and executor.get("machine_identity") != (observation.get("identity") or {}).get("machine_fingerprint"):
                raise ValueError("MLA PCP 整机观测与已登记执行节点不符")
            root = executor["root"]
        check_gpu_occupancy(observation, plan["gpu_ids"], allow_shared=server["policy"].get("gpu_sharing") == "shared")
        check_selected_devices(observation, plan["gpu_ids"], assets["image"])
        return check_capacity(observation, plan, limits, assets["model"], root, assets["image"].get("engine", "sglang"),
                              image=assets["image"])

    def recheck(self, value):
        server = self.registry.get(value["server_id"])
        calibration = value["plan"]["kind"] == "capacity_calibration"
        trial = (value.get("recommendation_evidence") or {}).get("calibration")
        image = value["assets"]["image"]
        if value.get("capacity_rule") != capacity_rule(value["plan"]["kind"], trial, image.get("engine", "sglang"),
                                                       mla_pcp=uses_mla_pcp(image, value["plan"]["serving"])):
            raise ValueError("容量预检规则已变化，请重新观测和制定方案")
        if digest({k: value[k] for k in PROPOSAL_SCOPE_FIELDS if k in value}) != value["digest"]:
            raise ValueError("资源方案摘要不符，请重新审阅配额")
        if (
            server["revision"] != value["server_revision"]
            or server["policy_revision"] != value["policy_revision"]
        ):
            raise ValueError("权限或连接版本已变化，旧批准不能继续使用")
        if self.clock() > value["review_expires_at"]:
            raise ValueError("方案审阅已过期，请重新观测和制定方案")
        current = self.latest(server["id"])
        self.fresh(server, current)
        self.check_pid_parent(server, current, value.get("recommendation_evidence"))
        self.within_policy(server, value["plan"], value["limits"], current,
                           pid_comparison=bool((value.get("recommendation_evidence") or {}).get("pid_limit_failure")),
                           requested_host=(value.get("recommendation_evidence") or {}).get("single_node_host_limits"))
        if self.snapshot_assets(value["plan"]) != value["assets"]:
            raise ValueError("模型或引擎登记已变化，需重新制定方案")
        if calibration or trial:
            self.calibration_review(server, value["plan"], value["limits"], value["assets"], current,
                                    value["recommendation_evidence"], owner=True, task_id=value.get("task_id") if value["status"] == "activated" else None)
        else:
            if current["id"] != value["observation_id"]:
                with self.store.db() as db:
                    row = db.execute("SELECT data FROM resource_observations WHERE id=? AND server_id=?",
                                     (value["observation_id"], server["id"])).fetchone()
                original = json.loads(row[0]) if row else {}
                devices = set(value["plan"]["gpu_ids"])
                def placement(observation):
                    return (observation.get("identity", {}).get("machine_fingerprint"),
                            {card["index"]: (card.get("platform"), card.get("uuid")) for card in observation.get("gpus", [])
                             if card["index"] in devices})
                if digest({k: v for k, v in original.items() if k != "digest"}) != value["observation_digest"] or placement(original) != placement(current):
                    raise ValueError("节点或所选物理设备已变化，请重新制定资源方案")
            capacity = self.check_deployment_capacity(server, current, value["plan"], value["limits"], value["assets"])
            if "pipeline_memory" in value and value["pipeline_memory"] != capacity.get("pipeline_memory"):
                raise ValueError("流水线分段显存预算发生变化，请重新审阅方案")
            if value["capacity_rule"] == VLLM_MLA_PCP_CAPACITY_RULE and (
                    value.get("mla_pcp_capacity") != capacity["mla_pcp_capacity"]
                    or value.get("mla_pcp_placement") != observed_pcp_placement(current, value["plan"])):
                raise ValueError("MLA PCP 的物理 GPU、算力或逐卡容量已变化，请重新审阅方案")
        return server

    def decide(self, args, session_id="", owner=False, source="owner-web"):
        request = ResourceDecision.model_validate(args)
        target = {"proposal_id": request.proposal_id, "expected_digest": request.expected_digest}
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            value = self.proposal(target, session_id, owner, db)
            evidence = value.get("recommendation_evidence") or {}
            if evidence.get("calibration_replay") and (owner is not True or source != "owner-web"):
                raise ValueError("采集器复测需要 Owner 独立审批")
            if evidence.get("pid_limit_failure") and (owner is not True or source != "owner-web"):
                raise ValueError("一次性 PID 配额对照需要 Owner 独立审批")
            if value["decision"]:
                if value["decision"] != request.decision:
                    raise ValueError("此方案已有最终审批结果，不能覆盖")
                return value
            if request.decision == "allowed-once":
                self.recheck(value)
            value.update(
                decision=request.decision,
                status="approved" if request.decision == "allowed-once" else "denied",
                decided_at=self.clock(),
                decision_source=source,
            )
            db.execute(
                "UPDATE resource_proposals SET data=? WHERE id=?", (json.dumps(value), value["id"])
            )
            self.audit(
                value["server_id"],
                "decided",
                {
                    "proposal_id": value["id"],
                    "digest": value["digest"],
                    "decision": request.decision,
                    "source": source,
                    "root_session": value["root_session"],
                },
                db,
            )
        return value

    def activate(self, args, session_id="", owner=False):
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            value = self.proposal(args, session_id, owner, db)
            replay = (value.get("recommendation_evidence") or {}).get("calibration_replay")
            if replay and (owner is not True or value.get("decision_source") != "owner-web"):
                raise ValueError("采集器复测需要 Owner 独立审批")
            if value["status"] == "activated":
                task_id = value["task_id"]
            else:
                if value["status"] != "approved" or value["decision"] != "allowed-once":
                    raise ValueError("此方案未获一次性批准")
                if replay:
                    from .deployment_history import calibration_replay_history

                    evidence = value["recommendation_evidence"]
                    after, blocker = calibration_replay_history(self, db, replay, evidence["collector_sha256"])
                    if blocker == "review_pending_collector_replay":
                        raise ValueError("此前的采集器复测尚未确认回收")
                    if blocker or after != evidence.get("calibration_replay_after"):
                        raise ValueError("原校准已经绑定一项采集器复测")
                pid_source = (value.get("recommendation_evidence") or {}).get("pid_limit_failure")
                if pid_source:
                    if owner is not True or value.get("decision_source") != "owner-web":
                        raise ValueError("一次性 PID 配额对照需要 Owner 已批准的原方案")
                    if db.execute("""SELECT 1 FROM resource_proposals p JOIN resource_grants g ON g.proposal_id=p.id
                        WHERE json_extract(p.data,'$.recommendation_evidence.pid_limit_failure.task_id')=?
                        AND json_extract(p.data,'$.recommendation_evidence.pid_limit_failure.job_id')=? LIMIT 1""",
                                  (pid_source["task_id"], pid_source["job_id"])).fetchone():
                        raise ValueError("原失败作业已经绑定一次 PID 配额对照，请核对该任务")
                server = self.recheck(value)
                if db.execute(
                    "SELECT 1 FROM bindings WHERE session_id=?", (value["root_session"],)
                ).fetchone():
                    raise ValueError("根会话已经绑定其他任务")
                grant_id = uuid.uuid4().hex
                plan = {**value["plan"], "authorization_id": grant_id}
                request = CreateTask(
                    request_id="resource-" + value["id"], plan=InfraPlan.model_validate(plan)
                )
                task_id = self.store.create_record(db, request)
                row = db.execute("SELECT state FROM tasks WHERE id=?", (task_id,)).fetchone()
                state = {**json.loads(row[0]), "session_id": value["root_session"]}
                db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), task_id))
                db.execute(
                    "INSERT INTO bindings VALUES(?,?,?)",
                    (value["root_session"], task_id, "planning"),
                )
                grant = {
                    "id": grant_id,
                    "proposal_id": value["id"],
                    "task_id": task_id,
                    "root_session": value["root_session"],
                    "plan_digest": digest(value["plan"]),
                    "server_id": server["id"],
                    "server_revision": server["revision"],
                    "policy_revision": server["policy_revision"],
                    "assets_digest": digest(value["assets"]),
                    "limits": value["limits"],
                    "expires_at": self.clock() + value["limits"]["duration_seconds"],
                    "source_edit": value.get("capacity_rule") not in {CALIBRATION_CAPACITY_RULE, CALIBRATED_TRIAL_RULE} and server["policy"]["allow_source_edit"],
                    "revoked": False,
                }
                if (value.get("recommendation_evidence") or {}).get("single_node_pid_limit"):
                    observed = db.execute("SELECT data FROM resource_observations WHERE id=? AND server_id=?",
                                          (value["observation_id"], server["id"])).fetchone()
                    grant["deployment_pid_binding"] = self.check_pid_parent(server, json.loads(observed[0]), value["recommendation_evidence"])
                if "mla_pcp_placement" in value:
                    grant["mla_pcp_placement"] = value["mla_pcp_placement"]
                    grant["mla_pcp_min_instance_mib"] = value["mla_pcp_capacity"]["planning_instance_mib_per_rank"]
                if replay:
                    grant["calibration_replay_sha256"] = digest([replay, evidence["collector_sha256"], after])
                if pid_source:
                    grant["pid_limit_failure_sha256"] = digest(pid_source)
                    grant["pid_limit_failure_task_id"] = pid_source["task_id"]
                db.execute(
                    "INSERT INTO resource_grants VALUES(?,?,?,?)",
                    (grant_id, value["id"], task_id, json.dumps(grant)),
                )
                value.update(status="activated", grant_id=grant_id, task_id=task_id)
                db.execute(
                    "UPDATE resource_proposals SET data=? WHERE id=?",
                    (json.dumps(value), value["id"]),
                )
                self.audit(
                    server["id"],
                    "task_authorized",
                    {
                        "proposal_id": value["id"],
                        "grant_id": grant_id,
                        "task_id": task_id,
                        "expires_at": grant["expires_at"],
                    },
                    db,
                )
        task = self.store.get(task_id)
        self.store.sync(task)
        return {
            **self.infra.view(task),
            "requires_start": task["state"]["status"] == "draft",
            "sessionId": value["root_session"],
        }

    def check_task(self, task, action, candidate=None, *, consumer_plan=None):
        # Cleanup remains possible after denial/revocation/expiry, but engines
        # still verify exact ownership before stopping anything.
        if action == "stop":
            return None
        plan = task["plan"]
        calibration = plan["kind"] == "capacity_calibration"
        if calibration:
            if action not in {"execute", "validate", "start", "calibrate"} or not plan.get("authorization_id"):
                raise ValueError("容量校准只允许一次获批的独立校准作业")
            if ((action == "calibrate" and candidate is None)
                    or candidate is not None and (candidate.get("id") != "c1" or candidate.get("serving") != plan["serving"]
                                                 or task["state"]["candidates"] != [candidate])):
                raise ValueError("校准候选与获批的固定参数不匹配")
        elif action == "calibrate":
            raise ValueError("校准作业需要专用的一次性批准")
        server = self.registry.get(plan["machine_id"])
        if not server["enabled"] or server["policy"]["mode"] != "review":
            raise ValueError("当前服务器权限不允许执行")
        # Baseline GPU grants must obey the same operation switches as newly
        # reviewed grants. Stopping an owned service remains possible above.
        from .node_authority import require_operation

        require_operation(server, "inference")
        require_operation(server, "containers")
        grant_id = plan.get("authorization_id")
        if candidate:
            checked_page_size(candidate["serving"], plan["serving"].get("page_size"), "sglang")
            if candidate["serving"].get("prefill_token_budget") != plan["serving"].get("prefill_token_budget"):
                raise ValueError("Prefill token budget differs from reviewed deployment")
            if candidate["serving"].get("parallel") != plan["serving"].get("parallel"):
                raise ValueError("候选并行布局与原任务不符，请审阅新的部署方案")
            if candidate["serving"].get("weight_load_mode") != plan["serving"].get("weight_load_mode"):
                raise ValueError("候选权重加载方式与获批方案不符")
        if not grant_id:
            requested = plan["serving"]["mem_fraction_static"]
            if candidate:
                requested = max(requested, candidate["serving"].get("mem_fraction_static", requested))
            if requested > DEFAULT_DEPLOYMENT_MEMORY_LIMIT:
                raise ValueError("提高单机部署显存比例需要独立资源审批")
            if requested > deployment_memory_limit(server["policy"]):
                raise ValueError("单机部署显存比例超过节点所有者上限")
            if (plan["serving"].get("parallel") or {}).get("prefill_context_parallel_size", 1) > 1 and uses_mla_pcp(
                    self.snapshot_assets(plan)["image"], plan["serving"]):
                raise ValueError("MLA PCP 需要独立资源审批绑定两张物理 GPU 和算力")
            if plan["serving"].get("prefill_token_budget") is not None:
                raise ValueError("Prefill token budget trials require an independently approved resource proposal")
            if not set(plan["gpu_ids"]).issubset(server["baseline_gpu_ids"]):
                raise ValueError("此任务需要绑定资源审批，不能扩大原执行配额")
            if pid_budget(None) > pid_budget(server["policy"].get("max_pid_limit")):
                raise ValueError("默认容器 pid_limit 超过所有者上限，请申请有界任务配额")
            cpu_cores = min(4, server["policy"]["max_cpu_cores"])
            planned = jit_compile_jobs(plan["serving"], cpu_cores)
            if candidate:
                requested = jit_compile_jobs(candidate["serving"], cpu_cores)
                if planned is not None and requested != planned:
                    raise ValueError("候选的 JIT 编译并发与任务方案不符")
            if action == "source_write" and not server["policy"]["allow_source_edit"]:
                raise ValueError("所有者已关闭源码修改权限")
            return None
        with self.store.db() as db:
            row = db.execute(
                "SELECT g.data, json_extract(p.data,'$.limits'), json_extract(p.data,'$.recommendation_evidence.executor_binding_sha256'), "
                "json_extract(p.data,'$.recommendation_evidence.calibration'), json_extract(p.data,'$.recommendation_evidence.pid_limit_failure'), "
                "json_extract(p.data,'$.decision_source'), json_extract(p.data,'$.recommendation_evidence.pid_parent_sha256'), "
                "json_extract(p.data,'$.recommendation_evidence.calibration_replay'), json_extract(p.data,'$.recommendation_evidence.collector_sha256'), "
                "json_extract(p.data,'$.recommendation_evidence.calibration_replay_after') "
                "FROM resource_grants g "
                "LEFT JOIN resource_proposals p ON p.id=g.proposal_id WHERE g.id=?", (grant_id,)
            ).fetchone()
        if not row:
            raise ValueError("任务授权不存在")
        grant = json.loads(row[0])
        if row[1] is None or digest(grant["limits"]) != digest(json.loads(row[1])):
            raise ValueError("授权的资源配额与获批方案不符")
        if row[7] is not None or "calibration_replay_sha256" in grant:
            if not row[7] or row[5] != "owner-web" or digest([json.loads(row[7]), row[8], json.loads(row[9]) if row[9] else None]) != grant.get("calibration_replay_sha256"):
                raise ValueError("采集器复测来源与 Owner 批准的回执不符")
        if (row[6] is not None or "deployment_pid_binding" in grant) and digest(grant.get("deployment_pid_binding")) != row[6]:
            raise ValueError("授权绑定的 Docker 父级与获批方案不符")
        frozen_plan = {**plan, "authorization_id": None}
        if (
            grant["task_id"] != task["id"]
            or grant["root_session"] != task["state"]["session_id"]
            or grant["plan_digest"] != digest(frozen_plan)
        ):
            raise ValueError("授权绑定的任务、会话或方案已变化")
        if grant["revoked"] or self.clock() >= grant["expires_at"]:
            raise ValueError("任务授权已撤销或到期；仍可清理自有服务")
        if (
            server["revision"] != grant["server_revision"]
            or server["policy_revision"] != grant["policy_revision"]
        ):
            raise ValueError("服务器权限版本变化，旧任务授权已失效")
        assets = self.snapshot_assets(plan)
        if digest(assets) != grant["assets_digest"]:
            raise ValueError("授权绑定的模型或引擎已变化")
        if uses_mla_pcp(assets["image"], plan["serving"]):
            from .deployment_comparison import approved_environment

            with self.store.db() as db:
                approved_environment(db, task["id"], plan, self.clock())
            current = self.latest(server["id"])
            if grant["mla_pcp_placement"] != observed_pcp_placement(current, plan):
                raise ValueError("MLA PCP 授权与当前物理 GPU 或算力不符，请重新审阅")
            if candidate:
                if not layout_observer_available(assets["image"], candidate["serving"]):
                    raise ValueError("MLA PCP 候选与获批的 eager FlashMLA 配方不符")
                for card in current["gpus"]:
                    if card["index"] in plan["gpu_ids"]:
                        total = card.get("total_mib")
                        check_pcp_instance_budget(grant["mla_pcp_min_instance_mib"], candidate["serving"]["mem_fraction_static"], total, total)
        if calibration or row[3]:
            from .asset_service import AssetService
            from .deployment_advice import calibration_binding

            approved_binding = row[2]
            if not approved_binding or calibration_binding(AssetService(self.root).executor(server["id"])) != approved_binding:
                raise ValueError("授权绑定的校准执行器已变化")
            if action == "start":
                with self.store.db() as db:
                    proposal = db.execute("SELECT data FROM resource_proposals WHERE id=?", (grant["proposal_id"],)).fetchone()
                self.recheck(json.loads(proposal[0]))
            if row[3]:
                from .service import DEFAULT_ADAPTER

                grant["calibration"] = json.loads(row[3])
                if candidate and candidate["serving"] != plan["serving"]:
                    raise ValueError("校准试跑必须使用原固定推理参数")
                if candidate and "source_sha256" in candidate and (candidate.get("engine_source") or
                        candidate["source_sha256"] != hashlib.sha256(DEFAULT_ADAPTER.encode()).hexdigest()):
                    raise ValueError("校准试跑必须使用登记的默认适配器")
                if consumer_plan and action in {"test", "rollback"} and any(
                        consumer_plan[k] != plan[k] for k in ("workload", "ttft_slo_ms", "performance_required")):
                    raise ValueError("校准试跑仅批准原请求负载")
        pid_comparison = row[4] is not None
        if pid_comparison or grant.get("pid_limit_failure_sha256"):
            source = json.loads(row[4]) if pid_comparison else {}
            if (not source or row[5] != "owner-web" or grant.get("pid_limit_failure_sha256") != digest(source)
                    or grant.get("pid_limit_failure_task_id") != source["task_id"]):
                raise ValueError("一次性 PID 配额与原授权不匹配")
        self.within_policy(server, plan, grant["limits"], pid_comparison=pid_comparison)
        if action == "source_write" and not grant["source_edit"]:
            raise ValueError("此授权不允许源码修改")
        if candidate:
            serving = candidate["serving"]
            if serving.get("jit_compile_jobs") != plan["serving"].get("jit_compile_jobs"):
                raise ValueError("候选的 JIT 编译并发与获批方案不符")
            for key in ("context_length", "mem_fraction_static", "max_new_tokens"):
                if serving[key] > plan["serving"][key]:
                    raise ValueError("候选超出获批方案：" + key)
            for key in ("max_running_requests", "chunked_prefill_size"):
                ceiling = plan["serving"].get(key)
                if ceiling is not None and (serving.get(key) is None or serving[key] > ceiling):
                    raise ValueError("候选超出获批调度上限：" + key)
        return grant

    def execution_limits(self, task, grant=None):
        if grant:
            return grant["limits"]
        policy = self.registry.get(task["plan"]["machine_id"])["policy"]
        return {
            "cpu_cores": min(4, policy["max_cpu_cores"]),
            "memory_gib": min(16, policy["max_memory_gib"]),
            "disk_gib": min(5, policy["max_disk_gib"]),
        }

    def check_usage(self, task, grant, engine=None):
        if not grant:
            return
        base = self.store.directory(task["id"])
        used = sum(p.stat().st_size for p in base.rglob("*") if p.is_file() and not p.is_symlink())
        if used > grant["limits"]["disk_gib"] * 1024**3:
            raise ValueError("任务自有工作区磁盘配额已超限")
        if engine and hasattr(engine, "resource_usage"):
            usage = engine.resource_usage()
            if usage.get("rss_bytes", 0) > grant["limits"]["memory_gib"] * 1024**3:
                raise ValueError("任务自有进程组内存配额已超限")

    def validate_plan(self, plan):
        with self.store.db() as db:
            row = db.execute(
                "SELECT task_id FROM resource_grants WHERE id=?", (plan.authorization_id,)
            ).fetchone()
        if not row:
            raise ValueError("任务授权不存在")
        task = self.store.get(row[0])
        if InfraPlan.model_validate(task["plan"]).model_dump() != plan.model_dump():
            raise ValueError("该授权不能借用于其他方案")
        return self.check_task(task, "validate")

    def revoke(self, args):
        request = RevokeGrant.model_validate(args)
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT data FROM resource_grants WHERE id=?", (request.grant_id,)
            ).fetchone()
            if not row:
                raise ValueError("授权不存在")
            grant = json.loads(row[0])
            grant.update(revoked=True, revoked_at=self.clock())
            db.execute(
                "UPDATE resource_grants SET data=? WHERE id=?",
                (json.dumps(grant), request.grant_id),
            )
            self.audit(
                grant["server_id"],
                "revoked",
                {"grant_id": request.grant_id, "task_id": grant["task_id"]},
                db,
            )
        return grant

    def dispatch(self, endpoint, session_id, role, args):
        owner = role == "owner"
        if (
            endpoint
            in {
                "resource-save",
                "resource-policy",
                "resource-secret",
                "resource-trust",
                "resource-test",
                "resource-decision",
                "resource-revoke",
            }
            and not owner
        ):
            raise ValueError("资源配置、凭据和审批决定只允许所有者操作")
        if endpoint == "resource-catalog":
            return self.catalog(session_id, owner)
        if endpoint == "resource-observe":
            return self.observe(args, owner=owner)
        if endpoint == "resource-assess":
            return self.assessment(args)
        if endpoint == "resource-save":
            value = self.registry.save(args)
        elif endpoint == "resource-policy":
            value = self.registry.policy(args)
        elif endpoint == "resource-trust":
            value = self.registry.trust(args)
        elif endpoint == "resource-secret":
            return ResourceVault(self.root).put(args)
        elif endpoint == "resource-test":
            server = self.registry.get(ObserveRequest.model_validate(args).server_id)
            value = self.registry.connection_result(
                server["id"], server["revision"], self.transport.test(server)
            )
            self.audit(server["id"], "connection_tested", value)
            return value
        elif endpoint == "resource-propose":
            return self.propose(args, session_id, owner=owner)
        elif endpoint == "resource-review":
            return self.proposal(args, session_id, owner)
        elif endpoint == "resource-decision":
            return self.decide(args, session_id, True)
        elif endpoint == "resource-native-decision":
            if role != "native-approval":
                raise ValueError("此决定只能由官方审批桥提交")
            return self.decide(args, session_id, False, "native-approval")
        elif endpoint == "resource-execute":
            return self.activate(args, session_id, owner)
        elif endpoint == "resource-revoke":
            return self.revoke(args)
        else:
            raise ValueError("未知资源操作")
        self.audit(
            value["id"],
            endpoint,
            {"revision": value["revision"], "policy_revision": value["policy_revision"]},
        )
        return value
