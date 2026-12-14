import hashlib
import re
import time
from pathlib import Path

from .distributed_preparation import missing_help_flags
from .distributed_recipes import render_commands
from .distributed_recovery import DistributedRecoveryAdapter
from .fleet_contracts import require_shared_backend
from .node_authority import require_operation
from .pd_site_check import ssh_route_status
from .ray_online import CHAT, TEXT, engine_request_id
from .store import digest


def source(name):
    return Path(__file__).with_name(name + ".py").read_text(encoding="utf-8")


def source_digests(*, online=False):
    names = ["ray_node", "ray_bootstrap", "ray_worker_probe", "ray_site", "vllm_compat"]
    if online:
        names.extend(["ray_online", "inference_stream"])
    return {name: hashlib.sha256(source(name).encode()).hexdigest() for name in names}


def native_cuda_image(image):
    environment = (image or {}).get("environment") or {}
    return bool(image and image.get("platform") == "cuda" and image.get("engine") == "vllm"
                and environment.get("packages", {}).get("vllm") == "0.10.2"
                and all(environment.get("modules", {}).get(module) is True for module in ("vllm", "ray"))
                and all(environment.get("cli_checks", {}).get(command) is True for command in ("ray_start_help", "vllm_server_help"))
                and not environment.get("runtime_packages_sha256") and not environment.get("python_path"))


def site_issues(plan, image, server, node, observation):
    problems = []
    environment = (image or {}).get("environment") or {}
    if not native_cuda_image(image):
        problems.append("受管 Ray 首版需要已核验的原生 CUDA vLLM 0.10.2 镜像")
    if missing_help_flags(environment, "vllm_server_help", render_commands(plan.model_dump())["serve"]) != []:
        problems.append("请用 vllm_parallel 核验镜像的 V1 Worker、请求标识及服务参数")
    if ssh_route_status(server.get("connection", {})) != "pinned":
        problems.append("受管 Ray 需要已固定主机指纹的 SSH 连接")
    if node.limits.memory_gib < 4 or node.limits.cpu_cores < 2 or (server["policy"].get("max_pid_limit") or 512) < 512:
        problems.append("受管 Ray 每节点需要至少 4 GiB 内存、2 CPU 和 512 个容器 PID")
    gpus = [row for row in (observation or {}).get("gpus", []) if row.get("index") in node.gpu_ids]
    if len(gpus) != 1 or not re.fullmatch("GPU-[a-fA-F0-9-]{36}", str(gpus[0].get("uuid"))):
        problems.append("受管 Ray 需要每台节点已观测的物理 CUDA 卡 UUID")
    return problems


class RaySiteAdapter(DistributedRecoveryAdapter):
    def exchange(self, server, executor, payload, timeout=50):
        return self.transport.exchange(server, ["python3", "-I", "-B", "-c", source("ray_node"),
                                               executor["root"], executor["probe"]["worker_sha256"]], payload, timeout=timeout)

    def observe_binding(self, plan, node, row):
        server = self.registry.get(node["server_id"])
        executor = self.assets.executor(node["server_id"])
        require_shared_backend(executor)
        if (digest(executor) != row["executor_digest"] or server["revision"] != row["server_revision"]
                or ssh_route_status(server["connection"]) != "pinned"):
            raise ValueError("Ray node registration changed before review")
        for operation in ("containers", "inference", "network"):
            require_operation(server, operation)
        result = self.exchange(server, executor, {"action": "inspect", "role": node["role"], "gpu_id": node["gpu_ids"][0],
            "node_identity": row["node_identity"], "site": plan["ray_site"], "members": [n["server_id"] for n in plan["nodes"]],
            **({"online": True, "online_protocol": plan.get("ray_online_protocol", TEXT)} if plan.get("ray_online_serving") else {})})
        if (not isinstance(result, dict) or result.get("gpu_uuid") != row["ray_gpu_uuid"]
                or result.get("network_id") != plan["ray_site"]["network_id"]
                or plan.get("ray_online_serving") and result.get("online_protocol") != plan.get("ray_online_protocol", TEXT)):
            raise ValueError("Ray overlay or physical GPU differs from node observation")
        return {**result, "completion_protocol": 2}

    def preflight(self, task, checked):
        if not checked["ready_for_review"] or any(not n.get("ray_site_binding") for n in checked["nodes"]):
            raise ValueError("The Ray site is missing reviewed network or device identity")

    def online_authority(self, node, row):
        from .distributed_contracts import DistributedNode
        from .distributed_service import authority_for_node

        current = self.registry.get(node["server_id"])
        grant = authority_for_node(current, DistributedNode.model_validate(node))
        if (current["policy_revision"] != row["policy_revision"] or grant["mode"] != "review" or not grant["enabled"]
                or grant["missing_gpu_ids"] or grant["missing_port_roles"] or grant["missing_operations"] or grant["insufficient_limits"]
                or not self.assets.executor(node["server_id"])["enabled"]):
            raise ValueError("Ray online permission changed since review")

    def call(self, task, node, action, **extra):
        server, executor, scope = self._binding(task, node)
        require_shared_backend(executor)
        row = next(r for r in task["review"]["scope"]["nodes"] if r["server_id"] == node["server_id"])
        cleanup = action in {"fence", "settle", "online_cancel", "online_disarm"}
        if not cleanup:
            for op in ("inference", "containers", "network"):
                require_operation(self.registry.get(node["server_id"]), op)
        if action.startswith("online_") and not cleanup:
            self.online_authority(node, row)
        timeout = min(600, max(50, int(task["deadline"] - time.time()))) if action == "launch" else 50
        call_deadline = extra.pop("call_deadline", None)
        if call_deadline is not None:
            timeout = min(10, call_deadline - time.time())
            if timeout <= 0:
                raise TimeoutError("Original Ray request expired")
        return self.exchange(server, executor, {"action": action, "scope": scope, "deadline": task["deadline"],
            "role": node["role"], "gpu_id": node["gpu_ids"][0], "gpu_uuid": row["ray_site_binding"]["gpu_uuid"],
            "node_identity": row["node_identity"], "image_digest": row["image_digest"], "model_digest": row["model_digest"],
            "model_path": row["model_path"], "limits": node["limits"], "site": task["plan"]["ray_site"],
            "members": [n["server_id"] for n in task["plan"]["nodes"]], **extra},
            timeout=timeout)

    def launch(self, task, node):
        plan, role = task["plan"], node["role"]
        commands = render_commands(plan)
        head = next(n for n in plan["nodes"] if n["role"] == "head")
        row = next(r for r in task["review"]["scope"]["nodes"] if r["server_id"] == node["server_id"])
        config = {"binding": {"run_id": task["run_id"], "request_id": task["acceptance_probe_id"],
                      "server_id": node["server_id"], "node_identity": row["node_identity"], "model_digest": row["model_digest"],
                      "image_digest": row["image_digest"], "review_digest": task["review"]["digest"], "gpu_id": node["gpu_ids"][0]},
                  "worker": source("ray_worker_probe"), "deadline": task["deadline"],
                  "gcs": plan["ray_site"]["head_address"] + ":" + str(head["ports"]["gcs"]),
                  "address": plan["ray_site"][role + "_address"], "ray": commands[role],
                  "serve": commands["serve"] if role == "head" else None}
        if plan.get("ray_online_serving"):
            config["online"] = {"version": plan.get("ray_online_protocol", TEXT), "role": role, "model": plan["served_model_name"], "port": head["ports"]["api"],
                                "max_tokens": plan["max_new_tokens"], "max_concurrency": plan["max_concurrency"],
                                "deadline": task["deadline"], "run_id": task["run_id"]}
            config["online_sources"] = {name: source(name) for name in ("ray_online", "inference_stream")}
        return self.call(task, node, "launch", bootstrap=source("ray_bootstrap"), vllm_uuid_compat=source("vllm_compat"), config=config)

    def verify(self, task):
        nodes = task["plan"]["nodes"]
        head = next(n for n in nodes if n["role"] == "head")
        probe = {"port": head["ports"]["api"], "request": task["acceptance_probe_id"], "model": task["plan"]["served_model_name"]}
        if task["plan"].get("ray_online_protocol") == CHAT:
            probe["protocol"] = CHAT
        while time.time() < task["deadline"]:
            health = self.call(task, head, "health", probe=probe)
            if not isinstance(health, dict) or type(health.get("ready")) is not bool:
                raise ValueError("Ray readiness response is invalid")
            if health["ready"] and time.time() < task["deadline"]:
                from .ray_node import completion_receipt

                http = self.call(task, head, "probe", probe=probe)
                if not isinstance(http, dict) or completion_receipt(probe, http.get("completion_response")) != http:
                    raise ValueError("Ray completion response differs from its recorded evidence")
                workers = [row for node in nodes for row in self.call(task, node, "collect")]
                return {"passed": True, "http": http, "ray": {"workers": workers}, "run_id": task["run_id"],
                        "review_digest": task["review"]["digest"]}
            time.sleep(min(2, max(0, task["deadline"] - time.time())))
        raise TimeoutError("Ray model readiness exceeded the approved lease")

    def fence(self, task, node):
        answer = self.call(task, node, "fence")
        return {**answer, "server_id": node["server_id"]}

    def settle(self, task, node):
        answer = self.call(task, node, "settle")
        return {**answer, "run_id": task["run_id"], "server_id": node["server_id"]}


def verified_site_workers(task, evidence):
    http, workers = evidence["http"], evidence["ray"]["workers"]
    response_id = http.get("engine_response_id")
    probe = task["acceptance_probe_id"]
    protocol = task["plan"].get("ray_online_protocol", TEXT)
    chat = protocol == CHAT
    if (http.get("path") != ("/v1/chat/completions" if chat else "/v1/completions") or (http.get("output") or "").strip() != "4" or not isinstance(response_id, str)
            or response_id != ("chatcmpl-" if chat else "cmpl-") + probe or type(http.get("prompt_tokens")) is not int or http["prompt_tokens"] <= 0
            or type(http.get("completion_tokens")) is not int or not 1 <= http["completion_tokens"] <= 8):
        return False
    scope = {row["server_id"]: row for row in task["review"]["scope"]["nodes"]}
    protocols = [(row.get("ray_site_binding") or {}).get("completion_protocol") for row in scope.values()]
    if task["plan"].get("ray_online_serving") or any(v is not None for v in protocols) or "completion_response" in http:
        from .ray_node import completion_receipt

        if not all(type(v) is int and v == 2 for v in protocols):
            return False
        try:
            if completion_receipt({"request": probe, "model": task["plan"]["served_model_name"], **({"protocol": CHAT} if chat else {})}, http.get("completion_response")) != http:
                return False
        except (KeyError, TypeError, ValueError):
            return False
    ranks, groups, bundles = set(), set(), set()
    for worker in workers:
        expected = scope[worker["server_id"]]
        pg = worker.get("placement_group_id")
        if (worker.get("engine_request_id") != engine_request_id(protocol, probe)
                or not isinstance(pg, str) or not re.fullmatch("[0-9a-f]{8,128}", pg) or not any(c != "0" for c in pg)
                or type(worker.get("rank")) is not int or worker["rank"] not in {0, 1}
                or type(worker.get("bundle_index")) is not int or worker["bundle_index"] not in {0, 1}
                or not re.fullmatch("[0-9a-f]{64}", str(worker.get("container_id")))
                or worker["container_id"] != task.get("ray_containers", {}).get(worker["server_id"])
                or type(worker.get("host_gpu_pid")) is not int or worker["host_gpu_pid"] < 1
                or type(worker.get("pid")) is not int or worker["pid"] <= 0
                or type(worker.get("scheduled_tokens")) is not int or worker["scheduled_tokens"] <= 0
                or worker.get("gpu_uuid") != (expected.get("ray_site_binding") or {}).get("gpu_uuid")
                or worker.get("image_digest") != expected.get("image_digest")):
            return False
        if (task["plan"].get("ray_online_serving") and (expected["ray_site_binding"].get("online_protocol") != protocol
                or type(worker.get("host_gpu_start_ticks")) is not int or worker["host_gpu_start_ticks"] <= 0
                or not isinstance(worker.get("container_started_at"), str) or not 1 <= len(worker["container_started_at"]) <= 80)):
            return False
        ranks.add(worker["rank"])
        groups.add(pg)
        bundles.add(worker["bundle_index"])
    return ranks == {0, 1} and bundles == {0, 1} and len(groups) == 1
