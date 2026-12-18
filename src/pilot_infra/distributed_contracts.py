"""Explicit, bounded two-node inference topology; saving it does not run it."""

import ipaddress
from typing import Annotated, Literal

from pydantic import Field, model_serializer, model_validator

from .contracts import Contract, ParallelLayout, target_tokens
from .resource_contracts import PidLimit, ResourceLimits, SingleNodeHostLimits

Port = Annotated[int, Field(strict=True, ge=1024, le=65535)]
Device = Annotated[int, Field(strict=True, ge=0, le=127)]


class PDParallelSettings(Contract):
    """Recorded requirements for a multi-DP/MoE service, not an execution recipe."""

    dp_size: int = Field(strict=True, ge=1, le=8)
    ep_size: int = Field(strict=True, ge=1, le=8)
    dp_attention: bool = Field(strict=True)
    dp_lm_head: bool = Field(strict=True)
    moe_a2a_backend: Literal["none", "deepep"]
    prefill_memory_fraction: float = Field(strict=True, gt=0, lt=1, allow_inf_nan=False)
    decode_memory_fraction: float = Field(strict=True, gt=0, lt=1, allow_inf_nan=False)
    prefill_max_running_requests: int = Field(strict=True, ge=1, le=256)
    decode_max_running_requests: int = Field(strict=True, ge=1, le=256)
    decode_nextn: bool = Field(strict=True)

    @model_validator(mode="after")
    def consistency(self):
        if self.dp_size > 1 and not self.dp_attention:
            raise ValueError("多DP配置须明确启用DP attention，不能推断设备布局")
        if self.dp_lm_head and not self.dp_attention:
            raise ValueError("DP LM head 需要 DP attention")
        if self.moe_a2a_backend == "deepep" and self.ep_size == 1:
            raise ValueError("DeepEP 配置需要多个专家并行 rank")
        return self


class DeepEPTuning(Contract):
    num_sms: int = Field(strict=True, ge=1, le=1024)
    num_max_nvl_chunked_send_tokens: int = Field(strict=True, ge=1, le=4096)


class DeepEPNormalConfig(Contract):
    normal_dispatch: DeepEPTuning
    normal_combine: DeepEPTuning


class PDNextnSettings(Contract):
    steps: int = Field(strict=True, ge=1, le=16)
    eagle_topk: int = Field(strict=True, ge=1, le=16)
    draft_tokens: int = Field(strict=True, ge=1, le=64)


class PDRuntimeEnvironment(Contract):
    disaggregation_gpu_mapping: bool = Field(strict=True)
    disaggregation_queue_size: int = Field(strict=True, ge=1, le=1024)
    disaggregation_thread_pool_size: int = Field(strict=True, ge=1, le=1024)
    deepep_bf16_dispatch: bool = Field(strict=True)
    musa_enable_llc_opt: bool = Field(strict=True)
    musa_launch_blocking: bool = Field(strict=True)


class PDRuntimeSettings(Contract):
    """Explicit SGLang arguments for planning, not an admitted execution environment."""

    attention_backend: Literal["fa3", "flashinfer", "triton", "torch_native"]
    linear_attention_backend: Literal["flashinfer", "triton"]
    mm_attention_backend: Literal["fa3", "flashinfer", "triton"]
    moe_runner_backend: Literal["auto", "triton", "flashinfer"]
    sampling_backend: Literal["flashinfer", "pytorch"]
    tokenizer_backend: Literal["fastokens", "huggingface"]
    mamba_ssm_dtype: Literal["bfloat16", "float32"]
    moe_dense_tp_size: int = Field(strict=True, ge=1, le=8)
    trust_remote_code: bool = Field(strict=True)
    disable_overlap_schedule: bool = Field(strict=True)
    disable_piecewise_cuda_graph: bool = Field(strict=True)
    prefill_disable_cuda_graph: bool = Field(strict=True)
    decode_disable_cuda_graph: bool = Field(strict=True)
    decode_cuda_graph_batch_sizes: list[Annotated[int, Field(strict=True, ge=1, le=4096)]] = Field(max_length=64)
    prefill_deepep_mode: Literal["normal", "low_latency", "auto"]
    decode_deepep_mode: Literal["normal", "low_latency", "auto"]
    prefill_deepep_config: DeepEPNormalConfig | None
    prefill_chunked_size: int = Field(strict=True, ge=-1, le=131072)
    decode_chunked_size: int = Field(strict=True, ge=-1, le=131072)
    prefill_mamba_scheduler: Literal["extra_buffer", "no_buffer"] | None
    prefill_cache_report: bool = Field(strict=True)
    prefill_schedule_conservativeness: float = Field(strict=True, gt=0, le=10, allow_inf_nan=False)
    decode_round_robin_balance: bool = Field(strict=True)
    decode_log_interval: int = Field(strict=True, ge=1, le=10000)
    nextn: PDNextnSettings | None
    router_mini_lb: bool = Field(strict=True)
    router_request_timeout_seconds: int = Field(strict=True, ge=1, le=14400)
    router_startup_timeout_seconds: int = Field(strict=True, ge=1, le=3600)
    environment: PDRuntimeEnvironment | None = None

    @model_validator(mode="after")
    def consistency(self):
        batches = self.decode_cuda_graph_batch_sizes
        if (any(type(value) is not int or not 1 <= value <= 4096 for value in batches)
                or len(set(batches)) != len(batches) or batches != sorted(batches)):
            raise ValueError("CUDA graph batch sizes must be sorted, unique positive integers")
        if self.decode_disable_cuda_graph and batches:
            raise ValueError("Disabled decode CUDA graphs cannot have graph batch sizes")
        if self.prefill_chunked_size == 0 or self.decode_chunked_size == 0:
            raise ValueError("Chunked prefill size must be positive or -1")
        return self


class DistributedNode(Contract):
    server_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    role: Literal["prefill", "decode", "head", "worker"]
    address: str
    gpu_ids: list[Device] = Field(min_length=1, max_length=8)
    model_asset: str = Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")
    image_asset: str = Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")
    rdma_device: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_.-]{1,64}$")
    rdma_devices: list[Annotated[str, Field(pattern=r"^[A-Za-z0-9_.-]{1,64}$")]] = Field(default_factory=list, max_length=8)
    ports: dict[str, Port] = Field(min_length=1, max_length=24)
    limits: ResourceLimits = Field(default_factory=ResourceLimits)

    @model_validator(mode="after")
    def bounded_scope(self):
        ip = ipaddress.ip_address(self.address)
        if (ip.version != 4 or ip.is_loopback or ip.is_multicast or ip.is_unspecified
                or ip.is_link_local or ip.is_reserved):
            raise ValueError("跨机节点须使用可核验的IPv4单播接口")
        if len(set(self.gpu_ids)) != len(self.gpu_ids):
            raise ValueError("节点GPU不可重复")
        if len(set(self.ports.values())) != len(self.ports):
            raise ValueError("同一节点的端口不可重复")
        if (self.rdma_device and self.rdma_devices) or len(set(self.rdma_devices)) != len(self.rdma_devices):
            raise ValueError("RDMA设备须使用单个设备或无重复的设备列表")
        return self


class DistributedPlan(Contract):
    request_id: str = Field(pattern=r"^[A-Za-z0-9_-]{8,100}$")
    title: str = Field(min_length=2, max_length=100)
    mode: Literal["sglang_pd", "sglang_ray", "vllm_ray"]
    pd_transport: Literal["rdma", "ssh_tcp"] = "rdma"
    pd_page_size: int = Field(default=1, strict=True)
    pd_aux_protocol: Literal["source_rank_v1"] | None = None
    pd_dp_protocol: Literal["attention_dp2_tcp_v1", "attention_dp2_gateway_v1"] | None = None
    pd_memory_fraction: float | None = Field(default=None, strict=True, gt=0, lt=1, allow_inf_nan=False)
    pd_decode_radix_cache: bool = Field(default=False, strict=True)
    pd_online_serving: bool = Field(default=False, strict=True)
    pd_online_protocol: Literal["pd-sse-v2", "pd-sse-v3"] | None = None
    nodes: list[DistributedNode] = Field(min_length=2, max_length=2)
    served_model_name: str = Field(pattern=r"^[A-Za-z0-9_.-]{1,80}$")
    context_length: int = Field(default=4096, ge=512, le=262144)
    max_new_tokens: int = Field(default=32, ge=8, le=256)
    duration_seconds: int = Field(default=1800, ge=120, le=14400)
    max_concurrency: int = Field(default=2, ge=1, le=8)
    # Optional, partial requirements for planning only. The legacy recipe
    # and its one-request-per-rank acceptance cannot execute this profile.
    pd_parallel: PDParallelSettings | None = None
    # Structured arguments can be saved and rendered for review. The remote
    # environment, independent state inventory and execution are still gated.
    pd_runtime: PDRuntimeSettings | None = None
    ray_gpu_memory_utilization: float | None = Field(default=None, strict=True, gt=0, lt=1, allow_inf_nan=False)
    ray_parallel: ParallelLayout | None = None
    ray_online_serving: bool = Field(default=False, strict=True)
    ray_online_protocol: Literal["ray-chat-sse-v1"] | None = None
    ray_site: dict[Literal["network_id", "head_address", "worker_address"], str] | None = None
    # These adapters intentionally support one worker per role and rank.
    # Multi-rank routing needs its own explicit protocol and validation.

    @model_validator(mode="before")
    @classmethod
    def fixed_attention_dp_plan(cls, raw):
        if not isinstance(raw, dict) or raw.get("pd_dp_protocol") not in ("attention_dp2_tcp_v1", "attention_dp2_gateway_v1"):
            return raw
        from .pd_participants import attention_dp_parallel

        if type(raw.get("max_concurrency", 1)) is not int or raw.get("max_concurrency", 1) != 1:
            raise ValueError("跨 DP 双组协议每次只验收一个请求")
        parallel = raw.get("pd_parallel")
        if parallel is None:
            fraction = raw.get("pd_memory_fraction")
            parallel = attention_dp_parallel() if fraction is None else attention_dp_parallel(fraction, fraction)
        return {**raw, "max_concurrency": 1, "pd_parallel": parallel}

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        fields = handler(self)
        for key in ("ray_parallel", "ray_site", "ray_gpu_memory_utilization", "pd_online_protocol", "ray_online_protocol", "pd_aux_protocol", "pd_dp_protocol"):
            if fields.get(key) is None:
                fields.pop(key, None)
        if not self.pd_decode_radix_cache:
            fields.pop("pd_decode_radix_cache", None)
        if self.pd_page_size == 1:
            fields.pop("pd_page_size", None)
        if not self.pd_online_serving:
            fields.pop("pd_online_serving", None)
        if not self.ray_online_serving:
            fields.pop("ray_online_serving", None)
        return fields

    @property
    def ray_memory_fraction(self):
        return self.ray_gpu_memory_utilization if self.ray_gpu_memory_utilization is not None else 0.18

    @property
    def ray_tensor_parallel_size(self):
        return self.ray_parallel.tensor_parallel_size if self.ray_parallel else sum(len(node.gpu_ids) for node in self.nodes)

    @property
    def unequal_pd_widths(self):
        return self.mode == "sglang_pd" and len(self.nodes[0].gpu_ids) != len(self.nodes[1].gpu_ids)

    @model_validator(mode="after")
    def topology(self):
        if self.pd_dp_protocol:
            from .pd_participants import attention_dp_parallel

            for node in self.nodes:
                node.limits = ResourceLimits.model_validate(node.limits.model_dump())
            fractions = (self.pd_parallel.prefill_memory_fraction, self.pd_parallel.decode_memory_fraction)
            if (self.mode != "sglang_pd" or self.pd_transport != "ssh_tcp" or self.pd_page_size != 1
                    or any(len(n.gpu_ids) != 2 or n.gpu_ids != sorted(n.gpu_ids) for n in self.nodes)
                    or self.pd_parallel.model_dump() != attention_dp_parallel(*fractions) or self.pd_runtime is not None
                    or self.pd_memory_fraction is not None and fractions != (self.pd_memory_fraction,) * 2
                    or self.pd_decode_radix_cache or self.pd_online_serving
                    or self.pd_aux_protocol or self.pd_online_protocol):
                raise ValueError("跨 DP 双组协议需要两端各两张升序 GPU、SSH/TCP 和固定的纯 KV 单请求配方")
        if self.pd_aux_protocol is not None:
            from .pd_site_protocol import ranked_aux_contraction

            if not ranked_aux_contraction(self.model_dump()):
                raise ValueError("Ranked auxiliary frames require a single-group SSH/TCP TP4 to TP2 plan with one token per page")
        if self.pd_page_size != 1:
            from .pd_site_protocol import head_slice_fanout

            if self.pd_page_size not in (2, 4) or not head_slice_fanout(self.model_dump()):
                raise ValueError("KV pages of 2 or 4 tokens require single-group SSH/TCP head slicing")
        if self.pd_online_protocol and not self.pd_online_serving:
            raise ValueError("An online PD protocol requires online serving approval")
        if self.pd_online_protocol == "pd-sse-v3":
            from .pd_site_protocol import online_rank_capture

            if not online_rank_capture(self.model_dump()):
                raise ValueError("Concurrent PD capture requires equal SSH/TCP ranks, default runtime settings, no Decode prefix cache and concurrency 2 to 8")
        if self.pd_online_serving and (self.mode != "sglang_pd" or self.pd_transport != "ssh_tcp"
                or len(self.nodes[0].gpu_ids) != len(self.nodes[1].gpu_ids) or self.pd_parallel and self.pd_parallel.dp_size != 1):
            raise ValueError("Online PD serving requires a reviewed SSH/TCP plan with equal TP groups and one DP group")
        if self.pd_decode_radix_cache and (self.mode != "sglang_pd" or self.pd_transport != "ssh_tcp"
                or self.pd_parallel is not None or len(self.nodes[0].gpu_ids) != len(self.nodes[1].gpu_ids)):
            raise ValueError("Decode prefix reuse requires an SSH/TCP PD plan with equal TP groups")
        if self.ray_gpu_memory_utilization is not None and self.mode != "vllm_ray":
            raise ValueError("Ray GPU memory utilization requires the vLLM Ray executor")
        if self.ray_online_protocol and not self.ray_online_serving:
            raise ValueError("A Ray chat protocol requires explicit online serving approval")
        if self.ray_online_serving and not self.ray_site:
            raise ValueError("Online Ray requires the reviewed two-node managed CUDA site")
        if self.ray_parallel is not None:
            if self.mode != "vllm_ray":
                raise ValueError("Explicit Ray layouts require the vLLM executor")
            self.ray_parallel.check_devices(sum(len(node.gpu_ids) for node in self.nodes))
        if self.ray_site is not None:
            import re

            site = self.ray_site
            if (self.mode != "vllm_ray" or self.ray_parallel is not None or any(len(n.gpu_ids) != 1 for n in self.nodes)
                    or set(site) != {"network_id", "head_address", "worker_address"}
                    or not re.fullmatch("[a-z0-9]{25}", site["network_id"])):
                raise ValueError("The managed CUDA vLLM Ray site requires one GPU per node and an enrolled overlay ID")
            ips = [ipaddress.ip_address(site[k]) for k in ("head_address", "worker_address")]
            ranges = [ipaddress.ip_network(s) for s in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]
            if len(set(ips)) != 2 or any(not any(ip in network for network in ranges) for ip in ips):
                raise ValueError("Ray site addresses must be distinct private overlay addresses")
        if self.pd_memory_fraction is not None and (self.mode != "sglang_pd" or self.pd_parallel is not None and not self.pd_dp_protocol):
            raise ValueError("A shared static memory fraction applies only to a TP-only PD plan")
        if self.pd_runtime is not None and self.pd_parallel is None:
            raise ValueError("PD运行参数需要明确并行配置")
        if self.pd_parallel is not None:
            if self.mode != "sglang_pd":
                raise ValueError("PD并行配置只适用于在线PD方案")
            for node in self.nodes:
                count = len(node.gpu_ids)
                if count % self.pd_parallel.dp_size or count % self.pd_parallel.ep_size:
                    raise ValueError("DP和EP数量须分别整除节点GPU数量")
            if self.max_concurrency > min(self.pd_parallel.prefill_max_running_requests,
                                          self.pd_parallel.decode_max_running_requests):
                raise ValueError("测试并发不能超过任一角色的运行请求上限")
            if self.pd_runtime is not None:
                if self.pd_parallel.decode_nextn != (self.pd_runtime.nextn is not None):
                    raise ValueError("NEXTN开关与参数不一致")
                if (self.pd_parallel.moe_a2a_backend != "deepep"
                        and self.pd_runtime.prefill_deepep_config is not None):
                    raise ValueError("DeepEP配置需要启用DeepEP后端")
        if self.mode != "sglang_pd" and self.pd_transport != "rdma":
            raise ValueError("PD传输选项只适用于在线PD方案")
        roles = {n.role for n in self.nodes}
        required_roles = {"prefill", "decode"} if self.mode == "sglang_pd" else {"head", "worker"}
        if roles != required_roles:
            raise ValueError("必须为两个不同角色各选择一个节点")
        if len({n.server_id for n in self.nodes}) != 2 or len({n.address for n in self.nodes}) != 2:
            raise ValueError("两个角色须使用不同服务器和节点地址")
        if self.context_length < self.max_new_tokens + 16:
            raise ValueError("输出长度超过上下文")
        ray_ports = {"node_manager", "object_manager", "agent_http", "agent_grpc", "runtime_env",
                     "metrics", "worker_1", "worker_2", "worker_3", "worker_4"}
        ports = {
            "prefill": {"api", "bootstrap", "router"},
            "decode": {"api"},
            "head": ray_ports | {"gcs", "api", "nccl", "dashboard", "ray_client"},
            "worker": ray_ports,
        }
        for node in self.nodes:
            expected_ports = ports[node.role] | ({"dist_init"} if self.pd_runtime or self.pd_dp_protocol else set())
            if self.ray_parallel is not None:
                expected_ports |= {f"worker_{n}" for n in range(5, len(node.gpu_ids) + 3)}
            if set(node.ports) != expected_ports:
                raise ValueError("节点端口不符合对应配方")
            if node.limits.duration_seconds < self.duration_seconds:
                raise ValueError("节点租约不能短于任务期限")
            devices = node.rdma_devices or ([node.rdma_device] if node.rdma_device else [])
            if self.pd_runtime and self.pd_runtime.environment and self.pd_runtime.environment.disaggregation_gpu_mapping:
                if self.pd_transport != "rdma" or len(devices) != len(node.gpu_ids):
                    raise ValueError("逐GPU的RDMA映射需要每个GPU明确一个RDMA设备")
                if node.gpu_ids != sorted(node.gpu_ids):
                    raise ValueError("逐GPU映射要求按物理GPU编号升序填写设备和对应RDMA列表")
            if self.mode == "sglang_pd" and self.pd_transport == "rdma":
                if not devices:
                    raise ValueError("PD Mooncake方案需要明确每节点的RDMA设备")
                if len(devices) not in {1, len(node.gpu_ids)}:
                    raise ValueError("RDMA设备数量须为一个或与GPU数量一致")
            if self.mode == "sglang_pd" and self.pd_transport == "ssh_tcp" and devices:
                raise ValueError("SSH/TCP方案不使用RDMA设备")
        if self.mode != "sglang_pd" and len(self.nodes[0].gpu_ids) != len(self.nodes[1].gpu_ids):
            raise ValueError("Ray 配方要求两节点使用相同数量的 GPU")
        return self


class DistributedTarget(Contract):
    task_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    expected_digest: str = Field(pattern=r"^[a-f0-9]{64}$")


class DistributedInspect(Contract):
    task_id: str = Field(pattern=r"^[a-f0-9]{32}$")


class DistributedProbe(DistributedInspect):
    check: Literal["resources", "site_services", "rdma_site", "rdma_record"] = "resources"


class DistributedPairRetest(DistributedInspect):
    run_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    duration_seconds: int = Field(strict=True, ge=120, le=14400)


BaselineObjective = Literal["engine_ready_seconds", "latency_p95_ms", "ttft_p95_ms", "output_tokens_per_second"]


class DistributedRunPair(Contract):
    run_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    baseline_run_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    objective: BaselineObjective | None = None


class DistributedInspection(DistributedInspect):
    comparison: DistributedRunPair | None = None
    run_id: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")

    @model_validator(mode="after")
    def one_selection(self):
        if self.run_id is not None and self.comparison is not None:
            raise ValueError("Select one archived run or a baseline comparison")
        return self


class DistributedDraftCopy(Contract):
    source_task_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    request_id: str = Field(pattern=r"^[A-Za-z0-9_-]{8,100}$")


class DistributedReadiness(Contract):
    # Empty selects the registered nodes; this is a summary, not a plan.
    server_ids: list[str] = Field(default_factory=list, max_length=50)
    model_asset: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_-]{1,80}$")
    comparison_engine: Literal["sglang", "vllm"] | None = None
    single_node_gpu_count: int | None = Field(default=None, strict=True, ge=1, le=8)
    single_node_host_limits: SingleNodeHostLimits | None = None
    single_node_pid_limit: PidLimit | None = None
    calibration_pid_limit: Literal[640] | None = None
    pd_transport: Literal["rdma", "ssh_tcp"] | None = None
    context_length: int | None = Field(default=None, strict=True, ge=512, le=262144)
    input_tokens: int | None = Field(default=None, strict=True, ge=16, le=16384)
    output_tokens: int | None = Field(default=None, strict=True, ge=8, le=512)
    concurrency: int | None = Field(default=None, strict=True, ge=1, le=8)
    objective: Literal["resource_efficiency", "latency", "throughput"] = "resource_efficiency"
    ttft_slo_ms: float | None = Field(default=None, strict=True, gt=0, le=600000, allow_inf_nan=False)

    @property
    def effective_context(self):
        return self.context_length or max(1024, (self.input_tokens or 16) + (self.output_tokens or 48) + 2)

    @property
    def workload_selection(self):
        return self.model_dump(include={"input_tokens", "output_tokens"}, exclude_none=True)

    @model_validator(mode="after")
    def selection(self):
        import re

        if self.model_asset is None and (self.objective != "resource_efficiency"
                or any(v is not None for v in (self.pd_transport, self.context_length, self.concurrency, self.ttft_slo_ms, self.comparison_engine,
                                               self.input_tokens, self.output_tokens, self.single_node_gpu_count, self.calibration_pid_limit))):
            raise ValueError("筛选部署方案需指定模型资产 ID")
        if self.single_node_gpu_count is not None and self.pd_transport is not None:
            raise ValueError("单节点卡数和跨节点 PD 传输不能同时筛选")
        if self.single_node_pid_limit is not None and (not self.single_node_gpu_count or self.calibration_pid_limit is not None):
            raise ValueError("显式 PID 配额需选择单机 GPU 数，并独立于一次性失败对照")
        if self.single_node_host_limits and not self.single_node_gpu_count:
            raise ValueError("指定主机配额时需同时选择单机 GPU 数")
        target_tokens(self.effective_context, self.comparison_engine or "vllm", self.input_tokens, self.output_tokens)
        if len(set(self.server_ids)) != len(self.server_ids):
            raise ValueError("选择的服务器不能重复")
        if any(not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", value) for value in self.server_ids):
            raise ValueError("服务器标识无效")
        return self


class DistributedAdoption(Contract):
    query: DistributedReadiness
    expected_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    plan: DistributedPlan
