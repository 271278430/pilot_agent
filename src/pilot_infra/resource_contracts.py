"""Server identity, owner authority and reviewable machine decisions."""

import ipaddress
from typing import Annotated, Literal

from pydantic import Field, model_serializer, model_validator

from .contracts import DEFAULT_DEPLOYMENT_MEMORY_LIMIT, Contract, InfraPlan

PidLimit = Annotated[int, Field(strict=True, ge=64, le=1024)]
PROPOSAL_SCOPE_FIELDS = ("plan", "limits", "server_id", "server_revision", "policy_revision", "observation_id",
                         "observation_digest", "assets", "root_session", "capacity_rule", "recommendation_evidence", "pipeline_memory",
                         "mla_pcp_capacity", "mla_pcp_placement")


class Endpoint(Contract):
    host: str = Field(pattern=r"^[A-Za-z0-9._:-]{1,253}$")
    port: int = Field(default=22, ge=1, le=65535)
    username: str = Field(min_length=1, max_length=100, pattern=r"^[A-Za-z0-9_.@-]+$")
    auth: Literal["password", "private_key", "agent"] = "password"
    credential_ref: str | None = Field(default=None, pattern=r"^secret-[a-f0-9]{32}$")
    fingerprint: str | None = Field(default=None, pattern=r"^SHA256:[A-Za-z0-9+/]{43}$")


class Connection(Contract):
    transport: Literal["local", "ssh", "ssh_chain", "existing_tunnel", "manual"] = "ssh"
    target: Endpoint | None = None
    jumps: list[Endpoint] = Field(default_factory=list, max_length=4)
    origin: Literal["pilot_host"] = "pilot_host"
    prerequisite: str = Field(default="", max_length=1600)

    @model_validator(mode="after")
    def complete(self):
        if self.transport in {"ssh", "ssh_chain", "existing_tunnel"} and not self.target:
            raise ValueError("SSH needs a structured target endpoint")
        if self.jumps and self.transport != "ssh_chain":
            raise ValueError("Jump endpoints require ssh_chain")
        if self.transport in {"local", "manual"} and (self.target or self.jumps):
            raise ValueError("Local/manual access does not execute an SSH endpoint")
        return self


class DockerAccess(Contract):
    mode: Literal["direct", "sudo_nopasswd", "sudo_password"] = "direct"
    credential_ref: str | None = Field(default=None, pattern=r"^secret-[a-f0-9]{32}$")

    @model_validator(mode="after")
    def credential(self):
        if (self.mode == "sudo_password") != bool(self.credential_ref):
            raise ValueError("sudo密码模式需选择专用或已保存的密码凭据；其他模式不接收密码")
        return self


class ServerSave(Contract):
    request_id: str = Field(pattern=r"^[A-Za-z0-9_-]{8,100}$")
    server_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    expected_revision: int = Field(default=0, ge=0)
    label: str = Field(min_length=2, max_length=100)
    connection: Connection
    enabled: bool = False
    docker: DockerAccess | None = None


def deployment_memory_limit(policy):
    return policy.get("max_deployment_memory_fraction") or DEFAULT_DEPLOYMENT_MEMORY_LIMIT


class Authority(Contract):
    mode: Literal["observe", "review"] = "observe"
    approvable_gpu_ids: list[Annotated[int, Field(strict=True, ge=0, le=127)]] = Field(
        default_factory=list, max_length=32
    )
    max_cpu_cores: int = Field(default=8, ge=1, le=256)
    max_pid_limit: PidLimit | None = None
    deployment_pid_parent: str | None = Field(default=None, min_length=1, max_length=1024)
    max_deployment_memory_fraction: float | None = Field(default=None, strict=True, ge=0.05, lt=1)
    max_memory_gib: float = Field(default=20, ge=0.5, le=4096)
    max_disk_gib: float = Field(default=10, ge=0.1, le=100000)
    max_duration_seconds: int = Field(default=3600, ge=60, le=86400)
    allow_source_edit: bool = True
    operations: list[Literal["assets", "downloads", "containers", "software", "network", "inference", "profiling"]] | None = Field(default=None, max_length=7)
    network_ports: list[Annotated[int, Field(strict=True, ge=1024, le=65535)]] = Field(default_factory=list, max_length=16)
    distributed_networks: list[Annotated[str, Field(max_length=18)]] = Field(default_factory=list, max_length=8)
    gpu_sharing: Literal["exclusive", "shared"] = "exclusive"

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        fields = handler(self)
        if self.deployment_pid_parent is None:
            fields.pop("deployment_pid_parent", None)
        if self.max_pid_limit is None:
            fields.pop("max_pid_limit", None)
        if self.max_deployment_memory_fraction is None:
            fields.pop("max_deployment_memory_fraction", None)
        return fields

    @model_validator(mode="after")
    def devices(self):
        if self.deployment_pid_parent is not None:
            from .fleet_worker import docker_parent_path

            docker_parent_path(self.deployment_pid_parent)
        if self.operations is not None and len(set(self.operations)) != len(self.operations):
            raise ValueError("业务操作权限不能重复")
        if len(set(self.network_ports)) != len(self.network_ports):
            raise ValueError("网络测试端口不能重复")
        networks = []
        for cidr in self.distributed_networks:
            try:
                network = ipaddress.ip_network(cidr, strict=True)
            except ValueError as exc:
                raise ValueError("跨机网络须为规范的IPv4 CIDR") from exc
            if network.version != 4 or network.prefixlen < 8:
                raise ValueError("跨机网络须为前缀长度至少为8的IPv4 CIDR")
            networks.append(str(network))
        if len(set(networks)) != len(networks):
            raise ValueError("跨机网络不能重复")
        self.distributed_networks = networks
        if len(set(self.approvable_gpu_ids)) != len(self.approvable_gpu_ids) or any(
            type(n) is not int or not 0 <= n <= 127 for n in self.approvable_gpu_ids
        ):
            raise ValueError("Device IDs must be unique non-negative integers")
        return self


class AuthorityUpdate(Contract):
    server_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    expected_revision: int = Field(ge=1)
    policy: Authority


class ObserveRequest(Contract):
    server_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")


class DeploymentObservationRequest(ObserveRequest):
    deployment_pid_headroom: bool = Field(default=False, strict=True)


class ResourceObservationRequest(DeploymentObservationRequest):
    pid_limit_failure_task_id: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")


class AssessRequest(ObserveRequest):
    model_asset: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_-]{1,80}$")
    context_length: int = Field(default=4096, ge=512, le=32768)
    concurrency: int = Field(default=2, ge=1, le=32)


class ResourceLimits(Contract):
    cpu_cores: int = Field(default=4, ge=1, le=256)
    memory_gib: float = Field(default=16, ge=0.5, le=4096)
    disk_gib: float = Field(default=5, ge=0.1, le=100000)
    duration_seconds: int = Field(default=2400, ge=120, le=14400)


class SingleNodeHostLimits(Contract):
    cpu_cores: int = Field(strict=True, ge=1, le=256)
    memory_gib: float = Field(strict=True, ge=0.5, le=4096)
    disk_gib: float = Field(strict=True, ge=0.1, le=100000)
    duration_seconds: int = Field(strict=True, ge=120, le=14400)


class DeploymentResourceLimits(ResourceLimits):
    pid_limit: PidLimit | None = None
    cpu_ids: list[Annotated[int, Field(strict=True, ge=0, le=8191)]] | None = Field(
        default=None, min_length=1, max_length=256
    )

    @model_validator(mode="after")
    def cpu_set(self):
        if self.cpu_ids is not None:
            if len(set(self.cpu_ids)) != len(self.cpu_ids) or len(self.cpu_ids) > self.cpu_cores:
                raise ValueError("CPU 编号必须唯一，且数量不能超过申请的 CPU 核数")
            self.cpu_ids = sorted(self.cpu_ids)
        return self

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        fields = handler(self)
        if self.cpu_ids is None:
            fields.pop("cpu_ids", None)
        if self.pid_limit is None:
            fields.pop("pid_limit", None)
        return fields


def check_cpu_affinity(limits, cpu):
    selected = limits.get("cpu_ids")
    if selected is None:
        return
    if DeploymentResourceLimits.model_validate(limits).cpu_ids != selected:
        raise ValueError("审批中的 CPU 编号顺序不一致")
    available = cpu.get("affinity_ids") if isinstance(cpu, dict) else None
    if (not isinstance(available, list) or not available or any(type(n) is not int or n < 0 for n in available)
            or len(set(available)) != len(available) or type(cpu.get("affinity_cores")) is not int
            or cpu["affinity_cores"] != len(available)):
        raise ValueError("当前整机观测缺少完整的 CPU 亲和集，请重新观测")
    if not set(selected).issubset(available):
        raise ValueError("申请的 CPU 编号超出当前观测允许的亲和集")


class CalibrationReference(Contract):
    task_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    job_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    evidence_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class CalibrationReplayReference(CalibrationReference):
    approval_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class CalibrationSettlementReference(Contract):
    task_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    job_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    settlement_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class CalibrationFailureReference(CalibrationReference):
    failure_log_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class CalibrationPidFailure(CalibrationFailureReference):
    pid_limit: PidLimit
    counter: Literal["pids.events.max", "pids.events.local.max"]
    first: int = Field(strict=True, ge=0)
    last: int = Field(strict=True, ge=1)
    sample_count: int = Field(strict=True, ge=2)


class RecommendationEvidence(Contract):
    model_manifest_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    image_digest: str = Field(pattern=r"^sha256:[a-f0-9]{64}$")
    observation_digest: str = Field(pattern=r"^[a-f0-9]{64}$")
    single_node_host_limits: SingleNodeHostLimits | None = None
    single_node_pid_limit: PidLimit | None = None
    pid_parent_sha256: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")
    input_tokens: int | None = Field(default=None, strict=True, ge=16, le=16384)
    output_tokens: int | None = Field(default=None, strict=True, ge=8, le=512)
    model_revision: int | None = Field(default=None, strict=True, ge=1)
    image_revision: int | None = Field(default=None, strict=True, ge=1)
    executor_binding_sha256: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")
    calibration: CalibrationReference | None = None
    calibration_replay: CalibrationReplayReference | None = None
    calibration_replay_after: CalibrationSettlementReference | None = None
    collector_sha256: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")
    calibration_failure: CalibrationFailureReference | None = None
    pid_limit_failure: CalibrationPidFailure | None = None


class ResourceProposal(Contract):
    request_id: str = Field(pattern=r"^[A-Za-z0-9_-]{8,100}$")
    plan: InfraPlan
    limits: DeploymentResourceLimits = Field(default_factory=DeploymentResourceLimits)
    reason: str = Field(min_length=5, max_length=1600)
    recommendation_evidence: RecommendationEvidence | None = None

    @model_validator(mode="after")
    def reviewed_scope(self):
        if self.plan.kind not in {"deploy_verify", "capacity_calibration"} or self.plan.authorization_id:
            raise ValueError("Resource review creates a new deployment, never imports a grant")
        evidence = self.recommendation_evidence
        if evidence and (bool(evidence.pid_parent_sha256) != (evidence.single_node_pid_limit is not None)
                         or evidence.single_node_pid_limit is not None and (evidence.single_node_pid_limit != self.limits.pid_limit
                                                                           or evidence.pid_limit_failure)):
            raise ValueError("PID 配额与单机方案或已核验父级不符")
        if evidence and evidence.single_node_host_limits:
            chosen = evidence.single_node_host_limits.model_dump()
            if any(getattr(self.limits, name) != value for name, value in chosen.items()):
                raise ValueError("主机配额与本次单机部署申请不符")
        if evidence and (evidence.input_tokens is not None or evidence.output_tokens is not None):
            if self.plan.workload.input_lengths != [evidence.input_tokens] or self.plan.workload.max_new_tokens != evidence.output_tokens:
                raise ValueError("推荐依据中的输入长度和输出上限与已选负载不一致")
        failure = self.recommendation_evidence and self.recommendation_evidence.calibration_failure
        if failure and self.plan.kind != "capacity_calibration":
            raise ValueError("A calibration failure can only authorize a separate calibration review")
        replay = evidence and evidence.calibration_replay
        if bool(replay) != bool(evidence and evidence.collector_sha256) or evidence and evidence.calibration_replay_after and not replay:
            raise ValueError("Collector replay requires the reviewed worker digest")
        if replay and (self.plan.kind != "capacity_calibration" or not evidence.single_node_pid_limit
                       or failure or evidence.pid_limit_failure or evidence.calibration):
            raise ValueError("A collector replay requires an independent bounded calibration")
        if self.plan.kind == "capacity_calibration" and bool(failure or replay) != (self.plan.serving.weight_load_mode == "sequential"):
            raise ValueError("Sequential weight calibration requires verified original evidence")
        pid_failure = evidence and evidence.pid_limit_failure
        if pid_failure and (not failure or pid_failure.task_id == failure.task_id or pid_failure.last <= pid_failure.first
                            or self.limits.pid_limit != 640 or pid_failure.pid_limit != 512):
            raise ValueError("A PID comparison requires a separate sequential failure and a larger bounded limit")
        if self.recommendation_evidence and self.recommendation_evidence.calibration:
            if self.plan.kind != "deploy_verify" or not self.recommendation_evidence.executor_binding_sha256:
                raise ValueError("A calibrated trial requires a separate deployment proposal bound to the measured executor")
        elif self.plan.kind == "capacity_calibration":
            if not self.recommendation_evidence or not self.recommendation_evidence.executor_binding_sha256:
                raise ValueError("Capacity calibration requires the current registered recommendation evidence")
        elif self.recommendation_evidence and self.recommendation_evidence.executor_binding_sha256:
            raise ValueError("The calibration executor binding requires a calibration proposal")
        if self.plan.deadline_seconds > self.limits.duration_seconds:
            raise ValueError("Task duration exceeds requested resource lease")
        return self


class ProposalTarget(Contract):
    proposal_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    expected_digest: str = Field(pattern=r"^[a-f0-9]{64}$")


class ResourceDecision(ProposalTarget):
    decision: Literal["allowed-once", "rejected", "cancelled", "unavailable"]


class RevokeGrant(Contract):
    grant_id: str = Field(pattern=r"^[a-f0-9]{32}$")


class SecretCreate(Contract):
    label: str = Field(min_length=1, max_length=100)
    kind: Literal["password", "private_key"]
    value: str = Field(min_length=1, max_length=32000)


class TrustHost(Contract):
    server_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    expected_revision: int = Field(ge=1)
    hop: int = Field(ge=0, le=4)
    fingerprint: str = Field(pattern=r"^SHA256:[A-Za-z0-9+/]{43}$")
