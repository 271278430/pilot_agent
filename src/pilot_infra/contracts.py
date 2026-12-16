"""Domain requests, independent of the official Session/turn lifecycle."""

import hashlib
import re
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    model_serializer,
    model_validator,
)


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid")


DEFAULT_DEPLOYMENT_MEMORY_LIMIT = 0.6
Degree = Annotated[int, Field(strict=True, ge=1, le=16)]
IDLE_PAUSE_REASON = "本轮结束但尚未交付；已保留证据，可继续。"


class ParallelLayout(Contract):
    tensor_parallel_size: Degree
    pipeline_parallel_size: Degree = 1
    prefill_context_parallel_size: Degree = 1
    decode_context_parallel_size: Degree = 1
    enable_expert_parallel: bool = Field(default=False, strict=True)
    pipeline_layers: list[Annotated[int, Field(strict=True, ge=1, le=4096)]] = Field(default_factory=list, max_length=16)

    def check_devices(self, count):
        from .fleet_worker import parallel_args

        parallel_args(self.model_dump(), count, "vllm")


class ServingConfig(Contract):
    context_length: int = Field(default=4096, ge=512, le=32768)
    mem_fraction_static: float = Field(default=0.18, ge=0.05, lt=1)
    disable_cuda_graph: bool = True
    attention_backend: str = Field(default='triton',pattern=r'^[a-z0-9_]{1,40}$')
    max_new_tokens: int = Field(default=96, ge=8, le=1024)
    stop: list[str] = Field(default_factory=list, max_length=4)
    jit_compile_jobs: int | None = Field(default=None, strict=True, ge=1, le=4)
    max_running_requests: int | None = Field(default=None, strict=True, ge=1, le=256)
    chunked_prefill_size: int | None = Field(default=None, strict=True, ge=16, le=16384)
    prefill_token_budget: int | None = Field(default=None, strict=True, ge=256, le=16384)
    disable_radix_cache: bool | None = Field(default=None, strict=True)
    speculative_algorithm: Literal["NGRAM"] | None = None
    weight_load_mode: Literal["sequential"] | None = None
    page_size: Annotated[int, Field(strict=True, ge=1, le=1, json_schema_extra={"enum": [1]})] | None = None
    parallel: ParallelLayout | None = None

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        fields = handler(self)
        for key in ("max_running_requests", "chunked_prefill_size", "disable_radix_cache", "jit_compile_jobs",
                    "page_size", "parallel", "weight_load_mode", "speculative_algorithm", "prefill_token_budget"):
            if fields.get(key) is None:
                fields.pop(key, None)
        return fields


QualityText = Annotated[str, Field(min_length=1, max_length=2048, strict=True)]


class QualityCase(Contract):
    prompt: QualityText
    expected_sha256: str = Field(pattern=r"^[a-f0-9]{64}$", strict=True)

    @model_validator(mode="after")
    def valid_text(self):
        if not self.prompt.strip() or self.expected_sha256 == hashlib.sha256(b"").hexdigest():
            raise ValueError("Quality cases require a nonempty prompt and answer")
        self.prompt.encode("utf-8")
        return self


class QualityReference(Contract):
    prompt: QualityText
    expected_output: QualityText


def freeze_quality_reference(value):
    if isinstance(value, dict) and "expected_output" in value:
        reference = QualityReference.model_validate(value)
        if not reference.expected_output.strip():
            raise ValueError("Quality cases require a nonempty answer")
        return {"prompt": reference.prompt, "expected_sha256": hashlib.sha256(reference.expected_output.encode()).hexdigest()}
    return value


QualityInput = Annotated[QualityCase, BeforeValidator(freeze_quality_reference, json_schema_input_type=QualityReference | QualityCase)]


class Workload(Contract):
    cache_mode: Literal["cold", "warm_prefix"] = "cold"
    seed: int = Field(default=17, ge=0, le=4294967295)
    input_lengths: list[int] = Field(
        default_factory=lambda: [128, 1024], min_length=1, max_length=4
    )
    concurrency: list[int] = Field(default_factory=lambda: [1, 2], min_length=1, max_length=4)
    requests_per_case: int = Field(default=4, ge=1, le=32)
    max_new_tokens: int = Field(default=48, ge=8, le=512)
    timeout_seconds: int = Field(default=90, ge=5, le=300)
    burst_interval_ms: int | None = Field(default=None, strict=True, ge=10, le=2000)
    operator_profile: bool = Field(default=False, strict=True)
    quality_cases: list[QualityInput] | None = Field(default=None, min_length=1, max_length=16)

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        fields = handler(self)
        if self.burst_interval_ms is None:
            fields.pop("burst_interval_ms", None)
        if not self.operator_profile:
            fields.pop("operator_profile", None)
        if self.quality_cases is None:
            fields.pop("quality_cases", None)
        return fields

    @model_validator(mode="after")
    def limits(self):
        if self.quality_cases and len({case.prompt for case in self.quality_cases}) != len(self.quality_cases):
            raise ValueError("Duplicate quality prompts")
        if self.burst_interval_ms is not None and self.requests_per_case <= max(self.concurrency):
            raise ValueError("Burst replay requires at least two waves at every concurrency")
        if any(n < 16 or n > 16384 for n in self.input_lengths):
            raise ValueError("Input lengths must be 16–16384 tokens")
        if any(n < 1 or n > 16 for n in self.concurrency):
            raise ValueError("Concurrency must be 1–16")
        if len(set(self.input_lengths)) != len(self.input_lengths) or len(
            set(self.concurrency)
        ) != len(self.concurrency):
            raise ValueError("Duplicate matrix entries")
        if len(self.input_lengths) * len(self.concurrency) * self.requests_per_case > 256:
            raise ValueError("Test matrix exceeds 256 requests")
        return self

    @classmethod
    def calibration(cls, context, concurrency, *, input_tokens=None, output_tokens=None):
        length, output = target_tokens(context, "sglang", input_tokens, output_tokens)
        return cls(input_lengths=[length], concurrency=[concurrency], requests_per_case=concurrency, max_new_tokens=output)


def target_tokens(context, engine, input_tokens=None, output_tokens=None):
    output = output_tokens if output_tokens is not None else 48
    available = context - output - (2 if engine == "sglang" else 0)
    length = input_tokens if input_tokens is not None else min(1024, available)
    if not 16 <= length <= available:
        raise ValueError("输入 token、输出上限及引擎预留空间超过目标上下文")
    return length, output


class InfraPlan(Contract):
    title: str = Field(min_length=2, max_length=80)
    goal: str = Field(min_length=5, max_length=2400)
    kind: Literal["deploy_verify", "diagnose_repair", "compare", "test", "capacity_calibration"] = "deploy_verify"
    machine_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")
    gpu_ids: list[int] = Field(min_length=1, max_length=8)
    model_asset: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,80}$")
    image_asset: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,80}$")
    strategy: Literal["auto", "single", "multi"] = "auto"
    serving: ServingConfig = Field(default_factory=ServingConfig)
    workload: Workload = Field(default_factory=Workload)
    target_task_id: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")
    candidate_ids: list[str] = Field(default_factory=list, max_length=2)
    performance_required: bool = True
    ttft_slo_ms: float | None = Field(default=None, gt=0, le=600000)
    deadline_seconds: int = Field(default=2400, ge=120, le=14400)
    max_tokens: int | None = Field(default=300000, ge=1000, le=100000000)
    authorization_id: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")
    engine_source_profile: str | None = Field(default=None, pattern=r"^[a-zA-Z0-9_-]{1,80}$")

    @model_validator(mode="after")
    def identity(self):
        if self.serving.parallel is not None:
            self.serving.parallel.check_devices(len(self.gpu_ids))
        if self.kind == "capacity_calibration":
            concurrency = self.workload.concurrency[0]
            if (self.target_task_id or self.candidate_ids or self.engine_source_profile or self.strategy != "single"
                    or self.performance_required or self.ttft_slo_ms is not None
                    or concurrency > 8 or self.workload != Workload.calibration(self.serving.context_length, concurrency,
                        input_tokens=self.workload.input_lengths[0], output_tokens=self.workload.max_new_tokens)
                    or self.serving != ServingConfig(context_length=self.serving.context_length,
                        mem_fraction_static=self.serving.mem_fraction_static, attention_backend=self.serving.attention_backend,
                        max_new_tokens=self.workload.max_new_tokens, weight_load_mode=self.serving.weight_load_mode)):
                raise ValueError("Capacity calibration requires its fixed single-batch recipe")
        elif self.workload.requests_per_case < 2:
            raise ValueError("Inference verification requires at least two requests per case")
        if self.kind == "deploy_verify" and self.target_task_id:
            raise ValueError("A deployment creates its own service; do not bind a target task")
        if len(set(self.gpu_ids)) != len(self.gpu_ids) or any(n < 0 for n in self.gpu_ids):
            raise ValueError("GPU IDs must be unique and non-negative")
        if self.kind in {"compare", "test", "diagnose_repair"} and not self.target_task_id:
            raise ValueError("This task must bind an existing registered deployment task")
        if self.kind == "compare" and (
            len(self.candidate_ids) != 2 or len(set(self.candidate_ids)) != 2
        ):
            raise ValueError("Comparison requires exactly two distinct candidate IDs")
        if (
            max(self.workload.input_lengths) + self.workload.max_new_tokens
            > self.serving.context_length
        ):
            raise ValueError("Workload plus output exceeds planned context length")
        if any(not re.fullmatch(r"c[1-9][0-9]*", value) for value in self.candidate_ids):
            raise ValueError("Invalid candidate identity")
        return self


class CreateTask(Contract):
    request_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{8,100}$")
    plan: InfraPlan


class ReviseTask(CreateTask):
    expected_revision: int = Field(ge=1)


class BudgetUpdate(Contract):
    request_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{8,100}$")
    expected_revision: int = Field(ge=1)
    max_tokens: int | None = Field(default=None, ge=1000, le=100000000)


class Control(Contract):
    request_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{8,100}$")
    expected_revision: int = Field(ge=1)


class CandidateRequest(Contract):
    request_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{8,100}$")
    parent_id: str | None = Field(default=None, pattern=r"^c[1-9][0-9]*$")
    serving: ServingConfig
    reason: str = Field(min_length=5, max_length=1000)


class Hypothesis(Contract):
    symptom: str = Field(min_length=5, max_length=1000)
    cause: str = Field(min_length=5, max_length=1000)
    evidence_ids: list[str] = Field(min_length=1, max_length=12)
    experiment: str = Field(min_length=5, max_length=1000)
    needs_source: bool = False
    needs_infra: bool = False


class AdapterEdit(Contract):
    expected_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    content: str = Field(min_length=10, max_length=12000)


class JobRequest(Contract):
    candidate_id: str = Field(pattern=r"^c[1-9][0-9]*$")


class CurrentServiceTest(JobRequest):
    launch_job_id: str = Field(pattern=r"^[a-f0-9]{32}$")


class EngineSourceRead(Contract):
    path: str = Field(min_length=1, max_length=240)
    start_line: int = Field(default=1, ge=1)
    max_lines: int = Field(default=100, ge=1, le=200)


class EngineSourceSearch(Contract):
    text: str = Field(min_length=2, max_length=160)
    limit: int = Field(default=30, ge=1, le=60)


class EngineSourcePatch(Contract):
    path: str = Field(min_length=1, max_length=240)
    expected_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    old_text: str | None = Field(default=None, min_length=1, max_length=16000)
    new_text: str | None = Field(default=None, max_length=16000)
    swiglu_benchmark_shape: list[Annotated[int, Field(strict=True)]] | None = Field(default=None, min_length=2, max_length=2)

    @model_validator(mode="after")
    def patch_input(self):
        from .software_templates import SWIGLU, SWIGLU_MODULE, operator_shape

        if self.swiglu_benchmark_shape is None:
            if self.old_text is None or self.new_text is None:
                raise ValueError("A text patch needs one original fragment and its replacement")
        elif (self.old_text is not None or self.new_text is not None or self.path != SWIGLU_MODULE
              or not operator_shape(SWIGLU, self.swiglu_benchmark_shape)):
            raise ValueError("Select only the registered SwiGLU module and packed benchmark shape")
        return self


class EngineReview(Contract):
    candidate_id: str = Field(pattern=r"^c[1-9][0-9]*$")
    expected_digest: str = Field(pattern=r"^[a-f0-9]{64}$", description="Use the current candidate's review_digest from engine_source_status; never its candidate digest or source_digest.")
