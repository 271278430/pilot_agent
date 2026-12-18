"""Owner-reviewed node assets and extensible compatibility contracts."""

from pathlib import PurePosixPath
from typing import Annotated, Literal
from urllib.parse import urlsplit

from pydantic import Field, model_validator

from .contracts import Contract
from .fleet_worker import (
    DEFAULT_PACKAGE_FILE_BYTES,
    DEFAULT_PACKAGE_FILES,
    MAX_ASSET_BYTES,
    MAX_PACKAGE_BYTES,
    MAX_PACKAGE_ENTRIES,
    MAX_PACKAGE_FILE_BYTES,
    MAX_PACKAGE_FILES,
    MIN_ASSET_BYTES,
)


class DedicatedImageStore(Contract):
    root: str = Field(pattern=r"^/(?:[A-Za-z0-9_.-]+/)+pilot-[A-Za-z0-9_.-]+$", max_length=200)
    daemon_id: str = Field(pattern=r"^[A-Za-z0-9:-]{12,128}$")


def require_shared_backend(executor):
    if executor.get("image_store"):
        raise ValueError("该配方尚未接入登记的独立镜像仓；当前执行器支持受管推理工作流")
    return executor


class ExecutorInspect(Contract):
    server_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    expected_revision: int = Field(ge=1)
    root: str | None = Field(default=None, min_length=8, max_length=240)
    asset_root: str | None = Field(default=None, min_length=8, max_length=240)
    image_store: DedicatedImageStore | None = None

    @model_validator(mode="after")
    def private_root(self):
        if self.root is None:
            if self.asset_root or self.image_store:
                raise ValueError("填写资源目录时也需提供执行根")
            return self
        path = PurePosixPath(self.root)
        if self.image_store:
            store = PurePosixPath(self.image_store.root)
            assets = PurePosixPath(self.asset_root or self.root + "/assets")
            if (store.parent != path.parent or store == path or ".." in store.parts
                    or store.is_relative_to(assets) or assets.is_relative_to(store)):
                raise ValueError("独立镜像仓必须与执行根同属已审阅的节点数据目录，且与执行根、资产根互不覆盖")
        if (
            not path.is_absolute()
            or ".." in path.parts
            or len(path.parts) < 3
            or not path.name.startswith("pilot-")
            or path.parts[1] in {"etc", "proc", "sys", "dev", "run", "boot", "bin", "sbin", "usr"}
        ):
            raise ValueError("执行根必须是明确的Pilot专属绝对目录，例如/data/pilot-executor")
        if self.asset_root is not None:
            assets = PurePosixPath(self.asset_root)
            if (
                not assets.is_absolute()
                or ".." in assets.parts
                or len(assets.parts) < 3
                or assets.parts[1]
                in {"etc", "proc", "sys", "dev", "run", "boot", "bin", "sbin", "usr"}
                or assets == path
                or path.is_relative_to(assets)
            ):
                raise ValueError("资源目录需为节点专属绝对目录，不能覆盖执行根或系统目录")
        return self


class ExecutorUpdate(ExecutorInspect):
    enabled: bool = False
    root: str = Field(min_length=8, max_length=240)


class AssetSource(Contract):
    kind: Literal["huggingface", "oci", "existing"]
    location: str = Field(min_length=1, max_length=400)
    revision: str = Field(default="", max_length=100)
    endpoint: Literal["https://huggingface.co", "https://hf-mirror.com"] = "https://huggingface.co"

    @model_validator(mode="after")
    def fixed_source(self):
        import re

        if self.kind == "huggingface":
            if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", self.location):
                raise ValueError("模型仓库需为组织/仓库")
            if not re.fullmatch(r"[a-f0-9]{40}", self.revision):
                raise ValueError("先解析并审阅完整40位模型revision，不能使用浮动main")
        elif self.kind == "oci":
            if not re.fullmatch(r"[A-Za-z0-9./:_-]+@sha256:[a-f0-9]{64}", self.location):
                raise ValueError("下载镜像需要registry/repository@sha256固定摘要")
        elif not (
            self.location.startswith("sha256:") or PurePosixPath(self.location).is_absolute()
        ):
            raise ValueError("导入现有模型使用节点绝对路径，镜像使用完整镜像ID")
        if self.kind == "existing" and (
            ".." in PurePosixPath(self.location).parts or "," in self.location
        ):
            raise ValueError("资产路径不能包含父目录跳转或挂载分隔符")
        if any(c in self.location for c in ("\n", "\r", "\x00")):
            raise ValueError("Invalid asset source")
        return self


class PackageSelection(Contract):
    container_id: str = Field(pattern=r"^[a-f0-9]{64}$")
    image_id: str = Field(pattern=r"^sha256:[a-f0-9]{64}$")
    site_packages: str = Field(pattern=r"^/(?:\.?[A-Za-z0-9_-][A-Za-z0-9_.-]*/)+(?:site|dist)-packages$", max_length=240)
    entries: list[str] = Field(min_length=1, max_length=MAX_PACKAGE_ENTRIES)
    max_bytes: int = Field(ge=1, le=MAX_PACKAGE_BYTES)
    max_files: int = Field(default=DEFAULT_PACKAGE_FILES, ge=1, le=MAX_PACKAGE_FILES, strict=True)
    max_file_bytes: int = Field(default=DEFAULT_PACKAGE_FILE_BYTES, ge=1, le=MAX_PACKAGE_FILE_BYTES, strict=True)
    include_wheel_records: bool = Field(default=False, strict=True)

    @model_validator(mode="after")
    def package_names(self):
        import re

        if (len(set(self.entries)) != len(self.entries)
                or any(not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.+-]{0,149}", name) for name in self.entries)):
            raise ValueError("运行材料需要无重复的 Python 包文件或目录名称")
        return self


class RuntimePackages(PackageSelection):
    manifest_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class PackagePreview(Contract):
    server_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    selection: PackageSelection


class AssetSave(Contract):
    request_id: str = Field(pattern=r"^[A-Za-z0-9_-]{8,100}$")
    expected_revision: int = Field(default=0, ge=0)
    asset_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")
    server_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    kind: Literal["model", "image"]
    label: str = Field(min_length=2, max_length=100)
    source: AssetSource
    max_bytes: int = Field(default=10 * 1024**3, ge=MIN_ASSET_BYTES, le=MAX_ASSET_BYTES)
    stack_id: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_-]{1,80}$")
    runtime_packages: RuntimePackages | None = None

    @model_validator(mode="after")
    def source_kind(self):
        if self.runtime_packages and (self.kind != "image" or
                (self.source.kind == "existing" and self.source.location != self.runtime_packages.image_id)):
            raise ValueError("运行依赖必须绑定同一基础镜像")
        if self.kind == "model" and self.source.kind == "oci":
            raise ValueError("Model cannot use OCI source")
        if self.kind == "image" and (self.source.kind == "huggingface" or not self.stack_id):
            raise ValueError("镜像必须绑定兼容栈配方")
        if self.kind == "image" and self.source.kind == "existing":
            import re

            if not re.fullmatch(r"sha256:[a-f0-9]{64}", self.source.location):
                raise ValueError("导入镜像需要完整镜像ID")
        return self


class NodeModelSource(Contract):
    kind: Literal["node_model"]
    location: str = Field(pattern=r"^[a-f0-9]{64}$")


class AssetProposal(AssetSave):
    source: AssetSource | NodeModelSource

    @model_validator(mode="after")
    def discovered_kind(self):
        if self.source.kind == "node_model" and self.kind != "model":
            raise ValueError("节点模型候选只能登记为模型")
        return self


class AssetAction(Contract):
    asset_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")
    expected_revision: int = Field(ge=1)
    request_id: str = Field(pattern=r"^[A-Za-z0-9_-]{8,100}$")
    acquisition: Literal["prefer_local", "local_only"] = "prefer_local"
    probe_gpu_id: int | None = Field(default=None, strict=True, ge=0, le=127)
    probe_model_asset_id: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_-]{1,80}$")


class AssetStatus(Contract):
    operation_id: str = Field(pattern=r"^[a-f0-9]{32}$")


class RegistrationRetirementReview(Contract):
    proposal_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    expected_digest: str = Field(pattern=r"^[a-f0-9]{64}$")
    expected_revision: int = Field(strict=True, ge=1)


class RetirementConsumers(Contract):
    task_ids: list[Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]] = Field(max_length=32)
    digest: str = Field(pattern=r"^[a-f0-9]{64}$")


class RegistrationRetirement(RegistrationRetirementReview):
    consumer_review: RetirementConsumers | None = None


class StackMatch(Contract):
    server_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    asset_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")
    capabilities: list[Literal["chat", "completions", "logprobs", "tensor_parallel", "pd"]] = Field(
        default_factory=lambda: ["chat"], max_length=5
    )


class ModelMetadata(Contract):
    server_id: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_-]{1,64}$")
    repository: str = Field(pattern=r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
    revision: str = Field(default="main", pattern=r"^[A-Za-z0-9_.-]{1,100}$")
    endpoint: Literal["https://huggingface.co", "https://hf-mirror.com"] = "https://huggingface.co"


class CompatibilityReference(Contract):
    source_id: Literal["sglang", "vllm", "musa", "ascend"]


class RuntimeConstraint(Contract):
    package: Literal["torch", "torch_musa", "torch_npu", "sglang", "vllm", "ray", "mooncake"]
    version: str = Field(min_length=1, max_length=80)


class StackRecipe(Contract):
    id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")
    label: str = Field(min_length=2, max_length=120)
    vendor: str = Field(min_length=1, max_length=100)
    platform: Literal["cuda", "musa", "ascend"]
    architecture: Literal["x86_64", "aarch64"] = "x86_64"
    engine: Literal["sglang", "vllm"]
    model_types: list[str] = Field(min_length=1, max_length=100)
    capabilities: list[Literal["chat", "completions", "logprobs", "tensor_parallel", "pd"]] = Field(
        default_factory=lambda: ["chat"]
    )
    evidence_url: str = Field(max_length=600)
    evidence_note: str = Field(min_length=10, max_length=1600)
    minimum_driver: str = Field(default="", max_length=40)
    quantizations: list[str] = Field(default_factory=lambda: ["none"], min_length=1, max_length=30)
    runtime_versions: list[RuntimeConstraint] = Field(default_factory=list, max_length=10)
    python_path: str | None = Field(default=None, max_length=240)
    image_probe_profile: Literal["standard", "sglang_pd", "sglang_ngram", "vllm_parallel"] = "standard"
    attention_backends: list[str] = Field(min_length=1, max_length=4)
    device_templates: list[str] = Field(default_factory=list, max_length=8)
    shared_devices: list[str] = Field(default_factory=list, max_length=8)
    verified: bool = False

    @model_validator(mode="after")
    def supported_devices(self):
        import re

        url = urlsplit(self.evidence_url)
        if url.scheme != "https" or not url.hostname or url.username or url.password:
            raise ValueError("兼容配方需要可追溯HTTPS支持资料，不在URL中放凭据")
        if self.image_probe_profile == "sglang_pd" and (self.engine != "sglang" or "pd" not in self.capabilities):
            raise ValueError("SGLang PD完整导入核验仅适用于声明PD能力的SGLang兼容栈")
        if self.image_probe_profile == "sglang_ngram" and (self.engine != "sglang" or self.platform != "cuda"):
            raise ValueError("NGRAM 镜像核验需要 CUDA SGLang 兼容栈")
        if self.image_probe_profile == "vllm_parallel" and self.engine != "vllm":
            raise ValueError("vLLM 并行参数核验需要 vLLM 镜像")
        if self.python_path is not None:
            paths = self.python_path.split(":")
            reserved = {"dev", "jit", "model", "pilot-driver", "pilot-packages", "proc", "runtime", "sys", "tmp"}
            if (len(paths) > 4 or len(set(paths)) != len(paths)
                    or any(not re.fullmatch(r"/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*", path)
                           or any(part in {".", ".."} for part in path.split("/"))
                           or path.split("/")[1] in reserved for path in paths)):
                raise ValueError("Python路径须为最多四个不重复的镜像内固定绝对目录，不能指向任务挂载或临时目录")
        prefixes = {"musa": ("musa", "mtgpu", "mtgpu."), "ascend": ("davinci",)}
        if self.platform != "cuda":
            if not self.device_templates:
                raise ValueError("非CUDA配方必须明确单设备节点，不允许透传全部设备")
            for template in self.device_templates:
                if not any(template == "/dev/" + p + "{index}" for p in prefixes[self.platform]):
                    raise ValueError("Invalid platform device template")
        elif self.device_templates or self.shared_devices:
            raise ValueError("CUDA uses NVIDIA UUID device requests")
        allowed = {
            "/dev/musa_ctl",
            "/dev/mtgpu_ctl",
            "/dev/davinci_manager",
            "/dev/devmm_svm",
            "/dev/hisi_hdc",
        }
        if any(d not in allowed for d in self.shared_devices):
            raise ValueError("Invalid shared accelerator control device")
        if any(not re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", m) for m in self.model_types):
            raise ValueError("Invalid model type")
        if self.verified:
            raise ValueError("验证状态只能由实际运行回执产生，不能手工勾选")
        if any(not re.fullmatch(r"[a-z0-9_]{1,40}", b) for b in self.attention_backends):
            raise ValueError("Invalid engine backend name")
        return self


class StackSave(Contract):
    expected_revision: int = Field(default=0, ge=0)
    recipe: StackRecipe


class OwnerRegistrationDraft(Contract):
    kind: Literal["asset", "stack"]
    registration: dict
