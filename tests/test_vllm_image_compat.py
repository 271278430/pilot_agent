import hashlib
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra.vllm_compat import uuid_compatible_source


def test_cuda_mapper_for_pinned_interface_uses_nvml_uuid_with_reordered_devices(monkeypatch):
    from pilot_infra.vllm_compat import UUID_LOOKUP

    gpu_ids = ["GPU-10000000-0000-4000-8000-000000000007", "GPU-20000000-0000-4000-8000-000000000002"]
    inventory = {gpu_ids[0]: 7, gpu_ids[1]: 2}
    calls = []
    nvml = SimpleNamespace(nvmlInit=lambda: calls.append("init"), nvmlShutdown=lambda: calls.append("stop"),
        nvmlDeviceGetHandleByUUID=inventory.__getitem__, nvmlDeviceGetIndex=lambda handle: handle)
    monkeypatch.setitem(sys.modules, "vllm.utils", SimpleNamespace(import_pynvml=lambda: nvml))
    source = """class Platform:
    device_control_env_var = 'CUDA_VISIBLE_DEVICES'
    @classmethod
    def device_id_to_physical_device_id(cls, device_id):
        if os.environ.get(cls.device_control_env_var):
            physical_device_id = os.environ[cls.device_control_env_var].split(',')[device_id]
""" + UUID_LOOKUP + "\n        return device_id"
    namespace = {"os": os}
    exec(source, namespace)
    resolve = namespace["Platform"].device_id_to_physical_device_id
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", ",".join(gpu_ids))
    assert [resolve(0), resolve(1)] == [7, 2] and calls == ["init", "stop", "init", "stop"]
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "1,0")
    assert [resolve(0), resolve(1)] == [1, 0]
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "GPU-invalid")
    with pytest.raises(KeyError):
        resolve(0)
    assert calls[-2:] == ["init", "stop"]


def test_only_reviewed_source_is_wrapped_and_unrecognized_engine_must_prove_each_device(tmp_path, monkeypatch):
    from pilot_infra import fleet_worker, vllm_compat

    source = Path(vllm_compat.__file__).read_text(encoding="utf-8")
    command = ["python3", "-m", "vllm.entrypoints.openai.api_server"]
    assert fleet_worker.vllm_uuid_command(command, source) == ["python3", "-B", "-c", source, *command]
    with pytest.raises(ValueError, match="reviewed UUID"):
        fleet_worker.vllm_uuid_command(command, source + " ")
    visible = "GPU-00000001-0000-4000-8000-000000000001,GPU-00000002-0000-4000-8000-000000000002"
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", visible)
    monkeypatch.setattr(vllm_compat.importlib.metadata, "distribution", lambda name: SimpleNamespace(version="other"))
    monkeypatch.setattr(vllm_compat.tempfile, "mkdtemp", lambda **kwargs: str(tmp_path))
    calls = []
    def fail_check(args, *, env, check, timeout):
        calls.append(args)
        assert check and timeout > 0 and env["CUDA_VISIBLE_DEVICES"] == visible
        raise RuntimeError("NVML could not prove the selected cards")
    monkeypatch.setattr(vllm_compat.subprocess, "run", fail_check)
    monkeypatch.setattr(os, "execvpe", lambda *args: pytest.fail("unverified engine started"))
    with pytest.raises(RuntimeError, match="could not prove"):
        vllm_compat.launch(command)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "1,2")
    with pytest.raises(RuntimeError, match="reviewed physical"):
        vllm_compat.launch(command)
    assert len(calls) == 1 and calls[0][-1] == vllm_compat.CHECK_DEVICES


def test_container_source_overlay_requires_both_exact_files_and_leaves_image_files_unchanged(tmp_path, monkeypatch):
    from pilot_infra import vllm_compat

    package = tmp_path / "image" / "vllm"
    platforms = package / "platforms"
    platforms.mkdir(parents=True)
    mapper, cuda = platforms / "interface.py", platforms / "cuda.py"
    mapper.write_bytes(b"            return int(physical_device_id)\n")
    cuda.write_bytes(b"cuda runtime")
    distribution = SimpleNamespace(version="0.10.2", locate_file=lambda name: package)
    assert vllm_compat.package_overlay(distribution, tmp_path) is None
    monkeypatch.setattr(vllm_compat, "CUDA_SHA256", hashlib.sha256(cuda.read_bytes()).hexdigest())
    assert vllm_compat.package_overlay(distribution, tmp_path) is None
    monkeypatch.setattr(vllm_compat, "INTERFACE_SHA256", hashlib.sha256(mapper.read_bytes()).hexdigest())
    if os.name == "nt":
        monkeypatch.setattr(Path, "symlink_to", lambda self, target, **kwargs: os.link(target, self))
    overlay = vllm_compat.package_overlay(distribution, tmp_path)
    assert (overlay / "vllm/platforms/cuda.py").samefile(cuda)
    assert "nvmlDeviceGetHandleByUUID" in (overlay / "vllm/platforms/interface.py").read_text()
    assert mapper.read_bytes() == b"            return int(physical_device_id)\n"


@pytest.mark.parametrize("defect", [None, "cuda_order", "nvml_order", "extra_card", "count_failed"])
def test_runtime_probe_requires_cuda_and_nvml_to_match_every_reviewed_uuid(monkeypatch, defect):
    import ctypes
    import uuid

    from pilot_infra.vllm_compat import CHECK_DEVICES, CUDA_IDENTITY

    expected = [uuid.UUID(int=7), uuid.UUID(int=2)]
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", ",".join("GPU-" + str(value) for value in expected))
    def count(pointer):
        pointer._obj.value = 3 if defect == "extra_card" else 2
        return int(defect == "count_failed")
    def handle(pointer, index):
        pointer._obj.value = index + 10
        return 0
    def device(pointer, slot):
        index = slot.value - 10
        pointer._obj[:] = expected[1-index if defect == "cuda_order" else index].bytes
        return 0
    def nvml(index):
        return ("GPU-" + str(expected[1-index if defect == "nvml_order" else index])).encode("ascii")
    monkeypatch.setattr(ctypes, "CDLL", lambda lib: SimpleNamespace(cuInit=lambda flags: 0, cuDeviceGetCount=count,
        cuDeviceGet=handle, cuDeviceGetUuid_v2=device))
    driver = {}
    exec(CUDA_IDENTITY, driver)
    monkeypatch.setitem(sys.modules, "pilot_cuda_identity", SimpleNamespace(device_uuid=driver["device_uuid"], device_count=driver["device_count"]))
    monkeypatch.setitem(sys.modules, "vllm.platforms", SimpleNamespace(current_platform=SimpleNamespace(get_device_uuid=nvml)))
    if defect:
        with pytest.raises(RuntimeError):
            exec(CHECK_DEVICES, {})
    else:
        exec(CHECK_DEVICES, {})


def test_local_and_remote_cuda_launch_keep_reviewed_device_order_and_use_the_same_pinned_adapter(tmp_path, monkeypatch):
    from pilot_infra import container_runtime, fleet_worker, vllm_compat
    from pilot_infra.engine import VLLMEngine
    from pilot_infra.remote_engine import RemoteEngine

    uuids = ["GPU-10000000-0000-4000-8000-000000000007", "GPU-20000000-0000-4000-8000-000000000002"]
    ids = [7, 2]
    source = Path(vllm_compat.__file__).read_text(encoding="utf-8")
    serving = {"attention_backend": "auto", "disable_cuda_graph": True, "context_length": 512, "mem_fraction_static": 0.4,
               "parallel": {"tensor_parallel_size": 1, "pipeline_parallel_size": 2, "pipeline_layers": [3, 5]}}
    local = object.__new__(VLLMEngine)
    local.task = {"id": "a" * 32, "plan": {"gpu_ids": ids, "serving": serving}, "state": {}}
    local.candidate = {"digest": "f" * 64, "serving": serving}
    local.image = {"engine": "vllm", "platform": "cuda", "stack_recipe": {"platform": "cuda", "engine": "vllm"},
        "environment": {"packages": {"vllm": "0.10.2"}, "cli_diagnostics": {"vllm_server_help": {"available_flags": ["--worker-cls"]}}}}
    local.model = {"id": "model", "path": str(tmp_path)}
    local.paths = lambda: (tmp_path, tmp_path, tmp_path)
    def binding(image, selected):
        assert selected == ids
        return [], [], {"CUDA_VISIBLE_DEVICES": ",".join(uuids)}
    monkeypatch.setattr(container_runtime, "gpu_spec", binding)
    _, _, command, env = local.layout("nonce")
    assert command[:4] == ["python3", "-B", "-c", source] and fleet_worker.LAYOUT_BOOT in command
    assert env["CUDA_VISIBLE_DEVICES"] == ",".join(uuids) and env["VLLM_PP_LAYER_PARTITION"] == "3,5"
    remote = object.__new__(RemoteEngine)
    remote.task, remote.model, remote.candidate, remote.image = local.task, local.model, local.candidate, local.image
    remote.executor = {"machine_identity": "test-node",
                       "probe": {"worker_sha256": hashlib.sha256(Path(fleet_worker.__file__).read_bytes()).hexdigest()}}
    class Submitted(Exception):
        pass
    def call(action, payload):
        if action == "probe":
            return {"boot_id": "boot"}
        if action == "lookup":
            return None
        assert action == "submit"
        request = payload["request"]
        assert request["gpu_ids"] == ids and request["reviewed_parallel"] == serving["parallel"]
        launched = fleet_worker.node_engine_command(request, payload["operation_id"], None)
        observed = fleet_worker.observed_layout_command(launched, remote.candidate, remote.image, request["layout_observer"])
        bounded = fleet_worker.vllm_uuid_command(observed, request["vllm_uuid_compat"])
        assert bounded[:4] == command[:4] and fleet_worker.LAYOUT_BOOT in bounded
        raise Submitted
    remote.call = call
    with pytest.raises(Submitted):
        remote.operation("launch")


def test_uuid_to_nvml_index_is_exact_and_numeric_behavior_is_preserved(monkeypatch):
    source = """def device_id_to_physical_device_id(device_id: int) -> int:
    if "CUDA_VISIBLE_DEVICES" in os.environ:
        device_ids = os.environ["CUDA_VISIBLE_DEVICES"].split(",")
        physical_device_id = device_ids[device_id]
        return int(physical_device_id)
    return device_id
"""
    calls = []
    namespace = {
        "os": os,
        "pynvml": SimpleNamespace(
            nvmlInit=lambda: calls.append("init"),
            nvmlShutdown=lambda: calls.append("shutdown"),
            nvmlDeviceGetHandleByUUID=lambda uuid: {"uuid": uuid},
            nvmlDeviceGetIndex=lambda handle: 7 if handle["uuid"] == "GPU-authorized" else -1,
        ),
    }
    exec(uuid_compatible_source(source), namespace)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "GPU-authorized")
    assert namespace["device_id_to_physical_device_id"](0) == 7
    assert calls == ["init", "shutdown"]
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "7")
    assert namespace["device_id_to_physical_device_id"](0) == 7
    assert len(calls) == 2
    with pytest.raises(ValueError, match="differs"):
        uuid_compatible_source(source.replace("return int(physical_device_id)", "return device_id"))
