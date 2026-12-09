"""Container safety failures; these fixtures do not claim GPU runtime validation."""

import os
from types import SimpleNamespace

import pytest

from pilot_infra import container_runtime as cr
from pilot_infra.engine import SGLangEngine, VLLMEngine
from tests.test_pilot_infra import create, plan, setup, start


def test_never_fall_back_to_host_or_hide_daemon_failure(monkeypatch):
    with pytest.raises(ValueError, match="Docker container"):
        cr.image_admitted({"backend": "process"})
    monkeypatch.setattr(
        cr,
        "docker",
        lambda *a, **k: SimpleNamespace(returncode=1, stderr="permission denied", stdout=""),
    )
    with pytest.raises(ValueError, match="Cannot inspect"):
        cr.inspect("task")
    monkeypatch.setattr(
        cr,
        "docker",
        lambda *a, **k: SimpleNamespace(returncode=1, stderr="No such container", stdout=""),
    )
    assert cr.inspect("task") is None


def test_cleanup_rejects_replacement_id_or_wrong_owner(monkeypatch):
    removed = []
    obj = {"Id": "original", "Config": {"Labels": {"pilot.infra.task": "a"}}}
    monkeypatch.setattr(cr, "inspect", lambda name: obj)
    monkeypatch.setattr(cr, "docker", lambda args, **kw: removed.append(args))
    for labels, identity in [
        ({"pilot.infra.task": "b"}, "original"),
        ({"pilot.infra.task": "a"}, "replacement"),
    ]:
        with pytest.raises(ValueError, match="replaced or unowned"):
            cr.stop_owned("task", labels, identity)
    assert removed == []
    cr.stop_owned("task", {"pilot.infra.task": "a"}, "original")
    assert removed == [["rm", "-f", "original"]]


def test_container_contract_drops_caps_and_uses_fixed_image(monkeypatch):
    monkeypatch.setattr(os, "getuid", lambda: 1000, raising=False)
    monkeypatch.setattr(os, "getgid", lambda: 1000, raising=False)
    monkeypatch.setattr(cr, "image_admitted", lambda image: None)
    args = cr.base_args(
        "a",
        {"digest": "sha256:fixed"},
        {"pilot.infra.task": "a"},
        {"memory_gib": 6, "cpu_cores": 2},
        [("/models/a", "/model", True)],
        ["python3", "-m", "sglang.launch_server"],
        serving=True,
    )
    assert args[-3:] == ["sha256:fixed", "-m", "sglang.launch_server"]
    assert args[args.index("--network") + 1] == "none"
    assert args[args.index("--user") + 1] == "1000:1000"
    assert args[args.index("--publish") + 1] == "127.0.0.1::30000"
    assert "--read-only" in args and "--privileged" not in args
    with pytest.raises(ValueError, match="delimiter"):
        cr.base_args(
            "a", {"digest": "fixed"}, {}, {}, [("/model,other", "/model", True)], ["python3"]
        )


@pytest.mark.parametrize(("serving", "limit", "expected"), [(False, 640, 512), (True, None, 512), (True, 640, 640)])
def test_pid_budget_is_applied_only_to_service_container_creation_and_inspection(monkeypatch, serving, limit, expected):
    monkeypatch.setattr(os, "getuid", lambda: 1000, raising=False)
    monkeypatch.setattr(os, "getgid", lambda: 1000, raising=False)
    monkeypatch.setattr(cr, "image_admitted", lambda _: None)
    limits = {"pid_limit": limit} if limit is not None else {}
    image, command = {"digest": "fixed"}, ["python3"]
    args = cr.base_args("a", image, {}, limits, [], command, serving=serving)
    assert args[args.index("--pids-limit") + 1] == str(expected)
    host = {"Memory": 20 * 1024 ** 3, "MemorySwap": 20 * 1024 ** 3, "NanoCpus": 8 * 10 ** 9}
    for observed in (None, 640, 512, float(expected), True):
        host["PidsLimit"] = observed
        checks = cr.contract_checks({"HostConfig": host}, image, {}, limits, [], command, {}, "none", serving)
        assert checks["limits"] is (type(observed) is int and observed == expected)


@pytest.mark.parametrize("engine_type", [SGLangEngine, VLLMEngine])
def test_local_pid_acceptance_binds_the_grant_container_and_live_leaf(monkeypatch, engine_type):
    engine = object.__new__(engine_type)
    engine.task = {"id": "task", "plan": {}, "_resource_limits": {"pid_limit": 640}}
    with pytest.raises(ValueError, match="grant"):
        engine.limits()
    engine.task["plan"]["authorization_id"] = "c" * 32
    engine.image, engine.model = {"digest": "image"}, {"manifest_digest": "weights"}
    engine.candidate = {"id": "candidate", "digest": "digest", "serving": {}}
    obj = {"Id": "container", "State": {"Running": True, "StartedAt": "start"}, "Image": "image",
           "HostConfig": {"DeviceRequests": [{"DeviceIDs": ["0"]}]}}
    receipt = {"container_id": "container", "launch_nonce": "nonce", "pid_limit": 640}
    engine.inspect = lambda: obj
    engine.receipt = lambda _: receipt
    engine.layout = lambda _: ([], [], ["python3"], {"CUDA_VISIBLE_DEVICES": "0"})
    engine.registered_identity = lambda: True
    engine.network = lambda: {"Id": "network"}
    monkeypatch.setattr(cr, "contract_checks", lambda *_: {"limits": True})
    for observed in (None, 512, 640.0, 640):
        monkeypatch.setattr("pilot_infra.engine.container_pid_limit", lambda obj, current, observed=observed: observed)
        result = engine.verify_identity(ready=False)
        correct = type(observed) is int and observed == 640
        assert result["checks"]["pid_limit"] is correct and result["passed"] is correct
        assert engine.live_acceptance(result) is correct
    assert not engine.live_acceptance({**result, "effective_pid_limit": None})
    assert not engine.live_acceptance({**result, "checks": {}})
    for recorded in (512, 640.0, None):
        receipt["pid_limit"] = recorded
        assert not engine.verify_identity(ready=False)["passed"]
    del receipt["pid_limit"]
    assert not engine.verify_identity(ready=False)["passed"]
    engine.task["_resource_limits"] = {}
    monkeypatch.setattr("pilot_infra.engine.container_pid_limit", lambda *_: pytest.fail("unexpected cgroup read"))
    legacy = engine.verify_identity(ready=False)
    assert legacy["passed"] and "effective_pid_limit" not in legacy and engine.live_acceptance(legacy)
    receipt["pid_limit"] = 512
    assert not engine.verify_identity(ready=False)["passed"]


def test_vllm_is_separate_command_and_token_prompt_protocol(tmp_path):
    service = setup(tmp_path)
    assets = service.assets.read()
    assets["images"][0]["engine"] = "vllm"
    service.assets.path.write_text(__import__("json").dumps(assets))
    with pytest.raises(ValueError, match="page_size"):
        create(service, plan=plan(serving={"attention_backend": "auto", "page_size": 1}))
    task = start(service, create(service, plan=plan(serving={"attention_backend": "auto"})))
    candidate = service.candidate(
        task,
        {
            "request_id": "vllm-candidate",
            "serving": task["plan"]["serving"],
            "reason": "验证独立协议",
        },
    )
    engine = VLLMEngine(service.assets, task, candidate)
    assert "vllm.entrypoints.openai.api_server" in engine.command()
    assert "--max-model-len" in engine.command() and "--context-length" not in engine.command()
    engine.candidate["serving"]["page_size"] = 1
    with pytest.raises(ValueError, match="page_size"):
        engine.command()
    del engine.candidate["serving"]["page_size"]
    payload = engine.performance_payload(5, {"max_new_tokens": 2})
    assert payload["prompt"] == [1024] * 5 and payload["max_tokens"] == 2
    assert "input_ids" not in payload
    cr.admit_backend(engine.image, "auto")
    with pytest.raises(ValueError, match="not supported"):
        cr.admit_backend(engine.image, "triton")
    with pytest.raises(ValueError, match="not supported"):
        cr.admit_backend({"engine": "sglang"}, "flash_attn")


@pytest.mark.parametrize("page", [None, 1])
def test_local_sglang_command_and_live_page_size(tmp_path, monkeypatch, page):
    service = setup(tmp_path)
    task = start(service, create(service, plan=plan(serving={"page_size": page})))
    candidate = service.candidate(task, {"request_id": "page-candidate", "serving": task["plan"]["serving"], "reason": "核对实际分页大小"})
    engine = SGLangEngine(service.assets, task, candidate)
    command = engine.command()
    assert ("--page-size" in command) is (page is not None)
    if page:
        assert command[command.index("--page-size") + 1] == "1"
    obj = {"Id": "container", "State": {"Running": True, "StartedAt": "start"}, "Image": engine.image["digest"],
           "HostConfig": {"DeviceRequests": [{"DeviceIDs": ["0"]}]}}
    monkeypatch.setattr(engine, "inspect", lambda: obj)
    monkeypatch.setattr(engine, "receipt", lambda _: {"launch_nonce": "nonce", "container_id": "container"})
    monkeypatch.setattr(engine, "layout", lambda _: ([], [], command, {"CUDA_VISIBLE_DEVICES": "0"}))
    monkeypatch.setattr(engine, "network", lambda: {"Id": "network"})
    monkeypatch.setattr(engine, "endpoint", lambda: "http://127.0.0.1:1234")
    monkeypatch.setattr(cr, "contract_checks", lambda *_: {"command": True})
    for actual in (None, 64, 1):
        calls = []
        def read(address, port, container, inspect_current, *, calls=calls, actual=actual):
            calls.append((address, port, container["Id"], inspect_current()["Id"]))
            return actual
        monkeypatch.setattr("pilot_infra.engine.read_effective_page_size", read)
        result = engine.verify_identity(ready=False)
        assert result["passed"] is (page is None or actual == page)
        assert calls == ([] if page is None else [("127.0.0.1", 1234, "container", "container")])
        assert ("effective_page_size" in result) is (page is not None)
        if page:
            assert result["effective_page_size"] == actual and result["checks"]["page_size"] is (actual == page)
            if actual == page:
                assert engine.live_acceptance(result)
                for invalid in (True, 1.0, None):
                    assert not engine.live_acceptance({**result, "effective_page_size": invalid})


@pytest.mark.parametrize("observed", [1, 64])
def test_local_readiness_retries_delayed_scheduler_metadata(monkeypatch, observed):
    engine = object.__new__(SGLangEngine)
    engine.image = {}
    engine.candidate = {"serving": {"page_size": 1}}
    engine.registered_identity = lambda: True
    engine.inspect = lambda: {"Id": "id", "State": {"Running": True}}
    engine.receipt = lambda _: {"container_id": "id"}
    engine.endpoint = lambda: "http://127.0.0.1:4321"
    pending = {"passed": False, "effective_page_size": None, "checks": {"page_size": False, "command": True}}
    final = {"passed": observed == 1, "effective_page_size": observed, "checks": {"page_size": observed == 1, "command": True}}
    states = iter([pending, pending, final])
    engine.verify_identity = lambda: next(states)
    monkeypatch.setattr(cr, "image_admitted", lambda _: None)
    monkeypatch.setattr("pilot_infra.engine.httpx.get", lambda *_args, **_kwargs: SimpleNamespace(status_code=200))
    monkeypatch.setattr("pilot_infra.engine.time.sleep", lambda _: None)
    if observed == 1:
        assert engine.launch()["identity"] == final
    else:
        with pytest.raises(ValueError, match="readiness identity failed"):
            engine.launch()


def test_internal_bridge_endpoint_and_expired_acceptance(tmp_path, monkeypatch):
    service = setup(tmp_path)
    task = start(service, create(service))
    candidate = service.candidate(
        task,
        {
            "request_id": "endpoint-candidate",
            "serving": task["plan"]["serving"],
            "reason": "检查内部网络地址与验收失效",
        },
    )
    engine = SGLangEngine(service.assets, task, candidate)
    obj = {
        "NetworkSettings": {
            "Ports": {},
            "Networks": {
                engine.network_name(): {"IPAddress": "172.30.1.2", "NetworkID": "owned-network"}
            },
        }
    }
    monkeypatch.setattr(engine, "inspect", lambda: obj)
    monkeypatch.setattr(engine, "receipt", lambda obj: {})
    monkeypatch.setattr(engine, "network", lambda: {"Id": "owned-network"})
    assert engine.endpoint() == "http://172.30.1.2:30000"
    obj["NetworkSettings"]["Networks"][engine.network_name()]["NetworkID"] = "different-network"
    with pytest.raises(ValueError):
        engine.endpoint()
    accepted = {
        "container_id": "original",
        "started_at": "one",
        "image": "frozen",
        "config_digest": "candidate",
    }
    monkeypatch.setattr(engine, "verify_identity", lambda **kw: {"passed": True, **accepted})
    assert engine.live_acceptance(accepted)
    assert not engine.live_acceptance({**accepted, "started_at": "previous-start"})
    monkeypatch.setattr(engine, "verify_identity", lambda **kw: {"passed": False})
    assert not engine.live_acceptance(accepted)
