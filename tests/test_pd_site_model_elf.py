import hashlib
import json
import os
import stat
import struct
import subprocess
import sys
import time
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import pd_site_decode, pd_site_model_elf
from pilot_infra.pd_site_candidates import export_site_runtime
from tests.test_pd_site_decode import capture as capture
from tests.test_pd_site_observer import measurement, observer, publish
from tests.test_pd_site_observer_store import install, prelaunch
from tests.test_pd_site_observer_store import site as site
from tests.test_pd_site_probe import router as router

PIN = "a" * 64


@pytest.mark.parametrize("defect", ["none", "deleted", "second_path", "wrong_inode", "no_exec", "writable_exec", "not_elf", "wrong_offset", "partial_code", "expired"])
def test_linux_maps_and_backing_elf_are_cross_checked(tmp_path, monkeypatch, defect):
    area = "1000-2000"
    files = tmp_path / "map_files"
    files.mkdir()
    raw = bytearray(160)
    raw[:7] = b"\x7fELF\x02\x01\x01"
    raw[16:20] = b"\x03\x00\x3e\x00"
    struct.pack_into("<Q", raw, 32, 64)
    struct.pack_into("<HH", raw, 54, 56, 1)
    struct.pack_into("<IIQQQQQQ", raw, 64, 1, 5, 120, 120, 0, 40, 40, 4096)
    if defect == "not_elf":
        raw[0] = 0
    backing = files / area
    backing.write_bytes(raw)
    node = backing.stat()
    if not hasattr(os, "major"):
        monkeypatch.setattr(os, "major", lambda _: 8, raising=False)
        monkeypatch.setattr(os, "minor", lambda _: 9, raising=False)
    if sys.platform != "linux":
        monkeypatch.setattr(pd_site_model_elf, "_mapped_file", lambda proc, addr, identity: (proc / "map_files" / addr).open("rb"))
    inode = node.st_ino + int(defect == "wrong_inode")
    perm = {"no_exec": "r--p", "writable_exec": "rwxp"}.get(defect, "r-xp")
    path = "/usr/lib/mooncake/" + pd_site_model_elf.LIBRARY.decode()
    line = f"{area} {perm} 00000000 {os.major(node.st_dev):x}:{os.minor(node.st_dev):x} {inode} {path}"
    if defect == "wrong_offset":
        line = line.replace("00000000", "00001000")
    if defect == "partial_code":
        line = line.replace(area, "1000-1080")
        backing.rename(files / "1000-1080")
    if defect == "deleted":
        line += " (deleted)"
    if defect == "second_path":
        line += "\n" + line.replace("/usr/", "/extra/")
    (tmp_path / "maps").write_text(line + "\n", encoding="ascii")
    deadline = time.monotonic() + (-1 if defect == "expired" else 5)
    if defect == "none":
        assert pd_site_model_elf._loaded_digest(tmp_path, {}, deadline) == hashlib.sha256(raw).hexdigest()
    else:
        with pytest.raises((ValueError, TimeoutError)):
            pd_site_model_elf._loaded_digest(tmp_path, {}, deadline)


@pytest.mark.parametrize("case", ["original", "device", "wrong_inode", "changed_handle"])
def test_map_files_pins_and_validates_inode_before_opening_its_contents(monkeypatch, case):
    opened, released = [], []
    flags = getattr(os, "O_PATH", 0x200000)
    monkeypatch.setattr(os, "O_PATH", flags, raising=False)
    monkeypatch.setattr(os, "major", lambda _: 8, raising=False)
    monkeypatch.setattr(os, "minor", lambda _: 9, raising=False)
    proc = Path("/proc/7")
    def pin(path, mode):
        opened.append((path, mode))
        assert path == proc / "map_files/1000-2000" and mode == flags
        return 20
    def inspect(fd):
        return SimpleNamespace(st_dev=8, st_ino=10 if case == "wrong_inode" or fd == 21 and case == "changed_handle" else 9,
                               st_mode=stat.S_IFCHR if case == "device" else stat.S_IFREG)
    def readable(path, mode):
        assert path == Path("/proc/self/fd/20") and mode == "rb"
        opened.append((path, mode))
        return nullcontext(SimpleNamespace(fileno=lambda: 21))
    monkeypatch.setattr(os, "open", pin)
    monkeypatch.setattr(os, "close", released.append)
    monkeypatch.setattr(os, "fstat", inspect)
    monkeypatch.setattr(Path, "open", readable)
    mapping = pd_site_model_elf._mapped_file(proc, "1000-2000", (b"/mooncake/test", 8, 9, 9))
    if case == "original":
        with mapping as stream:
            assert stream.fileno() == 21
    else:
        with pytest.raises(ValueError), mapping:
            pytest.fail("A different inode became readable")
    assert len(opened) == (1 if case in {"device", "wrong_inode"} else 2)
    assert released == [20]


@pytest.mark.skipif(sys.platform != "linux", reason="Live Linux process mappings required")
def test_real_native_extension_mapping_matches_the_loaded_file(tmp_path):
    import ctypes
    import math
    import platform
    import shutil

    if platform.machine() != "x86_64" or not getattr(math, "__file__", None):
        pytest.skip("The qualified adapter requires an x86_64 ELF")
    directory = tmp_path / "mooncake"
    directory.mkdir()
    target = directory / pd_site_model_elf.LIBRARY.decode()
    shutil.copyfile(math.__file__, target)
    live = ctypes.CDLL(str(target))
    assert live._name == str(target)
    assert pd_site_model_elf._loaded_digest(Path("/proc/self"), {}, time.monotonic() + 5) == hashlib.sha256(target.read_bytes()).hexdigest()


@pytest.mark.parametrize("defect", ["none", "foreign_pid", "wrong_digest", "restarted", "missing", "no_pin", "expired"])
def test_inspect_every_model_rank_in_the_original_generation(capture, monkeypatch, defect):
    _, frozen, _, _ = capture
    frozen["native_elf_sha256"] = PIN
    visited, generations = [], []
    def read(proc, cache, deadline):
        visited.append(int(proc.name))
        assert deadline > time.monotonic()
        if defect == "missing":
            raise FileNotFoundError
        return "9" * 64 if defect == "wrong_digest" and len(visited) == 2 else PIN
    def observed(watch, netns):
        generations.append(watch)
        return {} if defect == "restarted" and len(generations) == 2 else frozen["engine_identity"]
    monkeypatch.setattr(pd_site_model_elf, "_loaded_digest", read)
    monkeypatch.setattr(pd_site_model_elf, "runtime_watch", lambda watch, ns: nullcontext(lambda: observed(watch, ns)))
    if defect == "foreign_pid":
        frozen["rank_pids"][0] += 80
    elif defect == "no_pin":
        del frozen["native_elf_sha256"]
    elif defect == "expired":
        frozen["lease_deadline"] = time.time() - 1
    if defect == "none":
        assert pd_site_model_elf.observe_model_elf(frozen) == PIN
        assert visited == frozen["rank_pids"] and len(generations) == 2
    else:
        with pytest.raises((OSError, ValueError)):
            pd_site_model_elf.observe_model_elf(frozen)
        if defect in {"foreign_pid", "no_pin", "expired"}:
            assert not visited


@pytest.mark.parametrize("defect", ["none", "foreign_task", "foreign_pid", "wrong_digest", "fenced", "stale", "replaced"])
def test_site_model_inspection_requires_active_original_observation(site, capture, monkeypatch, defect):
    root, _, local, _, _ = site
    _, engine, _, _ = capture
    before, _ = prelaunch(root, local, "decode")
    scope = before["scope"]
    base = root / "enrollments" / scope["run_id"]
    publish(base.with_suffix(".before.json"), {**before, "native_elf_sha256": PIN})
    service = observer(root)
    service.store.capture_baseline(scope["task_id"], scope["run_id"])
    source = {k: engine[k] for k in ("route_pid", "rank_pids", "engine_uid", "parallel")}
    info = {"state": "ready", "watch": engine["engine_watch"], "identity": engine["engine_identity"],
            "gpu_ids": engine["gpu_ids"], "netns": engine["engine_netns"], "health_status": 200,
            "image_digest": scope["image_digest"], "model_digest": scope["model_digest"],
            "capture": {**source, "loaded_sources": pd_site_decode.RDMA_SOURCES}}
    sample = measurement(scope, components={"engine": info})
    path = base.with_suffix(".readiness.json")
    if defect == "foreign_pid":
        info["capture"]["rank_pids"] = [81, 82]
    if defect == "stale":
        sample["valid_until"] = time.time() - 1
    if defect == "fenced":
        service.store.fence(scope)
    publish(path, sample)
    def inspect(watch, ns):
        if defect == "replaced":
            sample["components"]["engine"]["gpu_ids"] = [0, 1]
            publish(path, sample)
        return engine["engine_identity"]
    monkeypatch.setattr(pd_site_model_elf, "runtime_watch", lambda watch, ns: nullcontext(lambda: inspect(watch, ns)))
    monkeypatch.setattr(pd_site_model_elf, "_loaded_digest", lambda *args: "f" * 64 if defect == "wrong_digest" else PIN)
    if defect == "none":
        result = service.check_model_elf(scope["task_id"], scope["run_id"])
        assert result["status"] == "matched" and result["elf_sha256"] == PIN and result["rank_count"] == 2
        assert result["request_transport_verified"] is False and "pid" not in json.dumps(result)
    else:
        with pytest.raises(ValueError):
            service.check_model_elf("0" * 32 if defect == "foreign_task" else scope["task_id"], scope["run_id"])


@pytest.mark.parametrize("pin", [None, "1" * 64, PIN])
def test_router_cannot_replace_the_prelaunch_model_library(site, pin):
    root, _, frozen, _, _ = site
    before, _ = prelaunch(root, frozen, "prefill")
    scope = before["scope"]
    publish(root / "enrollments" / (scope["run_id"] + ".before.json"), {**before, "native_elf_sha256": PIN})
    store = observer(root).store
    store.capture_baseline(scope["task_id"], scope["run_id"])
    install(root, {**frozen, **({"native_elf_sha256": pin} if pin else {})})
    if pin == PIN:
        assert store.register_from_site(scope["task_id"], scope["run_id"])["enrollment"]["native_elf_sha256"] == PIN
    else:
        with pytest.raises(ValueError, match="baseline"):
            store.register_from_site(scope["task_id"], scope["run_id"])


def test_exported_site_command_reports_unavailable_original_without_side_effects(tmp_path):
    bundle = tmp_path / "runtime.pyz"
    export_site_runtime(bundle)
    result = subprocess.run([sys.executable, "-I", "-S", "-B", str(bundle), "check-rdma-model",
        "--state-dir", str(tmp_path), "--task-id", "a" * 32, "--run-id", "b" * 32], capture_output=True, text=True, timeout=20)
    assert result.returncode == 1 and not result.stderr
    assert json.loads(result.stdout)["status"] == "unconfirmed" and list(tmp_path.iterdir()) == [bundle]
