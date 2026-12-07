import hashlib
import io
import json
import sys
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from pilot_host.business_cli import main
from pilot_infra import pd_state_batch_material as material
from pilot_infra import pd_state_batch_worker as worker
from pilot_infra.pd_transport_benchmark import expected_digest

RUN = "1" * 32
NONCE = "2" * 32
RANK = 1
SECRET = bytes(range(32))
ARTIFACT = "a" * 64
IMAGE = "b" * 64


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def request(role):
    return {
        "run": RUN,
        "role": role,
        "rank": RANK,
        "challenge": NONCE,
        "key": SECRET.hex(),
        "artifact": ARTIFACT,
    }


def destination():
    binding = {
        "run": RUN,
        "rank": RANK,
        "challenge": NONCE,
        "size": worker.SIZE,
        "session": "127.0.0.3:42001",
        "address": 0x80000000,
    }
    return {**binding, "hmac": worker._fingerprint(SECRET, binding)}


def test_cli_exports_all_dependencies_and_can_freeze_the_standalone_entry(tmp_path, capsys):
    target = tmp_path / "guest.zip"
    main(["--root", str(tmp_path), "distributed", "export-state-batch", "--output", str(target)])
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["archive_sha256"] == sha(target.read_bytes()) and list(tmp_path.iterdir()) == [
        target
    ]
    with zipfile.ZipFile(target) as z:
        assert set(z.namelist()) == {
            "manifest.json",
            "transport_load_worker.py",
            "pd_model_transport_ports.py",
            "pd_container.py",
        }
        manifest = json.loads(z.read("manifest.json"))
        assert sha(z.read("manifest.json")) == receipt["manifest_sha256"]
        assert "native_fixture_worker" not in z.read("transport_load_worker.py").decode()
        for name, digest in manifest["files"].items():
            assert sha(z.read(name)) == digest == receipt["files"][name]
            compile(z.read(name), name, "exec")
        source = z.read(manifest["entrypoint"])
        assert manifest["freeze"] == {"state_batch_worker_sha256": sha(source)} == receipt["freeze"]
        scope = {"__name__": "public_guest"}
        exec(compile(source, manifest["entrypoint"], "exec"), scope)
        pins = {name: sha(z.read(name + ".py")) for name in material.SUPPORT}
        assert scope["DEPENDENCIES"] == pins
        for digest in pins.values():
            assert digest.encode() in source


def test_concurrent_reexport_only_reuses_identical_archives(tmp_path):
    target = tmp_path / "repeat.zip"
    with ThreadPoolExecutor(max_workers=4) as pool:
        receipts = list(pool.map(lambda _: material.export_state_batch(target), range(4)))
    assert all(item == receipts[0] for item in receipts)
    assert sorted(tmp_path.iterdir()) == [target]
    other = tmp_path / "other.zip"
    assert material.export_state_batch(other)["archive_sha256"] == receipts[0]["archive_sha256"]
    other.write_bytes(b"existing user file")
    with pytest.raises(FileExistsError):
        material.export_state_batch(other)
    assert other.read_bytes() == b"existing user file"
    with pytest.raises(ValueError):
        material.export_state_batch(tmp_path / "folder")


def test_changed_guest_support_fails_before_native_import(tmp_path, monkeypatch):
    sources, _ = material.state_batch_material()
    for name, raw in sources.items():
        (tmp_path / name).write_bytes(raw)
    monkeypatch.setattr(
        worker, "DEPENDENCIES", {n: sha(sources[n + ".py"]) for n in material.SUPPORT}
    )
    monkeypatch.setitem(sys.modules, "pd_container", None)
    monkeypatch.setitem(sys.modules, "pd_model_transport_ports", None)
    assert len(worker._load_support(tmp_path)) == 2
    with (tmp_path / "pd_model_transport_ports.py").open("ab") as f:
        f.write(b"\n# changed")
    with pytest.raises(ValueError, match="Changed guest support"):
        worker._load_support(tmp_path)


@pytest.mark.parametrize(
    "fault",
    [
        "role",
        "run",
        "rank",
        "size",
        "port",
        "unregistered_address",
        "key",
        "shape",
        "port_override",
        "bool_rank",
    ],
)
def test_no_unattested_receiver_or_variable_transfer(fault):
    desc = destination()
    local = {k: v for k, v in desc.items() if k != "hmac"}
    msg = {"session": desc["session"], "descriptor": desc}
    if fault == "role":
        msg["session"] = desc["session"] = "127.0.0.2:42001"
    elif fault == "run":
        desc["run"] = "3" * 32
    elif fault == "rank":
        desc["rank"] = 0
    elif fault == "size":
        desc["size"] = 1
    elif fault == "port":
        msg["session"] = desc["session"] = "127.0.0.3:80"
    elif fault == "unregistered_address":
        desc["address"] += 1
    elif fault == "key":
        desc["hmac"] = "0" * 64
    elif fault == "shape":
        desc["lengths"] = [64]
    elif fault == "port_override":
        msg["session"] = "192.0.2.1:42001"
    else:
        desc["rank"] = True
    with pytest.raises(ValueError):
        worker._destination(msg, binding=local, key=SECRET, host="127.0.0.3")


class CpuBuffer:
    """Exercise only the guest wire protocol. No hardware or model is used."""

    def __init__(self, b):
        self.contents = b

    def to(self, device):
        assert device == "musa:0"
        return self

    def cpu(self):
        return self

    def numpy(self):
        return self

    def tobytes(self):
        return bytes(self.contents)

    def data_ptr(self):
        return 0x40000000


@pytest.mark.parametrize(
    ("role", "interrupt"), [("prefill", False), ("decode", False), ("prefill", True)]
)
def test_public_worker_on_simulated_runtime_uses_fixed_geometry_observes_and_releases(
    role, interrupt, tmp_path, monkeypatch
):
    native_file = tmp_path / "mooncake/engine.test.so"
    native_file.parent.mkdir()
    native_file.touch()
    monkeypatch.setattr(worker, "CODE", tmp_path)
    torch = SimpleNamespace(
        musa=SimpleNamespace(device_count=lambda: 1),
        uint8="uint8",
        frombuffer=lambda b, dtype: CpuBuffer(b),
    )
    monkeypatch.setitem(sys.modules, "torch", torch)
    monkeypatch.setitem(sys.modules, "torch_musa", SimpleNamespace())
    registered = []
    written = []
    engine = SimpleNamespace(
        initialize=lambda *args: 0,
        get_rpc_port=lambda: 42170,
        register_memory=lambda a, n: registered.append((a, n)) or 0,
        unregister_memory=lambda a: registered.remove((a, worker.SIZE)) or 0,
        batch_transfer_sync_write=lambda *args: written.append(args) or 0,
    )
    monkeypatch.setitem(
        sys.modules,
        "mooncake",
        SimpleNamespace(
            engine=SimpleNamespace(__file__=str(native_file), TransferEngine=lambda: engine)
        ),
    )
    runtime = SimpleNamespace(mapped_transfer_processes=lambda *_: 1)
    observer = SimpleNamespace(
        ROLES={"decode": "127.0.0.3"},
        listen_snapshot=lambda *_: None,
        identify_listeners=lambda *_: {"data": {"port": 42171}},
    )
    cfg = SimpleNamespace(
        run_id=RUN,
        role=role,
        host="127.0.0.3" if role == "decode" else "127.0.0.2",
        tp_size=2,
        state_batch_worker_sha256=ARTIFACT,
        transfer_native_sha256=IMAGE,
        deadline=time.time() + 120,
    )
    frames = [request(role)]
    if role == "prefill":
        d = destination()
        frames.append({"session": d["session"], "descriptor": d})
    frames.extend([{"observe": True}, {"close": False if interrupt else True}])
    stream = io.BytesIO(b"".join(json.dumps(f).encode() + b"\n" for f in frames))
    seen = []

    def run():
        worker.exercise_rank(
            runtime,
            observer,
            cfg,
            ARTIFACT,
            IMAGE,
            {native_file.name: (0, 1)},
            stream,
            lambda **fields: seen.append(fields),
        )

    if interrupt:
        with pytest.raises(ValueError, match="shutdown"):
            run()
    else:
        run()
    assert not registered
    assert seen[0]["stage"] == "ready" and seen[0]["authenticated_engine"] == IMAGE
    before = expected_digest(RUN, NONCE, role, RANK)
    observed = next(x for x in seen if x["stage"] == "observed")
    assert observed["before"] == observed["after"] == before
    assert (seen[-1]["stage"] == "closed") == (not interrupt)
    if role == "prefill":
        addr, source, target, sizes = written[0]
        assert addr == d["session"] and sizes == [512 * 1024] * 12
        assert source == [0x40000000 + i * 512 * 1024 for i in range(12)]
        assert target == [d["address"] + i * 512 * 1024 for i in range(12)]
    else:
        assert not written and seen[0]["descriptor"]["size"] == worker.SIZE
