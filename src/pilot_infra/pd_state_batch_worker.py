"""Guest program for an approved, single-rank MUSA transfer of twelve 512 KiB blocks.

The export command pins its two support modules in this source before hashing the worker.
Run it only through the task's registered state-batch container entry point.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import signal
import sys
import time
import types
from pathlib import Path

DEPENDENCIES = {}  # Replaced by the material exporter.
BLOCK = 512 * 1024
BLOCKS = 12
SIZE = BLOCK * BLOCKS
CODE = Path("/code")


def _require(value, reason):
    if not value:
        raise ValueError(reason)


def _message(stream):
    line = stream.readline(8193)
    _require(
        line.endswith(b"\n") and len(line) <= 8192, "Incomplete or oversized diagnostic message"
    )
    value = json.loads(line)
    _require(type(value) is dict, "Expected one diagnostic object")
    return value


def _material(path, maximum):
    _require(path.is_file() and path.resolve(strict=True) == path, "Unexpected guest material path")
    with path.open("rb") as stream:
        raw = stream.read(maximum + 1)
    _require(0 < len(raw) <= maximum, "Guest material exceeds its reviewed size")
    return raw


def _load_support(code):
    names = ("pd_container", "pd_model_transport_ports")
    _require(set(DEPENDENCIES) == set(names), "Export and freeze the public worker before use")
    modules = []
    for name in names:
        path = code / (name + ".py")
        raw = _material(path, 256 * 1024)
        _require(
            hashlib.sha256(raw).hexdigest() == DEPENDENCIES[name], "Changed guest support module"
        )
        module = types.ModuleType(name)
        module.__file__ = str(path)
        sys.modules[name] = module
        exec(compile(raw, str(path), "exec"), module.__dict__)
        modules.append(module)
    return tuple(modules)


def _seed(run, nonce, role, rank):
    return hashlib.shake_256(
        f"pilot-state-batch-v1/{run}/{nonce}/{role}/{rank}".encode("ascii")
    ).digest(SIZE)


def _fingerprint(key, binding):
    raw = json.dumps(binding, separators=(",", ":"), sort_keys=True, allow_nan=False).encode(
        "ascii"
    )
    return hmac.digest(key, raw, "sha256").hex()


def _destination(request, *, binding, key, host):
    """Accept only the recipient's bounded allocation descriptor from this rank and round."""
    _require(
        type(request) is dict and set(request) == {"session", "descriptor"},
        "Unexpected receiver message",
    )
    peer = request["descriptor"]
    session = request["session"]
    _require(
        type(session) is str and session.startswith(host + ":"),
        "Receiver is outside the frozen role pair",
    )
    suffix = session[len(host) + 1 :]
    _require(
        re.fullmatch(r"[1-9][0-9]{3,4}", suffix) and 1024 <= int(suffix) <= 65535,
        "Invalid receiver session",
    )
    _require(
        type(peer) is dict and set(peer) == {*binding, "hmac"},
        "Unexpected registered buffer descriptor",
    )
    address = peer["address"]
    _require(type(address) is int and 0 < address <= 2**64 - SIZE, "Invalid receiver allocation")
    expected = {**binding, "session": session, "address": address}
    _require(
        all(type(peer[k]) is type(v) and peer[k] == v for k, v in expected.items())
        and type(peer["hmac"]) is str
        and re.fullmatch("[0-9a-f]{64}", peer["hmac"])
        and hmac.compare_digest(peer["hmac"], _fingerprint(key, expected)),
        "Receiver did not attest this allocation",
    )
    return session, address


def _settings(first, cfg, artifact):
    _require(
        set(first) == {"run", "role", "rank", "challenge", "artifact", "key"},
        "Unexpected diagnostic scope",
    )
    _require(
        first["run"] == cfg.run_id
        and first["role"] == cfg.role
        and cfg.role in ("prefill", "decode")
        and cfg.state_batch_worker_sha256 == first["artifact"] == artifact
        and cfg.transfer_native_sha256
        and type(first["rank"]) is int
        and 0 <= first["rank"] < cfg.tp_size <= 8,
        "Worker belongs to a different registered run, role or rank",
    )
    _require(
        type(first["challenge"]) is str
        and re.fullmatch("[0-9a-f]{32}", first["challenge"])
        and type(first["key"]) is str
        and re.fullmatch("[0-9a-f]{64}", first["key"]),
        "Invalid round credentials",
    )
    return first["rank"], first["challenge"], bytes.fromhex(first.pop("key"))


def main():
    runtime, observer = _load_support(CODE)
    runtime._task_directory()
    worker = CODE / "transport_load_worker.py"
    _require(Path(__file__) == worker, "Unexpected worker entry point")
    artifact = hashlib.sha256(_material(worker, 128 * 1024)).hexdigest()
    cfg = runtime.ContainerRecipe(**json.loads(_material(CODE / "config.json", 65536))["frozen"])
    remaining = int(cfg.deadline - time.time())
    _require(
        cfg.sha256 == os.environ.get("PILOT_FROZEN_SHA256")
        and cfg.state_batch_worker_sha256 == artifact
        and cfg.transfer_native_sha256
        and 45 <= remaining <= 3600,
        "Invalid or expired diagnostic recipe",
    )
    signal.alarm(min(remaining, 210))
    visible = os.environ.get("MUSA_VISIBLE_DEVICES", "")
    _require(
        re.fullmatch(r"0|[1-9][0-9]{0,2}", visible)
        and int(visible) <= 127
        and os.environ.get("CUDA_VISIBLE_DEVICES") == visible,
        "Expected one registered physical device",
    )
    if os.environ.get("PILOT_STATE_BENCH_LOADED") != "1":
        os.environ.update(cfg.environment("engine"), PILOT_STATE_BENCH_LOADED="1")
        os.environ["LD_LIBRARY_PATH"] = os.pathsep.join(
            filter(None, (str(CODE / "mooncake"), os.environ.get("LD_LIBRARY_PATH")))
        )
        os.execv(sys.executable, [sys.executable, "-B", str(worker)])
    _require(
        os.environ.get("PYTHONPATH", "").split(os.pathsep)[0] == str(CODE)
        and os.environ.get("LD_LIBRARY_PATH", "").split(os.pathsep)[0] == str(CODE / "mooncake")
        and all(os.environ.get(k) == v for k, v in cfg.environment("engine").items()),
        "Unexpected native runtime",
    )
    digest, identities = runtime.native_transfer_bundle(CODE, cfg.transfer_native_sha256)
    with os.fdopen(os.dup(1), "wb", buffering=0) as out:
        os.dup2(2, 1)

        def emit(**fields):
            out.write(
                json.dumps(fields, separators=(",", ":"), allow_nan=False).encode("ascii") + b"\n"
            )

        exercise_rank(runtime, observer, cfg, artifact, digest, identities, sys.stdin.buffer, emit)


def exercise_rank(runtime, observer, cfg, artifact, digest, identities, stream, emit):
    """Run the fixed command sequence using a task-owned native engine and GPU allocation."""
    rank, nonce, key = _settings(_message(stream), cfg, artifact)
    import torch
    import torch_musa  # noqa: F401 — registers the MUSA backend.
    from mooncake import engine as native

    candidates = {CODE / "mooncake" / name for name in identities if name.startswith("engine.")}
    imported = Path(native.__file__)
    _require(
        imported.resolve(strict=True) == imported
        and imported in candidates
        and torch.musa.device_count() == 1,
        "Unreviewed native engine or visible devices",
    )
    engine = native.TransferEngine()
    before = observer.listen_snapshot(os.getpid())
    _require(
        engine.initialize(cfg.host, "P2PHANDSHAKE", "tcp", "") == 0, "Native initialization failed"
    )
    rpc = engine.get_rpc_port()
    ends = observer.identify_listeners(before, observer.listen_snapshot(os.getpid()), rpc, cfg.role)
    _require(
        runtime.mapped_transfer_processes(os.getpid(), identities) == 1,
        "Missing reviewed native ELF mappings",
    )
    session = f"{cfg.host}:{rpc}"
    seeds = {role: _seed(cfg.run_id, nonce, role, rank) for role in ("prefill", "decode")}
    hashes = {r: hashlib.sha256(data).hexdigest() for r, data in seeds.items()}
    tensor = torch.frombuffer(bytearray(seeds[cfg.role]), dtype=torch.uint8).to("musa:0")

    def read():
        return hashlib.sha256(tensor.cpu().numpy().tobytes()).hexdigest()

    initial = read()
    _require(initial == hashes[cfg.role], "Unexpected GPU buffer before transfer")
    address = tensor.data_ptr()
    _require(engine.register_memory(address, SIZE) == 0, "Could not register this task's buffer")
    try:
        binding = {
            "run": cfg.run_id,
            "challenge": nonce,
            "rank": rank,
            "size": SIZE,
            "session": session,
            "address": address,
        }
        desc = {**binding, "hmac": _fingerprint(key, binding)} if cfg.role == "decode" else None
        emit(
            stage="ready",
            rank=rank,
            pid=os.getpid(),
            data=ends["data"]["port"],
            rpc=rpc,
            session=session,
            descriptor=desc,
            run=cfg.run_id,
            challenge=nonce,
            role=cfg.role,
            authenticated_engine=digest,
        )
        if cfg.role == "prefill":
            peer, destination = _destination(
                _message(stream), binding=binding, key=key, host=observer.ROLES["decode"]
            )
            _require(
                time.time() + 35 < cfg.deadline, "Insufficient time for a complete native transfer"
            )
            start = time.monotonic()
            offsets = range(0, SIZE, BLOCK)
            rc = engine.batch_transfer_sync_write(
                peer,
                [address + i for i in offsets],
                [destination + i for i in offsets],
                [BLOCK] * BLOCKS,
            )
            _require(type(rc) is int, "Missing native return status")
            emit(stage="sent", rank=rank, status=rc, seconds=time.monotonic() - start)
        observe = _message(stream)
        _require(
            set(observe) == {"observe"} and observe["observe"] is True,
            "Expected the buffer observation",
        )
        emit(
            stage="observed",
            rank=rank,
            before=initial,
            after=read(),
            source_hash=hashes["prefill"],
            target_initial_hash=hashes["decode"],
        )
        closing = _message(stream)
        _require(
            set(closing) == {"close"} and closing["close"] is True, "Expected diagnostic shutdown"
        )
    finally:
        _require(engine.unregister_memory(address) == 0, "Native buffer release failed")
    emit(stage="closed", rank=rank)


if __name__ == "__main__":
    main()
