"""Export the public MUSA benchmark guest and its hash-pinned runtime dependencies."""

from __future__ import annotations

import hashlib
import io
import json
import os
import tempfile
import zipfile
from importlib.resources import files
from pathlib import Path

SUPPORT = ("pd_container", "pd_model_transport_ports")
TEMPLATE = "DEPENDENCIES = {}  # Replaced by the material exporter."


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _source(name):
    return (
        files("pilot_infra")
        .joinpath(name + ".py")
        .read_text(encoding="utf-8")
        .replace("\r\n", "\n")
    )


def state_batch_material():
    """Return approved guest bytes and a serializable, site-independent deployment contract."""
    sources = {name + ".py": _source(name).encode("utf-8") for name in SUPPORT}
    pins = {name: _sha(sources[name + ".py"]) for name in SUPPORT}
    worker = _source("pd_state_batch_worker")
    if worker.count(TEMPLATE) != 1:
        raise ValueError("Unexpected diagnostic guest template")
    worker = worker.replace(TEMPLATE, "DEPENDENCIES = " + json.dumps(pins, sort_keys=True))
    entrypoint = "transport_load_worker.py"
    sources[entrypoint] = worker.encode("utf-8")
    for name, raw in sources.items():
        compile(raw, name, "exec")
    hashes = {name: _sha(raw) for name, raw in sources.items()}
    manifest = {
        "schema": 1,
        "artifact": "musa_state_batch_guest",
        "protocol": "pilot-state-batch-v1",
        "files": hashes,
        "entrypoint": entrypoint,
        "freeze": {"state_batch_worker_sha256": hashes[entrypoint]},
        "scope": {
            "roles": ["prefill", "decode"],
            "blocks_per_rank": 12,
            "block_bytes": 512 * 1024,
            "bytes_per_rank": 6 * 1024**2,
            "maximum_ranks_per_role": 8,
        },
        "site_adapter": {
            "launcher": "pilot_infra.pd_owned_run.drive_prepared",
            "callback": "transfer_benchmark(channel, roles, run_id, native_sha256, deadline, challenge)",
            "verify_result": "pilot_infra.pd_transport_benchmark.verify_benchmark",
            "requires": [
                "经登记准入的两端 MUSA 容器、单个 tensor-parallel 组、只读 /code 与每任务独立 /task。",
                "每个进程仅分配对应的一个物理 GPU，已安装 torch_musa 与获准的 CPython 3.10 Mooncake 本机运行库。",
                "Owner 先校验每个文件的 SHA-256，准备只读配置和单独登记的原生包，以 freeze 中的字段冻结两角色配方。",
            ],
            "rounds": "先 1 个 rank，再用两端已批准卡数的较小值并发。两者相同时只运行一次。",
            "nonce": "每轮使用 pd_transport_benchmark.round_challenge(challenge, rank_count)，每对 rank 单独生成 32 字节临时密钥。",
            "frames": [
                {
                    "direction": "owner_to_both",
                    "fields": ["run", "role", "rank", "challenge", "key", "artifact"],
                    "detail": "key 用 64 位十六进制表示，artifact 是冻结的 worker SHA-256。",
                },
                {
                    "direction": "both_to_owner",
                    "stage": "ready",
                    "fields": [
                        "rank",
                        "pid",
                        "data",
                        "rpc",
                        "session",
                        "descriptor",
                        "run",
                        "challenge",
                        "role",
                        "authenticated_engine",
                    ],
                    "detail": "Owner 独立核对两端 PID、实体卡、原生库、当前监听和批准的数据路径后才允许传输。",
                },
                {
                    "direction": "owner_to_prefill",
                    "fields": ["session", "descriptor"],
                    "detail": "只转发同一 rank 的 decode 收据与 session，描述符仅在本轮认证的内存通道内传递。",
                },
                {
                    "direction": "prefill_to_owner",
                    "stage": "sent",
                    "fields": ["rank", "status", "seconds"],
                },
                {"direction": "owner_to_both", "literal": {"observe": True}},
                {
                    "direction": "both_to_owner",
                    "stage": "observed",
                    "fields": ["rank", "before", "after", "source_hash", "target_initial_hash"],
                },
                {"direction": "owner_to_both", "literal": {"close": True}},
                {"direction": "both_to_owner", "stage": "closed", "fields": ["rank"]},
            ],
            "retention": "留存两个配方 SHA、独立设备/进程观测、退出状态、各 rank 的前后摘要、耗时、状态与清理回执。临时密钥、原生描述符和地址只在内存中使用。",
            "result_scope": "6 MiB/rank 的原生状态传输；模型推理、请求级 KV 和业务延迟单独验收。",
        },
    }
    return sources, manifest


def export_state_batch(output):
    """Publish an immutable archive atomically. An identical repeat returns the original receipt."""
    path = Path(output)
    if not path.name.lower().endswith(".zip") or not path.parent.is_dir() or path.is_symlink():
        raise ValueError("Choose a .zip file in an existing directory")
    sources, manifest = state_batch_material()
    manifest_bytes = (
        json.dumps(manifest, sort_keys=True, ensure_ascii=False, indent=2).encode("utf-8") + b"\n"
    )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, mode="w") as archive:
        for name, content in sorted({**sources, "manifest.json": manifest_bytes}.items()):
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            archive.writestr(info, content)
    payload = buffer.getvalue()
    fd, temporary = tempfile.mkstemp(prefix=".pilot-batch-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            if os.name == "nt":
                # Windows rename fails atomically if the destination already exists.
                os.rename(temporary, path)
            else:
                os.link(temporary, path)
        except FileExistsError:
            if (
                path.is_symlink()
                or not path.is_file()
                or path.stat().st_size != len(payload)
                or path.read_bytes() != payload
            ):
                raise FileExistsError(
                    "Another artifact already occupies this output path"
                ) from None
    finally:
        Path(temporary).unlink(missing_ok=True)
    return {
        "path": str(path.absolute()),
        "archive_sha256": _sha(payload),
        "manifest_sha256": _sha(manifest_bytes),
        "files": manifest["files"],
        "freeze": manifest["freeze"],
        "scope": manifest["scope"],
    }
