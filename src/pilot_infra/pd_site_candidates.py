"""Export verified Prefill and Decode observations for the reviewed SGLang sources."""

import hashlib
import json
import os
import stat
import tempfile
from pathlib import Path

from . import pd_site_aux
from . import pd_site_decode as decode
from . import pd_site_prefill as prefill
from .pd_site_bundle import archive_bytes

MAX_SOURCE_BYTES = 2_000_000


def _local_path(path):
    path = Path(path)
    if ".." in path.parts or (os.name == "nt" and (
            path.drive.startswith("\\\\") or path.anchor and not path.is_absolute()
            or any(":" in part or part.endswith((" ", ".")) for part in path.parts if part != path.anchor)
            or path.is_reserved())):
        raise ValueError("Choose an ordinary local path without traversal or device aliases")
    return path.absolute()


def _alias(info):
    return stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT


def _checked_directory(path):
    for folder in (*reversed(path.parents), path):
        info = folder.lstat()
        if _alias(info) or not stat.S_ISDIR(info.st_mode):
            raise ValueError("Candidate paths must use ordinary directories without aliases")


def _original(root, name, expected):
    path = root / name
    _checked_directory(path.parent)
    before = path.lstat()
    if (_alias(before) or not stat.S_ISREG(before.st_mode)
            or not 0 < before.st_size <= MAX_SOURCE_BYTES):
        raise ValueError(f"Expected one bounded regular source file for {name}")
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        opened = os.fstat(stream.fileno())
        if not os.path.samestat(before, opened) or not stat.S_ISREG(opened.st_mode):
            raise ValueError(f"Source file changed while opening {name}")
        raw = stream.read(MAX_SOURCE_BYTES + 1)
    if len(raw) != before.st_size or hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError(f"Upstream source SHA-256 mismatch for {name}")
    return raw.decode("utf-8")


def export_site_candidates(source_root, output, *, aux_protocol=None, dp_protocol=None):
    """Build a byte-reproducible role archive and publish it only at a new local path."""
    root, target = _local_path(source_root), _local_path(output)
    _checked_directory(target.parent)
    if target.suffix.lower() != ".zip":
        raise ValueError("Choose a new .zip output file")
    if os.path.lexists(target):
        raise FileExistsError("Candidate ZIP output already exists")

    if dp_protocol is not None:
        if dp_protocol not in {"attention_dp2_tcp_v1", "attention_dp2_gateway_v1"} or aux_protocol is not None:
            raise ValueError("Unsupported combination of PD capture protocols")
        from .pd_attention_dp import build_attention_dp_candidate
        from .pd_attention_dp_sources import ATTENTION_DP_WHEEL, attention_dp_sources

        required = {role: attention_dp_sources(role) for role in ("prefill", "decode")}
        pins = {**required["prefill"], **required["decode"]}
        originals = {name: _original(root, name, pin) for name, pin in pins.items()}
        candidates = {role: build_attention_dp_candidate(role, {k: originals[k] for k in hashes},
                                                         gateway=dp_protocol == "attention_dp2_gateway_v1")
                      for role, hashes in required.items()}
        return _archive_candidates(target, candidates, pins, {"pd_dp_protocol": dp_protocol,
            "original_wheel_sha256": ATTENTION_DP_WHEEL, "required_originals": required,
            "observation_scope": {"prefill": "Request group, local manager endpoint, request pages, completed native KV writes and TCP auxiliary sends.",
                                  "decode": "Resolved Prefill group and endpoint, target registration, delivered auxiliary bytes, request pages and output commit."}})
    if aux_protocol not in (None, "source_rank_v1"):
        raise ValueError("Unknown PD auxiliary frame protocol")
    pins = {**prefill.PREFILL_ORIGINAL, **decode.ORIGINAL}
    originals = {name: _original(root, name, pin) for name, pin in pins.items()}
    ranked = aux_protocol == "source_rank_v1"
    build_prefill = prefill.build_ranked_slice_sources if ranked else prefill.build_slice_sources
    candidates = {"prefill": build_prefill({name: originals[name] for name in prefill.PREFILL_ORIGINAL}),
                  "decode": decode.build_site_decode_sources({name: originals[name] for name in decode.ORIGINAL}, paged=not ranked, ranked=ranked)}
    candidates["decode"][pd_site_aux.CONNECTOR] = pd_site_aux.build_receiver(originals[pd_site_aux.CONNECTOR], ranked=ranked)
    return _archive_candidates(target, candidates, pins, {
        **({"pd_aux_protocol": aux_protocol} if ranked else {}),
        "decode_aux_required_originals": {pd_site_aux.CODEC: pd_site_aux.ORIGINAL_CODEC},
        "observation_scope": {
            "prefill": ("Chat request marker and room, rank request binding, Mooncake direct KV, active state slots, "
                        "Mamba tensor mapping, and auxiliary batch returns. The observer verifies each sender's "
                        "sealed attempt count and loss flag. TCP auxiliary delivery requires receiver evidence."),
            "decode": ("Chat marker, bootstrap room and per-rank output commit. For supported layouts, a bounded "
                       "before/after content measurement covers each request-owned destination KV page and state slot."),
        },
    })


def _archive_candidates(target, candidates, pins, metadata):
    entries, files = {}, {}
    for role, sources in candidates.items():
        for name, source in sources.items():
            entry = f"{role}/{name}"
            entries[entry] = source.encode("utf-8")
            files[entry] = {"role": role, "source_sha256": pins[name],
                            "candidate_sha256": hashlib.sha256(entries[entry]).hexdigest()}
    manifest = {"schema": 1, "artifact": "sglang_pd_site_candidates", "formal_acceptance": False, "files": files, **metadata}
    entries["manifest.json"] = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8")
    return {"archive_sha256": _publish_archive(target, entries),
            "manifest_sha256": hashlib.sha256(entries["manifest.json"]).hexdigest(), "files": files,
            "formal_acceptance": False}


def _publish_archive(target, entries, *, compressed=False):
    data = archive_bytes(entries, compressed=compressed)

    # Publish only a complete ZIP. A competing export may have won since the initial check.
    _checked_directory(target.parent)
    fd, temporary = tempfile.mkstemp(prefix=".pilot-site-", dir=target.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if os.name == "nt":
            os.rename(temporary, target)  # On Windows this fails if the destination already exists.
        else:
            os.link(temporary, target)
    finally:
        Path(temporary).unlink(missing_ok=True)
    return hashlib.sha256(data).hexdigest()


def export_site_runtime(output):
    """Export only the installed node service code, without site state or deployment credentials."""
    target = _local_path(output)
    _checked_directory(target.parent)
    if target.suffix.lower() != ".pyz":
        raise ValueError("Choose a new .pyz output file")
    if os.path.lexists(target):
        raise FileExistsError("PD site runtime output already exists")
    modules = ("__init__", "pd_site_server", "pd_site_services", "pd_site_candidates", "pd_site_protocol", "pd_site_control", "pd_site_docker",
               "pd_site_observer", "pd_site_observer_store", "pd_site_probe", "pd_site_runtime", "pd_site_serving", "inference_stream",
               "pd_site_capture", "pd_site_decode", "pd_site_content", "pd_site_prefill", "pd_site_prefill_capture", "pd_slice_segments",
               "pd_participants", "pd_site_aux", "pd_site_bundle", "pd_site_overlay", "pd_site_packages", "pd_site_dp_sources", "pd_engine_inventory",
               "pd_attention_dp_sources", "pd_attention_dp_runtime", "pd_attention_dp_native", "pd_model_transport_ports", "pd_site_mtml",
               "pd_site_gateway", "pd_site_gateway_control", "pd_site_gateway_guest", "pd_site_gateway_observer", "pd_site_gateway_receipt", "pd_transfer_probe",
               "pd_site_gateway_enrollment",
               "pd_site_lane", "pd_lanes", "pd_relay", "pd_site_rdma_holder", "pd_site_rdma_runtime", "pd_rdma_events", "pd_rdma_targets",
               "pd_site_model_elf", "pd_site_rdma_model", "rdma_topology", "fleet_worker")
    package = Path(__file__).resolve().parent
    entries = {"__main__.py": b"from pilot_infra.pd_site_server import main\nmain()\n"}
    for name in modules:
        entries[f"pilot_infra/{name}.py"] = (package / (name + ".py")).read_text(encoding="utf-8").encode("utf-8")
    manifest = {name: hashlib.sha256(data).hexdigest() for name, data in sorted(entries.items())}
    entries["manifest.json"] = (json.dumps({"schema": 1, "protocol": "pilot-pd-site-v1", "files": manifest},
                                         sort_keys=True, indent=2) + "\n").encode()
    return {"archive_sha256": _publish_archive(target, entries, compressed=True), "files": manifest}
