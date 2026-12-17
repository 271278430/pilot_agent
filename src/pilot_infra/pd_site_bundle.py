"""Install the reviewed SGLang observation files on a Linux PD node."""

import argparse
import hashlib
import io
import json
import os
import re
import shutil
import stat
import sys
import zipfile
from contextlib import contextmanager
from pathlib import Path

from . import pd_site_aux as aux
from . import pd_site_decode as decode
from . import pd_site_prefill as prefill

MAX_SOURCE = 2_000_000
MAX_MANIFEST = 65_536
MAX_ARCHIVE = 8 * MAX_SOURCE + MAX_MANIFEST + 65_536


def selected_sources(role, *, aux_protocol=None):
    from .pd_site_protocol import head_slice_sources

    if role not in ("prefill", "decode"):
        raise ValueError("Unsupported site candidate role")
    originals = prefill.PREFILL_ORIGINAL if role == "prefill" else {**decode.ORIGINAL, aux.CONNECTOR: aux.ORIGINAL_CONNECTOR}
    candidates = head_slice_sources(role, aux_protocol=aux_protocol)
    return {name: (pin, candidates[name]) for name, pin in originals.items()}


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _unique(pairs):
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("Duplicate candidate manifest field")
    return data


def _read_file(path, limit):
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= limit:
        raise ValueError("Candidate input must be a bounded regular file")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    with os.fdopen(os.open(path, flags), "rb") as source:
        if not os.path.samestat(before, os.fstat(source.fileno())):
            raise ValueError("Candidate input changed while opening")
        data = source.read(limit + 1)
    if len(data) != before.st_size:
        raise ValueError("Candidate input changed while reading")
    return data


def archive_bytes(entries, *, compressed=False):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as archive:
        for name, payload in sorted(entries.items()):
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            if compressed:
                info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, payload)
    return out.getvalue()


def _checksum(value):
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("Supply the SHA-256 from the reviewed candidate export")
    return value


def _pins(*, aux_protocol=None):
    return {role + "/" + name: {"role": role, "source_sha256": original, "candidate_sha256": candidate}
            for role in ("prefill", "decode") for name, (original, candidate) in selected_sources(role, aux_protocol=aux_protocol).items()}


def _archive_pins(manifest):
    if not isinstance(manifest, dict):
        raise ValueError("Expected a role candidate manifest")
    if "pd_dp_protocol" not in manifest:
        return _pins()
    if manifest["pd_dp_protocol"] != "attention_dp2_gateway_v1" or "pd_aux_protocol" in manifest:
        raise ValueError("This DP candidate protocol has no approved site installation")
    from .pd_attention_dp_sources import (
        ATTENTION_DP_WHEEL,
        attention_dp_candidate_sources,
        attention_dp_sources,
    )

    originals = {role: attention_dp_sources(role) for role in ("prefill", "decode")}
    if manifest.get("original_wheel_sha256") != ATTENTION_DP_WHEEL or manifest.get("required_originals") != originals:
        raise ValueError("DP gateway candidates require the complete reviewed wheel source set")
    return {role + "/" + name: {"role": role, "source_sha256": source[name], "candidate_sha256": pin}
            for role, source in originals.items() for name, pin in attention_dp_candidate_sources(role, gateway=True).items()
            if pin != source[name]}


def checked_archive(path, archive_sha256):
    _checksum(archive_sha256)
    data = _read_file(Path(path), MAX_ARCHIVE)
    if _sha(data) != archive_sha256:
        raise ValueError("Candidate archive SHA-256 differs from its export")
    with zipfile.ZipFile(io.BytesIO(data)) as source:
        entries = source.infolist()
        if len(entries) > 9 or sum(i.filename == "manifest.json" for i in entries) != 1:
            raise ValueError("Candidate archive requires exactly one bounded manifest")
        for item in entries:
            limit = MAX_MANIFEST if item.filename == "manifest.json" else MAX_SOURCE
            if (item.orig_filename != item.filename or not 0 < item.file_size <= limit or item.flag_bits & 1
                    or item.compress_type != zipfile.ZIP_STORED or item.compress_size != item.file_size
                    or not stat.S_ISREG(item.external_attr >> 16)):
                raise ValueError("Invalid candidate archive member")
        raw = source.read("manifest.json")
        pins = _archive_pins(json.loads(raw, object_pairs_hook=_unique))
        if len(entries) != len(pins) + 1 or {i.filename for i in entries} != {*pins, "manifest.json"}:
            raise ValueError("Candidate archive members differ from the reviewed role paths")
        content = {name: source.read(name) for name in pins}
        content["manifest.json"] = raw
    _verify_bytes(content, pins, archive_sha256)
    return content


def _verify_bytes(content, pins, archive_sha256):
    manifest = json.loads(content["manifest.json"], object_pairs_hook=_unique)
    fields = {"schema", "artifact", "formal_acceptance", "files", "observation_scope"}
    if "pd_dp_protocol" in manifest:
        fields.update(("pd_dp_protocol", "original_wheel_sha256", "required_originals"))
    else:
        fields.add("decode_aux_required_originals")
        if manifest.get("decode_aux_required_originals") != {aux.CODEC: aux.ORIGINAL_CODEC}:
            raise ValueError("Decode auxiliary codec differs from the reviewed source")
    ranked = type(manifest) is dict and "pd_aux_protocol" in manifest
    if ranked:
        if manifest["pd_aux_protocol"] != "source_rank_v1":
            raise ValueError("Unknown PD auxiliary frame protocol")
        fields.add("pd_aux_protocol")
        pins = _pins(aux_protocol=manifest["pd_aux_protocol"])
    elif "pd_dp_protocol" not in manifest and isinstance(files := manifest.get("files"), dict) and files != pins:
        for source in (*prefill.SLICE_VERSIONS, prefill.PREFILL_CANDIDATE):
            previous = {**pins, **{"prefill/" + name: {**pins["prefill/" + name], "candidate_sha256": pin} for name, pin in source.items()}}
            if source not in prefill.PAGED_SOURCES:
                name = "decode/" + decode.DECODE
                previous[name] = {**pins[name], "candidate_sha256": decode.CANDIDATE[decode.DECODE]}
            if files == previous:
                pins = previous
                break
        else:
            raise ValueError("Candidate archive differs from the reviewed role pins")
    if (not isinstance(manifest, dict) or set(manifest) != fields
            or type(manifest["schema"]) is not int or manifest["schema"] != 1
            or manifest["artifact"] != "sglang_pd_site_candidates" or manifest["formal_acceptance"] is not False
            or manifest["files"] != pins
            or not isinstance(manifest["observation_scope"], dict) or set(manifest["observation_scope"]) != {"prefill", "decode"}
            or any(not isinstance(v, str) or not v for v in manifest["observation_scope"].values())):
        raise ValueError("Candidate manifest does not match the installed site runtime")
    if any(_sha(content[name]) != item["candidate_sha256"] for name, item in pins.items()):
        raise ValueError("Candidate bytes differ from the reviewed site runtime")
    if _sha(archive_bytes(content)) != archive_sha256:
        raise ValueError("The candidate files and manifest do not reproduce the reviewed archive")
    return pins


def _trusted(info, *, directory):
    mode = stat.S_IMODE(info.st_mode)
    if (info.st_uid != 0 or (directory and (not stat.S_ISDIR(info.st_mode) or mode not in {0o755, 0o555}))
            or (not directory and (not stat.S_ISREG(info.st_mode) or mode != 0o444 or info.st_nlink != 1))):
        raise ValueError("Candidate store requires root-owned directories and ordinary read-only files")


@contextmanager
def _store(state, create=False):
    if sys.platform != "linux" or (create and os.geteuid() != 0):
        raise ValueError("Candidate installation requires the Linux site administrator")
    state = Path(state)
    if not state.is_absolute() or state.resolve(strict=True) != state:
        raise ValueError("Use the original absolute control state directory")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    ancestor_flags = os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    state_fd = os.open(state.anchor, ancestor_flags)
    try:
        for index, part in enumerate(state.parts[1:], start=1):
            child_fd = os.open(part, flags if index == len(state.parts) - 1 else ancestor_flags, dir_fd=state_fd)
            os.close(state_fd)
            state_fd = child_fd
        if stat.S_IMODE(os.fstat(state_fd).st_mode) != 0o700:
            raise ValueError("Use the original private control state directory")
        if create:
            try:
                os.mkdir("docker-candidates", 0o755, dir_fd=state_fd)
            except FileExistsError:
                pass
        store_fd = os.open("docker-candidates", flags, dir_fd=state_fd)
        try:
            info = os.fstat(store_fd)
            # A concurrent installer may have just created this directory under
            # a restrictive umask. Only the administrator can finish it.
            if create and info.st_uid == 0 and stat.S_IMODE(info.st_mode) & ~0o755 == 0:
                os.fchmod(store_fd, 0o755)
                os.fsync(state_fd)
            _trusted(os.fstat(store_fd), directory=True)
            # All privileged writes use this opened directory. A rename in its
            # service-owned parent cannot redirect them to another filesystem path.
            yield Path("/proc/self/fd") / str(store_fd), store_fd
            if (not os.path.samestat(state.lstat(), os.fstat(state_fd)) or
                    not os.path.samestat(os.stat("docker-candidates", dir_fd=state_fd, follow_symlinks=False), os.fstat(store_fd))):
                raise ValueError("Original control state or its candidate store changed")
        finally:
            os.close(store_fd)
    finally:
        os.close(state_fd)


def _installed(folder, archive_sha256):
    _trusted(folder.lstat(), directory=True)
    manifest = folder / "manifest.json"
    _trusted(manifest.lstat(), directory=False)
    raw = _read_file(manifest, MAX_MANIFEST)
    pins = _archive_pins(json.loads(raw, object_pairs_hook=_unique))
    names = {*pins, "manifest.json"}
    directories = {folder}
    for name in names:
        directories.update(folder / p for p in Path(name).parents)
    for directory in sorted(directories, key=lambda p: len(p.parts)):
        _trusted(directory.lstat(), directory=True)
        expected = {p.name for p in directories if p.parent == directory} | {
            Path(n).name for n in names if (folder / n).parent == directory}
        if {p.name for p in directory.iterdir()} != expected:
            raise ValueError("Installed candidate store contains missing or unexpected entries")
    content = {"manifest.json": raw}
    for name in names:
        path = folder / name
        _trusted(path.lstat(), directory=False)
        if name != "manifest.json":
            content[name] = _read_file(path, MAX_SOURCE)
    return _verify_bytes(content, pins, archive_sha256)


def verified_sources(state, archive_sha256, role, *, with_pins=False):
    if role not in {"prefill", "decode"}:
        raise ValueError("Unsupported site candidate role")
    _checksum(archive_sha256)
    with _store(state) as (anchor, _):
        pins = _installed(anchor / archive_sha256, archive_sha256)
    folder = Path(state) / "docker-candidates" / archive_sha256 / role
    names = [name.split("/", 1)[1] for name in pins if name.startswith(role + "/")]
    paths = {name: folder / name for name in names}
    return (paths, {name: pins[role + "/" + name]["candidate_sha256"] for name in names}) if with_pins else paths


def install_candidates(state, archive, archive_sha256):
    if sys.platform != "linux" or os.geteuid() != 0:
        raise ValueError("Candidate installation requires the Linux site administrator")
    import fcntl

    content = checked_archive(archive, archive_sha256)
    with _store(state, create=True) as (anchor, store_fd):
        fcntl.flock(store_fd, fcntl.LOCK_EX)
        final = anchor / archive_sha256
        stage = anchor / (".install-" + archive_sha256)
        if os.path.lexists(stage):
            # This reserved, root-only staging name is never mounted by Docker.
            # The operation can recover a partial tree after losing the process.
            info = stage.lstat()
            if not stat.S_ISDIR(info.st_mode) or info.st_uid != 0 or stat.S_IMODE(info.st_mode) & 0o022:
                raise ValueError("Unexpected candidate staging directory")
            shutil.rmtree(stage)
        if not os.path.lexists(final):
            stage.mkdir(mode=0o700)
            try:
                for name, data in content.items():
                    path = stage / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    with path.open("xb") as output:
                        output.write(data)
                        output.flush()
                        os.fchmod(output.fileno(), 0o444)
                        os.fsync(output.fileno())
                for directory, _, _ in os.walk(stage, topdown=False):
                    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                    try:
                        os.fchmod(fd, 0o755)
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                _installed(stage, archive_sha256)
                os.rename(stage, final)
                os.fsync(store_fd)
            finally:
                if stage.exists():
                    shutil.rmtree(stage)
        _installed(final, archive_sha256)
    return {"archive_sha256": archive_sha256, "manifest_sha256": _sha(content["manifest.json"]),
            "roles": ["prefill", "decode"], "formal_acceptance": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description="Install a reviewed observation archive in this site's private control state")
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        print(json.dumps(install_candidates(args.state_dir, args.archive, args.sha256)))
    except (OSError, ValueError, zipfile.BadZipFile) as error:
        parser.error(str(error))
