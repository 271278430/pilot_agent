"""Acquire a single, explicitly selected PyPI wheel for an Owner-managed runtime."""

import hashlib
import json
import os
import re
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from urllib.parse import unquote, urlsplit

import httpx
from packaging.tags import Tag
from packaging.utils import canonicalize_name, parse_wheel_filename
from packaging.version import Version

from pilot_core.storage import StorageLayout
from repopilot.storage import atomic_json, now, replace_with_retry

from .store import digest

BASE = Path(".local/resources/wheels")
MAX_WHEEL = 2 * 1024**3
MAX_METADATA = 4 * 1024**2
MAX_SECONDS = 600


def _request(package, version, python_tag, abi_tag, platform_tag):
    if not all(isinstance(s, str) and 0 < len(s) <= 128 for s in (package, version, python_tag, abi_tag, platform_tag)):
        raise ValueError("Expected an exact wheel release and target tags")
    if not all(re.fullmatch(r"[a-z0-9_]+", s) for s in (python_tag, abi_tag, platform_tag)):
        raise ValueError("Expected one Python, ABI and platform tag")
    return {"package": canonicalize_name(package, validate=True), "version": str(Version(version)),
            "python_tag": python_tag, "abi_tag": abi_tag, "platform_tag": platform_tag}


def _matches(selector, filename):
    if not isinstance(filename, str) or not re.fullmatch(r"[A-Za-z0-9_+.\-]{1,230}\.whl", filename):
        return False
    try:
        name, version, _, tags = parse_wheel_filename(filename)
    except ValueError:
        return False
    return (name == selector["package"] and version == Version(selector["version"])
            and Tag(selector["python_tag"], selector["abi_tag"], selector["platform_tag"]) in tags)


def _artifact(row, selector):
    name, url, size = row.get("filename"), row.get("url"), row.get("size")
    checksum = (row.get("digests") or {}).get("sha256")
    if (not _matches(selector, name) or not isinstance(url, str) or not url.isascii()
            or any(ord(c) <= 32 or ord(c) == 127 for c in url) or len(url) > 1024
            or not isinstance(checksum, str) or not re.fullmatch(r"[a-f0-9]{64}", checksum)
            or type(size) is not int or not 0 < size <= MAX_WHEEL):
        raise ValueError("Invalid PyPI wheel identity, digest or size")
    parsed = urlsplit(url)
    path = unquote(parsed.path)
    if (parsed.scheme != "https" or parsed.netloc != "files.pythonhosted.org" or parsed.query or parsed.fragment
            or not path.startswith("/packages/") or path.split("/")[-1] != name
            or set(path.split("/")) & {"..", "."} or "\\" in path):
        raise ValueError("Expected the selected wheel on the official PyPI file host")
    return {"filename": name, "url": url, "size": size, "sha256": checksum}


def _select(client, metadata_url, selector):
    deadline = time.monotonic() + MAX_SECONDS
    with client.stream("GET", metadata_url, headers={"Accept": "application/json", "Accept-Encoding": "identity"}) as response:
        response.raise_for_status()
        body = bytearray()
        for block in response.iter_bytes():
            body.extend(block)
            if len(body) > MAX_METADATA or time.monotonic() > deadline:
                raise ValueError("PyPI release metadata exceeds the size or time limit")
    return _release_artifact(body, selector)


def _release_artifact(body, selector):
    release = json.loads(body)
    info = release["info"]
    if canonicalize_name(info["name"], validate=True) != selector["package"] or Version(info["version"]) != Version(selector["version"]):
        raise ValueError("PyPI release identity differs from the request")
    rows = [r for r in release["urls"] if r.get("packagetype") == "bdist_wheel" and r.get("yanked") is False
            and _matches(selector, r.get("filename"))]
    if len(rows) != 1:
        raise ValueError("Expected exactly one non-yanked wheel matching the requested tags")
    return _artifact(rows[0], selector)


def _verified(path, artifact):
    if not path.is_file() or path.stat().st_size != artifact["size"]:
        return False
    with path.open("rb") as payload:
        return hashlib.file_digest(payload, "sha256").hexdigest() == artifact["sha256"]


def _publish(blocks, artifact, partial, target):
    count, checksum, deadline = 0, hashlib.sha256(), time.monotonic() + MAX_SECONDS
    with partial.open("xb") as output:
        for block in blocks:
            count += len(block)
            if count > artifact["size"] or time.monotonic() > deadline:
                raise ValueError("PyPI wheel exceeded the declared size or time limit")
            checksum.update(block)
            output.write(block)
        if count != artifact["size"] or checksum.hexdigest() != artifact["sha256"]:
            raise ValueError("PyPI wheel size or SHA-256 differs from the release metadata")
        output.flush()
        os.fsync(output.fileno())
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    replace_with_retry(partial, target)


def _owner_file(path):
    path = Path(path).absolute()
    if (str(path).startswith(("\\\\", "//")) or not path.is_file()
            or any(p.is_symlink() for p in (path, *path.parents))):
        raise ValueError("Owner wheel import requires regular local files")
    return path


def fetch_wheel(root, package, version, python_tag, abi_tag, platform_tag, *, sha256=None,
                wheel_file=None, release_metadata=None):
    """Return a verified local artifact path and receipt without installing or importing the wheel."""
    selector = _request(package, version, python_tag, abi_tag, platform_tag)
    if sha256 is not None and (not isinstance(sha256, str) or not re.fullmatch(r"[a-f0-9]{64}", sha256)):
        raise ValueError("Invalid pinned SHA-256")
    importing = wheel_file is not None or release_metadata is not None
    if importing and (wheel_file is None or release_metadata is None or sha256 is None):
        raise ValueError("Owner import requires --wheel-file, --release-metadata and an independent --sha256")
    layout = StorageLayout(root)
    request_dir = BASE / "requests" / digest(selector)
    receipt = layout.path(request_dir / "receipt.json")
    receipt.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    metadata_url = f"https://pypi.org/pypi/{selector['package']}/{selector['version']}/json"
    partial = layout.path(request_dir / "payload.partial")

    def destination(artifact):
        return layout.path(BASE / "sha256" / artifact["sha256"] / artifact["filename"])

    def result(record, source):
        return {**record, "source": source, "path": str(destination(record)), "receipt_path": str(receipt)}

    # A per-selector SQLite reservation works between Owner processes and is released on process exit.
    with closing(sqlite3.connect(layout.path(request_dir / "acquire.sqlite3"), timeout=MAX_SECONDS + 60)) as lock:
        lock.execute("BEGIN IMMEDIATE")
        if importing:
            wheel, metadata = _owner_file(wheel_file), _owner_file(release_metadata)
            if partial in (wheel, metadata):
                raise ValueError("Import input overlaps the managed temporary wheel")
        partial.unlink(missing_ok=True)
        if importing:
            with metadata.open("rb") as stream:
                body = stream.read(MAX_METADATA + 1)
            if len(body) > MAX_METADATA:
                raise ValueError("Owner release metadata exceeds the size limit")
            artifact = _release_artifact(body, selector)
            if artifact["sha256"] != sha256:
                raise ValueError("Owner pin differs from the SHA-256 in the supplied release metadata")
            target = destination(artifact)
            if _verified(target, artifact):
                if not _verified(wheel, artifact):
                    raise ValueError("Owner wheel differs from the pinned size or SHA-256")
            else:
                try:
                    with wheel.open("rb") as stream:
                        _publish(iter(lambda: stream.read(1024**2), b""), artifact, partial, target)
                finally:
                    partial.unlink(missing_ok=True)
            record = {"schema_version": 1, "selector": selector, "metadata_url": metadata_url, **artifact,
                      "provenance": "owner_import", "release_metadata_sha256": hashlib.sha256(body).hexdigest(),
                      "owner_pinned_sha256": sha256, "verified_at": now()}
            atomic_json(receipt, record)
            return result(record, "owner_import")
        if receipt.is_file():
            record = json.loads(receipt.read_text(encoding="utf-8"))
            if (record.get("schema_version") != 1 or record.get("selector") != selector
                    or record.get("metadata_url") != metadata_url):
                raise ValueError("Cached wheel receipt differs from the requested release")
            artifact = _artifact({**record, "digests": {"sha256": record.get("sha256")}}, selector)
            if (sha256 is None or sha256 == artifact["sha256"]) and _verified(destination(artifact), artifact):
                return result(record, "verified_cache")
        with httpx.Client(follow_redirects=False, timeout=30) as client:
            artifact = _select(client, metadata_url, selector)
            if sha256 is not None and artifact["sha256"] != sha256:
                raise ValueError(f"Owner-pinned SHA-256 {sha256} differs from the PyPI artifact "
                                 f"{artifact['sha256']} ({artifact['size']} bytes)")
            target = destination(artifact)
            source = "verified_cache"
            if not _verified(target, artifact):
                try:
                    with client.stream("GET", artifact["url"], headers={"Accept-Encoding": "identity"}) as response:
                        response.raise_for_status()
                        _publish(response.iter_bytes(), artifact, partial, target)
                finally:
                    partial.unlink(missing_ok=True)
                source = "pypi"
            record = {"schema_version": 1, "selector": selector, "metadata_url": metadata_url, "provenance": "pypi_metadata",
                      **artifact, "verified_at": now()}
            atomic_json(receipt, record)
            return result(record, source)
