"""Check the Git index and publishable worktree files for private material."""
from __future__ import annotations

import argparse
import ipaddress
import json
import os
import re
import sqlite3
import subprocess
import sys
from contextlib import closing, contextmanager
from functools import lru_cache
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
PRIVATE_TOP = {".local", ".venv", "resources", "runs", "reports", "workspace", "workspaces", "upstream"}
PRIVATE_PARTS = {"node_modules", "__pycache__", "private", ".local", ".ssh"}
PRIVATE_SUFFIXES = {".pem", ".key", ".fernet", ".p12", ".pfx", ".ppk", ".sqlite", ".sqlite3", ".db", ".safetensors", ".log"}
PRIVATE_NAMES = {"host-settings.json", "id_rsa", "id_ed25519", "id_ecdsa", "id_dsa", "id_ed25519_sk",
                 "id_ecdsa_sk", "known_hosts", ".netrc", "_netrc"}
KEY = re.compile(rb"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----|^PuTTY-User-Key-File-[23]:", re.M)
PLACEHOLDER = re.compile(rb"(?:^|[^a-z0-9])(?:fixture|example|fake|placeholder|dummy|test|replace|masked)(?:[^a-z0-9]|$)")
TOKEN = re.compile(rb"\b(?:sk-[A-Za-z0-9_-]{18,}|gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{30,}|AKIA[0-9A-Z]{16}|hf_[A-Za-z0-9]{25,}|xox[baprs]-[A-Za-z0-9-]{16,}|AIza[A-Za-z0-9_-]{35})\b")
ASSIGNMENT = re.compile(rb"(?<![\w.-])(?:api[_-]?key|secret[_-]?key|access[_-]?token|password)[\"']?\s*[:=]\s*[\"']([^\"'\r\n]{8,})[\"']", re.I)
ENV_VALUE = re.compile(rb"^[ \t]*(?:export[ \t]+)?[A-Z0-9_]*(?:API_KEY|SECRET_KEY|ACCESS_TOKEN|PASSWORD)[ \t]*=[ \t]*([^\s#'\"\r\n]{8,})[ \t]*(?:#[^\r\n]*)?\r?$", re.I | re.M)
USERINFO = re.compile(rb"https?://[^\s/:@]+:[^\s/@]+@[^\s/\"']+", re.I)


def check_blob(name: str, data: bytes) -> list[str]:
    parts = tuple(part.lower() for part in Path(name).parts)
    reasons = []
    if parts[0] in PRIVATE_TOP or any(part in PRIVATE_PARTS for part in parts):
        reasons.append("private or generated directory")
    filename = parts[-1].lower()
    if re.fullmatch(r"session(?:\.v\d+)?\.jsonl(?:\.zstd)?|pilot-scope-v1-.*\.bak", filename):
        reasons.append("private session history")
    if filename.endswith(".env") or (filename.startswith(".env.") and not filename.endswith(".example")):
        reasons.append("private environment file")
    if (filename in PRIVATE_NAMES or parts[-2:] in {(".docker", "config.json"), (".kube", "config")}
            or filename.startswith(".credentials.") or filename.endswith(("-known_hosts", ".sqlite-wal", ".sqlite-shm", ".sqlite3-wal", ".sqlite3-shm", ".db-wal", ".db-shm"))):
        reasons.append("private credential or database file")
    if Path(filename).suffix in PRIVATE_SUFFIXES:
        reasons.append("private credential or database file")
    if KEY.search(data):
        reasons.append("private-key marker")
    if TOKEN.search(data):
        reasons.append("credential-like token")
    assignments = list(ASSIGNMENT.finditer(data))
    if re.search(r"(?:^|\.)env(?:\.|$)", filename):
        assignments.extend(ENV_VALUE.finditer(data))
    for match in assignments:
        value = match.group(1).lower()
        if parts[0] in {"tests", "model_tests", "agent_checks"} and value in {b"private-sentinel", b"secret-sentinel", b"private-secret-value"}:
            continue
        if re.fullmatch(rb"\$\{[a-z_][a-z0-9_]*\}", value):
            continue
        if not PLACEHOLDER.search(value) and value not in {b"secret value", b"private", b"password"}:
            reasons.append("credential-like assignment")
    for match in USERINFO.finditer(data):
        try:
            host = urlsplit(match.group().decode("ascii")).hostname or ""
        except ValueError:
            host = ""
        if host not in {"example.com", "example.org", "example.net"} and not host.endswith((".example", ".invalid")):
            reasons.append("credentials in URL")
    return reasons


def _observed_interface(address):
    if not isinstance(address, str):
        return None
    try:
        ip = ipaddress.ip_interface(address).ip
    except ValueError:
        return None
    if (not ip.is_global or ip.is_multicast or ip.is_reserved or ip.is_loopback or ip.is_link_local
            or ip.is_unspecified or (ip.version == 6 and (ip not in ipaddress.IPv6Network("2000::/3")
            or ip in ipaddress.IPv6Network("2001:db8::/32") or ip in ipaddress.IPv6Network("3fff::/20")))):
        return None
    return ip


@lru_cache(maxsize=4)
def _address_pattern(addresses):
    # Restrict the scan to known IPv4 literals and the observed IPv6 prefixes.
    # ip_address below normalizes expanded and compressed IPv6 spellings.
    parts = []
    v4 = [re.escape(str(ip).encode()) for ip in addresses if ip.version == 4]
    if v4:
        parts.append(rb"(?<![0-9])(?<![0-9]\.)(?:" + b"|".join(v4) + rb")(?![0-9]|\.[0-9])")
    v6 = {ip.exploded.split(":", 1)[0].encode() for ip in addresses if ip.version == 6}
    if v6:
        parts.append(rb"(?<![a-f0-9:])(?:" + b"|".join(sorted(v6))
                     + rb"):[a-f0-9:]{1,34}(?:\.[0-9]{1,3}){0,3}(?![a-f0-9:]|\.[0-9])")
    return re.compile(rb"(?P<ip>" + b"|".join(parts) + rb")(?P<cidr>/[0-9]{1,3}(?![a-z0-9_]|[.:][0-9]))?", re.I)


def _interface_matches(data, addresses):
    if not addresses:
        return
    for match in _address_pattern(addresses).finditer(data):
        try:
            ip = ipaddress.ip_address(match["ip"].decode("ascii"))
        except ValueError:
            continue
        if ip not in addresses:
            continue
        if match["cidr"]:
            prefix = int(match["cidr"][1:])
            if prefix < ip.max_prefixlen and ip == ipaddress.ip_network((ip, prefix), strict=False).network_address:
                continue  # A subnet constant, rather than an address assigned to a machine.
        yield match


def private_server_markers(root: Path, *, interfaces=None) -> list[bytes]:
    """Use registered node identities and site-specific aliases without printing their values."""
    path = root / ".local/resources/registry.sqlite3"
    if not path.exists():
        return []
    if path.is_symlink() or path.parent.is_symlink() or not path.is_file():
        raise ValueError("Private registry path is invalid")
    markers = set()
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10)) as db:
        rows = db.execute("SELECT data FROM servers").fetchall()
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "fleet_executors" in tables:
            for (raw,) in db.execute("SELECT data FROM fleet_executors"):
                executor = json.loads(raw)
                for key in ("node_identity", "machine_identity", "owner_namespace"):
                    value = executor.get(key)
                    if isinstance(value, str) and re.fullmatch(r"[a-f0-9]{32,64}", value, re.I):
                        markers.add(value.lower().encode())
    for (raw,) in rows:
        server = json.loads(raw)
        alias = server.get("id")
        if isinstance(alias, str) and len(alias) >= 4 and not re.fullmatch(r"(?:a100|s5000|h100|910b)", alias, re.I):
            markers.add(alias.encode("utf-8").lower())
        check = server.get("last_node_check") or {}
        observed = check.get("node_identity")
        if isinstance(observed, str) and re.fullmatch(r"[a-f0-9]{32,64}", observed, re.I):
            markers.add(observed.encode("utf-8").lower())
        if interfaces is not None:
            for item in check.get("network_interfaces") or ():
                if isinstance(item, dict) and (ip := _observed_interface(item.get("address"))):
                    interfaces.add(ip)
        connection = server.get("connection", {})
        for endpoint in [*(connection.get("jumps") or []), connection.get("target")]:
            if not isinstance(endpoint, dict):
                continue
            for key in ("host", "fingerprint"):
                value = endpoint.get(key)
                if isinstance(value, str) and len(value) >= 7 and value.lower() not in {"localhost", "127.0.0.1"}:
                    markers.add(value.encode("utf-8").lower())
    return sorted(markers)


def private_credential_markers(root: Path) -> list[bytes]:
    """Read local credentials only for comparison; never report their contents."""
    values = set()

    def add(value):
        if isinstance(value, str) and len(value.encode("utf-8")) >= 8:
            values.add(value.encode("utf-8"))

    vault_key = root / ".local/resources/vault.key"
    secrets = root / ".local/resources/secrets"
    if secrets.exists():
        if not vault_key.is_file() or vault_key.is_symlink() or not secrets.is_dir() or secrets.is_symlink():
            raise ValueError("Local credential store cannot be checked")
        sys.path.insert(0, str(root / "src"))
        from pilot_infra.resource_registry import ResourceVault

        vault = ResourceVault(root)
        try:
            for item in vault.catalog():
                add(vault.get(item["credential_ref"], item["kind"]))
        except Exception:
            raise ValueError("Local credential store cannot be checked") from None

    from dotenv import dotenv_values

    for path in (root / ".env", root / ".local/glm.env", root / ".local/workbench/model.env"):
        if path.is_file() and not path.is_symlink():
            for key, value in dotenv_values(path).items():
                if re.search(r"(?:api.?key|password|secret|token)$", key, re.I):
                    add(value)
    add(os.environ.get("REPOPILOT_API_KEY"))
    settings = root / ".local/host-settings.json"
    if settings.is_file() and not settings.is_symlink():
        value = json.loads(settings.read_text(encoding="utf-8"))
        references = set()
        for name in ("desired", "applied"):
            section = value.get(name, {})
            for model in section.get("models", [section.get("model")]) + section.get("provider_groups", []):
                if isinstance(model, dict) and model.get("auth_required") and model.get("credential_file"):
                    references.add((model.get("credential_file"), model.get("credential_ref")))
        helper = root / "harness/runtime/plugins/host-settings/key-reader.mjs"
        for path, ref in references:
            if isinstance(ref, str):
                add(os.environ.get(ref))
            if ref == "PILOT_MODEL_NOAUTH" or not Path(path).is_file():
                continue
            try:
                response = subprocess.run(["node", str(helper)], input=json.dumps({"path": path, "ref": ref}),
                                          capture_output=True, text=True, timeout=20, check=True)
                add(json.loads(response.stdout).get("value"))
            except Exception:
                raise ValueError("Local model credentials cannot be checked") from None
    return sorted(values)


def local_path_markers(root: Path) -> list[bytes]:
    """Detect this installation and user profile in native, JSON and POSIX path spellings."""
    paths = {str(root.resolve()), str(Path.home())}
    settings = root / ".local/host-settings.json"
    if settings.is_file() and not settings.is_symlink():
        value = json.loads(settings.read_bytes())
        for name in ("applied", "desired"):
            section = value.get(name) or {}
            paths.update(section.get(k) for k in ("workspace_root", "resource_root"))
            for model in [*(section.get("models") or []), *(section.get("provider_groups") or [])]:
                if isinstance(model, dict):
                    paths.add(model.get("credential_file"))
    return sorted({variant.lower().encode("utf-8") for p in paths if isinstance(p, str) and Path(p).is_absolute()
                   and len(Path(p).parts) >= 2 and len(p) >= 7
                   for variant in (p, p.replace("\\", "/"), p.replace("\\", "\\\\"))})


def public_scan_findings(name, data, markers, credentials, local_paths=(), interfaces=frozenset()):
    """Check the exact publication bytes. Return categories, never source values."""
    result = set(check_blob(name, data))
    lower = data.lower()
    lower_name = name.lower().encode("utf-8")
    if any(m in lower or m in lower_name for m in markers):
        result.add("registered private server identity")
    if any(_interface_matches(data, interfaces)) or any(_interface_matches(name.encode("utf-8"), interfaces)):
        result.add("registered private server identity")
    if any(m in lower or m in lower_name for m in local_paths):
        result.add("private local path")
    if any(m in data or m in name.encode("utf-8") for m in credentials):
        result.add("locally registered credential")
    return result


def publication_markers(root: Path):
    interfaces = set()
    markers = private_server_markers(root, interfaces=interfaces)
    return markers, private_credential_markers(root), local_path_markers(root), frozenset(interfaces)


def _display_name(name, markers, credentials, interfaces=frozenset()):
    # A pasted credential or host can occur in a filename as well as its contents.
    raw = name.encode("utf-8")
    for match in reversed(list(_interface_matches(raw, interfaces))):
        start, end = match.span("ip")
        raw = raw[:start] + b"[redacted]" + raw[end:]
    for value in credentials:
        raw = raw.replace(value, b"[redacted]")
    for value in markers:
        raw = re.sub(re.escape(value), b"[redacted]", raw, flags=re.I)
    raw = TOKEN.sub(b"[redacted]", USERINFO.sub(b"[redacted]", raw))
    return "".join(c if c.isprintable() else "?" for c in raw.decode("utf-8", "replace"))


def _history(revision):
    if revision is None:
        return []
    if revision == "all":
        refs = ["--all"]
    elif re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_./^~@{}-]{0,250}", revision):
        refs = [revision]
    else:
        raise ValueError("Invalid history revision or range")
    return subprocess.check_output(["git", "rev-list", "--topo-order", *refs, "--"], cwd=ROOT).splitlines()


def _read_object(proc, object_id, kind):
    if not re.fullmatch(rb"(?:[0-9a-f]{40}|[0-9a-f]{64})", object_id):
        raise ValueError("Invalid Git object ID")
    proc.stdin.write(object_id + b"\n")
    proc.stdin.flush()
    header = proc.stdout.readline().split()
    if len(header) != 3 or header[1] != kind:
        raise ValueError("Cannot read the expected Git object")
    data = proc.stdout.read(int(header[2]))
    if len(data) != int(header[2]) or proc.stdout.read(1) != b"\n":
        raise ValueError("Incomplete Git object response")
    return data


def index_entries(root: Path) -> list[tuple[str, str]]:
    """Return regular, resolved entries as (repository-relative path, staged blob ID)."""
    result = subprocess.run(["git", "ls-files", "--stage", "-z"], cwd=root, capture_output=True, check=True)
    entries = []
    for row in result.stdout.split(b"\0"):
        if not row:
            continue
        metadata, filename = row.split(b"\t", 1)
        mode, sha, stage = metadata.decode("ascii").split()
        if stage != "0" or mode not in {"100644", "100755"}:
            raise ValueError("Resolve non-file or unmerged index entries before publication")
        entries.append((filename.decode("utf-8"), sha))
    if not entries:
        raise ValueError("No tracked files to inspect")
    return entries


@contextmanager
def _git_objects(root):
    with subprocess.Popen(["git", "cat-file", "--batch"], cwd=root, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            yield proc
        finally:
            proc.stdin.close()
        if proc.wait(timeout=30):
            raise ValueError("Git could not complete the publication scan")


def index_blobs(root, entries):
    """Yield (path, bytes) from the captured index, without reopening working files."""
    with _git_objects(root) as proc:
        for name, sha in entries:
            yield name, _read_object(proc, sha.encode("ascii"), b"blob")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--history", nargs="?", const="all", metavar="REVISION_OR_RANGE",
                        help="also inspect commits and removed or renamed paths, optionally limited to e.g. origin/main..HEAD")
    parser.add_argument("--github-noreply", action="store_true", help="require GitHub noreply author and committer addresses in the selected history")
    options = parser.parse_args()
    revision = options.history
    if options.github_noreply and not revision:
        parser.error("--github-noreply requires --history and a commit selection")
    commits = _history(revision)
    entries = index_entries(ROOT)
    failures = set()
    markers, credentials, paths, interfaces = publication_markers(ROOT)

    def inspect(name, data, source):
        failures.update((name, source, reason) for reason in public_scan_findings(name, data, markers, credentials, paths, interfaces))

    # A blob may appear under both a public filename and a private filename.
    # Deduplicate by (path, object) so that rename-and-delete history is inspected.
    seen, trees = set(), set()
    for name, data in index_blobs(ROOT, entries):
        inspect(name, data, "index")
    if commits:
        with _git_objects(ROOT) as proc:
            for oid in commits:
                commit = _read_object(proc, oid, b"commit")
                headers, _, message = commit.partition(b"\n\n")
                tree = headers.splitlines()[0].removeprefix(b"tree ")
                ref = "history " + oid[:12].decode("ascii")
                inspect("<commit message>", message, ref)
                for field in (b"author", b"committer"):
                    rows = [line for line in headers.splitlines() if line.startswith(field + b" ")]
                    label = "<commit " + field.decode("ascii") + ">"
                    inspect(label, b"\n".join(rows), ref)
                    if options.github_noreply and (len(rows) != 1 or not re.fullmatch(
                            field + rb" [^<>]* <(?:[a-z0-9._+-]+@users\.noreply\.github\.com|noreply@github\.com)> -?\d+ [+-]\d{4}",
                            rows[0], re.I)):
                        failures.add((label, ref, "Git identity uses an address outside GitHub noreply"))
                if tree in trees:
                    continue
                trees.add(tree)
                listing = subprocess.check_output(["git", "ls-tree", "-rz", tree.decode("ascii")], cwd=ROOT)
                for entry in filter(None, listing.split(b"\0")):
                    metadata, raw_name = entry.split(b"\t", 1)
                    mode, kind, blob = metadata.split()
                    name = raw_name.decode("utf-8")
                    if (name, blob) in seen:
                        continue
                    seen.add((name, blob))
                    if kind != b"blob" or mode not in {b"100644", b"100755"}:
                        failures.add((name, ref, "non-file history entry"))
                    if kind == b"blob":
                        inspect(name, _read_object(proc, blob, kind), ref)
    result = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=ROOT, capture_output=True, check=True)
    candidates = [name.decode("utf-8") for name in result.stdout.split(b"\0") if name]
    for name in candidates:
        path = ROOT / name
        if path.is_symlink():
            failures.add((name, "worktree", "symlink requires review"))
        elif path.is_file():
            inspect(name, path.read_bytes(), "worktree")
    for name, source, reason in sorted(failures):
        print(f"{_display_name(name, [*markers, *paths], credentials, interfaces)} ({source}): {reason}")
    print(f"Publication scan: {len(entries)} index files, {len(candidates)} worktree candidates, {len(failures)} findings")
    if revision is not None:
        print(f"History scan: {len(commits)} commits, {len(seen)} distinct path/blob pairs")
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
