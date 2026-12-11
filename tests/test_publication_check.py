"""The publication guard detects private paths and credential patterns."""

import ipaddress
import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

from pilot_infra.resource_registry import ResourceVault
from scripts import check_publication
from scripts.check_publication import check_blob


def test_private_paths_and_key_patterns_are_rejected():
    assert check_blob(".local/resources/vault.key", b"fixture")
    assert check_blob("exports/experiment.fernet", b"fixture")
    assert check_blob("workspace/output.txt", b"fixture")
    assert check_blob("weights/model.safetensors", b"fixture")
    assert check_blob("nested/.env.local", b"fixture")
    assert check_blob("exports/docker.env", b"fixture")
    assert check_blob("Private/snapshot.json", b"{}")
    assert check_blob("nested/.local/settings.json", b"fixture")
    assert check_blob("nested/.credentials.yaml", b"fixture")
    assert check_blob("nested/.credentials.json", b"fixture")
    assert check_blob("config/host-settings.json", b"{}")
    assert check_blob("nested/server.sqlite3-wal", b"fixture")
    assert check_blob("nested/run.log", b"fixture")
    assert check_blob("src/module.py", b"-----BEGIN " + b"PRIVATE KEY-----")
    assert check_blob("copied.txt", b"-----BEGIN " + b"ENCRYPTED PRIVATE KEY-----")
    assert check_blob("connection.txt", b"PuTTY-User-Key-" + b"File-3: ssh-ed25519\n")
    assert check_blob("exports/settings.json", b'{"password":' + b'"latestServiceValue"}')
    assert check_blob("config.txt", b"sk-" + b"A" * 32)
    assert check_blob("config.txt", b"api_key=" + b"'unguessable-credential-value'")
    assert check_blob("models.json", b'{"api_key":' + b'"unguessable-credential-value"}')
    assert check_blob(".env.example", b"INFERENCE_API_KEY=" + b"opaque-production-value\r\n")
    assert check_blob("config.txt", b"https://" + b"name:password@real-host.invalid-test/path")


def test_public_templates_and_explicit_example_urls_are_allowed():
    assert not check_blob(".env.example", b"API_KEY=\n")
    assert not check_blob(".env.example", b"API_KEY=\r\nNEXT_SETTING=production\r\n")
    assert not check_blob(".env.example", b"API_KEY=" + b"${MY_SECRET}\n")
    assert not check_blob("tests/example.py", b"https://user:password@example.org/path")
    assert not check_blob("harness/runtime/plugins/workspace/index.mjs", b"export {}")


def test_registered_public_interfaces_are_compared_as_addresses_and_redacted(tmp_path):
    # Generated fixture addresses exist only in this test registry. No network is used.
    v4 = ipaddress.IPv4Address(bytes([47, 123, 41, 7]))
    v6 = ipaddress.IPv6Address((0x2c57 << 112) | (7 << 32) | 11)
    subnet_base = ipaddress.IPv4Address(bytes([47, 123, 42, 0]))
    private = tmp_path / ".local/resources"
    private.mkdir(parents=True)
    ignored = ["0.0.0.0", "127.0.0.1", "10.0.0.1", "224.0.0.1", "169.254.9.1", "fe80::1", "::1", "ff02::1",
               "192.0.2.17", "198.51.100.41", "203.0.113.9", "2001:db8::1", "3fff:abc::1", "malformed"]
    observed = [str(v4), v6.exploded.upper() + "/64", str(subnet_base), *ignored]
    with closing(sqlite3.connect(private / "registry.sqlite3")) as db, db:
        db.execute("CREATE TABLE servers(data TEXT)")
        db.execute("INSERT INTO servers VALUES(?)", (json.dumps({
            "last_node_check": {"network_interfaces": [{"address": val} for val in observed]}}),))
    markers = check_publication.publication_markers(tmp_path)
    assert markers[3] == frozenset({v4, v6, subnet_base})
    for val in (str(v4), f"{v4}/24", f"[{v6}]:443", v6.exploded.upper(), str(subnet_base)+"/32"):
        assert check_publication.public_scan_findings("result.txt", val.encode(), *markers) == {"registered private server identity"}
    unrelated = [str(v4)+"1", "1"+str(v4), "1."+str(v4), v6.exploded+"1", str(subnet_base)+"/24", *ignored]
    assert not check_publication.public_scan_findings("result.txt", "\n".join(unrelated).encode(), *markers)
    name = f"records/{v4}/{v6.exploded.upper()}.json"
    assert check_publication.public_scan_findings(name, b"", *markers) == {"registered private server identity"}
    assert check_publication._display_name(name, [], [], markers[3]) == "records/[redacted]/[redacted].json"


def test_guard_scans_staged_and_unstaged_data_without_printing_private_identities(tmp_path, monkeypatch, capsys):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    (tmp_path / ".gitignore").write_text(".local/\n", encoding="utf-8")
    source = tmp_path / "public.txt"
    source.write_text("safe", encoding="utf-8")
    subprocess.run(["git", "add", ".gitignore", "public.txt"], cwd=tmp_path, check=True)
    private = tmp_path / ".local/resources"
    private.mkdir(parents=True)
    host = "server-fixture.example.internal"
    with closing(sqlite3.connect(private / "registry.sqlite3")) as db, db:
        db.execute("CREATE TABLE servers(data TEXT)")
        db.execute("INSERT INTO servers VALUES (?)", (json.dumps({"connection": {"target": {"host": host}}}),))
    monkeypatch.setattr(check_publication, "ROOT", tmp_path)
    monkeypatch.setattr(sys, "argv", ["check_publication.py"])
    source.write_text("connection to " + host, encoding="utf-8")
    assert check_publication.main() == 1
    output = capsys.readouterr().out
    assert "worktree" in output and "registered private server identity" in output and host not in output
    secret = "unique fixture credential value 4591"
    ResourceVault(tmp_path).put({"label": "fixture", "kind": "password", "value": secret})
    source.write_text("ordinary text " + secret, encoding="utf-8")
    assert check_publication.main() == 1
    output = capsys.readouterr().out
    assert "locally registered credential" in output and secret not in output
    source.write_text("sk-" + "A" * 32, encoding="utf-8")
    subprocess.run(["git", "add", "public.txt"], cwd=tmp_path, check=True)
    source.write_text("safe again", encoding="utf-8")
    assert check_publication.main() == 1
    output = capsys.readouterr().out
    assert "index" in output and "credential-like token" in output and "A" * 32 not in output


def test_git_ignores_local_credentials_databases_and_logs():
    root = Path(__file__).resolve().parents[1]
    for name in (".local/resources/registry.sqlite3", "nested/.local/credentials.json", "nested/.ssh/config",
                 "nested/private/state.json", "nested/.credentials.yaml", "server.sqlite3-wal", "runtime.log",
                 "nested/settings/host-settings.json", "connection/known_hosts", "exports/model.env",
                 "copy/.docker/config.json", "copy/.kube/config", "copy/.netrc", "copy/id_ecdsa_sk",
                 "copy/operator-known_hosts", "copy/connection.ppk", "copy/session.jsonl",
                 "copy/session.v4.jsonl", "copy/session.v4.jsonl.zstd", "copy/pilot-scope-v1-fixture.bak"):
        result = subprocess.run(["git", "check-ignore", "-q", "--no-index", "--", name], cwd=root)
        assert result.returncode == 0, name
        assert check_blob(name, b"fixture"), name


@pytest.mark.parametrize("case", ["removed-secret", "renamed-private-path", "message-only"])
def test_outgoing_history_checks_intermediate_commits_and_paths(tmp_path, monkeypatch, capsys, case):
    def git(*args):
        return subprocess.check_output(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                                        "-c", "commit.gpgsign=false", *args], cwd=tmp_path)

    git("init", "-q")
    source = tmp_path / "public.txt"
    source.write_bytes(b"safe")
    git("add", "public.txt")
    git("commit", "-qm", "base")
    base = git("rev-parse", "HEAD").decode().strip()
    secret = b"ghp_" + b"B" * 32
    if case == "removed-secret":
        source.write_bytes(secret)
    elif case == "renamed-private-path":
        source.rename(tmp_path / "host-settings.json")
    else:
        source.write_bytes(b"updated")
    git("add", "-A")
    git("commit", "-qm", secret.decode() if case == "message-only" else "intermediate")
    if case == "renamed-private-path":
        (tmp_path / "host-settings.json").rename(source)
    source.write_bytes(b"safe")
    git("add", "-A")
    git("commit", "-qm", "restored")
    monkeypatch.setattr(check_publication, "ROOT", tmp_path)
    monkeypatch.setattr(sys, "argv", ["check_publication.py", "--history", base + "..HEAD"])
    assert check_publication.main() == 1
    output = capsys.readouterr().out
    assert "History scan: 2 commits" in output and "(history " in output and secret.decode() not in output
    monkeypatch.setattr(sys, "argv", ["check_publication.py", "--history", "HEAD..HEAD"])
    assert check_publication.main() == 0


@pytest.mark.parametrize("restricted_field", ["author", "committer", None])
def test_publication_can_check_both_git_identity_addresses_without_printing_them(tmp_path, monkeypatch, capsys, restricted_field):
    private = "private-person@example.invalid"
    for field in ("author", "committer"):
        monkeypatch.setenv("GIT_" + field.upper() + "_NAME", "Fixture")
        monkeypatch.setenv("GIT_" + field.upper() + "_EMAIL",
                           private if field == restricted_field else "42+fixture@users.noreply.github.com")
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    (tmp_path / "public.txt").write_text("fixture", encoding="utf-8")
    subprocess.run(["git", "add", "public.txt"], cwd=tmp_path, check=True)
    subprocess.run(["git", "-c", "commit.gpgsign=false", "commit", "-qm", "fixture"], cwd=tmp_path, check=True)
    monkeypatch.setattr(check_publication, "ROOT", tmp_path)
    monkeypatch.setattr(sys, "argv", ["check_publication.py", "--history", "HEAD", "--github-noreply"])
    assert check_publication.main() == int(restricted_field is not None)
    output = capsys.readouterr().out
    assert private not in output
    if restricted_field:
        assert f"<commit {restricted_field}>" in output


def test_archivable_index_bytes_and_private_names_are_checked_without_disclosure(tmp_path, monkeypatch, capsys):
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    alias = "owned-" + "fixture-node"
    data = tmp_path / (alias + ".txt")
    data.write_bytes(b"staged content")
    subprocess.run(["git", "add", data.name], cwd=tmp_path, check=True)
    data.write_bytes(b"updated")
    entries = check_publication.index_entries(tmp_path)
    assert list(check_publication.index_blobs(tmp_path, entries)) == [(data.name, b"staged content")]
    private = tmp_path / ".local/resources"
    private.mkdir(parents=True)
    (tmp_path / ".gitignore").write_text(".local/\n")
    with closing(sqlite3.connect(private / "registry.sqlite3")) as db, db:
        db.execute("CREATE TABLE servers(data TEXT)")
        db.execute("INSERT INTO servers VALUES (?)", (json.dumps({"id": alias}),))
    data.write_text(str(tmp_path / "workspace"))
    monkeypatch.setattr(check_publication, "ROOT", tmp_path)
    monkeypatch.setattr(sys, "argv", ["check_publication.py"])
    assert check_publication.main() == 1
    output = capsys.readouterr().out
    assert "private local path" in output and "registered private server identity" in output
    assert alias not in output and str(tmp_path) not in output
