"""Release manifests must reject user/model/private paths before SSH access."""
import hashlib
import importlib
import io
import json
import subprocess
import sys
import tarfile
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock

import pytest


def deployment(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    return importlib.import_module("deploy")


def git(root, *args):
    return subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)


@pytest.fixture
def repo(tmp_path):
    git(tmp_path, "init", "--quiet")
    git(tmp_path, "config", "core.autocrlf", "false")
    (tmp_path / "src").mkdir()
    (tmp_path / ".local").mkdir()
    (tmp_path / "src/entry.py").write_bytes(b"indexed source")
    git(tmp_path, "add", "src/entry.py")
    return tmp_path


def test_cleanup_rejects_protected_data_before_connection(tmp_path, monkeypatch):
    release = deployment(monkeypatch)
    monkeypatch.setattr(release, "ROOT", tmp_path)
    monkeypatch.setattr(release, "connect", lambda: pytest.fail("SSH must not be used"))
    plan = tmp_path / "unsafe.json"
    for path in ("runs/apps/id/candidates/c1/app.py", ".local/glm.env", "src/../runs/model",
                 "src/.local/key", "src/node_modules/file", "src/.env", "src/private.pem",
                 "/data/model", "../outside.py", "src/host-settings.json", "src/private/state",
                 "src/.env.staging", "src//duplicate", "src/credentials.pfx", "src/a:b"):
        plan.write_text(json.dumps({"delete": [path]}))
        monkeypatch.setattr("sys.argv", ["deploy.py", "--cleanup-plan", str(plan), "--apply"])
        with pytest.raises(ValueError, match="protected paths"):
            release.main()


def test_source_bundle_omits_untracked_files_caches_and_internal_documents(repo, monkeypatch):
    release = deployment(monkeypatch)
    monkeypatch.setattr(release, "ROOT", repo)
    (repo / ".gitignore").write_text("*.scratch\n", encoding="utf-8")
    for name in ("src/new-tool.py", "src/instance.scratch", "src/pilot_host/__pycache__/cli.pyc",
                 "src/pilot_host/.local/key", "src/pilot_host/.env",
                 "src/project.egg-info/PKG-INFO", "docs/CAPABILITIES.md", "docs/field-run.md",
                 "docs/architecture/system.svg", "docs/architecture/field-topology.svg",
                 "runs/model.bin", ".local/ssh.env", "scripts/node_modules/file"):
        file = repo / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("fixture")
    git(repo, "add", "docs")
    assert set(release.sources()) == {"src/entry.py", "docs/CAPABILITIES.md", "docs/architecture/system.svg"}
    assert release.valid_delete("src/retired/driver.py")


@pytest.mark.parametrize("where", ["index", "worktree", "delete", "filename"])
def test_refuses_sensitive_index_worktree_and_manifest_before_opening_ssh(repo, monkeypatch, capsys, where):
    release = deployment(monkeypatch)
    monkeypatch.setattr(release, "ROOT", repo)
    monkeypatch.setattr(release, "connect", lambda: pytest.fail("SSH must not be used"))
    secret = "sk-" + "A" * 36
    args = ["deploy.py", "--apply"]
    if where in {"index", "worktree"}:
        (repo / "src/entry.py").write_text(secret)
        if where == "index":
            git(repo, "add", "src/entry.py")
            (repo / "src/entry.py").write_text("clean worktree")
    elif where == "filename":
        name = "src/" + secret + ".py"
        (repo / name).write_text("fixture")
        git(repo, "add", name)
    else:
        plan = repo / "cleanup.json"
        plan.write_text(json.dumps({"delete": ["src/" + secret + ".py"]}))
        args += ["--cleanup-plan", str(plan)]
    monkeypatch.setattr("sys.argv", args)
    with pytest.raises(ValueError, match="Publication scan rejected") as error:
        release.main()
    output = capsys.readouterr()
    assert secret not in str(error.value) + output.out + output.err


def test_forced_tracked_ignored_source_and_missing_git_fail_closed(repo, tmp_path_factory, monkeypatch):
    release = deployment(monkeypatch)
    monkeypatch.setattr(release, "ROOT", repo)
    (repo / ".gitignore").write_text("*.scratch\n")
    (repo / "src/local.scratch").write_text("data")
    git(repo, "add", "-f", "src/local.scratch")
    with pytest.raises(ValueError, match="ignored"):
        release.sources()
    monkeypatch.setattr(release, "ROOT", tmp_path_factory.mktemp("nonrepo"))
    with pytest.raises(ValueError, match="verified|Git root"):
        release.sources()


def test_nonregular_index_and_missing_tracked_sources_cannot_enter_release(repo, monkeypatch):
    release = deployment(monkeypatch)
    monkeypatch.setattr(release, "ROOT", repo)
    sha = git(repo, "rev-parse", ":src/entry.py").stdout.decode().strip()
    git(repo, "update-index", "--cacheinfo", "120000," + sha + ",src/entry.py")
    with pytest.raises(ValueError, match="non-file"):
        release.sources()
    git(repo, "update-index", "--cacheinfo", "100644," + sha + ",src/entry.py")
    (repo / "src/entry.py").rename(repo / "moved-entry.py")
    with pytest.raises(ValueError, match="could not be verified"):
        release.sources()


@pytest.mark.parametrize("entry", ["deploy", "stage_infra", "sync_infra_stage"])
def test_each_upload_uses_prechecked_bytes_after_the_worktree_changes(repo, monkeypatch, entry):
    release = deployment(monkeypatch)
    script = importlib.import_module(entry)
    monkeypatch.setattr(release, "ROOT", repo)
    monkeypatch.setattr(script, "ROOT", repo)
    stage = release.REMOTE + "/.local/infra-qa-123456789a"
    (repo / ".local/infra-stage.json").write_text(json.dumps({"stage": stage}))
    reviewed = b"current tracked changes, reviewed before connecting"
    (repo / "src/entry.py").write_bytes(reviewed)
    client = MagicMock()
    sftp = client.open_sftp.return_value
    sftp.__enter__.return_value = sftp
    uploaded = {}

    @contextmanager
    def opened(name, mode):
        assert "b" in mode
        buffer = io.BytesIO()
        yield buffer
        uploaded[name.rsplit("/", 1)[-1]] = buffer.getvalue()

    sftp.file.side_effect = opened
    sftp.putfo.side_effect = lambda data, name: uploaded.update({name.rsplit("/", 1)[-1]: data.read()})
    channel_out, channel_err = MagicMock(), MagicMock()
    channel_out.read.return_value, channel_err.read.return_value = b"OK", b""
    channel_out.channel.recv_exit_status.return_value = 0
    client.exec_command.return_value = (MagicMock(), channel_out, channel_err)

    def connect():
        (repo / "src/entry.py").write_text("sk-" + "Q" * 36)
        return client, {}

    monkeypatch.setattr(script, "connect", connect)
    monkeypatch.setattr(release, "remote", lambda *_: {"changed": ["src/entry.py"], "delete": []})
    monkeypatch.setattr("sys.argv", ["deploy.py", "--apply", "--backup-dir", ".local/site-backups"]
                        if entry == "deploy" else [entry + ".py"])
    script.main()
    archive, = [value for name, value in uploaded.items() if name.endswith(".tar.gz")]
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        assert tar.getnames() == ["src/entry.py"]
        assert tar.extractfile("src/entry.py").read() == reviewed
    if entry == "deploy":
        assert json.loads(uploaded["manifest.json"])["sources"] == {"src/entry.py": hashlib.sha256(reviewed).hexdigest()}
        assert Path(sftp.get.call_args.args[1]).parent == repo / ".local/site-backups"


def test_qa_refresh_checks_saved_destination_before_uploading(repo, monkeypatch):
    deployment(monkeypatch)
    script = importlib.import_module("sync_infra_stage")
    monkeypatch.setattr(script, "ROOT", repo)
    monkeypatch.setattr(script, "connect", lambda: pytest.fail("SSH must not be used"))
    (repo / ".local/infra-stage.json").write_text(json.dumps({"stage": script.REMOTE + "/src/app"}))
    with pytest.raises(ValueError, match="stage identity"):
        script.main()


def test_backs_up_private_preimages_outside_public_sources(repo, monkeypatch):
    release = deployment(monkeypatch)
    monkeypatch.setattr(release, "ROOT", repo)
    monkeypatch.setattr(release, "connect", lambda: pytest.fail("SSH must not be used"))
    monkeypatch.setattr("sys.argv", ["deploy.py", "--apply", "--backup-dir", "src/archives"])
    with pytest.raises(ValueError, match="backups must stay under"):
        release.main()


@pytest.mark.parametrize("copy_env", [False, True])
def test_stage_keeps_existing_host_settings_private_unless_requested(repo, monkeypatch, copy_env):
    release = deployment(monkeypatch)
    script = importlib.import_module("stage_infra")
    monkeypatch.setattr(release, "ROOT", repo)
    monkeypatch.setattr(script, "ROOT", repo)
    monkeypatch.setattr(script, "REMOTE", repo.as_posix())
    monkeypatch.setattr("sys.argv", ["stage_infra.py"] + (["--copy-runtime-env"] if copy_env else []))
    (repo / ".local/docker.env").write_text("private test setting")
    client, stdin, stdout, stderr = MagicMock(), MagicMock(), MagicMock(), MagicMock()
    client.open_sftp.return_value.file.side_effect = lambda name, mode: Path(name).open(mode)
    monkeypatch.setattr(Path, "symlink_to", lambda *_args, **_kwargs: None)
    stdin.write.side_effect = lambda program: exec(compile(program, "<qa-stage>", "exec"), {})
    stdout.read.return_value, stderr.read.return_value = b"completed", b""
    stdout.channel.recv_exit_status.return_value = 0
    client.exec_command.return_value = stdin, stdout, stderr
    monkeypatch.setattr(script, "connect", lambda: (client, {}))
    script.main()
    stage = Path(json.loads((repo / ".local/infra-stage.json").read_text())["stage"])
    private = stage / ".local/docker.env"
    assert private.exists() is copy_env
    if copy_env:
        assert private.read_bytes() == (repo / ".local/docker.env").read_bytes()


def test_remote_evaluator_runs_reviewed_stage_bytes_without_an_upload(repo, monkeypatch):
    release = deployment(monkeypatch)
    script = importlib.import_module("infra_remote_eval")
    monkeypatch.setattr(release, "ROOT", repo)
    monkeypatch.setattr(script, "ROOT", repo)
    filename = "scripts/evaluate_pilot_infra.py"
    (repo / "scripts").mkdir()
    source = repo / filename
    source.write_bytes(b"import sys\nprint(sys.argv[1])\n")
    git(repo, "add", filename)
    expected = hashlib.sha256(source.read_bytes()).hexdigest()
    stage = release.REMOTE + "/.local/infra-qa-123456789a"
    (repo / ".local/infra-stage.json").write_text(json.dumps({"stage": stage}))
    monkeypatch.setattr("sys.argv", ["infra_remote_eval.py", "status"])
    client, command = MagicMock(), MagicMock()
    monkeypatch.setattr(script, "connect", lambda: (client, {}))
    monkeypatch.setattr(script, "command", command)
    script.main()
    client.open_sftp.assert_not_called()
    assert expected in command.call_args.args[1]
    argv = [sys.executable, "-B", "-c", script.VERIFIED_ENTRY, expected, filename, "status", "--root", str(repo)]
    assert subprocess.check_output(argv, cwd=repo, text=True).strip() == "status"
    source.write_text("raise Exception('must not run')")
    altered = subprocess.run(argv, cwd=repo, capture_output=True, text=True)
    assert altered.returncode and "refresh the QA stage" in altered.stderr and "must not run" not in altered.stderr
