"""Exercise the node daemon's authenticated single-frame protocol and socket ownership."""

import configparser
import hashlib
import json
import os
import shutil
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import pd_site_server as site
from pilot_infra import pd_site_services as services
from pilot_infra.pd_site_adapter import _exchange_frame
from pilot_infra.pd_site_candidates import export_site_runtime


def envelope():
    return {"protocol": site.PROTOCOL, "action": "inventory", "nonce": "a" * 32, "scope": {"role": "decode"},
            "body": {}, "expires_at": time.time() + 15}


class Handler:
    def __init__(self):
        self.calls = []

    def handle(self, request):
        self.calls.append(request)
        if request["action"] == "close_observation":
            return {"closed": True}
        if request["action"] == "lane_probe":
            return {"step": request["body"]["step"]}
        return {"inventory_count": 0}


@pytest.mark.parametrize("defect", ["valid", "close", "close_body", "close_on_control", "lane", "lane_on_observer", "handler_error", "admission_issue",
                                    "wrong_uid", "second_frame", "expired",
                                    "wrong_role", "invalid_nonce", "duplicate_key", "oversize", "empty"])
def test_single_bound_request_with_actual_stream(monkeypatch, defect):
    request, handler = envelope(), Handler()
    def peer(_, uid):
        if uid != 7:
            raise ValueError("Wrong peer")
    monkeypatch.setattr(site, "check_peer_uid", peer)
    if defect == "admission_issue":
        request["action"] = "admit"
        def missing(request):
            handler.calls.append(request)
            raise site.AdmissionIssue("runtime_packages", "sensitive local path")
        monkeypatch.setattr(handler, "handle", missing)
    elif defect == "handler_error":
        def fail(request):
            handler.calls.append(request)
            raise RuntimeError("sensitive local path")
        monkeypatch.setattr(handler, "handle", fail)
    elif defect == "wrong_role":
        request["action"] = "launch"
    elif defect == "invalid_nonce":
        request["nonce"] = "foreign"
    elif defect == "expired":
        request["expires_at"] = time.time() - 1
    elif defect in {"close", "close_body", "close_on_control"}:
        request["action"] = "close_observation"
        if defect == "close_body":
            request["body"] = {"restored": True}
    elif defect in {"lane", "lane_on_observer"}:
        request.update(action="lane_probe", body={"step": "offer", "challenge": "b" * 32, "deadline": int(time.time()) + 10})
    raw = json.dumps(request).encode()
    if defect == "duplicate_key":
        raw = raw.replace(b'"action":', b'"action":"probe","action":')
    prefix = site.MAX_REQUEST + 1 if defect == "oversize" else len(raw)
    client, server = socket.socketpair()
    with client, server, ThreadPoolExecutor(max_workers=1) as pool:
        if defect != "empty":
            client.sendall(struct.pack("!I", prefix) + raw + (b"!" if defect == "second_frame" else b""))
        client.shutdown(socket.SHUT_WR)
        role = "control" if defect in {"close_on_control", "lane", "admission_issue"} else "observer"
        work = pool.submit(site.handle_connection, server, role, 8 if defect == "wrong_uid" else 7, handler)
        if defect not in {"valid", "close", "lane", "handler_error", "admission_issue"}:
            with pytest.raises((ValueError, TimeoutError, EOFError)):
                work.result(timeout=3)
            assert not handler.calls
            return
        work.result(timeout=3)
        client.settimeout(2)
        with client.makefile("rb") as stream:
            size, = struct.unpack("!I", stream.read(4))
            reply = json.loads(stream.read(size))
        assert len(handler.calls) == 1
        assert {key: reply[key] for key in ("action", "scope", "protocol", "nonce")} == {
            key: request[key] for key in ("action", "scope", "protocol", "nonce")}
        if defect == "valid":
            assert reply["result"] == {"inventory_count": 0}
        elif defect == "close":
            assert reply["result"] == {"closed": True}
        elif defect == "lane":
            assert reply["result"] == {"step": "offer"}
        elif defect == "admission_issue":
            assert reply["error"] == {"code": "admission_pending", "reason": "runtime_packages"}
            assert "sensitive" not in json.dumps(reply) and "result" not in reply
        else:
            assert reply["error"] == {"code": "operation_unconfirmed"}
            assert "sensitive" not in json.dumps(reply) and "result" not in reply


@pytest.mark.skipif(sys.platform != "linux" or not hasattr(os, "getuid"), reason="Linux service flock and SO_PEERCRED")
def test_listener_restart_live_exclusion_and_replacement(monkeypatch):
    if not os.getuid():
        pytest.skip("The service runs under a non-root account")
    unix_uid = os.geteuid()
    with tempfile.TemporaryDirectory(prefix="pd-svc-") as work:
        path = Path(work) / "agent.sock"
        monkeypatch.setattr(site, "checked_socket_directory", lambda *_: (work, unix_uid))
        monkeypatch.setattr(site, "checked_socket_path", lambda *_: str(path))
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stale:
            stale.bind(str(path))
        with site.site_listener("observer") as actual:
            with pytest.raises(BlockingIOError), site.site_listener("observer"):
                pass
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.connect(str(path))
                connection, _ = actual.accept()
                with connection:
                    worker = threading.Thread(target=site.handle_connection,
                                              args=(connection, "observer", unix_uid, Handler()))
                    worker.start()
                    result = _exchange_frame(client, unix_uid, envelope(), time.monotonic() + 3)
                    worker.join(3)
                    assert not worker.is_alive() and "result" in result
            path.rename(Path(work) / "old")
            path.write_text("replacement", encoding="ascii")
        assert path.read_text(encoding="ascii") == "replacement"


@pytest.mark.pilot_scenario("cross_node", workflow="site_service_handoff")
def test_exported_systemd_package_separates_bootstrap_restart_and_live_peer_handoff(tmp_path):
    runtime = tmp_path / "site.pyz"
    sha = export_site_runtime(runtime)["archive_sha256"]
    output = tmp_path / "site.zip"
    entry = [sys.executable, "-I", "-S", "-B", str(runtime)]
    command = [*entry, "service-config", "--control-uid", "2001", "--observer-uid", "2002",
               "--relay-uid", "5000", "--sha256", sha, "--output", str(output)]
    receipt = json.loads(subprocess.check_output(command, cwd=tmp_path, timeout=20))
    assert receipt["expected_uids"] == {"control": 2001, "observer": 2002, "relay": 5000}
    assert receipt["archive_sha256"] == hashlib.sha256(output.read_bytes()).hexdigest()
    prefix = "etc/systemd/system/pilot-pd-"
    base = "usr/local/lib/pilot-pd/" + sha
    with zipfile.ZipFile(output) as archive:
        assert sorted(archive.namelist()) == receipt["files"]
        assert archive.read(base + ".pyz") == runtime.read_bytes()
        assert archive.read(base + ".sha256") == f"{sha}  /{base}.pyz\n".encode()
        for name in ("layout", "control", "observer", "control-initialize", "observer-initialize"):
            config = configparser.ConfigParser()
            config.read_string(archive.read(prefix + name + ".service").decode())
            service = config["Service"]
            assert service["ExecStartPre"] == f"/usr/bin/sha256sum --check --status /{base}.sha256"
            assert service["ExecStart"].startswith(f"/usr/bin/python3 -I -S -B /{base}.pyz ")
            if name == "layout":
                assert service.get("User", "root") == "root" and "service-layout" in service["ExecStart"]
                continue
            role = name.split("-")[0]
            assert service["User"] == str(receipt["expected_uids"][role])
            assert config["Unit"]["Requires"] == "pilot-pd-layout.service"
            if name.endswith("-initialize"):
                assert not config.has_section("Install") and "init-service-store" in service["ExecStart"]
            else:
                assert "--initialize" not in service["ExecStart"]
                assert "--check-published-store" in service["ExecStart"]
                assert f"--state-dir {receipt['state_dirs'][role]} --client-uid 5000" in service["ExecStart"]
                assert ("--await-baseline" in service["ExecStart"]) == (role == "observer")
                assert service["Restart"] == "on-failure"
        analyzer = shutil.which("systemd-analyze") if sys.platform == "linux" else None
        if analyzer:
            units = []
            for name in archive.namelist():
                if name.endswith(".service"):
                    path = tmp_path / Path(name).name
                    path.write_bytes(archive.read(name))
                    units.append(str(path))
            subprocess.run([analyzer, "--man=no", "verify", *units], check=True, capture_output=True, timeout=20)
    assert subprocess.run(command, cwd=tmp_path, capture_output=True, timeout=20).returncode != 0
    assert hashlib.sha256(output.read_bytes()).hexdigest() == receipt["archive_sha256"]
    for option, value in (("--sha256", "a" * 64), ("--control-uid", "0"), ("--observer-uid", "2001"),
                          ("--relay-uid", "2002"), ("--relay-uid", "-1")):
        invalid = command.copy()
        invalid[invalid.index(option) + 1] = value
        invalid[-1] = str(tmp_path / "invalid.zip")
        assert subprocess.run(invalid, cwd=tmp_path, capture_output=True, timeout=20).returncode != 0
        assert not Path(invalid[-1]).exists()
    help_text = subprocess.check_output([*entry, "service-handoff", "--help"], cwd=tmp_path, timeout=20)
    assert b"--relay-uid" in help_text


@pytest.mark.parametrize("role", ["control", "observer"])
def test_explicit_journal_initialization_recovers_unpublished_state_and_detects_loss(tmp_path, monkeypatch, role):
    uid = getattr(os, "geteuid", lambda: 1001)() or 1001
    monkeypatch.setattr(os, "geteuid", lambda: uid, raising=False)
    monkeypatch.setattr(os, "getresuid", lambda: (uid,) * 3, raising=False)
    if os.name != "posix":
        @contextmanager
        def lock(directory):
            with (tmp_path / (directory.name + ".lock")).open("ab") as handle:
                yield handle.fileno()

        monkeypatch.setattr(services, "_lock", lock)
    monkeypatch.setattr(services, "_directory", lambda path, *_: path.is_dir() or pytest.fail("Expected directory"))
    parent = tmp_path / role
    parent.mkdir(mode=0o700)
    failure = services._store
    def interrupted(role, directory, initialize):
        result = failure(role, directory, initialize)
        if initialize:
            raise RuntimeError("interrupted before publication")
        return result
    with monkeypatch.context() as attempt:
        attempt.setattr(services, "_store", interrupted)
        with pytest.raises(RuntimeError, match="interrupted"):
            services.initialize_store(role, parent)
    assert not (parent / "state").exists() and (parent / ".initializing-state").is_dir()
    unrelated = parent / ".initializing-state" / "unrelated"
    unrelated.write_text("preserved")
    with pytest.raises(ValueError, match="Unexpected files"):
        services.initialize_store(role, parent)
    assert unrelated.read_text() == "preserved"
    unrelated.unlink()
    original = services.initialize_store(role, parent)
    assert services.initialize_store(role, parent) == original
    with pytest.raises(ValueError, match="identity changed"):
        services.verify_publication(Path(original["state_dir"]), "0" * 32)
    final = Path(original["state_dir"])
    marker = final / (role + "-store-id")
    identity = marker.read_bytes()
    marker.write_bytes(b"a" * 32)
    with pytest.raises(ValueError):
        services.initialize_store(role, parent)
    assert marker.read_bytes() == b"a" * 32
    marker.write_bytes(identity)
    final.rename(tmp_path / "outside")
    with pytest.raises(ValueError, match="administrator review"):
        services.initialize_store(role, parent)
    assert not final.exists()
    (tmp_path / "outside").rename(final)
    assert services.initialize_store(role, parent) == original


@pytest.mark.parametrize("failure", ["none", "wrong_relay", "wrong_peer", "missing", "replaced"])
def test_owner_handoff_requires_two_actual_unchanged_peers_and_sends_no_frames(tmp_path, monkeypatch, failure):
    ids = services._identities(2001, 2002, 5000)
    monkeypatch.setattr(services.sys, "platform", "linux")
    monkeypatch.setattr(os, "getresuid", lambda: ((7000 if failure == "wrong_relay" else 5000),) * 3,
                        raising=False)
    paths = {role: tmp_path / role for role in services.ROLES}
    for path in paths.values():
        path.touch()
    monkeypatch.setattr(services, "checked_socket_path", lambda role, uid: paths[role])
    contacted = []
    class Peer:
        def __init__(self, *_):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def settimeout(self, seconds):
            assert seconds <= 2

        def connect(self, path):
            self.role = path.name
            contacted.append(self.role)
            if self.role == "observer" and failure == "missing":
                raise ConnectionRefusedError
            if self.role == "observer" and failure == "replaced":
                paths["control"].rename(tmp_path / "old-control")
                paths["control"].touch()

    def identity(peer, uid):
        assert uid == ids[peer.role]
        if peer.role == "observer" and failure == "wrong_peer":
            raise ValueError("Unexpected peer")
    monkeypatch.setattr(services.socket, "socket", Peer)
    monkeypatch.setattr(services.socket, "AF_UNIX", 1, raising=False)
    monkeypatch.setattr(services, "check_peer_uid", identity)
    if failure == "none":
        assert services.handoff(ids) == {"control_uid": 2001, "observer_uid": 2002}
    else:
        with pytest.raises((OSError, ValueError)):
            services.handoff(ids)
    assert contacted == ([] if failure == "wrong_relay" else ["control", "observer"])


def test_layout_checks_every_account_and_existing_directory_before_any_change(tmp_path, monkeypatch):
    ids = services._identities(2001, 2002, 5000)
    run, state = tmp_path / "run" / "pilot-pd", tmp_path / "var" / "lib" / "pilot-pd"
    monkeypatch.setattr(services, "RUN", run)
    monkeypatch.setattr(services, "STATE", state)
    monkeypatch.setattr(services.sys, "platform", "linux")
    monkeypatch.setattr(os, "getresuid", lambda: (0,) * 3, raising=False)
    users = {uid: SimpleNamespace(pw_gid=uid + 10) for uid in ids.values()}
    monkeypatch.setitem(sys.modules, "pwd", SimpleNamespace(getpwuid=users.__getitem__))
    disk = {path: (0, 0, 0o755) for parent in (run, state) for path in parent.parents}
    original = disk.copy()
    def attributes(path):
        if path not in disk:
            raise FileNotFoundError
        uid, gid, mode = disk[path]
        return SimpleNamespace(st_mode=stat.S_IFDIR | mode, st_uid=uid, st_gid=gid)
    @contextmanager
    def locked(path):
        assert path in disk
        yield 42
    def prepare(parent, name, *attrs):
        disk.setdefault(parent / name, attrs)
    monkeypatch.setattr(Path, "lstat", attributes)
    monkeypatch.setattr(services, "_lock", locked)
    monkeypatch.setattr(services, "_prepare_dir", prepare)
    monkeypatch.setattr(os, "fsync", lambda _: None)
    missing = services.prepare_layout(ids, check=True)
    assert not missing["layout_ready"] and len(missing["missing"]) == 6 and disk == original
    disk[state / "observer"] = (4000, 4010, 0o700)
    with pytest.raises(ValueError, match="identity or permissions"):
        services.prepare_layout(ids)
    assert run not in disk and disk.pop(state / "observer")[0] == 4000
    assert services.prepare_layout(ids)["layout_ready"]
    assert disk[run / "control"] == (2001, 5010, 0o2750)
    assert disk[state / "observer"] == (2002, 2012, 0o700)
    assert services.prepare_layout(ids, check=True)["missing"] == []
    monkeypatch.setattr(os, "getresuid", lambda: (5000,) * 3)
    assert services.prepare_layout(ids, check=True)["layout_ready"]
    with pytest.raises(ValueError, match="administrator"):
        services.prepare_layout(ids)
    users.pop(2002)
    with pytest.raises(ValueError, match="three site accounts"):
        services.prepare_layout(ids, check=True)


@pytest.mark.skipif(sys.platform != "linux", reason="Linux directory ownership and directory descriptors")
def test_linux_layout_finishes_interrupted_directory_without_adopting_foreign_contents(tmp_path):
    uid, gid = os.geteuid(), os.getegid()
    stage = tmp_path / ".pilot-pd-prepare-control"
    stage.mkdir(mode=0o700)
    services._prepare_dir(tmp_path, "control", uid, gid, 0o2750)
    final = tmp_path / "control"
    assert not stage.exists()
    original = final.stat()
    assert stat.S_IMODE(original.st_mode) == 0o2750
    services._prepare_dir(tmp_path, "control", uid, gid, 0o2750)
    assert os.path.samestat(original, final.stat())
    final.chmod(0o755)
    with pytest.raises(ValueError, match="permissions"):
        services._prepare_dir(tmp_path, "control", uid, gid, 0o2750)
    assert stat.S_IMODE(final.stat().st_mode) == 0o755
    final.rename(stage)
    stage.chmod(0o700)
    foreign = stage / "existing"
    foreign.write_text("preserve")
    with pytest.raises(ValueError, match="Unexpected"):
        services._prepare_dir(tmp_path, "control", uid, gid, 0o2750)
    assert not final.exists() and foreign.read_text() == "preserve"


@pytest.mark.skipif(sys.platform != "linux" or getattr(os, "geteuid", lambda: 1)() != 0,
                    reason="Requires separate Linux account UIDs for real local peer credentials")
def test_site_pair_restarts_from_published_journals_and_releases_its_sockets():
    import pwd

    control, observer, relay = (pwd.getpwnam(name) for name in ("daemon", "nobody", "www-data"))
    ids = services._identities(control.pw_uid, observer.pw_uid, relay.pw_uid)
    with tempfile.TemporaryDirectory(dir="/tmp") as folder:
        root = Path(folder)
        root.chmod(0o755)
        runtime = root / "site.pyz"
        export_site_runtime(runtime)
        runtime.chmod(0o644)
        run, state = root / "run", root / "lib"
        for path in (run, state):
            path.mkdir()
            path.chmod(0o755)
        boot = {}
        runner = "/usr/bin/python3"
        for role, user in zip(services.ROLES, (control, observer), strict=True):
            services._prepare_dir(run, role, user.pw_uid, relay.pw_gid, 0o2750)
            services._prepare_dir(state, role, user.pw_uid, user.pw_gid, 0o700)
            initialization = [runner, "-I", "-S", "-B", str(runtime), "init-service-store", "--role", role,
                              "--parent", str(state / role)]
            identity = {"user": user.pw_uid, "group": user.pw_gid, "extra_groups": [], "cwd": root}
            boot[role] = json.loads(subprocess.check_output(initialization, **identity, timeout=15))
            assert json.loads(subprocess.check_output(initialization, **identity, timeout=15)) == boot[role]
        isolated = """
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from pilot_infra import pd_site_protocol
run = Path(sys.argv[2])
pd_site_protocol.site_socket_path = lambda name: str(run / name / "agent.sock")
"""
        serve = isolated + """
from pilot_infra import pd_site_server
role, state, client = sys.argv[3:]
pd_site_server.main(["--role", role, "--state-dir", str(Path(state) / role / "state"),
                     "--client-uid", client, "--check-published-store"] + (["--await-baseline"] if role == "observer" else []))
"""
        probe = isolated + """
import json
import time
from pilot_infra import pd_site_services
ids = json.loads(sys.argv[3])
until = time.monotonic() + 10
while True:
    try:
        print(json.dumps(pd_site_services.handoff(ids)))
        break
    except (FileNotFoundError, PermissionError, ConnectionRefusedError):
        if time.monotonic() >= until:
            raise
        time.sleep(.05)
"""
        denied = """
import socket
import sys
with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
    try:
        peer.connect(sys.argv[1])
    except PermissionError:
        sys.exit(0)
    sys.exit(1)
"""
        for _ in range(2):
            jobs = []
            try:
                for role, user in zip(services.ROLES, (control, observer), strict=True):
                    jobs.append(subprocess.Popen([runner, "-I", "-S", "-B", "-c", serve, str(runtime),
                                                  str(run), role, str(state), str(relay.pw_uid)], user=user.pw_uid, group=user.pw_gid,
                                                 extra_groups=[], cwd=root, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE))
                verified = subprocess.check_output([runner, "-I", "-S", "-B", "-c", probe, str(runtime), str(run),
                                                    json.dumps(ids)], user=relay.pw_uid, group=relay.pw_gid,
                                                   extra_groups=[], cwd=root, timeout=15)
                assert json.loads(verified) == {"control_uid": control.pw_uid, "observer_uid": observer.pw_uid}
                subprocess.run([runner, "-I", "-S", "-B", "-c", denied, str(run / "observer" / "agent.sock")],
                               user=control.pw_uid, group=control.pw_gid, extra_groups=[], cwd=root, check=True, timeout=5)
                for role in services.ROLES:
                    info = (run / role / "agent.sock").lstat()
                    assert (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) == (ids[role], relay.pw_gid, 0o660)
            finally:
                for job in jobs:
                    job.terminate()
                for job in jobs:
                    try:
                        _, stderr = job.communicate(timeout=8)
                        assert job.returncode == 0, stderr
                    finally:
                        if job.poll() is None:
                            job.kill()
                            job.wait(timeout=5)
            for role in services.ROLES:
                assert not os.path.lexists(run / role / "agent.sock")
                assert (state / role / "state" / (role + "-store-id")).read_text() == boot[role]["store_id"]
