import argparse
import hashlib
import json
import os
import re
import shutil
import socket
import sqlite3
import stat
import sys
from contextlib import contextmanager
from pathlib import Path

from .pd_site_protocol import check_peer_uid, checked_socket_path

ROLES = ("control", "observer")
STATE = Path("/var/lib/pilot-pd")
RUN = Path("/run/pilot-pd")


def _identities(control, observer, relay):
    ids = (control, observer, relay)
    if (any(type(uid) is not int or not 0 <= uid < 2**32 - 1 for uid in ids)
            or not control or not observer or len(set(ids)) != 3):
        raise ValueError("Use two distinct non-root service UIDs and a separate SSH relay UID")
    return {"control": control, "observer": observer, "relay": relay}


def _files(ids, sha, runtime):
    base = "/usr/local/lib/pilot-pd/" + sha
    command = "/usr/bin/python3 -I -S -B " + base + ".pyz"
    check = "ExecStartPre=/usr/bin/sha256sum --check --status " + base + ".sha256\n"
    identity_args = " ".join(f"--{role}-uid {uid}" for role, uid in ids.items())
    files = {base[1:] + ".pyz": runtime, base[1:] + ".sha256": f"{sha}  {base}.pyz\n".encode()}
    unit_dir = "etc/systemd/system/pilot-pd-"
    files[unit_dir + "layout.service"] = (
        "[Unit]\nDescription=Prepare Pilot PD service directories\n\n[Service]\nType=oneshot\nRemainAfterExit=yes\n"
        + check + f"ExecStart={command} service-layout {identity_args}\n").encode()
    dependency = "Requires=pilot-pd-layout.service\nAfter=pilot-pd-layout.service\n"
    for role in ROLES:
        parent = f"/var/lib/pilot-pd/{role}"
        service = f"User={ids[role]}\nUMask=0077\n" + check
        files[unit_dir + role + "-initialize.service"] = (
            f"[Unit]\nDescription=Initialize the Pilot PD {role} journal\n" + dependency
            + "\n[Service]\nType=oneshot\n" + service
            + f"ExecStart={command} init-service-store --role {role} --parent {parent}\n").encode()
        start = f"{command} --role {role} --state-dir {parent}/state --client-uid {ids['relay']} --check-published-store"
        if role == "observer":
            start += " --await-baseline"
        files[unit_dir + role + ".service"] = (
            f"[Unit]\nDescription=Pilot PD {role} service\n" + dependency
            + "\n[Service]\nType=exec\n" + service + f"ExecStart={start}\nRestart=on-failure\nRestartSec=5s\n"
            + "\n[Install]\nWantedBy=multi-user.target\n").encode()
    return files


def export_config(runtime, sha, ids, output):
    from .pd_site_bundle import _read_file
    from .pd_site_candidates import _checked_directory, _local_path, _publish_archive

    target = _local_path(output)
    _checked_directory(target.parent)
    if target.suffix.lower() != ".zip" or not re.fullmatch(r"[a-f0-9]{64}", sha):
        raise ValueError("Supply the exported runtime SHA-256 and a new .zip output path")
    if os.path.lexists(target):
        raise FileExistsError("PD service configuration output already exists")
    data = _read_file(Path(runtime), 8 * 1024 * 1024)
    if hashlib.sha256(data).hexdigest() != sha:
        raise ValueError("Runtime bytes differ from the reviewed export")
    files = _files(ids, sha, data)
    checksum = _publish_archive(target, files, compressed=True)
    return {"archive_sha256": checksum, "runtime_sha256": sha, "files": sorted(files),
            "expected_uids": ids, "state_dirs": {r: f"/var/lib/pilot-pd/{r}/state" for r in ROLES}}


@contextmanager
def _lock(directory):
    import fcntl

    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield fd
    finally:
        os.close(fd)


def _directory(path, uid, gid, mode):
    info = path.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != uid or gid is not None and info.st_gid != gid
            or stat.S_IMODE(info.st_mode) != mode):
        raise ValueError(f"Existing directory identity or permissions differ: {path}")


def _publish_directory(stage, final):
    if os.name == "nt":
        os.rename(stage, final)
        return
    import ctypes

    rename = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if rename is None:
        raise ValueError("Directory publication requires Linux renameat2 with no-replace support")
    at_fdcwd, rename_noreplace = -100, 1
    if rename(at_fdcwd, os.fsencode(stage), at_fdcwd, os.fsencode(final), rename_noreplace):
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), final)


def _prepare_dir(parent, name, uid, gid, mode):
    final = parent / name
    if os.path.lexists(final):
        _directory(final, uid, gid, mode)
        return
    stage = parent / (".pilot-pd-prepare-" + name)
    if not os.path.lexists(stage):
        stage.mkdir(mode=0o700)
    fd = os.open(stage, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid not in {0, uid} or stat.S_IMODE(info.st_mode) not in {0o700, mode} or os.listdir(fd):
            raise ValueError(f"Unexpected contents or owner of pending directory: {stage}")
        os.fchown(fd, uid, gid)
        os.fchmod(fd, mode)
        os.fsync(fd)
        _publish_directory(stage, final)
        _directory(final, uid, gid, mode)
    finally:
        os.close(fd)


def prepare_layout(ids, *, check=False):
    import pwd

    if sys.platform != "linux" or not check and os.getresuid() != (0, 0, 0):
        raise ValueError("Linux site administrator required to prepare fixed service directories")
    try:
        gids = {key: pwd.getpwuid(uid).pw_gid for key, uid in ids.items()}
    except KeyError:
        raise ValueError("Allocate the three site accounts before preparing directories") from None
    directories = {}
    for path in (RUN, STATE):
        for ancestor in reversed(path.parents):
            info = ancestor.lstat()
            if not stat.S_ISDIR(info.st_mode) or info.st_uid or info.st_mode & 0o022:
                raise ValueError(f"Expected an administrator-owned directory: {ancestor}")
        directories[path] = (0, 0, 0o755)
        for role in ROLES:
            gid, mode = (gids["relay"], 0o2750) if path == RUN else (gids[role], 0o700)
            directories[path / role] = (ids[role], gid, mode)
    missing = []
    for path, attrs in directories.items():
        try:
            _directory(path, *attrs)
        except FileNotFoundError:
            missing.append(str(path))
    if not check:
        for path, attrs in directories.items():
            with _lock(path.parent) as parent_fd:
                _prepare_dir(path.parent, path.name, *attrs)
                os.fsync(parent_fd)
        missing = []
    return {"layout_ready": not missing, "missing": missing, "expected_uids": ids}


def _store(role, directory, initialize):
    if role == "control":
        from .pd_site_control import PDSiteControl
        from .pd_site_docker import PDSiteDocker

        return PDSiteControl(directory, PDSiteDocker(directory), initialize=initialize)
    from .pd_site_observer_store import PDObserverStore

    return PDObserverStore(directory, initialize=initialize)


def verify_publication(directory, store_id):
    uid = os.geteuid()
    parent = directory.parent
    marker = parent / (".published-" + store_id)
    _directory(parent, uid, None, 0o700)
    if directory.name != "state" or set(parent.iterdir()) != {directory, marker}:
        raise ValueError("Published service journal identity changed")
    _directory(marker, uid, None, 0o700)


def initialize_store(role, parent):
    uid = os.geteuid()
    parent = Path(parent)
    if uid == 0 or os.getresuid() != (uid, uid, uid) or parent.resolve(strict=True) != parent:
        raise ValueError("Initialize from the original private directory as the non-root service account")
    _directory(parent, uid, None, 0o700)
    final, stage = parent / "state", parent / ".initializing-state"
    with _lock(parent) as fd:
        entries = set(parent.iterdir())
        published = {path for path in entries if re.fullmatch(r"\.published-[a-f0-9]{32}", path.name)}
        if (entries - {final, stage} - published or {final, stage} <= entries or len(published) > 1
                or published and final not in entries):
            raise ValueError("Existing service data requires administrator review before initialization")
        if not os.path.lexists(final):
            if os.path.lexists(stage):
                _directory(stage, uid, None, 0o700)
                expected = {role + "-store-id", *(role + ".sqlite3" + suffix for suffix in ("", "-journal", "-wal", "-shm"))}
                if any(path.name not in expected or not stat.S_ISREG(path.lstat().st_mode) for path in stage.iterdir()):
                    raise ValueError("Unexpected files in the unpublished service journal")
                shutil.rmtree(stage)
            stage.mkdir(mode=0o700)
            _store(role, stage, True)
            _store(role, stage, False)
            with _lock(stage) as stage_fd:
                os.fsync(stage_fd)
            _publish_directory(stage, final)
            os.fsync(fd)
        _directory(final, uid, None, 0o700)
        original = _store(role, final, False)
        marker = parent / (".published-" + original.store_id)
        if published and published != {marker}:
            raise ValueError("Published service journal identity changed")
        if not published:
            marker.mkdir(mode=0o700)
            os.fsync(fd)
        verify_publication(final, original.store_id)
    return {"role": role, "state_dir": str(final), "store_id": original.store_id}


def handoff(ids):
    if sys.platform != "linux" or os.getresuid() != (ids["relay"],) * 3:
        raise ValueError("Run service-handoff as the registered SSH relay account on the Linux site")
    original = {}
    for role in ROLES:
        path = checked_socket_path(role, ids[role])
        original[role] = os.lstat(path)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
            peer.settimeout(2)
            peer.connect(path)
            check_peer_uid(peer, ids[role])
    for role in ROLES:
        if not os.path.samestat(original[role], os.lstat(checked_socket_path(role, ids[role]))):
            raise ValueError("The site socket changed during handoff")
    return {"control_uid": ids["control"], "observer_uid": ids["observer"]}


def main(argv):
    parser = argparse.ArgumentParser(description="Prepare and verify the site's two systemd services")
    commands = parser.add_subparsers(dest="command", required=True)
    config = commands.add_parser("service-config", help="Export a site-specific systemd installation archive")
    config.add_argument("--sha256", required=True, help="SHA-256 from the reviewed site runtime export")
    config.add_argument("--output", type=Path, required=True)
    layout = commands.add_parser("service-layout", help="Prepare the fixed runtime and private state directories as root")
    layout.add_argument("--check", action="store_true", help="Report missing directories without changing them")
    verify = commands.add_parser("service-handoff", help="Verify both live peer UIDs from the relay account")
    for command in (config, layout, verify):
        for role in (*ROLES, "relay"):
            command.add_argument("--" + role + "-uid", type=int, required=True)
    init = commands.add_parser("init-service-store", help="Initialize or verify the original role journal")
    init.add_argument("--role", choices=ROLES, required=True)
    init.add_argument("--parent", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command != "service-config" and sys.platform != "linux":
            raise ValueError("Run this command on the Linux site")
        if args.command == "init-service-store":
            result = initialize_store(args.role, args.parent)
        else:
            ids = _identities(args.control_uid, args.observer_uid, args.relay_uid)
            if args.command == "service-config":
                result = export_config(sys.argv[0], args.sha256, ids, args.output)
            elif args.command == "service-layout":
                result = prepare_layout(ids, check=args.check)
            else:
                result = handoff(ids)
        print(json.dumps(result))
        if args.command == "service-layout" and args.check and not result["layout_ready"]:
            parser.exit(1)
    except (OSError, ValueError, RuntimeError, sqlite3.DatabaseError) as error:
        parser.error(str(error))
