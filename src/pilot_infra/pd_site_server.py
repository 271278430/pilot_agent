"""Serve one administrator-provisioned PD role on its authenticated Linux Unix socket."""

import argparse
import errno
import json
import logging
import math
import os
import re
import signal
import socket
import stat
import struct
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from .pd_site_protocol import (
    ADMISSION_ISSUES,
    CONTROL,
    OBSERVER,
    PROTOCOL,
    SITE_TIMEOUTS,
    AdmissionIssue,
    check_peer_uid,
    checked_socket_directory,
    checked_socket_path,
)

LOG = logging.getLogger(__name__)
MAX_REQUEST = 128 * 1024
MAX_REPLY = 2 * 1024 * 1024


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate PD site request field")
    return result


def _number(_):
    raise ValueError("Nonfinite PD site request value")


def _timeout(client, deadline):
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError("PD site frame expired")
    client.settimeout(left)


def _receive(client, size, deadline):
    data = bytearray()
    while len(data) < size:
        _timeout(client, deadline)
        chunk = client.recv(min(65536, size - len(data)))
        if not chunk:
            raise EOFError("Incomplete PD site request")
        data.extend(chunk)
    return data


def handle_connection(client, role, client_uid, handler):
    """Process at most one complete, half-closed frame. A diagnostic connect sends none."""
    check_peer_uid(client, client_uid)
    read_deadline = time.monotonic() + 5
    length, = struct.unpack("!I", _receive(client, 4, read_deadline))
    if not 0 < length <= MAX_REQUEST:
        raise ValueError("Invalid PD site request length")
    data = _receive(client, length, read_deadline)
    _timeout(client, read_deadline)
    if client.recv(1):
        raise ValueError("Unexpected second frame")
    request = json.loads(data.decode("utf-8"), object_pairs_hook=_unique, parse_constant=_number)
    actions = {"control": CONTROL, "observer": OBSERVER}[role]
    if (type(request) is not dict or set(request) != {"protocol", "action", "nonce", "scope", "body", "expires_at"}
            or request["protocol"] != PROTOCOL or type(request["action"]) is not str or request["action"] not in actions
            or type(request["nonce"]) is not str or not re.fullmatch("[0-9a-f]{32}", request["nonce"])
            or type(request["scope"]) is not dict or type(request["body"]) is not dict
            or type(request["expires_at"]) not in (float, int) or not math.isfinite(request["expires_at"])):
        raise ValueError("Invalid PD site request")
    action = request["action"]
    if action == "close_observation" and request["body"]:
        raise ValueError("Closing observation accepts only the original scope")
    until = min(request["expires_at"], time.time() + SITE_TIMEOUTS[action])
    deadline = time.monotonic() + until - time.time()
    _timeout(client, deadline)
    request["expires_at"] = until
    reply = {k: request[k] for k in ("protocol", "action", "nonce", "scope")}
    try:
        result = handler.handle(request)
        if type(result) is not dict:
            raise ValueError("PD site action produced no receipt")
        reply["result"] = result
    except Exception as error:
        # An operation may have started. A caller must reconcile the original run.
        LOG.warning("PD %s %s did not return a receipt (%s)", role, action, type(error).__name__)
        if action == "admit" and isinstance(error, AdmissionIssue) and error.code in ADMISSION_ISSUES:
            reply["error"] = {"code": "admission_pending", "reason": error.code}
        else:
            reply["error"] = {"code": "operation_unconfirmed"}
    raw = json.dumps(reply, allow_nan=False, separators=(",", ":")).encode()
    if len(raw) > MAX_REPLY or time.time() >= until:
        raise ValueError("PD site receipt expired or exceeded its budget")
    _timeout(client, deadline)
    client.sendall(struct.pack("!I", len(raw)) + raw)


def _unlink_original(path, original):
    try:
        if os.path.samestat(original, path.lstat()):
            path.unlink()
    except FileNotFoundError:
        pass


@contextmanager
def site_listener(role):
    import fcntl

    uid = os.geteuid()
    if uid == 0 or os.getresuid() != (uid, uid, uid):
        raise ValueError("Run each PD service under its own non-root account")
    directory, _ = checked_socket_directory(role, uid)
    path = Path(directory) / "agent.sock"
    handle = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if os.path.lexists(path):
            checked_socket_path(role, uid)
            original = path.lstat()
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                probe.settimeout(1)
                if probe.connect_ex(str(path)) != errno.ECONNREFUSED:
                    raise ValueError("The PD site socket is in use")
            _unlink_original(path, original)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
            server.bind(os.fspath(path))
            original = path.lstat()
            try:
                path.chmod(0o660)
                checked_socket_path(role, uid)
                server.listen(8)
                server.settimeout(0.25)
                yield server
            finally:
                _unlink_original(path, original)
    finally:
        os.close(handle)


def serve(role, client_uid, handler, stopped):
    if (role not in {"control", "observer"} or type(client_uid) is not int or not 0 <= client_uid < 2**32 - 1
            or client_uid == os.geteuid()):
        raise ValueError("Select a distinct registered SSH relay identity")
    slots = threading.BoundedSemaphore(8)

    def serve_one(client):
        try:
            with client:
                handle_connection(client, role, client_uid, handler)
        except (OSError, EOFError, ValueError, RecursionError, OverflowError):
            pass  # Includes the Host's read-only connection check.
        finally:
            slots.release()

    def sweep():
        while not stopped.is_set():
            try:
                handler.sweep_expired()
            except Exception as error:
                LOG.warning("PD lease sweep did not complete (%s)", type(error).__name__)
            stopped.wait(2)

    with site_listener(role) as listener, ThreadPoolExecutor(max_workers=8) as pool:
        sweeper = threading.Thread(target=sweep, name="pd-lease-sweep") if role == "control" else None
        if sweeper is not None:
            sweeper.start()
        try:
            while not stopped.is_set():
                try:
                    client, _ = listener.accept()
                except TimeoutError:
                    continue
                if not slots.acquire(blocking=False):
                    client.close()
                    continue
                try:
                    pool.submit(serve_one, client)
                except BaseException:
                    slots.release()
                    client.close()
                    raise
        finally:
            stopped.set()
            if sweeper is not None:
                sweeper.join()


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] in (["service-config"], ["service-layout"], ["init-service-store"], ["service-handoff"]):
        from .pd_site_services import main as services_main

        return services_main(argv)
    if argv[:1] == ["install-candidates"]:
        from .pd_site_bundle import main as install_main

        return install_main(argv[1:])
    if argv[:1] == ["prepare-packages"]:
        from .pd_site_packages import main as prepare_main

        return prepare_main(argv[1:])
    if argv[:1] == ["qualify-sources"]:
        from .pd_site_dp_sources import main as source_main

        return source_main(argv[1:])
    if argv[:1] in (["attest-node"], ["fingerprint-model"], ["prepare-relay"], ["retire-relay"], ["check-candidates"], ["check-fixed-gateway"]):
        from .pd_site_docker import main as docker_main

        return docker_main(argv, owner=False)
    if argv[:1] == ["observer-store"]:
        from .pd_site_observer_store import main as store_main

        return store_main(argv[1:])
    if argv[:1] == ["check-rdma-holder"]:
        from .pd_site_rdma_holder import main as rdma_main

        return rdma_main(argv[1:])
    if argv[:1] == ["check-rdma-model"]:
        from .pd_site_model_elf import main as model_main

        return model_main(argv[1:])
    if argv[:1] in (["qualify-rdma-runtime"], ["restore-rdma-runtime"]):
        from .pd_site_rdma_runtime import main as qualify_main

        return qualify_main(argv[1:], recover=argv[0] == "restore-rdma-runtime")
    parser = argparse.ArgumentParser(description=__doc__, epilog=(
        "Site administration commands: service-config, service-layout, init-service-store, service-handoff, "
        "attest-node, fingerprint-model, install-candidates, check-candidates, qualify-sources, "
        "prepare-packages, prepare-relay, retire-relay, check-fixed-gateway, check-rdma-holder, check-rdma-model, qualify-rdma-runtime, restore-rdma-runtime, observer-store. "
        "Use COMMAND --help for the required local inputs."
    ))
    parser.add_argument("--role", required=True, choices=["control", "observer"])
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--client-uid", required=True, type=int, help="Local UID of the registered SSH relay")
    parser.add_argument("--initialize", action="store_true", help="Initialize a new private state store")
    parser.add_argument("--check-published-store", action="store_true", help="Require the journal identity from systemd site initialization")
    parser.add_argument("--await-baseline", action="store_true",
                        help="Let a local independent sampler pick up each new Host baseline request")
    args = parser.parse_args(argv)
    if args.check_published_store and args.initialize:
        parser.error("Initialize the systemd site journals separately before enabling services")
    if args.await_baseline and args.role != "observer":
        parser.error("--await-baseline applies to the observer")
    if not hasattr(os, "getresuid") or not hasattr(socket, "SO_PEERCRED"):
        parser.error("A Linux site with Unix peer credentials is required")
    uid = os.geteuid()
    if (uid == 0 or os.getresuid() != (uid, uid, uid) or args.client_uid == uid
            or not 0 <= args.client_uid < 2**32 - 1):
        parser.error("Separate the non-root site service from the registered relay account")
    root = args.state_dir.absolute()
    info = root.lstat()
    if (root.resolve(strict=True) != root or not stat.S_ISDIR(info.st_mode)
            or info.st_uid != uid or info.st_mode & 0o077):
        parser.error("Use an existing private directory owned by this service")
    os.umask(0o077)
    if args.role == "control":
        from .pd_site_control import PDSiteControl
        from .pd_site_docker import PDSiteDocker

        handler = PDSiteControl(root, PDSiteDocker(root), initialize=args.initialize)
    else:
        from .pd_site_observer import PDSiteObserver
        from .pd_site_observer_store import PDObserverStore

        if args.initialize:
            PDObserverStore(root, initialize=True)
        handler = PDSiteObserver(root, await_baseline=args.await_baseline)
    done = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: done.set())
    try:
        if args.check_published_store:
            from .pd_site_services import verify_publication

            verify_publication(root, handler.store_id if args.role == "control" else handler.store.store_id)
        serve(args.role, args.client_uid, handler, done)
    finally:
        if args.role == "observer":
            handler.close()


if __name__ == "__main__":
    main()
