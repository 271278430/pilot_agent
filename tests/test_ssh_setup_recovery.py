"""Retry only a transient failure before yielding the registered SSH connection."""

import errno
from types import SimpleNamespace

import paramiko
import pytest

from pilot_infra import resource_transport as ssh


def fixture(tmp_path, monkeypatch, *, jumps=0, fail=None):
    events = []
    active = set()
    attempts = []
    endpoints = [
        {
            "host": str(n),
            "port": 22,
            "username": "owner",
            "auth": "password",
            "credential_ref": "local",
            "fingerprint": "pinned",
        }
        for n in range(jumps + 1)
    ]

    def event(action, attempt, hop, value=None):
        events.append((action, attempt, hop, value))
        if fail is not None:
            fail(action, attempt, hop, value)

    class Channel:
        def __init__(self, attempt, hop):
            self.attempt, self.hop = attempt, hop
            active.add(("channel", attempt, hop))

        def close(self):
            active.remove(("channel", self.attempt, self.hop))

    def dial(address, timeout):
        assert not active, "previous attempt still owns sockets or SSH transports"
        attempt = len(attempts)
        attempts.append(attempt)
        event("dial", attempt, 0, timeout)
        return Channel(attempt, 0)

    class Transport:
        def __init__(self, channel):
            self.attempt, self.hop = channel.attempt, channel.hop
            self.initial_kex_done = False
            self.completion_event = SimpleNamespace(is_set=lambda: False)
            active.add(("ssh", self.attempt, self.hop))

        def close(self):
            active.remove(("ssh", self.attempt, self.hop))

        def open_channel(self, kind, dest, origin, timeout):
            assert kind == "direct-tcpip"
            event("channel", self.attempt, self.hop + 1, timeout)
            return Channel(self.attempt, self.hop + 1)

        def start_client(self, timeout):
            event("kex", self.attempt, self.hop, timeout)
            self.initial_kex_done = True

        def get_remote_server_key(self):
            event("fingerprint", self.attempt, self.hop)
            return "key"

        def auth_password(self, username, password):
            event("auth", self.attempt, self.hop, self.auth_timeout)

        def is_authenticated(self):
            return True

        def get_exception(self):
            return None

        def is_active(self):
            return True

    monkeypatch.setattr(ssh.socket, "create_connection", dial)
    monkeypatch.setattr(ssh.paramiko, "Transport", Transport)
    monkeypatch.setattr(ssh, "fingerprint", lambda _: "pinned")
    client = ssh.ResourceTransport(tmp_path)
    monkeypatch.setattr(client.vault, "get", lambda *_: "fixture password")
    return (
        client,
        {"connection": {"transport": "ssh", "jumps": endpoints[:-1], "target": endpoints[-1]}},
        events,
        active,
        attempts,
        Transport,
    )


def test_second_hop_stall_reopens_every_hop_without_leaking_the_first_chain(tmp_path, monkeypatch):
    def fail(action, attempt, hop, value):
        if action == "kex" and attempt == 0 and hop == 1:
            raise TimeoutError

    client, server, events, active, attempts, _ = fixture(tmp_path, monkeypatch, jumps=1, fail=fail)
    with client.connect(server) as transport:
        assert transport.hop == 1 and transport.attempt == 1
        assert all(a == 1 for _, a, _ in active)
    assert attempts == [0, 1] and not active
    assert [(a, h) for k, a, h, _ in events if k == "auth"] == [(0, 0), (1, 0), (1, 1)]


def test_silent_paramiko_kex_timeout_before_host_key_retries_once(tmp_path, monkeypatch):
    client, server, events, active, attempts, transport = fixture(tmp_path, monkeypatch)
    original = transport.start_client

    def kex(self, timeout):
        if self.attempt:
            original(self, timeout)
        # Paramiko can return without signalling completion when its deadline elapsed.

    monkeypatch.setattr(transport, "start_client", kex)
    with client.connect(server):
        pass
    assert attempts == [0, 1] and not active
    assert [a for k, a, _, _ in events if k == "fingerprint"] == [1]


@pytest.mark.parametrize(
    "phase,error",
    [
        ("auth", paramiko.AuthenticationException("bad password")),
        ("auth", TimeoutError("credentials already submitted")),
        ("kex", paramiko.ssh_exception.IncompatiblePeer("algorithm policy")),
        ("channel", paramiko.ChannelException(1, "administratively prohibited")),
        ("kex", paramiko.SSHException("unknown protocol failure")),
        ("dial", OSError(errno.EINVAL, "invalid socket")),
        ("kex", RuntimeError("unrecognized private error")),
    ],
)
def test_auth_policy_and_unknown_errors_never_retry(tmp_path, monkeypatch, phase, error):
    def fail(action, attempt, hop, value):
        if action == phase:
            raise error

    client, server, _, active, attempts, _ = fixture(tmp_path, monkeypatch, jumps=1, fail=fail)
    with pytest.raises(ssh.ConnectionFailure) as caught, client.connect(server):
        pytest.fail("a failed setup cannot yield")
    assert not caught.value.retryable and attempts == [0] and not active
    assert caught.value.result["connection_attempts"] == 1 and "private" not in str(caught.value)


def test_host_identity_mismatch_is_terminal_and_precedes_authentication(tmp_path, monkeypatch):
    client, server, events, active, attempts, _ = fixture(tmp_path, monkeypatch)
    server["connection"]["target"]["fingerprint"] = "different"
    with pytest.raises(ssh.ConnectionFailure) as caught, client.connect(server):
        pytest.fail("untrusted host")
    assert caught.value.result["stage"] == "host_identity" and not active and attempts == [0]
    assert not [r for r in events if r[0] == "auth"]


def test_command_exception_after_yield_is_never_replayed(tmp_path, monkeypatch):
    client, server, _, active, attempts, _ = fixture(tmp_path, monkeypatch)
    with pytest.raises(TimeoutError, match="executed on node"), client.connect(server):
        raise TimeoutError("executed on node")
    assert attempts == [0] and not active


def test_setup_timeout_is_shared_across_retries(tmp_path, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(ssh.time, "monotonic", lambda: clock[0])

    def fail(action, attempt, hop, limit):
        if action == "dial":
            clock[0] += 4 if not attempt else 1
        if action == "kex" and not attempt:
            clock[0] += limit
            raise TimeoutError

    client, server, events, active, attempts, _ = fixture(tmp_path, monkeypatch, fail=fail)
    with client.connect(server):
        pass
    assert [r[3] for r in events if r[0] == "kex"] == [10, 5] and not active and attempts == [0, 1]


def test_exhausted_original_network_deadline_does_not_start_a_second_connection(
    tmp_path, monkeypatch
):
    clock = [0.0]
    monkeypatch.setattr(ssh.time, "monotonic", lambda: clock[0])

    def fail(action, attempt, hop, limit):
        if action in {"dial", "kex"}:
            clock[0] += limit
        if action == "kex":
            raise TimeoutError

    client, server, _, active, attempts, _ = fixture(tmp_path, monkeypatch, fail=fail)
    with pytest.raises(ssh.ConnectionFailure), client.connect(server):
        pytest.fail("expired budget must not yield")
    assert clock[0] == 20 and attempts == [0] and not active


def test_transient_tcp_reset_before_first_hop_can_reconnect(tmp_path, monkeypatch):
    def fail(action, attempt, hop, value):
        if action == "dial" and attempt == 0:
            raise ConnectionResetError

    client, server, _, active, attempts, _ = fixture(tmp_path, monkeypatch, fail=fail)
    with client.connect(server):
        pass
    assert attempts == [0, 1] and not active


def test_transient_failure_after_second_attempt_is_returned_without_credentials(
    tmp_path, monkeypatch
):
    def fail(action, attempt, hop, value):
        if action == "kex":
            try:
                raise EOFError("private route")
            except EOFError as error:
                raise paramiko.SSHException("Error reading SSH protocol banner") from error

    client, server, events, active, attempts, _ = fixture(tmp_path, monkeypatch, fail=fail)
    with pytest.raises(ssh.ConnectionFailure) as caught, client.connect(server):
        pytest.fail("setup failed")
    assert attempts == [0, 1] and not active and "private route" not in str(caught.value)
    assert caught.value.result["connection_attempts"] == 2
    assert not [r for r in events if r[0] == "auth"]
