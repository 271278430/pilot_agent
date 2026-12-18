"""Structured SSH chains: exact host keys, private credentials, fixed probe code."""

import errno
import io
import json
import shlex
import socket
import time
from contextlib import ExitStack, contextmanager

import paramiko

from .resource_pid import pid_ancestor_paths
from .resource_probe import probe_machine, probe_program
from .resource_registry import ResourceVault, fingerprint


class ConnectionFailure(Exception):
    def __init__(self, result, *, retryable=False):
        self.result = result
        self.retryable = retryable
        super().__init__(result["message"])


class _SetupBudget:
    """Share the original per-hop socket/KEX and authentication budgets across attempts."""

    def __init__(self, hops):
        self.network = 20.0 * hops  # 10 seconds for the connection and 10 for SSH negotiation.
        self.auth = 30.0 * hops  # Paramiko's default authentication wait.
        self.deadline = time.monotonic() + self.network + self.auth

    @contextmanager
    def wait(self, phase, limit):
        start = time.monotonic()
        timeout = min(limit, getattr(self, phase), self.deadline - start)
        if timeout <= 0:
            raise TimeoutError("SSH setup budget expired")
        try:
            yield timeout
        finally:
            setattr(self, phase, getattr(self, phase) - (time.monotonic() - start))


def _transient_setup_error(error):
    if isinstance(
        error,
        (TimeoutError, ConnectionResetError, ConnectionAbortedError, BrokenPipeError, EOFError),
    ):
        return True
    if isinstance(error, socket.gaierror):
        return error.errno == socket.EAI_AGAIN
    if isinstance(error, OSError):
        return error.errno in {errno.ECONNRESET, errno.ECONNABORTED, errno.ETIMEDOUT, errno.EPIPE}
    # Paramiko wraps socket failures while reading the banner. Protocol, algorithm
    # and channel-policy failures are also SSHExceptions and must remain terminal.
    if type(error) is paramiko.SSHException:
        if str(error) == "Timeout opening channel.":
            return True
        cause = error.__cause__ or error.__context__
        return (
            str(error).startswith("Error reading SSH protocol banner")
            and isinstance(cause, (OSError, EOFError))
            and _transient_setup_error(cause)
        )
    return False


class ResourceTransport:
    def __init__(self, root):
        self.vault = ResourceVault(root)

    @contextmanager
    def connect(self, server):
        connection = server["connection"]
        if connection["transport"] == "manual":
            raise ConnectionFailure(
                {
                    "ready": False,
                    "stage": "manual_prerequisite",
                    "message": "需要人工接入及获准执行通道；未执行网页登录或系统安装。",
                }
            )
        endpoints = [*connection["jumps"], connection["target"]]
        budget = _SetupBudget(len(endpoints))
        for attempt in range(2):
            stack = ExitStack()
            try:
                transport = self._open_chain(endpoints, stack, budget)
                break
            except BaseException as error:
                stack.close()
                if isinstance(error, ConnectionFailure):
                    error.result["connection_attempts"] = attempt + 1
                if not (
                    isinstance(error, ConnectionFailure)
                    and error.retryable
                    and attempt == 0
                    and budget.network > 0
                    and time.monotonic() < budget.deadline
                ):
                    raise
        # Exceptions from the caller (including submitted commands) never enter the retry loop.
        with stack:
            yield transport

    def _open_chain(self, endpoints, stack, budget):
        parent = None
        for index, endpoint in enumerate(endpoints):
            phase = "transport"
            try:
                address = (endpoint["host"], endpoint["port"])
                with budget.wait("network", 10) as timeout:
                    channel = (
                        parent.open_channel(
                            "direct-tcpip", address, ("127.0.0.1", 0), timeout=timeout
                        )
                        if parent
                        else socket.create_connection(address, timeout=timeout)
                    )
                stack.callback(channel.close)
                transport = paramiko.Transport(channel)
                stack.callback(transport.close)
                with budget.wait("network", 10) as timeout:
                    transport.banner_timeout = timeout
                    transport.handshake_timeout = timeout
                    transport.start_client(timeout=timeout)
                    # start_client can return on timeout while its KEX worker is still running.
                    if getattr(transport, "initial_kex_done", True) is False:
                        cause = transport.get_exception()
                        if cause is not None:
                            raise cause
                        if transport.is_active() and not transport.completion_event.is_set():
                            raise TimeoutError("SSH key exchange did not finish")
                    current = fingerprint(transport.get_remote_server_key())
                if current != endpoint.get("fingerprint"):
                    raise ConnectionFailure(
                        {
                            "ready": False,
                            "stage": "host_identity",
                            "hop": index,
                            "fingerprint": current,
                            "mismatch": bool(endpoint.get("fingerprint")),
                            "message": "主机指纹未核对或已变化；未提交该跳凭据。请向管理员核对后由所有者确认。",
                        }
                    )
                phase = "authentication"
                with budget.wait("auth", 30) as timeout:
                    self._authenticate(transport, endpoint, stack, time.monotonic() + timeout)
                if time.monotonic() > budget.deadline:
                    raise TimeoutError("SSH setup budget expired")
                parent = transport
            except ConnectionFailure:
                raise
            except Exception as error:
                # Never include credential strings, routes or negotiation text in public failures.
                raise ConnectionFailure(
                    {
                        "ready": False,
                        "stage": phase,
                        "hop": index,
                        "message": "该访问阶段未成功：" + type(error).__name__,
                    },
                    retryable=phase == "transport" and _transient_setup_error(error),
                ) from None
        return parent

    def _authenticate(self, transport, endpoint, stack, deadline):
        def set_timeout():
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("SSH authentication budget expired")
            transport.auth_timeout = left

        set_timeout()
        if endpoint["auth"] == "password":
            password = self.vault.get(endpoint["credential_ref"], "password")
            set_timeout()
            transport.auth_password(endpoint["username"], password)
        elif endpoint["auth"] == "private_key":
            material = self.vault.get(endpoint["credential_ref"], "private_key")
            for kind in (paramiko.Ed25519Key, paramiko.RSAKey, paramiko.ECDSAKey):
                try:
                    key = kind.from_private_key(io.StringIO(material))
                    break
                except (paramiko.SSHException, ValueError):
                    continue
            else:
                raise ValueError(
                    "Private key format unavailable; encrypted keys need an admitted SSH agent"
                )
            set_timeout()
            transport.auth_publickey(endpoint["username"], key)
        elif endpoint["auth"] == "agent":
            agent = paramiko.Agent()
            stack.callback(agent.close)
            for key in agent.get_keys():
                set_timeout()
                try:
                    transport.auth_publickey(endpoint["username"], key)
                    break
                except paramiko.AuthenticationException:
                    continue
        else:
            raise ValueError("Unknown registered SSH authentication method")
        if not transport.is_authenticated():
            raise paramiko.AuthenticationException("No admitted authentication succeeded")

    def observe(self, server, *, pid_target=None):
        if server["connection"]["transport"] == "local":
            return probe_machine() if pid_target is None else probe_machine(pid_target=pid_target)
        with self.connect(server) as transport:
            channel = transport.open_session(timeout=10)
            try:
                if pid_target is None:
                    channel.exec_command("python3 -c " + shlex.quote(probe_program()))
                else:
                    try:
                        if isinstance(pid_target, dict) and set(pid_target) == {"docker_parent"}:
                            from .fleet_worker import docker_parent_path

                            docker_parent_path(pid_target["docker_parent"])
                        else:
                            pid_ancestor_paths(pid_target)
                    except ValueError:
                        pid_target = {}
                    channel.exec_command("python3 -c " + shlex.quote(probe_program(targeted=True)))
                    try:
                        channel.settimeout(10)
                        channel.sendall(json.dumps(pid_target).encode("ascii"))
                        channel.shutdown_write()
                    except (OSError, EOFError, paramiko.SSHException):
                        raise ConnectionFailure({"ready": False, "stage": "probe", "message": "无法提交只读 PID 观测范围"}) from None
                output = bytearray()
                deadline = time.monotonic() + 100
                while time.monotonic() < deadline:
                    if channel.recv_ready():
                        output.extend(channel.recv(65536))
                        if len(output) > 2000000:
                            raise ConnectionFailure(
                                {"ready": False, "stage": "probe", "message": "观测超过输出预算"}
                            )
                    if channel.recv_stderr_ready():
                        channel.recv_stderr(65536)
                    # An exit status can arrive before the final stdout/EOF is
                    # visible to this thread. Drain the complete SSH stream.
                    if (
                        (channel.eof_received or channel.closed)
                        and channel.exit_status_ready()
                        and not channel.recv_ready()
                    ):
                        break
                    time.sleep(0.02)
                else:
                    raise ConnectionFailure(
                        {"ready": False, "stage": "probe", "message": "只读观测超时"}
                    )
                if channel.recv_exit_status() != 0:
                    raise ConnectionFailure(
                        {
                            "ready": False,
                            "stage": "probe",
                            "message": "目标需要可用Python3以执行固定只读观测",
                        }
                    )
                try:
                    result = json.loads(output)
                    if result["scope"] != "whole-machine" or result["schema_version"] != 1:
                        raise ValueError()
                except (ValueError, KeyError, TypeError):
                    raise ConnectionFailure(
                        {"ready": False, "stage": "probe", "message": "目标返回的观测格式无法验证"}
                    ) from None
                if pid_target is not None and not isinstance(result.get("pid_headroom"), dict):
                    result["pid_headroom"] = {"status": "unavailable", "reason": "missing_pid_observation"}
                return result
            finally:
                channel.close()

    def test(self, server):
        try:
            if server["connection"]["transport"] == "local":
                return {
                    "ready": True,
                    "stage": "local",
                    "origin": "pilot_host",
                    "observed_at": time.time(),
                    "capabilities": ["observe", "registered_local_jobs"],
                }
            with self.connect(server):
                pass
            return {
                "ready": True,
                "stage": "authenticated",
                "origin": "pilot_host",
                "observed_at": time.time(),
                "capabilities": ["fixed_readonly_probe"],
                "serving_executor": "not_registered",
            }
        except ConnectionFailure as error:
            return {**error.result, "origin": "pilot_host", "observed_at": time.time()}
