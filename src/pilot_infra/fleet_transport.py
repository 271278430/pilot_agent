"""Fixed node protocol over the existing strict SSH access chain."""

import base64
import hashlib
import inspect
import json
import os
import shlex
import subprocess
import time
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from pathlib import Path
from threading import Timer

from .node_argv import validate_argv
from .node_docker import PRIVATE_ENV, REMOTE_WRAPPER, access, envelope
from .resource_transport import ResourceTransport


def cleanup_blocker(root, table=None):
    """Whole-root removal must not traverse another mount or an unsettled rehearsal workspace."""
    import json
    import re
    from pathlib import Path

    try:
        if root.resolve(strict=True) != root or not root.is_dir():
            return "unverified_storage"
        scope = root / "pd-rehearsals"
        if scope.is_symlink() or scope.exists() and (not scope.is_dir() or any(scope.iterdir())):
            return "rehearsal_workspace_present"
        jobs = root / "workspaces"
        if jobs.is_symlink() or jobs.exists() and (not jobs.is_dir() or any(jobs.glob("pilot-native-*"))):
            return "native_build_workspace_present"
        marker = root / "pilot-executor.json"
        if marker.exists() or marker.is_symlink():
            if marker.is_symlink() or not marker.is_file() or marker.stat().st_size > 32768:
                return "unverified_storage"
            lease = json.loads(marker.read_bytes())
            asset = Path(lease.get("asset_root", str(root / "assets")))
            state = asset / "native-build" / "runs"
            if not asset.is_absolute() or state.resolve() != state:
                return "unverified_storage"
            if state.exists() and (not state.is_dir() or any(state.iterdir())):
                return "native_build_registration_present"
        with (table or Path("/proc/self/mountinfo")).open("rb") as stream:
            raw = stream.read(4 * 1024**2 + 1)
        if not raw or len(raw) > 4 * 1024**2:
            return "unverified_storage"
        for line in raw.decode(errors="surrogateescape").splitlines():
            fields = line.split()
            if len(fields) < 10 or "-" not in fields[6:]:
                return "unverified_storage"
            mount = Path(re.sub(r"\\(040|011|012|134)", lambda m: chr(int(m[1], 8)), fields[4]))
            if mount.is_relative_to(root):
                return "mounted_filesystem_present"
    except (OSError, ValueError, TypeError, AttributeError):
        return "unverified_storage"
    return None


def worker_current(executor):
    """Compare the registered worker identity without modifying the node."""
    probe = executor.get("probe")
    if not isinstance(probe, dict):
        return False
    pinned = probe.get("worker_sha256")
    current = hashlib.sha256(Path(__file__).with_name("fleet_worker.py").read_bytes()).hexdigest()
    return isinstance(pinned, str) and pinned == current


class FleetTransport:
    def __init__(self, root, *, bounded_submit=False):
        self.root = Path(root)
        self.transport = ResourceTransport(root)
        self.bounded_submit = bounded_submit
        self._frame_connection = ContextVar("pilot_pd_frame_connection", default=None)

    def exchange(self, server, command, payload=None, timeout=60):
        if server["connection"]["transport"] == "local":
            validate_argv(command, "windows" if os.name == "nt" else "linux")
            from dotenv import dotenv_values

            secret_file = self.root / ".local/docker.env"
            mode, password = access(self.root, server)
            password = password or (
                dotenv_values(secret_file).get("PILOT_DOCKER_SUDO_PASSWORD")
                if secret_file.is_file()
                else None
            )
            env = {k: v for k, v in os.environ.items() if k not in PRIVATE_ENV}
            if password:
                env["PILOT_NODE_DOCKER_SUDO_PASSWORD"] = password
            elif mode == "sudo_nopasswd":
                env["PILOT_NODE_DOCKER_USE_SUDO"] = "1"
            result = subprocess.run(
                command,
                input=json.dumps(payload) if payload is not None else None,
                capture_output=True,
                text=True,
                timeout=timeout,
                env=env,
            )
            if result.returncode or len(result.stdout) > 4 * 1024**2:
                raise ValueError("Local node protocol failed")
            return json.loads(result.stdout)
        validate_argv(command, "linux")
        with self.transport.connect(server) as transport:
            return self._remote_exchange(transport, server, command, payload, timeout)

    @contextmanager
    def source_upload(self, task_id, key, chunks):
        """Borrow one authenticated chain for the remaining chunks of one task archive."""
        remaining = chunks
        route = None
        transport = None
        with ExitStack() as stack:
            def exchange(server, command, payload, timeout):
                nonlocal remaining, route, transport
                if (
                    remaining <= 0
                    or payload["action"] != "append_source"
                    or payload["scope"]["task_id"] != task_id
                    or payload["key"] != key
                ):
                    raise ValueError("Request outside the original source upload")
                # Registry endpoints hold vault references. Retain only a binding digest.
                binding = hashlib.sha256(json.dumps(
                    [server["id"], server["revision"], server["connection"], server.get("docker")],
                    sort_keys=True,
                ).encode()).digest()
                if route is not None and binding != route:
                    raise ValueError("Registered source upload route changed")
                route = binding
                remaining -= 1
                try:
                    if server["connection"]["transport"] == "local":
                        return self.exchange(server, command, payload, timeout)
                    if transport is None:
                        transport = stack.enter_context(self.transport.connect(server))
                    return self._remote_exchange(transport, server, command, payload, timeout, upload=True)
                except BaseException:
                    remaining = 0  # Unknown submission requires a new stage/prefix check.
                    raise

            try:
                yield exchange
            finally:
                remaining = 0
                transport = None

    @contextmanager
    def pd_frame_connections(self, task):
        pins = {node["server_id"]: node["role"] for node in task["plan"]["nodes"]}
        scope = {"task_id": task["id"], "run_id": task["run_id"], "review_digest": task["review"]["digest"],
                 "plan_digest": task["plan_digest"]}
        routes, sessions = {}, {}
        with ExitStack() as cleanup:
            def exchange(server, command, payload, timeout):
                request = payload["request"]
                node = server["id"]
                identity = request["scope"]
                if (node not in pins or identity.get("role") != pins[node] or identity.get("server_id") != node
                        or any(identity.get(k) != v for k, v in scope.items()) or payload["endpoint"] != "control"
                        or request["body"].get("request_id") != task["acceptance_probe_id"]):
                    raise ValueError("PD frames must belong to the original task, node and request")
                route = hashlib.sha256(json.dumps([server["connection"], payload["uid"]], sort_keys=True).encode()).digest()
                if routes.setdefault(node, route) != route:
                    raise ValueError("The registered PD frame route changed")
                if node not in sessions:
                    stack = cleanup.enter_context(ExitStack())
                    transport = stack.enter_context(self.transport.connect(server))
                    sessions[node] = stack, transport
                stack, transport = sessions[node]
                try:
                    return self._remote_exchange(transport, server, command, payload, timeout, file_observer=True)
                except Exception:
                    del sessions[node]
                    stack.close()
                    raise

            token = self._frame_connection.set(exchange)
            try:
                yield
            finally:
                self._frame_connection.reset(token)

    def observe_files(self, server, command, payload, timeout):
        """Run a fixed file observer as the registered SSH user, without resolving Docker credentials."""
        exchange = self._frame_connection.get()
        if exchange is not None and (payload.get("request") or {}).get("action") == "dp_gateway_exchange":
            return exchange(server, command, payload, timeout)
        with self.transport.connect(server) as transport:
            return self._remote_exchange(transport, server, command, payload, timeout, file_observer=True)

    def _remote_exchange(self, transport, server, command, payload, timeout, *, upload=False, file_observer=False):
        validate_argv(command, "linux")
        channel = transport.open_session(timeout=10)
        try:
            wrapper = shlex.join(["python3", "-B", "-c", REMOTE_WRAPPER])
            request = ({"command": command, "payload": payload, "timeout": timeout, "docker_mode": "direct"}
                       if file_observer else envelope(self.root, server, command, payload, timeout))
            data = json.dumps(request).encode()
            if upload or self.bounded_submit or file_observer:
                deadline = self._submit_request(channel, wrapper, data, timeout)
            else:
                channel.exec_command(wrapper)
                channel.sendall(data)
                channel.shutdown_write()
            if not upload:
                deadline = time.monotonic() + timeout
            output = bytearray()
            error = bytearray()
            while time.monotonic() < deadline:
                if channel.recv_ready():
                    output.extend(channel.recv(65536))
                if channel.recv_stderr_ready():
                    error.extend(channel.recv_stderr(16384))
                if len(output) > 4 * 1024**2 or len(error) > 65536:
                    raise ValueError("Node response exceeds budget")
                if (
                    (channel.eof_received or channel.closed)
                    and channel.exit_status_ready()
                    and not channel.recv_ready()
                    and not channel.recv_stderr_ready()
                ):
                    break
                time.sleep(0.02)
            else:
                raise TimeoutError("Node response timed out; reconcile original operation")
            status = channel.recv_exit_status()
            if status != 0:
                detail = bytes(error).decode("utf-8", errors="replace")[-1500:]
                if status == 126 and detail.strip() == "PILOT_NODE_EXEC_ARG_LIMIT":
                    # Only a local preflight proves that no request was sent. Remote
                    # diagnostics must still be reconciled with the original run.
                    raise ValueError("Node wrapper reported an argument/environment size error; reconcile the original operation")
                raise ValueError("Node protocol process failed; inspect original operation. " + detail)
            return json.loads(output)
        finally:
            channel.close()

    @staticmethod
    def _submit_request(channel, wrapper, data, timeout):
        # Paramiko's exec_command waits for channel acknowledgement without a timeout.
        deadline = time.monotonic() + timeout
        timer = Timer(timeout, channel.close)
        timer.daemon = True
        timer.start()
        try:
            channel.exec_command(wrapper)
            offset = 0
            while offset < len(data):
                left = deadline - time.monotonic()
                if left <= 0:
                    raise TimeoutError("Node submission timed out; reconcile original operation")
                channel.settimeout(left)
                sent = channel.send(data[offset:offset + 65536])
                if not sent:
                    raise ConnectionError("Node channel closed; reconcile original operation")
                offset += sent
            channel.shutdown_write()
            return deadline
        finally:
            timer.cancel()

    def bootstrap(self, server, executor):
        source = Path(__file__).with_name("fleet_worker.py").read_bytes()
        from .node_storage import source as storage_source

        code = """import base64,fcntl,hashlib,json,os,re,sys,uuid
from pathlib import Path
v=json.load(sys.stdin);p=Path(v['root'])
scope={};exec(v['storage_source'],scope)
check=scope['inspect_node'](v)
assert check['ready'],'Node storage/capabilities changed: '+ '; '.join(check['reasons'])
assert check['node_identity']==v['node_identity'],'Node hardware identity changed'
assert check.get('image_store_sha256')==(v.get('image_store') or {}).get('sha256'),'Image store identity changed'
assert {k:check['paths'][k]['device'] for k in ['root','asset_root']}==v['storage_devices'],'Node data mount changed'
assert p.is_absolute() and p.name.startswith('pilot-') and len(p.parts)>=3 and '..' not in p.parts
for x in [p,*p.parents]:assert not x.is_symlink()
assert hashlib.sha256(Path('/etc/machine-id').read_text().strip().encode()).hexdigest()==v['machine_identity']
marker=p/'pilot-executor.json'
if p.exists():
 assert marker.is_file() and not marker.is_symlink() and json.loads(marker.read_text())['owner_namespace']==v['owner_namespace']
else:p.mkdir(parents=True,mode=0o700)
submission=(p/'submission.lock').open('a');fcntl.flock(submission,fcntl.LOCK_EX)
previous=json.loads(marker.read_text()) if marker.exists() else {}
assert not previous or previous.get('image_store')==v.get('image_store'),'Original executor bound to another image store'
epoch=previous.get('executor_epoch')
assert epoch is None or (isinstance(epoch,str) and re.fullmatch('[a-f0-9]{32}',epoch))
if epoch is None:epoch=uuid.uuid4().hex
a=Path(v.get('asset_root',str(p/'assets')))
assert a.is_absolute() and '..' not in a.parts and len(a.parts)>=3 and a!=p and not p.is_relative_to(a)
for x in [a,*a.parents]:assert not x.is_symlink()
am=a/'.pilot-node-assets.json'
if a.exists():
 if am.exists():assert not am.is_symlink() and json.loads(am.read_text())['owner_namespace']==v['owner_namespace']
 else:
  hm=a/'.pilot-resources.json'
  local_owned=hm.is_file() and not hm.is_symlink() and json.loads(hm.read_text()).get('owner_namespace')==v.get('resource_owner_namespace')
  assert a==p/'assets' or local_owned or not any(a.iterdir()),'Use an empty private asset root'
else:a.mkdir(parents=True,mode=0o700)
if not am.exists():
 with am.open('x') as f:json.dump({'owner_namespace':v['owner_namespace']},f)
 os.chmod(am,0o600)
data=base64.b64decode(v['source']);assert hashlib.sha256(data).hexdigest()==v['source_sha256']
# Never replace an executor while it owns a live operation or service.
if (p/'worker.py').exists() and (hashlib.sha256((p/'worker.py').read_bytes()).hexdigest()!=v['source_sha256'] or 'executor_epoch' not in previous):
 for f in (p/'operations').glob('*.json') if (p/'operations').exists() else []:assert json.loads(f.read_text())['status'] not in {'submitted','running','unknown'}
 for f in (p/'services').glob('*.json') if (p/'services').exists() else []:assert json.loads(f.read_text()).get('stopped')
temp=p/'worker.py.new';temp.write_bytes(data);os.chmod(temp,0o600);temp.replace(p/'worker.py')
pending=marker.with_name(marker.name+'.'+uuid.uuid4().hex+'.tmp')
with pending.open('x') as f:
 os.chmod(pending,0o600)
 json.dump({**{k:v[k] for k in ['owner_namespace','machine_identity','source_sha256','storage_devices','node_identity']},**({'image_store':v['image_store']} if v.get('image_store') else {}),'asset_root':str(a),'executor_epoch':epoch},f)
 f.flush();os.fsync(f.fileno())
pending.replace(marker)
fd=os.open(p,os.O_RDONLY|os.O_DIRECTORY)
try:os.fsync(fd)
finally:os.close(fd)
print(json.dumps({'ok':True,'value':{'installed':True,'worker_sha256':v['source_sha256'],'executor_epoch':epoch}}))
"""
        result = self.exchange(
            server,
            ["python3", "-c", code],
            {
                **executor,
                "source": base64.b64encode(source).decode(),
                "source_sha256": hashlib.sha256(source).hexdigest(),
                "storage_source": storage_source(),
            },
        )
        if not result["ok"]:
            raise ValueError("Executor preparation failed")
        return self.call(server, executor, "probe", {})

    def inspect_storage(self, server, request):
        from .node_storage import program

        return self.exchange(server, ["python3", "-c", program()], request)["value"]

    def call(self, server, executor, action, payload):
        if action not in {
            "submit",
            "lookup",
            "reconcile",
            "recover_calibration",
            "status",
            "cancel",
            "identity",
            "service_exit",
            "layout_trace",
            "service_profile",
            "read_operator_module",
            "manifest",
            "logs",
            "probe",
            "resolve_image",
            "preview_packages",
            "export",
            "cleanup_executor",
            "fence_distributed",
            "fenced_empty",
            "fenced_settle",
        }:
            raise ValueError("Invalid node protocol action")
        pinned = executor.get("probe", {}).get("worker_sha256")
        code = """import hashlib,json,runpy,sys
from pathlib import Path
p=Path(sys.argv[1]);expected=sys.argv[4]
assert not p.is_symlink() and (not expected or hashlib.sha256(p.read_bytes()).hexdigest()==expected),'Executor code changed; reconfigure while idle'
marker=Path(sys.argv[3])/'pilot-executor.json'
assert not marker.is_symlink() and (json.loads(marker.read_text()).get('image_store') or {}).get('sha256','')==sys.argv[5],'Registered image store differs from executor'
"""
        if action == "cleanup_executor":
            code += inspect.getsource(cleanup_blocker) + """
import json
blocked=cleanup_blocker(Path(sys.argv[3]))
if blocked:
    print(json.dumps({"ok":True,"value":{"restored":False,"declined_before_worker":True,"reason":blocked}}))
    sys.exit(0)
"""
        code += """sys.argv=[str(p),sys.argv[2],sys.argv[3]]
runpy.run_path(str(p),run_name='__main__')
"""
        result = self.exchange(
            server,
            [
                "python3",
                "-c",
                code,
                executor["root"] + "/worker.py",
                action,
                executor["root"],
                pinned or "",
                (executor.get("image_store") or {}).get("sha256", ""),
            ],
            payload,
            timeout=20 + max(1, min(600, int(payload["deadline"] - time.time()))) if action == "preview_packages" else 60,
        )
        if not result["ok"]:
            raise ValueError(result.get("error", "Node request rejected"))
        return result["value"]
