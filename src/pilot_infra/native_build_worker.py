"""Linux node protocol for a single pinned CPU-only native build; stdlib only."""

import base64
import hashlib
import json
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
import time
from pathlib import Path

MIB = 1024**2
DEFAULT_LIMITS = {
    "cpu_cores": 2,
    "memory_gib": 8,
    "disk_gib": 6,
    "pids": 256,
    "duration_seconds": 1800,
}
FILE_PATTERN = r"(?:engine\.cpython-310-[A-Za-z0-9_-]{3,48}\.so|libasio\.so)"


def sha(value):
    return hashlib.sha256(value).hexdigest()


def canonical(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def checksum(path):
    with path.open("rb") as stream:
        h = hashlib.sha256()
        for block in iter(lambda: stream.read(MIB), b""):
            h.update(block)
        return h.hexdigest()


def write_record(path, data):
    temp = path.with_suffix(".tmp")
    with temp.open("w", encoding="utf-8") as handle:
        json.dump(data, handle, ensure_ascii=True)
        handle.flush()
        os.fsync(handle.fileno())
    temp.replace(path)


def exact_dir(path, create=False):
    if (
        not path.is_absolute()
        or path.resolve() != path
        or any(c in str(path.relative_to(path.anchor)) for c in ",:\r\n\0")
    ):
        raise ValueError("Expected canonical registered directory")
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
    if not path.is_dir():
        raise ValueError("Registered directory absent")
    return path


def regular(path, maximum, minimum=1):
    s = path.lstat()
    if (
        not stat.S_ISREG(s.st_mode)
        or s.st_nlink != 1
        or not minimum <= s.st_size <= maximum
        or path.resolve() != path
    ):
        raise ValueError("Expected bounded, regular owned material")
    return s


def archive_path(asset, row):
    if not re.fullmatch(r"[0-9a-f]{64}", row["sha256"]):
        raise ValueError("Invalid archive digest")
    return asset / "native-build" / "archives" / (row["sha256"] + ".tar.gz")


def unpack(path, row, dest, budget):
    s = regular(path, 192 * MIB)
    if s.st_size != row["size_bytes"]:
        raise ValueError("Archive size changed: " + row["key"])
    root = row["root_directory"]
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+", root):
        raise ValueError("Invalid archive root")
    seen = set()
    dest.mkdir(mode=0o700)
    with path.open("rb") as raw:
        opened = os.fstat(raw.fileno())
        if (
            not stat.S_ISREG(opened.st_mode)
            or opened.st_nlink != 1
            or opened.st_size != row["size_bytes"]
        ):
            raise ValueError("Opened archive differs from the reviewed material")
        check = hashlib.sha256()
        for block in iter(lambda: raw.read(MIB), b""):
            check.update(block)
        if check.hexdigest() != row["sha256"]:
            raise ValueError("Archive SHA-256 differs: " + row["key"])
        raw.seek(0)
        with tarfile.open(fileobj=raw, mode="r|gz") as tar:
            for m in tar:
                parts = m.name.split("/")
                if (
                    parts[0] != root
                    or len(m.name) > 1000
                    or len(parts) > 40
                    or m.name in seen
                    or any(
                        not p
                        or p in {".", ".."}
                        or "\\" in p
                        or ":" in p
                        or any(ord(c) < 32 for c in p)
                        for p in parts
                    )
                    or not (m.isfile() or m.isdir())
                    or m.sparse is not None
                ):
                    raise ValueError("Invalid path/type in frozen archive")
                budget["entries"] += 1
                seen.add(m.name)
                if budget["entries"] > 32000:
                    raise ValueError("Source file count exceeds budget")
                if len(parts) == 1:
                    if not m.isdir():
                        raise ValueError("Invalid top-level archive entry")
                    continue
                target = dest.joinpath(*parts[1:])
                if m.isdir():
                    target.mkdir(mode=0o755, parents=True, exist_ok=True)
                    continue
                budget["bytes"] += m.size
                if not 0 <= m.size <= 96 * MIB or budget["bytes"] > 480 * MIB:
                    raise ValueError("Extracted sources exceed budget")
                target.parent.mkdir(parents=True, exist_ok=True)
                with tar.extractfile(m) as src, target.open("xb") as out:
                    shutil.copyfileobj(src, out, length=128 * 1024)
                target.chmod(0o555 if m.mode & 0o111 else 0o444)
        final = os.fstat(raw.fileno())
        if (final.st_dev, final.st_ino, final.st_size, final.st_mtime_ns, final.st_ctime_ns) != (
            opened.st_dev,
            opened.st_ino,
            opened.st_size,
            opened.st_mtime_ns,
            opened.st_ctime_ns,
        ):
            raise ValueError("Archive changed during extraction")


def validate_scope(scope, machine_id=Path("/etc/machine-id")):
    if (
        scope.get("limits") != DEFAULT_LIMITS
        or any(type(v) is not int for v in scope["limits"].values())
        or type(scope.get("server_revision")) is not int
        or not re.fullmatch(r"[a-f0-9]{32}", scope["task_id"])
        or not re.fullmatch(r"sha256:[a-f0-9]{64}", scope["image_id"])
        or not re.fullmatch(r"[a-f0-9]{32}", scope["executor_epoch"])
        or not all(
            re.fullmatch(r"[a-f0-9]{64}", scope[k])
            for k in (
                "owner_namespace",
                "node_identity",
                "executor_worker_sha256",
                "guest_sha256",
                "worker_sha256",
            )
        )
        or scope["recipe"] != "mooncake-te-musa4-0.3.14"
        or scope["python"]
        not in ("/usr/bin/python3", "/usr/bin/python3.10", "/opt/conda/bin/python")
        or [r["key"] for r in scope["archives"]] != ["mooncake", "pybind11", "yalantinglibs"]
    ):
        raise ValueError("Invalid native build binding")
    root, asset = exact_dir(Path(scope["root"])), exact_dir(Path(scope["asset_root"]))
    marker_path = root / "pilot-executor.json"
    regular(marker_path, 32768)
    marker = json.loads(marker_path.read_bytes())
    marker_keys = (
        "owner_namespace",
        "node_identity",
        "executor_epoch",
        "asset_root",
        "storage_devices",
    )
    asset_marker = asset / ".pilot-node-assets.json"
    regular(asset_marker, 32768)
    regular(root / "worker.py", 4 * MIB)
    machine = machine_id.read_text().strip()
    try:
        hardware = Path("/sys/class/dmi/id/product_uuid").read_text().strip().lower()
    except OSError:
        hardware = ""
    if not hardware or set(hardware.replace("-", "")) <= {"0", "f"}:
        hardware = ""
    if (
        marker.get("image_store") or any(marker.get(k) != scope[k] for k in marker_keys)
        or marker["source_sha256"] != scope["executor_worker_sha256"]
        or checksum(root / "worker.py") != marker["source_sha256"]
        or sha(machine.encode()) != marker["machine_identity"]
        or sha((machine + "\0" + hardware).encode()) != scope["node_identity"]
        or any(
            p.stat().st_dev != scope["storage_devices"][k]
            for k, p in (("root", root), ("asset_root", asset))
        )
        or json.loads(asset_marker.read_bytes()).get("owner_namespace") != scope["owner_namespace"]
    ):
        raise ValueError("Original executor, node, owner, or storage changed")
    return root, asset


def docker_prefix():
    if os.environ.get("PILOT_NODE_DOCKER_SUDO_PASSWORD"):
        return ["sudo", "-S", "-p", "", "/usr/bin/docker"]
    if os.environ.get("PILOT_NODE_DOCKER_USE_SUDO") == "1":
        return ["sudo", "-n", "/usr/bin/docker"]
    return ["docker"]


def docker_env():
    return {
        k: v
        for k, v in os.environ.items()
        if k
        not in (
            "PILOT_NODE_DOCKER_SUDO_PASSWORD",
            "PILOT_NODE_DOCKER_USE_SUDO",
            "DOCKER_HOST",
            "DOCKER_CONTEXT",
        )
    }


def docker(args, check=True):
    pw = os.environ.get("PILOT_NODE_DOCKER_SUDO_PASSWORD", "")
    result = subprocess.run(
        [*docker_prefix(), *args],
        input=(pw + "\n") if pw else "",
        capture_output=True,
        text=True,
        timeout=20,
        env=docker_env(),
    )
    if check and result.returncode:
        detail = result.stderr[-800:]
        raise ValueError(
            "docker " + args[0] + " failed: " + (detail.replace(pw, "***") if pw else detail)
        )
    return result


def labels(scope):
    return {
        "pilot.native-task": scope["task_id"],
        "pilot.native-owner": scope["owner_namespace"],
        "pilot.native-scope": sha(canonical(scope)),
    }


def create_args(scope, job, uid, gid, seconds):
    uid, gid = uid or 65534, gid or 65534
    args = [
        "create",
        "--pull=never",
        "--runtime=runc",
        "--name",
        "pilot-native-" + scope["task_id"],
        "--network=none",
        "--ipc=none",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--user",
        f"{uid}:{gid}",
        "--cpus=2",
        "--memory=8g",
        "--memory-swap=8g",
        "--pids-limit=256",
        "--log-driver=none",
        "--restart=no",
        "--tmpfs",
        f"/workspace:rw,exec,nosuid,nodev,size=5g,uid={uid},gid={gid},mode=700",
        "--tmpfs",
        f"/tmp:rw,noexec,nosuid,nodev,size=96m,uid={uid},gid={gid},mode=700",
    ]
    for k, v in labels(scope).items():
        args.extend(["--label", k + "=" + v])
    for key, dst in (
        ("mooncake", "/source"),
        ("pybind11", "/source/extern/pybind11"),
        ("yalantinglibs", "/ylt"),
        ("guest.py", "/native-build.py"),
    ):
        args.extend(
            ["--mount", f"type=bind,src={job / key},dst={dst},readonly,bind-propagation=rprivate"]
        )
    for value in (
        "HOME=/workspace",
        "TMPDIR=/workspace",
        "LC_ALL=C",
        "MUSA_VISIBLE_DEVICES=-1",
        "NVIDIA_VISIBLE_DEVICES=void",
        "CUDA_VISIBLE_DEVICES=",
        "PYTHONDONTWRITEBYTECODE=1",
    ):
        args.extend(["-e", value])
    return [
        *args,
        "-w",
        "/workspace",
        "--entrypoint",
        scope["python"],
        scope["image_id"],
        "-I",
        "-B",
        "/native-build.py",
        str(seconds),
    ]


def sandbox_receipt(data, job):
    host, config = data["HostConfig"], data["Config"]
    uid, gid = os.getuid() or 65534, os.getgid() or 65534
    expected = {
        "/source": str(job / "mooncake"),
        "/source/extern/pybind11": str(job / "pybind11"),
        "/ylt": str(job / "yalantinglibs"),
        "/native-build.py": str(job / "guest.py"),
    }
    binds = {
        r["Destination"]: r["Source"]
        for r in data["Mounts"]
        if r.get("Type") == "bind" and r.get("RW") is False
    }
    writable = host.get("Tmpfs") or {}
    if (
        host.get("Privileged") is not False
        or host.get("ReadonlyRootfs") is not True
        or host.get("NetworkMode") != "none"
        or host.get("IpcMode") != "none"
        or host.get("Runtime") != "runc"
        or host.get("CapAdd")
        or host.get("Devices")
        or host.get("DeviceRequests")
        or host.get("DeviceCgroupRules")
        or host.get("PidMode") == "host"
        or not {"ALL", "CAP_ALL"}.intersection(host.get("CapDrop") or [])
        or not {
            "no-new-privileges",
            "no-new-privileges:true",
            "no-new-privileges=true",
        }.intersection(host.get("SecurityOpt") or [])
        or (host.get("LogConfig") or {}).get("Type") != "none"
        or config.get("User") != f"{uid}:{gid}"
        or host.get("NanoCpus") != 2_000_000_000
        or host.get("Memory") != 8 * 1024**3
        or host.get("MemorySwap") != 8 * 1024**3
        or host.get("PidsLimit") != 256
        or set(writable) != {"/workspace", "/tmp"}
        or binds != expected
        or any(
            r.get("Type") != "bind"
            and not (r.get("Type") == "tmpfs" and r["Destination"] in writable)
            for r in data["Mounts"]
        )
        or any(r.get("Type") == "bind" and r.get("RW") is not False for r in data["Mounts"])
    ):
        raise ValueError("Created container differs from the reviewed isolated CPU sandbox")
    for key, maximum in (("/workspace", 5 * 1024**3), ("/tmp", 96 * MIB)):
        flags = writable[key].split(",")
        sizes = [
            re.fullmatch(r"size=(\d+)([kmg]?)", flag.lower())
            for flag in flags
            if flag.startswith("size=")
        ]
        if len(sizes) != 1 or not sizes[0] or not {"nosuid", "nodev"}.issubset(flags):
            raise ValueError("Missing bounded native scratch filesystem")
        n, unit = sizes[0].groups()
        if not 0 < int(n) * {"": 1, "k": 1024, "m": MIB, "g": 1024**3}[unit] <= maximum:
            raise ValueError("Native scratch filesystem exceeds the reviewed limit")
    return {
        "network": "none",
        "runtime": "runc",
        "gpu_devices": 0,
        "read_only_root": True,
        "read_only_bind_targets": sorted(binds),
        "user": config["User"],
        "cpu_cores": 2,
        "memory_gib": 8,
        "pids": 256,
        "tmpfs_targets": sorted(writable),
    }


def container(scope, cid=None, *, work=None):
    name = "pilot-native-" + scope["task_id"]
    result = docker(["container", "inspect", cid or name], check=False)
    if result.returncode:
        if (
            "no such container" in result.stderr.lower()
            or "no such object" in result.stderr.lower()
        ):
            return None
        raise ValueError("Cannot inspect native build container")
    data = json.loads(result.stdout)[0]
    if (
        not re.fullmatch("[a-f0-9]{64}", data["Id"])
        or (cid and data["Id"] != cid)
        or data["Name"] != "/" + name
        or data["Image"] != scope["image_id"]
        or any((data["Config"].get("Labels") or {}).get(k) != v for k, v in labels(scope).items())
    ):
        raise ValueError("Container identity differs from native build lease")
    return sandbox_receipt(data, work) if work is not None else data["Id"]


def clear(scope, job, run):
    cid_file = run / "container-id"
    cid = cid_file.read_text().strip() if cid_file.exists() else None
    if cid and not re.fullmatch("[a-f0-9]{64}", cid):
        raise ValueError("Invalid saved native container ID")
    found = container(scope, cid)
    if found:
        docker(["rm", "-f", found])
        if container(scope, found):
            raise ValueError("Native build container still present")
    if job.exists() or job.is_symlink():
        exact_dir(job)
        original = json.loads((run / "workspace-id.json").read_bytes())
        current = job.stat()
        parent = job.parent.stat()
        if (
            original != [current.st_dev, current.st_ino, parent.st_dev, parent.st_ino]
            or json.loads((job / "scope.json").read_bytes()) != scope
        ):
            raise ValueError("Workspace scope changed")
        with Path("/proc/self/mountinfo").open("rb") as mounts:
            info = mounts.read(4 * MIB + 1)
        if not info or len(info) > 4 * MIB:
            raise ValueError("Unknown mount table during workspace cleanup")
        for line in info.decode(errors="surrogateescape").splitlines():
            fields = line.split()
            if len(fields) < 10 or "-" not in fields[6:]:
                raise ValueError("Invalid mount table during workspace cleanup")
            mount = Path(re.sub(r"\\(040|011|012|134)", lambda m: chr(int(m[1], 8)), fields[4]))
            if mount.is_relative_to(job):
                raise ValueError("Foreign mount present in native build workspace")
        shutil.rmtree(job)
    return {"container_absent": True, "workspace_absent": not job.exists()}


def read_guest(stream, partial):
    header_line = stream.readline(32769)
    if len(header_line) > 32768 or not header_line.endswith(b"\n"):
        raise ValueError("Missing or oversize guest receipt")
    header = json.loads(header_line)
    if (
        header.get("ok") is True
        and header.get("package_initializer_sha256")
        != "1157d52b8718ac07fbc1a38af57f6943c26e97c6eca87c6b44449bf52bb73b10"
    ):
        raise ValueError("Missing verified Mooncake package import")
    abi = header.get("session_header_abi")
    if (header.get("ok") is True or abi is not None) and (
        not isinstance(abi, dict)
        or abi.get("size_bytes") != 24
        or abi.get("opcode_offset") != 16
        or abi.get("v2_opcode_flag") != 128
        or abi.get("ack_magic") != "MCTV"
        or abi.get("header_sha256")
        != "9597a6595db0a15b9789ffa031cbb3db5bc0fe709b1ee3ce8caafb928383c245"
        or abi.get("definition_sha256")
        != "52c00588f4b57d34589ec49008466907f10e70c9659d14742949e70754b0599a"
        or not re.fullmatch("[a-f0-9]{64}", str(abi.get("compile_command_sha256")))
    ):
        raise ValueError("Missing or different classic TCP SessionHeader compile-time ABI")
    toolchain = header.get("toolchain") or {}
    if (
        not isinstance(toolchain, dict)
        or set(toolchain) - {"python", "platform", "cmake", "cxx", "sdk_runtime"}
        or any(not isinstance(v, str) or len(v) > 256 for v in toolchain.values())
    ):
        raise ValueError("Invalid native toolchain receipt")
    timings = header.get("stage_seconds") or {}
    if (
        not isinstance(timings, dict)
        or len(timings) > 8
        or any(
            not re.fullmatch("[a-z_]{1,32}", k) or type(v) not in (int, float) or not 0 <= v <= 1801
            for k, v in timings.items()
        )
    ):
        raise ValueError("Invalid native build stage timings")
    if header.get("ok") is False:
        return {
            "status": "failed",
            "stage_seconds": timings,
            "toolchain": toolchain,
            "session_header_abi": abi,
            "stage": str(header.get("stage"))[:64],
            "detail": str(header.get("detail"))[:2500],
            "log_tail": str(header.get("log_tail"))[-8000:],
        }
    rows = header.get("artifacts")
    if (
        header.get("ok") is not True
        or not isinstance(rows, list)
        or len(rows) != 2
        or not re.fullmatch(FILE_PATTERN, str(rows[0]["name"]))
        or not rows[0]["name"].startswith("engine.")
        or rows[1]["name"] != "libasio.so"
        or any(
            type(r["size_bytes"]) is not int
            or not 0 < r["size_bytes"] <= 96 * MIB
            or not re.fullmatch("[a-f0-9]{64}", r["sha256"])
            for r in rows
        )
        or sum(r["size_bytes"] for r in rows) > 128 * MIB
    ):
        raise ValueError("Invalid guest artifact manifest")
    partial.mkdir(mode=0o700)
    for row in rows:
        h, left = hashlib.sha256(), row["size_bytes"]
        with (partial / row["name"]).open("xb") as output:
            while left:
                data = stream.read(min(left, MIB))
                if not data:
                    raise ValueError("Truncated native artifact")
                if left == row["size_bytes"] and data[:4] != b"\x7fELF":
                    raise ValueError("Expected ELF artifact")
                output.write(data)
                h.update(data)
                left -= len(data)
        if h.hexdigest() != row["sha256"]:
            raise ValueError("Exported artifact SHA-256 differs")
    if stream.read(1):
        raise ValueError("Unexpected guest output")
    return {
        "status": "completed",
        "package_initializer_sha256": header["package_initializer_sha256"],
        "stage_seconds": timings,
        "toolchain": toolchain,
        "session_header_abi": abi,
        **{
            k: header[k]
            for k in ("artifacts", "closure", "python", "stage", "transfer_engine_methods")
        },
    }


def build(scope, job, run, asset, guest, deadline):
    volumes = json.loads(
        docker(
            ["image", "inspect", "--format", "{{json .Config.Volumes}}", scope["image_id"]]
        ).stdout
    )
    bound = {"/workspace", "/tmp", "/source", "/source/extern/pybind11", "/ylt", "/native-build.py"}
    if volumes and (not isinstance(volumes, dict) or set(volumes) - bound):
        raise ValueError("Undeclared image volumes violate the bounded build")
    job.mkdir(mode=0o700)
    current, parent = job.stat(), job.parent.stat()
    write_record(
        run / "workspace-id.json", [current.st_dev, current.st_ino, parent.st_dev, parent.st_ino]
    )
    write_record(job / "scope.json", scope)
    budget = {"entries": 0, "bytes": 0}
    previous_umask = os.umask(0o022)
    try:
        for row in scope["archives"]:
            unpack(archive_path(asset, row), row, job / row["key"], budget)
        placeholder = job / "mooncake" / "extern" / "pybind11"
        placeholder.mkdir(parents=True, exist_ok=True)
        if any(placeholder.iterdir()):
            raise ValueError("Submodule mount point should be empty in the main archive")
    finally:
        os.umask(previous_umask)
    (job / "guest.py").write_bytes(guest)
    # The worker may be root; rootless container binds still need traversal permission.
    for key in ("mooncake", "pybind11", "yalantinglibs"):
        (job / key).chmod(0o755)
    (job / "guest.py").chmod(0o444)
    seconds = int(deadline - time.monotonic()) - 15
    if seconds < 1:
        raise TimeoutError("Preparation exhausted the build deadline")
    cid = docker(create_args(scope, job, os.getuid(), os.getgid(), seconds)).stdout.strip()
    if not re.fullmatch("[a-f0-9]{64}", cid):
        raise ValueError("Missing container identity after create")
    (run / "container-id").write_text(cid)
    sandbox = container(scope, cid, work=job)
    if not sandbox:
        raise ValueError("Created container unavailable")
    cmd = [*docker_prefix(), "start", "-a", cid]
    proc = subprocess.Popen(
        cmd,
        env=docker_env(),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )
    try:
        pw = os.environ.get("PILOT_NODE_DOCKER_SUDO_PASSWORD")
        if pw:
            proc.stdin.write((pw + "\n").encode())
        proc.stdin.close()
        value = read_guest(proc.stdout, run / "partial")
        value["sandbox"] = sandbox
        if proc.wait(timeout=10):
            raise ValueError("Docker attach or guest failed")
        return value
    finally:
        proc.stdout.close()
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)


def identity(path):
    item = path.lstat()
    return [item.st_dev, item.st_ino]


def layout_paths(root, asset):
    base = asset / "native-build"
    return {
        "base": base,
        "archives": base / "archives",
        "runs": base / "runs",
        "workspaces": root / "workspaces",
        "cpu_lock": base / "native-cpu.lock",
    }


def same_cache(scope, peer):
    return all(scope.get(k) == peer.get(k) for k in
               ("owner_namespace", "server_id", "node_identity", "executor_epoch", "root", "asset_root", "storage_devices"))


def cache_peers(records, excluded=None, *, new_scope=None):
    if not records.exists():
        return []
    scopes = []
    for other in exact_dir(records).iterdir():
        if other == excluded:
            continue
        exact_dir(other)
        regular(other / "scope.json", MIB)
        peer = json.loads((other / "scope.json").read_bytes())
        if other.name not in (peer["task_id"], peer["task_id"] + ".retiring"):
            raise ValueError("Native source registration identity changed")
        if new_scope is not None:
            regular(other / "materials.json", MIB)
            layout = json.loads((other / "materials.json").read_bytes())
            if (other.name.endswith(".retiring") or not same_cache(new_scope, peer)
                    or layout.get("shared_cleanup_version") != 1 or layout.get("run") != identity(other)
                    or layout.get("scope_sha256") != sha(canonical(peer))):
                raise ValueError("Retire the earlier native build before sharing this cache with a new task")
        scopes.append(peer)
    return scopes


def stage(scope, root, asset, initialized_fleet_lock=False):
    paths = layout_paths(root, asset)
    run = paths["runs"] / scope["task_id"]
    if run.exists():
        exact_dir(run)
        if json.loads((run / "scope.json").read_bytes()) != scope:
            raise ValueError("Native task already has a different material registration")
        layout = json.loads((run / "materials.json").read_bytes())
    else:
        # Older frozen workers cannot carry a deferred cleanup claim. Let them
        # finish under their original protocol before sharing their cache.
        cache_peers(paths["runs"], new_scope=scope)
        created = {}
        for key, path in paths.items():
            exists = path.exists()
            if key == "cpu_lock":
                if not exists:
                    with path.open("xb"):
                        pass
                if (
                    path.is_symlink()
                    or not path.is_file()
                    or path.stat().st_size
                    or path.stat().st_nlink != 1
                ):
                    raise ValueError("Invalid native CPU lease")
            else:
                exact_dir(path, create=True)
            if not exists:
                created[key] = identity(path)
        run.mkdir(mode=0o700)
        layout = {
            "run": identity(run),
            "created": created,
            "published": {},
            "scope_sha256": sha(canonical(scope)),
            "shared_cleanup_version": 1,
            "initialized_fleet_lock": initialized_fleet_lock,
        }
        write_record(run / "scope.json", scope)
        write_record(run / "materials.json", layout)
    verified = []
    for row in scope["archives"]:
        path = archive_path(asset, row)
        upload = run / (row["key"] + ".upload")
        if (
            upload.exists()
            and path.exists()
            and upload.samefile(path)
            and layout["published"].get(row["key"]) == identity(upload)
        ):
            upload.unlink()
        if upload.exists() or upload.is_symlink():
            size = regular(upload, row["size_bytes"], minimum=0).st_size
        else:
            size = 0
        present = path.exists() or path.is_symlink()
        if present and (
            regular(path, 192 * MIB).st_size != row["size_bytes"] or checksum(path) != row["sha256"]
        ):
            raise ValueError("Existing archive differs from the pinned SHA-256")
        verified.append(
            {
                **row,
                "path": str(path),
                "upload_path": str(upload),
                "uploaded_bytes": size,
                "uploaded_sha256": checksum(upload) if size else None,
                "present": present,
            }
        )
    return {"archives": verified, "layout": layout}


def material_paths(scope, asset, key):
    row = next((r for r in scope["archives"] if r["key"] == key), None)
    if row is None:
        raise ValueError("Unregistered source key")
    run = exact_dir(asset / "native-build" / "runs" / scope["task_id"])
    if json.loads((run / "scope.json").read_bytes()) != scope:
        raise ValueError("Publication scope mismatch")
    if (run / "receipt.json").exists() or (run / "pending.json").exists():
        raise ValueError("Sources cannot change after build admission")
    return row, run, run / (key + ".upload"), archive_path(asset, row)


def append_source(scope, asset, args):
    row, _, src, target = material_paths(scope, asset, args["key"])
    if target.exists():
        raise ValueError("Verified shared cache should be reused")
    offset = args["offset"]
    data = base64.b64decode(args["block"], validate=True)
    if (
        type(offset) is not int
        or not 0 <= offset < row["size_bytes"]
        or not 0 < len(data) <= MIB
        or offset + len(data) > row["size_bytes"]
    ):
        raise ValueError("Invalid source chunk range")
    if src.exists() or src.is_symlink():
        if regular(src, row["size_bytes"], minimum=0).st_size != offset:
            raise ValueError("Upload offset changed; re-read staging state")
    elif offset:
        raise ValueError("Missing preceding source bytes")
    with src.open("ab" if src.exists() else "xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    return {"offset": offset + len(data)}


def publish(scope, asset, key):
    row, run, src, target = material_paths(scope, asset, key)
    layout = json.loads((run / "materials.json").read_bytes())
    if target.exists() and src.exists() and target.samefile(src):
        if layout["published"].get(key) != identity(src):
            raise ValueError("Publication inode differs from original intent")
        src.unlink()
    if target.exists():
        if (
            regular(target, 192 * MIB).st_size != row["size_bytes"]
            or checksum(target) != row["sha256"]
        ):
            raise ValueError("Shared material checksum differs")
        if src.exists():
            if (
                regular(src, 192 * MIB).st_size != row["size_bytes"]
                or checksum(src) != row["sha256"]
            ):
                raise ValueError("Pending upload differs")
            src.unlink()
    else:
        if regular(src, 192 * MIB).st_size != row["size_bytes"] or checksum(src) != row["sha256"]:
            raise ValueError("Uploaded bytes differ from exact upstream SHA-256")
        layout["published"][key] = identity(src)
        write_record(run / "materials.json", layout)
        os.link(src, target)
        src.unlink()
    return {"key": key, "sha256": row["sha256"], "layout": layout}


def retire(args, root, asset):
    """Remove verified artifacts and task-owned inputs only after local evidence was sealed."""
    scope, layout = args["scope"], args["layout"]
    if layout["scope_sha256"] != sha(canonical(scope)):
        raise ValueError("Retirement scope differs")
    paths = layout_paths(root, asset)
    run = paths["runs"] / scope["task_id"]
    tomb = paths["runs"] / (scope["task_id"] + ".retiring")
    if run.exists() and tomb.exists():
        raise ValueError("Conflicting retirement records")
    was_present = run.exists() or tomb.exists()
    reclaim = args.get("reconcile_shared") is True and layout.get("shared_cleanup_version") == 1
    keep_directories = reclaim and args.get("defer_shared_directories") is True
    if run.exists():
        exact_dir(run)
        if (
            identity(run) != layout["run"]
            or json.loads((run / "scope.json").read_bytes()) != scope
            or json.loads((run / "materials.json").read_bytes()) != layout
            or sha(canonical(json.loads((run / "receipt.json").read_bytes())))
            != args["receipt_sha256"]
        ):
            raise ValueError("Remote evidence differs from the Owner archive")
        if (run / "output").exists() or (run / "partial").exists():
            raise ValueError("Export and verify binary artifacts before retiring the native build")
        if (paths["workspaces"] / ("pilot-native-" + scope["task_id"])).exists() or container(
            scope
        ) is not None:
            raise ValueError("Original container or workspace remains")
        run.rename(tomb)
    preserved = []
    if tomb.exists():
        exact_dir(tomb)
        if identity(tomb) != layout["run"]:
            raise ValueError("Retirement directory identity changed")
        allowed = {
            "lock",
            "scope.json",
            "materials.json",
            "receipt.json",
            "workspace-id.json",
            "container-id",
            "pending.json",
        }
        allowed.update(r["key"] + ".upload" for r in scope["archives"])
        if any(p.name not in allowed or p.is_symlink() or not p.is_file() for p in tomb.iterdir()):
            raise ValueError("Unexpected file in the original native build record")
    peers = cache_peers(paths["runs"], tomb)
    if was_present or reclaim:
        references = {r["sha256"] for peer in peers for r in peer["archives"]}
        for row in scope["archives"]:
            path, owned = archive_path(asset, row), layout["published"].get(row["key"])
            if owned and (path.exists() or path.is_symlink()):
                if row["sha256"] in references:
                    preserved.append(row["key"])
                elif (identity(path) != owned or regular(path, 192 * MIB).st_size != row["size_bytes"]
                      or checksum(path) != row["sha256"]):
                    raise ValueError("Previously published source identity changed")
                else:
                    path.unlink()
    if tomb.exists():
        for path in tomb.iterdir():
            path.unlink()
        tomb.rmdir()
    for key in ("cpu_lock", "workspaces", "archives", "runs", "base"):
        path = paths[key]
        if peers or keep_directories or key not in layout["created"] or not path.exists():
            continue
        if identity(path) != layout["created"][key]:
            continue
        if key == "cpu_lock":
            if (
                (not paths["runs"].exists() or not any(paths["runs"].iterdir()))
                and path.is_file()
                and not path.stat().st_size
            ):
                path.unlink()
        elif not any(exact_dir(path).iterdir()):
            path.rmdir()
    return {
        "retired": True,
        "task_id": scope["task_id"],
        "shared_archives_preserved": preserved,
        "shared_cleanup_pending": bool(preserved or ((peers or keep_directories) and layout["created"])),
        "retained_executor_control_files": ["asset-preparation.lock"]
        if layout.get("initialized_fleet_lock")
        else [],
    }


def dispatch(args):
    import fcntl

    action, scope = args["action"], args["scope"]
    if action not in {
        "run",
        "recover",
        "read",
        "purge",
        "stage",
        "publish",
        "retire",
        "append_source",
    }:
        raise ValueError("Unknown native build action")
    root, asset = validate_scope(scope)
    # The installed fleet Worker takes an exclusive lock here before erasing its root.
    # Recheck markers after acquisition. A shared lock also protects export/recovery.
    control = root / "asset-preparation.lock"
    try:
        handle = control.open("x+")
        initialized = True
    except FileExistsError:
        if control.is_symlink() or not control.is_file() or control.stat().st_nlink != 1:
            raise ValueError("Invalid Fleet preparation lock") from None
        handle = control.open("r+")
        initialized = False
    with handle as fence:
        try:
            mode = (
                fcntl.LOCK_EX
                if action in {"stage", "publish", "retire", "append_source"}
                else fcntl.LOCK_SH
            )
            fcntl.flock(fence, mode | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError(
                "Another node asset operation holds the native preparation lock"
            ) from None
        validate_scope(scope)
        if action == "stage":
            return stage(scope, root, asset, initialized)
        return _dispatch(args, root, asset)


def _dispatch(args, root, asset):
    import fcntl

    action, scope = args["action"], args["scope"]
    if action == "stage":
        return stage(scope, root, asset)
    if action == "publish":
        return publish(scope, asset, args["key"])
    if action == "append_source":
        return append_source(scope, asset, args)
    if action == "retire":
        return retire(args, root, asset)
    base = exact_dir(asset / "native-build")
    records = exact_dir(base / "runs")
    run = exact_dir(records / scope["task_id"])
    workspaces = exact_dir(root / "workspaces")
    job = workspaces / ("pilot-native-" + scope["task_id"])
    partial, output = run / "partial", run / "output"
    with (run / "lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"status": "running", "task_id": scope["task_id"]}
        receipt = run / "receipt.json"
        seal = run / "scope.json"
        if seal.exists():
            if json.loads(seal.read_bytes()) != scope:
                raise ValueError("Task ID already binds different materials")
        else:
            raise ValueError("No original native build scope")
        if action in {"read", "purge"}:
            final = json.loads(receipt.read_bytes())
            if (
                final.get("status") != "completed"
                or final.get("cleanup", {}).get("workspace_absent") is not True
            ):
                raise ValueError("No settled artifact set")
            if action == "purge":
                if args.get("verified") != {r["name"]: r["sha256"] for r in final["artifacts"]}:
                    raise ValueError("Export verification required")
                for r in final["artifacts"]:
                    path = output / r["name"]
                    if path.exists() and (
                        regular(path, 96 * MIB).st_size != r["size_bytes"]
                        or checksum(path) != r["sha256"]
                    ):
                        raise ValueError("Stored artifact changed")
                for r in final["artifacts"]:
                    (output / r["name"]).unlink(missing_ok=True)
                if output.exists():
                    output.rmdir()
                return {"exported_artifacts_removed": True}
            row = next((r for r in final["artifacts"] if r["name"] == args["name"]), None)
            offset = args["offset"]
            if row is None or type(offset) is not int or not 0 <= offset < row["size_bytes"]:
                raise ValueError("Invalid artifact range")
            path = output / row["name"]
            if regular(path, 96 * MIB).st_size != row["size_bytes"]:
                raise ValueError("Stored artifact size changed")
            with path.open("rb") as stream:
                stream.seek(offset)
                return {"block": base64.b64encode(stream.read(MIB)).decode()}
        if receipt.exists():
            return json.loads(receipt.read_bytes())
        pending = run / "pending.json"
        if action == "run" and (
            pending.exists() or job.exists() or (run / "container-id").exists()
        ):
            raise ValueError("Existing native build is unsettled; recover the original operation")
        if action == "recover":
            value = (
                json.loads(pending.read_bytes()) if pending.is_file() else {"status": "interrupted"}
            )
        else:
            guest = base64.b64decode(args["guest"], validate=True)
            if sha(guest) != scope["guest_sha256"]:
                raise ValueError("Frozen native build guest changed")
            with (base / "native-cpu.lock").open("a") as cpu:
                try:
                    fcntl.flock(cpu, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise ValueError(
                        "A native build already holds the registered CPU budget"
                    ) from None
                if any(workspaces.glob("pilot-native-*")):
                    raise ValueError(
                        "Recover the previous native build before allocating another sandbox"
                    )
                write_record(pending, {"status": "interrupted"})

                def timeout(*unused):
                    raise TimeoutError("Native build deadline reached")

                signal.signal(signal.SIGALRM, timeout)
                signal.alarm(DEFAULT_LIMITS["duration_seconds"] - 30)
                try:
                    value = build(
                        scope,
                        job,
                        run,
                        asset,
                        guest,
                        time.monotonic() + DEFAULT_LIMITS["duration_seconds"] - 30,
                    )
                except Exception as exc:
                    value = {"status": "failed", "detail": (str(exc) or type(exc).__name__)[-3000:]}
                finally:
                    signal.alarm(0)
                write_record(pending, value)
        value.update(
            task_id=scope["task_id"],
            recipe=scope["recipe"],
            evidence_scope="cpu_native_build_and_import",
            gpu_execution=False,
            image_id=scope["image_id"],
            owner_namespace=scope["owner_namespace"],
            node_identity=scope["node_identity"],
            executor_epoch=scope["executor_epoch"],
            scope_sha256=sha(canonical(scope)),
            source_sha256={r["key"]: r["sha256"] for r in scope["archives"]},
            cleanup=clear(scope, job, run),
        )
        if value["status"] == "completed":
            if partial.exists():
                partial.rename(output)
            if any(
                regular(output / r["name"], 96 * MIB).st_size != r["size_bytes"]
                or checksum(output / r["name"]) != r["sha256"]
                for r in value["artifacts"]
            ):
                raise ValueError("Published artifacts differ")
        elif partial.exists():
            exact_dir(partial)
            shutil.rmtree(partial)
        write_record(receipt, value)
        pending.unlink(missing_ok=True)
        return value


if __name__ == "__main__":
    try:
        print(json.dumps({"ok": True, "value": dispatch(json.load(sys.stdin))}))
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)[:3000]}))
