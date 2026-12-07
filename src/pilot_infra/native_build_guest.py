"""Fixed offline Mooncake TE build, executed only inside the bounded build container."""

import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import sysconfig
import time
from pathlib import Path

SESSION_HEADER_SHA256 = "9597a6595db0a15b9789ffa031cbb3db5bc0fe709b1ee3ce8caafb928383c245"


def session_header_abi(source, commands, work, run):
    """Check the actual transport's private declaration under its generated CMake flags."""
    header = source.with_name("tcp_transport_session_impl.h")
    content = header.read_bytes()
    header_digest = hashlib.sha256(content).hexdigest()
    definitions = re.findall(rb"(?m)^struct SessionHeader\s*\{[^{}]*\};", content)
    if header_digest != SESSION_HEADER_SHA256 or len(definitions) != 1:
        raise ValueError("Official v0.3.14 SessionHeader source identity differs")
    records = [row for row in json.loads(commands.read_bytes()) if Path(row["file"]) == source]
    if len(records) != 1:
        raise ValueError("Expected one exact compile command for the classic TCP transport")
    row = records[0]
    argv = list(row["arguments"]) if "arguments" in row else shlex.split(row["command"])
    if argv.count(str(source)) != 1 or argv.count("-c") != 1 or argv.count("-o") != 1:
        raise ValueError("Unrecognized TCP compile command shape")
    fingerprint = hashlib.sha256(json.dumps(argv, separators=(",", ":")).encode()).hexdigest()
    wrapper = work / "tcp-session-layout.cpp"
    wrapper.write_text(
        '#include "' + source.as_posix() + '"\n#include <cstddef>\n'
        "static_assert(sizeof(mooncake::SessionHeader)==24);\n"
        "static_assert(offsetof(mooncake::SessionHeader,opcode)==16);\n"
        "static_assert(mooncake::kOpcodeV2Flag==0x80);\n"
        "static_assert(mooncake::kStatusMagic==(0x4d435456ull<<32));\n"
        "static_assert(mooncake::kStatusOk==mooncake::kStatusMagic);\n"
    )
    argv[argv.index(str(source))] = str(wrapper)
    argv[argv.index("-c")] = "-fsyntax-only"
    index = argv.index("-o")
    del argv[index : index + 2]
    run(argv, cwd=row["directory"])
    return {
        "size_bytes": 24,
        "opcode_offset": 16,
        "v2_opcode_flag": 128,
        "ack_magic": "MCTV",
        "header_sha256": header_digest,
        "definition_sha256": hashlib.sha256(definitions[0]).hexdigest(),
        "compile_command_sha256": fingerprint,
    }


def execute():
    work = Path("/workspace")
    build, export = work / "build", work / "output"
    deadline = time.monotonic() + int(sys.argv[1])
    log = work / "build.log"
    stage = "toolchain"
    stage_seconds = {}
    toolchain = {"python": sys.version.split()[0], "platform": sysconfig.get_platform()}
    wire_abi = None
    configure = [
        "cmake",
        "-S",
        "/source",
        "-B",
        str(build),
        "-DCMAKE_BUILD_TYPE=Release",
        "-DCMAKE_EXPORT_COMPILE_COMMANDS=ON",
        "-DWITH_TE=ON",
        "-DUSE_MUSA=ON",
        "-DUSE_TCP=ON",
        "-DUSE_CUDA=OFF",
        "-DUSE_TENT=OFF",
        "-DWITH_STORE=OFF",
        "-DWITH_STORE_RUST=OFF",
        "-DWITH_EP=OFF",
        "-DUSE_ETCD=OFF",
        "-DBUILD_SHARED_LIBS=OFF",
        "-DBUILD_UNIT_TESTS=OFF",
        "-DBUILD_BENCHMARK=OFF",
        "-DBUILD_EXAMPLES=OFF",
        "-DENABLE_DEBUG_SYMBOLS=OFF",
        "-DCMAKE_INTERPROCEDURAL_OPTIMIZATION=OFF",
        "-DFETCHCONTENT_SOURCE_DIR_YALANTINGLIBS=/ylt",
        "-DFETCHCONTENT_FULLY_DISCONNECTED=ON",
        "-DPython3_EXECUTABLE=" + sys.executable,
        "-DPYTHON_EXECUTABLE=" + sys.executable,
    ]

    def run(args, capture=False, env=None, cwd=None):
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("Build deadline reached")
        started = time.monotonic()
        try:
            if capture:
                return subprocess.check_output(
                    args, stderr=subprocess.STDOUT, timeout=left, env=env, text=True, cwd=cwd
                )
            with log.open("ab") as out:
                subprocess.run(
                    args, stdout=out, stderr=subprocess.STDOUT, timeout=left, check=True, cwd=cwd
                )
        finally:
            stage_seconds[stage] = round(
                stage_seconds.get(stage, 0) + time.monotonic() - started, 3
            )

    try:
        if sys.version_info[:2] != (3, 10) or os.getuid() == 0:
            raise ValueError("The recipe requires non-root CPython 3.10")
        toolchain.update(
            cmake=run(["cmake", "--version"], capture=True).splitlines()[0],
            cxx=run(["c++", "--version"], capture=True).splitlines()[0],
            sdk_runtime=Path("/usr/local/musa/lib/libmusart.so").resolve().name,
        )
        for hdr in ("musa.h", "musa_bf16.h", "musa_runtime.h"):
            if not (Path("/usr/local/musa/include") / hdr).is_file():
                raise ValueError("Missing MUSA SDK header " + hdr)
        probe = work / "sdk.cpp"
        probe.write_text("#include <musa.h>\n#include <musa_runtime.h>\nint main() { return 0; }\n")
        run(
            [
                "c++",
                str(probe),
                "-I/usr/local/musa/include",
                "-L/usr/local/musa/lib",
                "-Wl,--no-as-needed",
                "-lmusa",
                "-lmusart",
                "-o",
                str(work / "sdk-link"),
            ]
        )
        sdk_dynamic = run(["readelf", "-d", str(work / "sdk-link")], capture=True)
        if not re.search(r"\(NEEDED\).*?\[libmusart\.so\.4\]", sdk_dynamic):
            raise ValueError("The reviewed compiler does not link the target libmusart.so.4 ABI")
        stage = "configure"
        run(configure)
        stage = "build_tcp_and_musa"
        run(
            [
                "cmake",
                "--build",
                str(build),
                "--target",
                "tcp_transport",
                "musa_transport",
                "--parallel",
                "2",
            ]
        )
        stage = "check_session_abi"
        source = Path(
            "/source/mooncake-transfer-engine/src/transport/tcp_transport/tcp_transport.cpp"
        )
        wire_abi = session_header_abi(source, build / "compile_commands.json", work, run)
        stage = "build_engine"
        run(["cmake", "--build", str(build), "--target", "engine", "--parallel", "2"])
        stage = "verify_elf"
        export.mkdir()
        name = "engine" + sysconfig.get_config_var("EXT_SUFFIX")
        libraries = []
        for filename in (name, "libasio.so"):
            paths = list(build.rglob(filename))
            if len(paths) != 1 or paths[0].is_symlink() or not paths[0].is_file():
                raise ValueError("Expected one regular build output " + filename)
            target = export / filename
            shutil.copyfile(paths[0], target)
            if not 0 < target.stat().st_size <= 96 * 1024**2:
                raise ValueError("ELF output exceeds limit")
            dynamic = run(["readelf", "-d", str(target)], capture=True)
            versions = run(["readelf", "--version-info", str(target)], capture=True)
            needed = sorted(set(re.findall(r"\(NEEDED\).*?\[([\w.+-]+)\]", dynamic)))
            if not needed or "libmusart.so.5" in needed:
                raise ValueError("Unexpected target dependencies for MUSA 4.x")
            libraries.append(
                {
                    "name": filename,
                    "size_bytes": target.stat().st_size,
                    "sha256": hashlib.sha256(target.read_bytes()).hexdigest(),
                    "needed": needed,
                    "version_needs": sorted(
                        set(re.findall(r"Name: ((?:GLIBCXX|GLIBC|CXXABI)_[\d.]+)", versions))
                    ),
                }
            )
        env = {
            **os.environ,
            "LD_LIBRARY_PATH": str(export) + ":" + os.environ.get("LD_LIBRARY_PATH", ""),
        }
        closure = run(["ldd", str(export / name)], capture=True, env=env)
        if (
            "not found" in closure
            or "libmusart.so.4" not in closure
            or "libmusart.so.5" in closure
            or not re.search(r"libasio\.so\s+=>\s+/workspace/output/libasio\.so", closure)
        ):
            raise ValueError(
                "ELF closure does not resolve candidate libasio and MUSA 4.x: " + closure[:1200]
            )
        stage = "import"
        # A clean interpreter loads exactly the candidate. Do not initialize or attach to any devices.
        required = (
            "get_rpc_port",
            "initialize",
            "register_memory",
            "unregister_memory",
            "batch_register_memory",
            "batch_unregister_memory",
            "transfer_sync_write",
            "batch_transfer_sync_write",
        )
        optional = ("send_probe", "get_engine")
        initializer = Path("/source/python/mooncake/__init__.py").read_bytes()
        init_sha = hashlib.sha256(initializer).hexdigest()
        if init_sha != "1157d52b8718ac07fbc1a38af57f6943c26e97c6eca87c6b44449bf52bb73b10":
            raise ValueError("Original package initializer identity differs")
        package = work / "import-root" / "mooncake"
        package.mkdir(parents=True)
        (package / "__init__.py").write_bytes(initializer)
        for lib in libraries:
            os.link(export / lib["name"], package / lib["name"])
        code = (
            "import json,sys; from pathlib import Path; root=Path(sys.argv[1]); sys.path.insert(0,str(root)); "
            "import mooncake,mooncake.engine; from mooncake.engine import TransferEngine; "
            "assert Path(mooncake.__file__).samefile(root/'mooncake'/'__init__.py'); "
            "assert Path(mooncake.engine.__file__).samefile(root/'mooncake'/sys.argv[2]); "
            "print('PILOT_METHODS '+json.dumps({n:callable(getattr(TransferEngine,n,None)) for n in sys.argv[3:]}))"
        )
        method_output = run(
            [sys.executable, "-I", "-c", code, str(package.parent), name, *required, *optional],
            capture=True,
            env=env,
        )
        method_lines = [
            line.removeprefix("PILOT_METHODS ")
            for line in method_output.splitlines()
            if line.startswith("PILOT_METHODS ")
        ]
        if len(method_lines) != 1:
            raise ValueError("Missing candidate TransferEngine API receipt")
        methods = json.loads(method_lines[0])
        missing = [key for key in required if methods.get(key) is not True]
        if missing:
            raise ValueError("Missing SGLang TransferEngine methods: " + ", ".join(missing))
        if sum(r["size_bytes"] for r in libraries) > 128 * 1024**2:
            raise ValueError("Combined ELF output exceeds limit")
        header = {
            "ok": True,
            "stage": stage,
            "artifacts": libraries,
            "closure": closure.splitlines()[:100],
            "python": sys.version.split()[0],
            "transfer_engine_methods": methods,
            "package_initializer_sha256": init_sha,
        }
    except Exception as exc:
        tail = b""
        if log.exists():
            with log.open("rb") as stream:
                stream.seek(max(0, log.stat().st_size - 8000))
                tail = stream.read(8000)
        detail = str(exc)
        if isinstance(exc, subprocess.CalledProcessError) and exc.output:
            detail += " " + str(exc.output)[-2000:]
        header = {
            "ok": False,
            "stage": stage,
            "detail": detail[-2200:],
            "log_tail": tail.decode(errors="replace"),
        }
    header["stage_seconds"] = stage_seconds
    header["toolchain"] = toolchain
    if wire_abi is not None:
        header["session_header_abi"] = wire_abi
    sys.stdout.buffer.write(json.dumps(header, separators=(",", ":")).encode() + b"\n")
    if header["ok"]:
        for row in header["artifacts"]:
            with (export / row["name"]).open("rb") as stream:
                shutil.copyfileobj(stream, sys.stdout.buffer)
    sys.stdout.buffer.flush()


if __name__ == "__main__":
    execute()
