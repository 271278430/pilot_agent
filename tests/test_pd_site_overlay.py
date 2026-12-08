"""Run the same candidate source guard as the engine against real Python import resolution."""

import hashlib
import json
import os
import py_compile
import subprocess
import sys

import pytest

from pilot_infra import pd_site_overlay as overlay


def test_interpreter_loads_mounted_source_even_with_valid_old_bytecode(tmp_path):
    package = (tmp_path / "sglang").resolve()
    module = package / "srt" / "component.py"
    module.parent.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    (package / "launch_server.py").write_text("from sglang.srt.component import value\nprint(value)\n", encoding="ascii")
    module.write_bytes(b"value='old'")
    stamp = module.stat()
    py_compile.compile(str(module), doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP)
    code = b"value='new'"
    module.write_bytes(code)
    os.utime(module, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    env = {k: v for k, v in os.environ.items() if not k.startswith("PYTHON")}
    env["PYTHONPATH"] = str(tmp_path)
    def run(args):
        return subprocess.run([sys.executable, *args], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=15)
    assert run(["-B", "-m", "sglang.launch_server"]).stdout.strip() == "old"
    env.update(PYTHONDONTWRITEBYTECODE="1", PYTHONPYCACHEPREFIX=overlay.CACHE_PREFIX)
    pins = {"srt/component.py": hashlib.sha256(code).hexdigest()}
    check = json.loads(run(["-B", "-c", overlay.INSPECT, json.dumps(pins)]).stdout)
    assert check == {"package": str(package), "files": {"srt/component.py": ["matched", pins["srt/component.py"]]}}
    args = overlay.guard({"pins": pins, "package": str(package)}, ["python3", "-m", "sglang.launch_server"])
    proc = run(args[1:])
    assert (proc.returncode, proc.stdout.strip()) == (0, "new"), proc.stderr
    module.write_bytes(b"value='bad'")
    proc = run(args[1:])
    assert proc.returncode and not proc.stdout and "differ from the reviewed role" in proc.stderr


@pytest.mark.parametrize("path", ["/proc/fd/sglang", "/tmp/packages/sglang", "/opt/x/../sglang",
                                  "//usr/lib/sglang", "/opt/pkg,src=/sglang", "/model/cache/sglang", "sglang"])
def test_image_cannot_redirect_a_candidate_mount(path):
    with pytest.raises(ValueError):
        overlay._package_path(path)
