import ast
import base64
import errno
import hashlib
import json
import os
import subprocess
import sys

import pytest

from pilot_infra.fleet_transport import FleetTransport
from pilot_infra.node_argv import NodeArgumentLimit, validate_argv
from pilot_infra.node_docker import REMOTE_WRAPPER
from pilot_infra.pd_node_submission import FIELD, prepare_pd_node


def fixture(a=b"data" * 18000, b=b"more" * 18000):
    return f'''"""Local test of bytes staged by the reviewed node program."""
from __future__ import annotations
import hashlib, json, sys
from pathlib import Path
v=json.load(sys.stdin); code=Path(v['root'])
if v.get('owner') != 'owned' or not code.is_dir():
    raise ValueError('Unreviewed workspace')
(code/'pd_relay.py').write_bytes({a!r})
title = "保留"; (code / 'pd_model_transport_ports.py').write_bytes({b!r})
print(json.dumps({{"owner": v["owner"], "inputs": sorted(v), "argv": sys.argv}}))
'''


def run(source, payload):
    return subprocess.run(
        [sys.executable, "-B", "-c", source],
        input=json.dumps(payload).encode(),
        capture_output=True,
        timeout=15,
    )


def test_real_subprocess_with_windows_or_linux_sized_argv_and_unchanged_stdin(tmp_path):
    source = fixture()
    target = "windows" if os.name == "nt" else "linux"
    with pytest.raises(NodeArgumentLimit):
        validate_argv([sys.executable, "-B", "-c", source], target)
    pr = prepare_pd_node(source, target=target)
    assert len(pr.files) == 2 and len(pr.source.encode()) < 32000
    payload = {"root": str(tmp_path), "owner": "owned"}
    wrapped = pr.payload(payload)
    assert FIELD not in payload
    out = run(pr.source, wrapped)
    assert out.returncode == 0, out.stderr.decode(errors="replace")[:200]
    info = json.loads(out.stdout)
    assert info == {"owner": "owned", "inputs": ["owner", "root"], "argv": ["-c"]}
    assert (tmp_path / "pd_relay.py").read_bytes() == b"data" * 18000
    assert (tmp_path / "pd_model_transport_ports.py").read_bytes() == b"more" * 18000
    assert pr.receipt()["original_sha256"] == hashlib.sha256(source.encode()).hexdigest()
    assert (
        pr.receipt()["staged_files"]["pd_relay.py"]["sha256"]
        == hashlib.sha256((tmp_path / "pd_relay.py").read_bytes()).hexdigest()
    )
    assert prepare_pd_node(source).receipt() == pr.receipt()


def test_restoring_the_frozen_file_bytes_reconstructs_the_entire_reviewed_program():
    source = fixture(b"\x00\xff\n", b"second script")
    submission = prepare_pd_node(source)
    files = dict(submission.files)
    candidate = ast.parse(submission.source)
    defs = [n for n in candidate.body if isinstance(n, ast.FunctionDef)]
    reads = [
        n
        for n in candidate.body
        if isinstance(n, ast.Assign) and ast.unparse(n.targets[0]) == "_pilot_pd_material"
    ]
    assert len(defs) == len(reads) == 1 and defs[0].name == "_pilot_checked_material"
    assert ast.literal_eval(reads[0].value.args[1]) == {
        name: (len(blob), hashlib.sha256(blob).hexdigest()) for name, blob in files.items()
    }
    candidate.body.remove(defs[0])
    candidate.body.remove(reads[0])

    class RestoreBytes(ast.NodeTransformer):
        def visit_Subscript(self, node):
            if isinstance(node.value, ast.Name) and node.value.id == "_pilot_pd_material":
                return ast.Constant(value=files.pop(ast.literal_eval(node.slice)))
            return self.generic_visit(node)

    assert ast.dump(RestoreBytes().visit(candidate)) == ast.dump(ast.parse(source))
    assert not files


@pytest.mark.skipif(
    sys.platform != "linux" or getattr(os, "sysconf", lambda *_: 0)("SC_PAGE_SIZE") != 4096,
    reason="real Linux 4 KiB MAX_ARG_STRLEN boundary",
)
def test_linux_kernel_rejects_original_single_large_argument_before_process_start(tmp_path):
    with pytest.raises(OSError) as error:
        run(fixture(), {"root": str(tmp_path), "owner": "owned"})
    assert error.value.errno == errno.E2BIG and not list(tmp_path.iterdir())


@pytest.mark.skipif(sys.platform != "win32", reason="real Windows CreateProcessW command bound")
def test_windows_rejects_original_and_compacted_job_already_proven_above(tmp_path):
    with pytest.raises(OSError) as error:
        run(fixture(), {"root": str(tmp_path), "owner": "owned"})
    assert error.value.winerror == 206 and not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "fault", ["missing", "wrong_hash", "wrong_length", "invalid_b64", "unexpected", "wrong_owner"]
)
def test_bad_attachment_or_unauthorized_workspace_never_stages_a_file(tmp_path, fault):
    submission = prepare_pd_node(fixture(b"abc", b"def"))
    value = submission.payload({"owner": "owned", "root": str(tmp_path)})
    part = value[FIELD]
    if fault == "missing":
        part.pop("pd_relay.py")
    elif fault == "wrong_hash":
        part["pd_model_transport_ports.py"] = base64.b64encode(b"xyz").decode()
    elif fault == "wrong_length":
        part["pd_relay.py"] = "eA=="
    elif fault == "invalid_b64":
        part["pd_relay.py"] = "@@@@"
    elif fault == "unexpected":
        part["../foreign"] = "eA=="
    else:
        value["owner"] = "other"
    out = run(submission.source, value)
    assert out.returncode != 0 and not list(tmp_path.iterdir())
    with pytest.raises(ValueError):
        submission.payload(value)


def test_linux_uses_utf8_plus_nul_windows_uses_quoted_utf16_and_terminator():
    assert validate_argv(["X" * 131071], "linux")["max_argument_bytes_with_nul"] == 131072
    for arg in ("X" * 131072, "好" * 43691):
        with pytest.raises(NodeArgumentLimit):
            validate_argv([arg], "linux")
    assert validate_argv(["X" * 32766], "windows")["utf16_units"] == 32767
    with pytest.raises(NodeArgumentLimit):
        validate_argv(["X" * 32767], "windows")
    assert (
        validate_argv(["a b", "𐐷", "c \\"], "windows")["utf16_units"]
        == len(subprocess.list2cmdline(["a b", "𐐷", "c \\"]).encode("utf-16-le")) // 2 + 1
    )
    with pytest.raises(ValueError):
        validate_argv(["ok", "x\x00y"], "linux")


def test_only_selected_frozen_bytes_move_and_cleanup_inputs_stay_unchanged():
    cleanup = "import json,sys\nv=json.load(sys.stdin)\nprint(json.dumps(v['owned']))\n"
    fixed = prepare_pd_node(cleanup)
    assert (
        fixed.source == cleanup
        and fixed.files == ()
        and fixed.payload({"owned": 1}) == {"owned": 1}
    )
    for name in ("/absolute", "../outside", "private.key", "unregistered.py"):
        src = f"import json,sys\nv=json.load(sys.stdin)\n(code / {name!r}).write_bytes(b'lit')\n"
        assert prepare_pd_node(src).source == src
    src = fixture(b"x", b"y")
    for bad in (
        src.replace("v=json.load", "w=json.load"),
        src.replace("pd_model_transport_ports.py", "pd_relay.py"),
        src.replace("v=json.load", "_pilot_pd_material=None\nv=json.load"),
    ):
        with pytest.raises(ValueError):
            prepare_pd_node(bad)


def test_uncaptured_large_literals_fail_preflight_and_cannot_open_registered_connection(
    tmp_path, monkeypatch
):
    source = fixture(b"x", b"y") + "unrelated = " + repr("x" * 140000)
    with pytest.raises(NodeArgumentLimit):
        prepare_pd_node(source)
    transport = FleetTransport(tmp_path)

    def forbidden(*args, **kwargs):
        raise AssertionError("Oversize worker reached remote session")

    monkeypatch.setattr(transport.transport, "connect", forbidden)
    with pytest.raises(NodeArgumentLimit):
        transport.exchange(
            {"connection": {"transport": "ssh"}}, ["python3", "-B", "-c", source], {}
        )


def test_fixed_remote_wrapper_reports_kernel_error_without_dumping_command(monkeypatch, capsys):
    import io

    marker = "confidential-input"
    monkeypatch.setattr(
        sys,
        "stdin",
        io.StringIO(
            json.dumps(
                {
                    "command": ["python3", "-c", marker],
                    "payload": {},
                    "docker_mode": "direct",
                    "timeout": 5,
                }
            )
        ),
    )

    def refused(*args, **kwargs):
        raise OSError(errno.E2BIG, "test-only")

    monkeypatch.setattr(subprocess, "run", refused)
    with pytest.raises(SystemExit) as error:
        exec(compile(REMOTE_WRAPPER, "<test registered wrapper>", "exec"), {})
    out = capsys.readouterr()
    assert (
        error.value.code == 126 and out.err == "PILOT_NODE_EXEC_ARG_LIMIT" and marker not in out.err
    )
