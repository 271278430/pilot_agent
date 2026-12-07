"""Prepare the fixed PD node worker's staged file bytes separately from its argv.

Only literal bytes in existing writes to reviewed single-component filenames can move
to the authenticated request. All destination, ownership, admission, cleanup and process
instructions stay in the original node worker.
"""

from __future__ import annotations

import ast
import base64
import hashlib
import inspect
from dataclasses import dataclass

from .node_argv import validate_argv

STAGED_FILES = frozenset(
    {
        "pd_transfer_probe.py",
        "native_fixture_worker.py",
        "transport_load_worker.py",
        "pd_relay.py",
        "pd_peer_data.py",
        "pd_model_transport_ports.py",
        "pd_model_rank_residency.py",
        "peer-sidecar.py",
        "pd_workload_probe.py",
    }
)
FIELD = "_pilot_pd_staged_bytes"
MAX_TOTAL = 1024 * 1024


def _pilot_checked_material(raw, expected):
    """Check every frozen file before the node can enter its staging operation."""
    import base64
    import hashlib

    if type(raw) is not dict or set(raw) != set(expected):
        raise ValueError("Missing or unexpected frozen PD material")
    checked = {}
    for name, (size, sha) in expected.items():
        encoded = raw[name]
        if not isinstance(encoded, str) or len(encoded) != 4 * ((size + 2) // 3):
            raise ValueError("Frozen PD material size mismatch")
        data = base64.b64decode(encoded, validate=True)
        if len(data) != size or hashlib.sha256(data).hexdigest() != sha:
            raise ValueError("Frozen PD material digest mismatch")
        checked[name] = data
    return checked


@dataclass(frozen=True)
class PreparedNodeSubmission:
    source: str
    original_sha256: str
    files: tuple[tuple[str, bytes], ...]

    def payload(self, request):
        if type(request) is not dict or FIELD in request:
            raise ValueError("Unexpected PD node request fields")
        if not self.files:
            return dict(request)
        return {
            **request,
            FIELD: {name: base64.b64encode(data).decode("ascii") for name, data in self.files},
        }

    def receipt(self):
        raw = self.source.encode("utf-8")
        return {
            "original_sha256": self.original_sha256,
            "submitted_sha256": hashlib.sha256(raw).hexdigest(),
            "submitted_utf8_bytes": len(raw),
            "staged_files": {
                name: {"bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()}
                for name, content in self.files
            },
        }


def _input(node):
    return (
        isinstance(node, ast.Assign)
        and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id == "v"
        and isinstance(node.value, ast.Call)
        and not node.value.keywords
        and isinstance(node.value.func, ast.Attribute)
        and isinstance(node.value.func.value, ast.Name)
        and node.value.func.value.id == "json"
        and node.value.func.attr == "load"
        and len(node.value.args) == 1
        and ast.dump(node.value.args[0]) == ast.dump(ast.parse("sys.stdin", mode="eval").body)
    )


def _staged_write(node):
    if (
        not isinstance(node, ast.Call)
        or not isinstance(node.func, ast.Attribute)
        or node.func.attr != "write_bytes"
        or len(node.args) != 1
        or node.keywords
        or not isinstance(node.args[0], ast.Constant)
        or type(node.args[0].value) is not bytes
    ):
        return None
    target = node.func.value
    if (
        isinstance(target, ast.BinOp)
        and isinstance(target.op, ast.Div)
        and isinstance(target.left, ast.Name)
        and target.left.id == "code"
        and isinstance(target.right, ast.Constant)
        and target.right.value in STAGED_FILES
    ):
        return target.right.value, node.args[0]
    return None


def prepare_pd_node(source, *, target="linux"):
    """Compile and preflight reviewed material on the owner, before creating either workspace."""
    if type(source) is not str or not source or len(source.encode("utf-8")) > 2 * 1024**2:
        raise ValueError("Invalid frozen PD node worker source")
    raw = source.encode("utf-8")
    original_sha = hashlib.sha256(raw).hexdigest()
    compile(raw, "<reviewed PD node>", "exec")
    tree = ast.parse(source)
    found = [r for node in ast.walk(tree) if (r := _staged_write(node)) is not None]
    if not found:
        validate_argv(["python3", "-B", "-c", source], target)
        return PreparedNodeSubmission(source, original_sha, ())
    readers = [node for node in tree.body if _input(node)]
    if (
        len(readers) != 1
        or readers[0].col_offset != 0
        or len(found) != len({name for name, _ in found})
        or FIELD in source
        or any(
            isinstance(node, ast.Name)
            and node.id in ("_pilot_pd_material", "_pilot_checked_material")
            or isinstance(node, ast.FunctionDef)
            and node.name == "_pilot_checked_material"
            for node in ast.walk(tree)
        )
    ):
        raise ValueError("Ambiguous frozen PD worker layout")
    reader = readers[0]
    starts = [0]
    for line in raw.splitlines(keepends=True):
        starts.append(starts[-1] + len(line))
    members = tuple(sorted((name, arg.value) for name, arg in found))
    if (
        any(not 0 < len(data) <= 256 * 1024 for _, data in members)
        or sum(len(data) for _, data in members) > MAX_TOTAL
    ):
        raise ValueError("Frozen PD staging material exceeds its byte budget")
    expected = {name: (len(data), hashlib.sha256(data).hexdigest()) for name, data in members}
    edits = [
        (
            starts[reader.lineno - 1],
            starts[reader.lineno - 1],
            (inspect.getsource(_pilot_checked_material) + "\n\n").encode(),
        )
    ]
    after_read = starts[reader.end_lineno - 1] + reader.end_col_offset
    edits.append(
        (
            after_read,
            after_read,
            f";_pilot_pd_material=_pilot_checked_material(v.pop({FIELD!r}),{expected!r})".encode(),
        )
    )
    for name, arg in found:
        begin = starts[arg.lineno - 1] + arg.col_offset
        end = starts[arg.end_lineno - 1] + arg.end_col_offset
        if begin <= after_read:
            raise ValueError("PD material write precedes its validated request")
        edits.append((begin, end, f"_pilot_pd_material[{name!r}]".encode()))
    for begin, end, replacement in sorted(edits, reverse=True):
        raw = raw[:begin] + replacement + raw[end:]
    candidate = raw.decode("utf-8")
    compile(candidate, "<submitted PD node>", "exec")
    validate_argv(["python3", "-B", "-c", candidate], target)
    return PreparedNodeSubmission(candidate, original_sha, members)
