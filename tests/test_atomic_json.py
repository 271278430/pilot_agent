import json
import os
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from pilot_core import execution_sandbox
from repopilot import storage


@pytest.mark.parametrize("writer", [storage.atomic_json, execution_sandbox.atomic])
def test_atomic_write_in_deep_directory_keeps_only_the_final_document(tmp_path, writer):
    directory = tmp_path / ("d" * max(1, 239 - len(str(tmp_path))))
    directory.mkdir()
    path = directory / "result.json"
    writer(path, {"revision": 1})
    writer(path, {"revision": 2})
    assert storage.read_json(path) == {"revision": 2}
    assert list(directory.iterdir()) == [path]


@pytest.mark.skipif(os.name != "nt", reason="Windows file-sharing semantics")
@pytest.mark.parametrize("writer", [storage.atomic_json, execution_sandbox.atomic])
def test_atomic_json_retries_while_destination_is_open(tmp_path, monkeypatch, writer):
    path = tmp_path / "budget-policy.json"
    path.write_text('{"revision": 1}', encoding="utf-8")
    blocked = threading.Event()
    original_replace = os.replace

    def observed_replace(source, destination):
        try:
            return original_replace(source, destination)
        except PermissionError:
            blocked.set()
            raise

    monkeypatch.setattr(storage.os, "replace", observed_replace)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with path.open(encoding="utf-8"):
            future = pool.submit(writer, path, {"revision": 2})
            assert blocked.wait(timeout=2), "the open file should block replacement on Windows"
        future.result(timeout=3)
    assert json.loads(path.read_text(encoding="utf-8")) == {"revision": 2}
    assert list(tmp_path.glob("*.tmp")) == []


@pytest.mark.skipif(os.name != "nt", reason="Windows file-sharing semantics")
def test_atomic_json_fails_if_windows_reader_keeps_file_locked(tmp_path):
    path = tmp_path / "budget-policy.json"
    path.write_text('{"revision": 1}', encoding="utf-8")
    with path.open(encoding="utf-8"):
        with pytest.raises(PermissionError):
            storage.atomic_json(path, {"revision": 2})
    assert json.loads(path.read_text(encoding="utf-8")) == {"revision": 1}
    assert list(tmp_path.glob("*.tmp")) == []


def test_atomic_json_reports_permanent_errors_and_removes_temporary_file(tmp_path, monkeypatch):
    path = tmp_path / "budget-policy.json"
    path.write_text('{"revision": 1}', encoding="utf-8")

    def deny_replace(*_):
        raise PermissionError("denied")

    monkeypatch.setattr(storage.os, "replace", deny_replace)
    with pytest.raises(PermissionError, match="denied"):
        storage.atomic_json(path, {"revision": 2})
    assert json.loads(path.read_text(encoding="utf-8")) == {"revision": 1}
    assert list(tmp_path.glob("*.tmp")) == []
