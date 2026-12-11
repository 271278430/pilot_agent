"""A reused domain interpreter still observes fresh state and rejects writes."""

import json
import os
import subprocess
import sys
from pathlib import Path


def test_worker_reads_fresh_state_and_never_dispatches_mutations(tmp_path):
    project = Path(__file__).resolve().parents[1]
    worker = subprocess.Popen(
        [sys.executable, "-u", "-m", "pilot_host.bridge", str(tmp_path), "--read-worker"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        text=True, encoding="utf-8", env={**os.environ, "PYTHONPATH": str(project / "src")},
    )
    try:
        ready = json.loads(worker.stdout.readline())
        assert ready["type"] == "ready" and ready["pid"] > 0
        def call(identity, operation, role="infra-lead"):
            worker.stdin.write(json.dumps({"id": identity, "request": {"operation": operation,
                "session_id": "fixture-session", "role": role, "arguments": {}}}) + "\n")
            worker.stdin.flush()
            return json.loads(worker.stdout.readline())

        first = call("one", "infra-routing-context")
        assert first["ok"] and first["value"]["cpu_build_executors"] == 0
        local = tmp_path / ".local"
        local.mkdir(exist_ok=True)
        (local / "workbench-profiles.json").write_text('{"profiles":[{"id":"fixture"}]}', encoding="utf-8")
        second = call("two", "infra-routing-context")
        assert second["ok"] and second["value"]["cpu_build_executors"] == 1
        assert call("three", "plan")["ok"] is False
        assert call("four", "view")["value"]["application"] is None
        for operation, field in (("infra-resource-catalog", "servers"), ("infra-asset-catalog", "assets")):
            assert call("denied", operation)["ok"] is False
            assert field in call("catalog", operation, "owner")["value"]
        for operation in ("infra-catalog", "infra-view", "infra-resource-decision", "infra-asset-refresh"):
            assert call("isolated", operation, "owner")["ok"] is False
    finally:
        worker.stdin.close()
        worker.wait(timeout=20)
