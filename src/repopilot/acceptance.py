from __future__ import annotations

import subprocess
import uuid
from pathlib import Path

from .environment import Environment
from .models import Acceptance, RunConfig
from .repository import allowed_source, changes, clone, git, snapshot
from .storage import Store, atomic_json, read_json, redact


def verify(run: Path) -> Acceptance:
    config = RunConfig.model_validate(read_json(run / "run.json"))
    report = Acceptance(
        attempt_id=uuid.uuid4().hex, reason="pending", baseline=config.baseline,
        environment=config.environment,
    )
    try:
        report.reason = _check(run, config, report)
    except (OSError, subprocess.SubprocessError, ValueError, RuntimeError) as exc:
        report.reason = "environment_error: " + str(exc)
    report.passed = report.reason == "passed"
    payload = report.model_dump()
    Store(run).event("acceptance_checked", **payload)
    atomic_json(run / "acceptance.json", redact(payload))
    return report


def _check(run: Path, config: RunConfig, report: Acceptance) -> str:
    agent_repo = Path(config.workspace)
    agent_files = snapshot(agent_repo)
    report.changed_files = changes(config.source_hashes, agent_files)
    if git(agent_repo, "rev-parse", "HEAD").stdout.strip() != config.baseline:
        return "baseline_commit_changed"
    if not report.changed_files:
        return "empty_patch"
    if any((agent_repo / p).is_symlink() for p in report.changed_files):
        return "symlink_patch_rejected"
    if any(not allowed_source(p, config.task.source_roots) for p in report.changed_files):
        return "protected_files_modified"

    destination = run / "acceptance-workspaces" / report.attempt_id
    clone(Path(config.task.repo), destination, config.baseline)
    runner = Environment(destination, config.environment, config.task.image)
    try:
        report.baseline_target = runner.execute(config.task.target, config.budget.command_timeout)
        baseline = report.baseline_target
        if baseline["exit_code"] not in (0, 1) or baseline.get("error"):
            return "baseline_test_command_failed"
        if baseline["exit_code"] != 1 or "failed" not in baseline["output"].lower():
            return "baseline_failure_not_reproduced_as_test_assertion"
        patch_path = str((run / "patch.diff").resolve())
        checked = git(destination, "apply", "--check", patch_path, check=False)
        if checked.returncode:
            return "patch_conflict: " + checked.stderr[-2000:]
        git(destination, "apply", patch_path)
        after_patch = snapshot(destination)
        if changes(config.source_hashes, after_patch) != report.changed_files:
            return "patch_does_not_match_agent_workspace"
        current_files = snapshot(agent_repo)
        if current_files != agent_files or any(after_patch.get(p) != current_files.get(p) for p in report.changed_files):
            return "patch_contents_do_not_match_agent_workspace"
        report.target = runner.execute(config.task.target, config.budget.command_timeout)
        report.regression = runner.execute(config.task.regression, config.budget.command_timeout)
        return "passed" if report.target["exit_code"] == report.regression["exit_code"] == 0 else "target_or_regression_failed"
    finally:
        report.image_id = runner.image_id
