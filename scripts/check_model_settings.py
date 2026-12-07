"""Run the model-settings evaluation and publishable-content check."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

if __package__:
    from .full_project_check import run_command, run_with_reports
else:
    from full_project_check import run_command, run_with_reports

ROOT = Path(__file__).resolve().parents[1]


def run_model_checks(report: Path) -> int:
    node = shutil.which("node")
    if not node:
        raise RuntimeError("Node.js is required for the model-settings evaluation")
    report.mkdir(parents=True, exist_ok=False)
    commands = [
        ("lint", [sys.executable, "-m", "ruff", "check", "model_tests", "scripts/check_model_settings.py"]),
        ("node", [node, "--test", "model_tests/model_settings_service.test.mjs", "model_tests/model_settings_ui.test.mjs"]),
        ("python", [sys.executable, "-B", "-m", "pytest", "-v", "--tb=short", "model_tests"]),
        ("publication", [sys.executable, "scripts/check_publication.py"]),
    ]
    results = []
    for name, command in commands:
        results.append(run_command(name, command, report))
        (report / "summary.json").write_text(json.dumps({"stages": results}, indent=2) + "\n", encoding="utf-8")
    passed = all(result["exit_code"] == 0 for result in results)
    (report / "summary.json").write_text(json.dumps({"passed": passed, "stages": results}, indent=2) + "\n", encoding="utf-8")
    print(f"\nOverall: {'passed' if passed else 'failed'}", flush=True)
    return 0 if passed else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, help="New directory for a retained copy of the evaluation logs")
    args = parser.parse_args()
    return run_with_reports(ROOT, "models", args.report_dir, run_model_checks)


if __name__ == "__main__":
    sys.exit(main())
