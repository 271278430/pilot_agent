"""Discover and run project, Agent and model-settings regression suites."""

from __future__ import annotations

import argparse
import ast
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import time
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CATALOG = ROOT / "tests" / "FULL_TEST_CATALOG.md"
NODE_PATTERNS = ("*.test.mjs", "*.test.js", "*.test.cjs")
SOURCE_SUFFIXES = {".py", ".mjs", ".js", ".cjs"}
SUPPLEMENTAL_SUITES = ("agent_checks", "model_tests")
SCENARIO_WORKFLOWS = {
    "resource_selection": {
        "agent_scope": (9,), "session_model": (10,), "history_restore": (11, 12),
        "mcp_approval": (13,), "expert_delegation": (13,), "sandbox_ownership": (15,),
        "asset_lifecycle": (18, 24), "knowledge_revalidation": (31,),
        "browser_calibration_delivery": (12, 16, 17, 19, 20, 30),
        "measured_placement_archive": (1, 20, 30), "fleet_pd_adoption": (5, 17, 30),
        "pipeline_capacity_admission": (2, 17, 30), "hybrid_rank_evidence": (1, 2, 3, 6, 7),
        "process_memory_budget": (17, 30), "chunked_prefill_budget": (7, 19, 20),
        "checkpoint_capacity": (17, 18, 30), "recovered_calibration_retry": (14, 17, 24, 31),
    },
    "cross_node": {
        "pd_request_restore": (5, 24), "unequal_tp_restore": (1, 5, 6), "managed_rdma_restore": (5, 6, 24),
        "pd_online_retirement": (5, 25, 26), "ray_worker_restore": (8, 24), "disconnected_recovery": (14, 24),
        "internal_dp_request": (4,), "site_service_handoff": (5, 15, 24),
        "attention_dp_draft": (4, 5, 6), "attention_dp_gateway_request": (4, 5, 6, 15, 24),
    },
    "online_optimization": {
        "tuning_canary_rollback": (19, 21, 22, 28), "ordinary_pd_rollout": (25, 26, 28),
        "operator_fallback": (23,), "pd_cold_standby": (4, 27), "ray_cold_standby": (8, 27),
        "ray_failed_admission": (8, 24, 27), "three_topology_archive": (20, 25, 29, 30),
        "retired_lifecycle_cost": (24, 29), "frozen_business_quality": (20, 21, 22),
        "dispatch_overlap_requirement": (20, 26, 29, 30), "browser_business_quality": (16, 20),
        "prospective_online_goodput": (20, 25, 29, 30),
    },
}
PLAN = ROOT / "docs" / "PLAN.md"


def discover(test_root: Path) -> dict[str, list[Path]]:
    """Discover executable test scripts and their local supporting scripts."""
    sources = sorted(
        (p for p in test_root.rglob("*") if p.is_file() and p.suffix in SOURCE_SUFFIXES),
        key=lambda p: p.as_posix(),
    )
    python = [p for p in sources if p.suffix == ".py" and (p.name.startswith("test_") or p.name.endswith("_test.py"))]
    node = [p for p in sources if any(p.match(pattern) for pattern in NODE_PATTERNS)]
    runnable = set(python + node)
    return {"python": python, "node": node, "support": [p for p in sources if p not in runnable]}


def python_definitions(path: Path) -> tuple[int, str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    count = sum(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith("test_")
        for node in ast.walk(tree)
    )
    description = (ast.get_docstring(tree) or "").splitlines()
    return count, description[0].strip() if description else ""


def render_catalog(test_root: Path, supplemental_roots: tuple[Path, ...] = ()) -> str:
    inventory = discover(test_root)
    lines = [
        "# Pilot 全量测试脚本目录",
        "",
        "此目录由 `python scripts/full_project_check.py --update-catalog` 从现有测试脚本生成。",
        "执行 `python scripts/full_project_check.py` 自动发现并运行全部 Python 和 Node 测试，",
        "同时检查 Ruff、插件语法、使用说明与架构；用 `--check-catalog` 检查目录是否过期。",
        "业务功能与相关脚本的映射见 [业务测试对应表](BUSINESS_TEST_MATRIX.md)。",
        "",
        "直接运行的脚本按现有文件自动发现，辅助脚本供它们调用，不单独当成测试运行。",
        "下方 Python 数字是静态定义数量，参数化后的实际用例数以 pytest 结果为准。",
        "自动化测试中的模拟和条件跳过不等于真实模型、GPU 或远端业务验收。",
        "",
        f"Python 测试脚本：{len(inventory['python'])}；Node 测试脚本：{len(inventory['node'])}；辅助脚本：{len(inventory['support'])}。",
        "",
        "## Python 功能与业务回归",
        "",
    ]
    for path in inventory["python"]:
        count, description = python_definitions(path)
        label = path.relative_to(test_root).as_posix()
        text = f"- [{label}]({label})：{count} 个测试定义"
        if description:
            text += "；" + description.replace("|", "\\|")
        lines.append(text)
    lines.extend(["", "## Node 交互与插件回归", ""])
    for path in inventory["node"]:
        label = path.relative_to(test_root).as_posix()
        lines.append(f"- [{label}]({label})")
    lines.extend(["", "## 测试辅助脚本", ""])
    for path in inventory["support"]:
        label = path.relative_to(test_root).as_posix()
        lines.append(f"- [{label}]({label})")
    for root in supplemental_roots:
        suite = discover(root)
        lines.extend(["", f"## {root.name} 专项检查", ""])
        for kind in ("python", "node", "support"):
            for path in suite[kind]:
                label = path.relative_to(root).as_posix()
                target = Path(os.path.relpath(path, test_root)).as_posix()
                detail = ""
                if kind == "python":
                    count, description = python_definitions(path)
                    detail = f"：{count} 个测试定义" + ("；" + description.replace("|", "\\|") if description else "")
                elif kind == "support":
                    detail = "：辅助脚本"
                lines.append(f"- [{label}]({target}){detail}")
    return "\n".join(lines) + "\n"


def plugin_files(root: Path) -> list[Path]:
    paths = [
        p for directory in (root / "harness/plugin", root / "harness/runtime/plugins")
        for p in directory.rglob("*") if p.is_file() and p.suffix in {".js", ".mjs", ".cjs"}
        and "node_modules" not in p.parts
    ]
    paths.extend((root / "harness/runtime").glob("*.mjs"))
    return sorted(paths, key=lambda p: p.as_posix())


def run_command(name: str, command: list[str], report: Path) -> dict:
    print(f"\n=== {name} ===", flush=True)
    start = time.monotonic()
    log = report / f"{name}.log"
    # A reused virtualenv can contain an editable install of another checkout.
    # All stages and their subprocesses must import this checkout's sources.
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src"), "PYTHONIOENCODING": "utf-8"}
    try:
        with log.open("x", encoding="utf-8", newline="\n") as output:
            proc = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    text=True, encoding="utf-8", errors="replace", bufsize=1, env=env)
            assert proc.stdout is not None
            for line in proc.stdout:
                output.write(line)
                output.flush()
                print(line, end="", flush=True)
            code = proc.wait()
    except OSError as exc:
        code = 127
        print(f"Cannot start {name}: {type(exc).__name__}", flush=True)
    return {"stage": name, "exit_code": code, "seconds": round(time.monotonic() - start, 2), "log": log.name}


def run_with_reports(root: Path, suite: str, requested: Path | None, run) -> int:
    """Keep explicit exports and failed diagnostics. Reclaim ordinary successful runs."""
    if requested is not None:
        report = requested.resolve()
    else:
        scratch = root.resolve() / ".local/tmp/validation"
        if scratch.resolve() != scratch:
            raise ValueError("Validation scratch must be inside this checkout")
        report = scratch / f"{suite}-{uuid.uuid4().hex}"
    # Both runners create this exact directory exclusively. Never reuse prior evidence.
    print(f"Validation output: {report}", flush=True)
    code = run(report)
    if code == 0 and requested is None:
        try:
            if report.resolve() != report:
                raise OSError("Validation directory changed")
            for output in report.iterdir():
                if output.name == "summary.json" or output.suffix in {".xml", ".log"}:
                    output.unlink()
            report.rmdir()
        except OSError:
            print(f"Some validation output remains at {report}", file=sys.stderr)
    return code


def pytest_counts(report: Path, filename: str = "pytest.xml") -> dict | None:
    path = report / filename
    if not path.is_file():
        return None
    tree = ET.parse(path)
    suites = [tree.getroot()] if tree.getroot().tag == "testsuite" else list(tree.getroot().findall("testsuite"))
    totals = {key: sum(int(suite.get(key, "0")) for suite in suites) for key in ("tests", "failures", "errors", "skipped")}
    totals["passed"] = totals["tests"] - totals["failures"] - totals["errors"] - totals["skipped"]
    return totals


def node_counts(log: Path) -> dict | None:
    if not log.is_file():
        return None
    found = dict(re.findall(r"(?m)^(?:#|ℹ)\s+(tests|pass|fail|skipped)\s+(\d+)\s*$", log.read_text(encoding="utf-8")))
    return {key: int(found[key]) for key in ("tests", "pass", "fail", "skipped")} if len(found) == 4 else None


def scenario_summary(report: Path) -> dict:
    counts = dict.fromkeys(("tests", "passed", "failures", "errors", "skipped"), 0)
    group_counts = {name: counts.copy() for name in SCENARIO_WORKFLOWS}
    workflows = {group: {flow: set() for flow in flows} for group, flows in SCENARIO_WORKFLOWS.items()}
    invalid = []
    unsuccessful = set()
    xml = report / "pytest.xml"
    if xml.is_file():
        for case in ET.parse(xml).iter("testcase"):
            markers = case.findall("./properties/property[@name='pilot_scenario']")
            if not markers:
                continue
            counts["tests"] += 1
            status = next((key for tag, key in (("error", "errors"), ("failure", "failures"), ("skipped", "skipped"))
                           if case.find(tag) is not None), "passed")
            counts[status] += 1
            group_name = markers[0].get("value") if len(markers) == 1 else None
            group = group_counts.get(group_name)
            if group is not None:
                group["tests"] += 1
                group[status] += 1
            exits = case.findall("./properties/property[@name='pilot_workflow']")
            if exits:
                source = case.get("classname", "") + "::" + case.get("name", "").partition("[")[0]
                flow = exits[0].get("value") if len(exits) == 1 else None
                if group_name not in workflows or flow not in workflows[group_name] or not all(source.split("::")):
                    invalid.append(source)
                elif status == "passed":
                    workflows[group_name][flow].add(source)
                else:
                    unsuccessful.add((group_name, flow))
    groups = {name: group["tests"] for name, group in group_counts.items()}
    covered = {g: {f: sorted(cases) for f, cases in flows.items()} for g, flows in workflows.items()}
    missing = [f"{g}.{f}" for g, flows in covered.items() for f, cases in flows.items() if not cases]
    titles = dict(re.findall(r"^\| (\d{2}) \| ([^|\n]+?) \|", PLAN.read_text(encoding="utf-8"), flags=re.M))
    features = {key: {"title": title, "workflows": [], "unverified": []} for key, title in titles.items()}
    for group, flows in SCENARIO_WORKFLOWS.items():
        for flow, numbers in flows.items():
            for number in numbers:
                feature = features[f"{number:02}"]
                feature["workflows"].append(f"{group}.{flow}")
                if not covered[group][flow] or (group, flow) in unsuccessful:
                    feature["unverified"].append(f"{group}.{flow}")
    for feature in features.values():
        feature["passed"] = bool(feature["workflows"]) and not feature["unverified"]
    return {"groups": groups, "group_counts": group_counts, "counts": counts, "scope": "local_host_browser_and_simulated_accelerators",
            "workflow_sources": covered, "plan_features": features, "missing_workflows": missing, "invalid_workflow_cases": sorted(set(invalid)),
            "passed": bool(features) and all(f["passed"] for f in features.values()) and not (missing or invalid)
                      and sum(groups.values()) == counts["tests"] == counts["passed"]}


def source_revision(root: Path, report: Path | None = None) -> dict | None:
    root = root.resolve()
    paths = ["--", "."]
    if report is not None and report.resolve().is_relative_to(root):
        paths.append(":(exclude,top,literal)" + report.resolve().relative_to(root).as_posix())

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=root, stderr=subprocess.DEVNULL, timeout=30)

    try:
        if Path(os.fsdecode(git("rev-parse", "--show-toplevel").rstrip(b"\r\n"))).resolve() != root:
            return None
        commit = git("rev-parse", "--verify", "HEAD").strip()
        if not re.fullmatch(b"(?:[a-f0-9]{40}|[a-f0-9]{64})", commit):
            return None
        status = git("status", "--porcelain", "-z", *paths)
        names = git("ls-files", "--cached", "--others", "--exclude-standard", "-z", *paths)
        tree = hashlib.sha256()
        for name in sorted(set(names.split(b"\0")) - {b""}):
            path = root / os.fsdecode(name)
            if not path.parent.resolve().is_relative_to(root):
                return None
            try:
                mode = path.lstat().st_mode
            except (FileNotFoundError, NotADirectoryError):
                continue
            if stat.S_ISLNK(mode):
                kind = b"link"
                content = hashlib.sha256(os.fsencode(os.readlink(path))).digest()
            elif stat.S_ISREG(mode):
                kind = b"executable" if mode & stat.S_IXUSR else b"file"
                with path.open("rb") as stream:
                    content = hashlib.file_digest(stream, "sha256").digest()
            elif stat.S_ISDIR(mode) and path.resolve() == path and not (path / ".git").exists():
                continue
            else:
                return None
            tree.update(kind + b"\0" + name + b"\0" + content)
        if git("rev-parse", "--verify", "HEAD").strip() != commit:
            return None
        return {"commit": commit.decode("ascii"), "clean": not status, "worktree_sha256": tree.hexdigest()}
    except (OSError, subprocess.SubprocessError):
        return None


def validation_outcome(tests_passed, start, finish, *, require_source=False):
    available = start is not None and finish is not None
    verified = available and (start["commit"], start["worktree_sha256"]) == (finish["commit"], finish["worktree_sha256"])
    if available and not verified:
        print("The checkout changed during validation. Rerun to bind the results to one source version.")
    elif require_source and not verified:
        print("The release report could not verify the source checkout.")
    return {"tests_passed": tests_passed, "source_verified": verified,
            "source_status": "unchanged" if verified else "changed" if available else "unavailable",
            "passed": tests_passed and (verified or not available and not require_source)}


def scenario_run(report: Path) -> int:
    source = source_revision(ROOT, report)
    files = [str(path) for path in discover(ROOT / "tests")["python"]
             if "pytest.mark.pilot_scenario" in path.read_text(encoding="utf-8")]
    if not files:
        raise RuntimeError("No marked product scenarios were found")
    report.mkdir(parents=True, exist_ok=False)
    result = run_command("scenarios", [sys.executable, "-B", "-m", "pytest", "-v", "-rs", "--tb=short",
                         "--strict-markers", "-m", "pilot_scenario", *files, f"--junitxml={report / 'pytest.xml'}"], report)
    counts = pytest_counts(report)
    scenarios = scenario_summary(report)
    complete = bool(result["exit_code"] == 0 and scenarios["passed"] and counts == scenarios["counts"])
    finish = source_revision(ROOT, report)
    result.update({**scenarios, "counts": counts, "source_at_start": source, "source_at_finish": finish,
                   **validation_outcome(complete, source, finish)})
    (report / "summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    if counts and counts["skipped"]:
        print("Scenario acceptance is incomplete. See the reported skip reasons and docs/DEVELOPMENT.md.")
    if not all(scenarios["groups"].values()):
        print("Missing scenario groups:", ", ".join(group for group, selected in scenarios["groups"].items() if not selected))
    if scenarios["missing_workflows"]:
        print("Missing scenario workflows:", ", ".join(scenarios["missing_workflows"]))
    return 0 if result["passed"] else 1


def completed_suite(counts):
    if not counts or any(type(value) is not int or value < 0 for value in counts.values()):
        return False
    passed = counts.get("passed", counts.get("pass", 0))
    return (passed > 0 and not any(counts.get(key) for key in ("fail", "failures", "errors"))
            and passed + counts["skipped"] == counts["tests"])


def full_run(report: Path, require_scenarios=False) -> int:
    source = source_revision(ROOT, report)
    inventory = discover(ROOT / "tests")
    if not inventory["python"] or not inventory["node"]:
        raise RuntimeError("Expected both Python and Node test scripts; refusing an incomplete suite")
    supplemental = {name: discover(ROOT / name) for name in SUPPLEMENTAL_SUITES}
    if any(not suite["python"] or not suite["node"] for suite in supplemental.values()):
        raise RuntimeError("Expected Python and Node scripts in each supplemental suite")
    node = shutil.which("node")
    if not node:
        raise RuntimeError("Node.js is required for the complete suite")
    report.mkdir(parents=True, exist_ok=False)
    state = {"source_at_start": source, "test_scripts": {key: len(value) for key, value in inventory.items()},
             "supplemental_test_scripts": {name: {key: len(value) for key, value in suite.items()}
                                           for name, suite in supplemental.items()}, "stages": []}

    def save(result: dict) -> None:
        state["stages"].append(result)
        (report / "summary.json").write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    python = sys.executable
    commands = [
        ("ruff", [python, "-m", "ruff", "check", "."]),
        ("catalog", [python, str(Path(__file__)), "--check-catalog"]),
        ("business-matrix", [python, "scripts/business_test_matrix.py", "--check"]),
        ("directory-readmes", [python, "scripts/update_directory_readmes.py", "--check"]),
        ("doc-links", [python, "scripts/check_doc_links.py"]),
        ("publication", [python, "scripts/check_publication.py"]),
        ("usage-guide", [python, "scripts/update_usage_guide.py", "--check"]),
        ("architecture", [python, "scripts/update_architecture.py", "--check"]),
    ]
    for name, command in commands:
        save(run_command(name, command, report))
    syntax_start = time.monotonic()
    syntax_errors = []
    files = plugin_files(ROOT)
    with (report / "plugin-syntax.log").open("x", encoding="utf-8") as log:
        for path in files:
            result = subprocess.run([node, "--check", str(path)], cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace")
            if result.returncode:
                syntax_errors.append(path.relative_to(ROOT).as_posix())
                log.write(f"{path.relative_to(ROOT)}\n{result.stderr}\n")
        log.write(f"Checked {len(files)} plugin files; failures: {len(syntax_errors)}\n")
    print(f"\n=== plugin-syntax: {len(files)} files, {len(syntax_errors)} failures ===", flush=True)
    save({"stage": "plugin-syntax", "exit_code": int(bool(syntax_errors)), "seconds": round(time.monotonic() - syntax_start, 2), "log": "plugin-syntax.log", "checked": len(files), "failures": syntax_errors})
    # Integration fixtures start native Host processes. Limit concurrent test
    # files so a full local run does not exhaust memory with parallel hosts.
    result = run_command("node", [node, "--test", "--test-concurrency=1", *(str(p) for p in inventory["node"])], report)
    result["counts"] = node_counts(report / "node.log")
    save(result)
    result = run_command("pytest", [python, "-B", "-m", "pytest", "-v", "--tb=short", str(ROOT / "tests"), f"--junitxml={report / 'pytest.xml'}"], report)
    result["counts"] = pytest_counts(report)
    state["scenarios"] = scenario_summary(report)
    save(result)
    # Each Python tree has a different temporary-directory guard, so run it
    # separately instead of loading all conftest.py files in one invocation.
    for name, suite in supplemental.items():
        stage = name + "-node"
        result = run_command(stage, [node, "--test", "--test-concurrency=1", *(str(p) for p in suite["node"])], report)
        result["counts"] = node_counts(report / (stage + ".log"))
        save(result)
        stage = name + "-python"
        junit = stage + ".xml"
        result = run_command(stage, [python, "-B", "-m", "pytest", "-v", "--tb=short", str(ROOT / name),
                                     f"--junitxml={report / junit}"], report)
        result["counts"] = pytest_counts(report, junit)
        save(result)
    state["source_at_finish"] = source_revision(ROOT, report)
    incomplete = [stage["stage"] for stage in state["stages"] if "counts" in stage and not completed_suite(stage["counts"])]
    state["incomplete_test_suites"] = incomplete
    complete = all(stage["exit_code"] == 0 for stage in state["stages"]) and (not require_scenarios or (state["scenarios"]["passed"] and not incomplete))
    state.update(validation_outcome(complete, source, state["source_at_finish"], require_source=require_scenarios))
    if require_scenarios and incomplete:
        print("Incomplete test suite results:", ", ".join(incomplete))
    if require_scenarios and not state["scenarios"]["passed"]:
        print("Required product scenarios are incomplete. See missing_workflows, workflow_sources and group_counts in summary.json.")
    (report / "summary.json").write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"\nOverall: {'passed' if state['passed'] else 'failed'}", flush=True)
    return 0 if state["passed"] else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--list", action="store_true", help="List automatically discovered test scripts")
    action.add_argument("--scenarios", action="store_true", help="Run the cross-module product scenarios and require every selected case to pass")
    action.add_argument("--require-scenarios", action="store_true", help="Run the full suite and require each marked product scenario to pass within it")
    action.add_argument("--update-catalog", action="store_true", help="Regenerate the test catalogue")
    action.add_argument("--check-catalog", action="store_true", help="Fail if the test catalogue is stale")
    parser.add_argument("--report-dir", type=Path, help="New report directory; existing directories are never overwritten")
    args = parser.parse_args()
    if args.scenarios:
        return run_with_reports(ROOT, "scenarios", args.report_dir, scenario_run)
    if args.list:
        listed = {key: [p.relative_to(ROOT).as_posix() for p in paths]
                  for key, paths in discover(ROOT / "tests").items()}
        listed["supplemental"] = {
            name: {key: [p.relative_to(ROOT).as_posix() for p in paths]
                   for key, paths in discover(ROOT / name).items()}
            for name in SUPPLEMENTAL_SUITES}
        print(json.dumps(listed, ensure_ascii=False, indent=2))
        return 0
    if args.update_catalog or args.check_catalog:
        generated = render_catalog(ROOT / "tests", tuple(ROOT / name for name in SUPPLEMENTAL_SUITES))
        if args.update_catalog:
            CATALOG.write_text(generated, encoding="utf-8")
            print(f"Updated {CATALOG.relative_to(ROOT)}")
            return 0
        if not CATALOG.is_file() or CATALOG.read_text(encoding="utf-8") != generated:
            print("Test catalogue is stale; run --update-catalog", file=sys.stderr)
            return 1
        print("Test catalogue matches current scripts")
        return 0
    return run_with_reports(ROOT, "full", args.report_dir, lambda report: full_run(report, require_scenarios=args.require_scenarios))


if __name__ == "__main__":
    sys.exit(main())
