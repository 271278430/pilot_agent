"""The complete test entry discovers new scripts and detects a stale catalogue."""

import json
import os
import subprocess
import sys
from pathlib import Path
from textwrap import dedent
from types import SimpleNamespace

import pytest

from scripts import full_project_check
from scripts.business_test_matrix import render
from scripts.full_project_check import (
    ROOT,
    discover,
    node_counts,
    pytest_counts,
    render_catalog,
    run_command,
    run_with_reports,
)
from scripts.pytest_scratch import _remove_run, allocate_pytest_scratch, configure_scratch


def scenario_case(group, workflow=None, outcome="", variant=""):
    entry = f'<property name="pilot_workflow" value="{workflow}"/>' if workflow is not None else ""
    return (f'<testcase classname="tests.acceptance" name="test_{workflow or "support"}{variant}"><properties>'
            f'<property name="pilot_scenario" value="{group}"/>{entry}</properties>{outcome}</testcase>')


@pytest.mark.parametrize(("exit_code", "export"), [(0, False), (1, False), (0, True)])
def test_only_successful_default_validation_outputs_are_disposable(tmp_path, exit_code, export):
    created = []
    def check(report):
        report.mkdir(parents=True, exist_ok=False)
        (report / "summary.json").write_text("{}")
        (report / "pytest.xml").write_text("<testsuites/>")
        (report / "node.log").write_text("fixture")
        created.append(report)
        return exit_code

    destination = tmp_path / "export" if export else None
    assert run_with_reports(tmp_path, "full", destination, check) == exit_code
    assert created[0].is_dir() == (export or exit_code != 0)
    assert not (tmp_path / "reports").exists()
    if export:
        with pytest.raises(FileExistsError):
            run_with_reports(tmp_path, "full", destination, check)


def test_pytest_run_can_only_claim_a_fresh_directory_under_its_own_suite(tmp_path):
    suite = "tests"
    scratch = tmp_path / ".local/tmp" / suite
    existing = allocate_pytest_scratch(tmp_path, suite, None)
    marker = existing / "keep.txt"
    marker.write_text("other active run", encoding="utf-8")
    for target in (scratch, existing, tmp_path / ".local/models", tmp_path / ".local/tmp/model-tests/peer"):
        with pytest.raises(ValueError):
            allocate_pytest_scratch(tmp_path, suite, str(target))
    with pytest.raises(ValueError):
        allocate_pytest_scratch(tmp_path, str(tmp_path / "elsewhere"), None)
    assert marker.read_text(encoding="utf-8") == "other active run"
    chosen = scratch / "chosen"
    assert allocate_pytest_scratch(tmp_path, suite, str(chosen)) == chosen
    assert chosen.is_dir()


def test_mixed_suite_hooks_reuse_one_claim(tmp_path):
    plugins = []
    config = SimpleNamespace(
        stash=pytest.Stash(), option=SimpleNamespace(basetemp=None),
        invocation_params=SimpleNamespace(dir=tmp_path),
        args=["tests/test_pd_workload.py::test_example", "agent_checks", "model_tests"],
        pluginmanager=SimpleNamespace(register=plugins.append),
    )
    for suite in ("tests", "agent-checks", "model-tests"):
        configure_scratch(config, tmp_path, suite)
    target = Path(config.option.basetemp)
    assert target.parent.parent == tmp_path / ".local/tmp/combined-tests"
    assert len(plugins) == 1 and target.parent.is_dir()
    config.option.basetemp = str(tmp_path)
    with pytest.raises(pytest.UsageError, match="replaced"):
        configure_scratch(config, tmp_path, "model-tests")


@pytest.mark.skipif(os.name != "nt", reason="Windows verbatim paths and DOS device names")
def test_windows_cleanup_removes_long_session_paths_and_literal_names(tmp_path):
    root = allocate_pytest_scratch(tmp_path, "tests", None)
    path = str(root)
    literal = Path("\\\\?\\UNC\\" + path[2:] if path.startswith("\\\\") else "\\\\?\\" + path)
    nested = literal / ("session-workspace-" * 8) / ("session-id-" * 9)
    nested.mkdir(parents=True)
    session = nested / "session.v4.jsonl.zstd"
    assert len(str(session)) > 264
    session.write_bytes(b"session")
    (literal / "NUL").write_bytes(b"literal file")
    (literal / "trace. ").write_bytes(b"trailing dot and space")
    _remove_run(root, root.lstat())
    assert not literal.exists()


@pytest.mark.parametrize("result", ["passed", "failed", "explicit"])
def test_real_pytest_scratch_preserves_only_requested_or_failed_sessions(tmp_path, result):
    project = tmp_path / "checkout"
    project.mkdir()
    peer = allocate_pytest_scratch(project, "tests", None)
    (peer / "keep").write_text("in use")
    private = tmp_path / "outside"
    private.mkdir()
    protected = private / "keep"
    protected.write_text("external")
    (project / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
    (project / "conftest.py").write_text(dedent("""
        from pathlib import Path
        import pytest
        from scripts.pytest_scratch import configure_scratch

        @pytest.hookimpl(tryfirst=True)
        def pytest_configure(config):
            configure_scratch(config, Path(__file__).parent, "tests")
    """), encoding="utf-8")
    (project / "test_case.py").write_text(dedent("""
        import os
        import stat
        from pathlib import Path

        def test_case(tmp_path_factory):
            base = tmp_path_factory.getbasetemp()
            (Path(__file__).parent / "location").write_text(str(base), encoding="utf-8")
            fixture = base / ".git" / "objects"
            fixture.mkdir(parents=True)
            blob = fixture / "object"
            blob.write_text("git object")
            blob.chmod(stat.S_IREAD)
            if os.environ["EXPECTED"] == "passed":
                external = Path(os.environ["PROTECTED"])
                external_file = external / "keep"
                os.link(external_file, base / "hardlink")
                external_file.chmod(stat.S_IREAD)
                if os.name == "nt":
                    import _winapi
                    _winapi.CreateJunction(str(external), str(fixture / "linked"))
                else:
                    (fixture / "linked").symlink_to(external, target_is_directory=True)
            assert os.environ["EXPECTED"] != "failed"
    """), encoding="utf-8")
    command = [sys.executable, "-m", "pytest", "-q", "test_case.py"]
    if result == "explicit":
        command.extend(["--basetemp", str(peer.parent / "chosen")])
    env = dict(os.environ, PYTHONPATH=str(ROOT), PYTEST_DISABLE_PLUGIN_AUTOLOAD="1",
               PYTEST_ADDOPTS="", EXPECTED=result, PROTECTED=str(private))
    run = subprocess.run(command, cwd=project, env=env, capture_output=True, text=True, timeout=30)
    assert run.returncode == int(result == "failed"), run.stdout + run.stderr
    base = Path((project / "location").read_text(encoding="utf-8"))
    if result == "passed":
        assert list(peer.parent.iterdir()) == [peer]
        assert protected.read_text() == "external"
        assert not (protected.stat().st_mode & 0o200)
        protected.chmod(0o600)
    else:
        assert (base / ".git/objects/object").read_text() == "git object"
    assert (peer / "keep").read_text() == "in use"


def test_discovery_includes_nested_test_scripts_but_keeps_fixtures_as_support(tmp_path):
    nested = tmp_path / "business"
    nested.mkdir()
    (nested / "test_new.py").write_text("def test_new(): pass\n", encoding="utf-8")
    (nested / "new.test.mjs").write_text("// node test\n", encoding="utf-8")
    (nested / "fixture.py").write_text("# helper\n", encoding="utf-8")
    found = discover(tmp_path)
    assert [p.name for p in found["python"]] == ["test_new.py"]
    assert [p.name for p in found["node"]] == ["new.test.mjs"]
    assert [p.name for p in found["support"]] == ["fixture.py"]


def test_full_check_imports_this_checkout_even_with_a_conflicting_pythonpath(tmp_path, monkeypatch):
    foreign = tmp_path / "foreign" / "pilot_infra"
    foreign.mkdir(parents=True)
    (foreign / "__init__.py").write_text("raise RuntimeError('wrong checkout')\n", encoding="utf-8")
    monkeypatch.setenv("PYTHONPATH", str(foreign.parent))
    result = run_command("source", [sys.executable, "-c", "import pilot_infra; print(pilot_infra.__file__)"], tmp_path)
    assert result["exit_code"] == 0
    assert Path((tmp_path / "source.log").read_text(encoding="utf-8").strip()).resolve() == (
        ROOT / "src" / "pilot_infra" / "__init__.py"
    ).resolve()


def test_catalogue_changes_when_test_scripts_or_definitions_change(tmp_path):
    test = tmp_path / "test_business.py"
    test.write_text("def test_one(): pass\n", encoding="utf-8")
    first = render_catalog(tmp_path)
    test.write_text("def test_one(): pass\ndef test_two(): pass\n", encoding="utf-8")
    second = render_catalog(tmp_path)
    assert "1 个测试定义" in first and "2 个测试定义" in second
    (tmp_path / "new.test.mjs").write_text("// node test\n", encoding="utf-8")
    assert "new.test.mjs" in render_catalog(tmp_path)


def test_catalogue_includes_each_supplemental_suite(tmp_path):
    main, agent, model = (tmp_path / name for name in ("tests", "agent_checks", "model_tests"))
    for directory in (main, agent, model):
        directory.mkdir()
        (directory / "test_sample.py").write_text('"""Suite description."""\ndef test_sample(): pass\n', encoding="utf-8")
        (directory / "sample.test.mjs").write_text("// node test\n", encoding="utf-8")
    result = render_catalog(main, (agent, model))
    assert "../agent_checks/test_sample.py" in result
    assert "../model_tests/sample.test.mjs" in result


@pytest.mark.parametrize(("release", "change", "expected"), [
    (False, "no_git", True), (True, "no_git", False), (True, "stable_dirty", True),
    (True, "dirty_edit", False), (True, "new_commit", False),
])
def test_full_run_keeps_supplemental_pytest_roots_separate(tmp_path, monkeypatch, release, change, expected):
    for name in ("tests", "agent_checks", "model_tests"):
        directory = tmp_path / name
        directory.mkdir()
        (directory / "test_sample.py").write_text("def test_sample(): pass\n", encoding="utf-8")
        (directory / "sample.test.mjs").write_text("// node test\n", encoding="utf-8")
    calls = []
    def git(*args):
        return subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                               "-c", "commit.gpgsign=false", *args], cwd=tmp_path, check=True, capture_output=True)
    source = tmp_path / "tests/test_sample.py"
    if change != "no_git":
        git("init", "-q")
        git("add", ".")
        git("commit", "-qm", "fixture")
        if change in {"stable_dirty", "dirty_edit"}:
            source.write_text("def test_sample(): return 1\n", encoding="utf-8")
    monkeypatch.setattr(full_project_check, "ROOT", tmp_path)
    monkeypatch.setattr(full_project_check, "plugin_files", lambda _: [])
    monkeypatch.setattr(full_project_check.shutil, "which", lambda _: "node")
    def run(stage, command, report):
        calls.append((stage, command))
        if stage == "catalog" and change == "dirty_edit":
            source.write_text("def test_sample(): return 2\n", encoding="utf-8")
        if stage == "catalog" and change == "new_commit":
            git("commit", "--allow-empty", "-qm", "another commit")
        if stage.endswith("node"):
            (report / (stage + ".log")).write_text("# tests 1\n# pass 1\n# fail 0\n# skipped 0\n")
        if junit := next((value.split("=", 1)[1] for value in command if value.startswith("--junitxml=")), None):
            cases = [scenario_case(group, workflow) for group, workflows in full_project_check.SCENARIO_WORKFLOWS.items()
                     for workflow in workflows]
            Path(junit).write_text(f'<testsuite tests="{len(cases)}">{"".join(cases)}</testsuite>')
        return {"stage": stage, "exit_code": 0}
    monkeypatch.setattr(full_project_check, "run_command", run)
    report = tmp_path / "report"
    assert full_project_check.full_run(report, require_scenarios=release) == int(not expected)
    result = json.loads((report / "summary.json").read_text())
    assert result["tests_passed"] and result["passed"] is expected
    assert result["source_verified"] is (change == "stable_dirty")
    assert result["source_status"] == ("unavailable" if change == "no_git" else "unchanged" if change == "stable_dirty" else "changed")
    for name in ("agent_checks", "model_tests"):
        command = dict(calls)[name + "-python"]
        assert str(tmp_path / name) in command
        assert all(str(tmp_path / other) not in command for other in ("tests", "agent_checks", "model_tests") if other != name)
        assert "--test-concurrency=1" in dict(calls)[name + "-node"]


def test_business_matrix_rejects_new_features_and_missing_test_scripts(tmp_path):
    guide = tmp_path / "guide.json"
    mapping = tmp_path / "map.json"
    test_root = tmp_path / "tests"
    test_root.mkdir()
    (test_root / "test_feature.py").write_text("def test_feature(): pass\n", encoding="utf-8")
    guide.write_text(json.dumps({"features": [{"id": "deploy", "title": "部署"}]}), encoding="utf-8")
    mapping.write_text(json.dumps({"deploy": ["test_feature.py"]}), encoding="utf-8")
    assert "部署" in render(guide, mapping, test_root)
    guide.write_text(json.dumps({"features": [{"id": "deploy", "title": "部署"}, {"id": "new", "title": "新增"}]}), encoding="utf-8")
    with pytest.raises(ValueError, match="features and test map differ"):
        render(guide, mapping, test_root)
    guide.write_text(json.dumps({"features": [{"id": "deploy", "title": "部署"}]}), encoding="utf-8")
    mapping.write_text(json.dumps({"deploy": ["removed_test.py"]}), encoding="utf-8")
    with pytest.raises(ValueError, match="missing test scripts"):
        render(guide, mapping, test_root)


def test_junit_summary_keeps_failures_and_skips_out_of_pass_count(tmp_path):
    (tmp_path / "pytest.xml").write_text(
        '<testsuites><testsuite tests="4" failures="1" errors="1" skipped="1"/></testsuites>',
        encoding="utf-8",
    )
    assert pytest_counts(tmp_path) == {"tests": 4, "failures": 1, "errors": 1, "skipped": 1, "passed": 1}


def test_report_identifies_clean_and_modified_checkouts_without_listing_private_paths(tmp_path):
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=tmp_path, stderr=subprocess.DEVNULL, text=True).strip()

    git("init", "-q")
    assert full_project_check.source_revision(tmp_path) is None
    git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-m", "fixture")
    commit = git("rev-parse", "HEAD")
    clean = full_project_check.source_revision(tmp_path)
    assert clean["commit"] == commit and clean["clean"] and len(clean["worktree_sha256"]) == 64
    draft = tmp_path / "draft.local"
    draft.write_text("untracked", encoding="utf-8")
    dirty = full_project_check.source_revision(tmp_path)
    assert dirty["commit"] == commit and not dirty["clean"] and dirty["worktree_sha256"] != clean["worktree_sha256"]
    git("add", "draft.local")
    assert full_project_check.source_revision(tmp_path) == dirty
    draft.write_text("different", encoding="utf-8")
    current = full_project_check.source_revision(tmp_path)
    assert not current["clean"] and current["worktree_sha256"] != dirty["worktree_sha256"]
    assert all(v not in json.dumps(current) for v in ("draft.local", "different", "untracked"))
    cache = tmp_path / "private-cache"
    cache.mkdir()
    (tmp_path / ".git/info/exclude").write_text("private-cache/\n")
    (cache / "result").write_text("sensitive local material")
    assert full_project_check.source_revision(tmp_path) == current
    assert full_project_check.source_revision(cache) is None


@pytest.mark.parametrize(("total", "skipped", "code", "complete", "changed"), [
    (9, 0, 0, True, False), (9, 1, 0, False, False), (0, 0, 0, False, False), (2, 0, 0, False, False),
    (9, 0, 1, False, False), (9, 0, 0, True, True),
])
def test_product_scenarios_require_the_selected_workflows_to_finish(tmp_path, monkeypatch, total, skipped, code, complete, changed):
    monkeypatch.setattr(full_project_check, "SCENARIO_WORKFLOWS", {g: {"primary": range(1, 32)} for g in full_project_check.SCENARIO_WORKFLOWS})
    start = {"commit": "a" * 40, "clean": False, "worktree_sha256": "a" * 64}
    revisions = iter([start, {**start, "worktree_sha256": "e" * 64} if changed else start])
    monkeypatch.setattr(full_project_check, "source_revision", lambda *_: next(revisions))
    def run(stage, command, report):
        assert stage == "scenarios" and command[command.index("-m", 5) + 1] == "pilot_scenario"
        groups = ("resource_selection", "cross_node", "online_optimization")
        cases = "".join(scenario_case(groups[i % 3], "primary", variant=f"[{i}]") for i in range(total))
        (report / "pytest.xml").write_text(f'<testsuite tests="{total}" skipped="{skipped}">{cases}</testsuite>', encoding="utf-8")
        return {"stage": stage, "exit_code": code}

    monkeypatch.setattr(full_project_check, "run_command", run)
    directory = tmp_path / "scenarios"
    assert full_project_check.scenario_run(directory) == int(not complete or changed)
    summary = json.loads((directory / "summary.json").read_text())
    assert summary["tests_passed"] is complete and summary["source_verified"] is (not changed)
    assert summary["passed"] is (complete and not changed) and summary["counts"]["skipped"] == skipped


@pytest.mark.parametrize("prefix", ["#", "ℹ"])
def test_node_summary_parses_tap_and_spec_reporters(tmp_path, prefix):
    log = tmp_path / "node.log"
    log.write_text(f"{prefix} tests 5\n{prefix} pass 3\n{prefix} fail 1\n{prefix} skipped 1\n", encoding="utf-8")
    assert node_counts(log) == {"tests": 5, "pass": 3, "fail": 1, "skipped": 1}


@pytest.mark.parametrize(("group", "outcome", "passed"), [
    ("resource_selection", "", True), ("resource_selection", "<skipped/>", False),
    ("resource_selection", "<error/>", False), ("resource_selection", "<failure/>", False),
    ("misspelled", "", False),
])
def test_full_suite_checks_product_scenarios_without_repeating_their_workloads(tmp_path, monkeypatch, group, outcome, passed):
    monkeypatch.setattr(full_project_check, "SCENARIO_WORKFLOWS", {g: {"primary": range(1, 32)} for g in full_project_check.SCENARIO_WORKFLOWS})
    cases = scenario_case(group, "primary", outcome) + scenario_case("cross_node", "primary") + scenario_case("online_optimization", "primary")
    (tmp_path / "pytest.xml").write_text(f"<testsuite>{cases}<testcase><skipped/></testcase></testsuite>")
    summary = full_project_check.scenario_summary(tmp_path)
    assert summary["counts"]["tests"] == 3 and summary["passed"] is passed
    assert summary["counts"]["passed"] == (2 if outcome else 3)
    assert summary["group_counts"]["online_optimization"]["passed"] == 1
    assert summary["group_counts"]["resource_selection"]["passed"] == int(passed)
    assert summary["group_counts"]["resource_selection"]["skipped"] == int(outcome == "<skipped/>")


@pytest.mark.parametrize("fault", ["none", "missing", "unmarked", "wrong_group", "unknown", "skipped", "duplicate"])
def test_all_groups_must_cover_their_distinct_plan_workflows(tmp_path, fault):
    required = full_project_check.SCENARIO_WORKFLOWS
    selected = "browser_calibration_delivery"
    cases = [scenario_case(g, w) for g, workflows in required.items() for w in workflows if w != selected]
    cases += [scenario_case("resource_selection", "measured_placement_archive", variant=f"[{n}]") for n in range(5)]
    if fault != "missing":
        case = scenario_case("cross_node" if fault == "wrong_group" else "resource_selection",
                             None if fault == "unmarked" else "renamed" if fault == "unknown" else selected,
                             "<skipped/>" if fault == "skipped" else "")
        if fault == "duplicate":
            case = case.replace("</properties>", f'<property name="pilot_workflow" value="{selected}"/></properties>')
        cases.append(case)
    (tmp_path / "pytest.xml").write_text("<testsuite>" + "".join(cases) + "</testsuite>")
    summary = full_project_check.scenario_summary(tmp_path)
    assert all(summary["groups"].values()) and summary["passed"] == (fault == "none")
    assert summary["missing_workflows"] == ([] if fault == "none" else ["resource_selection." + selected])
    assert set(summary["plan_features"]) == {f"{i:02}" for i in range(1, 32)}
    assert summary["plan_features"]["16"]["passed"] == (fault == "none")
    assert bool(summary["invalid_workflow_cases"]) == (fault in {"wrong_group", "unknown", "duplicate"})
    assert summary["workflow_sources"]["resource_selection"]["measured_placement_archive"] == ["tests.acceptance::test_measured_placement_archive"]


@pytest.mark.parametrize(("counts", "complete"), [
    (None, False), ({"tests": 0, "passed": 0, "skipped": 0}, False),
    ({"tests": 4, "pass": 0, "skipped": 4}, False), ({"tests": 3, "passed": 1, "skipped": 1}, False),
    ({"tests": 4, "pass": 3, "skipped": 1, "fail": 1}, False),
    ({"tests": 4, "pass": 3, "skipped": 1}, True), ({"tests": 2, "passed": 2, "skipped": 0}, True),
])
def test_release_requires_complete_measurements_from_every_test_suite(counts, complete):
    assert full_project_check.completed_suite(counts) is complete
