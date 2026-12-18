"""Verify fixed DP gateway enrollment, role source installation and engine startup guards."""

import copy
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
import zipfile
from contextlib import ExitStack, nullcontext
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from pilot_infra import pd_site_bundle as bundle
from pilot_infra import pd_site_candidates as candidates
from pilot_infra import pd_site_docker as docker
from pilot_infra import pd_site_gateway_enrollment as gateway
from pilot_infra import pd_site_overlay as overlay
from pilot_infra.pd_attention_dp_sources import (
    ATTENTION_DP_WHEEL,
    attention_dp_candidate_sources,
    attention_dp_sources,
)
from tests.test_distributed_planning import tcp_plan
from tests.test_pd_site_candidates import write_sources
from tests.test_pd_site_docker import candidate_fixture


@pytest.fixture(scope="module")
def exports(tmp_path_factory):
    location = os.environ.get("PILOT_TEST_SGLANG_0517_WHEEL")
    if not location:
        pytest.skip("Set PILOT_TEST_SGLANG_0517_WHEEL to the reviewed upstream wheel")
    directory = tmp_path_factory.mktemp("gateway-archives")
    package = directory / "sglang"
    originals = {**attention_dp_sources("prefill"), **attention_dp_sources("decode")}
    with Path(location).open("rb") as stream:
        assert hashlib.file_digest(stream, "sha256").hexdigest() == ATTENTION_DP_WHEEL
        with zipfile.ZipFile(stream) as wheel:
            write_sources(package, {name: wheel.read("sglang/" + name) for name in originals})
    result = {}
    for protocol in (gateway.PROTOCOL, "attention_dp2_tcp_v1"):
        path = directory / (protocol + ".zip")
        receipt = candidates.export_site_candidates(package, path, dp_protocol=protocol)
        with zipfile.ZipFile(path) as exported:
            members = {name: exported.read(name) for name in exported.namelist()}
        result[protocol] = path, receipt, members
    return package, result


def test_only_formal_role_sources_install_from_the_fixed_wheel(exports, tmp_path):
    _, artifacts = exports
    path, receipt, members = artifacts[gateway.PROTOCOL]
    assert bundle.checked_archive(path, receipt["archive_sha256"]) == members
    manifest = json.loads(members["manifest.json"])
    assert manifest["required_originals"] == {role: attention_dp_sources(role) for role in ("prefill", "decode")}
    assert len(members) == 9 and manifest["files"] == receipt["files"] and manifest["formal_acceptance"] is False
    diagnostic, old, old_members = artifacts["attention_dp2_tcp_v1"]
    with pytest.raises(ValueError, match="no approved site installation"):
        bundle.checked_archive(diagnostic, old["archive_sha256"])
    for defect in ("mixed_connector", "missing_original", "wheel", "mixed_protocol", "member", "other_role"):
        changed = dict(members)
        metadata = copy.deepcopy(manifest)
        name = "prefill/srt/disaggregation/mooncake/conn.py"
        if defect == "mixed_connector":
            changed[name] = old_members[name]
            metadata["files"][name] = old["files"][name]
        elif defect == "missing_original":
            metadata["required_originals"]["decode"].pop("srt/utils/network.py")
        elif defect == "wheel":
            metadata["original_wheel_sha256"] = "0" * 64
        elif defect == "mixed_protocol":
            metadata["pd_aux_protocol"] = "source_rank_v1"
        elif defect == "other_role":
            changed[name] = members[name.replace("prefill/", "decode/")]
        else:
            changed[name] += b"\n"
        changed["manifest.json"] = json.dumps(metadata).encode()
        path = tmp_path / (defect + ".zip")
        path.write_bytes(bundle.archive_bytes(changed))
        with pytest.raises(ValueError):
            bundle.checked_archive(path, hashlib.sha256(path.read_bytes()).hexdigest())


def test_owner_export_and_published_site_enrollment_command(exports, tmp_path, capsys):
    from pilot_host.business_cli import main
    from tests.test_pd_site_candidates import argv

    package, artifacts = exports
    path = tmp_path / "reviewed.zip"
    main([*argv(tmp_path / "unused-owner", package, path), "--dp-protocol", gateway.PROTOCOL])
    assert json.loads(capsys.readouterr().out) == artifacts[gateway.PROTOCOL][1]
    assert path.read_bytes() == artifacts[gateway.PROTOCOL][0].read_bytes()
    runtime = tmp_path / "site.pyz"
    exported = candidates.export_site_runtime(runtime)
    assert "pilot_infra/pd_site_gateway_enrollment.py" in exported["files"]
    result = subprocess.run([sys.executable, "-I", "-S", "-B", str(runtime), "check-fixed-gateway", "--help"],
                            cwd=tmp_path, capture_output=True, text=True, timeout=15)
    assert result.returncode == 0 and "--cmdline-sha256" in result.stdout and "--pid" in result.stdout


@pytest.mark.parametrize("defect", ["valid", "foreign_holder", "changed_generation", "changed_namespace", "wrong_address", "extra_listener", "wrong_command"])
def test_registration_reads_command_and_exact_listener_within_original_process_watch(tmp_path, monkeypatch, defect):
    proc = tmp_path / "proc"
    ns_file = proc / "123/ns/net"
    ns_file.parent.mkdir(parents=True)
    ns_file.write_bytes(b"namespace")
    ns = [ns_file.stat().st_dev, ns_file.stat().st_ino]
    command = proc / "456/cmdline"
    command.parent.mkdir()
    command.write_bytes(b"python3\0fixed-proxy\0")
    pin = hashlib.sha256(command.read_bytes()).hexdigest()
    holder = "a" * 64
    backend = SimpleNamespace(docker=lambda _: json.dumps([{"Id": holder, "State": {"Pid": 123}}]))
    monkeypatch.setattr(gateway, "Path", lambda path: proc if path == "/proc" else Path(path))
    identity = {"container_id": "f" * 64 if defect == "foreign_holder" else holder, "runtime_sha256": "e" * 64}
    def watch(items, ns_id):
        assert items == {"init_pid": 123, "role_pids": [456]} and ns_id == ns
        identities = iter([identity, {**identity, "runtime_sha256": "b" * 64} if defect == "changed_generation" else identity])
        return nullcontext(lambda: next(identities))
    monkeypatch.setattr(gateway, "runtime_watch", watch)
    entry = {"address": "127.0.0.1" if defect == "wrong_address" else "127.0.0.3", "port": 31001, "inode": 9512}
    snapshot = {"net_ns": ns[1] + int(defect == "changed_namespace"), "listeners": [entry]}
    if defect == "extra_listener":
        snapshot["listeners"].append({"address": "127.0.0.1", "port": 31003, "inode": 9632})
    monkeypatch.setattr(gateway, "listen_snapshot", lambda pid: snapshot if pid == 456 else pytest.fail("foreign PID"))
    profile = {"relay_container_id": holder, "recipe": {"peers": [{"role": "decode", "ports": {"api": 31001}}]}}
    if defect == "valid":
        assert gateway.observe(backend, {"role": "prefill"}, profile, holder, 456, pin) == {
            "host_pid": 456, "cmdline_sha256": pin, "runtime_sha256": identity["runtime_sha256"], "netns": ns, "listener": entry}
    else:
        with pytest.raises(ValueError):
            gateway.observe(backend, {"role": "prefill"}, profile, holder, 456, "0" * 64 if defect == "wrong_command" else pin)


@pytest.mark.parametrize("role", ["prefill", "decode"])
def test_readonly_role_mounts_and_real_interpreter_check_all_role_sources(exports, tmp_path, monkeypatch, role):
    _, artifacts = exports
    path, receipt, members = artifacts[gateway.PROTOCOL]
    archive = receipt["archive_sha256"]
    originals = attention_dp_sources(role)
    effective = attention_dp_candidate_sources(role, gateway=True)
    package = (tmp_path / "engine" / "sglang").resolve()
    write_sources(package, {name: (exports[0] / name).read_bytes() for name in originals})
    (package / "__init__.py").write_text("", encoding="ascii")
    (package / "launch_server.py").write_text("print('guard passed')\n", encoding="ascii")
    installed = tmp_path / "installed"
    write_sources(installed, bundle.checked_archive(path, archive))
    monkeypatch.setattr(bundle, "_trusted", lambda *args, **kwargs: None)

    def registered(state, checksum, selected, *, with_pins):
        assert state == tmp_path and selected == role and checksum == archive and with_pins
        table = bundle._installed(installed, checksum)
        pins = {name.split("/", 1)[1]: row["candidate_sha256"] for name, row in table.items() if row["role"] == role}
        return {name: f"/installed/{role}/{name}" for name in pins}, pins

    monkeypatch.setattr(bundle, "verified_sources", registered)
    env = {k: v for k, v in os.environ.items() if not k.startswith("PYTHON")}
    env.update(PYTHONPATH=str(package.parent), PYTHONPYCACHEPREFIX=overlay.CACHE_PREFIX, PYTHONDONTWRITEBYTECODE="1")

    def run(argv):
        return subprocess.run([sys.executable, *argv], env=env, cwd=package.parent, text=True, capture_output=True, timeout=30)

    def inspect(args):
        assert args[-3:-1] == ["-c", overlay.INSPECT] and json.loads(args[-1]) == originals
        result = run(args[-4:])
        assert result.returncode == 0, result.stderr
        report = json.loads(result.stdout)
        assert report["package"] == str(package)
        report["package"] = "/opt/reviewed/sglang"
        return json.dumps(report)

    scope = {"role": role, "image_digest": "sha256:" + "1" * 64}
    profile = {"relay_image_digest": scope["image_digest"], "relay_container_id": "2" * 64, "candidates": {"archive_sha256": archive},
               "recipe": {"pd_dp_protocol": gateway.PROTOCOL, "upstream_sources": originals, "dp_capture_sources": effective}}
    report, material = overlay.prepare(inspect, tmp_path, scope, profile)
    assert report["compatible"] and len(report["files"]) == 17 and material["pins"] == effective
    names = {name for name in originals if effective[name] != originals[name]}
    assert len(names) == 4 and set(material["mounts"]) == {
        f"type=bind,src=/installed/{role}/{name},dst=/opt/reviewed/sglang/{name},readonly,bind-recursive=disabled" for name in names}
    untouched = "srt/utils/network.py"
    previous = (package / untouched).read_bytes()
    (package / untouched).write_bytes(previous + b"\n")
    failed, empty = overlay.prepare(inspect, tmp_path, scope, profile)
    assert not failed["compatible"] and empty is None and failed["files"][untouched]["status"] == "sha256_differs"
    (package / untouched).write_bytes(previous)
    write_sources(package, {name: members[role + "/" + name] for name in names})
    argv = overlay.guard({**material, "package": str(package)}, ["python3", "-m", "sglang.launch_server"])
    result = run(argv[1:])
    assert (result.returncode, result.stdout.strip()) == (0, "guard passed"), result.stderr
    (package / untouched).write_bytes(previous + b"\n")
    failed = run(argv[1:])
    assert failed.returncode and "differ from the reviewed role" in failed.stderr


@pytest.mark.parametrize("case", ["proxy", "init", "different_uid", "denied"])
def test_observer_traverses_only_the_original_gateway_uid_directory(tmp_path, monkeypatch, case):
    processes = [tmp_path / name for name in ("proxy", "init")]
    for i, process in enumerate(processes):
        process.mkdir()
        uid = 65534 if case != "different_uid" and (i == 1 or case != "init") else 301
        (process / "status").write_bytes(b"Uid:\t" + b"\t".join([str(uid).encode()] * 4) + b"\n")
    opened, closed = [], []
    def open_directory(path, flags):
        assert flags == 7
        opened.append(path)
        return 19
    def traverse(name, *, dir_fd):
        assert name == "." and dir_fd == 19
        if case == "denied":
            raise PermissionError("directory search denied")
    monkeypatch.setattr(gateway, "os", SimpleNamespace(O_PATH=1, O_DIRECTORY=2, O_NOFOLLOW=4, open=open_directory,
                                                        stat=traverse, close=closed.append))
    if case in {"denied", "different_uid"}:
        with pytest.raises(PermissionError if case == "denied" else ValueError):
            gateway._check_tap_directory(*processes)
    else:
        gateway._check_tap_directory(*processes)
    assert opened == ([] if case == "different_uid" else [processes[int(case == "init")] / "root/dev/shm"])
    assert closed == ([] if case == "different_uid" else [19])


@pytest.mark.skipif(sys.platform != "linux" or getattr(os, "geteuid", lambda: 1)() != 0,
                    reason="Requires the Linux administrator to install root-owned files and attribute isolated Docker sockets")
def test_linux_role_installation_mounts_and_live_proxy(exports, tmp_path):
    base_image = os.environ.get("PILOT_TEST_MCP_IMAGE")
    if not base_image:
        pytest.skip("Set PILOT_TEST_MCP_IMAGE to the isolated Python fixture image")
    source, artifacts = exports
    archive, receipt, _ = artifacts[gateway.PROTOCOL]
    checksum = receipt["archive_sha256"]
    state = tmp_path / "control"
    state.mkdir(mode=0o700)
    assert bundle.install_candidates(state, archive, checksum)["archive_sha256"] == checksum
    package = tmp_path / "sglang"
    shutil.copytree(source, package)
    (package / "__init__.py").write_text("", encoding="ascii")
    (package / "launch_server.py").write_text(
        "import os\nfrom pathlib import Path\n"
        "mounted = [r.split() for r in Path('/proc/self/mountinfo').read_text().splitlines()]\n"
        "paths = {row[4] for row in mounted if row[4].startswith('/opt/sglang/') and 'ro' in row[5].split(',')}\n"
        "assert paths == set(os.environ['REVIEWED_FILES'].split(','))\nprint('guard passed')\n", encoding="ascii")
    backend = SimpleNamespace(docker=docker._docker)
    with ExitStack() as stack:
        seed = docker._docker(["container", "create", "--network", "none", base_image, "true"])
        stack.callback(docker._docker, ["container", "rm", seed])
        docker._docker(["container", "cp", str(package), seed + ":/opt/sglang"])
        image = docker._docker(["container", "commit", "--change", "ENV PYTHONPATH=/opt", seed])
        stack.callback(docker._docker, ["image", "rm", image])
        for role in ("prefill", "decode"):
            scope = {"task_id": uuid4().hex, "plan_digest": "7" * 64, "server_id": "fixture", "role": role,
                     "executor_epoch": uuid4().hex, "image_digest": image}
            record = {**scope, "claim": uuid4().hex, "deadline": int(time.time()) + 240}
            holder = docker._docker(docker._relay_argv(record))
            stack.callback(docker._docker, ["container", "rm", "--force", holder])
            docker._docker(["container", "start", holder])
            peers = [{"role": "prefill", "ports": {"bootstrap": 31111}}, {"role": "decode", "ports": {"api": 31112}}]
            recipe = {"peers": peers, "pd_dp_protocol": gateway.PROTOCOL, "upstream_sources": attention_dp_sources(role),
                      "dp_capture_sources": attention_dp_candidate_sources(role, gateway=True)}
            profile = {**docker._relay_output({**record, "id": holder}), "recipe": recipe, "candidates": {"archive_sha256": checksum}}
            assert docker._holder(docker._docker, profile, scope, time.time() + 30) == holder
            report, material = overlay.prepare(docker._docker, state, scope, profile)
            assert report["compatible"] and len(report["files"]) == 17
            reviewed = ["/opt/sglang/" + name for name in recipe["upstream_sources"] if recipe["upstream_sources"][name] != material["pins"][name]]
            mount_args = [arg for mount in material["mounts"] for arg in ("--mount", mount)]
            guarded = overlay.guard(material, ["python3", "-m", "sglang.launch_server"])
            assert docker._docker(["run", "--rm", "--network", "none", "--read-only", "--user", "65534:65534",
                                   "--cap-drop", "ALL", "--security-opt", "no-new-privileges", *mount_args,
                                   "--env", "PYTHONPYCACHEPREFIX=" + overlay.CACHE_PREFIX, "--env", "PYTHONDONTWRITEBYTECODE=1",
                                   "--env", "REVIEWED_FILES=" + ",".join(reviewed), "--entrypoint", "python3", image, *guarded[1:]]) == "guard passed"
            address, port = gateway.fixed_listener(role, peers)
            code = "import socket,sys,time;s=socket.socket();s.bind((sys.argv[1],int(sys.argv[2])));s.listen();time.sleep(180)"
            argv = ["python3", "-I", "-S", "-B", "-c", code, address, str(port)]
            cmdline = b"\0".join(a.encode() for a in argv) + b"\0"
            cmd_sha = hashlib.sha256(cmdline).hexdigest()
            docker._docker(["container", "exec", "--detach", holder, *argv])
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                pids = docker._docker(["container", "top", holder, "-eo", "pid"]).splitlines()[1:]
                pid = next((int(p) for p in pids if Path("/proc", p.strip(), "cmdline").read_bytes() == cmdline), None)
                if pid and any(row["port"] == port for row in gateway.listen_snapshot(pid)["listeners"]):
                    break
                time.sleep(.05)
            else:
                pytest.fail("The isolated peer listener did not appear")
            observed = gateway.observe(backend, scope, profile, holder, pid, cmd_sha)
            assert observed["host_pid"] == pid and observed["listener"]["address"] == address and observed["listener"]["inode"] > 0
            profile["dp_fixed_gateway"] = observed
            gateway.check_live(backend, scope, profile, holder)
            init = docker._inspect(docker._docker, "container", holder)["State"]["Pid"]
            for uid in (0, 40001):
                child = os.fork()
                if not child:
                    try:
                        if uid:
                            os.setgroups([])
                            os.setgid(uid)
                            os.setuid(uid)
                        actual = gateway._observe_proxy(init, holder, pid, cmd_sha, (address, port), check_shm=True)
                        code = 0 if not uid and actual == observed else 1
                    except (PermissionError, FileNotFoundError):
                        code = 0 if uid else 2
                    except BaseException:
                        code = 3
                    os._exit(code)
                assert os.waitpid(child, 0) == (child, 0)
            for field in ("netns", "cmdline_sha256", "runtime_sha256", "listener", "host_pid"):
                changed = copy.deepcopy(observed)
                if field == "netns":
                    changed[field][1] += 1
                elif field == "listener":
                    changed[field]["inode"] += 1
                elif field == "host_pid":
                    changed[field] = docker._inspect(docker._docker, "container", holder)["State"]["Pid"]
                else:
                    changed[field] = "0" * 64
                with pytest.raises(docker.AdmissionIssue):
                    gateway.check_live(backend, scope, {**profile, "dp_fixed_gateway": changed}, holder)


@pytest.mark.parametrize("role", ["prefill", "decode"])
def test_formal_site_needs_a_fresh_matching_registration_on_the_reviewed_role(tmp_path, monkeypatch, role):
    from pilot_infra.pd_site_gateway_control import gateway_profile_sha256

    f = candidate_fixture(tmp_path, monkeypatch, role)
    raw = {**tcp_plan(), "pd_dp_protocol": gateway.PROTOCOL}
    for node in raw["nodes"]:
        node["gpu_ids"] = [0, 1]
        node["ports"]["dist_init"] = 31004
    draft = docker.freeze_recipe(raw, role, "/srv/model")
    f.scope["plan_digest"] = draft["plan_digest"]
    f.docker.rows[f.docker.holder]["Config"]["Labels"]["pilot.pd.plan"] = draft["plan_digest"]
    f.profile.update(draft, capture={"root": "/published", "observer_uid": 5001, "writer_gid": 5002})
    docker.worker.atomic(f.approved, f.profile)
    assert draft["purpose"] == gateway.ENROLLMENT and draft["model_launch_authorized"] is False
    assert f.backend._admin_scope(f.scope["task_id"], allow_gateway_enrollment=True)[0] == f.profile
    with pytest.raises(docker.AdmissionIssue):
        f.backend.admit(f.scope, draft["recipe"])
    addr, port = gateway.fixed_listener(role, draft["recipe"]["peers"])
    observed = {"host_pid": 72, "cmdline_sha256": "3" * 64, "runtime_sha256": "4" * 64, "netns": [1, 22],
                "listener": {"address": addr, "port": port, "inode": 181}}

    def observe(backend, scope, profile, holder, pid, command):
        assert backend is f.backend and scope["role"] == role and holder == profile["relay_container_id"]
        assert (pid, command) == (observed["host_pid"], observed["cmdline_sha256"])
        return copy.deepcopy(observed)

    monkeypatch.setattr(gateway, "observe", observe)
    f.docker.rows[f.docker.holder]["State"]["Pid"] = 71
    def proxy(init, holder, pid, command, expected):
        assert init == 71 and holder == f.docker.holder and expected == (addr, port)
        assert (pid, command) == (72, "3" * 64)
        return copy.deepcopy(observed)
    monkeypatch.setattr(gateway, "_observe_proxy", proxy)
    enrollment = gateway.enrollment(f.backend, f.scope["task_id"], 72, "3" * 64, f.deadline)
    assert enrollment["model_launch_authorized"] is False and enrollment["dp_fixed_gateway"] == observed
    pin = enrollment["dp_gateway_profile_sha256"]
    registered = {**f.profile, "dp_fixed_gateway": observed}
    assert pin == gateway_profile_sha256(f.scope, registered)
    assert enrollment["gateway_visibility"] == {**{k: f.profile[k] for k in ("relay_container_id", "relay_command_digest", "relay_image_digest")},
                                                "dp_fixed_gateway": observed, "holder_init_pid": 71, "observer_uid": 5001}
    final = docker.freeze_recipe(raw, role, "/srv/model", dp_gateway_profile_sha256=pin)
    assert final["recipe"] == {**draft["recipe"], "dp_gateway_profile_sha256": pin}
    registered.update(final, purpose="model_deployment", model_launch_authorized=True)
    f.scope["review_digest"] = registered["review_digest"] = "d" * 64
    claim = {**{k: v for k, v in f.scope.items() if k != "run_id"}, "review_digest": "7" * 64,
             "daemon": registered["daemon_id"], "root": str(f.root),
             "gateway_enrollment_recipe_sha256": docker.worker.digest(draft["recipe"]), "phase": "running", "id": f.docker.holder}
    docker.worker.atomic(f.backend._relay_path(f.scope["task_id"]), claim)
    f.originals = attention_dp_sources(role)
    f.report["files"] = {name: ["matched", value] for name, value in f.originals.items()}
    def installed(state, checksum, selected, *, with_pins):
        assert state == f.state and checksum == registered["candidates"]["archive_sha256"] and selected == role and with_pins
        pins = {k: v for k, v in attention_dp_candidate_sources(role, gateway=True).items() if f.originals[k] != v}
        return {name: f"/installed/{role}/{name}" for name in pins}, pins
    monkeypatch.setattr(bundle, "verified_sources", installed)
    docker.worker.atomic(f.approved, registered)
    assert all(f.backend.admit(f.scope, final["recipe"]).values())
    for defect in ("capture", "old_protocol", "originals", "foreign_role", "missing_registration", "stale_pin", "peer", "malformed"):
        changed = copy.deepcopy(registered)
        if defect == "capture":
            del changed["capture"]
        elif defect == "old_protocol":
            changed["recipe"]["pd_dp_protocol"] = "attention_dp2_tcp_v1"
        elif defect == "originals":
            changed["recipe"]["upstream_sources"].pop("srt/utils/network.py")
        elif defect == "foreign_role":
            other = {**f.scope, "role": "decode" if role == "prefill" else "prefill"}
            changed["recipe"]["dp_gateway_profile_sha256"] = gateway_profile_sha256(other, registered)
        elif defect == "missing_registration":
            del changed["dp_fixed_gateway"]
        elif defect == "stale_pin":
            changed["dp_fixed_gateway"]["listener"]["inode"] += 1
        elif defect == "peer":
            changed["recipe"]["peers"][0]["server_id"] = "foreign"
        else:
            changed["dp_fixed_gateway"]["host_pid"] = True
            changed["recipe"]["dp_gateway_profile_sha256"] = gateway_profile_sha256(f.scope, changed)
        docker.worker.atomic(f.approved, changed)
        with pytest.raises(docker.AdmissionIssue):
            f.backend.admit(f.scope, changed["recipe"])
        assert not f.docker.started
    docker.worker.atomic(f.approved, registered)
    for key in ("review_digest", "plan_digest", "server_id", "role", "executor_epoch", "image_digest", "model_digest", "node_identity", "daemon", "root"):
        invalid = {**claim, key: "foreign"}
        if key == "review_digest":
            del invalid["gateway_enrollment_recipe_sha256"]
        docker.worker.atomic(f.backend._relay_path(f.scope["task_id"]), invalid)
        with pytest.raises(ValueError, match="original relay"):
            f.backend.admit(f.scope, final["recipe"])
    docker.worker.atomic(f.backend._relay_path(f.scope["task_id"]), claim)
    changed = copy.deepcopy(registered)
    changed["recipe"]["material"]["commands"][role].append("--foreign")
    docker.worker.atomic(f.approved, changed)
    with pytest.raises(ValueError, match="original relay"):
        f.backend.admit(f.scope, changed["recipe"])
