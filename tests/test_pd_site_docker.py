"""Exercise the PD Docker lifecycle against daemon-shaped responses without taking a GPU."""

import copy
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import pd_site_docker as site
from pilot_infra.pd_site_adapter import PDSiteAdapter
from pilot_infra.pd_site_control import PDSiteControl
from pilot_infra.pd_site_protocol import PROTOCOL
from tests.test_distributed_planning import plan


class Daemon:
    """Only the Docker CLI operations issued by the backend; inspection uses Docker's JSON names."""

    def __init__(self, profile):
        self.profile = profile
        self.holder = profile["relay_container_id"]
        self.rows = {}
        self.started, self.removed = [], []
        self.id = profile["daemon_id"]
        self.modify = lambda row: None
        self.fail = ""
        self.expire_on_rm = False

    def relay(self, scope):
        labels = {"relay": "task_id", "plan": "plan_digest", "node": "server_id", "role": "role", "epoch": "executor_epoch"}
        self.rows[self.holder] = {
            "Id": self.holder, "Image": self.profile["relay_image_digest"], "Name": "/relay",
            "HostConfig": {"NetworkMode": "none", "ReadonlyRootfs": True, "Privileged": False, "AutoRemove": True,
                           "IpcMode": "private", "CapDrop": ["ALL"], "SecurityOpt": ["no-new-privileges"],
                           "RestartPolicy": {"Name": "no"}},
            "Config": {"User": "2001:2001", "Entrypoint": ["python3"],
                       "Cmd": ["-c", site.worker.LEASE_SUPERVISOR, str(time.time()+7200), "site-relay"],
                       "Labels": {"pilot.pd."+label: scope[field] for label, field in labels.items()}},
            "State": {"Running": True}, "Mounts": [],
        }

    def __call__(self, args):
        if args[:1] == ["info"]:
            return self.id
        if args[:2] == ["image", "inspect"]:
            return json.dumps([{"Id": args[2], "Os": "linux", "Config": {"Env": ["LANG=C"]}}])
        if args[:2] == ["container", "inspect"]:
            if args[2] == "--format":
                return "\n".join(i+" "+self.rows[i]["HostConfig"]["NetworkMode"] for i in args[4:])
            return json.dumps([self.rows[args[2]]])
        if args[:2] == ["container", "ls"]:
            rows = list(self.rows.values())
            for value in args[5::2]:
                key, term = value.split("=", 1)
                if key == "name":
                    rows = [r for r in rows if r["Name"] == term.strip("^$")]
                elif key == "label":
                    label, wanted = term.split("=", 1)
                    rows = [r for r in rows if r["Config"]["Labels"].get(label) == wanted]
                elif key == "id":
                    rows = [r for r in rows if r["Id"] == term]
                else:
                    raise AssertionError(key)
            return "\n".join(r["Id"] for r in rows)
        if args[:2] == ["container", "rm"]:
            ident = args[-1]
            if ident == self.holder:
                raise AssertionError("Tried to remove the preexisting relay")
            del self.rows[ident]
            self.removed.append(ident)
            if self.expire_on_rm:
                raise ValueError("Container auto-removed before rm completed")
            return ident
        if args[:2] == ["container", "start"]:
            self.started.append(args[-1])
            self.rows[args[-1]]["State"] = {"Running": True}
            if self.fail == "after-start":
                raise ValueError("Lost start response")
            return args[-1]
        assert args[:2] == ["container", "create"]
        if self.fail == "before-create":
            raise ValueError("Daemon request is still in flight")
        image = self.profile["image_digest"]
        end = args.index(image)
        def values(key):
            return [args[i+1] for i in range(2, end) if args[i] == key]
        def one(key):
            value, = values(key)
            return value
        ident = format(len(self.rows)+8, "064x")
        mounts = []
        for entry in values("--mount"):
            opts = dict(part.partition("=")[::2] for part in entry.split(","))
            mounts.append({"Type": "bind", "Source": opts["src"], "Target": opts["dst"], "ReadOnly": "readonly" in opts,
                           "BindOptions": {"ReadOnlyForceRecursive": opts.get("bind-recursive") == "readonly",
                                           "Propagation": opts.get("bind-propagation"),
                                           "NonRecursive": opts.get("bind-recursive") == "disabled"}})
        row = {"Id": ident, "Name": "/" + one("--name"), "Image": image, "State": {"Running": False, "Status": "created"},
               "Config": {"User": one("--user"), "Labels": dict(v.split("=", 1) for v in values("--label")),
                          "Entrypoint": [one("--entrypoint")], "Cmd": args[end+1:], "Env": ["LANG=C", *values("--env")],
                          "Healthcheck": {"Test": ["NONE"]} if "--no-healthcheck" in args else {}},
               "HostConfig": {"Privileged": False, "AutoRemove": "--rm" in args, "ReadonlyRootfs": "--read-only" in args,
                              "CapDrop": values("--cap-drop"), "SecurityOpt": values("--security-opt"),
                              "RestartPolicy": {"Name": "no"}, "IpcMode": one("--ipc"), "Runtime": one("--runtime"),
                              "NetworkMode": one("--network"), "LogConfig": {"Type": one("--log-driver")},
                              "Devices": [dict(zip(("PathOnHost", "PathInContainer", "CgroupPermissions"), v.split(":"), strict=True))
                                          for v in values("--device")], "GroupAdd": values("--group-add"), "Mounts": mounts,
                              "PidsLimit": int(one("--pids-limit")), "NanoCpus": round(float(one("--cpus")) * 1e9),
                              "Memory": int(one("--memory")), "MemorySwap": int(one("--memory-swap")),
                              "ShmSize": int(one("--shm-size")), "Tmpfs": dict(v.split(":", 1) for v in values("--tmpfs"))}}
        for ulimit in values("--ulimit"):
            key, bounds = ulimit.split("=")
            soft, hard = map(int, bounds.split(":"))
            row["HostConfig"].setdefault("Ulimits", []).append({"Name": key, "Soft": soft, "Hard": hard})
        self.modify(row)
        self.rows[ident] = row
        if self.fail == "after-create":
            raise ValueError("Lost create response")
        return ident


def fixture(tmp_path, monkeypatch, role="prefill"):
    source = plan()
    source["pd_transport"] = "ssh_tcp"
    for node in source["nodes"]:
        node["rdma_device"] = None
    package = site.freeze_recipe(source, role, "/srv/model")
    recipe = package["recipe"]
    scope = {"task_id": "1"*32, "run_id": "2"*32, "executor_epoch": "3"*32, "model_digest": "4"*64,
             "image_digest": "sha256:"+"5"*64, "node_identity": "6"*64, "review_digest": "7"*64,
             "plan_digest": package["plan_digest"], "server_id": recipe["node"]["server_id"], "role": role}
    root = (tmp_path / "fleet").resolve()
    model = (tmp_path / "model").resolve()
    root.mkdir()
    model.mkdir()
    (model / "config.json").write_text("{}")
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    approved = state / "docker-approved" / (scope["task_id"] + ".json")
    profile = {**{k: v for k, v in scope.items() if k != "run_id"}, **package,
               "schema": 1, "model_path": "/srv/model", "model_tree_digest": site._tree_digest(model),
               "executor_root": "/srv/fleet", "relay_container_id": "8"*64, "relay_image_digest": "sha256:"+"9"*64,
               "relay_command_digest": site.worker.digest(["site-relay"]), "daemon_id": "daemon-a", "pid_limit": 128,
               "device_templates": ["/dev/musa{index}"], "shared_devices": []}
    site.worker.atomic(approved, profile)
    real_path = site._local_path
    paths = {"/srv/model": model, "/srv/fleet": root, str(root): root}
    monkeypatch.setattr(site, "_local_path", lambda path: paths[path] if path in paths else real_path(path))
    monkeypatch.setattr(site, "_node_lock", lambda *args: nullcontext())
    monkeypatch.setattr(site, "_hardware_identity", lambda: scope["node_identity"])
    monkeypatch.setattr(site.worker, "musa_capacity", lambda: ({0: 20000, 1: 20000}, set()))
    monkeypatch.setattr(site.worker, "musa_device_bindings",
                        lambda ids, *_: {"devices": [f"/dev/musa{ids[0]}"], "groups": [37], "visible_ids": ["0"]})
    docker = Daemon(profile)
    docker.relay(scope)
    backend = site.PDSiteDocker(state)
    backend.docker = docker
    return SimpleNamespace(scope=scope, recipe=recipe, profile=profile, approved=approved, docker=docker,
                           root=root, state=state, model=model, backend=backend, deadline=time.time()+120)


def launch(f):
    return f.backend.launch(f.scope, f.recipe, "a"*64, f.deadline)


def test_registered_recipe_can_be_checked_without_host_packages(tmp_path, monkeypatch):
    f = fixture(tmp_path, monkeypatch, "decode")
    script = """
import json,sys
sys.path.insert(0,sys.argv[1])
from pilot_infra import pd_site_docker as site
scope, recipe = json.load(sys.stdin)
site._hardware_identity = lambda: scope["node_identity"]
assert site.PDSiteDocker(sys.argv[2])._approval(scope, recipe)[2] == recipe
assert not {"pydantic", "dotenv"} & sys.modules.keys()
"""
    result = subprocess.run([sys.executable, "-I", "-S", "-c", script, str(Path(site.__file__).resolve().parents[1]), str(f.state)],
                            input=json.dumps([f.scope, f.recipe]), capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr


def test_node_identity_requires_the_privileged_measurement_from_this_machine_and_boot(tmp_path, monkeypatch):
    def denied():
        raise PermissionError("restricted DMI")
    monkeypatch.setattr(site, "_hardware_identity", denied)
    proof = {"schema": 1, "node_identity": "d"*64, "machine_sha256": "a"*64, "boot_id": "original-boot"}
    def read(path, *, root_owned):
        assert path == tmp_path / "node-attestation.json" and root_owned
        return proof
    monkeypatch.setattr(site, "_read", read)
    monkeypatch.setattr(site.worker, "identity", lambda: "a"*64)
    monkeypatch.setattr(site.worker, "boot", lambda: "original-boot")
    site._verify_node(tmp_path, "d"*64)
    with pytest.raises(ValueError, match="physical node"):
        site._verify_node(tmp_path, "1"*64)
    proof["machine_sha256"] = "b"*64
    with pytest.raises(ValueError, match="attestation"):
        site._verify_node(tmp_path, "d"*64)
    proof.update(machine_sha256="a"*64, boot_id="previous-boot")
    with pytest.raises(ValueError, match="attestation"):
        site._verify_node(tmp_path, "d"*64)


@pytest.mark.parametrize("role", ["prefill", "decode"])
def test_owner_enrollment_matches_adapter_and_scoped_docker_lifecycle(tmp_path, monkeypatch, role):
    f = fixture(tmp_path, monkeypatch, role)
    values = PDSiteAdapter._inputs(f.profile["plan"], f.recipe["node"], {"model_path": "/srv/model"})
    assert {k: f.recipe[k] for k in values} == values
    control = PDSiteControl(f.state, f.backend, initialize=True)
    def call(action, body):
        scope = {k: v for k, v in f.scope.items() if k != "run_id" or action != "admit"}
        return control.handle({"protocol": PROTOCOL, "action": action, "scope": scope, "body": body,
                               "nonce": "a"*32, "expires_at": time.time()+45})
    assert call("admit", f.recipe) == dict.fromkeys(site.ADMISSION, True)
    body = {**f.recipe, "baseline_sha256": "a"*64, "lease_deadline": f.deadline}
    assert call("launch", body) == call("launch", body) == {"submitted": True, "baseline_sha256": "a"*64}
    assert len(f.docker.started) == (2 if role == "prefill" else 1)
    rows = [f.docker.rows[ident] for ident in f.docker.started]
    assert sum(row["HostConfig"]["Memory"] for row in rows) == int(f.recipe["node"]["limits"]["memory_gib"]*1024**3)
    assert sum(row["HostConfig"]["NanoCpus"] for row in rows) == f.recipe["node"]["limits"]["cpu_cores"]*10**9
    for row in rows:
        component = row["Config"]["Labels"]["pilot.pd.component"]
        assert ("SGLANG_MOONCAKE_SEND_AUX_TCP=1" in row["Config"]["Env"]) == (component != "router")
        assert row["HostConfig"]["NetworkMode"] == "container:"+f.docker.holder
        assert row["Config"]["Cmd"] == ["-c", site.worker.LEASE_SUPERVISOR, str(f.deadline),
                                        *f.recipe["material"]["commands"][component]]
        assert [m["Target"] for m in row["HostConfig"]["Mounts"]] == ([] if component == "router" else ["/model"])
    assert call("fence", {}) == {"fenced": True}
    assert call("settle", {}) == {"fenced": True, "restored": True, "submitted": True, "baseline_sha256": "a"*64}
    assert not list((f.root / "locks").glob("*.json")) and set(f.docker.rows) == {f.docker.holder}


def test_old_auxiliary_recipe_can_be_settled_but_requires_a_new_review_to_launch(tmp_path, monkeypatch):
    f = fixture(tmp_path, monkeypatch)
    assert launch(f)
    del f.recipe["material"]["environment"]["prefill"]["SGLANG_MOONCAKE_SEND_AUX_TCP"]
    site.worker.atomic(f.approved, f.profile)
    with pytest.raises(ValueError, match="TCP auxiliary"):
        f.backend.admit(f.scope, f.recipe)
    assert f.backend.fence(f.scope) and f.backend.settle(f.scope)
    assert set(f.docker.rows) == {f.docker.holder}


@pytest.mark.parametrize("change", ["recipe", "epoch", "review", "model", "daemon", "busy", "locked", "relay", "expired", "absent", "qualification", "dp_plan", "dp_recipe"])
def test_original_approval_and_resources_required_before_create(tmp_path, monkeypatch, change):
    f = fixture(tmp_path, monkeypatch)
    if change == "recipe":
        f.recipe["material"]["environment"]["prefill"]["BAD"] = "1"
    elif change == "epoch":
        f.scope["executor_epoch"] = "e"*32
    elif change == "review":
        f.scope["review_digest"] = "e"*64
    elif change == "model":
        (f.model / "new-shard").write_text("changed")
    elif change == "daemon":
        f.docker.id = "other"
    elif change == "busy":
        monkeypatch.setattr(site.worker, "musa_capacity", lambda: ({0: 20000}, {0}))
    elif change == "locked":
        site.worker.atomic(f.root / "locks" / "musa-0.json", {"task_id": "another"})
    elif change == "relay":
        f.docker.rows[f.docker.holder]["HostConfig"]["Privileged"] = True
    elif change == "expired":
        f.deadline = time.time()-1
    elif change == "absent":
        f.approved.unlink()
    elif change == "qualification":
        site.worker.atomic(f.approved, {**f.profile, "purpose": "rdma_runtime_qualification"})
    elif change in {"dp_plan", "dp_recipe"}:
        f.profile["plan" if change == "dp_plan" else "recipe"]["pd_dp_protocol"] = "attention_dp2_tcp_v1"
        f.scope["plan_digest"] = f.profile["plan_digest"] = site.worker.digest(f.profile["plan"])
        site.worker.atomic(f.approved, f.profile)
    with pytest.raises((ValueError, FileNotFoundError)):
        launch(f)
    assert not f.docker.started and set(f.docker.rows) == {f.docker.holder}


@pytest.mark.parametrize("field,value", [("Privileged", True), ("CapAdd", ["SYS_ADMIN"]), ("Memory", 4096),
                                         ("Devices", []), ("NetworkMode", "host"), ("Mounts", []), ("VolumesFrom", ["foreign"])])
def test_altered_daemon_sandbox_is_never_started_and_original_can_be_removed(tmp_path, monkeypatch, field, value):
    f = fixture(tmp_path, monkeypatch, "decode")
    f.docker.modify = lambda row: row["HostConfig"].update({field: value})
    with pytest.raises(ValueError, match="sandbox"):
        launch(f)
    assert not f.docker.started
    assert f.backend.fence(f.scope) and f.backend.settle(f.scope)
    assert set(f.docker.rows) == {f.docker.holder}


@pytest.mark.parametrize("phase", ["after-create", "after-start", "before-create"])
def test_unknown_operations_are_not_replayed_and_only_confirmed_resources_are_settled(tmp_path, monkeypatch, phase):
    f = fixture(tmp_path, monkeypatch, "decode")
    f.docker.fail = phase
    with pytest.raises(ValueError):
        launch(f)
    with pytest.raises(ValueError, match="already claimed"):
        launch(f)
    if phase == "before-create":
        with pytest.raises(ValueError, match="uncertain"):
            f.backend.fence(f.scope)
        assert (f.root / "locks" / "musa-1.json").is_file()
    else:
        assert f.backend.fence(f.scope)
        assert f.backend.settle(f.scope)
        assert set(f.docker.rows) == {f.docker.holder} and not (f.root / "locks" / "musa-1.json").exists()


def test_partially_started_prefill_removes_original_components_and_leaves_the_relay(tmp_path, monkeypatch):
    f = fixture(tmp_path, monkeypatch)
    def change_router(row):
        if row["Config"]["Labels"]["pilot.pd.component"] == "router":
            row["Config"]["Cmd"].append("--unapproved")
    f.docker.modify = change_router
    with pytest.raises(ValueError, match="sandbox"):
        launch(f)
    assert len(f.docker.started) == 1
    assert f.backend.fence(f.scope) and f.backend.settle(f.scope)
    assert len(f.docker.removed) == 2 and set(f.docker.rows) == {f.docker.holder}


def test_recovery_checks_original_id_and_labels_after_rename_and_replacement(tmp_path, monkeypatch):
    f = fixture(tmp_path, monkeypatch, "decode")
    assert launch(f) and f.backend.fence(f.scope)
    ident, = f.docker.started
    original = f.docker.rows[ident]
    name = original["Name"]
    original["Name"] = "/renamed"
    with pytest.raises(ValueError, match="identity"):
        f.backend.settle(f.scope)
    foreign_id = "e"*64
    f.docker.rows[foreign_id] = {**copy.deepcopy(original), "Id": foreign_id, "Name": name}
    with pytest.raises(ValueError, match="replaced"):
        f.backend.settle(f.scope)
    assert not f.docker.removed and (f.root / "locks" / "musa-1.json").is_file()
    del f.docker.rows[foreign_id]
    original["Name"] = name
    f.docker.expire_on_rm = True
    assert f.backend.settle(f.scope)
    lock = f.root / "locks" / "musa-1.json"
    site.worker.atomic(lock, {"task_id": "later-tenant"})
    assert f.backend.settle(f.scope) and json.loads(lock.read_text()) == {"task_id": "later-tenant"}


def test_fence_before_launch_is_permanent_for_original_scope(tmp_path, monkeypatch):
    f = fixture(tmp_path, monkeypatch)
    assert f.backend.fence(f.scope) and not f.backend.settle(f.scope)
    with pytest.raises(ValueError, match="already claimed"):
        launch(f)
    assert set(f.docker.rows) == {f.docker.holder}


def carrier_fixture(tmp_path, monkeypatch):
    f = fixture(tmp_path, monkeypatch)
    for key in ("relay_container_id", "relay_image_digest", "relay_command_digest"):
        del f.profile[key]
    site.worker.atomic(f.approved, f.profile)
    monkeypatch.setattr(site, "_relay_lock", lambda path: nullcontext())
    # Simulate the administrator-installed profile in a test run by a non-root account.
    original_read = site._read
    monkeypatch.setattr(site, "_read", lambda path, *, root_owned=False: original_read(path, root_owned=root_owned and path != f.approved))
    f.end = int(time.time()+f.recipe["duration_seconds"]+100)
    return f


def test_namespace_carrier_is_idempotent_and_waits_for_dependent_containers(tmp_path, monkeypatch):
    f = carrier_fixture(tmp_path, monkeypatch)
    task = f.scope["task_id"]
    receipt = f.backend.prepare_relay(task, f.end)
    ident = receipt["relay_container_id"]
    assert len(f.docker.started) == 1 and ident != f.docker.holder and receipt["relay_command_digest"] == site.worker.digest(site.RELAY_WAIT)
    f.profile.update(receipt)
    site.worker.atomic(f.approved, f.profile)
    assert f.backend.prepare_relay(task, f.end) == receipt and f.docker.started == [ident]
    assert launch(f)
    with pytest.raises(ValueError, match="Settle the containers"):
        f.backend.retire_relay(task)
    with pytest.raises(ValueError, match="not available"):
        f.backend.admit(f.scope, f.recipe)
    assert f.backend.fence(f.scope) and f.backend.settle(f.scope)
    assert f.backend.retire_relay(task) == f.backend.retire_relay(task) == {"retired": True}
    assert set(f.docker.rows) == {f.docker.holder}
    with pytest.raises(ValueError, match="retired"):
        f.backend.prepare_relay(task, f.end)


@pytest.mark.parametrize("failure", ["before-create", "after-create", "after-start"])
def test_namespace_carrier_never_replays_unknown_create_or_start(tmp_path, monkeypatch, failure):
    f = carrier_fixture(tmp_path, monkeypatch)
    task = f.scope["task_id"]
    f.docker.fail = failure
    with pytest.raises(ValueError):
        f.backend.prepare_relay(task, f.end)
    f.docker.fail = ""
    if failure == "before-create":
        with pytest.raises(ValueError, match="uncertain"):
            f.backend.prepare_relay(task, f.end)
        with pytest.raises(ValueError, match="uncertain"):
            f.backend.retire_relay(task)
        assert set(f.docker.rows) == {f.docker.holder}
    else:
        assert f.backend.prepare_relay(task, f.end)["relay_container_id"] == f.docker.started[0]
        assert len(f.docker.started) == 1 and f.backend.retire_relay(task)["retired"]


def test_namespace_carrier_keeps_original_name_claim_and_image_during_retirement(tmp_path, monkeypatch):
    f = carrier_fixture(tmp_path, monkeypatch)
    task = f.scope["task_id"]
    with pytest.raises(ValueError, match="lease"):
        f.backend.prepare_relay(task, int(time.time()+10))
    ident = f.backend.prepare_relay(task, f.end)["relay_container_id"]
    row = f.docker.rows[ident]
    row["Config"]["Labels"]["pilot.pd.claim"] = "foreign"
    with pytest.raises(ValueError, match="claim"):
        f.backend.retire_relay(task)
    assert ident in f.docker.rows and not f.docker.removed


def test_namespace_carrier_requires_the_current_executor_epoch_before_create(tmp_path, monkeypatch):
    f = carrier_fixture(tmp_path, monkeypatch)
    def stale(root, epoch):
        assert root == f.root and epoch == f.scope["executor_epoch"]
        raise ValueError("Original fleet executor registration changed")
    monkeypatch.setattr(site, "_node_lock", stale)
    with pytest.raises(ValueError, match="registration changed"):
        f.backend.prepare_relay(f.scope["task_id"], f.end)
    assert not f.docker.started and set(f.docker.rows) == {f.docker.holder}


def test_backend_cpu_probe_guards_original_session_order_and_carrier(tmp_path, monkeypatch):
    import base64
    import hashlib
    import io

    from pilot_infra import pd_site_lane as lane

    f = carrier_fixture(tmp_path, monkeypatch)
    task = f.scope["task_id"]
    profile = f.backend.prepare_relay(task, f.end)
    f.profile.update(profile)
    site.worker.atomic(f.approved, f.profile)
    scope = {k:v for k,v in f.scope.items() if k != "run_id"}
    end = int(time.time()+40)
    base = {"challenge":"c"*32,"deadline":end}
    bound = lane.binding(scope,base["challenge"])
    offer = lane.packet("offer",bound,b"a"*16,b"")
    req_sha = hashlib.sha256(offer)
    response = lane.packet("reply",bound,b"b"*16,req_sha.digest())
    resp_sha = hashlib.sha256(response).hexdigest()
    confirm = {"step":"confirm",**base,"packet":base64.b64encode(response).decode()}
    def probe(body):
        return f.backend.probe_lane(scope,body,time.time()+10)
    with pytest.raises(ValueError,match="original Prefill session"):
        probe(confirm)
    procs = []
    def spawn(argv, **kwargs):
        assert profile["relay_container_id"] in argv and argv[-4:] == ["prefill",bound,"31002",str(end)]
        proc = SimpleNamespace(stdin=io.BytesIO())
        procs.append(proc)
        return proc
    def report(proc, until):
        step = "confirm" if proc.stdin.tell() else "offer"
        return {"step":step,"binding":bound,"port":31002,"bytes":4096,"netns":[4,55],
                "sent":req_sha.hexdigest(),"received":resp_sha if step=="confirm" else None,
                **({} if step=="confirm" else {"packet":base64.b64encode(offer).decode()})}
    monkeypatch.setattr(lane.subprocess,"Popen",spawn)
    monkeypatch.setattr(lane,"_report",report)
    monkeypatch.setattr(lane,"_stop",lambda p:p.stdin.close())
    assert probe({"step":"offer",**base})["sent"]==req_sha.hexdigest()
    with pytest.raises(ValueError,match="consumed"):
        probe({"step":"offer",**base})
    with pytest.raises(ValueError,match="CPU carrier probe"):
        f.backend.admit(scope,f.recipe)
    obj = f.docker.rows[profile["relay_container_id"]]
    name = obj["Name"]
    obj["Name"] = "/replacement"
    with pytest.raises(ValueError,match="claim"):
        probe(confirm)
    obj["Name"] = name
    assert probe(confirm)["received"]==resp_sha and len(procs)==1
    with pytest.raises(ValueError,match="original Prefill session"):
        probe(confirm)
    assert not lane.active(f.state,task)


@pytest.mark.parametrize("role", ["prefill","decode"])
def test_each_engine_receives_only_the_nine_writable_observer_counters(tmp_path, monkeypatch, role):
    f = fixture(tmp_path,monkeypatch,role)
    f.profile["capture"]={"root":"/published","observer_uid":5001,"writer_gid":5002}
    site.worker.atomic(f.approved,f.profile)
    monkeypatch.setattr(site,"_channel",lambda *_:Path("/published/channel"))
    assert launch(f)
    row=next(f.docker.rows[i] for i in f.docker.started if f.docker.rows[i]["Config"]["Labels"]["pilot.pd.component"]==role)
    mounts=row["HostConfig"]["Mounts"]
    assert {m["Target"].rsplit("/",1)[-1] for m in mounts if not m["ReadOnly"]}==set(site.COUNTERS)
    assert next(m for m in mounts if m["Target"]=="/run/pilot-pd-evidence")["ReadOnly"] is True


def candidate_fixture(tmp_path, monkeypatch, role):
    from pilot_infra import pd_site_bundle as bundle
    from pilot_infra import pd_site_overlay as overlay

    f = fixture(tmp_path, monkeypatch, role)
    f.profile.update(candidates={"archive_sha256": "e"*64}, relay_image_digest=f.scope["image_digest"])
    site.worker.atomic(f.approved, f.profile)
    f.docker.rows[f.docker.holder]["Image"] = f.scope["image_digest"]
    def sources(_state, sha, selected, *, with_pins):
        assert with_pins
        pins = bundle.selected_sources(selected)
        return ({name: "/installed/" + sha + "/" + selected + "/" + name for name in pins},
                {name: pair[1] for name, pair in pins.items()})
    monkeypatch.setattr(bundle, "verified_sources", sources)
    # The test models local administrator approval on non-root developer machines.
    original = site._read
    monkeypatch.setattr(site, "_read", lambda p, *, root_owned=False: original(p, root_owned=root_owned and p != f.approved))
    original_private = site._private
    def private(path, *, directory=False):
        info = original_private(path, directory=directory)
        return SimpleNamespace(st_uid=0) if path == f.approved.parent else info
    monkeypatch.setattr(site, "_private", private)
    f.originals = {n: values[0] for n, values in bundle.selected_sources(role).items()}
    if role == "decode":
        f.originals[overlay.aux.CODEC] = overlay.aux.ORIGINAL_CODEC
    f.package = "/opt/sglang/python/sglang"
    f.report = {"package": f.package, "files": {n: ["matched", pin] for n, pin in f.originals.items()}}
    def daemon(args):
        if args[:2] == ["container", "exec"]:
            assert args[2:11] == ["--user", "65534:65534", "--env", "HOME=/tmp", "--env", "PYTHONPYCACHEPREFIX="+overlay.CACHE_PREFIX,
                                  f.docker.holder, "python3", "-B"]
            assert args[11:13] == ["-c", overlay.INSPECT] and json.loads(args[13]) == f.originals
            return json.dumps(f.report)
        return f.docker(args)
    f.backend.docker = daemon
    return f


@pytest.mark.parametrize("role", ["prefill", "decode"])
def test_unequal_tp_requires_the_reviewed_slice_sources_at_admission_and_launch(tmp_path, monkeypatch, role):
    from pilot_infra import pd_site_control, pd_site_overlay

    f = candidate_fixture(tmp_path, monkeypatch, role)
    raw = copy.deepcopy(f.profile["plan"])
    for node in raw["nodes"]:
        node["gpu_ids"] = list(range(2 if node["role"] == "prefill" else 4))
    package = site.freeze_recipe(raw, role, "/srv/model")
    f.profile.update(package)
    f.scope["plan_digest"] = package["plan_digest"]
    f.recipe = package["recipe"]
    f.profile["capture"] = {"root": "/published", "observer_uid": 5001, "writer_gid": 5002}
    f.docker.rows[f.docker.holder]["Config"]["Labels"]["pilot.pd.plan"] = package["plan_digest"]
    site.worker.atomic(f.approved, f.profile)
    monkeypatch.setattr(site.worker, "musa_capacity", lambda: (dict.fromkeys(range(4), 10000), set()))
    assert f.recipe["head_slice_sources"] == pd_site_control.head_slice_sources(role)
    assert pd_site_control._recipe(f.scope, f.recipe)
    assert all(f.backend.admit(f.scope, f.recipe).values())
    prepare = pd_site_overlay.prepare
    def changed(*args):
        report, overlay = prepare(*args)
        name = next(iter(overlay["pins"]))
        overlay["pins"][name] = "0" * 64
        return report, overlay
    monkeypatch.setattr(pd_site_overlay, "prepare", changed)
    with pytest.raises(site.AdmissionIssue, match="head-slice"):
        launch(f)
    assert not f.docker.started
    with pytest.raises(ValueError, match="Head-slice"):
        pd_site_control._recipe(f.scope, {**f.recipe, "head_slice_sources": {}})
    del f.recipe["head_slice_sources"]
    site.worker.atomic(f.approved, f.profile)
    with pytest.raises(site.AdmissionIssue, match="Unequal TP"):
        f.backend.admit(f.scope, f.recipe)


def rdma_model_fixture(tmp_path, monkeypatch, role="prefill", *, hybrid=False):
    from pilot_infra import pd_site_rdma_holder as holder
    from pilot_infra import pd_site_rdma_model as model
    from pilot_infra.distributed_contracts import DistributedPlan

    f = fixture(tmp_path, monkeypatch, role)
    raw = plan()
    raw["pd_transport"] = "rdma"
    digest = site.worker.digest(DistributedPlan.model_validate(raw).model_dump())
    namespace = {"boot_id": "10000000-0000-0000-0000-000000000001", "name": "tenant-vf", "device": 4, "inode": 19876,
                 "hcas": {"mlx5_0": {"pci": "0000:42:00.3", "port": 1}}}
    vf = {"task_id": f.scope["task_id"], "role": role, "plan_digest": digest, "container_id": f.docker.holder,
          "image_digest": f.profile["relay_image_digest"], "started_at": "2025-07-12T10:00:22Z", "daemon_id": f.docker.id,
          "namespace": namespace, "verbs": {"mlx5_0": {"name": "uverbs2", "major_minor": "231:48"}}}
    material = {"holder_profile_sha256": site.worker.digest(vf), "native_elf_sha256": "b" * 64,
                "sglang_package": "/opt/fixed/sglang"}
    if hybrid:
        from pilot_infra.pd_site_decode import DECODE, RDMA_STATE_SOURCES

        material["decode_source_sha256"] = RDMA_STATE_SOURCES[DECODE]
    package = site.freeze_recipe(raw, role, "/srv/model", rdma_model=material)
    f.profile.update(package, purpose="rdma_model_deployment", expires_at=int(time.time()) + 7200,
                     capture={"root": "/published", "observer_uid": 5001, "writer_gid": 5002},
                     rdma_model=copy.deepcopy(material))
    for key in ("relay_image_digest", "relay_container_id", "relay_command_digest"):
        del f.profile[key]
    f.vf = vf
    f.recipe = package["recipe"]
    f.scope["plan_digest"] = digest
    site.worker.atomic(f.approved, f.profile)
    read = site._read
    monkeypatch.setattr(site, "_read", lambda p, *, root_owned=False: read(p, root_owned=root_owned and p != f.approved))
    private = site._private
    monkeypatch.setattr(site, "_private", lambda p, *, directory=False: SimpleNamespace(st_uid=0)
                        if p == f.approved.parent else private(p, directory=directory))
    monkeypatch.setattr(site, "_channel", lambda *_: Path("/published/channel"))
    monkeypatch.setattr(site, "_relay_lock", lambda path: nullcontext())
    monkeypatch.setattr(holder, "approved_profile", lambda state, task, plan: vf)
    monkeypatch.setattr(holder, "namespace_generation", lambda value: [value["device"], value["inode"]])
    monkeypatch.setattr(holder, "verify_sysfs", lambda pid: None)
    monkeypatch.setattr(holder, "verify_devices", lambda *_: None)
    monkeypatch.setattr(model, "bind_devices", lambda bindings, vf: {**bindings, "devices": [*bindings["devices"], "/dev/infiniband/uverbs2"]})
    row = f.docker.rows[f.docker.holder]
    row["State"].update(Pid=701, Status="running", StartedAt=vf["started_at"])
    row["HostConfig"]["Runtime"] = "runc"
    def runtime(watch, ns):
        assert ns == [4, 19876] and watch["role_pids"] == [watch["init_pid"]]
        ident, = [key for key, row in f.docker.rows.items() if row["State"].get("Pid") == watch["init_pid"]]
        return {"container_id": ident, "runtime_sha256": site.worker.digest([ident, watch])}
    monkeypatch.setattr(holder, "observe_runtime", runtime)
    def docker(args):
        if args[:3] == ["container", "inspect", "--format"]:
            rows = [f.docker.rows[k] for k in args[4:]]
            return "\n".join(json.dumps([r["Id"], r["State"]["Running"], r["State"].get("Pid", 0),
                                        r["State"].get("StartedAt", ""), r["HostConfig"]["NetworkMode"]]) for r in rows)
        value = f.docker(args)
        if args[:2] == ["image", "inspect"]:
            return json.dumps([{**json.loads(value)[0], "Architecture": "amd64"}])
        if args[:2] == ["container", "start"]:
            f.docker.rows[value]["State"].update(Pid=702 + len(f.docker.started), Status="running", StartedAt="2025-07-12T11:00:00Z")
        return value
    f.backend.docker = docker
    f.control = PDSiteControl(f.state, f.backend, initialize=True)
    def call(action):
        body = f.recipe if action == "admit" else {
            **f.recipe, "baseline_sha256": "a"*64, "lease_deadline": f.deadline} if action == "launch" else {}
        scope = {k: v for k, v in f.scope.items() if k != "run_id" or action != "admit"}
        return f.control.handle({"protocol": PROTOCOL, "action": action, "scope": scope, "body": body,
                                 "nonce": "a"*32, "expires_at": time.time()+60})
    f.call = call
    return f


@pytest.mark.pilot_scenario("cross_node")
@pytest.mark.parametrize(("role", "hybrid"), [("prefill", False), ("decode", False), ("decode", True)])
def test_formal_rdma_model_starts_scoped_components_and_recovers_original_holder(tmp_path, monkeypatch, role, hybrid):
    from pilot_infra import pd_site_overlay as overlay
    from pilot_infra import pd_site_rdma_model as model

    f = rdma_model_fixture(tmp_path, monkeypatch, role, hybrid=hybrid)
    assert all(f.call("admit").values())
    receipt = f.call("launch")
    assert receipt == f.call("launch") and receipt["submitted"] and receipt["baseline_sha256"] == "a"*64
    for ident in f.docker.started:
        row = f.docker.rows[ident]
        assert row["HostConfig"]["NetworkMode"] == "container:" + f.vf["container_id"]
        if row["Config"]["Labels"]["pilot.pd.component"] == "router":
            assert not row["HostConfig"]["Devices"] and not row["HostConfig"]["Mounts"] and overlay.INSPECT not in row["Config"]["Cmd"]
            continue
        pid = row["State"]["Pid"]
        assert receipt["managed_engine"] == {"container_id": ident, "holder_profile_sha256": f.recipe["rdma_model"]["holder_profile_sha256"],
            "runtime_sha256": site.worker.digest([ident, {"init_pid": pid, "role_pids": [pid]}])}
        assert {d["PathOnHost"] for d in row["HostConfig"]["Devices"]} == {"/dev/infiniband/uverbs2", f"/dev/musa{f.recipe['node']['gpu_ids'][0]}"}
        assert row["HostConfig"]["Ulimits"] == [{"Name": "memlock", "Hard": row["HostConfig"]["Memory"], "Soft": row["HostConfig"]["Memory"]}]
        argv = row["Config"]["Cmd"]
        assert json.loads(argv[argv.index(overlay.INSPECT) + 1]) == model.role_sources(role, f.recipe["rdma_model"])
        if hybrid:
            assert model.role_sources(role) != model.role_sources(role, f.recipe["rdma_model"])
        guest = next(i for i, a in enumerate(argv) if "verify_mapping(path, handle, before)" in a)
        assert json.loads(argv[guest + 1])["elf_sha256"] == f.recipe["rdma_model"]["native_elf_sha256"]
    assert len(f.docker.started) == (2 if role == "prefill" else 1)
    assert f.call("fence")["fenced"] and f.call("settle")["restored"] and f.call("settle")["restored"]
    assert set(f.docker.rows) == {f.docker.holder} and not list((f.root / "locks").glob("*.json"))


@pytest.mark.parametrize("fault", ["qualification", "expired", "foreign_holder", "changed_elf", "cache_shadow", "grant_missing", "vf_change", "foreign_consumer"])
def test_formal_rdma_denies_changed_or_incomplete_grants_before_creation(tmp_path, monkeypatch, fault):
    f = rdma_model_fixture(tmp_path, monkeypatch)
    if fault == "qualification":
        f.profile["purpose"] = "rdma_runtime_qualification"
    elif fault == "expired":
        f.profile["expires_at"] = int(time.time()) - 1
    elif fault == "foreign_holder":
        f.vf["container_id"] = "e"*64
    elif fault == "changed_elf":
        f.profile["rdma_model"]["native_elf_sha256"] = "e"*64
    elif fault == "cache_shadow":
        f.profile["candidates"] = {"archive_sha256": "a"*64}
    elif fault == "grant_missing":
        del f.profile["purpose"]
    elif fault == "vf_change":
        f.vf["verbs"]["mlx5_0"]["major_minor"] = "231:20"
    else:
        ident = "d"*64
        f.docker.rows[ident] = {"Id": ident, "State": {"Running": False}, "HostConfig": {"NetworkMode": "container:" + f.docker.holder[:12]}}
    site.worker.atomic(f.approved, f.profile)
    with pytest.raises(ValueError):
        f.call("admit")
    assert not f.docker.started and not f.docker.removed and not list((f.root/"locks").glob("*.json"))


def test_rdma_lost_start_and_changed_holder_leave_restoration_pending_until_identity_returns(tmp_path, monkeypatch):
    f = rdma_model_fixture(tmp_path, monkeypatch)
    assert all(f.call("admit").values())
    f.docker.fail = "after-start"
    with pytest.raises(ValueError, match="Lost start"):
        f.call("launch")
    with pytest.raises(ValueError, match="outstanding"):
        f.call("launch")
    assert f.call("fence")["fenced"] and len(f.docker.started) == len(f.docker.removed) == 1
    row = f.docker.rows[f.docker.holder]
    row["State"]["StartedAt"] = "2025-07-12T12:00:00Z"
    with pytest.raises(ValueError, match="holder"):
        f.call("settle")
    assert list((f.root / "locks").glob("*.json"))
    row["State"]["StartedAt"] = f.vf["started_at"]
    assert f.call("settle")["restored"] and f.call("settle")["restored"]
    assert set(f.docker.rows) == {f.docker.holder} and not list((f.root / "locks").glob("*.json"))


def test_reopened_control_recovers_the_original_rdma_model_after_lease_expiry(tmp_path, monkeypatch):
    f = rdma_model_fixture(tmp_path, monkeypatch, "decode")
    assert all(f.call("admit").values())
    receipt = f.call("launch")
    f.control = PDSiteControl(f.state, f.backend)
    assert f.call("launch") == receipt
    f.control.clock = lambda: f.deadline + 1
    assert f.control.sweep_expired() == {"checked": 1, "settled": 1, "pending": 0}
    assert f.control.sweep_expired() == {"checked": 0, "settled": 0, "pending": 0}
    assert set(f.docker.rows) == {f.docker.holder} and not list((f.root / "locks").glob("*.json"))


@pytest.mark.parametrize("mode,gid,number,ok,groups", [
    (0o666, 0, "231:48", True, [37]), (0o660, 81, "231:48", True, [37, 81]),
    (0o660, 0, "231:48", False, []), (0o640, 81, "231:48", False, []), (0o666, 0, "231:51", False, []),
])
def test_rdma_model_maps_one_unprivileged_character_device(monkeypatch, mode, gid, number, ok, groups):
    import stat

    from pilot_infra import pd_site_rdma_model as model

    monkeypatch.setattr(Path, "lstat", lambda path: SimpleNamespace(st_mode=stat.S_IFCHR | mode, st_gid=gid, st_rdev=1))
    monkeypatch.setattr(model.os, "major", lambda n: 231, raising=False)
    monkeypatch.setattr(model.os, "minor", lambda n: 48, raising=False)
    bindings = {"devices": ["/dev/musa0"], "groups": [37], "visible_ids": ["0"]}
    vf = {"verbs": {"mlx5_0": {"name": "uverbs4", "major_minor": number}}}
    if ok:
        value = model.bind_devices(bindings, vf)
        assert value["groups"] == groups and Path(value["devices"][-1]).as_posix() == "/dev/infiniband/uverbs4"
        assert len(value["devices"]) == 2 and bindings["devices"] == ["/dev/musa0"]
    else:
        with pytest.raises(ValueError):
            model.bind_devices(bindings, vf)


def test_registered_image_search_path_reaches_the_carrier_engine_and_router(tmp_path, monkeypatch):
    from pilot_infra import pd_site_overlay as overlay

    f = candidate_fixture(tmp_path, monkeypatch, "prefill")
    fixed = "/opt/reviewed/python:/usr/lib/python3/dist-packages"
    f.recipe["image_python_path"] = fixed
    site.worker.atomic(f.approved, f.profile)
    def docker(args):
        if args[:2] == ["container", "exec"]:
            assert args[8:10] == ["--env", "PYTHONPATH="+fixed]
            return json.dumps(f.report)
        return f.docker(args)
    f.backend.docker = docker
    assert f.backend.check_candidates(f.scope["task_id"])["compatible"] and launch(f)
    assert all("PYTHONPATH="+fixed in f.docker.rows[i]["Config"]["Env"] for i in f.docker.started)
    assert f.backend.fence(f.scope) and f.backend.settle(f.scope)
    with pytest.raises(ValueError):
        overlay.inspect_originals(docker, f.docker.holder, "prefill", "/tmp/unreviewed")


def test_offline_dependencies_share_the_validated_readonly_mount_across_engine_and_router(tmp_path, monkeypatch):
    from pilot_infra import pd_site_packages as packages

    f = candidate_fixture(tmp_path, monkeypatch, "prefill")
    material = {"image_id": f.scope["image_digest"], "container_id": "9"*64, "manifest_sha256": "b"*64,
                "site_packages": "/opt/python/site-packages", "entries": ["transformers"], "max_bytes": 2**20}
    f.recipe.update(runtime_packages=material, image_python_path="/opt/engine/python")
    site.worker.atomic(f.approved, f.profile)
    monkeypatch.setattr(packages, "verified_cache", lambda profile, scope: "/fixed/cache")
    def docker(args):
        if args[:2] == ["container", "exec"]:
            assert "--mount" not in args and "PYTHONPATH=/opt/engine/python" in args
            return json.dumps(f.report)
        return f.docker(args)
    f.backend.docker = docker
    assert launch(f)
    for ident in f.docker.started:
        row = f.docker.rows[ident]
        mount, = [m for m in row["HostConfig"]["Mounts"] if m["Target"] == "/pilot-packages"]
        assert mount["ReadOnly"] and mount["BindOptions"]["ReadOnlyForceRecursive"] and mount["BindOptions"]["Propagation"] == "rprivate"
        assert "PYTHONPATH=/pilot-packages:/opt/engine/python" in row["Config"]["Env"]
    assert f.backend.fence(f.scope) and f.backend.settle(f.scope)
    material["entries"].append("sglang")
    site.worker.atomic(f.approved, f.profile)
    with pytest.raises(ValueError, match="shadows"):
        f.backend.admit(f.scope, f.recipe)


@pytest.mark.parametrize("role", ["prefill", "decode"])
def test_role_candidates_only_mount_three_files_read_only_and_check_bytes_before_the_engine(tmp_path, monkeypatch, role):
    from pilot_infra import pd_site_bundle as bundle
    from pilot_infra import pd_site_overlay as overlay

    f = candidate_fixture(tmp_path, monkeypatch, role)
    check = f.backend.check_candidates(f.scope["task_id"])
    assert check["compatible"] and not check["formal_acceptance"] and set(check["files"]) == set(f.originals)
    assert f.package not in json.dumps(check) and launch(f)
    sources = bundle.selected_sources(role)
    for ident in f.docker.started:
        row = f.docker.rows[ident]
        args = row["Config"]["Cmd"]
        mounts = row["HostConfig"]["Mounts"]
        if row["Config"]["Labels"]["pilot.pd.component"] == "router":
            assert not mounts and overlay.INSPECT not in args
            continue
        extra = [m for m in mounts if m["Target"] != "/model"]
        assert len(extra) == 3 and {m["Target"] for m in extra} == {f.package+"/"+name for name in sources}
        assert all(m["ReadOnly"] and m["BindOptions"]["NonRecursive"] and ("/"+role+"/") in m["Source"] for m in extra)
        pos = args.index(overlay.INSPECT)
        assert args[pos-3:pos] == ["python3", "-B", "-c"]
        expected = {n: v[1] for n, v in sources.items()}
        if role == "decode":
            expected[overlay.aux.CODEC] = overlay.aux.ORIGINAL_CODEC
        assert json.loads(args[pos+1]) == expected and args[pos+2:] == [f.package, *f.recipe["material"]["commands"][role][1:]]
        assert "PYTHONDONTWRITEBYTECODE=1" in row["Config"]["Env"]
        assert "PYTHONPYCACHEPREFIX="+overlay.CACHE_PREFIX in row["Config"]["Env"]
    assert f.backend.fence(f.scope) and f.backend.settle(f.scope)


@pytest.mark.parametrize("defect", ["original", "codec", "image", "registration", "redirect", "package", "permissions", "installed_hash"])
def test_incompatible_image_or_unapproved_candidate_fails_before_gpu_or_create(tmp_path, monkeypatch, defect):
    from pilot_infra import pd_site_bundle as bundle
    from pilot_infra import pd_site_overlay as overlay

    f = candidate_fixture(tmp_path, monkeypatch, "decode")
    if defect in {"original", "codec"}:
        name = overlay.aux.CODEC if defect == "codec" else next(iter(bundle.selected_sources("decode")))
        f.report["files"][name] = ["sha256_differs", "a"*64]
        check = f.backend.check_candidates(f.scope["task_id"])
        assert check["status"] == "incompatible_sources" and check["files"][name]["actual_sha256"] == "a"*64
    if defect == "image":
        f.profile["relay_image_digest"] = f.docker.rows[f.docker.holder]["Image"] = "sha256:"+"3"*64
    if defect == "registration":
        f.profile["candidates"]["path"] = "/unapproved"
    if defect == "redirect":
        f.report["package"] = "/tmp/custom/sglang"
    if defect == "package":
        f.report = {"package": None, "files": {n: ["package_missing", None] for n in f.originals}}
        assert f.backend.check_candidates(f.scope["task_id"])["status"] == "package_missing"
    if defect in {"permissions", "installed_hash"}:
        def reject(*_, **kwargs):
            raise (PermissionError("permission") if defect == "permissions" else ValueError("installed SHA-256 differs"))
        monkeypatch.setattr(bundle, "verified_sources", reject)
    site.worker.atomic(f.approved, f.profile)
    with pytest.raises((PermissionError, ValueError)):
        launch(f)
    assert not f.docker.started and not list((f.root / "locks").glob("*.json"))


@pytest.mark.skipif(os.name != "posix", reason="Unix socket, file ownership and POSIX mount source permissions")
@pytest.mark.parametrize("role", ["prefill","decode"])
def test_channel_only_exposes_original_socket_and_bounded_counters(role):
    # sockaddr_un has a short path limit; standard per-test paths routinely exceed it.
    with tempfile.TemporaryDirectory(prefix="pd-", dir="/tmp") as directory:
        _check_channel(Path(directory),role)


def _check_channel(tmp_path,role):
    scope = {"run_id": "1"*32, "role": role}
    cap = {"root": str(tmp_path), "observer_uid": os.geteuid(), "writer_gid": os.getegid()}
    channel = tmp_path / scope["run_id"] / "channel"
    channel.mkdir(parents=True)
    channel.chmod(0o750)
    for name in site.COUNTERS:
        (channel / name).write_bytes(bytes(16))
        (channel / name).chmod(0o660)
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
        sender.bind(str(channel / "events.sock"))
        (channel / "events.sock").chmod(0o660)
        assert site._channel(cap, scope) == channel
        (channel / "route").write_bytes(bytes(17))
        with pytest.raises(ValueError, match="channel entry"):
            site._channel(cap, scope)
