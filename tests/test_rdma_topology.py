import copy
import json
import os
import subprocess
import sys
import uuid
from types import SimpleNamespace

import pytest

from pilot_infra.node_storage import parse_musa_topology, source
from pilot_infra.rdma_topology import mapped_paths

TOPOLOGY = """         GPU0 GPU1 NIC0 NIC1 CPU Affinity NUMA Affinity
GPU0     X    MT2  NODE MPB  0-15 0
GPU1     MT2  X    MPB  NODE 0-15 0
NIC0     NODE MPB  X    NODE
NIC1     MPB  NODE NODE X

NIC Legend:
  NIC0: hca_shared
  NIC1: hca_near
"""


def test_local_topology_preserves_requested_mapping_and_reports_closer_active_hca():
    topology = parse_musa_topology(TOPOLOGY)
    result = mapped_paths(topology, [0, 1], ["hca_shared", "hca_near"], {"hca_shared", "hca_near"})
    assert result == [
        {"gpu_id": 0, "logical_gpu": 0, "rdma_device": "hca_shared", "distance": "NODE",
         "closer_active_devices": ["hca_near"]},
        {"gpu_id": 1, "logical_gpu": 1, "rdma_device": "hca_near", "distance": "NODE",
         "closer_active_devices": ["hca_shared"]},
    ]
    assert mapped_paths(topology, [0], ["missing"], {"hca_near"}) is None
    assert mapped_paths(topology, [0], ["hca_shared"], set())[0]["closer_active_devices"] == []


@pytest.mark.parametrize("text", [
    "", TOPOLOGY.replace("  NIC1: hca_near\n", ""),
    TOPOLOGY + "  NIC1: other\n", TOPOLOGY.replace("GPU0     X    MT2  NODE MPB", "GPU0     X    MT2  invalid MPB"),
    TOPOLOGY.replace("GPU1     MT2  X", "GPU0     MT2  X"),
])
def test_incomplete_or_ambiguous_driver_topology_is_not_admitted(text):
    with pytest.raises(ValueError):
        parse_musa_topology(text)


def test_malformed_stored_topology_is_unknown_and_embedded_node_program_has_parser():
    topology = parse_musa_topology(TOPOLOGY)
    altered = copy.deepcopy(topology)
    altered["gpus"][0]["paths"].append(altered["gpus"][0]["paths"][0])
    assert mapped_paths(altered, [0], ["hca_shared"], {"hca_shared"}) is None
    namespace = {}
    exec(source(), namespace)
    assert namespace["parse_musa_topology"](TOPOLOGY) == topology


@pytest.mark.parametrize("supported", [False, True])
def test_image_probe_checks_mapping_behavior_without_requiring_a_gpu(tmp_path, supported):
    from pilot_infra.fleet_worker import IMAGE_PROBE

    package = tmp_path
    for part in ("sglang", "srt", "distributed", "device_communicators"):
        package = package / part
        package.mkdir()
        (package / "__init__.py").write_text("")
    implementation = (
        "def parse_ib_device_config(p): return json.loads(p)\n"
        "def get_ib_devices_for_gpu(p,i):\n"
        " d=parse_ib_device_config(p)\n"
        " if str(i) not in d: raise ValueError('missing')\n"
        " return d[str(i)]\n" if supported else
        "def parse_ib_device_config(p): return p\n"
        "def get_ib_devices_for_gpu(p,i): return p\n"
    )
    (package / "mooncake_transfer_engine.py").write_text(implementation)
    process = subprocess.run([sys.executable, "-B", "-c", IMAGE_PROBE], capture_output=True, text=True,
                             env={**os.environ, "PYTHONPATH": str(tmp_path)}, timeout=30, check=True)
    checks = json.loads(process.stdout)["cli_checks"]
    assert checks["sglang_rdma_map_source"] is supported


def rdma_namespace_example(local, peer, number):
    boot = str(uuid.UUID(int=number))
    pins = {"name": "assigned-vf", "boot_id": boot, "device": 4, "inode": 4000, "hcas": {"mlx5_0": {"pci": "0000:41:01.0", "port": 1}}}
    vf = {"pci": "0000:41:01.0", "port": 1, "physical_function": "0000:41:00.0", "vf_indices": [1], "state": "4: ACTIVE",
          "verbs": [{"name": "uverbs0", "sysfs": "231:192", "character_device": "231:192"}],
          "gids": [{"index": 0, "netdev": "vf0", "type": "RoCE v2", "gid": "::ffff:" + local}]}
    row = {"boot_id": boot, "host_netns": [4, 1000], "node_identity": str(number) * 64, "namespace": {
        "system": [{"netns": "exclusive"}], "netns": [4, 4000], "hcas": {"mlx5_0": vf},
        "links": [{"ifname": "mlx5_0", "port": 1, "state": "ACTIVE", "netdev": "vf0"}],
        "interfaces": [{"name": "vf0", "pci": vf["pci"], "addresses": [local]}],
        "route": [{"dst": peer, "prefsrc": local, "dev": "vf0"}]}}
    return pins, row


def test_kernel_gid_inventory_binds_the_port_and_retains_unknown(tmp_path):
    from pilot_infra.rdma_topology import port_gids

    for path in ("gids", "gid_attrs/ndevs", "gid_attrs/types"):
        (tmp_path / path).mkdir(parents=True)
    (tmp_path / "gids/0").write_text("::")
    (tmp_path / "gids/1").write_text("::ffff:c000:202")
    (tmp_path / "gid_attrs/ndevs/1").write_text("vf0")
    (tmp_path / "gid_attrs/types/1").write_text("RoCE v2")
    assert port_gids(tmp_path) == [{"index": 1, "netdev": "vf0", "type": "RoCE v2", "gid": "::ffff:192.0.2.2"}]
    (tmp_path / "gid_attrs/ndevs/1").unlink()
    assert port_gids(tmp_path) is None


@pytest.mark.parametrize("fault,key", [("host_namespace", "namespace_identity"), ("old_boot", "namespace_identity"),
    ("shared_namespace", "exclusive_vf"), ("physical_function", "exclusive_vf"), ("wrong_port", "exclusive_vf"),
    ("mismatched_device", "verbs_devices"), ("different_gid", "peer_route"), ("gateway", "peer_route")])
def test_rdma_namespace_evidence_distinguishes_device_assignment_and_routes(fault, key):
    from pilot_infra.rdma_site import check_capture, validate_pins

    local, peer = "10.0.0.1", "10.0.0.2"
    pins, row = rdma_namespace_example(local, peer, 1)
    validate_pins(pins)
    assert all(check_capture(row, pins, local, peer).values())
    ns = row["namespace"]
    vf = ns["hcas"]["mlx5_0"]
    changes = {
        "host_namespace": (row, "host_netns", ns["netns"]), "old_boot": (row, "boot_id", str(uuid.uuid4())),
        "shared_namespace": (ns["system"][0], "netns", "shared"), "physical_function": (vf, "vf_indices", []),
        "wrong_port": (ns["links"][0], "port", 2), "mismatched_device": (vf["verbs"][0], "character_device", "231:193"),
        "different_gid": (vf["gids"][0], "gid", "::ffff:192.0.2.1"), "gateway": (ns["route"][0], "gateway", "10.0.0.3")}
    obj, field, value = changes[fault]
    obj[field] = value
    assert check_capture(row, pins, local, peer)[key] is False


@pytest.mark.parametrize("second_route,expected", [("valid", "verified"), ("old", "unobserved"),
    ("missing", "unobserved"), ("wrong_link", "mismatch"), ("no_gid", "mismatch"), ("gateway", "mismatch")])
def test_peer_route_checks_every_reviewed_vf(second_route, expected):
    from pilot_infra.rdma_site import check_capture

    local, peer, other = "192.0.2.1", "192.0.2.2", "192.0.2.11"
    pins, record = rdma_namespace_example(local, peer, 1)
    ns = record["namespace"]
    pin = {"pci": "0000:41:01.1", "port": 1}
    pins["hcas"]["mlx5_1"] = pin
    ns["hcas"]["mlx5_1"] = {**ns["hcas"]["mlx5_0"], **pin, "vf_indices": [2],
        "verbs": [{"name": "uverbs1", "sysfs": "231:193", "character_device": "231:193"}],
        "gids": [] if second_route == "no_gid" else [{"type": "RoCE v2", "netdev": "vf1", "gid": "::ffff:" + other}]}
    ns["links"].append({**ns["links"][0], "ifname": "mlx5_1", "netdev": "vf1"})
    ns["interfaces"].append({"name": "vf1", "pci": pin["pci"], "addresses": [other]})
    if second_route != "old":
        row = {"dev": "vf0" if second_route == "wrong_link" else "vf1", "prefsrc": other, "dst": peer}
        if second_route == "gateway":
            row["gateway"] = "192.0.2.3"
        ns["bound_routes"] = {"vf0": ns["route"], "vf1": [] if second_route == "missing" else [row]}
    routes = []
    checks = check_capture(record, pins, local, peer, vf_routes=routes)
    assert checks["peer_route"] is (expected == "verified")
    assert routes == [{"hca": "mlx5_0", "port": 1, "status": "verified"}, {"hca": "mlx5_1", "port": 1, "status": expected}]


def test_pd_rdma_live_and_offline_site_review_share_originals_and_never_authorize_model_io(tmp_path, monkeypatch, capsys):
    from pilot_host.business_cli import main
    from pilot_infra.distributed_service import DistributedService
    from pilot_infra.pd_site_adapter import _site_nodes
    from tests.test_distributed_planning import plan
    from tests.test_pilot_infra import setup

    infra = setup(tmp_path, machine_id="node-0")
    service = DistributedService(infra)
    task = service.create(plan(), session_id="original-root")
    originals, pins, servers = {}, {}, {}
    for n in range(2):
        sid = "node-" + str(n)
        pin, raw = rdma_namespace_example("10.0.0." + str(n + 1), "10.0.0." + str(2 - n), n + 1)
        pins[sid] = {"control_uid": 1001, "observer_uid": 1002, "rdma_namespace": pin}
        originals[sid] = raw
        servers[sid] = {"id": sid, "enabled": True, "revision": 2, "policy_revision": 1,
            "connection": {"transport": "ssh", "target": {"fingerprint": "SHA256:" + "a" * 43}},
            "last_node_check": {"server_revision": 2, "node_identity": raw["node_identity"]}}
    monkeypatch.setattr(type(service.registry), "get", lambda self, sid: copy.deepcopy(servers[sid]))
    def run(check):
        return service.probe({"task_id": task["id"], "check": check}, session_id="original-root")
    def cli(action):
        main(["--root", str(tmp_path), "distributed", action, "--task-id", task["id"]])
        return json.loads(capsys.readouterr().out)
    assert all(row["status"] == "no_record" for row in run("rdma_record")["nodes"])
    assert all(row["status"] == "not_registered" for row in cli("probe-rdma-site")["nodes"])
    path = tmp_path / ".local/pd-site.json"
    path.write_text(json.dumps({"schema_version": 1, "nodes": {"node-0": {**pins["node-0"], "rdma_namespace": []}}}))
    assert _site_nodes(tmp_path) == {"node-0": {"control_uid": 1001, "observer_uid": 1002}}
    assert all(row["status"] == "unavailable" for row in run("rdma_site")["nodes"])
    path.write_text(json.dumps({"schema_version": 1, "nodes": pins}))
    assert all(set(p) == {"control_uid", "observer_uid"} for p in _site_nodes(tmp_path).values())
    calls = []
    def observe(server, command, payload, timeout):
        assert command[:4] == ["python3", "-I", "-B", "-c"] and timeout == 26
        compile(command[-1], "rdma-site", "exec")
        calls.append(server["id"])
        return {**originals[server["id"]], "scope": payload["scope"]}
    service.assets.transport = SimpleNamespace(observe_files=observe)
    result = run("rdma_site")
    assert sorted(calls) == ["node-0", "node-1"] and all(row["status"] == "verified" for row in result["nodes"])
    assert all(row["vf_routes"] == [{"hca": "mlx5_0", "port": 1, "status": "verified"}] for row in result["nodes"])
    assert not result["ready_for_execution"] and not result["request_transport_verified"]
    assert not any(secret in json.dumps(result) for secret in ("assigned-vf", "10.0.0.", "0000:41:", "fingerprint"))
    assert run("rdma_record") == {**result, "scope": "rdma_record"} and len(calls) == 2
    assert cli("rdma-record") == {**result, "scope": "rdma_record"} and len(calls) == 2
    servers["node-1"]["policy_revision"] += 1
    archived = cli("rdma-record")
    assert archived["nodes"][0]["status"] == "verified"
    assert archived["nodes"][1]["status"] == "registration_changed" and archived["nodes"][1]["checks"] == {}
    assert "vf_routes" not in archived["nodes"][1]
    assert archived["observed_at"] == result["observed_at"] and len(calls) == 2
    with pytest.raises(ValueError, match="another session"):
        service.probe({"task_id": task["id"], "check": "rdma_record"}, session_id="other-root")
    with service.store.db() as db:
        db.execute("UPDATE pd_rdma_observations SET data=replace(data, '231:192', '231:193')")
    with pytest.raises(ValueError, match="evidence changed"):
        run("rdma_record")
