"""Contract tests for the registered SSH to site-service boundary."""

import copy
import io
import json
import os
import socket
import stat
import struct
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

import pytest

from pilot_infra.distributed_contracts import DistributedPlan
from pilot_infra.distributed_recipes import review_material
from pilot_infra.pd_site_adapter import (
    ADMISSION,
    CONTROL,
    PROTOCOL,
    _relay,
    _socket_exchange,
    load_pd_site_adapter,
)
from pilot_infra.store import digest
from tests.test_distributed_planning import _fixture_pd_manifest, simulated_evidence, tcp_plan

REMAINING = {"containers", "processes", "listeners", "workspaces", "leases"}


def write_config(root, nodes):
    path = root / ".local" / "pd-site.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps({"schema_version": 1, "nodes": nodes}), encoding="utf-8")
    return path


class Site:
    """Isolated transport double; no actual services, engine or devices."""

    def __init__(self):
        self.calls = []
        self.task = {}
        self.fail = None
        self.content = True
        self.mutate = lambda action, reply: None

    def observe_files(self, server, command, arguments, timeout):
        assert command[:4] == ["python3", "-I", "-B", "-c"]
        assert "subprocess" not in command[4] and "exec(" not in command[4]
        request = arguments["request"]
        action, scope, body = (request[k] for k in ("action", "scope", "body"))
        assert request["protocol"] == PROTOCOL and arguments["timeout"] == timeout
        control = action in CONTROL
        assert arguments["endpoint"] == ("control" if control else "observer")
        assert arguments["uid"] == (101 if control else 102)
        self.calls.append((server["id"], action, copy.deepcopy(request)))
        if self.fail == action:
            raise TimeoutError("private-site-data")
        if action == "inventory":
            result = ({"pd_state_manifest": _fixture_pd_manifest(body["node"], scope)}
                      if scope["role"] == "prefill" else {})
        elif action == "serving_capability":
            result = {"online_protocol": body.get("online_protocol", "pd-sse-v2")}
        elif action == "admit":
            result = dict.fromkeys(ADMISSION, True)
        elif action == "baseline":
            result = {"state_sha256": "b" * 64}
        elif action == "launch":
            assert "request_id" not in body and "acceptance_probe_id" not in body
            assert set(body["material"]["commands"]) == (
                {"prefill", "router"} if scope["role"] == "prefill" else {"decode"})
            result = {"submitted": True, "baseline_sha256": body["baseline_sha256"]}
        elif action == "readiness":
            assert body == {}
            node = next(n for n in self.task["plan"]["nodes"] if n["server_id"] == scope["server_id"])
            observed = {k: scope[k] for k in ("run_id", "review_digest", "role", "server_id", "node_identity")}
            observed.update(state="ready", container_id="e"*64, runtime_sha256="7"*64, image_digest=scope["image_digest"])
            result = {"engine": {**observed, "model_digest": scope["model_digest"], "gpu_ids": node["gpu_ids"]}}
            if node["role"] == "prefill":
                result["router"] = {**observed, "port": node["ports"]["router"]}
        elif action == "probe":
            result = simulated_evidence(self.task)["http"]
            result["output"] = body["messages"][0]["content"].split()[-1].rstrip(".")
            if "generation_protocol_version" in body:
                from pilot_infra.pd_site_probe import (
                    encode_generation,
                    generation_protocol,
                    short_answer_body,
                )

                payload = short_answer_body(body["request_id"], body["model"])
                result["generation_protocol"] = generation_protocol(payload, encode_generation(payload), version=body["generation_protocol_version"])
        elif action == "collect":
            evidence = simulated_evidence(self.task)["kv_transfer"]
            result = {"route": next(r for r in evidence["route_evidence"] if r["role"] == scope["role"]),
                      "engine_identity": {"container_id": "e"*64, "runtime_sha256": "7"*64},
                      "ranks": evidence["source_evidence" if scope["role"] == "prefill" else "destination_evidence"]}
        elif action in {"read_probe", "read_collection"}:
            raise ValueError("No stored observation in this fixture")
        elif action == "fence":
            result = {"fenced": True}
        elif action == "settle":
            result = {"fenced": True, "submitted": True, "restored": True, "baseline_sha256": "b" * 64}
        elif action == "close_observation":
            assert body == {}
            result = {"closed": True}
        elif action == "restoration":
            result = {"before_sha256": "b" * 64, "after_sha256": "b" * 64, "remaining": dict.fromkeys(REMAINING, 0)}
        else:
            raise AssertionError(action)
        reply = {k: copy.deepcopy(request[k]) for k in ("protocol", "action", "scope", "nonce")}
        reply["result"] = result
        if action == "collect" and self.content:
            extend_with_content_observations(self.task, reply)
        self.mutate(action, reply)
        return reply


@pytest.fixture
def site(tmp_path):
    raw = DistributedPlan.model_validate(tcp_plan()).model_dump()
    servers, executors, rows = {}, {}, []
    write_config(tmp_path, {n["server_id"]: {"control_uid": 101, "observer_uid": 102} for n in raw["nodes"]})
    for index, node in enumerate(raw["nodes"]):
        name = node["server_id"]
        servers[name] = {"id": name, "enabled": True, "revision": 1,
                         "connection": {"transport": "ssh", "target": {"fingerprint": "SHA256:" + "f" * 43}},
                         "policy": {"mode": "review", "operations": ["inference", "containers", "network"]}}
        executor = {"server_id": name, "probe": {"executor_epoch": str(index + 2) * 32}, "root": "/data/pilot-example",
                    "node_identity": str(index) * 64}
        executors[name] = executor
        rows.append({"server_id": name, "role": node["role"], "node_identity": executor["node_identity"],
                     "executor_epoch": executor["probe"]["executor_epoch"], "executor_digest": digest(executor),
                     "model_path": "/models/public-fixture", "model_digest": "d" * 64, "image_digest": "sha256:" + "c"*64,
                     "server_revision": 1})
    transport = Site()
    adapter = load_pd_site_adapter(tmp_path, registry=SimpleNamespace(get=servers.__getitem__),
                                   assets=SimpleNamespace(executor=lambda key, cleanup=False: executors[key]),
                                   transport=transport)
    for node, row in zip(raw["nodes"], rows, strict=True):
        row.update(adapter.inspect_node(raw, node, row))
    scope = {"nodes": rows, "plan_digest": digest(raw), "commands_digest": digest(review_material(raw, site=True)), "auxiliary_transport": "tcp"}
    task = {"id": "a" * 32, "plan": raw, "run_id": "d" * 32, "acceptance_probe_id": "f" * 32,
            "plan_digest": digest(raw), "review": {"scope": scope, "digest": digest(scope)}, "deadline": time.time() + 900}
    transport.task = task
    return adapter, task, transport, servers


def test_round_trip_two_roles_and_revoked_execution_authority(site):
    adapter, task, transport, servers = site
    adapter.preflight(task, {"ready_for_review": True, "nodes": task["review"]["scope"]["nodes"]})
    task["site_baselines"] = adapter.capture_baselines(task)
    for node in task["plan"]["nodes"]:
        adapter.launch(task, node)
    task["site_readiness"] = adapter.wait_ready(task, lambda: True)
    assert set(task["site_readiness"]) == {"node-0", "node-1"}
    evidence = adapter.verify(task)
    assert evidence["http"]["output"] == "RED" and evidence["passed"]
    assert [a for _, a, _ in transport.calls] == [
        "inventory", "inventory", "admit", "admit", "baseline", "baseline", "launch", "launch",
        "readiness", "readiness", "probe", "collect", "collect",
    ]
    for server in servers.values():
        server.update(enabled=False, revision=2)
    with pytest.raises(ValueError):
        adapter.launch(task, task["plan"]["nodes"][0])
    task["deadline"] = time.time() - 5
    for node in task["plan"]["nodes"]:
        result = adapter.fence_and_stop(task, node)
        assert result["restored"] and result["before_sha256"] == result["after_sha256"]
        assert set(result["remaining"]) == REMAINING


def test_original_review_without_tcp_auxiliary_can_still_fence_its_run(site):
    adapter, task, transport, _ = site
    scope = task["review"]["scope"]
    del scope["auxiliary_transport"]
    scope["commands_digest"] = digest(review_material(task["plan"]))
    task["review"]["digest"] = digest(scope)
    with pytest.raises(ValueError, match="重新审阅"):
        adapter.site_enrollment(task)
    for node in task["plan"]["nodes"]:
        assert adapter.fence(task, node)["fenced"]
    assert [action for _, action, _ in transport.calls] == ["inventory", "inventory", "fence", "fence"]


@pytest.mark.parametrize("ranked", [False, True])
def test_unequal_role_recipe_preserves_the_reviewed_observer_pins_on_export_and_dispatch(site, ranked):
    from pilot_infra.pd_capacity import connector_head_slices
    from pilot_infra.pd_site_adapter import archived_head_slice_sources, head_slice_scope
    from pilot_infra.pd_site_protocol import head_slice_sources

    adapter, task, transport, _ = site
    plan, scope = task["plan"], task["review"]["scope"]
    protocol = "source_rank_v1" if ranked else None
    if ranked:
        plan["pd_aux_protocol"] = protocol
    for node in plan["nodes"]:
        node["gpu_ids"] = [0, 2, 4, 6] if (node["role"] == "prefill") == ranked else [1, 5]
    roles = {n["role"]: {"gpu_ids": n["gpu_ids"], "server_id": n["server_id"]} for n in plan["nodes"]}
    routes = [{"head_start": 2*r, "head_end": 2*r+2, "prefill_ranks": [r if ranked else r//2],
               "decode_rank": r//2 if ranked else r} for r in range(4)]
    layout = {"status": "planned", "layer_start": 0, "layer_end": 2, "kv_heads": 8, "roles": roles, "routes": routes,
              "architecture": "Qwen3ForCausalLM", "sglang_version": "0.5.17", "environment_sha256": "9"*64,
              "model_manifest_sha256": scope["nodes"][0]["model_digest"], "image_digest": scope["nodes"][0]["image_digest"],
              "connector": connector_head_slices(8, roles, routes, {"head_dim": 16, "dtype": "bfloat16"})}
    if ranked:
        layout.update(schema_version=1, basis="static")
        layout["connector"]["aux_protocol"] = protocol
    scope.update(**head_slice_scope(layout, aux_protocol=protocol), plan_digest=digest(plan), commands_digest=digest(review_material(plan, site=True)))
    pins = scope["head_slice_sources"]
    assert archived_head_slice_sources(layout, pins, aux_protocol=protocol)
    if ranked:
        assert not archived_head_slice_sources(layout, pins)
        assert not archived_head_slice_sources(layout, head_slice_scope(layout)["head_slice_sources"], aux_protocol=protocol)
        for fields in ({}, {"aux_protocol": "other"}, {"aux_protocol": protocol, "request_blocker": "shared_aux_slot_without_sender"}):
            assert not archived_head_slice_sources({**layout, "connector": fields}, pins, aux_protocol=protocol)
        for fields in ({"page_size": True}, {"page_size": 2}, {"kv_heads": 2}):
            assert not archived_head_slice_sources({**layout, **fields}, pins, aux_protocol=protocol)
    task.update(plan_digest=digest(plan))
    task["review"]["digest"] = digest(scope)
    profiles = adapter.site_enrollment(task)["nodes"]
    for node, profile in zip(plan["nodes"], profiles, strict=True):
        expected = head_slice_sources(node["role"], aux_protocol=protocol)
        assert profile["recipe"]["head_slice_sources"] == expected
        adapter._call(task, node, "admit", with_recipe=True)
        assert transport.calls[-1][2]["body"].get("pd_aux_protocol") == protocol
        assert transport.calls[-1][2]["body"]["head_slice_sources"] == expected
        with pytest.raises(ValueError, match="配方冲突"):
            adapter._call(task, node, "admit", {"head_slice_sources": {}}, with_recipe=True)
    pins = scope.pop("head_slice_sources")
    for corrupted in (None, {"decode": pins["prefill"], "prefill": pins["decode"]}):
        if corrupted is not None:
            scope["head_slice_sources"] = corrupted
        task["review"]["digest"] = digest(scope)
        with pytest.raises(ValueError, match="重新审阅"):
            adapter.site_enrollment(task)
        for node in plan["nodes"]:
            assert adapter.fence(task, node)["fenced"]


def test_host_relay_sends_only_reviewed_prelaunch_probe_to_control(site):
    adapter, task, transport, servers = site
    task.update(status="draft", run_id=None)
    task["plan"]["pd_transport"] = "ssh_tcp"
    for node in task["plan"]["nodes"]:
        node["rdma_device"] = None
    task["plan_digest"] = digest(task["plan"])
    scope = task["review"]["scope"]
    scope.update(plan_digest=task["plan_digest"], commands_digest=digest(review_material(task["plan"], site=True)))
    task["review"]["digest"] = digest(scope)
    calls = []
    def exchange(server, command, arguments, timeout):
        calls.append(server["id"])
        request = arguments["request"]
        assert command[:4] == ["python3", "-I", "-B", "-c"] and '"lane_probe"' in command[4]
        assert arguments["endpoint"] == "control" and arguments["uid"] == 101 and 0 < timeout <= 10
        assert request["expires_at"] == body["deadline"] and request["body"] == body
        assert request["scope"] == {
            **{k: row[k] for k in ("node_identity", "executor_epoch", "image_digest", "model_digest", "server_id", "role")},
            "review_digest": task["review"]["digest"], "task_id": task["id"], "plan_digest": task["plan_digest"]}
        return {**{k: request[k] for k in ("scope", "action", "nonce", "protocol")}, "result": {"fixture": True}}
    transport.observe_files = exchange
    node = next(n for n in task["plan"]["nodes"] if n["role"] == "prefill")
    row = next(r for r in scope["nodes"] if r["role"] == "prefill")
    body = {"step": "offer", "challenge": "3" * 32, "deadline": int(time.time()) + 10}
    assert adapter._call(task, node, "lane_probe", body) == {"fixture": True}
    with pytest.raises(ValueError):
        adapter._call(task, node, "lane_probe", {**body, "port": 31102})
    task["run_id"] = "d" * 32
    with pytest.raises(ValueError):
        adapter._call(task, node, "lane_probe", body)
    task["run_id"] = None
    servers[node["server_id"]]["enabled"] = False
    with pytest.raises(ValueError):
        adapter._call(task, node, "lane_probe", body)
    assert calls == [node["server_id"]]


def test_original_route_and_uid_must_match_even_during_recovery(site, tmp_path):
    adapter, task, transport, servers = site
    node = task["plan"]["nodes"][0]
    route = servers[node["server_id"]]["connection"]
    original = route["target"]
    route["target"] = {"fingerprint": "SHA256:" + "b" * 43}
    with pytest.raises(ValueError, match="绑定"):
        adapter.fence(task, node)
    route["target"] = original
    write_config(tmp_path, {node["server_id"]: {"control_uid": 150, "observer_uid": 151}})
    with pytest.raises(ValueError, match="绑定"):
        adapter.fence(task, node)
    assert [a for _, a, _ in transport.calls] == ["inventory", "inventory"]


@pytest.mark.parametrize("action", ["launch", "probe", "collect"])
def test_lost_reply_is_never_resubmitted_and_diagnostic_is_private(site, action):
    adapter, task, transport, _ = site
    task["site_baselines"] = adapter.capture_baselines(task)
    task["site_readiness"] = adapter.wait_ready(task, lambda: True)
    transport.fail = action
    with pytest.raises(TimeoutError, match="原运行") as error:
        adapter.launch(task, task["plan"]["nodes"][0]) if action == "launch" else adapter.verify(task)
    assert "private-site-data" not in str(error.value)
    affected = [node for node, entry, _ in transport.calls if entry == action]
    assert len(affected) == len(set(affected)) == (2 if action == "collect" else 1)


@pytest.mark.pilot_scenario("cross_node")
@pytest.mark.parametrize("defect", ["none", "wrong_target", "missing_receiver", "missing_target", "model_both", "model_decode"])
def test_rdma_checked_destination_survives_formal_collection_and_archive(site, defect):
    from pilot_infra.distributed_service import DistributedService
    from pilot_infra.pd_rdma_targets import _pilot_rdma_coverage
    from pilot_infra.pd_site_collection import collection_digest
    from tests.test_pd_rdma_candidate import target_call

    adapter, task, transport, _ = site
    task["plan"]["pd_transport"] = "rdma"
    task["plan_digest"] = task["review"]["scope"]["plan_digest"] = digest(task["plan"])
    task["review"]["digest"] = digest(task["review"]["scope"])
    task["site_readiness"] = adapter.wait_ready(task, lambda: True)
    def publish(action, reply):
        if action != "collect":
            return
        report = reply["result"]
        if reply["scope"]["role"] == "decode":
            if defect in {"model_both", "model_decode"}:
                report["model_elf_sha256"] = "e" * 64
            for row in report["ranks"]:
                size = row["received_content"]["kv_bytes"]
                if defect != "missing_receiver":
                    row["receiver_mr"] = {**_pilot_rdma_coverage([("b" * 64 if defect == "wrong_target" else "a" * 64, 256, size)]),
                                          "generation_sha256": "c" * 64}
            return
        source = report["diagnostic"]
        if defect == "model_both":
            source["model_elf_sha256"] = "f" * 64
        for row in source["ranks"]:
            call = target_call("a" * 64, row["transfer_source"]["kv_bytes"], room=source["route"]["bootstrap_room"], rank=row["rank"])
            row["rdma_calls"] = [[r for r in call if r[0] != "target" or defect != "missing_target"]]
    transport.mutate = publish
    saved = []
    result = adapter.verify_and_record(task, lambda item: saved.append(copy.deepcopy(item)))
    assert result["passed"] is False
    original = saved[-1]
    decision = original["transfer_verification"]
    if defect == "none":
        assert decision["matched_receiver_mr_ranks"] == [0]
        assert decision["missing_evidence"] == ["loaded_native_elf", "queue_vf_identity"]
    elif defect in {"model_both", "model_decode"}:
        assert decision["model_elf_roles"] == (["prefill", "decode"] if defect == "model_both" else ["decode"])
        assert decision["missing_evidence"] == (["queue_vf_identity"] if defect == "model_both" else ["loaded_native_elf", "queue_vf_identity"])
    elif defect == "wrong_target":
        assert decision["reason"] == "rdma_target_mismatch"
    else:
        assert "matched_receiver_mr_ranks" not in decision
        assert ("receiver_mr_generation" in decision["missing_evidence"]) == (defect == "missing_receiver")
        assert ("remote_write_range" in decision["missing_evidence"]) == (defect == "missing_target")
    task.update(execution_backend="pd_site_v1", site_collection=original, evidence={"site_collection_sha256": collection_digest(original)})
    original["transfer_verification"] = {"status": "verified"}
    assert DistributedService._read_record(json.dumps(task))["site_collection"]["transfer_verification"] == decision


@pytest.mark.pilot_scenario("cross_node")
@pytest.mark.parametrize("defect", ["none", "wrong_device", "changed_namespace", "old_review", "missing_path", "changed_registration",
                                     "paired", "wrong_peer", "wrong_rx_vf", "missing_peer", "unfrozen_receiver"])
def test_registered_sender_queue_survives_request_and_archive_without_promoting_peer(site, defect):
    from pilot_infra.distributed_service import DistributedService
    from pilot_infra.pd_site_collection import collection_digest
    from pilot_infra.rdma_topology import sender_vf_profile
    from tests.test_pd_rdma_candidate import add_queue_path, native_call

    adapter, task, transport, _ = site
    ns = {"boot_id": "10000000-0000-0000-0000-000000000001", "name": "assigned", "device": 4, "inode": 102,
          "hcas": {"mlx0": {"pci": "0000:42:00.3", "port": 1}}}
    vf = sender_vf_profile({"namespace": ns, "verbs": {"mlx0": {"name": "uverbs0", "major_minor": "231:48"}}})
    paired = defect in {"paired", "wrong_peer", "wrong_rx_vf", "missing_peer", "unfrozen_receiver"}
    receiver_ns = {**ns, "inode": 104, "hcas": {"mlx1": {"pci": "0000:42:00.5", "port": 2}}}
    rx = sender_vf_profile({"namespace": receiver_ns, "verbs": {"mlx1": {"name": "uverbs3", "major_minor": "231:52"}}})
    plan, scope = task["plan"], task["review"]["scope"]
    plan["pd_transport"] = "rdma"
    registration = {n["server_id"]: {"control_uid": 101, "observer_uid": 102} for n in plan["nodes"]}
    node = next(n for n in plan["nodes"] if n["role"] == "prefill")
    node["rdma_device"] = "mlx0"
    row = next(r for r in scope["nodes"] if r["role"] == "prefill")
    if paired:
        decode_node = next(n for n in plan["nodes"] if n["role"] == "decode")
        decode_node["rdma_device"] = "mlx1"
        if defect != "unfrozen_receiver":
            registration[decode_node["server_id"]]["rdma_namespace"] = receiver_ns
    if defect != "old_review":
        registration[node["server_id"]]["rdma_namespace"] = ns
        write_config(adapter.root, registration)
    row.update(adapter.inspect_node(plan, node, row))
    if paired:
        receiver_row = next(r for r in scope["nodes"] if r["role"] == "decode")
        receiver_row.update(adapter.inspect_node(plan, decode_node, receiver_row))
    assert row["pd_site_binding"].get("rdma_namespace_sha256") == (None if defect == "old_review" else digest(ns))
    task["plan_digest"] = scope["plan_digest"] = digest(plan)
    task["review"]["digest"] = digest(scope)
    task["site_readiness"] = adapter.wait_ready(task, lambda: True)
    if defect == "changed_registration":
        ns["inode"] += 1
        write_config(adapter.root, registration)
        with pytest.raises(ValueError, match="登记"):
            adapter.confirm_pins(scope["nodes"])
        with pytest.raises(ValueError, match="绑定"):
            adapter.wait_ready(task, lambda: True)
        assert adapter.fence(task, node)["fenced"]
        return

    def publish(action, reply):
        from pilot_infra.pd_rdma_targets import _pilot_rdma_coverage
        from tests.test_pd_rdma_candidate import target_call

        if action != "collect":
            return
        if reply["scope"]["role"] == "decode":
            if paired:
                report = reply["result"]
                report.update(model_elf_sha256="3" * 64, receiver_vf=rx)
                for item in report["ranks"]:
                    item["receiver_mr"] = {**_pilot_rdma_coverage([("a" * 64, 256, item["received_content"]["kv_bytes"])]), "generation_sha256": "4" * 64}
                    item["receiver_queues"] = {"path": {**rx["path"], "port": 1 if defect == "wrong_rx_vf" else 2},
                                               "peers": [["8" * 64, ("9" if defect == "wrong_peer" else "7") * 64, 17]]}
            return
        source = reply["result"]["diagnostic"]
        source.update(model_elf_sha256="f" * 64, sender_vf=vf)
        if defect == "changed_namespace":
            vf["namespace_sha256"] = "0" * 64
        for original in source["ranks"]:
            native = native_call(original["transfer_source"]["kv_bytes"], room=source["route"]["bootstrap_room"], rank=original["rank"])
            original["rdma_calls"] = [native if defect == "missing_path" else add_queue_path(native, minor=47 if defect == "wrong_device" else 48)]
            if paired:
                rows = add_queue_path(target_call("a" * 64, original["transfer_source"]["kv_bytes"], room=source["route"]["bootstrap_room"], rank=original["rank"]))
                doorbell = next(i for i,r in enumerate(rows) if r[0] == "doorbell")
                rows[doorbell][4] = 0
                if defect != "missing_peer":
                    rows.insert(doorbell, ["peer_route", 1, 6, "7" * 64, "8" * 64, 21])
                original["rdma_calls"] = [rows]
    transport.mutate = publish
    saved = []
    outcome = adapter.verify_and_record(task, lambda item: saved.append(copy.deepcopy(item)))
    assert not outcome["passed"]
    receipt = saved[-1]
    result = receipt["transfer_verification"]
    assert result["status"] == "unconfirmed"
    if defect in {"changed_namespace", "wrong_device"}:
        assert result == {"status": "unconfirmed", "reason": "rdma_sender_vf_mismatch", "role": "prefill", "rank": 0}
    elif paired:
        if defect in {"wrong_peer", "wrong_rx_vf"}:
            assert result["reason"] == ("rdma_peer_mismatch" if defect == "wrong_peer" else "rdma_receiver_vf_mismatch")
        else:
            assert result.get("paired_queue_ranks") == ([0] if defect == "paired" else None)
            assert result.get("receiver_vf_ranks") == (None if defect == "unfrozen_receiver" else [0])
            assert ("queue_vf_identity" in result["missing_evidence"]) == (defect != "paired")
            if defect == "paired":
                assert result["missing_evidence"] == ["managed_rdma_model_runtime"]
    else:
        assert result.get("sender_vf_ranks") == ([0] if defect == "none" else None)
        assert "queue_vf_identity" in result["missing_evidence"]
    task.update(execution_backend="pd_site_v1", site_collection=receipt, evidence={"site_collection_sha256": collection_digest(receipt)})
    receipt["transfer_verification"] = {"status": "verified"}
    assert DistributedService._read_record(json.dumps(task))["site_collection"]["transfer_verification"] == result


@pytest.mark.pilot_scenario("cross_node")
def test_original_rdma_model_request_correlates_native_writes_without_promoting_receiver(site):
    from pilot_infra.distributed_service import DistributedService
    from pilot_infra.pd_site_collection import collection_digest, transfer_verification
    from tests.test_pd_rdma_candidate import native_call

    adapter, task, transport, _ = site
    task["plan"]["pd_transport"] = "rdma"
    task["plan_digest"] = task["review"]["scope"]["plan_digest"] = digest(task["plan"])
    task["review"]["digest"] = digest(task["review"]["scope"])
    task["site_readiness"] = adapter.wait_ready(task, lambda: True)

    def publish(action, reply):
        if action != "collect" or reply["scope"]["role"] != "prefill":
            return
        diagnostic = reply["result"]["diagnostic"]
        room = diagnostic["route"]["bootstrap_room"]
        for row in diagnostic["ranks"]:
            expected = row["transfer_source"]
            row["rdma_calls"] = [native_call(expected["kv_bytes"], room=room, rank=row["rank"])]
            if expected["state_bytes"]:
                row["rdma_calls"].append(native_call(expected["state_bytes"], call=2, room=room, rank=row["rank"], component=1, chain=7))

    transport.mutate = publish
    saved = []
    result = adapter.verify_and_record(task, lambda item: saved.append(copy.deepcopy(item)))
    assert result["passed"] is False and result["status"] == "diagnostic_only"
    collection = saved[-1]
    decision = collection["transfer_verification"]
    assert decision["reason"] == "rdma_request_evidence_missing" and decision["application_content_ranks"] == 1
    assert decision["sender_work_requests"] >= 2 and decision["sender_kv_bytes"] == 32
    assert "receiver_mr_generation" in decision["missing_evidence"]
    task.update(execution_backend="pd_site_v1", site_collection=collection, evidence={"site_collection_sha256": collection_digest(collection)})
    collection["transfer_verification"] = {"status": "verified", "verified_ranks": 1}
    assert DistributedService._read_record(json.dumps(task))["site_collection"]["transfer_verification"] == decision
    call = collection["prefill"]["receipt"]["diagnostic"]["ranks"][0]["rdma_calls"][0]
    call[0][2] += 1
    assert transfer_verification(task, collection) == {"status": "unconfirmed", "reason": "observation_missing"}
    del task["evidence"]
    assert transfer_verification(task, collection)["reason"] == "observation_missing"
    collection["native_capture_sha256"] = collection_digest(collection)
    assert transfer_verification(task, collection)["reason"] == "rdma_sender_unconfirmed"
    call[0][2] -= 1
    call[2][4] -= 1
    call[4][5] -= 1
    collection["native_capture_sha256"] = collection_digest(collection)
    assert transfer_verification(task, collection)["reason"] == "rdma_sender_mismatch"
    collection["decode"]["receipt"]["engine_identity"]["runtime_sha256"] = "0" * 64
    collection["native_capture_sha256"] = collection_digest(collection)
    assert transfer_verification(task, collection)["reason"] == "request_mismatch"


def extend_with_tcp_observations(task, reply, defect):
    scope = reply["scope"]
    result = reply["result"]
    room = result["route"]["bootstrap_room"]
    marker = task["acceptance_probe_id"]
    samples = [{"room": room, "rank": row["rank"], "buffer_index": i, "aux_index": 5,
                "buffer_count": 2, "payload_bytes": 4 + i, "payload_sha256": str(i + 1) * 64}
               for row in result["ranks"] for i in range(2)]
    if scope["role"] == "decode":
        if defect == "old_destination":
            return
        for row in result["ranks"]:
            row["engine_request_id"] = "shared-engine-rid"
        result["aux_tcp_writes"] = samples
        if defect == "old_source_empty_destination":
            result["aux_tcp_writes"] = []
        elif defect == "invalid_hash_contents":
            samples[0]["payload_sha256"] = {"private_data": "local-sample"}
        elif defect == "invalid_byte_count":
            samples[0]["payload_bytes"] = True
        elif defect == "invalid_aux_index":
            samples[0]["aux_index"] = 2**31
        if defect == "wrong_checksum":
            samples[0]["payload_sha256"] = "0" * 64
        elif defect == "wrong_slot":
            samples[0]["aux_index"] += 1
        elif defect == "wrong_bytes":
            samples[1]["payload_bytes"] += 1
        elif defect == "wrong_count":
            samples[1]["buffer_count"] += 1
        elif defect == "wrong_room":
            samples[1]["room"] += 1
        elif defect == "wrong_rank":
            samples[1]["rank"] += 1
        elif defect == "duplicate":
            samples.append(dict(samples[0]))
        elif defect == "missing":
            samples.pop()
        elif defect == "reordered":
            samples.reverse()
        return
    if defect == "timeout":
        raise TimeoutError("fixture failure")
    if defect in ("old_source", "old_source_empty_destination"):
        return
    rows = [{"rank": r["rank"], "gpu_id": r["gpu_id"], "complete_direct_kv": True,
             "reviewed_state_slots_covered": False, "observed_sync_aux": False,
             "aux_tcp_sends": [s for s in samples if s["rank"] == r["rank"]]} for r in result["ranks"]]
    observed = defect != "tail_loss"
    receipt = {"schema": 1, "scope": scope, "request_id": marker, "status": "observed" if observed else "unconfirmed",
               "producer_tail_verified": observed, "diagnostic_sha256": "a" * 64,
               "route": {k: result["route"][k] for k in ("marker_source", "observed_marker", "path", "bootstrap_room")} if observed else None,
               "engine_request_id": ("prefill-local-rid" if defect == "role_local_rids" else "shared-engine-rid") if observed else None,
               "ranks": rows if observed else []}
    reply["result"] = {"engine_identity": result["engine_identity"], "diagnostic": receipt}


def extend_with_content_observations(task, reply):
    role = reply["scope"]["role"]
    reviewed = next(node for node in task["review"]["scope"]["nodes"] if node["role"] == "prefill")
    extend_with_tcp_observations(task, reply, "role_local_rids")
    observed = reply["result"]
    ranks = observed["diagnostic"]["ranks"] if role == "prefill" else observed["ranks"]
    for row in ranks:
        rank = row["rank"]
        state = int("mamba" in reviewed["pd_state_manifest"]["ranks"][rank]["required_types"])
        location = digest({"room": 123, "rank": rank, "pages": [8, 9], "state_slot": 5 if state else None})
        content = {"pages": 2, "kv_buffers": 4, "kv_bytes": 32, "state_buffers": state, "state_bytes": state * 4,
                   "segments": 8 + state, "layout_sha256": digest([2, 4, state]),
                   "payload_sha256": digest([rank, "fixture keys and values", state])}
        if role == "prefill":
            row.update(reviewed_state_slots_covered=True, transfer_source=content, destination_location_sha256=location)
        else:
            row.update(received_content=content, received_location_sha256=location)


@pytest.mark.parametrize("case", ["matched", "role_local_rids", "wrong_checksum", "wrong_slot", "wrong_bytes", "wrong_count",
                                  "wrong_room", "wrong_rank", "duplicate", "missing", "reordered", "tail_loss",
                                  "old_destination", "old_source", "old_source_empty_destination", "timeout"])
def test_host_checks_both_auxiliary_observers_and_keeps_the_original_checkpoint(site, case):
    adapter, task, transport, _ = site
    transport.content = False
    task["site_readiness"] = adapter.wait_ready(task, lambda: True)
    transport.mutate = lambda action, reply: extend_with_tcp_observations(task, reply, case) if action == "collect" else None
    saved = []
    def publish(row):
        saved.append(copy.deepcopy(row))
    if case == "timeout":
        with pytest.raises(TimeoutError):
            adapter.verify_and_record(task, publish)
    else:
        evidence = adapter.verify_and_record(task, publish)
        assert evidence["passed"] is False and evidence["status"] == "diagnostic_only"
    assert [node for node, action, _ in transport.calls if action == "collect"] == [
        next(n["server_id"] for n in task["plan"]["nodes"] if n["role"] == role) for role in ("decode", "prefill")]
    assert "prefill" not in saved[1] and saved[1]["decode"]["status"] == "collected"
    final = saved[-1]
    audit = final["auxiliary_tcp"]
    assert (audit["status"] == "matched") == (case in ("matched", "role_local_rids"))
    if case in ("matched", "role_local_rids"):
        assert audit["ranks"] == 1 and audit["buffers"] == 2 and audit["payload_bytes"] == 9
    if case == "timeout":
        assert final["prefill"]["status"] == "unconfirmed" and final["decode"]["receipt"]["aux_tcp_writes"]


@pytest.mark.parametrize("case", ["matched", "missing_rank_writes", "missing_commit", "rank_swapped", "different_gpu", "conflicting_decode_rids"])
def test_tcp_verdict_requires_all_buffers_and_commits_on_each_physical_rank(site, case):
    from pilot_infra.pd_site_collection import auxiliary_tcp_result

    _, task, _, _ = site
    for node in task["plan"]["nodes"]:
        node["gpu_ids"] = [7, 4] if node["role"] == "prefill" else [2, 5]
    observed = simulated_evidence(task)["kv_transfer"]
    bound = {}
    for role, key in (("decode", "destination_evidence"), ("prefill", "source_evidence")):
        reply = {"scope": {"role": role}, "result": {"engine_identity": {}, "ranks": observed[key],
                 "route": next(r for r in observed["route_evidence"] if r["role"] == role)}}
        extend_with_tcp_observations(task, reply, "matched")
        bound[role] = reply["result"]
    dst = bound["decode"]
    if case == "missing_rank_writes":
        dst["aux_tcp_writes"] = dst["aux_tcp_writes"][:2]
    elif case == "missing_commit":
        dst["ranks"].pop()
    elif case == "rank_swapped":
        dst["aux_tcp_writes"][-1]["rank"] = 0
    elif case == "different_gpu":
        dst["ranks"][1]["gpu_id"] = 2
    elif case == "conflicting_decode_rids":
        dst["ranks"][1]["engine_request_id"] = "another-local-decode-generation"
    result = auxiliary_tcp_result(task, bound["prefill"]["diagnostic"], dst)
    assert (result["status"] == "matched") == (case == "matched")
    if case == "matched":
        assert result["ranks"] == 2 and result["buffers"] == 4 and result["payload_bytes"] == 18


@pytest.mark.parametrize("case", ["invalid_hash_contents", "invalid_byte_count", "invalid_aux_index"])
def test_malformed_destination_writes_never_reach_host_archives(site, case):
    adapter, task, transport, _ = site
    transport.content = False
    task["site_readiness"] = adapter.wait_ready(task, lambda: True)
    transport.mutate = lambda action, reply: extend_with_tcp_observations(task, reply, case) if action == "collect" else None
    saved = []
    with pytest.raises(ValueError, match="辅助缓冲区"):
        adapter.verify_and_record(task, lambda row: saved.append(copy.deepcopy(row)))
    assert saved[-1]["decode"] == {"status": "unconfirmed"}
    assert saved[-1]["prefill"]["status"] == "collected"
    assert saved[-1]["auxiliary_tcp"] == {"status": "unconfirmed", "reason": "observation_missing"}
    assert "local-sample" not in json.dumps(saved)


@pytest.mark.parametrize(("action", "mutate"), [
    ("admit", lambda reply: reply["result"].update(lease_expiry=False)),
    ("admit", lambda reply: reply.update(nonce="previous_reply")),
    ("probe", lambda reply: reply["result"].update(output="wrong completion")),
    ("collect", lambda reply: reply["result"]["ranks"].pop()),
    ("collect", lambda reply: reply["result"]["route"].update(role="decode")),
    ("collect", lambda reply: reply["result"]["engine_identity"].update(runtime_sha256="2"*64)),
    ("collect", lambda reply: reply["result"]["engine_identity"].update(container_id="2"*64)),
    ("fence", lambda reply: reply["scope"].update(run_id="e" * 32)),
    ("close_observation", lambda reply: reply["scope"].update(run_id="e" * 32)),
    ("close_observation", lambda reply: reply["result"].update(closed=1)),
    ("close_observation", lambda reply: reply["result"].update(restored=True)),
    ("restoration", lambda reply: reply["result"]["remaining"].update(listeners=1)),
    ("restoration", lambda reply: reply["result"].update(before_sha256=None)),
    ("restoration", lambda reply: reply["result"].update(after_sha256="a" * 64)),
])
def test_unbound_replies_and_failed_independent_checks_block(site, action, mutate):
    adapter, task, transport, _ = site
    transport.content = False
    task["site_baselines"] = adapter.capture_baselines(task)
    task["site_readiness"] = adapter.wait_ready(task, lambda: True)
    transport.mutate = lambda name, reply: mutate(reply) if name == action else None
    with pytest.raises(ValueError):
        if action == "admit":
            adapter.preflight(task, {"ready_for_review": True, "nodes": task["review"]["scope"]["nodes"]})
        elif action in {"probe", "collect"}:
            adapter.verify(task)
        else:
            adapter.fence_and_stop(task, task["plan"]["nodes"][0])


def test_fencing_an_untouched_node_needs_no_launch_or_preexisting_baseline(site):
    adapter, task, transport, _ = site
    def untouched(action, reply):
        if action == "settle":
            reply["result"].update(submitted=False, baseline_sha256=None)
        if action == "restoration":
            reply["result"]["before_sha256"] = None
    transport.mutate = untouched
    result = adapter.fence_and_stop(task, task["plan"]["nodes"][0])
    assert result["submitted"] is False and result["restored"]
    assert [a for _, a, _ in transport.calls][-4:] == ["fence", "settle", "close_observation", "restoration"]


def cold_start_clock(adapter, task, *, available=120):
    clock = {"now": 1000, "sleeps": []}
    def sleep(seconds):
        clock["sleeps"].append(seconds)
        clock["now"] += seconds
    adapter.clock = adapter.monotonic = lambda: clock["now"]
    adapter.sleep = sleep
    task["deadline"] = clock["now"] + available
    return clock


def pending(observation, state):
    return {k: state if k == "state" else observation[k] for k in (
        "run_id", "review_digest", "role", "server_id", "node_identity", "state")}


def test_cold_start_waits_for_router_and_rechecks_every_engine_each_round(site):
    adapter, task, transport, _ = site
    clock = cold_start_clock(adapter, task)
    observed = {"prefill": 0, "decode": 0}
    def loading(action, reply):
        if action != "readiness":
            return
        role = reply["scope"]["role"]
        observed[role] += 1
        if role == "prefill" and observed[role] < 6:
            reply["result"]["router"] = pending(reply["result"]["router"], "loading")
        if role == "decode" and observed[role] == 1:
            reply["result"]["engine"] = pending(reply["result"]["engine"], "boot")
    transport.mutate = loading
    changes = []
    ready = adapter.wait_ready(task, lambda: True, on_change=changes.append)
    assert ready["node-0"]["router"]["state"] == ready["node-1"]["engine"]["state"] == "ready"
    assert observed == {"prefill": 6, "decode": 6}
    assert clock["sleeps"] == [1, 2, 4, 8, 8]
    assert [(s["node-0"]["router"]["state"], s["node-1"]["engine"]["state"]) for s in changes] == [
        ("loading", "boot"), ("loading", "ready"), ("ready", "ready")]
    assert not any(action in {"probe", "launch"} for _, action, _ in transport.calls)


def test_formerly_ready_engine_may_fail_during_peer_warmup(site):
    adapter, task, transport, _ = site
    clock = cold_start_clock(adapter, task)
    def failure(action, reply):
        if action == "readiness" and reply["scope"]["role"] == "decode":
            reply["result"]["engine"] = pending(reply["result"]["engine"], "loading")
        if action == "readiness" and reply["scope"]["role"] == "prefill" and clock["sleeps"]:
            reply["result"]["engine"] = pending(reply["result"]["engine"], "failed")
    transport.mutate = failure
    changes = []
    with pytest.raises(ValueError, match="prefill engine 冷启动失败"):
        adapter.wait_ready(task, lambda: True, on_change=changes.append)
    assert changes[-1]["node-0"]["engine"]["state"] == "failed"
    assert sum(action == "readiness" for _, action, _ in transport.calls) == 3
    assert not any(action in {"probe", "launch"} for _, action, _ in transport.calls)


@pytest.mark.parametrize("cause", ["expired", "stopped", "stopped_between_nodes", "unknown", "foreign",
                                   "wrong_model", "wrong_gpu", "wrong_port", "no_container"])
def test_cold_start_terminal_conditions_never_send_a_probe(site, cause):
    adapter, task, transport, _ = site
    clock = cold_start_clock(adapter, task, available=2.5)
    def change(action, reply):
        if action != "readiness":
            return
        engine = reply["result"]["engine"]
        if cause in {"expired", "stopped", "stopped_between_nodes", "unknown"}:
            reply["result"]["engine"] = pending(engine, "unknown" if cause == "unknown" else "loading")
        elif cause == "foreign":
            engine["run_id"] = "c"*32
        elif cause == "wrong_model":
            engine["model_digest"] = "0"*64
        elif cause == "wrong_gpu":
            engine["gpu_ids"] = [False]
        elif cause == "no_container":
            engine["container_id"] = "missing"
        elif "router" in reply["result"]:
            reply["result"]["router"]["port"] = 1234
    transport.mutate = change
    def active():
        if cause == "stopped_between_nodes":
            return not any(a == "readiness" for _, a, _ in transport.calls)
        return not (cause == "stopped" and clock["sleeps"])
    with pytest.raises(TimeoutError if cause == "expired" else ValueError):
        adapter.wait_ready(task, active)
    if cause == "expired":
        assert clock["sleeps"] == [1, 1.5]
    if cause == "stopped_between_nodes":
        assert sum(a == "readiness" for _, a, _ in transport.calls) == 1
    assert not any(a in {"probe", "launch"} for _, a, _ in transport.calls)


def test_untouched_node_with_persisted_baseline_cannot_lose_or_replace_it(site):
    adapter, task, transport, _ = site
    with pytest.raises(ValueError, match="原始状态"):
        adapter.launch(task, task["plan"]["nodes"][0])
    task["site_baselines"] = adapter.capture_baselines(task)
    def changed(action, reply):
        if action == "settle":
            reply["result"].update(submitted=False, baseline_sha256=None)
        if action == "restoration":
            reply["result"].update(before_sha256="c"*64, after_sha256="c"*64)
    transport.mutate = changed
    with pytest.raises(ValueError, match="现场摘要"):
        adapter.fence_and_stop(task, task["plan"]["nodes"][0])


@pytest.mark.parametrize("mode", ["ssh_chain", "existing_tunnel", "local", "manual"])
def test_authenticated_transports_and_changed_jump_identity(site, mode):
    adapter, task, transport, servers = site
    node, row = task["plan"]["nodes"][0], task["review"]["scope"]["nodes"][0]
    route = servers[node["server_id"]]["connection"]
    route["transport"] = mode
    if mode in {"local", "manual"}:
        with pytest.raises(ValueError, match="站点身份"):
            adapter.inspect_node(task["plan"], node, row)
        return
    if mode == "ssh_chain":
        route["jumps"] = [{"fingerprint": "SHA256:" + "a"*43}]
    row.update(adapter.inspect_node(task["plan"], node, row))
    task["review"]["digest"] = digest(task["review"]["scope"])
    adapter.fence(task, node)
    if mode == "ssh_chain":
        prior = len(transport.calls)
        route["jumps"][0]["fingerprint"] = "SHA256:" + "b"*43
        with pytest.raises(ValueError, match="绑定"):
            adapter.fence(task, node)
        route["jumps"][0]["fingerprint"] = None
        with pytest.raises(ValueError, match="站点身份"):
            adapter.inspect_node(task["plan"], node, row)
        assert len(transport.calls) == prior


def test_no_site_file_and_untrusted_configuration(tmp_path):
    assert load_pd_site_adapter(tmp_path) is None
    for node in (
        {"control_uid": 123, "observer_uid": 123}, {"control_uid": 0, "observer_uid": 123},
        {"control_uid": True, "observer_uid": 123}, {"control_uid": 1, "observer_uid": 2, "command": "anything"},
    ):
        write_config(tmp_path, {"node-0": node})
        with pytest.raises(ValueError, match="站点配置"):
            load_pd_site_adapter(tmp_path)


@pytest.mark.parametrize("defect", [
    None, "misrouted", "writable_directory", "socket_owner", "public_socket",
    "peer_uid", "over_budget", "truncated", "duplicate",
])
def test_fixed_ssh_relay_checks_kernel_peer_and_frame_before_return(monkeypatch, defect):
    # Emulate Linux stat and socket syscalls so these fail-closed cases also run on Windows.
    request = {"protocol": PROTOCOL, "action": "launch" if defect == "misrouted" else "inventory",
               "expires_at": time.time() + 20}
    args = {"request": request, "endpoint": "observer", "uid": 102, "timeout": 10}
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(args)))
    output = io.StringIO()
    monkeypatch.setattr(sys, "stdout", output)
    path = "/run/pilot-pd/observer/agent.sock"
    def lstat(name):
        if name == path:
            return SimpleNamespace(st_uid=101 if defect == "socket_owner" else 102,
                                   st_mode=stat.S_IFSOCK | (0o666 if defect == "public_socket" else 0o660))
        assert name in {"/run", "/run/pilot-pd", "/run/pilot-pd/observer"}
        return SimpleNamespace(st_uid=102 if name.endswith("observer") else 0,
                               st_mode=stat.S_IFDIR | (0o777 if defect == "writable_directory" else 0o755))
    monkeypatch.setattr(os, "lstat", lstat)
    monkeypatch.setattr(socket, "AF_UNIX", 1, raising=False)
    monkeypatch.setattr(socket, "SO_PEERCRED", 17, raising=False)
    body = b'{"ok":true,"ok":false}' if defect == "duplicate" else b'{"ok":true}'
    size = 2 * 1024**2 + 1 if defect == "over_budget" else len(body)
    raw = io.BytesIO(struct.pack("!I", size) + (body[:-1] if defect == "truncated" else body))
    class Client:
        def __enter__(self):
            return self
        def __exit__(self, *_):
            return False
        def settimeout(self, value):
            assert 0 < value <= 10
        def connect(self, dest):
            assert dest == path
        def getsockopt(self, level, option, length):
            assert (level, option, length) == (socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
            return struct.pack("3i", 673, 101 if defect == "peer_uid" else 102, 1004)
        def sendall(self, frame):
            size, = struct.unpack("!I", frame[:4])
            assert len(frame) == size + 4 and json.loads(frame[4:]) == request
        def shutdown(self, how):
            assert how == socket.SHUT_WR
        def recv(self, count):
            return raw.read(min(count, 3))
    monkeypatch.setattr(socket, "socket", lambda *args: Client())
    if defect is None:
        _relay()
        assert json.loads(output.getvalue()) == {"ok": True}
    else:
        with pytest.raises((ValueError, EOFError)):
            _relay()


@pytest.mark.skipif(sys.platform != "linux", reason="Linux AF_UNIX SO_PEERCRED")
@pytest.mark.parametrize("case", ["ok", "foreign_uid", "oversize"])
def test_real_unix_peer_authentication_and_frame_limits(case):
    # Short paths also work with deeply nested pytest run directories.
    with tempfile.TemporaryDirectory(prefix="pd-site-") as root, socket.socket(socket.AF_UNIX) as listener:
        name = root + "/agent.sock"
        listener.bind(name)
        listener.listen(1)
        listener.settimeout(2)
        received = []
        def serve():
            client, _ = listener.accept()
            with client:
                client.settimeout(2)
                with client.makefile("rb") as stream:
                    header = stream.read(4)
                    if not header:
                        return
                    length, = struct.unpack("!I", header)
                    received.append(json.loads(stream.read(length)))
                if case == "oversize":
                    client.sendall(struct.pack("!I", 2 * 1024**2 + 1))
                else:
                    client.sendall(struct.pack("!I", 2) + b"{}")
        thread = threading.Thread(target=serve)
        thread.start()
        try:
            uid = os.geteuid()
            if case == "ok":
                assert _socket_exchange(name, uid, {"op": "test"}, 2) == {}
            else:
                with pytest.raises(ValueError):
                    _socket_exchange(name, uid + int(case == "foreign_uid"), {"op": "test"}, 2)
        finally:
            thread.join(3)
        assert not thread.is_alive()
        assert received == ([] if case == "foreign_uid" else [{"op": "test"}])
