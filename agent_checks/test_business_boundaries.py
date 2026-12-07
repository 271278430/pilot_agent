"""Exercise business admission without contacting any machine or GPU."""

import pytest

from pilot_infra.distributed_service import DistributedService
from pilot_infra.node_authority import require_operation
from pilot_infra.resource_registry import ResourceRegistry
from pilot_infra.service import InfraService


def test_registered_machine_starts_in_observation_mode(tmp_path):
    registry = ResourceRegistry(tmp_path)
    server = registry.save({"request_id": "machine-fixture", "server_id": "node-a", "expected_revision": 0,
                            "label": "Node A", "enabled": True,
                            "connection": {"transport": "manual", "origin": "pilot_host"}})
    assert server["policy"]["mode"] == "observe"
    with pytest.raises(ValueError, match="观察"):
        require_operation(server, "inference")


def test_cross_machine_plan_is_idempotent_and_execution_stays_closed(tmp_path):
    distributed = DistributedService(InfraService(tmp_path))
    plan = {"request_id": "plan-fixture", "title": "PD fixture", "mode": "sglang_pd",
            "pd_transport": "ssh_tcp", "served_model_name": "fixture", "nodes": [
                {"server_id": "node-a", "role": "prefill", "address": "10.1.0.1", "gpu_ids": [0],
                 "model_asset": "model", "image_asset": "engine", "ports": {"api": 12001, "bootstrap": 12002, "router": 12003}},
                {"server_id": "node-b", "role": "decode", "address": "10.1.0.2", "gpu_ids": [0],
                 "model_asset": "model", "image_asset": "engine", "ports": {"api": 13001}},
            ]}
    created = distributed.create(plan)
    assert distributed.create(plan)["id"] == created["id"]
    check = distributed.preflight(plan)
    assert not check["ready_for_execution"] and check["execution_blockers"]
    with pytest.raises(ValueError, match="执行器尚未接入"):
        distributed.start(created["id"], "0" * 64)
    assert distributed.get(created["id"])["status"] == "draft"
