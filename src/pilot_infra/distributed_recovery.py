"""Fenced recovery of an existing distributed run through registered node workers."""

import re

from .asset_service import AssetService
from .fleet_transport import FleetTransport
from .resource_registry import ResourceRegistry
from .store import digest


class DistributedRecoveryAdapter:
    """Conservatively settle existing runs; this adapter cannot launch a service."""

    def __init__(self, root, *, assets=None, registry=None, transport=None):
        self.registry = registry or ResourceRegistry(root)
        self.assets = assets or AssetService(root)
        self.transport = transport or FleetTransport(root)

    def _binding(self, task, node):
        try:
            plan, review = task["plan"], task["review"]
            scope, review_digest = review["scope"], review["digest"]
            server_id = node["server_id"]
            reviewed = [row for row in scope["nodes"] if row.get("server_id") == server_id]
            if (node not in plan["nodes"] or len(reviewed) != 1 or digest(plan) != task["plan_digest"]
                    or scope.get("plan_digest") != task["plan_digest"] or digest(scope) != review_digest
                    or not re.fullmatch(r"[a-f0-9]{64}", review_digest)
                    or not re.fullmatch(r"[a-f0-9]{32}", task["id"])
                    or not re.fullmatch(r"[a-f0-9]{32}", task["run_id"])):
                raise ValueError("Distributed run or review identity changed")
            reviewed = reviewed[0]
            executor = self.assets.executor(server_id, cleanup=True)
            server = self.registry.get(server_id)
            epoch = executor["probe"]["executor_epoch"]
            if (server["revision"] != reviewed["server_revision"]
                    or digest(executor) != reviewed["executor_digest"]
                    or executor.get("node_identity") != reviewed["node_identity"]
                    or epoch != reviewed["executor_epoch"] or not re.fullmatch(r"[a-f0-9]{32}", epoch)):
                raise ValueError("Original executor or node binding changed")
            run = {"run_id": task["run_id"], "task_id": task["id"],
                   "executor_epoch": epoch, "scope_digest": review_digest}
        except (KeyError, TypeError, AttributeError) as exc:
            raise ValueError("Distributed recovery binding is incomplete") from exc

        return server, executor, run

    def _call(self, server, executor, run, action):
        result = self.transport.call(server, executor, action, {"scope": run})
        if (not isinstance(result, dict) or result.get("fenced") is not True
                or result.get("run_id") != run["run_id"] or result.get("task_id") != run["task_id"]
                or type(result.get("restored")) is not bool):
            raise ValueError("Node returned an unbound recovery receipt")
        return result

    def fence(self, task, node):
        server, executor, run = self._binding(task, node)
        self._call(server, executor, run, "fence_distributed")
        return {"fenced": True, "run_id": run["run_id"], "server_id": node["server_id"]}

    def settle(self, task, node):
        server, executor, run = self._binding(task, node)
        result = self._call(server, executor, run, "fenced_empty")
        if not result["restored"]:
            result = self._call(server, executor, run, "fenced_settle")
        return {"fenced": True, "restored": result["restored"], "run_id": run["run_id"],
                "server_id": node["server_id"]}

    def fence_and_stop(self, task, node):
        self.fence(task, node)
        return self.settle(task, node)
