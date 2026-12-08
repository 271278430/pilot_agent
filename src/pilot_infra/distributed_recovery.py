"""Fenced recovery of an existing distributed run through registered node workers."""

import re

from .asset_service import AssetService
from .fleet_transport import FleetTransport
from .resource_registry import ResourceRegistry
from .store import digest


def restoration_observation(receipt, *, required=False, baseline=None):
    """Project an independently checked before/after observation for the task record."""
    fields = ("submitted", "before_sha256", "after_sha256", "remaining")
    if not required and not any(key in receipt for key in fields):
        return {}
    submitted = receipt.get("submitted")
    before, after = receipt.get("before_sha256"), receipt.get("after_sha256")
    counts = receipt.get("remaining")
    resources = {"containers", "processes", "listeners", "workspaces", "leases"}
    if (type(submitted) is not bool or "before_sha256" not in receipt
            or not isinstance(after, str) or not re.fullmatch(r"[0-9a-f]{64}", after)
            or (before != after and (submitted or before is not None))
            or (required and ((baseline is not None and before != baseline) or (submitted and baseline is None)))
            or not isinstance(counts, dict) or set(counts) != resources
            or any(type(count) is not int or count != 0 for count in counts.values())):
        raise ValueError("节点恢复回执缺少匹配的现场摘要或有未回收的资源")
    return {"submitted": submitted, "before_sha256": before, "after_sha256": after, "remaining": dict(counts)}


def node_restoration(task, server_id, receipt, *, required):
    observation = restoration_observation(receipt, required=required, baseline=task.get("site_baselines", {}).get(server_id))
    if required and observation["submitted"] is False:
        # Older runs may only have a readiness snapshot. An intent alone is inconclusive.
        snapshots = task.get("site_readiness", {}).get(server_id, {})
        ready = any(component.get("state") == "ready" and component.get("run_id") == task["run_id"]
                    and component.get("review_digest") == task["review"]["digest"]
                    and component.get("server_id") == server_id for component in snapshots.values())
        if server_id in task.get("site_submissions", []) or ready:
            raise ValueError("站点结算与本运行已确认的启动记录矛盾")
    return observation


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
            if (server["id"] != server_id or executor.get("server_id") != server_id
                    or not self._reviewed_executor(executor, reviewed["executor_digest"])
                    or executor.get("node_identity") != reviewed["node_identity"]
                    or epoch != reviewed["executor_epoch"] or not re.fullmatch(r"[a-f0-9]{32}", epoch)):
                raise ValueError("Original executor or node binding changed")
            if server["revision"] != reviewed["server_revision"]:
                # Revocation must still allow settlement of the original job.
                # Never contact a redirected host or reuse superseded credentials.
                snapshot = executor.get("server_snapshot")
                if (not isinstance(snapshot, dict) or snapshot.get("id") != server_id
                        or snapshot.get("revision") != reviewed["server_revision"]
                        or not isinstance(snapshot.get("connection"), dict) or not snapshot["connection"]
                        or snapshot["connection"] != server.get("connection")
                        or snapshot.get("docker") != server.get("docker")):
                    raise ValueError("Original node connection or credential binding changed")
                server = snapshot
            run = {"run_id": task["run_id"], "task_id": task["id"],
                   "executor_epoch": epoch, "scope_digest": review_digest}
        except (KeyError, TypeError, AttributeError) as exc:
            raise ValueError("Distributed recovery binding is incomplete") from exc

        return server, executor, run

    @staticmethod
    def _reviewed_executor(executor, expected_digest):
        if digest(executor) == expected_digest:
            return True
        if executor.get("enabled") is not False or executor.get("configuring") is not False:
            return False
        # Disabling updates these two admission flags. All operational fields,
        # including the original route, worker hash and directories, stay bound.
        enabled_record = {**executor, "enabled": True}
        if digest(enabled_record) == expected_digest:
            return True
        enabled_record.pop("configuring")  # Some registrations omit this default.
        return digest(enabled_record) == expected_digest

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
