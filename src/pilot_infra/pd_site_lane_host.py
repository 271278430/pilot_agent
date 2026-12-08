"""Owner-side fixed CPU exchange over both registered site control transports."""

import hashlib
import json
import re
import time
import uuid

from .pd_site_lane import PACKET_BYTES, _check_output, binding, packet, unpack


def probe_reviewed_lane(service, task_id):
    task = service.get(task_id)
    plan, review = task["plan"], task.get("review")
    if (
        task["status"] != "draft"
        or task.get("run_id")
        or not isinstance(review, dict)
        or plan["mode"] != "sglang_pd"
        or plan["pd_transport"] != "ssh_tcp"
    ):
        raise ValueError("需要已审阅且尚未启动的 SSH/TCP PD 任务")
    if service.adapter is None or not callable(getattr(service.adapter, "_call", None)):
        raise ValueError("该任务需要已登记的 PD 站点控制服务")
    nodes = {n["role"]: n for n in plan["nodes"]}
    if set(nodes) != {"prefill", "decode"} or len({n["server_id"] for n in nodes.values()}) != 2:
        raise ValueError("需要两个已审阅的独立节点")
    challenge = uuid.uuid4().hex
    end = int(time.time()) + 85
    scope = {
        "task_id": task["id"],
        "plan_digest": task["plan_digest"],
        "review_digest": review["digest"],
    }
    bound = binding(scope, challenge)
    port = nodes["prefill"]["ports"]["bootstrap"]

    def require_original_review(current):
        if (current.get("review_revision") != task.get("review_revision") or current.get("review") != review
                or current.get("plan_digest") != task["plan_digest"] or current["status"] != "draft" or current.get("run_id")):
            raise ValueError("任务在测试期间已变更，原站点保留本轮回执")

    def step(role, phase, forward=None):
        require_original_review(service.get(task_id))
        body = {"step": phase, "challenge": challenge, "deadline": end}
        if forward is not None:
            body["packet"] = forward
        result = service.adapter._call(task, nodes[role], "lane_probe", body)
        if not isinstance(result, dict) or not re.fullmatch(
            r"[0-9a-f]{64}", str(result.get("carrier_id"))
        ):
            raise ValueError("站点未能确认本次承载容器")
        row = {k: v for k, v in result.items() if k != "carrier_id"}
        _check_output(row, phase, bound, port)
        return result

    offer = step("prefill", "offer")
    outgoing = unpack(offer["packet"])
    if outgoing != packet("offer", bound, outgoing[:16], b""):
        raise ValueError("Prefill 探测载荷不属于本任务")
    reply = step("decode", "reply", offer["packet"])
    returning = unpack(reply["packet"])
    if (
        reply["received"] != offer["sent"]
        or returning != packet("reply", bound, returning[:16], hashlib.sha256(outgoing).digest())
        or offer["carrier_id"] == reply["carrier_id"]
    ):
        raise ValueError("Decode 回执与原请求或节点身份不符")
    confirm = step("prefill", "confirm", reply["packet"])
    if (
        confirm["received"] != reply["sent"]
        or confirm["sent"] != offer["sent"]
        or confirm["netns"] != offer["netns"]
        or confirm["carrier_id"] != offer["carrier_id"]
    ):
        raise ValueError("应答没有返回原 Prefill TCP 会话")
    result = {
        "scope": "cpu_carrier_probe",
        "path": "prefill_ssh_owner_ssh_decode",
        "passed": True,
        "challenge": challenge,
        "review_digest": review["digest"],
        "port": port,
        "bytes_each_direction": PACKET_BYTES,
        "request_sha256": offer["sent"],
        "response_sha256": reply["sent"],
        "observed_at": time.time(),
        "participants": {
            role: {
                "server_id": nodes[role]["server_id"],
                "carrier_id": r["carrier_id"],
                "netns": r["netns"],
            }
            for role, r in (("prefill", offer), ("decode", reply))
        },
    }
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        current = json.loads(
            db.execute("SELECT data FROM pd_tasks WHERE id=?", (task_id,)).fetchone()[0]
        )
        require_original_review(current)
        current["last_carrier_probe"] = result
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(current), task_id))
    return result
