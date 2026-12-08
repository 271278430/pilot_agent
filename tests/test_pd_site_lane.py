"""Bind the CPU echo to a reviewed task, two original carriers and both byte directions."""

import base64
import hashlib
import json
import sqlite3
from types import SimpleNamespace

import pytest

from pilot_infra import pd_site_lane as lane
from pilot_infra.pd_site_lane_host import probe_reviewed_lane


def owner(change=None):
    task = {
        "id": "a" * 32,
        "status": "draft",
        "plan_digest": "b" * 64,
        "review": {"digest": "c" * 64},
        "plan": {
            "mode": "sglang_pd",
            "pd_transport": "ssh_tcp",
            "nodes": [
                {"role": role, "server_id": "node-" + role, "ports": {"bootstrap": 31002}}
                for role in ("prefill", "decode")
            ],
        },
    }
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE pd_tasks(id TEXT,data TEXT)")
    db.execute("INSERT INTO pd_tasks VALUES(?,?)", (task["id"], json.dumps(task)))
    db.commit()
    bodies = []

    def call(t, n, action, body):
        assert t == task and action == "lane_probe"
        step = body["step"]
        bodies.append((n["role"], step))
        bound = lane.binding(
            {
                "task_id": task["id"],
                "plan_digest": task["plan_digest"],
                "review_digest": task["review"]["digest"],
            },
            body["challenge"],
        )
        offer = lane.packet("offer", bound, b"a" * 16, b"")
        reply = lane.packet("reply", bound, b"b" * 16, hashlib.sha256(offer).digest())
        sent = offer if step != "reply" else reply
        rec = {
            "binding": bound,
            "step": step,
            "port": 31002,
            "netns": [4, 88 if step == "reply" else 77],
            "bytes": lane.PACKET_BYTES,
            "carrier_id": ("e" if step == "reply" else "f") * 64,
            "sent": hashlib.sha256(sent).hexdigest(),
            "received": None
            if step == "offer"
            else hashlib.sha256(offer if step == "reply" else reply).hexdigest(),
        }
        if step != "confirm":
            rec["packet"] = base64.b64encode(sent).decode("ascii")
        if step != "offer":
            assert lane.unpack(body["packet"]) == (offer if step == "reply" else reply)
        if change and step == change[0]:
            rec.update(change[1])
        return rec

    svc = SimpleNamespace(
        get=lambda _: task,
        store=SimpleNamespace(db=lambda: db),
        adapter=SimpleNamespace(_call=call),
    )
    return svc, db, task, bodies


def test_verified_exchange_preserves_measurements_without_packet_payloads():
    svc, db, task, calls = owner()
    out = probe_reviewed_lane(svc, task["id"])
    assert calls == [("prefill", "offer"), ("decode", "reply"), ("prefill", "confirm")]
    assert (
        out["bytes_each_direction"] == 4096
        and out["passed"]
        and out["scope"] == "cpu_carrier_probe"
    )
    stored = json.loads(db.execute("SELECT data FROM pd_tasks").fetchone()[0])["last_carrier_probe"]
    assert out == stored and "packet" not in json.dumps(stored)
    db.close()


@pytest.mark.parametrize(
    "change",
    [
        ("offer", {"packet": "foreign"}),
        ("reply", {"received": "0" * 64}),
        ("confirm", {"carrier_id": "a" * 64}),
        ("confirm", {"netns": [4, 333]}),
    ],
)
def test_foreign_or_corrupt_receipts_cannot_be_saved(change):
    svc, db, task, _ = owner(change)
    with pytest.raises(ValueError):
        probe_reviewed_lane(svc, task["id"])
    assert "last_carrier_probe" not in db.execute("SELECT data FROM pd_tasks").fetchone()[0]
    db.close()


def test_rereview_after_offer_stops_before_forwarding_to_decode():
    svc, db, task, calls = owner()
    # Rechecking an unchanged plan can yield the same digest. Each fresh review
    # still supersedes requests that were in flight under the previous one.
    svc.get = lambda _: dict(task, review_revision=1) if calls else task
    with pytest.raises(ValueError, match="测试期间已变更"):
        probe_reviewed_lane(svc, task["id"])
    assert calls == [("prefill", "offer")]
    assert "last_carrier_probe" not in json.loads(db.execute("SELECT data FROM pd_tasks").fetchone()[0])
    db.close()


def test_invalid_role_or_replaced_bound_traffic_is_rejected_before_docker_dispatch():
    runner = lane.CarrierProbe(None)
    import time

    body = {
        "step": "reply",
        "challenge": "b" * 32,
        "deadline": int(time.time()) + 5,
        "packet": base64.b64encode(bytes(lane.PACKET_BYTES)).decode("ascii"),
    }
    scope = {
        "task_id": "c" * 32,
        "plan_digest": "a" * 64,
        "review_digest": "f" * 64,
        "role": "prefill",
    }
    with pytest.raises(ValueError, match="Invalid scoped"):
        runner.run(scope, body, body["deadline"])
    with pytest.raises(ValueError, match="Foreign request"):
        runner.run({**scope, "role": "decode"}, body, body["deadline"])
