import copy
import threading
import time
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from pilot_infra.pd_attention_dp_native import native_listener_identity
from pilot_infra.pd_gateway_host import forward_probe, gateway_route
from pilot_infra.pd_site_adapter import SiteReceiptUnavailable
from pilot_infra.store import digest
from tests.test_pd_host_lifecycle import dp2_collection_fixture


def enrolled_route():
    task, _, receipts = dp2_collection_fixture()
    task["plan"]["pd_dp_protocol"] = "attention_dp2_gateway_v1"
    task["plan_digest"] = digest(task["plan"])
    task["review"]["scope"]["plan_digest"] = task["plan_digest"]
    holders = {}
    scope = task["review"]["scope"]
    for index, (node, row) in enumerate(zip(task["plan"]["nodes"], scope["nodes"], strict=True)):
        role = row["role"]
        address = f"127.0.0.{2+index}"
        ranks = copy.deepcopy(receipts[role]["dp2_diagnostic"]["before"]["ranks"])
        for rank in ranks:
            i = rank["rank"]
            rpc = {"address": address, "port": 42000+i, "inode": 2100+i}
            data = {"address": address, "port": 43000+i, "inode": 2200+i}
            rank["endpoint"] = [address, 41000+i]
            init = {"role": role, "gpu_id": i, "session_id": f"{address}:{rpc['port']}", "initializer_tid": 500+i,
                    "pid": 50+i, "start_ticks": 66+i, "pid_ns": 77, "net_ns": 88, "rpc": rpc, "data_candidate": data}
            rank["native_init"] = init
            rank["native_listeners"] = native_listener_identity(init, role, rank)
        row["dp_gateway_profile_sha256"] = digest([role, "gateway"])
        holders[role] = {"profile_sha256": row["dp_gateway_profile_sha256"], "holder_id": digest([role, "holder"]),
                         "holder_runtime_sha256": digest([role, "runtime"]), "netns": [4, 88]}
        task["site_readiness"][node["server_id"]]["engine"]["dp_gateway_ranks"] = ranks
    task["dp_gateway_holders"] = holders
    task["review"]["digest"] = digest(scope)
    for components in task["site_readiness"].values():
        for component in components.values():
            component["review_digest"] = task["review"]["digest"]
    task["dp_gateway_startup"] = {}
    for row in scope["nodes"]:
        engine = task["site_readiness"][row["server_id"]]["engine"]
        engine.update(node_identity=row["node_identity"], model_digest=row["model_digest"], image_digest=row["image_digest"],
                      gpu_ids=[r["gpu_id"] for r in engine["dp_gateway_ranks"]])
        task["dp_gateway_startup"][row["server_id"]] = {**engine, "state": "loading"}
    task["deadline"] = time.time()+5
    return task


def test_frame_pump_reuses_only_each_original_ssh_chain_and_closes_it_on_disconnect(tmp_path, monkeypatch):
    from pilot_infra.fleet_transport import FleetTransport

    fleet = FleetTransport(tmp_path)
    task = enrolled_route()
    opened, closed = [], []
    @contextmanager
    def connect(server):
        connection = len(opened)
        opened.append(server["id"])
        try:
            yield connection
        finally:
            closed.append(connection)
    failed = set()
    def exchange(transport, server, command, payload, timeout, *, file_observer):
        assert file_observer and timeout == 15
        if payload["request"]["body"].get("sequence") == 3 and transport not in failed:
            failed.add(transport)
            raise ConnectionResetError()
        return transport
    monkeypatch.setattr(fleet.transport, "connect", connect)
    monkeypatch.setattr(fleet, "_remote_exchange", exchange)
    def frame(role, sequence=0, action="dp_gateway_exchange", **changes):
        server_id = next(n["server_id"] for n in task["plan"]["nodes"] if n["role"] == role)
        server = {"id": server_id, "connection": {"transport": "ssh", "target": {"host": role + ".invalid"}}}
        scope = {"role": role, "server_id": server_id, "task_id": task["id"], "run_id": task["run_id"],
                 "plan_digest": task["plan_digest"], "review_digest": task["review"]["digest"], **changes}
        payload = {"endpoint": "control", "uid": 801, "request": {"action": action, "scope": scope,
                   "body": {"request_id": task["acceptance_probe_id"], "sequence": sequence}}}
        return fleet.observe_files(server, ["python3"], payload, 15)

    with fleet.pd_frame_connections(task):
        for i in range(3):
            assert frame("prefill", i) == 0 and frame("decode", i) == 1
        with pytest.raises(ValueError, match="original task"):
            frame("prefill", run_id="0"*32)
        with pytest.raises(ConnectionResetError):
            frame("prefill", 3)
        assert closed == [0]
        assert frame("prefill", 4) == 2 and frame("decode", 4) == 1
        assert frame("prefill", action="admit") == 3 and 3 in closed
    assert sorted(closed) == list(range(4))
    assert frame("decode") == 4 and closed[-1] == 4


@pytest.mark.parametrize("defect", ["none", "lost_reply", "stale_sequence", "foreign_open", "prepare_partial", "observer_down", "close_unconfirmed"])
def test_host_pumps_only_the_reviewed_route_and_always_closes_both_touched_sites(defect):
    task = enrolled_route()
    _, body, route = gateway_route(task)
    scope = {"request_id": body["request_id"], "route_sha256": route}
    nonce = "1"*32
    outgoing = [{"type": "open", "id": nonce, "rank": 0, "service": "data"},
                {"type": "data", "id": nonce, "seq": 0, "data": "YWJj"}, {"type": "eof", "id": nonce}]
    returning = [{"type": "ready", "id": nonce}, {"type": "ack", "id": nonce, "seq": 0}, {"type": "eof", "id": nonce}]
    seen, delivered, closed, gates = {}, [], [], {}
    generated, done = threading.Event(), threading.Event()
    def call(original, node, action, payload):
        role = node["role"]
        assert original is task
        if action == "dp_gateway_prepare":
            assert payload == body
            holder = body["holders"][role]
            gates[role] = {**holder, "host_pid": 371, "holder_init_pid": 370, "program_sha256": "a"*64,
                           "process": {"pid": 2, "pid_ns": 77, "start_ticks": 12, "net_ns": holder["netns"][1]}}
            return {**scope, "gateway": gates[role] if role != "decode" or defect != "prepare_partial" else {}}
        if action == "dp_gateway_observe":
            assert not generated.is_set() and payload == {**body, "route_sha256": route, "gateway": gates[role]}
            return {**scope, "observing": role != "decode" or defect != "observer_down"}
        if action == "dp_gateway_close":
            closed.append(role)
            done.set()
            return {**scope, "closed": role != "prefill" or defect != "close_unconfirmed",
                    "gateway_receipt": {"gateway": gates[role], "request_id": scope["request_id"]}}
        assert action == "dp_gateway_exchange" and all(payload[k] == v for k, v in scope.items())
        seq = payload["sequence"]
        key = role, seq
        if key in seen:
            last, reply = seen[key]
            assert payload == last and defect == "lost_reply"
            return reply
        frame = payload["frame"]
        stream = outgoing if role == "prefill" else returning
        reply = {**scope, "frame": copy.deepcopy(stream[seq]) if seq < len(stream) else None, "sequence": seq}
        if role == "decode" and frame:
            delivered.append(frame)
        if role == "prefill" and seq == 3:
            assert frame == returning[-1]
            done.set()
        if role == "prefill" and seq == 0:
            if defect == "stale_sequence":
                reply["sequence"] = True
            elif defect == "foreign_open":
                reply["frame"]["target"] = "other"
        seen[key] = (copy.deepcopy(payload), reply)
        if role == "decode" and seq == 1 and defect == "lost_reply":
            raise SiteReceiptUnavailable("reply lost after a single delivery")
        return reply
    site = SimpleNamespace(_call=call, clock=time.time, sleep=time.sleep)
    def generate(stopped):
        assert not generated.is_set()
        generated.set()
        assert done.wait(4)
        if defect in ("stale_sequence", "foreign_open"):
            assert stopped.is_set()
        return "original reply"
    records = []
    if defect in ("none", "lost_reply"):
        assert forward_probe(site, task, generate, records.append) == "original reply"
        assert delivered == outgoing and set(records[-1]) == {"prefill", "decode"}
    else:
        with pytest.raises(ValueError):
            forward_probe(site, task, generate, records.append)
    assert closed == ["prefill", "decode"]
    assert generated.is_set() == (defect not in ("prepare_partial", "observer_down"))


@pytest.mark.parametrize("defect", ["physical", "holder", "listeners", "foreign_review", "duplicate_worker", "cross_site_gpu"])
def test_host_rejects_unbound_gateway_material_before_contacting_sites(defect):
    task = enrolled_route()
    ranks = [task["site_readiness"][n["server_id"]]["engine"]["dp_gateway_ranks"] for n in task["plan"]["nodes"]]
    if defect == "physical":
        ranks[0][0]["gpu_id"] = True
    elif defect == "holder":
        task["dp_gateway_holders"]["prefill"]["profile_sha256"] = "1"*64
    elif defect == "listeners":
        ranks[0][0]["native_listeners"]["data"] = {**ranks[0][0]["native_listeners"]["data"], "inode": 33}
    elif defect == "duplicate_worker":
        ranks[0][0]["host_pid"] = ranks[0][1]["host_pid"]
    elif defect == "cross_site_gpu":
        ranks[0][0]["gpu_uuid"] = ranks[1][0]["gpu_uuid"]
    else:
        task["review"]["digest"] = "c"*64
    with pytest.raises(ValueError):
        gateway_route(task)


@pytest.mark.pilot_scenario("cross_node", workflow="attention_dp_gateway_request")
@pytest.mark.parametrize("missing_receipt", [False, True])
def test_owner_enrolls_starts_and_settles_one_two_group_request(tmp_path, monkeypatch, missing_receipt):
    from pilot_infra.pd_site_gateway_control import HOLDER_FIELDS, route_binding
    from pilot_infra.pd_site_probe import expected_word
    from tests.test_distributed_planning import lock_count
    from tests.test_pd_host_lifecycle import attention_dp_draft, prepare_host_site
    from tests.test_pd_site_gateway_receipt import prepared_windows

    call, data, site, _ = prepare_host_site(tmp_path, monkeypatch)
    plan = {**attention_dp_draft(data), "pd_dp_protocol": "attention_dp2_gateway_v1"}
    draft = call("create", **plan)
    task_id = draft["id"]
    windows = dict(zip(("prefill", "decode"), prepared_windows(), strict=True))
    enrolled = set()
    visible = {"prefill": True, "decode": False}
    capture_uid = {"prefill": 102, "decode": 102}
    gateways = {role: w["gateway_receipt"]["gateway"] for role, w in windows.items()}
    holders = {role: {k: g[k] for k in HOLDER_FIELDS} for role, g in gateways.items()}
    nodes = {node["role"]: node for node in draft["plan"]["nodes"]}
    watching = set()
    short_answers = []
    for role, window in windows.items():
        for field in ("before", "after"):
            for row, gpu in zip(window[field]["ranks"], nodes[role]["gpu_ids"], strict=True):
                row["gpu_id"] = gpu
    original = site.observe_files
    def exchange(server, command, arguments, timeout):
        request = arguments["request"]
        action, body, scope = (request[k] for k in ("action", "body", "scope"))
        role = scope["role"]
        window = windows[role]
        if action in ("inventory", "admit", "baseline", "launch", "readiness", "fence", "settle", "close_observation", "restoration"):
            reply = original(server, command, arguments, timeout)
            result = reply["result"]
            if action == "inventory":
                result["pd_device_partition"] = {**{k: v for k,v in scope.items() if k != "server_id"},
                    "schema_version": 1, "inspection_complete": True, "physical_gpu_ids": nodes[role]["gpu_ids"],
                    "groups": [{"attention_dp_rank": i, "logical_gpus": [i]} for i in range(2)]}
                if role in enrolled:
                    result["dp_gateway_profile_sha256"] = holders[role]["profile_sha256"]
            elif action == "admit":
                assert body["dp_gateway_profile_sha256"] == holders[role]["profile_sha256"]
                result["dp_gateway_profile_sha256"] = body["dp_gateway_profile_sha256"]
                result["gateway_observer_uid"] = capture_uid[role]
            elif action == "baseline":
                marker = body["acceptance_probe_id"]
                window.update(scope=scope, request_id=marker)
                window["packets"][0]["event"]["marker"] = marker
            elif action == "launch":
                result["dp_gateway_holder"] = holders[role]
            elif action == "readiness":
                engine = result["engine"]
                engine.update(dp_gateway_ranks=window["before"]["ranks"], **window["engine_identity"])
                if not watching:
                    engine["state"] = "loading"
            return reply
        assert arguments["endpoint"] == ("observer" if action in ("dp_gateway_observe", "dp_gateway_visibility", "probe", "collect") else "control")
        site.calls.append((server["id"], action, copy.deepcopy(request)))
        marker = window["request_id"]
        ack = {"request_id": marker, "route_sha256": body.get("route_sha256")}
        if action == "dp_gateway_visibility":
            assert body == {"dp_gateway_profile_sha256": holders[role]["profile_sha256"]} and "run_id" not in scope
            result = {**body, "visible": visible[role]}
        elif action == "dp_gateway_prepare":
            route, _ = route_binding(scope, body)
            result = {**ack, "route_sha256": route, "gateway": gateways[role]}
        elif action == "dp_gateway_observe":
            watching.add(role)
            window["gateway_receipt"].update(scope=scope, request_id=marker, route_sha256=body["route_sha256"])
            result = {**ack, "observing": True}
        elif action == "dp_gateway_exchange":
            result = {**ack, "sequence": body["sequence"], "frame": None}
        elif action == "dp_gateway_close":
            result = {**ack, "closed": True, "gateway_receipt": copy.deepcopy(window["gateway_receipt"])}
        elif action == "probe":
            assert watching == {"prefill", "decode"}
            short_answers.append(marker)
            result = {"request_id": marker, "model": body["model"], "path": "/v1/chat/completions",
                      "status": 200, "output": expected_word(marker)}
        else:
            assert action == "collect"
            observed = copy.deepcopy(window)
            if missing_receipt and role == "decode":
                observed.pop("gateway_receipt")
            result = {"engine_identity": window["engine_identity"], "dp2_diagnostic": observed}
        return {**{k: request[k] for k in ("protocol", "action", "scope", "nonce")}, "result": result}
    site.observe_files = exchange
    for partial in ((), ("prefill",)):
        enrolled.update(partial)
        initial = call("review", task_id=task_id)
        assert not initial["review_digest"] and not initial["preflight"]["ready_for_execution"], initial["preflight"]
        bundle = initial["site_enrollment"]
        assert bundle["model_launch_authorized"] is False
        assert all(p["purpose"] == "attention_dp_gateway_enrollment" and p["requires_site_approval"] is True
                   and "dp_gateway_profile_sha256" not in p["recipe"] for p in bundle["nodes"])
        assert not lock_count(data)
    enrolled.add("decode")
    for visibility in (False, 1, True):
        visible["decode"] = visibility
        capture_uid["decode"] = 200 if visibility is True else 102
        rejected = call("review", task_id=task_id)
        assert rejected["review_digest"] is None and "site_enrollment" not in rejected
        checks = {r["role"]: r for r in rejected["preflight"]["site_checks"]}
        assert checks["decode"]["issue_code"] == "gateway_visibility" and checks["prefill"]["admission"] == "verified"
        assert not lock_count(data) and not any(action in {"baseline", "launch"} for _, action, _ in site.calls)
    capture_uid["decode"] = 102
    reviewed = call("review", task_id=task_id)
    assert reviewed["preflight"]["ready_for_execution"], reviewed["preflight"]["execution_blockers"]
    visible["prefill"] = False
    with pytest.raises(ValueError, match="独立观察账户"):
        call("start", task_id=task_id, expected_digest=reviewed["review_digest"])
    assert not lock_count(data) and not short_answers
    visible["prefill"] = True
    started = call("start", task_id=task_id, expected_digest=reviewed["review_digest"])
    assert started["status"] == ("failed" if missing_receipt else "running"), started.get("error")
    assert short_answers == [started["acceptance_probe_id"]]
    closed = started if missing_receipt else call("stop", task_id=task_id)
    assert closed["restored"] and not lock_count(data)
    result = call("inspect", task_id=task_id, run_id=started["run_id"])["formal_run"]
    assert all(result["restored_roles"].values()) and result["request_verified"] is (not missing_receipt)
    transfer = result["transfer_verification"]
    assert transfer["prefill_group"] == 1 and transfer["decode_group"] == 0
    assert transfer["status"] == ("unconfirmed" if missing_receipt else "verified")
