import base64
import hashlib
import hmac
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from pilot_infra import pd_model_transport_ports as observer
from pilot_infra import pd_peer_data as peer
from pilot_infra.pd_container import ContainerRecipe, verify_model_port_observer
from pilot_infra.pd_rehearsal import freeze_container_recipe
from pilot_infra.store import digest
from tests.test_distributed_planning import plan

RUN = "f" * 32
CHALLENGE = "a" * 32
SECRET = bytes(range(32))
RECIPES = {"prefill": "1" * 64, "decode": "2" * 64}
PROOFS = {"prefill": "3" * 64, "decode": "4" * 64}
REVIEW = peer.review_digest(
    run_id=RUN, challenge=CHALLENGE, recipes=RECIPES, role_evidence_sha256=PROOFS
)


class Site:
    def __init__(self, role, clock, eligible=True):
        self.gateway, self.peer, self.owner, self.checks = [], [], [], []
        self.eligible = eligible
        self.stream = peer.DirectStreams(
            self.gateway.append,
            self.peer.append,
            self.owner.append,
            role=role,
            run_id=RUN,
            challenge=CHALLENGE,
            secret=SECRET,
            recipes=RECIPES,
            deadline=1000,
            clock=clock,
        )
        self.stream.activate(
            own_data_ports=[4040] if role == "prefill" else [4242],
            peer_data_ports=[4242] if role == "prefill" else [4040],
            control_ports=[32002, 33001],
            review_sha256=REVIEW,
            check_endpoint=self.check,
        )

    def check(self, side, port, frame):
        self.checks.append((side, port, frame))
        return self.eligible


def admitted(left, right, ident):
    left.stream.from_gateway({"type": "open", "port": 4242, "id": ident, "source_port": 55001})
    opened = left.owner.pop()
    assert opened == {"type": "open", "port": 4242, "id": ident, "peer_data_review": REVIEW}
    right.stream.from_owner({**opened, "type": "dial"})
    assert right.gateway.pop() == {
        "type": "dial",
        "port": 4242,
        "id": ident,
        "peer_data_checked": True,
    }
    right.stream.from_gateway({"type": "peer_data_connected", "port": 4242, "id": ident})
    left.stream.from_peer(right.peer.pop())


@pytest.fixture
def pair():
    now = [900]
    left, right = (Site(role, lambda: now[0]) for role in peer.ROLES)
    try:
        yield left, right, now
    finally:
        left.stream.close()
        right.stream.close()


def payload(ident, size, seq=0):
    return {"type": "data", "id": ident, "seq": seq, "data": base64.b64encode(b"z" * size).decode()}


def transmit(sender, receiver, frame):
    sender.stream.from_gateway(frame)
    envelope = sender.peer.pop()
    assert "secret" not in envelope and envelope["frame"] == frame
    receiver.stream.from_peer(envelope)
    assert receiver.gateway.pop() == frame


def test_bidirectional_payload_only_after_owner_admits_both_ends(pair):
    left, right, _ = pair
    ident = "b" * 32
    left.stream.from_gateway({"type": "open", "id": ident, "port": 4242, "source_port": 50001})
    left.stream.from_gateway(payload(ident, 32768))
    assert not left.peer and not right.gateway
    assert left.checks == [
        ("source", 4242, {"type": "open", "id": ident, "port": 4242, "source_port": 50001})
    ]
    right.stream.from_owner({**left.owner.pop(), "type": "dial"})
    assert right.gateway == [{"type": "dial", "id": ident, "port": 4242, "peer_data_checked": True}]
    assert not right.peer
    right.stream.from_gateway({"type": "peer_data_connected", "port": 4242, "id": ident})
    left.stream.from_peer(right.peer.pop())
    right.stream.from_peer(left.peer.pop())
    assert right.gateway.pop() == payload(ident, 32768)
    transmit(right, left, {"type": "ack", "id": ident, "seq": 0})
    transmit(right, left, payload(ident, 149))
    transmit(left, right, {"type": "ack", "id": ident, "seq": 0})
    transmit(left, right, {"type": "eof", "id": ident})
    transmit(right, left, {"type": "eof", "id": ident})
    a, b = left.stream.close(), right.stream.close()
    assert a["bytes_sent"] == b["bytes_received"] == 32768
    assert b["bytes_sent"] == a["bytes_received"] == 149
    assert all(
        v["closed"]
        and v["streams_completed"] == 1
        and v["streams_aborted"] == v["active_streams"] == 0
        for v in (a, b)
    )


def test_concurrent_admitted_streams_have_separate_credit_and_half_closures(pair):
    left, right, _ = pair
    ids = [f"{i:032x}" for i in range(16)]
    for ident in ids:
        admitted(left, right, ident)
    with ThreadPoolExecutor(max_workers=8) as threads:
        list(
            threads.map(lambda i: left.stream.from_gateway(payload(ids[i], i + 1)), range(len(ids)))
        )
    for msg in left.peer:
        right.stream.from_peer(msg)
    left.peer.clear()
    for ident in ids:
        right.stream.from_gateway({"type": "ack", "id": ident, "seq": 0})
    for msg in right.peer:
        left.stream.from_peer(msg)
    right.peer.clear()
    for ident in ids:
        transmit(left, right, {"type": "eof", "id": ident})
        transmit(right, left, {"type": "eof", "id": ident})
    assert (
        left.stream.stats()["streams_completed"]
        == right.stream.stats()["streams_completed"]
        == len(ids)
    )
    assert (
        left.stream.stats()["bytes_sent"]
        == right.stream.stats()["bytes_received"]
        == sum(range(1, 17))
    )


def test_control_unrelated_endpoints_and_unknown_clients_keep_original_path(pair):
    left, right, _ = pair
    ident = "e" * 32
    for port in (32002, 33001, 4050):
        left.stream.from_gateway({"type": "open", "id": ident, "port": port, "source_port": 54001})
        assert left.owner.pop() == {"type": "open", "id": ident, "port": port}
    left.eligible = False
    left.stream.from_gateway({"type": "open", "id": ident, "port": 4242, "source_port": 54001})
    assert "peer_data_review" not in left.owner.pop()
    for frame in (
        {"type": "status"},
        {"type": "start_engine"},
        {"type": "dial", "id": ident, "port": 32002},
    ):
        right.stream.from_owner(frame)
        assert right.gateway.pop() == frame
    assert not left.peer and not right.peer and not left.stream.stats()["streams_opened"]


def test_source_can_fall_back_but_marked_stale_destination_fails_closed(pair):
    left, right, _ = pair
    ident = "7" * 32
    left.stream.from_gateway({"type": "open", "id": ident, "port": 4242, "source_port": 55001})
    right.eligible = False
    right.stream.from_owner({**left.owner.pop(), "type": "dial"})
    assert not right.gateway and not right.peer
    left.stream.from_owner(right.owner.pop())
    assert left.gateway == [{"type": "close", "id": ident}]
    assert left.stream.stats()["streams_aborted"] == 1


def test_recipient_rechecks_current_pid_after_gateway_connect_before_first_data(pair):
    left, right, _ = pair
    ident = "7" * 32
    left.stream.from_gateway({"type": "open", "id": ident, "port": 4242, "source_port": 55001})
    right.stream.from_owner({**left.owner.pop(), "type": "dial"})
    left.stream.from_gateway(payload(ident, 32))
    right.eligible = False
    right.stream.from_gateway({"type": "peer_data_connected", "id": ident, "port": 4242})
    assert right.gateway[-1] == {"type": "close", "id": ident} and not right.peer
    left.stream.from_owner(right.owner.pop())
    assert not left.peer and left.stream.stats()["bytes_sent"] == 0
    assert right.stream.stats()["streams_aborted"] == left.stream.stats()["streams_aborted"] == 1


@pytest.mark.parametrize(
    "fault",
    [
        "open",
        "dial",
        "control",
        "bad_mac",
        "replay_run",
        "replay_round",
        "swap_role",
        "wrong_review",
        "unknown_id",
        "wrong_seq",
        "oversized",
        "invalid_base64",
        "extra_field",
    ],
)
def test_even_a_peer_with_channel_key_cannot_open_or_target_another_stream(pair, fault):
    left, right, _ = pair
    ident = "1" * 32
    admitted(left, right, ident)
    left.stream.from_gateway(payload(ident, 8))
    packet = left.peer.pop()
    if fault in ("open", "dial", "control"):
        packet["frame"] = {"type": fault, "id": ident, "port": 4242}
    elif fault == "replay_run":
        packet["run_id"] = "1" * 32
    elif fault == "replay_round":
        packet["challenge"] = "2" * 32
    elif fault == "swap_role":
        packet["role"] = "decode"
    elif fault == "wrong_review":
        packet["review_sha256"] = "5" * 64
    elif fault == "unknown_id":
        packet["frame"]["id"] = "3" * 32
    elif fault == "wrong_seq":
        packet["frame"]["seq"] = 2
    elif fault == "oversized":
        packet["frame"]["data"] = "A" * 50000
    elif fault == "invalid_base64":
        packet["frame"]["data"] = "@@@="
    elif fault == "extra_field":
        packet["frame"]["port"] = 4242
    packet["mac"] = hmac.digest(
        SECRET, peer._encode({k: v for k, v in packet.items() if k != "mac"}), "sha256"
    ).hex()
    if fault == "bad_mac":
        packet["mac"] = "0" * 64
    with pytest.raises(ValueError):
        right.stream.from_peer(packet)
    assert not right.gateway


def test_one_frame_credit_rejects_replays_and_expiry_releases_owned_streams(pair):
    left, right, now = pair
    ident = "5" * 32
    admitted(left, right, ident)
    left.stream.from_gateway(payload(ident, 64))
    with pytest.raises(ValueError, match="uncredited"):
        left.stream.from_gateway(payload(ident, 64, 1))
    msg = left.peer.pop()
    right.stream.from_peer(msg)
    with pytest.raises(ValueError, match="uncredited"):
        right.stream.from_peer(msg)
    now[0] = 1001
    with pytest.raises(ValueError, match="expired"):
        left.stream.from_gateway({"type": "status"})
    assert left.stream.stats()["closed"] and left.stream.stats()["streams_aborted"] == 1


def test_per_round_review_does_not_reuse_role_digests():
    for kwargs in (
        {"challenge": "0" * 32},
        {"role_evidence_sha256": dict(prefill="8" * 64, decode="7" * 64)},
    ):
        args = {
            "run_id": RUN,
            "challenge": CHALLENGE,
            "recipes": RECIPES,
            "role_evidence_sha256": PROOFS,
            **kwargs,
        }
        assert peer.review_digest(**args) != REVIEW
    with pytest.raises(ValueError):
        peer.review_digest(
            run_id=RUN,
            challenge=CHALLENGE,
            recipes=RECIPES,
            role_evidence_sha256={"prefill": "1" * 64, "decode": "1" * 64},
        )


def test_data_path_and_observer_are_optional_frozen_material(tmp_path):
    raw = plan()
    raw.update(pd_transport="ssh_tcp", served_model_name="cpu-alias", context_length=1024)
    raw["nodes"][0].update(
        rdma_device=None, ports={"api": 31001, "bootstrap": 32002, "router": 33001}
    )
    raw["nodes"][1].update(rdma_device=None, ports={"api": 31001})
    task = {"id": "1" * 32, "plan": raw, "plan_digest": digest(raw)}
    basic = dict(
        run_id=RUN,
        probe_id="a" * 32,
        deadline=int(time.time()) + 30,
        memory_fraction=0.72,
        attention_backend="fa3",
        chunked_prefill_size=-1,
        disable_cuda_graph=True,
        trust_remote_code=True,
        mini_lb=True,
        request_timeout=20,
        startup_timeout=15,
    )
    probe = hashlib.sha256(Path(observer.__file__).read_text(encoding="utf-8").encode()).hexdigest()
    direct = hashlib.sha256(Path(peer.__file__).read_text(encoding="utf-8").encode()).hexdigest()
    source = dict(
        model_port_probe_sha256=probe, model_port_source_sha256=observer.INSTRUMENTED_SHA256
    )
    route = dict(data_path="peer_ssh_stdio", data_path_source_sha256=direct)
    legacy = freeze_container_recipe(task, "prefill", **basic)
    assert "data_path" not in legacy["frozen"] and not set(source) & set(legacy["frozen"])
    for profile in (source, {**source, **route}, {**route, "state_batch_worker_sha256": "d" * 64}):
        frozen = freeze_container_recipe(
            task, "prefill", **basic, **profile, transfer_native_sha256="e" * 64
        )
        assert frozen["sha256"] == ContainerRecipe(**frozen["frozen"]).sha256 != legacy["sha256"]
    for change in (
        {"model_port_probe_sha256": None},
        {"model_port_source_sha256": "5" * 64},
        {"data_path_source_sha256": "4" * 64},
        {"transfer_native_sha256": None},
        {"baseline_role": "prefill"},
        {"data_path": "unapproved"},
        {"state_batch_worker_sha256": "d" * 64},
    ):
        with pytest.raises(ValueError):
            freeze_container_recipe(
                task,
                "prefill",
                **basic,
                **{**source, **route, "transfer_native_sha256": "e" * 64, **change},
            )
    code = tmp_path.resolve()
    (code / observer.ENGINE.parent).mkdir(parents=True)
    (code / observer.ENGINE).write_bytes(b"original")
    (code / observer.PROBE).write_bytes(b"read only")
    sample = ContainerRecipe(**legacy["frozen"])
    from dataclasses import replace

    sample = replace(
        sample,
        transfer_native_sha256="e" * 64,
        model_port_source_sha256=hashlib.sha256(b"original").hexdigest(),
        model_port_probe_sha256=hashlib.sha256(b"read only").hexdigest(),
    )
    verify_model_port_observer(sample, code)
    (code / observer.PROBE).write_bytes(b"changed")
    with pytest.raises(ValueError):
        verify_model_port_observer(sample, code)
