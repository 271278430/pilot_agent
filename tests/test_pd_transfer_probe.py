import hashlib
import json
import time
from contextlib import contextmanager

import pytest

from pilot_host.business_cli import main
from pilot_infra.pd_fixture_channel import run_channel_cases
from pilot_infra.pd_transfer_probe import (
    OK,
    SIZE,
    Fixture,
    WriteStatus,
    _payload,
    verify_case,
    verify_run_fixtures,
)

RUN, CHALLENGE, KEY = "1" * 32, "2" * 32, b"k" * 32
SESSION = "127.0.0.2:43002"


class Engine:
    """Local fixture model for protocol contracts, with no native library or network."""

    def __init__(self):
        self.registered = set()
        self.writes = []

    def register_memory(self, address, size):
        assert size == SIZE
        self.registered.add(address)
        return 0

    def transfer_sync_write(self, *args):
        self.writes.append(args)
        return 0

    def unregister_memory(self, address):
        self.registered.remove(address)
        return 0


@pytest.fixture
def pair():
    a, b = [Fixture(RUN, CHALLENGE, role, "cpu", binding_key=KEY) for role in ("source", "destination")]
    source, dest = Engine(), Engine()
    assert a.prepare(source, "127.0.0.1:43001") is None
    descriptor = b.prepare(dest, SESSION)
    try:
        yield a, b, source, dest, descriptor
    finally:
        a.close(source)
        b.close(dest)
        assert not source.registered and not dest.registered


def observed(pair, protocol=2):
    a, b, source, _, descriptor = pair
    assert a.write(source, SESSION, descriptor) == 0
    assert source.writes == [(SESSION, a._address, b._address, SIZE)]
    assert a.observe()["after_sha256"] != b.observe()["after_sha256"]
    body = bytes(a._buffer)
    b._buffer[:] = body
    wire = WriteStatus(RUN, CHALLENGE)
    wire.open("3" * 32)
    packet = SIZE.to_bytes(8, "little") + bytes(8) + bytes([0x81 if protocol == 2 else 1]) + bytes(7) + body
    for start in range(0, len(packet), 3):
        wire.sent(packet[start:start + 3])
    if protocol == 2:
        for value in OK:
            wire.feed(bytes([value]))
    return {"source": a.observe(), "destination": b.observe(), "ack": wire.summary(), "expected_protocol": protocol}


@pytest.mark.parametrize("protocol", [1, 2])
def test_owner_can_review_a_fragmented_fixture_without_storing_addresses(pair, protocol, tmp_path, capsys):
    parts = observed(pair, protocol)
    result = verify_case(**parts)
    assert result["write_protocol"] == protocol
    assert result["native_status_bytes"] == (8 if protocol == 2 else 0)
    assert result["destination_readback_verified"] and result["model_inference"] is False
    archive = tmp_path / "case.json"
    archive.write_text(json.dumps(parts), encoding="utf-8")
    main(["--root", str(tmp_path), "distributed", "verify-transfer-fixture", "--file", str(archive)])
    assert json.loads(capsys.readouterr().out) == result
    assert not any(name in archive.read_text() for name in ("address", "session", "binding_key", "tag"))
    with pytest.raises(ValueError, match="unused"):
        pair[0].write(pair[2], SESSION, pair[4])


@pytest.mark.parametrize(("part", "key", "value"), [
    ("ack", "reply_bytes", 0), ("ack", "destination_status_ok", True), ("ack", "write_opcode", 1),
    ("ack", "payload_bytes", SIZE - 1), ("ack", "payload_sha256", "0" * 64), ("source", "return_code", False),
    ("destination", "after_sha256", "0" * 64), ("destination", "before_sha256", "0" * 64),
    ("destination", "challenge", "d" * 32), ("destination", "role", "source"), ("destination", "address", 0),
])
def test_partial_or_mixed_receipts_do_not_pass(pair, part, key, value):
    parts = observed(pair)
    parts[part][key] = value
    if key == "destination_status_ok":
        parts[part]["write_opcode"] = 0x80  # a READ status cannot certify a WRITE
    with pytest.raises(ValueError):
        verify_case(**parts)


@pytest.mark.parametrize(("field", "value"), [
    ("address", 1), ("run_id", "0" * 32), ("bytes", 32), ("role", "source"),
    ("challenge", "f" * 32), ("tag", "0" * 64), ("session", "localhost:1"),
])
def test_only_the_authenticated_destination_allocation_can_receive_the_write(pair, field, value):
    a, _, engine, _, descriptor = pair
    with pytest.raises(ValueError):
        a.write(engine, SESSION, {**descriptor, field: value})
    assert not engine.writes


def test_native_error_cannot_be_retried_on_the_same_fixture(pair):
    a, _, engine, _, descriptor = pair

    def disconnected(*args):
        raise TimeoutError()

    engine.transfer_sync_write = disconnected
    with pytest.raises(TimeoutError):
        a.write(engine, SESSION, descriptor)
    with pytest.raises(ValueError):
        a.write(engine, SESSION, descriptor)
    assert a.observe()["return_code"] is None


def test_observer_refuses_second_stream_or_excess_reply_even_after_a_good_status():
    for extra in ("second_stream", "extra_byte"):
        wire = WriteStatus(RUN, CHALLENGE)
        wire.open("4" * 32)
        wire.feed(OK)
        with pytest.raises(ValueError):
            if extra == "second_stream":
                wire.open("5" * 32)
            else:
                wire.feed(bytes([0]))
        with pytest.raises(ValueError, match="Ambiguous"):
            wire.summary()


def test_failed_native_ack_is_recorded_as_failure():
    wire = WriteStatus(RUN, CHALLENGE)
    wire.open("6" * 32)
    wire.feed(bytes(8))
    assert wire.summary()["reply_bytes"] == 8
    assert wire.summary()["destination_status_ok"] is False


@pytest.mark.parametrize("defect", [
    None, "stale_challenge", "same_stream", "wrong_library", "wrong_container", "out_of_scope_gpu",
    "helper_running", "unmapped_library", "cpu_using_gpu",
])
def test_owner_matches_fixture_projections_to_live_recipe_device_and_run(defect):
    tokens = {"cpu": "2" * 32, "musa": "3" * 32}
    recipes = {"prefill": "a" * 64, "decode": "b" * 64}
    devices = {"prefill": [1], "decode": [3]}
    native = "e" * 64
    items = {}
    for memory, token in tokens.items():
        source = _payload(RUN, token, memory, "source")
        sentinel = _payload(RUN, token, memory, "destination")
        wire = WriteStatus(RUN, token)
        wire.open(token)
        wire.sent(SIZE.to_bytes(8, "little") + bytes(8) + bytes([0x81]) + bytes(7) + source)
        wire.feed(OK)
        endpoint = {"run_id": RUN, "challenge": token, "memory": memory, "bytes": SIZE,
                    "after_sha256": hashlib.sha256(source).hexdigest()}
        items[memory] = {
            "source": {**endpoint, "role": "source", "before_sha256": endpoint["after_sha256"], "return_code": 0},
            "destination": {**endpoint, "role": "destination", "before_sha256": hashlib.sha256(sentinel).hexdigest(),
                            "return_code": None},
            "ack": wire.summary(),
            "runtime": {role: {"recipe_sha256": sha, "native_transfer_sha256": native, "mapped_processes": 1,
                               "physical_gpu_id": devices[role][0] if memory == "musa" else None, "helper_exited": True}
                        for role, sha in recipes.items()},
        }
    if defect == "stale_challenge":
        tokens["musa"] = "4" * 32
    if defect == "same_stream":
        items["musa"]["ack"]["stream_id"] = items["cpu"]["ack"]["stream_id"]
    overrides = {"wrong_library": ("native_transfer_sha256", "c" * 64), "wrong_container": ("recipe_sha256", recipes["prefill"]),
                 "out_of_scope_gpu": ("physical_gpu_id", 7), "helper_running": ("helper_exited", False),
                 "unmapped_library": ("mapped_processes", 0), "cpu_using_gpu": ("physical_gpu_id", 3)}
    if defect in overrides:
        key, val = overrides[defect]
        items["cpu" if defect == "cpu_using_gpu" else "musa"]["runtime"]["decode"][key] = val
    args = dict(run_id=RUN, challenges=tokens, native_sha256=native, recipes=recipes, devices=devices, protocol=2)
    if defect:
        with pytest.raises(ValueError):
            verify_run_fixtures(items, **args)
    else:
        accepted = verify_run_fixtures(items, **args)
        assert accepted["musa"]["runtime"]["decode"]["physical_gpu_id"] == 3
        assert all(res["native_status_bytes"] == 8 and not res["model_inference"] for res in accepted.values())


@pytest.mark.parametrize("defect", [None, "wrong_challenge", "wrong_gpu", "bad_readback", "not_retired"])
def test_fixture_channel_reuses_reviewed_roles_and_stops_at_the_first_unknown_case(defect):
    roles = {"prefill": "left", "decode": "right"}
    recipes = {"prefill": "a" * 64, "decode": "b" * 64}
    tokens = {"cpu": "2" * 32, "musa": "3" * 32}
    hosts = {"prefill": "127.0.0.2", "decode": "127.0.0.3"}
    native, events, writes, completed = "e" * 64, {}, [], []
    actual = {}

    class Channel:
        tracker = None

        def send(self, node, command):
            op, memory, token = (command[k] for k in ("op", "memory", "challenge"))
            role = "prefill" if node == "left" else "decode"
            reply = dict(run_id=RUN, challenge=token, memory=memory, recipe_sha256=recipes[role])
            if op == "prepare":
                assert len(command["key"]) == 64
                reply.update(session=hosts[role] + ":9010", rpc=9010, data=9011, pid=911,
                             native_transfer_sha256=native, mapped_processes=1, descriptor={} if node == "right" else None)
                if defect == "wrong_challenge" and node == "right":
                    reply["challenge"] = "9" * 32
            if op == "write":
                assert node == "left" and command["session"] == hosts["decode"] + ":9010"
                writes.append(memory)
                payload = _payload(RUN, token, memory, "source")
                self.tracker.open(token)
                self.tracker.sent(SIZE.to_bytes(8, "little") + bytes(8) + bytes([0x81]) + bytes(7) + payload)
                self.tracker.feed(OK)
                actual[memory] = hashlib.sha256(payload).hexdigest()
            if op == "observe":
                side = "source" if node == "left" else "destination"
                initial = hashlib.sha256(_payload(RUN, token, memory, side)).hexdigest()
                reply["observation"] = dict(role=side, memory=memory, run_id=RUN, challenge=token, bytes=SIZE,
                                            before_sha256=initial, return_code=0 if node == "left" else None,
                                            after_sha256="0" * 64 if defect == "bad_readback" else actual[memory])
            if op == "close":
                reply["helper_exited"] = defect != "not_retired"
            phase = {"prepare": "ready", "write": "wrote", "observe": "observed", "close": "retired"}[op]
            events[node, "native_" + phase] = reply

        def wait_for(self, requested, timeout):
            assert 0 < timeout <= 100
            return {key: events.pop(key) for key in requested}

    channel = Channel()

    @contextmanager
    def watch(src, port, tracker):
        assert (src, port) == ("left", 9011) and channel.tracker is None
        channel.tracker = tracker
        try:
            yield
        finally:
            channel.tracker = None

    def connect(endpoints, deadline):
        assert all(set(row) == {"rpc", "data", "pid"} for row in endpoints.values()) and time.time() < deadline

    def go():
        return run_channel_cases(channel, roles, RUN, native, time.time() + 120, tokens, recipes=recipes, hosts=hosts,
                                 gpu_ids={key: [3] for key in roles}, connect_listeners=connect, watch_write=watch,
                                 inspect_device=lambda role, pid, mem: None if mem == "cpu" else 7 if defect == "wrong_gpu" else 3,
                                 save_case=lambda memory, item: completed.append(memory))
    if defect:
        with pytest.raises(ValueError):
            go()
        assert "musa" not in writes and completed == (["cpu"] if defect == "wrong_gpu" else [])
    else:
        result = go()
        assert writes == completed == ["cpu", "musa"] and set(result) == set(tokens)
        assert "descriptor" not in json.dumps(result) and "session" not in json.dumps(result)
    assert channel.tracker is None
