"""One authenticated, disposable Mooncake WRITE between two owned fixture buffers.

The site adapter supplies an isolated engine, its verified session and a fresh secret
per case. Only the destination descriptor crosses its private control channel.
observe() and summary() contain the evidence that may be archived.
"""

import ctypes
import hashlib
import hmac
import json
import re

SIZE = 4096
HEADER_SIZE = 24  # Pinned Mooncake x86-64 SessionHeader (opcode at byte 16).
OK = (0x4D435456 << 32).to_bytes(8, "little")


def _case(run_id, challenge):
    if not all(isinstance(x, str) and re.fullmatch("[a-f0-9]{32}", x) for x in (run_id, challenge)):
        raise ValueError("Expected a run ID and fresh case challenge")


def _payload(run_id, challenge, memory, role):
    return hashlib.shake_256(f"pilot-write-v1/{run_id}/{challenge}/{memory}/{role}".encode()).digest(SIZE)


def _mac(key, fields):
    return hmac.digest(key, json.dumps(fields, separators=(",", ":"), sort_keys=True).encode(), "sha256").hex()


def _session(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_.:-]{1,180}:[0-9]{1,5}", value):
        raise ValueError("Expected the authenticated engine session")
    if not 1 <= int(value.rsplit(":", 1)[1]) <= 65535:
        raise ValueError("Invalid engine session port")
    return value


class Fixture:
    """Own and register exactly one small buffer until close; each source may submit once."""

    def __init__(self, run_id, challenge, role, memory, *, binding_key):
        _case(run_id, challenge)
        if role not in ("source", "destination") or memory not in ("cpu", "musa"):
            raise ValueError("Unsupported fixture role or memory")
        if type(binding_key) is not bytes or len(binding_key) != 32:
            raise ValueError("Expected an ephemeral 256-bit case key")
        self.run_id, self.challenge, self.role, self.memory = run_id, challenge, role, memory
        self._key, self._engine, self._buffer = binding_key, None, None
        self._attempted = self._prepared = self._submitted = self._closed = False
        self.return_code = None

    def _read(self):
        if self.memory == "cpu":
            return bytes(self._buffer)
        return bytes(self._buffer.cpu().tolist())

    def prepare(self, engine, session_id):
        session_id = _session(session_id)
        if self._attempted or self._closed:
            raise ValueError("Use a fresh fixture for each registration")
        self._attempted = True
        data = _payload(self.run_id, self.challenge, self.memory, self.role)
        if self.memory == "cpu":
            self._buffer = ctypes.create_string_buffer(data, SIZE)
            self._address = ctypes.addressof(self._buffer)
        else:
            import torch
            import torch_musa  # noqa: F401 -- registers the vendor backend

            if torch.musa.device_count() != 1:
                raise ValueError("MUSA fixture requires exactly one visible authorized device")
            self._buffer = torch.tensor(list(data), dtype=torch.uint8, device="musa:0")
            self._address = self._buffer.data_ptr()
        self.before_sha256 = hashlib.sha256(self._read()).hexdigest()
        if self.before_sha256 != hashlib.sha256(data).hexdigest():
            raise ValueError("Fixture initialization was not observed on this device")
        code = engine.register_memory(self._address, SIZE)
        if type(code) is not int or code != 0:
            raise ValueError("Fixture memory registration did not succeed")
        self._prepared, self._engine = True, engine
        if self.role == "destination":
            fields = {"run_id": self.run_id, "challenge": self.challenge, "memory": self.memory,
                      "role": self.role, "session": session_id, "address": self._address, "bytes": SIZE}
            return {**fields, "tag": _mac(self._key, fields)}
        return None

    def write(self, engine, session_id, descriptor):
        session_id = _session(session_id)
        if (self.role != "source" or self._submitted or self._closed or not self._prepared
                or engine is not self._engine or not isinstance(descriptor, dict)):
            raise ValueError("Expected a prepared source and an unused destination descriptor")
        address = descriptor.get("address")
        fields = {"run_id": self.run_id, "challenge": self.challenge, "memory": self.memory,
                  "role": "destination", "session": session_id, "address": address, "bytes": SIZE}
        tag = descriptor.get("tag")
        if (type(address) is not int or not 0 < address < 2**64 - SIZE or not isinstance(tag, str)
                or not re.fullmatch("[a-f0-9]{64}", tag) or descriptor != {**fields, "tag": tag}
                or not hmac.compare_digest(tag, _mac(self._key, fields))):
            raise ValueError("Destination is not the authenticated buffer for this case")
        self._submitted = True
        code = engine.transfer_sync_write(session_id, self._address, address, SIZE)
        if type(code) is not int:
            raise ValueError("Unknown native write status")
        self.return_code = code
        return code

    def observe(self):
        if not self._prepared or self._closed:
            raise ValueError("Fixture is not registered")
        return {"run_id": self.run_id, "challenge": self.challenge, "memory": self.memory, "role": self.role,
                "bytes": SIZE, "before_sha256": self.before_sha256,
                "after_sha256": hashlib.sha256(self._read()).hexdigest(), "return_code": self.return_code}

    def close(self, engine):
        if self._closed:
            return
        if self._prepared:
            if engine is not self._engine:
                raise ValueError("Cannot unregister another engine's memory")
            self._closed = True
            code = engine.unregister_memory(self._address)
            if type(code) is not int or code != 0:
                raise ValueError("Unknown fixture deregistration outcome; retire the owned process")
        self._closed, self._buffer, self._key = True, None, None


class WriteStatus:
    """Inspect one new fixture data stream. Retain only counts, protocol fields and payload digest."""

    def __init__(self, run_id, challenge):
        _case(run_id, challenge)
        self.run_id, self.challenge = run_id, challenge
        self._stream = None
        self._sent = self._received = self._length = 0
        self._opcode = None
        self._status_ok = True
        self._invalid = False
        self._payload = hashlib.sha256()

    def open(self, stream_id):
        if self._stream or not isinstance(stream_id, str) or not re.fullmatch("[a-f0-9]{32}", stream_id):
            self._invalid = True
            raise ValueError("The WRITE case requires exactly one fresh dedicated stream")
        self._stream = stream_id

    def sent(self, chunk):
        if not self._stream or type(chunk) is not bytes or not 0 < len(chunk) <= HEADER_SIZE + SIZE - self._sent:
            self._invalid = True
            raise ValueError("Unexpected data on fixture WRITE stream")
        start = self._sent
        self._sent += len(chunk)
        for pos in range(start, min(self._sent, 8)):
            self._length |= chunk[pos - start] << (8 * pos)
        if start <= 16 < self._sent:
            self._opcode = chunk[16 - start]
        if self._sent > HEADER_SIZE:
            self._payload.update(memoryview(chunk)[max(HEADER_SIZE - start, 0):])

    def feed(self, chunk):
        if not self._stream or type(chunk) is not bytes or not 0 < len(chunk) <= len(OK) - self._received:
            self._invalid = True
            raise ValueError("Unexpected reply on fixture WRITE stream")
        end = self._received + len(chunk)
        self._status_ok &= hmac.compare_digest(chunk, OK[self._received:end])
        self._received = end

    def summary(self):
        if self._invalid:
            raise ValueError("Ambiguous or over-budget fixture stream")
        return {"run_id": self.run_id, "challenge": self.challenge, "stream_id": self._stream,
                "sent_bytes": self._sent, "payload_bytes": self._length, "write_opcode": self._opcode,
                "payload_sha256": self._payload.hexdigest(), "reply_bytes": self._received,
                "destination_status_ok": self._received == len(OK) and self._status_ok}


def verify_case(source, destination, ack, *, expected_protocol=2):
    """Return a public subset after checking actual writes, both buffers and the native reply."""
    if type(expected_protocol) is not int or expected_protocol not in (1, 2):
        raise ValueError("Unsupported fixture protocol")
    if not all(type(part) is dict for part in (source, destination, ack)):
        raise ValueError("Expected source, destination and dedicated stream observations")
    endpoint_fields = {"run_id", "challenge", "role", "memory", "bytes", "before_sha256", "after_sha256", "return_code"}
    wire_fields = {"run_id", "challenge", "stream_id", "sent_bytes", "payload_bytes", "write_opcode",
                   "payload_sha256", "reply_bytes", "destination_status_ok"}
    if set(source) != endpoint_fields or set(destination) != endpoint_fields or set(ack) != wire_fields:
        raise ValueError("Unexpected fields in fixture evidence")
    run_id, challenge, memory = (source.get(k) for k in ("run_id", "challenge", "memory"))
    _case(run_id, challenge)
    if (memory not in ("cpu", "musa") or destination.get("memory") != memory
            or any((row.get("run_id"), row.get("challenge")) != (run_id, challenge) for row in (destination, ack))):
        raise ValueError("Observations do not describe the same fixture")
    expected = hashlib.sha256(_payload(run_id, challenge, memory, "source")).hexdigest()
    sentinel = hashlib.sha256(_payload(run_id, challenge, memory, "destination")).hexdigest()
    if (source.get("role") != "source" or destination.get("role") != "destination"
            or any(type(r.get("bytes")) is not int or r["bytes"] != SIZE for r in (source, destination))
            or source.get("before_sha256") != expected or source.get("after_sha256") != expected
            or destination.get("before_sha256") != sentinel or destination.get("after_sha256") != expected
            or type(source.get("return_code")) is not int or source["return_code"] != 0
            or destination.get("return_code") is not None):
        raise ValueError("Source return, initial buffers or destination readback did not match")
    wire = {"sent_bytes": HEADER_SIZE + SIZE, "payload_bytes": SIZE, "write_opcode": 0x81 if expected_protocol == 2 else 1,
            "reply_bytes": 8 if expected_protocol == 2 else 0}
    if (not isinstance(ack.get("stream_id"), str) or not re.fullmatch("[a-f0-9]{32}", ack["stream_id"])
            or any(type(ack.get(k)) is not int or ack[k] != v for k, v in wire.items())
            or ack.get("destination_status_ok") is not (expected_protocol == 2) or ack.get("payload_sha256") != expected):
        raise ValueError("Dedicated stream does not confirm the expected native WRITE protocol")
    return {"stage": "transfer_fixture_verified", "run_id": run_id, "challenge": challenge, "memory": memory,
            "bytes": SIZE, "payload_sha256": expected, "initial_destination_sha256": sentinel,
            "write_protocol": expected_protocol, "stream_id": ack["stream_id"], "native_status_bytes": wire["reply_bytes"],
            "sender_return_code": 0, "destination_readback_verified": True, "model_inference": False}


def verify_run_fixtures(items, *, run_id, challenges, native_sha256, recipes, devices, protocol):
    """Match two fresh site observations to the original reviewed execution before engine startup."""
    if type(items) is not dict or set(items) != {"cpu", "musa"}:
        raise ValueError("Both CPU and MUSA transfer cases are required")
    results = {}
    for memory, challenge in challenges.items():
        item = items[memory]
        if type(item) is not dict or set(item) != {"source", "destination", "ack", "runtime"}:
            raise ValueError("Incomplete transfer case")
        proof = verify_case(item["source"], item["destination"], item["ack"], expected_protocol=protocol)
        if (proof["run_id"], proof["challenge"], proof["memory"]) != (run_id, challenge, memory):
            raise ValueError("Transfer case does not match the active run and challenge")
        runtime = item["runtime"]
        if type(runtime) is not dict or set(runtime) != {"prefill", "decode"}:
            raise ValueError("Both native fixture helpers must be observed")
        for role, row in runtime.items():
            if type(row) is not dict or set(row) != {
                "recipe_sha256", "native_transfer_sha256", "mapped_processes", "helper_exited", "physical_gpu_id"
            }:
                raise ValueError("Unexpected native helper evidence")
            gpu = row["physical_gpu_id"]
            if (row["recipe_sha256"] != recipes[role] or row["native_transfer_sha256"] != native_sha256
                    or type(row["mapped_processes"]) is not int or not 1 <= row["mapped_processes"] <= 1024
                    or row["helper_exited"] is not True or memory == "cpu" and gpu is not None
                    or memory == "musa" and (type(gpu) is not int or gpu not in devices[role])):
                raise ValueError("Fixture helper did not match the reviewed native library, device and lifetime")
        results[memory] = {**proof, "runtime": runtime}
    if results["cpu"]["stream_id"] == results["musa"]["stream_id"]:
        raise ValueError("CPU and MUSA cases require distinct streams")
    return results
