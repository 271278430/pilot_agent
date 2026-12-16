import ast
import copy
import hashlib
import io
import json
import logging
import os
import shutil
import socket
import sqlite3
import struct
import subprocess
import sys
import tarfile
import threading
import time
import zipfile
from contextvars import ContextVar
from pathlib import Path
from types import SimpleNamespace

import pytest
from elftools.elf.elffile import ELFFile

from pilot_host.business_cli import main
from pilot_infra import pd_rdma_candidate as rdma
from pilot_infra.store import digest


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def note(name, pc, widths=None, provider="pilot_rdma", semaphore=0):
    registers = {1: "al", 2: "ax", 4: "eax", 8: "rax"}
    operands = " ".join(f"{width}@%{registers[abs(width)]}" for width in (rdma.OPERANDS[name] if widths is None else widths))
    desc = struct.pack("<QQQ", pc, 0, semaphore) + f"{provider}\0{name}\0{operands}\0".encode()
    return struct.pack("<III", 8, len(desc), 3) + b"stapsdt\0" + desc + b"\0" * (-len(desc) % 4)


def test_notes_check_width_signedness_and_distinguish_missing_sites():
    ranges = [(100, 164)]
    complete = b"".join(note(name, 100 + index) for index, name in enumerate(rdma.EVENTS))
    assert rdma._probe_notes(complete, ranges) == dict.fromkeys(rdma.EVENTS, 1)
    assert not any(rdma._probe_notes(note("begin", 100, provider="other"), ranges).values())
    assert not all(rdma._probe_notes(note("begin", 100), ranges).values())
    for broken in (complete[:-1], complete + note("end", 100), note("begin", 164), note("begin", 100, [1]*4),
                   note("end", 101, [8, 8]), note("end", 101, [8]), note("end", 101, semaphore=1)):
        with pytest.raises(ValueError):
            rdma._probe_notes(broken, ranges)


PROBE_FIXTURE = {
    "begin": (8, 8, 4, 4), "end": (8, -8), "batch": (8, 8, 8, -4),
    "entry": (8, 8, 8, 8, 4), "work": (8, 8, 8, 8, 4, 4, 8, -4, 4, 4),
    "doorbell": (8, 4, 4, 8, -4, 1, -4, 8, -4), "completion": (8, 8, 8, 8, 8, 4, -4, -4, 4),
    "retry": (8, 8, 8, 8, 4, 4),
}


def offline_extension_fixture(probes, initializer_section=1):
    dependencies = ("libibverbs.so.1", "libmusa.so.1", "libmusart.so.4")
    dynstr = ("\0" + "\0".join((*dependencies, "PyInit_engine")) + "\0").encode()
    sections = b"\0.text\0.dynamic\0.dynstr\0.dynsym\0.hash\0.note.stapsdt\0.shstrtab\0"
    data = bytearray(64 + 2 * 56)
    headers = [bytes(64)]
    def section(name, kind, flags, content, alignment, link=0, info=0, entry_size=0):
        data.extend(bytes(-len(data) % alignment))
        start = len(data)
        data.extend(content)
        headers.append(struct.pack("<IIQQQQIIQQ", sections.index(name.encode() + b"\0"), kind, flags,
                                   start if flags & 2 else 0, start, len(content), link, info, alignment, entry_size))
        return start

    text_at = section(".text", 1, 6, b"\x90" * len(probes) + b"\x31\xc0\xc3", 16)
    strings_at = section(".dynstr", 3, 2, dynstr, 1)
    symbol = struct.pack("<IBBHQQ", dynstr.index(b"PyInit_engine"), 0x12, 0, initializer_section, text_at + len(probes), 3)
    symbols_at = section(".dynsym", 11, 2, bytes(24) + symbol, 8, link=2, info=1, entry_size=24)
    hash_at = section(".hash", 5, 2, struct.pack("<5I", 1, 2, 1, 0, 0), 4, link=3, entry_size=4)
    tags = [(1, dynstr.index(dep.encode())) for dep in dependencies]
    tags.extend([(4, hash_at), (5, strings_at), (10, len(dynstr)), (6, symbols_at), (11, 24), (0, 0)])
    dynamic = b"".join(struct.pack("<qQ", tag, value) for tag, value in tags)
    dynamic_at = section(".dynamic", 6, 2, dynamic, 8, link=2, entry_size=16)
    notes = b"".join(note(name, text_at + index, widths) for index, (name, widths) in enumerate(probes.items()))
    section(".note.stapsdt", 7, 0, notes, 4)
    section(".shstrtab", 3, 0, sections, 1)
    data.extend(bytes(-len(data) % 8))
    table_at = len(data)
    data.extend(b"".join(headers))
    ident = b"\x7fELF\x02\x01\x01" + bytes(9)
    struct.pack_into("<16sHHIQQQIHHHHHH", data, 0, ident, 3, 62, 1, 0, 64, table_at, 0, 64, 56, 2, 64, len(headers), 7)
    struct.pack_into("<IIQQQQQQ", data, 64, 1, 5, 0, 0, 0, table_at, table_at, 4096)
    struct.pack_into("<IIQQQQQQ", data, 120, 2, 4, dynamic_at, dynamic_at, dynamic_at, len(dynamic), len(dynamic), 8)
    return bytes(data)


@pytest.mark.pilot_scenario("cross_node")
def test_public_cli_cross_node_elf_abi_accepts_complete_only(tmp_path):
    extension, owner = tmp_path / "offline-fixture.so", tmp_path / "unused-owner"
    env = os.environ.copy()
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
    env.pop("PILOT_RDMA_TEST_ROOT", None)
    command = [sys.executable, "-B", "-m", "pilot_host.cli", "business", "--root", str(owner),
               "distributed", "inspect-rdma-elf", "--file", str(extension), "--review-digest"]
    def inspect(schema, approved=None, initializer_section=1):
        raw = offline_extension_fixture(schema, initializer_section)
        extension.write_bytes(raw)
        return subprocess.run(command + [approved or sha(raw)], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=30)

    complete = inspect(PROBE_FIXTURE)
    assert complete.returncode == 0, complete.stderr
    report = json.loads(complete.stdout)
    assert report["probe_abi_present"] and report["probe_locations"] == dict.fromkeys(PROBE_FIXTURE, 1)
    assert report["sha256"] == sha(extension.read_bytes()) and report["evidence_scope"] == "offline_elf"
    assert not report["request_transport_verified"] and not report["observed_model_process"]
    if reader := shutil.which("readelf"):
        view = subprocess.run([reader, "--wide", "--notes", str(extension)], capture_output=True, text=True, check=True)
        assert "pilot_rdma" in view.stdout and all(name in view.stdout for name in PROBE_FIXTURE)
    incomplete = inspect({key: value for key, value in PROBE_FIXTURE.items() if key != "doorbell"})
    assert incomplete.returncode == 0 and not json.loads(incomplete.stdout)["probe_abi_present"]
    assert json.loads(incomplete.stdout)["probe_locations"]["doorbell"] == 0
    invalid = inspect({**PROBE_FIXTURE, "begin": (1, 1, 1, 1)})
    assert invalid.returncode == 2 and not invalid.stdout
    non_code = inspect(PROBE_FIXTURE, initializer_section=2)
    assert non_code.returncode == 2 and not non_code.stdout
    unapproved = inspect(PROBE_FIXTURE, "0" * 64)
    assert unapproved.returncode == 2 and not unapproved.stdout
    assert not owner.exists() and set(tmp_path.iterdir()) == {extension}


def test_cli_rejects_unrelated_arguments_and_bad_artifacts(tmp_path):
    parent = tmp_path / "unused-owner"
    local = tmp_path / "input.so"
    local.write_bytes(b"fixture")
    prefix = ["--root", str(parent), "distributed"]
    for args in (["inspect-rdma-elf", "--file", str(local), "--review-digest", sha(b"other")],
                 ["inspect-rdma-elf", "--file", str(local), "--review-digest", sha(b"fixture")],
                 ["inspect-rdma-elf", "--file", str(local), "--server-id", "other"],
                 ["export-rdma-candidate", "--output", str(local), "--file", str(local), "--source-root", str(tmp_path)],
                 ["export-rdma-candidate", "--task-id", "extra"]):
        with pytest.raises(SystemExit) as error:
            main(prefix + args)
        assert error.value.code == 2
    assert not parent.exists() and {local} == set(tmp_path.iterdir())


@pytest.fixture(scope="module")
def local_store():
    return Path(os.environ.get("PILOT_RDMA_TEST_ROOT", Path(__file__).resolve().parents[1])).resolve()


@pytest.fixture(scope="module")
def release(local_store):
    filename = f'mooncake-{rdma.SOURCES[0]["commit"]}.tar.gz'
    match = next((local_store / ".local/resources/source-builds").glob("mooncake-*/" + filename), None)
    if match is None:
        pytest.skip("Pinned upstream Mooncake source archive is unavailable")
    return match, rdma._read_release(match)


@pytest.fixture(scope="module")
def sglang(local_store):
    db = local_store / "runs/pilot-infra/infra.sqlite3"
    if not db.is_file():
        pytest.skip("Pinned upstream SGLang materials are unavailable")
    checksum = "7dec068c7ab13f2164bcaeff25d8a0613ccd7bf206064408d6b88cc15ab97da6"
    with sqlite3.connect(db.as_uri() + "?mode=ro&immutable=1", uri=True) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='pd_batch_contents'").fetchone():
            pytest.skip("Pinned upstream SGLang materials are unavailable")
        row = conn.execute("SELECT raw FROM pd_batch_contents WHERE sha256=?", (checksum,)).fetchone()
        if not row:
            pytest.skip("Pinned upstream SGLang materials are unavailable")
    source = json.loads(row[0])
    assert digest(source) == checksum
    return {name: source[name] for name in rdma.prefill.PREFILL_ORIGINAL.keys() | rdma.decode.ORIGINAL.keys()}


def write_sources(root, sources):
    for name, raw in sources.items():
        file = root / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(raw.encode())


def test_pinned_release_reproducible_cli_export_applies_to_upstream(tmp_path, release, sglang, capsys):
    archive, native = release
    source_root = tmp_path / "sglang"
    upstream = tmp_path / "mooncake"
    owner = tmp_path / "unused"
    write_sources(source_root, sglang)
    write_sources(upstream, native)
    args = ["--root", str(owner), "distributed", "export-rdma-candidate", "--file", str(archive),
            "--source-root", str(source_root), "--output"]
    target = tmp_path / "candidate.zip"
    main(args + [str(target)])
    receipt = json.loads(capsys.readouterr().out)
    assert not receipt["formal_acceptance"] and sha(target.read_bytes()) == receipt["archive_sha256"]
    other = tmp_path / "second.zip"
    assert rdma.export_candidate(archive, source_root, other) == receipt and target.read_bytes() == other.read_bytes()
    with pytest.raises(SystemExit) as failure:
        main(args + [str(target)])
    assert failure.value.code == 2 and sha(target.read_bytes()) == receipt["archive_sha256"] and not owner.exists()
    with zipfile.ZipFile(target) as bundle:
        assert set(bundle.namelist()) == {"mooncake.patch", "sglang-prefill.patch", "sglang-decode.patch", "manifest.json"}
        manifest = json.loads(bundle.read("manifest.json"))
        assert sha(bundle.read("manifest.json")) == receipt["manifest_sha256"]
        assert manifest["decode_required_originals"] == {rdma.aux.CODEC: rdma.aux.ORIGINAL_CODEC}
        assert {**{name: item["candidate"] for name, item in manifest["decode_sources"].items()},
                **manifest["decode_required_originals"]} == rdma.decode.RDMA_STATE_SOURCES
        assert manifest["application_capture"]["decode_source_sha256"] == rdma.decode.RDMA_STATE_SOURCES[rdma.decode.DECODE]
        assert not any(manifest[k] for k in ("formal_acceptance", "verified_elf", "observed_model_process", "receiver_registration_verified"))
        assert manifest["probes"]["operand_bytes"] == {name: list(widths) for name, widths in rdma.OPERANDS.items()}
        receiver = tmp_path / "receiver"
        write_sources(receiver, sglang)
        for name, root, materials in (("mooncake.patch", upstream, "native_sources"), ("sglang-prefill.patch", source_root, "sglang_sources"),
                                      ("sglang-decode.patch", receiver, "decode_sources")):
            data = bundle.read(name)
            assert sha(data) == manifest["files"][name]
            path = tmp_path / name
            path.write_bytes(data)
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            for file, hashes in manifest[materials].items():
                assert sha((root / file).read_bytes()) == hashes["original"]
            for options in (["--check"], []):
                subprocess.run(["git", "-c", "core.autocrlf=false", "apply", *options, str(path)], cwd=root, check=True)
            for file, hashes in manifest[materials].items():
                assert sha((root / file).read_bytes()) == hashes["candidate"]
    sender = tmp_path / "sender-only"
    write_sources(sender, {key: sglang[key] for key in rdma.prefill.PREFILL_ORIGINAL})
    rdma.export_candidate(archive, sender, tmp_path / "sender-only.zip")
    with zipfile.ZipFile(tmp_path / "sender-only.zip") as bundle:
        assert "sglang-decode.patch" not in bundle.namelist() and not json.loads(bundle.read("manifest.json"))["decode_sources"]
    with pytest.raises(ValueError):
        rdma.export_candidate(archive, source_root, tmp_path / "reused-sources.zip")
    assert not (tmp_path / "reused-sources.zip").exists()


@pytest.mark.parametrize("component,expected", [("kv", 0), ("state", 1), ("aux", 2)])
def test_original_sglang_method_preserves_return_exception_and_scope(sglang, monkeypatch, component, expected):
    source = rdma.prefill_candidate({key: sglang[key] for key in rdma.prefill.PREFILL_ORIGINAL})[rdma.prefill.CONNECTOR]
    method = next(n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.FunctionDef) and n.name == "_transfer_data")
    events = []
    def end(status):
        events.append(status)
        return [["begin", 1, 4, 3, expected], ["end", 1, status]]

    hooks = SimpleNamespace(pilot_rdma_begin=lambda *args: events.append(args), pilot_rdma_end=end)
    monkeypatch.setitem(sys.modules, "mooncake", SimpleNamespace(engine=hooks))
    batch, final = ContextVar("batch", default=None), ContextVar("final", default=None)
    packets = []
    enabled = bytearray(16)
    env = {"_pilot_batch_scope": batch, "_pilot_component_scope": final,
           "_pilot_site_pages": {(os.getpid(), "rank-3"): (enabled, None)},
           "_pilot_emit_rank": lambda *args: packets.append(args), "_pilot_worker_event": lambda *args, **kw: packets.append(kw),
           "_pilot_batch_return": lambda *_: None, "time": time, "logger": logging.getLogger(__name__)}
    exec(compile(ast.Module(body=[method], type_ignores=[]), "<candidate-sglang>", "exec"), env)
    calls = []
    engine = SimpleNamespace(batch_transfer_sync=lambda *args: calls.append(args) or 0)
    manager, chunk = SimpleNamespace(engine=engine, attn_tp_rank=3), SimpleNamespace(room=4)
    transfer = env["_transfer_data"]
    def send():
        return transfer(manager, "session", [(1, 2, 16)])

    scope = batch if component == "kv" else final
    assert send() == 0 and calls == [("session", [1], [2], [16])] and not events
    token = scope.set((manager, chunk, component))
    try:
        assert send() == 0 and not events and not packets
        enabled[0] = 1
        assert send() == 0 and events == [(4, 3, expected), 0]
        assert packets == [{"call": 1, "part": 0, "parts": 1, "rows": [["begin", 1, 4, 3, expected], ["end", 1, 0]]}]
        def fail(*_args):
            raise RuntimeError("backend failure")

        engine.batch_transfer_sync = fail
        with pytest.raises(RuntimeError, match="backend failure"):
            send()
        assert events[-2:] == [(4, 3, expected), -1]
        engine.batch_transfer_sync = lambda *_: 0
        def broken(*args):
            raise RuntimeError("diagnostic failed")

        hooks.pilot_rdma_end = broken
        assert send() == 0 and packets[-1] == (manager, None)
        hooks.pilot_rdma_begin = broken
        assert send() == 0 and packets[-1] == (manager, None)
    finally:
        scope.reset(token)


def native_call(size=64, *, call=1, room=71, rank=0, component=0, chain=6):
    first = size // 2
    return [["begin", call, room, rank, component], ["batch", call, 1, 1, 0], ["entry", call, 1, 0, size, 1],
            ["work", call, 1, 0, 0, first, 0, chain, 0, 0, 1],
            ["work", call, 1, 0, first, size - first, 0, chain, 1, 1, 1],
            ["doorbell", chain, 7, 8, 1, 5, 1, 2, 2, 0],
            ["completion", call, chain, 0, chain, 1, 7, 0, 1, 0],
            ["completion", call, chain, 1, chain, 1, 7, 0, 1, 1], ["end", call, 0]]


def target_call(tag, size=64, **arguments):
    rows = []
    for row in native_call(size, **arguments):
        rows.append(row)
        if row[0] == "work":
            rows.append(["target", row[1], row[7], row[8], tag, 256 + row[4]])
    return rows


def add_queue_path(rows, *, major=231, minor=48, netns=(4, 102)):
    index = next(i for i, row in enumerate(rows) if row[0] == "doorbell")
    _, chain, qp, peer, _, fd, port, *_ = rows[index]
    rows.insert(index, ["queue_path", rows[0][1], chain, qp, peer, fd, port, major, minor, *netns])
    return rows


@pytest.mark.parametrize("defect", ["none", "missing", "partial", "foreign", "late", "duplicate", "wrong_fd", "wrong_qp", "wrong_peer", "wrong_port", "no_generation", "oversized", "mixed"])
def test_native_send_path_is_bound_to_every_original_doorbell(defect):
    from pilot_infra.pd_rdma_events import sender_writes

    rows = add_queue_path(native_call())
    state = add_queue_path(native_call(16, call=2, component=1, chain=7))
    if defect == "missing":
        del rows[5], state[5]
    elif defect == "partial":
        del state[5]
    elif defect == "late":
        rows[5], rows[6] = rows[6], rows[5]
    elif defect == "duplicate":
        rows.insert(5, list(rows[5]))
    elif defect == "mixed":
        state[5][8] += 1
    elif defect == "no_generation":
        rows[6][4] = state[6][4] = 0
    elif defect != "none":
        field = {"foreign": 1, "wrong_qp": 3, "wrong_peer": 4, "wrong_fd": 5, "wrong_port": 6, "oversized": 10}[defect]
        rows[5][field] += 2**64 if defect == "oversized" else 1
    if defect in {"none", "no_generation", "missing", "partial", "mixed"}:
        writes = sender_writes([rows, state], 71, 0)
        assert writes.get("sender_path") == ({"netns": [4, 102], "major_minor": "231:48", "port": 1} if defect in {"none", "no_generation"} else None)
    else:
        with pytest.raises(ValueError):
            sender_writes([rows, state], 71, 0)


@pytest.mark.parametrize("defect", ["none", "missing", "overlap", "unknown_wr", "foreign_call", "repeated", "cross_bucket", "late"])
def test_native_destination_replays_only_the_completed_writes(defect):
    from pilot_infra.pd_rdma_events import sender_writes
    from pilot_infra.pd_rdma_targets import _pilot_rdma_coverage

    tag = "a" * 64
    rows = target_call(tag)
    if defect == "missing":
        del rows[4]
    elif defect == "overlap":
        rows[6][-1] -= 1
    elif defect == "unknown_wr":
        rows[4][2] += 1
    elif defect == "foreign_call":
        rows[4][1] += 1
    elif defect == "repeated":
        rows.insert(5, rows[4])
    elif defect == "cross_bucket":
        rows[4][-1] = (1 << 24) - 1
    elif defect == "late":
        rows.insert(-1, rows.pop(4))
    if defect in ("none", "missing"):
        writes = sender_writes([rows], 71, 0)
        assert writes.get("kv_target") == (_pilot_rdma_coverage([(tag, 256, 64)]) if defect == "none" else None)
        assert writes["kv_bytes"] == 64
    else:
        with pytest.raises(ValueError):
            sender_writes([rows], 71, 0)


def test_decode_observer_reads_only_selected_suffix_and_rejects_foreign_sizes(monkeypatch):
    from pilot_infra.pd_rdma_targets import _pilot_decode_mrs, _pilot_rdma_coverage

    calls = []
    def lookup(room, rank, ranges):
        calls.append((room, rank, ranges))
        return [("a" * 64, a, size, 4) for a, size in ranges]

    class Receiver:
        pilot_receiver_regions = staticmethod(lookup)

    engine = Receiver()
    monkeypatch.setitem(sys.modules, "mooncake.engine", SimpleNamespace(TransferEngine=Receiver))
    queue = SimpleNamespace(kv_manager=SimpleNamespace(engine=SimpleNamespace(engine=engine),
                            kv_args=SimpleNamespace(kv_data_ptrs=[100, 200], kv_item_lens=[8, 8])))
    event = {"room": 71, "rank": 1, "page_size": 2}
    def sample(slot=None):
        return _pilot_decode_mrs(queue, [0, 2, 3], 2, slot, event)
    first = sample()["receiver_mr"]
    assert calls == [(71, 1, [(116, 8), (124, 8), (216, 8), (224, 8)])]
    assert {"coverage_sha256": first["coverage_sha256"], "bytes": first["bytes"]} == _pilot_rdma_coverage(
        [("a" * 64, 116, 16), ("a" * 64, 216, 16)])
    assert sample(1) == {} and len(calls) == 1
    engine.pilot_receiver_regions = lambda _, __, ranges: [("a" * 64, a, size, 5) for a, size in ranges]
    changed = sample()["receiver_mr"]
    assert changed["coverage_sha256"] == first["coverage_sha256"] and changed["generation_sha256"] != first["generation_sha256"]
    engine.pilot_receiver_regions = lambda _, __, ranges: [("a" * 64, a, size - 1, 5) for a, size in ranges]
    assert not sample()


@pytest.mark.parametrize("case", ["first", "warm", "legacy", "nine", "mixed", "other_context", "hybrid", "state_generation", "wrong_slot"])
def test_exported_decode_measures_the_original_request_and_socket_inventory(sglang, monkeypatch, case):
    from pilot_infra.pd_rdma_targets import unpack_queues
    from tests.test_pd_site_content import Buffer, _request

    sources = rdma.decode_candidate({name: sglang[name] for name in rdma.decode.ORIGINAL})
    tree = ast.parse(sources[rdma.decode.DECODE])
    helpers = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name.startswith("_pilot_")]
    env = {"_pilot_site_pages": {}, "_pilot_site_loss": set(), "_pilot_site_measured": set()}
    exec(compile(ast.Module(body=helpers, type_ignores=[]), rdma.decode.DECODE, "exec"), env)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(is_tensor=lambda x: isinstance(x, Buffer),
                        uint8=Buffer.dtype, strided=Buffer.layout))
    received = []
    room, rid = 2**63-1, "f" * 128
    class Socket:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def setblocking(self, block):
            assert not block

        def sendto(self, data, path):
            assert len(data) <= 2048 and path == "/run/pilot-pd-evidence/events.sock"
            received.append(json.loads(data)["event"])
            return len(data)

    monkeypatch.setattr(socket, "AF_UNIX", getattr(socket, "AF_UNIX", 1), raising=False)
    monkeypatch.setattr(socket, "socket", lambda *_: Socket())
    env["_pilot_site_pages"][(os.getpid(), "rank-0")] = (bytearray([1] + [0] * 15), threading.Lock())
    calls = []
    def regions(room_id, rank, ranges, queues=None):
        calls.append((room_id, rank, ranges))
        if queues is not None:
            count = 9 if case == "nine" else 8
            if case == "first" and len(calls) == 1:
                queues.append("pristine")
            else:
                queues.extend((231, 48 + int(case == "other_context" and i == 0), 1, 4, 200, sha(bytes([i])),
                               sha(bytes([128 + i])), count + int(case == "mixed" and i == 0)) for i in range(count))
        return [("a" * 64, address, length, 5 + int(case == "state_generation" and len(calls) == 2 and i == len(ranges) - 1))
                for i, (address, length) in enumerate(ranges)]

    class Engine:
        pilot_receiver_regions = staticmethod(regions if case != "legacy" else lambda room, rank, ranges: regions(room, rank, ranges))

    monkeypatch.setitem(sys.modules, "mooncake.engine", SimpleNamespace(TransferEngine=Engine))
    hybrid = case in {"hybrid", "state_generation", "wrong_slot"}
    _, _, _, _, payload = _request(0, room, rid, source=True, hybrid=hybrid)
    dst, dr, pages, slot, blocks = _request(0, room, rid, source=False, hybrid=hybrid)
    dst.kv_manager.engine = SimpleNamespace(engine=Engine())
    state = [[SimpleNamespace(item=lambda: slot + int(case == "wrong_slot"))]] if hybrid else []
    env["_pilot_decode_before"](dst, dr, pages, state, 0)
    for source, target in zip(payload, blocks, strict=True):
        target.numpy()[:] = source.numpy()
    env["_pilot_decode_after"](dst.transfer_queue, dr, room)
    if case == "wrong_slot":
        assert not calls and not received
        return
    assert len(calls) == 2 and calls[0] == calls[1] and calls[0][:2] == (room, 0)
    assert [e["kind"] for e in received] == ["receive_before", "receive_after"]
    for e in received:
        if isinstance(e.get("receiver_queues"), list):
            e["receiver_queues"] = unpack_queues(e["receiver_queues"])
        rdma.decode._receive_event(e, 0)
    assert bool(received[0].get("receiver_route_pristine")) == (case == "first")
    rank = rdma.decode._received_content(list(enumerate(received, 1)), 3, {"room": room, "rid": rid, "rank": 0}, [])
    if case == "state_generation":
        assert "received_content" in rank and "receiver_mr" not in rank and "receiver_queues" not in rank
        return
    if hybrid:
        args = dst.kv_manager.kv_args
        assert calls[0][2][-2:] == [(ptr + slot * size, size) for ptr, size in zip(args.state_data_ptrs[0], args.state_item_lens[0], strict=True)]
        assert rank["receiver_mr"]["state"]["bytes"] == rank["received_content"]["state_bytes"] > 0
    assert rank["received_content"]["kv_bytes"] == rank["receiver_mr"]["bytes"]
    assert len(rank.get("receiver_queues", {}).get("peers", [])) == (8 if case in {"first", "warm", "hybrid"} else 0)


@pytest.mark.parametrize("defect", ["none", "lost", "read", "partial_post", "post_failure", "false_anchor", "foreign_anchor",
                                    "failed_cq", "read_cq", "wrong_qp", "shifted", "duplicate", "retry", "foreign_call", "order",
                                    "mixed_generation", "room", "rank", "overflow", "replayed", "signaled", "cross_signaled"])
def test_request_scoped_pinned_write_and_fifo_completion_vectors(defect):
    from pilot_infra.pd_rdma_events import sender_writes

    rows = native_call()
    state = native_call(16, call=2, component=1, chain=7)
    cases = {"read": (3, 10, 0), "partial_post": (5, 8, 1), "post_failure": (5, 9, 5),
             "false_anchor": (6, 9, 1), "foreign_anchor": (6, 4, 7), "failed_cq": (7, 7, 5),
             "read_cq": (7, 8, 2), "wrong_qp": (7, 6, 10), "shifted": (4, 4, 31),
             "foreign_call": (7, 1, 2), "room": (0, 2, 72), "rank": (0, 3, 2),
             "overflow": (2, 4, 2**64), "signaled": (4, 9, 0), "cross_signaled": (3, 9, 1)}
    if defect in cases:
        index, operand, value = cases[defect]
        rows[index][operand] = value
    elif defect == "lost":
        del rows[7]
    elif defect == "duplicate":
        rows.insert(-1, list(rows[6]))
    elif defect == "retry":
        rows.insert(-1, ["retry", 1, 1, 0, 0, 1, 3])
    elif defect == "order":
        rows[5], rows[6] = rows[6], rows[5]
    elif defect == "mixed_generation":
        state[5][4] = 2
    elif defect == "replayed":
        state = copy.deepcopy(rows)
    if defect == "none":
        assert sender_writes([rows, state], 71, 0) == {"kv_bytes": 64, "state_bytes": 16, "aux_bytes": 0, "work_requests": 4}
    else:
        with pytest.raises(ValueError):
            sender_writes([rows, state], 71, 0)


def test_existing_native_library_and_invalid_init_symbols(local_store, tmp_path, capsys):
    lib = next((local_store / ".local/native-builds").rglob("engine.cpython-310-x86_64-linux-gnu.so"), None)
    if lib is None:
        pytest.skip("Existing uninstrumented MUSA 4 extension is unavailable")
    raw = lib.read_bytes()
    main(["--root", str(tmp_path), "distributed", "inspect-rdma-elf", "--file", str(lib), "--review-digest", sha(raw)])
    report = json.loads(capsys.readouterr().out)
    assert not any(report[k] for k in ("probe_abi_present", "observed_model_process", "request_transport_verified"))
    assert not any(report["probe_locations"].values()) and report["evidence_scope"] == "offline_elf"
    table = ELFFile(io.BytesIO(raw)).get_section_by_name(".dynsym")
    index = next(i for i, s in enumerate(table.iter_symbols()) if s.name == "PyInit_engine")
    offset = table.header.sh_offset + index * table.header.sh_entsize
    for delta, value in ((4, b"\x11"), (5, b"\x02"), (6, b"\xf1\xff"), (8, bytes(8))):
        changed = bytearray(raw)
        changed[offset + delta:offset + delta + len(value)] = value
        candidate = tmp_path / "candidate.so"
        candidate.write_bytes(changed)
        with pytest.raises(ValueError, match="initializer"):
            rdma.inspect_elf(candidate, sha(changed))


def test_pinned_cpp_fifo_covers_only_same_queue_and_discards_duplicate(tmp_path, release):
    archive, _ = release
    with tarfile.open(archive) as tar:
        name = rdma.SOURCES[0]["root_directory"] + "/mooncake-transfer-engine/include/transport/rdma_transport/rdma_posted_fifo.h"
        (tmp_path / "fifo.h").write_bytes(tar.extractfile(name).read())
    program = """
#include "fifo.h"
#include <cassert>
int main() {
    int a, b, c;
    std::deque<int*> first{&a, &b}, second{&c};
    std::vector<int*> out;
    assert(!mooncake::shouldSignalRdmaWr(0, 2, 2));
    assert(mooncake::shouldSignalRdmaWr(1, 2, 2));
    assert(mooncake::collectPostedFifo(second, &b, out) == 0 && out.empty());
    assert(mooncake::collectPostedFifo(first, &b, out) == 2 && out[0] == &a && out[1] == &b);
    assert(mooncake::collectPostedFifo(first, &b, out) == 0 && out.size() == 2);
    assert(mooncake::collectPostedFifo(second, &c, out) == 1 && out.back() == &c);
}
"""
    compile_program(tmp_path, program)


def test_cpp_recorder_keeps_workers_calls_and_caps_separate(tmp_path, release):
    _, pristine = release
    patched = rdma.native_candidate(pristine)
    header = patched[rdma.TRANSPORT]
    emit = header[header.index("using PilotSink ="):header.index("class RdmaEndPoint;")]
    native = patched[rdma.PYBIND]
    recording = native[native.index("struct PilotRow {"):native.index("\n}\n", native.index("capture.lost = true;\n    }\n}")) + 2]
    compile_program(tmp_path, """
#include <algorithm>
#include <array>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <map>
#include <mutex>
#include <thread>
#include <vector>
""" + emit + recording + """
int main() {
    pilot_captures.emplace(1, PilotCapture{});
    pilot_captures.emplace(2, PilotCapture{});
    pilot_emit(pilot_record, 1, "begin", 1, 71, 0, 0);
    std::thread worker([] { pilot_emit(pilot_record, 1, "work", 1, 1, 0, 0, 64, 0, 3, 0, 1, 1); });
    std::thread other([] { for (int i = 0; i < 1025; ++i) pilot_emit(pilot_record, 2, "retry", 2, 1, 0, 0, 1, 3); });
    worker.join();
    other.join();
    pilot_emit(pilot_record, 1, "end", 1, -13);
    const auto& first = pilot_captures.at(1);
    assert(!first.lost && first.rows.size() == 3);
    assert(!std::strcmp(first.rows[1].event, "work") && first.rows[1].count == 10 && first.rows[1].args[4] == 64);
    assert(static_cast<int64_t>(first.rows[2].args[1]) == -13);
    assert(pilot_captures.at(2).lost && pilot_captures.at(2).rows.size() == 1024);
    pilot_captures.erase(1);
    pilot_emit(pilot_record, 1, "completion", 1, 3, 0, 3, 0, 1, 0, 1, 1);
    assert(!pilot_captures.count(1));
}
""")


def test_pinned_cpp_reads_only_live_registered_writable_bytes(tmp_path, release):
    _, pristine = release
    patched = rdma.native_candidate(pristine)
    context = patched[rdma.CONTEXT]
    start = context.index("bool RdmaContext::pilotRegion")
    query = context[start:context.index("uint32_t RdmaContext::rkey", start)]
    allocation = context[context.index("    static std::atomic<uint64_t> pilot_generation"):context.index(
        "    memory_region_map_[reinterpret_cast<uintptr_t>(mrMeta.addr)]")]
    compile_program(tmp_path, """
#include <atomic>
#include <cassert>
#include <cstdint>
#include <map>
constexpr int IBV_ACCESS_REMOTE_WRITE = 2;
struct Device { int context; };
struct MR { Device *pd; int context; unsigned rkey; void *addr; uint64_t length; };
struct Region { void *addr; uint64_t length; MR *mr; uint64_t pilot_generation = 0; bool pilot_remote_write = false; };
struct RWSpinlock { struct ReadGuard { explicit ReadGuard(RWSpinlock &) {} }; };
struct RdmaContext {
    Device *pd_; RWSpinlock memory_regions_lock_;
    std::map<uint64_t,Region> memory_region_map_;
    auto findMemoryRegionContaining(uint64_t address) {
        auto it = memory_region_map_.upper_bound(address);
        return it == memory_region_map_.begin() ? memory_region_map_.end() : --it;
    }
    void publish(Region mrMeta, int access) {
""" + allocation + """
        memory_region_map_[reinterpret_cast<uintptr_t>(mrMeta.addr)] = mrMeta;
    }
    bool pilotRegion(uint64_t,uint64_t,uint32_t&,uint64_t&);
};
""" + query + """
int main() {
    Device device{2}, other{3};
    char block[64];
    MR mr{&device, 2, 7, block, 64};
    Region region{block, 64, &mr};
    RdmaContext ctx{&device};
    auto base = reinterpret_cast<uintptr_t>(block);
    uint32_t key = 0; uint64_t version = 0;
    auto sample = [&](uint64_t address, uint64_t size) { return ctx.pilotRegion(address,size,key,version); };
    ctx.publish(region, 0);
    assert(!sample(base,1));
    ctx.publish(region, IBV_ACCESS_REMOTE_WRITE);
    assert(sample(base+32,32) && key == 7 && version);
    auto first = version;
    assert(!sample(base+32,33) && !sample(base-1,1) && !sample(base,0) && !sample(base,UINT64_MAX));
    mr.pd = &other;
    assert(!sample(base,1));
    mr.pd = &device;
    mr.length = 63;
    assert(!sample(base,1));
    mr.length = 64;
    ctx.memory_region_map_.erase(base);
    assert(!sample(base,1));
    ctx.publish(region, IBV_ACCESS_REMOTE_WRITE);
    assert(sample(base,64) && key == 7 && version != first);
}
""")


def test_pinned_cpp_queue_brackets_the_original_file_description_and_primary_port(tmp_path, release):
    _, pristine = release
    source = rdma.native_candidate(pristine)[rdma.POST]
    sample = source[source.index("struct PilotQueuePath {"):source.index("\n};", source.index("~PilotQueuePath()")) + 3]
    start = source.index("const bool pilot_before =")
    assert start < source.index("int rc = ibv_post_send(", start) < source.index("const bool pilot_after =", start)
    recv = source[source.index("bool RdmaEndPoint::pilotRoutesPristine()"):source.index("size_t RdmaEndPoint::getQPNumber() const")]
    setup = source[source.index("int RdmaEndPoint::doSetupConnection(int qp_index,"):]
    assert setup.index("pilot_route_generation_ = pilot_next_route.fetch_add") < setup.index("ibv_modify_qp(")
    compile_program(tmp_path, """
#include <cassert>
#include <cerrno>
#include <array>
#include <vector>
#include <atomic>
#include <cstdint>
#include <cstring>
namespace fixture {
constexpr int F_DUPFD_CLOEXEC = 11, SYS_kcmp = 15, KCMP_FILE = 0;
constexpr int IBV_QPT_RC = 2, IBV_QPS_RTS = 3, IBV_DEVICE_AUTO_PATH_MIG = 16;
constexpr int IBV_QP_STATE = 1, IBV_QP_DEST_QPN = 2, IBV_QP_PORT = 4, IBV_QP_AV = 8;
int opened = 1, pinned = 0, held_fd = 77, closed = 0, mig = 0, actual_peer = 8, actual_port = 1, qstate = 3;
int devno = 48, namespace_inode = 102;
bool query_fails = false, file_query_allowed = true, has_fcntl_query = false, alternate_cq = false;
struct stat { uint64_t st_dev, st_ino; int st_mode, st_rdev; };
int fcntl(int fd, int cmd, int minimum) {
    if (cmd == 1027) return has_fcntl_query ? int(fd == 5 && minimum == held_fd && pinned == opened) : -1;
    assert(fd == 5 && cmd == F_DUPFD_CLOEXEC && minimum == 3); pinned = opened; return held_fd;
}
int getpid() { return 1; }
int syscall(int, int, int, int, int fd, int held) {
    return file_query_allowed && fd == 5 && held == held_fd && pinned == opened ? 0 : -1;
}
int fstat(int fd, struct stat *s) { assert(fd == held_fd); s->st_mode = 1; s->st_rdev = devno; return 0; }
bool S_ISCHR(int mode) { return mode == 1; }
int major(int) { return 231; }
int minor(int val) { return val; }
int stat(const char *path, struct stat *s) {
    assert(!std::strcmp(path, "/proc/thread-self/ns/net")); s->st_dev = 4; s->st_ino = namespace_inode; return 0;
}
int close(int fd) { assert(fd == held_fd); ++closed; return 0; }
struct ibv_context { int cmd_fd, async_fd; };
struct ibv_pd { ibv_context *context; };
struct ibv_cq { ibv_context *context; };
struct ibv_qp { void *qp_context; ibv_context *context; ibv_pd *pd; ibv_cq *send_cq, *recv_cq; int qp_type; unsigned qp_num; };
struct ibv_device_attr { int device_cap_flags; };
union ibv_gid { unsigned char raw[16]; };
struct Address { int port_num, is_global; struct { int sgid_index; ibv_gid dgid; } grh; };
struct ibv_qp_attr { int qp_state; unsigned dest_qp_num; int port_num; Address ah_attr; };
struct ibv_qp_init_attr { int qp_type; ibv_cq *send_cq, *recv_cq; };
unsigned char local_address = 3, destination = 4;
int ibv_query_gid(ibv_context*, int port, int index, ibv_gid *gid) {
    assert(index == 3 && port == 1); gid->raw[0] = local_address; return 0;
}
int ibv_query_device(ibv_context*, ibv_device_attr* caps) { caps->device_cap_flags = mig; return 0; }
int ibv_query_qp(ibv_qp *qp, ibv_qp_attr *attr, int mask, ibv_qp_init_attr *init) {
    assert(mask == 15); *attr = {qstate, static_cast<unsigned>(actual_peer), actual_port, {actual_port}};
    attr->ah_attr.is_global = 1; attr->ah_attr.grh.sgid_index = 3; attr->ah_attr.grh.dgid.raw[0] = destination;
    *init = {qp->qp_type, alternate_cq ? nullptr : qp->send_cq, qp->recv_cq}; return query_fails;
}
""" + sample + """
struct RdmaContext {
    ibv_context *ctx; ibv_pd *domain;
    auto context() { return ctx; } auto pd() { return domain; } uint8_t portNum() { return 1; }
};
struct RWSpinlock { struct WriteGuard { explicit WriteGuard(RWSpinlock&){} }; };
constexpr int CONNECTED = 1;
std::atomic<uint64_t> pilot_next_route{1};
struct RdmaEndPoint {
    RdmaContext& context_; ibv_cq *cq_; std::vector<ibv_qp*> qp_list_; std::vector<unsigned> peer_qp_num_list_;
    uint64_t pilot_route_generation_ = 0; std::atomic<bool> active_{true}; std::atomic<int> status_{CONNECTED}; RWSpinlock lock_;
    static bool pilotRoutesPristine();
    std::vector<std::array<uint64_t,12>> pilotReceiverQueues(RdmaContext*);
};
""" + recv + """
int run() {
    ibv_context ctx{5, 6}, other{5, 7}; ibv_pd pd{&ctx}; ibv_cq cq{&ctx}; int owner;
    ibv_qp qp{&owner, &ctx, &pd, &cq, &cq, IBV_QPT_RC, 7};
    int initially_closed = closed;
    {
        PilotQueuePath p;
        auto check = [&]{ return p.sample(&qp, &ctx, &pd, &cq, &owner, 7, 8, 1); };
        assert(check() && check() && p.major_id == 231 && p.minor_id == 48 && p.ns_dev == 4 && p.ns_ino == 102);
        assert(p.routed);
        destination++; assert(check() && !p.routed); destination--;
        opened++; assert(!check()); opened--;
        actual_peer++; assert(!check()); actual_peer--;
        actual_port++; assert(!check()); actual_port--;
        qstate--; assert(!check()); qstate++;
        devno++; assert(!check()); devno--;
        namespace_inode++; assert(!check()); namespace_inode--;
        ctx.async_fd = ctx.cmd_fd; assert(!check()); ctx.async_fd = 6;
        file_query_allowed = false; assert(!check()); has_fcntl_query = true; assert(check());
        opened++; assert(!check()); opened--; file_query_allowed = true;
        qp.qp_num++; assert(!check()); qp.qp_num--;
        mig = IBV_DEVICE_AUTO_PATH_MIG; assert(!check()); mig = 0;
        query_fails = true; assert(!check()); query_fails = false;
        qp.context = &other; assert(!check()); qp.context = &ctx;
        alternate_cq = true; assert(!check()); alternate_cq = false;
        assert(check());
    }
    assert(closed == initially_closed + 1);
    RdmaContext receiver{&ctx, &pd}, unrelated{&ctx, &pd};
    RdmaEndPoint ep{receiver, &cq, {&qp}, {8}}; qp.qp_context = &ep;
    assert(ep.pilotRoutesPristine()); pilot_next_route++; assert(!ep.pilotRoutesPristine());
    assert(ep.pilotReceiverQueues(&receiver).empty()); ep.pilot_route_generation_ = 12;
    auto rows = ep.pilotReceiverQueues(&receiver);
    assert(rows.size() == 1 && rows[0][0] == 231 && rows[0][1] == 48 && rows[0][2] == 1 && rows[0][3] == 4 &&
           rows[0][4] == 102 && rows[0][5] == 3 && rows[0][7] == 7 && rows[0][8] == 4 && rows[0][10] == 8 && rows[0][11] == 12);
    assert(ep.pilotReceiverQueues(&unrelated).empty());
    ep.pilot_route_generation_++; assert(ep.pilotReceiverQueues(&receiver)[0][11] == 13);
    destination = local_address; assert(ep.pilotReceiverQueues(&receiver).empty()); destination = 4;
    qp.pd = nullptr; assert(ep.pilotReceiverQueues(&receiver).empty()); qp.pd = &pd;
    ep.active_ = false; assert(ep.pilotReceiverQueues(&receiver).empty()); ep.active_ = true;
    ep.status_ = 0; assert(ep.pilotReceiverQueues(&receiver).empty()); ep.status_ = CONNECTED;
    ep.qp_list_.resize(9, &qp); ep.peer_qp_num_list_.resize(9, 8); assert(ep.pilotReceiverQueues(&receiver).empty());
    return 0;
}
}
int main() { return fixture::run(); }
""")


def compile_program(tmp_path, program):
    (tmp_path / "main.cpp").write_text(program, encoding="utf-8")
    env = os.environ.copy()
    if compiler := shutil.which("c++"):
        exe = tmp_path / ("fifo.exe" if os.name == "nt" else "fifo")
        command = [compiler, "-std=c++17", "main.cpp", "-o", str(exe)]
    elif os.name == "nt":
        finder = Path(os.environ["ProgramFiles(x86)"]) / "Microsoft Visual Studio/Installer/vswhere.exe"
        if not finder.exists():
            pytest.skip("A C++17 compiler is unavailable")
        found = subprocess.check_output([str(finder), "-latest", "-products", "*", "-requires",
                                         "Microsoft.VisualStudio.Component.VC.Tools.x86.x64", "-property", "installationPath"], text=True).strip()
        msvc = next(iter(sorted((Path(found) / "VC/Tools/MSVC").glob("*/bin/Hostx64/x64/cl.exe"), reverse=True)), None)
        sdk = Path(os.environ.get("WindowsSdkDir") or Path(os.environ["ProgramFiles(x86)"]) / "Windows Kits/10")
        ucrt = next(iter(sorted((sdk / "Include").glob("*/ucrt"), reverse=True)), None)
        if msvc is None or ucrt is None:
            pytest.skip("A C++17 compiler is unavailable")
        tools, inc, lib = msvc.parents[3], ucrt.parent, sdk / "Lib" / ucrt.parent.name
        env["PATH"] = os.pathsep.join((str(msvc.parent), env["PATH"]))
        env["INCLUDE"] = os.pathsep.join(map(str, (tools / "include", ucrt, inc / "um", inc / "shared")))
        env["LIB"] = os.pathsep.join(map(str, (tools / "lib/x64", lib / "ucrt/x64", lib / "um/x64")))
        exe = tmp_path / "fifo.exe"
        command = [str(msvc), "/nologo", "/std:c++17", "/EHsc", "/MT", "main.cpp", "/Fe:fifo.exe"]
    else:
        pytest.skip("A C++17 compiler is unavailable")
    build = subprocess.run(command, cwd=tmp_path, env=env, capture_output=True, text=True, errors="replace", timeout=60)
    assert build.returncode == 0, build.stdout + build.stderr
    subprocess.run([str(exe)], cwd=tmp_path, check=True, timeout=10)
