import ast
import hashlib
import importlib.util
import json
import logging
import os
import shutil
import sys
import zipfile
from contextlib import nullcontext
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_host.business_cli import main as owner_command
from pilot_infra import pd_hicache_export as exporter
from pilot_infra.pd_site_candidates import _local_path, _original

SOURCES = {
    "srt/disaggregation/decode_hicache_mixin.py": ("ffc6195b82ff00f9b7a524b42ded565592d6895d000aaddf22825c99ad9c7512", {
        "DecodePrefixMatch": None, "HiCacheRestoreResult": None, "HiCacheRestoreGatedKVReceiver": None,
        "DecodeHiCacheTransferMixin": {"_try_hicache_queue_load_back", "_process_hicache_local_restores", "_commit_hicache_local_restore_to_req"}}),
    "srt/managers/cache_controller.py": ("e8d0755d9c2cbc97a5d78a300a6abbe537664c9a6b91366efc903de20c5b5919", {
        "CacheOperation": None, "LayerLoadingEvent": None, "LayerDoneCounter": None, "HiCacheController": {"load", "move_indices", "start_loading"}}),
    "srt/mem_cache/hiradix_cache.py": ("46abc413f85292a91f44c0306a25569d68fb0fd1eeb3b65efac28d1e7c96b672", {
        "HiRadixCache": {"init_load_back", "load_back", "is_load_back_event_done", "ready_to_load_host_cache"}}),
    "srt/mem_cache/pool_host/mha.py": ("49bb23e90a2ee6fe241f5f8a1ac861f9a7dce987ef2ea9bab236979d28041693", {
        "MHATokenToKVPoolHost": {"load_to_device_per_layer"}}),
}


class Indices(list):
    is_cuda = False

    def __getitem__(self, key):
        value = super().__getitem__(key)
        return Indices(value) if isinstance(key, slice) else value

    def clone(self):
        return Indices(self)

    def cpu(self):
        return self

    def sort(self):
        order = sorted(range(len(self)), key=self.__getitem__)
        return Indices(self[i] for i in order), order

    def index_select(self, axis, order):
        assert axis == 0
        return Indices(self[i] for i in order)


@pytest.fixture(scope="module")
def pinned_root():
    configured = os.environ.get("PILOT_TEST_SGLANG_HICACHE_ROOT") or os.environ.get("PILOT_TEST_SGLANG_SOURCE_ROOT")
    root = _local_path(configured or Path(__file__).resolve().parents[1] / ".local/sglang-package")
    if not configured and any(not (root / path).is_file() for path in SOURCES):
        pytest.skip("Set PILOT_TEST_SGLANG_SOURCE_ROOT to replay the archived HiCache modules")
    return root


def class_source(sources):
    classes = []
    for path, (_, methods) in SOURCES.items():
        source = ast.parse(sources[path])
        for name, selected in methods.items():
            cls, = [node for node in source.body if isinstance(node, ast.ClassDef) and node.name == name]
            if selected is not None:
                cls.bases = []
                cls.body = [fn for fn in cls.body if isinstance(fn, ast.FunctionDef) and fn.name in selected]
                assert {fn.name for fn in cls.body} == selected
            classes.append(ast.unparse(cls))
    return "from __future__ import annotations\n" + "\n".join(classes)


@pytest.fixture(scope="module")
def pinned_classes(pinned_root):
    return class_source({name: _original(pinned_root, name, pin) for name, (pin, _) in SOURCES.items()})


@pytest.fixture(scope="module")
def installed(pinned_root, tmp_path_factory):
    if not (pinned_root / exporter.POLICY).is_file():
        pytest.skip("The five-file Decode host-cache diagnostic needs its pinned schedule_policy.py")
    root = tmp_path_factory.mktemp("hicache")
    target = root / "diagnostic.zip"
    owner_command(["--root", str(root), "distributed", "export-hicache-diagnostic", "--source-root", str(pinned_root), "--output", str(target)])
    package = root / "sglang"
    for name in exporter.PINS:
        (package / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(pinned_root / name, package / name)
    with zipfile.ZipFile(target) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        assert set(manifest["original_sha256"]) == set(exporter.PINS) and not manifest["formal_acceptance"]
        for name, digest in manifest["overlay_sha256"].items():
            raw = archive.read(name)
            assert hashlib.sha256(raw).hexdigest() == digest
            (root / name).write_bytes(raw)
    helper_path = package / exporter.HELPER
    spec = importlib.util.spec_from_file_location("pilot_hicache_capture", helper_path)
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    methods = class_source({name: (package / name).read_text(encoding="utf-8") for name in SOURCES})
    policy = ast.parse((package / exporter.POLICY).read_bytes())
    match, = [n for n in policy.body if getattr(n, "name", None) == "match_prefix_for_req"]
    return package, helper, methods + "\n" + ast.unparse(match)


@pytest.mark.parametrize("case", ["copy", "resident_on_rematch", "empty_consumer", "insufficient_coverage"])
def test_pinned_decode_host_cache_restores_bind_the_copy_and_completion(pinned_classes, case):
    replay(pinned_classes, case)


@pytest.mark.parametrize(("case", "defect", "status", "reason"), [
    ("copy", "", "cpu_copy_replay", None),
    ("resident_on_rematch", "", "resident_on_rematch", None),
    ("empty_consumer", "", "no_consumer", None),
    ("insufficient_coverage", "", "incomplete", "rematch_coverage"),
    ("copy", "wrong_row", "incomplete", "request_row"),
    ("copy", "dropped_v", "incomplete", "destination_mismatch"),
    ("copy", "replaced_pool", "incomplete", "destination_binding"),
    ("copy", "budget", "incomplete", "content_bound"),
    ("copy", "unfinished_ack", "incomplete", "completion_unobserved"),
    ("copy", "shared_batch", "incomplete", "shared_batch"),
    ("copy", "slot_reuse", "incomplete", "completion_slot_reused"),
    ("copy", "unchanged", "incomplete", "destination_preexisting"),
    ("copy", "foreign_source", "incomplete", "source_origin"),
    ("copy", "changed_source", "incomplete", "source_digest"),
    ("copy", "other_request", None, None),
    ("copy", "tensor_rows", "cpu_copy_replay", None),
])
def test_exported_diagnostic_observes_the_frozen_producer(installed, tmp_path, monkeypatch, case, defect, status, reason):
    package, helper, methods = installed
    if defect == "budget":
        monkeypatch.setattr(helper, "MAX_BYTES", 1)
    if defect == "changed_source":
        monkeypatch.setitem(helper.INSTALLED_SHA256, exporter.POLICY, "0" * 64)
    for name in exporter.PINS:
        module = "sglang." + name[:-3].replace("/", ".")
        path = tmp_path / "elsewhere.py" if defect == "foreign_source" and name == exporter.TREE else package / name
        monkeypatch.setitem(sys.modules, module, SimpleNamespace(__file__=str(path)))
    target = tmp_path / "receipt.json"
    key = hashlib.sha256(b"other" if defect == "other_request" else b"r").hexdigest()
    monkeypatch.setenv("PILOT_HICACHE_REQUEST_SHA256", key)
    monkeypatch.setenv("PILOT_HICACHE_REPORT", str(target))
    replay(methods, case, helper=helper, defect=defect)
    if status is None:
        assert not target.exists()
        return
    evidence = json.loads(target.read_bytes())
    assert evidence["status"] == status and evidence.get("reason") == reason
    assert evidence["source_recipe"] == helper.SOURCE_RECIPE and evidence["request_sha256"] == key and not evidence["formal_acceptance"]
    if status == "cpu_copy_replay":
        assert evidence["capture_sha256"] == hashlib.sha256((package / exporter.HELPER).read_bytes()).hexdigest()
        assert evidence["installed_sha256"] == helper.INSTALLED_SHA256
        assert evidence["host_slots"] == [4, 1] and evidence["allocated_slots"] == [2, 6]
        assert evidence["committed_slots"] == [7, 2, 6] and evidence["request_row"] == 3
        assert evidence["device_events_complete"] and len(evidence["layers"]) == 2 and evidence["node_id"] == 29
        for layer, record in enumerate(evidence["layers"]):
            for channel, base in (("k", 10), ("v", 40)):
                values = [base + layer * 10 + i for i in (1, 4)]
                raw = bytes(values)
                if defect == "tensor_rows":
                    import torch
                    raw = torch.tensor(values, dtype=torch.bfloat16).view(torch.uint8).numpy().tobytes()
                expected = hashlib.sha256(raw).hexdigest()
                assert record[channel]["source_sha256"] == record[channel]["after_sha256"] == expected
                assert record[channel]["before_sha256"] == hashlib.sha256(bytes(len(raw))).hexdigest()


def test_export_rejects_an_unreviewed_fifth_source_and_existing_outputs(pinned_root, tmp_path):
    if not (pinned_root / exporter.POLICY).is_file():
        pytest.skip("A reviewed schedule policy is required")
    root = tmp_path / "sglang"
    for name in exporter.PINS:
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(pinned_root / name, root / name)
    target = tmp_path / "new.zip"
    target.write_bytes(b"existing")
    with pytest.raises(ValueError, match="new .zip"):
        exporter.export_diagnostic(root, target)
    assert target.read_bytes() == b"existing"
    target = tmp_path / "rejected.zip"
    with (root / exporter.POLICY).open("ab") as file:
        file.write(b"\n")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        exporter.export_diagnostic(root, target)
    assert not target.exists()


def replay(pinned_classes, case, *, helper=None, defect=""):
    pending, calls, commits = [], [], []

    class Event:
        done = True

        def record(self):
            self.done = False
            pending.append(lambda: setattr(self, "done", True))

        def query(self):
            return self.done

        def wait(self, _stream):
            pass

    def transfer(*, src_layers, dst_layers, src_indices, dst_indices, page_size):
        assert page_size == 1
        calls.append((list(src_indices), list(dst_indices)))
        def copy_rows():
            for channel, (src, dst) in enumerate(zip(src_layers, dst_layers, strict=True)):
                if defect == "dropped_v" and channel == 1:
                    continue
                for i, j in zip(src_indices, dst_indices, strict=True):
                    dst[j] = src[i]
        pending.append(copy_rows)

    scope = {"__name__": __name__, "Enum": Enum, "dataclass": dataclass, "logger": logging.getLogger(__name__),
             "torch": SimpleNamespace(cat=lambda tensors: Indices(v for t in tensors for v in t)),
             "device_module": SimpleNamespace(Event=Event, stream=lambda _: nullcontext()), "transfer_kv_direct": transfer,
             "make_timing_event_pair": lambda: (Event(), Event(), False),
             "InitLoadBackParams": lambda **values: SimpleNamespace(mem_quota=None, **values), "StorageMedium": SimpleNamespace(GPU="gpu"),
             "HiCacheAck": SimpleNamespace, "KVPoll": SimpleNamespace(Success="success", Transferring="transferring")}
    scope.update(_pilot_hicache=helper, MatchPrefixParams=SimpleNamespace, RadixKey=SimpleNamespace,
                 envs=SimpleNamespace(SGLANG_RADIX_FORCE_MISS=SimpleNamespace(get=lambda: False)))
    exec(pinned_classes, scope)
    scheduler = scope["DecodeHiCacheTransferMixin"]()
    tree = scope["HiRadixCache"]()
    controller = scope["HiCacheController"]()
    scheduler.tree_cache, tree.cache_controller = tree, controller
    controller.layer_done_counter = scope["LayerDoneCounter"](2)
    controller.io_backend, controller.layer_num, controller.has_draft = "direct", 2, False
    controller.load_queue, controller.ack_load_queue, controller.load_stream = [], [], object()
    host = scope["MHATokenToKVPoolHost"]()
    host.page_size, host.layout = 1, "layer_first"
    host.k_buffer = [bytearray(range(base, base + 8)) for base in (10, 20)]
    host.v_buffer = [bytearray(range(base, base + 8)) for base in (40, 50)]
    dest = SimpleNamespace(k_buffer=[bytearray(8), bytearray(8)], v_buffer=[bytearray(8), bytearray(8)])
    if defect == "tensor_rows":
        torch = pytest.importorskip("torch")
        for owner in (host, dest):
            for channel in ("k_buffer", "v_buffer"):
                setattr(owner, channel, [torch.tensor(list(buf), dtype=torch.bfloat16) for buf in getattr(owner, channel)])
    if defect == "unchanged":
        for src, dst in zip(host.k_buffer + host.v_buffer, dest.k_buffer + dest.v_buffer, strict=True):
            dst[2], dst[6] = src[4], src[1]
    controller.mem_pool_host, controller.mem_pool_device = host, dest
    controller.mem_pool_device_allocator = SimpleNamespace(alloc=lambda n: Indices([2, 6]) if n == 2 else None)
    status = scope["HiCacheRestoreResult"]
    pm = scope["DecodePrefixMatch"](Indices([7]), 2, 0, object())
    req = SimpleNamespace(req_pool_idx=3, origin_input_ids=[11, 12, 13, 14], rid="r", extra_key=None,
                          _compute_max_prefix_len=lambda n: n - 1)
    dr = SimpleNamespace(prefix_match=pm, req=req, hicache_restored_node=None, hicache_load_consumer_index=-1,
                         hicache_restore_status=status.PENDING, kv_receiver=SimpleNamespace(poll=lambda: "success"))
    restored = SimpleNamespace(evicted=case != "resident_on_rematch", backuped=True, id=29,
                               host_value=Indices([4, 1]), parent=SimpleNamespace(evicted=False),
                               protect_host=lambda: None, release_host=lambda: None)
    def match(*_a, **_kw):
        return SimpleNamespace(device_indices=Indices([7, 2, 6] if case == "resident_on_rematch" else [7]),
                               best_match_node=restored, host_hit_length=2, last_device_node=None, last_host_node=None,
                               swa_host_hit_length=0, mamba_host_hit_length=0, mamba_branching_seqlen=None, cache_protected_len=None)
    tree.swa_reprefill_tail_tokens = lambda: 0
    tree.match_prefix = match
    scope.setdefault("match_prefix_for_req", match)
    tree.load_back_threshold = 3 if case == "insufficient_coverage" else 1
    tree._empty_match_result = SimpleNamespace(device_indices=Indices())
    tree.ongoing_load_back = {}
    tree.evictable_size_ = 0
    tree._get_extra_pools = lambda: {}
    tree._record_store_event = lambda *_args, **_options: None
    tree.loading_check = lambda: None
    tree.inc_lock_ref = tree.dec_lock_ref = lambda _: SimpleNamespace(delta=0)
    class Rows:
        def __init__(self):
            self.rows = [[0, 0, 0] for _ in range(4)]
            self.rows[3][0] = 7

        def __len__(self):
            return len(self.rows)

        def __getitem__(self, target):
            row, selected = target
            return self.rows[row][selected]

        def write(self, target, values):
            row, selected = target
            commits.append((target, list(values)))
            self.rows[0 if defect == "wrong_row" else row][selected] = list(values)

    rows = Rows()
    tree.req_to_token_pool = SimpleNamespace(req_to_token=rows, write=rows.write)
    if case == "empty_consumer":
        tree.ready_to_load_host_cache = lambda: -1
    gated = scope["HiCacheRestoreGatedKVReceiver"](dr)
    batch = [dr]
    if defect == "shared_batch":
        batch.append(SimpleNamespace(req=SimpleNamespace(rid="unrelated"), hicache_restore_status=status.READY))
    scheduler._process_hicache_local_restores(batch)
    if case == "insufficient_coverage":
        assert dr.hicache_restore_status is status.FAILED and not calls and not commits
        return
    if case == "copy":
        assert dr.hicache_restore_status is status.PENDING and gated.poll() == "transferring"
        ack, = controller.ack_load_queue
        assert ack.node_ids == [29] and ack.num_tokens == 2 and not ack.finish_event.query()
        assert calls == [([1, 4], [6, 2])] * 2
        if defect != "unchanged":
            assert all(not any(buf) for buf in dest.k_buffer + dest.v_buffer)
        scheduler._process_hicache_local_restores([dr])
        assert gated.poll() == "transferring" and not commits
        for operation in pending:
            operation()
        assert ack.finish_event.query() and dr.hicache_load_consumer_index == controller.layer_done_counter.producer_index == 0
        if defect == "unfinished_ack":
            ack.finish_event.done = False
        scheduler._process_hicache_local_restores([dr])
        if defect == "slot_reuse":
            controller.layer_done_counter.producer_index = controller.layer_done_counter.num_counters - 1
            controller.load(Indices([1, 4]), node_id=30)
            assert controller.start_loading() == 0
        if defect == "replaced_pool":
            controller.mem_pool_device = SimpleNamespace(k_buffer=dest.k_buffer, v_buffer=dest.v_buffer)
        if defect != "dropped_v":
            for src, dst in zip(host.k_buffer + host.v_buffer, dest.k_buffer + dest.v_buffer, strict=True):
                assert list(dst) == [0, 0, src[4], 0, 0, 0, src[1], 0]
    else:
        assert not calls and not controller.ack_load_queue and dr.hicache_load_consumer_index == -1
    assert dr.hicache_restore_status is status.READY and gated.poll() == "success"
    scheduler._commit_hicache_local_restore_to_req(dr)
    assert commits == [((3, slice(1, 3)), [2, 6])] and req.prefix_indices == [7, 2, 6] and req.last_node is restored
