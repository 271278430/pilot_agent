"""Replay DP2 routing and Mooncake frames from the published SGLang 0.5.17 wheel."""

import ast
import asyncio
import ctypes
import dataclasses
import hashlib
import ipaddress
import json
import logging
import os
import struct
import sys
import threading
import time
import zipfile
from array import array
from collections import defaultdict
from contextlib import nullcontext
from contextvars import ContextVar
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qsl, urlparse

import httpx
import pytest

from pilot_infra.pd_attention_dp import (
    CONNECTOR,
    _pilot_dp_wire_ranges,
    build_attention_dp_candidate,
)
from pilot_infra.pd_attention_dp_sources import (
    ATTENTION_DP_WHEEL,
    attention_dp_candidate_sources,
    attention_dp_sources,
)
from pilot_infra.pd_site_candidates import export_site_candidates

MEMBERS = {
    "utils/network": {"NetworkAddress": None, "_is_ipv6": None, "_wrap": None},
    "disaggregation/base/conn": {"KVPoll": None, "KVTransferMetric": None},
    "disaggregation/common/staging_handler": {"StagingRegisterInfo": None},
    "disaggregation/common/utils": {"pack_int_lists": None, "unpack_int_lists": None, "pack_list_of_buffers": None,
                                    "unpack_list_of_buffers": None, "group_concurrent_contiguous": None, "AuxDataCodec": None},
    "layers/dp_attention": {"compute_dp_attention_world_info": None},
    "managers/data_parallel_controller": {"DataParallelController": {"maybe_external_dp_rank_routing", "follow_bootstrap_room_scheduler"}},
    "disaggregation/prefill": {"PrefillBootstrapQueue": {"_init_kv_manager"}},
    "disaggregation/decode": {"_bootstrap_addr": None, "DecodePreallocQueue": {"_resolve_prefill_dp_rank", "_resolve_pending_reqs", "_init_kv_manager"},
                             "DecodeTransferQueue": {"_commit_transfer_to_req"}},
    "disaggregation/common/conn": {
        "PrefillServerInfo": None, "PrefillRankInfo": None, "CommonKVManager": {"_resolve_rank_mapping", "register_to_bootstrap", "get_mha_kv_ptrs_with_pp"},
        "CommonKVSender": {"__init__", "_register_prefill_dp_rank"},
        "CommonKVBootstrapServer": {"_is_ready", "_handle_route_put", "_handle_route_get", "_handle_register_dp_rank", "_handle_query_dp_ranks"},
        "CommonKVReceiver": {"init", "_setup_bootstrap_infos", "_get_bootstrap_info_from_server", "query_prefill_dp_ranks"}},
    "disaggregation/mooncake/conn": {
        "KVArgsRegisterInfo": None, "TransferInfo": None, "MooncakeKVReceiver": {"_register_kv_args", "send_metadata"},
        "MooncakeKVManager": {"sync_status_to_decode_endpoint", "transfer_worker", "start_decode_thread", "send_kvcache",
                              "_send_kvcache_generic", "_get_dsa_cache_transfer_skip_flags", "send_aux", "send_aux_tcp",
                              "send_aux_data_to_endpoint", "_handle_aux_data", "_transfer_data"}},
}


@pytest.fixture(scope="module")
def release():
    location = os.environ.get("PILOT_TEST_SGLANG_0517_WHEEL")
    if not location:
        pytest.skip("Set PILOT_TEST_SGLANG_0517_WHEEL to the public SGLang 0.5.17 CPython 3.10 x86_64 wheel")
    with Path(location).open("rb") as stream:
        assert hashlib.file_digest(stream, "sha256").hexdigest() == ATTENTION_DP_WHEEL
        with zipfile.ZipFile(stream) as wheel:
            for role in ("prefill", "decode"):
                for path, expected in attention_dp_sources(role).items():
                    assert hashlib.sha256(wheel.read("sglang/" + path)).hexdigest() == expected
            sections = {member: ast.parse(wheel.read("sglang/srt/" + member + ".py")) for member in MEMBERS}
    env = {"__name__": __name__, "logger": logging.getLogger(__name__), "dataclass": dataclasses.dataclass, "dataclasses": dataclasses,
           "sock_send": list.append, "ipaddress": ipaddress, "ctypes": ctypes, "struct": struct, "threading": threading, "time": time}
    for member, names in MEMBERS.items():
        selected = [node for node in sections[member].body if getattr(node, "name", "") in names]
        assert len(selected) == len(names)
        for node in selected:
            if isinstance(node, ast.ClassDef):
                node.bases = []
                methods = names[node.name]
                if methods is not None:
                    node.body = [n for n in node.body if getattr(n, "name", "") in methods]
                    assert len(node.body) == len(methods)
        module = ast.Module(body=[*ast.parse("from __future__ import annotations").body, *selected], type_ignores=[])
        exec(compile(module, member, "exec"), env)
    import numpy

    env["np"] = numpy
    return env


@pytest.fixture
def bootstrap(release, monkeypatch):
    ns = SimpleNamespace(**release)
    state = ns.CommonKVBootstrapServer()
    for key in ("attn_tp_size", "attn_cp_size", "dp_size", "pp_size", "page_size", "kv_cache_dtype",
                "follow_bootstrap_room", "enable_dsa_cache_layer_split", "prefill_http_port"):
        setattr(state, key, None)
    state.lock = asyncio.Lock()
    state.prefill_port_table, state.room_to_dp_rank, state._registered_count = {}, {}, 0
    routes = {("PUT", "/route"): state._handle_route_put, ("GET", "/route"): state._handle_route_get,
              ("POST", "/register_dp_rank"): state._handle_register_dp_rank, ("POST", "/query_dp_ranks"): state._handle_query_dp_ranks}
    monkeypatch.setitem(release, "web", SimpleNamespace(
        Response=lambda text, status: (status, text), json_response=lambda value, status: (status, json.dumps(value))))

    class Server(BaseHTTPRequestHandler):
        def handle_request(self):
            address = urlparse(self.path)
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            async def content():
                return json.loads(body)
            request = SimpleNamespace(json=content, query=dict(parse_qsl(address.query)))
            status, reply = asyncio.run(routes[(self.command, address.path)](request))
            self.send_response(status)
            self.end_headers()
            self.wfile.write(reply.encode())

        do_GET = do_PUT = do_POST = handle_request

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Server) as server, httpx.Client(trust_env=False) as client:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.03})
        thread.start()
        monkeypatch.setitem(release, "requests", client)
        monkeypatch.setitem(release, "_get_bootstrap_session", lambda _: client)
        monkeypatch.setitem(release, "get_parallel", lambda: SimpleNamespace(dp_size=2, attn_tp_size=1, load_balance_method="round_robin", enable_dsa_cache_layer_split=False))
        monkeypatch.setitem(release, "envs", SimpleNamespace(SGLANG_MOONCAKE_SEND_AUX_TCP=SimpleNamespace(get=lambda: True),
                                                           SGLANG_DISAGG_STAGING_BUFFER=SimpleNamespace(get=lambda: False)))
        monkeypatch.setitem(release, "get_serving", lambda: SimpleNamespace(port=9030))
        try:
            yield ns, state, server.server_port
        finally:
            server.shutdown()
            thread.join(timeout=5)


def register(ns, port, group):
    local_rank, local_size, dp_rank, dp_size = ns.compute_dp_attention_world_info(True, group, 2, 2)
    assert (local_rank, local_size, dp_rank, dp_size) == (0, 1, group, 2)
    manager = SimpleNamespace(dist_init_addr=None, bootstrap_host="127.0.0.1", bootstrap_port=port,
                              attn_tp_size=local_size, attn_tp_rank=local_rank, attn_dp_rank=dp_rank, attn_dp_size=dp_size,
                              attn_cp_size=1, attn_cp_rank=0, pp_size=1, pp_rank=0, system_dp_size=1, system_dp_rank=0,
                              local_ip="127.0.0.1", rank_port=40100+group, kv_args=SimpleNamespace(page_size=1), kv_cache_dtype_str="bfloat16")
    ns.CommonKVManager.register_to_bootstrap(manager)


@pytest.fixture(scope="module")
def candidates(release, tmp_path_factory):
    root = tmp_path_factory.mktemp("dp2-originals")
    with zipfile.ZipFile(os.environ["PILOT_TEST_SGLANG_0517_WHEEL"]) as wheel:
        for name in set(attention_dp_sources("prefill")) | set(attention_dp_sources("decode")):
            file = root / name
            file.parent.mkdir(exist_ok=True, parents=True)
            file.write_bytes(wheel.read("sglang/" + name))
    archive = root / "candidates.zip"
    receipt = export_site_candidates(root, archive, dp_protocol="attention_dp2_tcp_v1")
    result = {}
    with zipfile.ZipFile(archive) as bundle:
        manifest = json.loads(bundle.read("manifest.json"))
        assert manifest["pd_dp_protocol"] == "attention_dp2_tcp_v1" and manifest["formal_acceptance"] is False
        assert set(bundle.namelist()) == {"manifest.json", *receipt["files"]} and len(receipt["files"]) == 8
        for name, pin in receipt["files"].items():
            data = bundle.read(name)
            assert hashlib.sha256(data).hexdigest() == pin["candidate_sha256"]
            compile(data, name, "exec")
            result[name] = ast.parse(data)
    file.write_bytes(b"foreign source")
    with pytest.raises(ValueError, match="SHA-256"):
        export_site_candidates(root, root / "stale.zip", dp_protocol="attention_dp2_tcp_v1")
    return result


@pytest.fixture(scope="module")
def gateway_candidates(release):
    result = {}
    with zipfile.ZipFile(os.environ["PILOT_TEST_SGLANG_0517_WHEEL"]) as wheel:
        for role in ("prefill", "decode"):
            originals = {p: wheel.read("sglang/" + p).decode() for p in attention_dp_sources(role)}
            diagnostic = build_attention_dp_candidate(role, originals)
            gateway = build_attention_dp_candidate(role, originals, gateway=True)
            assert {p for p in gateway if gateway[p] != diagnostic[p]} == ({CONNECTOR} if role == "prefill" else set())
            for path, source in gateway.items():
                assert hashlib.sha256(source.encode()).hexdigest() == attention_dp_candidate_sources(role, gateway=True)[path]
                result[role + "/" + path] = ast.parse(source)
    return result


def test_wire_digest_uses_unique_disjoint_uint64_destinations():
    ranges = [[100, 600, 2], [102, 598, 2]]
    hashes = sorted(hashlib.sha256(struct.pack("<QQ", dst, length)).hexdigest() for _, dst, length in ranges)
    expected = hashlib.sha256(json.dumps(hashes, separators=(",", ":")).encode()).hexdigest()
    assert _pilot_dp_wire_ranges(ranges) == _pilot_dp_wire_ranges([[1, 598, 2], [3, 600, 2]]) == expected
    for invalid in ([], ranges * 2, [*ranges, [104, 601, 2]], [[100, 2**64 - 1, 2]], [[100, -2, 2]],
                    [[100, 3, 0]], [[100, 3, True]], [[100, True, 1]]):
        with pytest.raises(ValueError):
            _pilot_dp_wire_ranges(invalid)


def install_candidate(release, candidates, monkeypatch):
    def install(node):
        namespace = {}
        module = ast.Module(body=[*ast.parse("from __future__ import annotations").body, node], type_ignores=[])
        exec(compile(module, "published-DP2-candidate", "exec"), release, namespace)
        return namespace[node.name]
    observed = []
    for role in ("prefill", "decode"):
        connector = candidates[role + "/srt/disaggregation/mooncake/conn.py"]
        for node in connector.body:
            if isinstance(node, ast.FunctionDef) and node.name.startswith("_pilot"):
                monkeypatch.setitem(release, node.name, install(node))
    methods = {"prefill/srt/disaggregation/mooncake/conn.py": {"MooncakeKVManager": {"transfer_worker", "_transfer_data", "send_aux_tcp"}},
               "decode/srt/disaggregation/mooncake/conn.py": {"MooncakeKVManager": {"_handle_aux_data"}, "MooncakeKVReceiver": {"send_metadata"}},
               "decode/srt/disaggregation/decode.py": {"DecodeTransferQueue": {"_commit_transfer_to_req"}}}
    for path, classes in methods.items():
        for node in candidates[path].body:
            if isinstance(node, ast.ClassDef) and node.name in classes:
                for method in node.body:
                    if isinstance(method, ast.FunctionDef) and method.name in classes[node.name]:
                        monkeypatch.setattr(release[node.name], method.name, install(method))
    monkeypatch.setitem(release, "_pilot_dp_writes", ContextVar("writes", default=None))
    monkeypatch.setitem(release, "_pilot_dp_armed", lambda _: True)
    monkeypatch.setitem(release, "_pilot_emit_site_decode", lambda slot, event: observed.append((slot, event)))
    return observed


def test_duplicate_registration_can_count_as_ready_while_group_is_missing(bootstrap):
    ns, server, port = bootstrap
    register(ns, port, 0)
    register(ns, port, 0)
    assert server._is_ready() and set(server.prefill_port_table) == {0}
    addr = f"127.0.0.1:{port}"
    receiver = ns.CommonKVReceiver()
    receiver.bootstrap_addr = addr
    assert receiver._get_bootstrap_info_from_server(1, 0, 0, 0) is None
    assert ns.CommonKVReceiver.query_prefill_dp_ranks(addr, [31]) == {}


def routed(ns, request, active=(0, 1)):
    controller = ns.DataParallelController()
    controller.workers, controller._active_workers = [[], []], active
    controller.follow_bootstrap_room_scheduler(request)
    return [i for i, inbox in enumerate(controller.workers) if inbox == [request]]


def queue_args(release, ns, monkeypatch, role, group, pointers):
    modes = SimpleNamespace(PREFILL="prefill", DECODE="decode")
    classes = SimpleNamespace(KVARGS="args", MANAGER="manager")
    monkeypatch.setitem(release, "DisaggregationMode", modes)
    monkeypatch.setitem(release, "KVClassType", classes)
    monkeypatch.setitem(release, "TransferBackend", SimpleNamespace(NIXL="nixl"))
    monkeypatch.setitem(release, "get_kv_class", lambda _, kind: SimpleNamespace if kind == "args" else lambda args, *_: args)
    monkeypatch.setitem(release, "DeepSeekV4TokenToKVPool", type("V4Pool", (), {}))
    def empty_states(args, *_args, **_kwargs):
        args.state_data_ptrs, args.state_item_lens, args.state_layer_ids, args.state_types = [], [], [], []
    monkeypatch.setitem(release, "setup_state_kv_args", empty_states)
    pool = SimpleNamespace(start_layer=0, head_num=1, page_size=1, get_kv_layer_ids=lambda: [0],
                           get_contiguous_buf_infos=lambda: (pointers[:2], [12, 12], [1, 1]))
    queue = ns.PrefillBootstrapQueue() if role == "prefill" else ns.DecodePreallocQueue()
    queue.__dict__.update(tp_rank=group, pp_rank=0, transfer_backend="mooncake", token_to_kv_pool=pool,
                          draft_token_to_kv_pool=None, is_mla_backend=False, enable_staging=False,
                          metadata_buffers=SimpleNamespace(get_buf_infos=lambda: (pointers[2:], [12, 12], [1, 1])),
                          scheduler=SimpleNamespace(ps=SimpleNamespace(dp_rank=group, gpu_id=group),
                              model_config=SimpleNamespace(num_hidden_layers=1, get_total_num_kv_heads=lambda: 1),
                              enable_hisparse=False, server_args=SimpleNamespace(disaggregation_ib_device=None),
                              tp_worker=SimpleNamespace(model_runner=SimpleNamespace(kv_cache_dtype_str="bfloat16"))))
    return queue._init_kv_manager()


def exercise_transfer(ns, registration, metadata, source_group, release, monkeypatch):
    poll = ns.KVPoll
    room = metadata.room
    status = {room: poll.WaitingForInput}
    source = type("Sender", (ns.MooncakeKVManager, ns.CommonKVManager), {})()
    src = [ctypes.create_string_buffer(12) for _ in range(4)]
    for component, slot in enumerate((2, 2, 3)):
        src[component][slot] = bytes([10*(component+1) + source_group])
    src[3][3] = bytes([room])
    pointers = [ctypes.addressof(item) for item in src]
    writes, frames = [], []
    source.__dict__.update(enable_trace=False, enable_staging=False, is_mla_backend=False, is_hybrid_mla_backend=False,
                           enable_custom_mem_pool=False, attn_tp_size=1, attn_tp_rank=0, attn_dp_rank=source_group, pp_size=1, pp_rank=0, attn_cp_size=1, attn_cp_rank=0,
                           session_lock=nullcontext(), failed_sessions=set(), request_status=status, check_status=status.get,
                           update_status=status.__setitem__, transfer_infos={room: {metadata.mooncake_session_id: metadata}}, req_to_decode_prefix_len={},
                           decode_kv_args_table={metadata.mooncake_session_id: registration}, kv_args=SimpleNamespace(kv_data_ptrs=pointers[:2], kv_item_lens=[1, 1], kv_layer_ids=[0],
                           prefill_start_layer=0, aux_data_ptrs=pointers[2:], aux_item_lens=[1]),
                           attn_dp_size=2, system_dp_size=1, local_ip="127.0.0.1", rank_port=40100+source_group, bootstrap_port=9000)
    source.kv_args = queue_args(release, ns, monkeypatch, "prefill", source_group, pointers)
    assert source.kv_args.engine_rank == source.kv_args.gpu_id == source_group
    source._send_multipart_locked = lambda address, parts, **_: frames.append((address, parts))
    def copy_pages(session, src, dst, sizes):
        blocks = list(zip(src, dst, sizes, strict=True))
        assert session == registration.mooncake_session_id
        assert blocks == [(ptr + 2, dst + 7, 1) for ptr, dst in zip(pointers[:2], registration.dst_kv_ptrs, strict=True)]
        for start, destination, length in blocks:
            ctypes.memmove(destination, start, length)
        writes.extend(blocks)
        return 0
    source.engine = SimpleNamespace(batch_transfer_sync=copy_pages)
    chunk = SimpleNamespace(room=room, prefill_kv_indices=ns.np.array([2], dtype=ns.np.int32), index_slice=slice(0, 1),
                            is_last_chunk=True, state_indices=[], prefill_aux_index=3)
    class Finished(BaseException):
        pass
    events = [chunk]
    def take():
        if events:
            return events.pop()
        raise Finished
    with pytest.raises(Finished):
        source.transfer_worker(SimpleNamespace(get=take), None)
    assert status[room] == poll.Success and len(writes) == 2 and len(frames) == 3
    return frames


@pytest.mark.parametrize(("prefill", "decode", "selection"), [(0, 1, "explicit"), (1, 0, "query")])
@pytest.mark.parametrize("mode", ["upstream", "diagnostic", "gateway"])
def test_distinct_groups_select_one_endpoint_and_local_success_rank_collides(
        bootstrap, release, candidates, gateway_candidates, monkeypatch, prefill, decode, selection, mode):
    ns, server, port = bootstrap
    observed = install_candidate(release, gateway_candidates if mode == "gateway" else candidates, monkeypatch) if mode != "upstream" else []
    for group in (1, 0):
        register(ns, port, group)
    assert server._is_ready() and {g: server.prefill_port_table[g][0][0][0].rank_port for g in (0, 1)} == {0: 40100, 1: 40101}
    room, addr = 51, f"127.0.0.1:{port}"
    prefill_req = SimpleNamespace(routed_dp_rank=prefill, bootstrap_room=room)
    decode_req = SimpleNamespace(routed_dp_rank=decode, disagg_prefill_dp_rank=prefill if selection == "explicit" else None,
                                 bootstrap_room=room, bootstrap_host="127.0.0.1", bootstrap_port=port)
    assert routed(ns, prefill_req) == [prefill] and routed(ns, decode_req) == [decode]
    with pytest.raises(ValueError, match="not active"):
        routed(ns, decode_req, active=(prefill,))
    local = SimpleNamespace(attn_dp_rank=prefill, is_dummy_cp_rank=False, update_status=lambda *_: None)
    ns.CommonKVSender(local, addr, room, [prefill], 0, req_has_disagg_prefill_dp_rank=selection == "explicit")
    assert ns.CommonKVReceiver.query_prefill_dp_ranks(addr, [room, room+1]) == ({} if selection == "explicit" else {str(room): prefill})
    topology = release["requests"].get(f"http://{addr}/route", params=dict(prefill_dp_rank=-1, prefill_cp_rank=-1, target_tp_rank=-1, target_pp_rank=-1)).json()
    info = ns.PrefillServerInfo(**topology)
    dst = [ctypes.create_string_buffer(12) for _ in range(4)]
    ptrs = [ctypes.addressof(item) for item in dst]
    kv_args = queue_args(release, ns, monkeypatch, "decode", decode, ptrs)
    assert kv_args.gpu_id == decode and kv_args.engine_rank == 0
    manager = SimpleNamespace(kv_args=kv_args, attn_tp_size=1, attn_cp_size=1, attn_cp_rank=0, pp_size=1, pp_rank=0,
                              is_mla_backend=False, enable_staging=False, dcp_size=1, dcp_rank=0, connection_pool={},
                              prefill_info_table={addr: info}, required_prefill_response_num_table={},
                              attn_dp_rank=decode, attn_dp_size=2, attn_tp_rank=0, system_dp_size=1,
                              local_ip="127.0.0.1", rank_port=40200+decode, update_status=lambda *_: None)
    ns.CommonKVManager._resolve_rank_mapping(manager, info)
    assert (info.target_tp_ranks, info.required_dst_info_num, info.required_prefill_response_num) == ([0], 1, 1)
    receiver_type = type("Receiver", (ns.MooncakeKVReceiver, ns.CommonKVReceiver), {})
    receiver = receiver_type()
    receiver.kv_mgr, receiver.session_id = manager, f"decode-{decode}"
    receiver.bootstrap_room, receiver.bootstrap_addr, receiver.conclude_state = room, addr, None
    messages = {40100: [], 40101: []}
    receiver._connect_to_bootstrap_server = lambda endpoint: (
        SimpleNamespace(send_multipart=messages[endpoint["rank_port"]].append), nullcontext())
    queue = ns.DecodePreallocQueue()
    queue.kv_manager = manager
    queue._ensure_prefill_info = lambda ready: (ready, [])
    pending = SimpleNamespace(req=decode_req, kv_receiver=receiver)
    queue.pending_reqs = [pending]
    queue._resolve_pending_reqs()
    assert not queue.pending_reqs and receiver.prefill_dp_rank == prefill
    unresolved = SimpleNamespace(req=SimpleNamespace(**{**vars(decode_req), "bootstrap_room": room+1, "disagg_prefill_dp_rank": None}))
    queue.pending_reqs = [unresolved]
    queue._resolve_pending_reqs()
    assert queue.pending_reqs == [unresolved]
    receiver.send_metadata(ns.np.array([7], dtype=ns.np.int32), aux_index=9)
    assert not messages[40100+1-prefill]
    reg, meta = messages[40100+prefill]
    registration = ns.KVArgsRegisterInfo.from_zmq(reg)
    metadata = ns.TransferInfo.from_zmq(meta)
    assert (registration.dst_tp_rank, registration.dst_attn_tp_size, metadata.room) == (0, 1, room)
    assert metadata.mooncake_session_id == registration.mooncake_session_id == receiver.session_id
    for other_group in (1-prefill, prefill):
        followup = receiver_type()
        followup.bootstrap_room, followup.bootstrap_addr, followup.conclude_state = room+2, addr, None
        followup.kv_mgr, followup.session_id = manager, receiver.session_id
        followup._connect_to_bootstrap_server = receiver._connect_to_bootstrap_server
        followup.init(other_group)
        assert [endpoint["rank_port"] for endpoint in followup.bootstrap_infos] == [40100+other_group]
    assert len(manager.connection_pool) == 2
    assert len(messages[40100+prefill]) == 2 and len(messages[40100+1-prefill]) == 1
    monkeypatch.setattr(ns.MooncakeKVManager, "AUX_DATA_HEADER", b"AUX_DATA", raising=False)
    correct = exercise_transfer(ns, registration, metadata, prefill, release, monkeypatch)
    assert [buf.raw for buf in dst[:2]] == [bytes(7) + bytes([tag + prefill]) + bytes(4) for tag in (10, 20)]
    wrong = exercise_transfer(ns, registration, metadata, 1-prefill, release, monkeypatch)
    assert [buf.raw for buf in dst[:2]] == [bytes(7) + bytes([tag + 1-prefill]) + bytes(4) for tag in (10, 20)]
    assert correct[-1] == wrong[-1] == (f"tcp://127.0.0.1:{40200+decode}", [str(room).encode(), b"4", b"0"])
    def drive(target):
        with pytest.raises(StopIteration):
            target()
    monkeypatch.setitem(release, "threading", SimpleNamespace(Thread=lambda target: SimpleNamespace(start=lambda: drive(target))))
    for frames, source_group in ((correct, prefill), (wrong, 1-prefill)):
        finished = {room: ns.KVPoll.WaitingForInput}
        observer = ns.MooncakeKVManager()
        observer.__dict__.update(vars(manager))
        observer.request_status, observer.prefill_response_tracker = finished, defaultdict(set)
        observer.required_prefill_response_num_table = manager.required_prefill_response_num_table
        observer.enable_staging, observer.update_status = False, finished.__setitem__
        observer._start_heartbeat_checker_thread = lambda: None
        observer.server_socket = SimpleNamespace(recv_multipart=iter([parts for _, parts in frames]).__next__)
        observer.start_decode_thread()
        assert dst[2].raw == bytes(9) + bytes([30+source_group]) + bytes(2)
        assert finished[room] == ns.KVPoll.Success and observer.prefill_response_tracker[room] == {0}
        assert decode_commit(ns, release, monkeypatch, receiver, dst, room, decode) == [30+source_group]
        assert decode_commit(ns, release, monkeypatch, receiver, dst, room+1, decode) == []
    if mode != "upstream":
        events = [e for _, e in observed if e]
        sends = [e for e in events if e["kind"] == "kv_written"]
        metadata, = [e for e in events if e["kind"] == "metadata_sent"]
        commits = [e for e in events if e["kind"] == "decode_committed"]
        assert [e["group"] for e in sends] == [prefill, 1-prefill] and len(commits) == 2
        assert all(e["group"] == decode and e["tp_rank"] == decode and e["engine_rank"] == e["attention_tp_rank"] == 0
                   and e["prefill_group"] == prefill and e["room"] == room for e in commits)
        assert metadata["peer"] == sends[0]["endpoint"] and metadata["peer"] != sends[1]["endpoint"]
        assert all(e["bytes"] == 2 and e["session"] == metadata["session"] and e["target_sha256"] == metadata["target_sha256"]
                   and e["peer"] == metadata["endpoint"] and e["group"] == e["engine_rank"] for e in sends)
        if mode == "gateway":
            hashes = sorted(hashlib.sha256(struct.pack("<QQ", ptr + 7, 1)).hexdigest() for ptr in ptrs[:2])
            expected = hashlib.sha256(json.dumps(hashes, separators=(",", ":")).encode()).hexdigest()
            assert all(e["wire_ranges_sha256"] == expected for e in sends)
        else:
            assert all("wire_ranges_sha256" not in e for e in sends)
        for i in (0, 1):
            sent = [e["sha256"] for e in events if e["kind"] == "aux_sent" and e["index"] == i]
            received = [e["sha256"] for e in events if e["kind"] == "aux_received" and e["index"] == i]
            assert len(sent) == 2 and sent == received
        assert all(slot == "rank-" + str(e["logical_gpu"]) for slot, e in observed if e)


def decode_commit(ns, release, monkeypatch, receiver, buffers, room, rank, *, before=None):
    queue = ns.DecodeTransferQueue()
    def get_buf(index):
        output, origin = (ns.np.frombuffer(buf.raw, dtype=ns.np.uint8)[index:index+1] for buf in buffers[2:])
        return (output, ns.np.zeros(7, dtype=int), *([None] * 11), origin)
    queue.metadata_buffers = SimpleNamespace(get_buf=get_buf)
    queue.tp_rank = rank
    queue.spec_algorithm = SimpleNamespace(is_none=lambda: True)
    queue.scheduler = SimpleNamespace(server_args=SimpleNamespace(), ps=SimpleNamespace(tp_rank=rank))
    queue._commit_hicache_local_restore_to_req = lambda _: None
    req = SimpleNamespace(rid="decode-request", bootstrap_room=room, output_ids=array("q"), finished_reason=None,
                          return_logprob=False, return_sampling_mask=False, time_stats=SimpleNamespace(set_wait_queue_entry_time=lambda: None))
    receiver.clear = lambda: None
    dr = SimpleNamespace(metadata_buffer_index=9, req=req, kv_receiver=receiver, is_rebootstrap=False)
    monkeypatch.setitem(release, "HTTPStatus", HTTPStatus)
    monkeypatch.setitem(release, "FINISH_ABORT", RuntimeError)
    monkeypatch.setitem(release, "prepare_abort", lambda req, *_args, **_kwargs: setattr(req, "finished_reason", RuntimeError()))
    monkeypatch.setitem(release, "_is_fake_transfer", lambda *_: False)
    if before:
        before(queue, dr)
    queue._commit_transfer_to_req(dr)
    assert dr.kv_receiver is None
    return list(req.output_ids)


@pytest.mark.parametrize("change", ["copied", "stale_page", "unchanged_k", "changed_req"])
def test_published_commit_measures_the_original_bf16_request_destination(release, candidates, monkeypatch, change):
    from tests.test_pd_site_content import Buffer

    observed = install_candidate(release, candidates, monkeypatch)
    ns = SimpleNamespace(**release)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(is_tensor=lambda v: isinstance(v, Buffer),
                                                              uint8=Buffer.dtype, strided=Buffer.layout))
    group, room = 1, 39
    buffers = [ctypes.create_string_buffer(12) for _ in range(4)]
    buffers[2][9], buffers[3][9] = bytes([61]), bytes([room])
    def pool(role, rank, pages, addr):
        k, v = (Buffer((12, 1), addr+i*100, rank, dtype="torch.bfloat16", element_bytes=2) for i in (0, 1))
        args = SimpleNamespace(gpu_id=rank, engine_rank=rank if role == "prefill" else 0, page_size=1, pp_rank=0,
                               state_types=[], state_data_ptrs=[], state_data_lens=[], state_item_lens=[], state_layer_ids=[],
                               kv_data_ptrs=[k.data_ptr(), v.data_ptr()], kv_item_lens=[2, 2], kv_data_lens=[24, 24], kv_layer_ids=[],
                               aux_data_ptrs=[ctypes.addressof(b) for b in buffers[2:]])
        manager = SimpleNamespace(kv_args=args, attn_dp_rank=rank, attn_dp_size=2, attn_tp_size=1, attn_tp_rank=0,
                                  attn_cp_size=1, attn_cp_rank=0, pp_size=1, pp_rank=0, system_dp_size=1, local_ip="127.0.0.1", rank_port=45000+rank)
        return SimpleNamespace(tp_rank=rank, kv_manager=manager, is_mla_backend=False, draft_token_to_kv_pool=None,
                               token_to_kv_pool=SimpleNamespace(k_buffer=[k], v_buffer=[v], page_size=1),
                               scheduler=SimpleNamespace(model_config=SimpleNamespace(num_hidden_layers=1), enable_hisparse=False, enable_decode_hicache=False,
                                   ps=SimpleNamespace(gpu_id=rank, tp_rank=rank, attn_dp_rank=rank),
                                   req_to_token_pool=SimpleNamespace(req_to_token=ns.np.array([pages], dtype=ns.np.int32))))
    src_pages, dst_pages = (ns.np.array(p, dtype=ns.np.int32) for p in ([2, 7], [6, 4]))
    src, dst = pool("prefill", 0, src_pages, 10000), pool("decode", group, dst_pages, 20000)
    receiver = SimpleNamespace(bootstrap_room=room, session_id="native-session", prefill_dp_rank=0, kv_mgr=dst.kv_manager)
    source_req = SimpleNamespace(rid="prefill-id", bootstrap_room=room, origin_input_ids=[23, 18], req_pool_idx=0)
    for i, tensor in enumerate([*src.token_to_kv_pool.k_buffer, *src.token_to_kv_pool.v_buffer]):
        for j, page in enumerate(src_pages):
            tensor[int(page)].numpy()[:] = bytes([10+i, 20+j])
    content, _ = release["_pilot_dp_content"](src, source_req, src_pages)
    def handoff(queue, dr):
        dr.req.origin_input_ids, dr.req.req_pool_idx = [23, 18], 0
        dst.transfer_queue = queue
        queue.scheduler = dst.scheduler
        queue.scheduler.server_args = SimpleNamespace()
        release["_pilot_dp_before"](dst, dr, dst_pages, [], 0)
        for source, target in zip([*src.token_to_kv_pool.k_buffer, *src.token_to_kv_pool.v_buffer],
                                  [*dst.token_to_kv_pool.k_buffer, *dst.token_to_kv_pool.v_buffer], strict=True):
            if change == "unchanged_k" and source is src.token_to_kv_pool.k_buffer[0]:
                continue
            for a, b in zip(src_pages, dst_pages, strict=True):
                target[int(b)].numpy()[:] = source[int(a)].numpy()
        if change == "stale_page":
            dst.scheduler.req_to_token_pool.req_to_token[0, 0] += 1
        elif change == "changed_req":
            dr.req.req_pool_idx = 1
    assert decode_commit(ns, release, monkeypatch, receiver, buffers, room, group, before=handoff) == [61]
    events = [e for _, e in observed if e]
    assert len([e for e in events if e["kind"] == "decode_committed"]) == 1
    received = [e for e in events if e["kind"] == "received_content"]
    if change == "copied":
        assert len(received) == 1 and received[0]["content"] == content["content"] and content["content"]["kv_bytes"] == 8
        assert received[0]["pages_sha256"] != content["pages_sha256"]
    else:
        assert received == [] and ("rank-1", None) in observed
