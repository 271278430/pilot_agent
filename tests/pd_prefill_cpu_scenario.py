"""Reproducible Linux CPU exercise for the packaged Prefill observer and the pinned engine hooks."""

import __future__

import ast
import hashlib
import json
import os
import select
import struct
import subprocess
import sys
import time
from pathlib import Path
from types import MethodType, SimpleNamespace

from pilot_infra import pd_site_capture, pd_site_prefill
from pilot_infra.pd_site_docker import _channel
from pilot_infra.pd_site_prefill_capture import SitePrefillCapture, diagnostic_digest


class Slots(list):
    def reshape(self, *shape):
        assert shape in ((-1, 1), (1, -1), (-1,))
        return Column(self) if shape == (-1, 1) else Slots(self)
    def astype(self, dtype):
        return self
    def tolist(self):
        return list(self)
    def tobytes(self):
        return struct.pack(f"{len(self)}i", *self)
    def __add__(self, other):
        if isinstance(other, Slots):
            assert isinstance(self, Column)
            return Slots(value + offset for value in self for offset in other)
        return type(self)(value + other for value in self)
    __radd__ = __add__
    def __mul__(self, other):
        return type(self)(value * other for value in self)
    __rmul__ = __mul__

class Column(Slots):
    pass


def prefill_content_packets(frozen, room, rid, summaries, destination_locations, *, aux_sends=None):
    uid = frozen["engine_uid"]
    ranks = frozen["rank_pids"]
    packets = [{"pid": frozen["route_pid"], "uid": uid, "sequence": 1,
                "event": {"kind": "route", "room": room, "path": "/v1/chat/completions", "marker": frozen["acceptance_probe_id"]}}]
    for rank, (pid, summary, destination) in enumerate(zip(ranks, summaries, destination_locations, strict=True)):
        source = hashlib.sha256(f"cpu-source-{rank}".encode()).hexdigest()
        topology = {"room": room, "rank": rank, "logical_gpu": rank, "tp": len(ranks), "dp_rank": 0, "cp": 1, "pp": 1}
        start = {"start": None, "stop": None, "step": None, "final": False}
        final = {"start": 0, "stop": summary["pages"], "step": None, "final": True}
        state = bool(summary["state_buffers"])
        slots = ({"source_state_sha256": hashlib.sha256(f"cpu-source-state-{rank}".encode()).hexdigest(),
                  "destination_state_sha256": hashlib.sha256(f"cpu-target-state-{rank}".encode()).hexdigest()} if state else {})
        events = [{"kind": "request_binding", **start, "rid": rid, "fake": False},
                  {"kind": "expected_content", **start, "rid": rid, "location_sha256": source, "summary": dict(summary)},
                  {"kind": "schedule", **final, "should_skip": False}, {"kind": "peer", **final, "dummy": False},
                  {"kind": "batch_return", **final, "block_count": summary["kv_buffers"], "submitted_bytes": summary["kv_bytes"],
                   "return_code": 0, "registered_kv_mapping": True, "source_location_sha256": source,
                   "destination_location_sha256": destination, **slots},
                  {"kind": "direct_return", **final, "return_code": 0}, {"kind": "state_layout", **final, "types": ["mamba"] if state else []}]
        if state:
            slot = {"state_index": 0, "state_type": "mamba"}
            events.extend([{"kind": "state_begin", **final}, {"kind": "state_slot", **final, **slot, "has_indices": True},
                           {"kind": "state_mapping", **final, **slot, **slots, "source_count": summary["state_buffers"],
                            "destination_count": summary["state_buffers"], "complete": True, "expected_bytes": summary["state_bytes"]},
                           {"kind": "state_batch", **final, **slot, "return_code": 0, "block_count": summary["state_buffers"],
                            "submitted_bytes": summary["state_bytes"]}, {"kind": "state_return", **final, "return_code": 0}])
        else:
            events.append({"kind": "state_skipped", **final, "skip_state": False})
        if aux_sends is not None:
            events.extend([{"kind": "aux_begin", **final}, {"kind": "aux_tcp", **final},
                           *({"kind": "aux_tcp_send", **final, **send} for send in aux_sends[rank]),
                           {"kind": "aux_return", **final, "return_code": 0}])
        packets.extend({"pid": pid, "uid": uid, "sequence": seq, "event": {**topology, **event}} for seq, event in enumerate(events, 1))
    return packets


def _function(source, name):
    tree = ast.parse(source)
    node, = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == name]
    return ast.unparse(node)


def _producer(sources):
    pieces = [_function(sources[pd_site_prefill.CHAT], "_pilot_prefill_route"),
              _function(sources[pd_site_prefill.SCHEDULER], "_pilot_prefill_binding"),
              _function(sources[pd_site_prefill.CONNECTOR], "_pilot_chunk_event"),
              _function(sources[pd_site_prefill.CONNECTOR], "_pilot_emit_rank"),
              _function(sources[pd_site_prefill.CONNECTOR], "_pilot_emit_site_decode")]
    header = ("import sys,json,socket,os,threading\nfrom types import SimpleNamespace as NS\n"
              "_pilot_site_pages={}\n_pilot_site_loss=set()\n")
    source = "\n".join(pieces).replace("'/run/pilot-pd-evidence/events.sock'", "target").replace("'/run/pilot-pd-evidence/'", "channel + '/'")
    return header + source + """
target, action, rank = sys.argv[1], sys.argv[2], int(sys.argv[3])
channel = os.path.dirname(target)
class Manager:
    pass
manager = Manager()
manager.attn_tp_rank, manager.attn_tp_size, manager.attn_dp_rank = rank, 2, 0
manager.kv_args = NS(gpu_id=rank)
manager.attn_cp_size = manager.pp_size = 1
sys.modules["sglang.srt.disaggregation.mooncake.conn"] = NS(MooncakeKVManager=Manager, _pilot_chunk_event=_pilot_chunk_event, _pilot_emit_rank=_pilot_emit_rank)
for line in sys.stdin:
    marker, room, rid, lose = json.loads(line)
    live = target
    sink = None
    if lose == 'silent':
        sink = socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM)
        sink.bind('')
        target = sink.getsockname()
    elif lose is True:
        target = live + '-missing'
    if action == 'route':
        _pilot_prefill_route(NS(user=marker, bootstrap_room=room), NS(url=NS(path='/v1/chat/completions')))
    elif lose == 'race':
        entered,release = threading.Event(),threading.Event()
        ordinary = socket.socket
        class Held(ordinary):
            def sendto(self,*args):
                entered.set()
                if not release.wait(2): raise TimeoutError
                return super().sendto(*args)
        socket.socket = Held
        try:
            t = threading.Thread(target=_pilot_prefill_binding,args=(manager,NS(rid=rid,bootstrap_room=room),False))
            t.start()
            assert entered.wait(2)
            _pilot_prefill_binding(manager,NS(rid=rid,bootstrap_room=room+1),False)
        finally:
            release.set()
            t.join(2)
            socket.socket = ordinary
    else:
        _pilot_prefill_binding(manager, NS(rid=rid, bootstrap_room=room), False)
    target = live
    if sink is not None: sink.close()
    print('ok', flush=True)
"""


def _mamba_subset(source):
    events, batches = [], []
    def record(manager, chunk, kind, **facts):
        events.append((kind, facts))
    def transfer(session, blocks):
        batches.append([length for _, _, length in blocks])
        return 0
    context = {"_pilot_mamba_mapping": pd_site_prefill._pilot_mamba_mapping,
               "build_transfer_entry_pairs": lambda *_args, **_kwargs: [(0, 0)]}
    exec(compile(_function(source, "_send_mamba_state"), "<pinned-mamba>", "exec",
                 flags=__future__.annotations.compiler_flag), context)
    original = pd_site_prefill._pilot_worker_event
    manager = SimpleNamespace(pp_size=1, _transfer_data=transfer)
    token = pd_site_prefill._pilot_component_scope.set((manager, object(), "state", {"state_index": 0, "state_type": "mamba"}))
    try:
        pd_site_prefill._pilot_worker_event = record
        rc = context["_send_mamba_state"](manager, SimpleNamespace(mooncake_session_id="cpu"), [2], [100, 200], [8, 16],
                                          [300, 400], [5], [], [], [8, 16])
    finally:
        pd_site_prefill._pilot_worker_event = original
        pd_site_prefill._pilot_component_scope.reset(token)
    assert rc == 0 and batches == [[8]] and len(events) == 1
    kind, facts = events[0]
    assert kind == "state_mapping" and facts["complete"] is False and facts["source_count"] == facts["destination_count"] == 2
    return True


def direct_layout_cases(source):
    """Replay the pinned direct worker with an incomplete pairing or grouping that still returns success."""
    cases = ("complete", "missing_layer", "wrong_layer", "missing_page_group", "unequal_group", "wrong_group_page")
    for case in cases:
        groups = ([[2, 3], [7]], [[19, 20], [30]])
        if case == "missing_page_group":
            groups[1].pop()
        elif case == "unequal_group":
            groups[1][0].pop()
        elif case == "wrong_group_page":
            groups[0][0][1] = 9
        pairs = [(0, 1), (1, 0)]
        if case == "missing_layer":
            pairs.pop()
        elif case == "wrong_layer":
            pairs = [(0, 0), (1, 1)]
        ctx = {"time": time, "logger": SimpleNamespace(info=lambda *_: None),
               "group_concurrent_contiguous": lambda *_, groups=groups: groups,
               "build_transfer_entry_pairs": lambda *_, pairs=pairs, **_kw: pairs,
               "_pilot_kv_mapping": pd_site_prefill._pilot_kv_mapping, "_pilot_batch_return": pd_site_prefill._pilot_batch_return}
        names = ("_transfer_data", "_send_kvcache_generic", "send_kvcache")
        exec(compile("\n".join(_function(source, name) for name in names), "<pinned-kv-mapping>", "exec",
                     flags=__future__.annotations.compiler_flag), ctx)
        submitted, events = [], []
        def transfer(session, src, dst, sizes, submitted=submitted):
            submitted.append((src, dst, sizes))
            return 0
        manager = SimpleNamespace(attn_tp_rank=0, pp_size=1, is_mla_backend=True, is_hybrid_mla_backend=False,
                                  enable_custom_mem_pool=False, engine=SimpleNamespace(batch_transfer_sync=transfer),
                                  kv_args=SimpleNamespace(kv_data_ptrs=[1000, 2000], kv_item_lens=[4, 8], kv_layer_ids=[13, 27]))
        for name in names:
            setattr(manager, name, MethodType(ctx[name], manager))
        observer = pd_site_prefill._pilot_worker_event
        pages = pd_site_prefill._pilot_site_pages
        try:
            pd_site_prefill._pilot_site_pages = {(os.getpid(), "rank-0"): (bytes([1]) + bytes(15), None)}
            pd_site_prefill._pilot_worker_event = lambda _manager, _chunk, kind, *, events=events, **fields: events.append((kind, fields))
            rc = pd_site_prefill._pilot_direct(manager, SimpleNamespace(index_slice=slice(0, 3)),
                                               "cpu", [2, 3, 7], [9000, 8000], [19, 20, 30], None, [27, 13])
        finally:
            pd_site_prefill._pilot_site_pages = pages
            pd_site_prefill._pilot_worker_event = observer
        assert rc == 0 and len(submitted) == 1 and len(events) == 2
        kind, batch = events[0]
        assert kind == "batch_return" and batch["registered_kv_mapping"] is (case == "complete")
        assert batch["return_code"] == 0 and batch["submitted_bytes"] == sum(submitted[0][-1])
        if case == "complete":
            assert submitted[0] == ([1008, 1028, 2016, 2056], [8076, 8120, 9152, 9240], [8, 4, 16, 8])
    return len(cases)


def run_cpu_scenario(base, sources):
    if os.geteuid() == 0:
        raise ValueError("Use an ordinary CPU observation account for this exercise")
    assert {k: hashlib.sha256(v.encode()).hexdigest() for k, v in sources.items()} == pd_site_prefill.PREFILL_CANDIDATE
    state, public = Path(base) / "state", Path(base) / "channels"
    state.mkdir(mode=0o700)
    public.mkdir(mode=0o711)
    program, marker = _producer(sources), "c" * 32
    original_capture, original_prefill = pd_site_capture.observe_runtime, pd_site_prefill.observe_runtime
    counts = {"marker_room_and_two_rids": 0, "conflicting_rid_rejected": 0, "missing_datagram_rejected": 0,
              "final_route_send_rejected": 0, "silent_final_rank_loss_rejected": 0, "thread_contention_rejected": 0,
              "verified_mount_sources": 0, "verified_diagnostic_seals": 0, "channels_reclaimed": 0,
              "child_processes_reaped": 0, "false_formal_acceptance": 0}
    try:
        for index, case in enumerate(("observed", "conflict", "dropped", "tail_route", "tail_rank", "race"), 1):
            scope = {"role": "prefill", "task_id": "a" * 32, "run_id": f"{index:032x}"}
            lease = time.time() + 40
            with SitePrefillCapture(state, scope, marker, lease, writer_gid=os.getegid(), channel_root=public) as recording:
                registered = {"root": str(public), "observer_uid": os.geteuid(), "writer_gid": os.getegid()}
                assert _channel(registered, scope) == recording.channel_dir
                counts["verified_mount_sources"] += 1
                workers = []
                try:
                    for name, rank in [("route", 0), ("rank", 0), ("rank", 1)]:
                        workers.append(subprocess.Popen([sys.executable, "-I", "-B", "-c", program, str(recording.socket_path), name, str(rank)],
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True))
                    pids = [w.pid for w in workers]
                    def observed(watch, _netns, *, workers=tuple(workers)):
                        pids = [w.pid for w in workers]
                        assert watch["role_pids"] == pids and all(w.poll() is None for w in workers)
                        starts = [Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19] for pid in pids]
                        return {"kind": "plain-cpu-fixture", "generation": hashlib.sha256(json.dumps([pids, starts]).encode()).hexdigest()}
                    watch = {"init_pid": pids[0], "role_pids": pids}
                    identity = observed(watch, None)
                    pd_site_capture.observe_runtime = pd_site_prefill.observe_runtime = observed
                    binding = {"scope": scope, "acceptance_probe_id": marker, "engine_identity": identity,
                               "engine_uid": os.geteuid(), "engine_watch": watch, "engine_netns": [], "route_pid": pids[0],
                               "rank_pids": pids[1:], "gpu_ids": [3, 1], "parallel": {"tp": 2, "dp": 1, "pp": 1},
                               "loaded_sources": pd_site_prefill.PREFILL_CANDIDATE, "loaded_connector_sha256": pd_site_prefill.CANDIDATE_SHA256,
                               "lease_deadline": lease}
                    recording.arm(binding)
                    def emit(worker, values):
                        worker.stdin.write(json.dumps(values) + "\n")
                        worker.stdin.flush()
                        assert select.select([worker.stdout], [], [], 3)[0] and worker.stdout.readline().strip() == "ok"
                    emit(workers[0], [marker, 71, None, False])
                    if case == "dropped":
                        emit(workers[0], [None, 75, None, True])
                        emit(workers[0], [None, 76, None, False])
                    for rank, worker in enumerate(workers[1:]):
                        emit(worker, [None, 71, "different" if case == "conflict" and rank else "pinned-cpu-rid", False])
                    if case == "tail_route":
                        emit(workers[0], [None, 77, None, True])
                    if case in ("tail_rank", "race"):
                        emit(workers[-1], [None, 78, "unrelated-rid", "silent" if case == "tail_rank" else "race"])
                    envelope = {"protocol": "pilot-pd-site-v1", "action": "collect", "scope": scope, "nonce": "d" * 32,
                                "body": {"request_id": marker, "engine_identity": identity}, "expires_at": lease}
                    result = recording.collect_diagnostic(envelope)
                    evidence = json.loads((recording.folder / "diagnostic.json").read_bytes())
                    seal = json.loads((recording.folder / "diagnostic-seal.json").read_bytes())
                    assert evidence == result and seal == {
                        "diagnostic_sha256": diagnostic_digest(evidence), "gpu_ids": binding["gpu_ids"]}
                    counts["verified_diagnostic_seals"] += 1
                    assert evidence["formal_acceptance"] is False and evidence["producer_tail_verified"] is (case in ("observed", "conflict"))
                    if case == "observed":
                        assert evidence["status"] == "observed" and evidence["engine_request_id"] == "pinned-cpu-rid"
                        assert evidence["request_id"] == marker and evidence["diagnostic"]["bootstrap_room"] == 71
                        assert evidence["packet_count"] == 3 and len(evidence["diagnostic"]["rank_diagnostics"]) == 2
                        assert all(mark == {"attempts": 1, "lost": False, "busy": False} for mark in evidence["watermarks"].values())
                        counts["marker_room_and_two_rids"] += 1
                    else:
                        assert evidence["status"] == "unconfirmed"
                        if case == "tail_rank":
                            assert evidence["watermarks"]["rank-1"] == {"attempts": 2, "lost": False, "busy": False}
                        if case in ("tail_route", "race"):
                            assert evidence["watermarks"]["route" if case == "tail_route" else "rank-1"]["lost"]
                        keys = {"conflict": "conflicting_rid_rejected", "dropped": "missing_datagram_rejected",
                                "tail_route": "final_route_send_rejected", "tail_rank": "silent_final_rank_loss_rejected",
                                "race": "thread_contention_rejected"}
                        counts[keys[case]] += 1
                finally:
                    for worker in workers:
                        worker.stdin.close()
                        try:
                            worker.wait(timeout=2)
                        except subprocess.TimeoutExpired:
                            worker.kill()
                            worker.wait(timeout=2)
                        worker.stdout.close()
                        counts["child_processes_reaped"] += 1
            assert not (public / scope["run_id"]).exists()
            counts["channels_reclaimed"] += 1
    finally:
        pd_site_capture.observe_runtime, pd_site_prefill.observe_runtime = original_capture, original_prefill
    counts["successful_partial_mamba_rejected"] = int(_mamba_subset(sources[pd_site_prefill.CONNECTOR]))
    counts["direct_kv_mapping_cases"] = direct_layout_cases(sources[pd_site_prefill.CONNECTOR])
    return counts
