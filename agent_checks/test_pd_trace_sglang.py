"""Experimental instrumentation rejects unfamiliar source layouts."""

import hashlib
import json
from types import SimpleNamespace

import pytest

from pilot_infra.pd_sglang_guard import guard_extra_state
from pilot_infra.pd_trace_sglang import (
    FILES,
    correlate_observation,
    instrument_sources,
    parse_events,
    source_hashes,
)


def source_fixture():
    chat = '''def chat(request):
        adapted_request = GenerateReqInput(
            rid=request.rid,
        )
        return adapted_request
'''
    prefill = '''def sender(req):
        req.disagg_kv_sender = kv_sender_class(
            room=req.bootstrap_room,
        )
'''
    conn = '''import threading
class Connection:
    def transfer(self, lengths):
        total_length = sum(lengths)
        logger.info(
            "transfer"
        )
        return total_length
    def worker(self, kv_chunk, skip_kv):
        if True:
            if True:
                if True:
                    if True:
                        if len(kv_chunk.prefill_kv_indices) == 0 or skip_kv:
                            ret = 0
                        else:
                            ret = self.transfer([1])
                        if ret != 0:
                            with self.session_lock:
                                pass
                        if True:
                            if kv_chunk.state_indices and not skip_state:
                                self.maybe_send_extra(
                                    req,
                                    kv_chunk.state_indices,
                                    executor,
                                    target_rank_registration_info,
                                )
                            ret = self.send_aux(
                                req,
                            )
                            polls.append(True if ret == 0 else False)
                            # Only sync status when all the dst ranks have received the kvcache
                            if len(polls) == req.required_dst_info_num:
                                pass
    def notify(self, na, room, status, prefill_rank):
        self._connect(na.to_tcp(), is_ipv6=na.is_ipv6).send_multipart(
            [
                str(room).encode("ascii"),
                str(status).encode("ascii"),
                str(prefill_rank).encode("ascii"),
            ]
        )
    def receive(self, prefill_rank):
        if True:
            if True:
                prefill_rank = int(prefill_rank.decode("ascii"))
'''
    decode = '''def commit(decode_req):
        decode_req.kv_receiver.clear()
        decode_req.kv_receiver = None
        decode_req.req.time_stats.set_wait_queue_entry_time()
'''
    return dict(zip(FILES, (chat, prefill, conn, decode), strict=True))


def test_instrumentation_requires_all_anchors_and_keeps_original_immutable():
    sources = source_fixture()
    before = source_hashes(sources)
    result = instrument_sources(sources)
    assert source_hashes(sources) == before
    assert all("PILOT_PD_EVENT=" in value for value in result.values())
    assert source_hashes(result) != before
    for name, text in result.items():
        compile(text, name, "exec")
    with pytest.raises(ValueError, match="layout"):
        instrument_sources(result)


def test_guarded_candidate_can_be_instrumented_without_losing_its_vote():
    sources = source_fixture()
    conn = FILES[2]
    original = sources[conn].replace("    def worker(", "    def transfer_worker(")
    original = original.replace("                        if True:\n                            if kv_chunk.state_indices",
                                "                        if kv_chunk.is_last_chunk:\n                            if kv_chunk.state_indices")
    guarded = guard_extra_state(original, hashlib.sha256(original.encode()).hexdigest())["source"]
    sources[conn] = guarded
    instrumented = instrument_sources(sources)[conn]
    assert "polls.append(ret == 0 and type(_pilot_extra_state_result) is int" in instrumented
    assert '"return_code": _pilot_extra_state_result' in instrumented
    assert '"event": "extra_started"' in instrumented and '"event": "extra_result"' in instrumented
    compile(instrumented, "<guarded-trace>", "exec")


def test_missing_ambiguous_or_incomplete_sources_fail_closed():
    sources = source_fixture()
    missing = dict(sources)
    missing.pop(FILES[0])
    with pytest.raises(ValueError, match="four"):
        instrument_sources(missing)
    changed = dict(sources)
    changed[FILES[0]] = changed[FILES[0]].replace("GenerateReqInput", "OtherInput")
    with pytest.raises(ValueError, match="layout"):
        instrument_sources(changed)
    changed = dict(sources)
    changed[FILES[0]] += sources[FILES[0]]
    with pytest.raises(ValueError, match="layout"):
        instrument_sources(changed)


def test_route_trace_preserves_room_without_logging_personal_fields(capsys):
    namespace = {"GenerateReqInput": lambda **kwargs: kwargs}
    exec(instrument_sources(source_fixture())[FILES[0]], namespace)
    for user, expected in (("personal@example.invalid", None), ("a" * 32, "a" * 32)):
        namespace["chat"](SimpleNamespace(user=user, rid="client-controlled", bootstrap_room=42))
        assert parse_events(capsys.readouterr().out.splitlines()) == [
            {"event": "route", "room": 42, "marker": expected}
        ]


def test_correlates_one_probe_across_routes_transfer_and_decode():
    probe = {"probe_id": "a" * 32, "status": 200, "output": "OK"}
    def encode(row):
        return "INFO PILOT_PD_EVENT=" + json.dumps(row)
    route = {"event": "route", "marker": probe["probe_id"], "room": 123}
    prefill = [encode(route)]
    decode = [encode(route)]
    for rank in range(2):
        prefill.append(encode({"event": "prefill_binding", "room": 123, "rank": rank,
                               "rid": "prefill-rid", "fake": False}))
        prefill.append(encode({"event": "kv_result", "room": 123, "rank": rank, "logical_gpu": rank,
                               "bytes": 4096, "return_code": 0, "final": True}))
        decode.append(encode({"event": "decode_commit", "room": 123, "rank": rank,
                             "rid": "decode-rid", "metadata_valid": True, "fake": False}))
    result = correlate_observation(probe, prefill, decode, 2)
    assert result["status"] == "correlated_observation"
    assert result["kv_correlated"] and result["extra_state_returns"] == "unobserved"
    conflicting = encode({"event": "route", "room": 123, "marker": None})
    other = correlate_observation(probe, prefill, [*decode, conflicting], 2)
    assert other["status"] == "incomplete" and not other["route_correlated"]
    assert result["provenance"] == "in_process_exploratory_logs"
    assert [x["bytes"] for x in result["prefill_ranks"]] == [4096, 4096]
    broken = list(decode)
    broken.pop()
    assert correlate_observation(probe, prefill, broken, 2)["status"] == "incomplete"
    corrupt = list(prefill)
    corrupt[2] = encode({"event": "kv_result", "room": 123, "rank": 0, "logical_gpu": 0,
                         "bytes": 4096, "return_code": 1, "final": True})
    assert correlate_observation(probe, corrupt, decode, 2)["status"] == "incomplete"
    # Two final chunks must never be mistaken for one completed transfer.
    duplicated_final = list(prefill)
    duplicated_final.insert(3, corrupt[2].replace('"return_code": 1', '"return_code": 0'))
    assert correlate_observation(probe, duplicated_final, decode, 2)["status"] == "incomplete"
    with pytest.raises(ValueError, match="observation"):
        parse_events(['PILOT_PD_EVENT={"event": []}'])


@pytest.mark.parametrize("extra,aux,expected", [
    ([{"event": "extra_started"}], [], "incomplete"),
    ([{"event": "extra_started"}, {"event": "extra_result", "return_code": 1}], [], "failed"),
    ([{"event": "extra_started"}, {"event": "extra_result", "return_code": None}], [], "incomplete"),
    ([{"event": "extra_result", "return_code": 0}, {"event": "extra_started"}], [], "incomplete"),
    ([{"event": "extra_started"}, {"event": "extra_result", "return_code": 0}], [], "observed_success"),
    ([], [{"event": "aux_result", "return_code": 1}], "failed"),
])
def test_exploratory_correlation_does_not_hide_bad_extra_or_aux_results(extra, aux, expected):
    marker = "a" * 32
    def encode(value):
        return "PILOT_PD_EVENT=" + json.dumps(value)
    route = {"event": "route", "marker": marker, "room": 123}
    source = [route, {"event": "prefill_binding", "room": 123, "rank": 0, "rid": "p", "fake": False},
              {"event": "kv_result", "room": 123, "rank": 0, "logical_gpu": 0,
               "bytes": 42, "return_code": 0, "final": True}]
    source += [{**event, "room": 123, "rank": 0} for event in extra + aux]
    dest = [route, {"event": "decode_commit", "room": 123, "rank": 0,
                    "rid": "d", "metadata_valid": True, "fake": False}]
    result = correlate_observation({"probe_id": marker, "status": 200, "output": "OK"},
                                   [encode(e) for e in source], [encode(e) for e in dest], 1)
    assert result["kv_correlated"]
    assert result["aux_returns" if aux else "extra_state_returns"] == expected
    assert result["status"] == ("correlated_observation" if expected == "observed_success" else "incomplete")


def test_status_queueing_is_not_decode_commit_evidence():
    marker = "a" * 32
    def encode(event):
        return "PILOT_PD_EVENT=" + json.dumps(event)
    route = {"event": "route", "marker": marker, "room": 123}
    prefill = [encode(route)]
    decode = [encode(route)]
    for rank in range(2):
        prefill.extend(encode(event) for event in (
            {"event": "prefill_binding", "room": 123, "rank": rank, "rid": "source", "fake": False},
            {"event": "kv_result", "room": 123, "rank": rank, "logical_gpu": rank,
             "bytes": 42, "return_code": 0, "final": True},
            {"event": "aux_result", "room": 123, "rank": rank, "return_code": 0},
            {"event": "status_queued", "room": 123, "rank": rank, "status": 4},
        ))
        decode.append(encode({"event": "status_received", "room": 123, "rank": rank,
                              "prefill_rank": rank, "status": 4}))
    result = correlate_observation({"probe_id": marker, "status": 200, "output": "OK"}, prefill, decode, 2)
    assert result["route_correlated"] and result["status"] == "incomplete"
    assert result["decode_ranks"] == []


@pytest.mark.parametrize("defect", ["foreign_marker", "different_room", "fake_prefill", "wrong_gpu",
                                   "failed_transfer", "uncommitted", "duplicate_rank", "mixed_rid"])
def test_correlation_rejects_unmatched_or_fake_events(defect):
    marker = "a" * 32
    probe = {"probe_id": marker, "status": 200, "output": "OK"}
    routes = [{"event": "route", "marker": marker, "room": 123} for _ in range(2)]
    bindings = [{"event": "prefill_binding", "room": 123, "rank": rank, "rid": "source", "fake": False}
                for rank in range(2)]
    transfers = [{"event": "kv_result", "room": 123, "rank": rank, "logical_gpu": rank,
                  "bytes": 42, "return_code": 0, "final": True} for rank in range(2)]
    commits = [{"event": "decode_commit", "room": 123, "rank": rank, "rid": "dest",
                "metadata_valid": True, "fake": False} for rank in range(2)]
    if defect == "foreign_marker":
        routes[1]["marker"] = "b" * 32
    elif defect == "different_room":
        routes[1]["room"] = 124
    elif defect == "fake_prefill":
        bindings[0]["fake"] = True
    elif defect == "wrong_gpu":
        transfers[0]["logical_gpu"] = 1
    elif defect == "failed_transfer":
        transfers[0]["return_code"] = 1
    elif defect == "uncommitted":
        commits[0]["metadata_valid"] = False
    elif defect == "duplicate_rank":
        commits.append(dict(commits[0]))
    else:
        commits[0]["rid"] = "different"
    def encode(rows):
        return ["PILOT_PD_EVENT=" + json.dumps(row) for row in rows]
    result = correlate_observation(probe, encode([routes[0], *bindings, *transfers]),
                                   encode([routes[1], *commits]), 2)
    assert result["status"] == "incomplete"
