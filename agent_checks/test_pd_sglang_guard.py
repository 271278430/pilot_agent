"""A failed hybrid-state transfer must not be voted successful."""

import hashlib
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from pilot_infra.pd_sglang_guard import bound_transfer_batches, guard_extra_state

SOURCE = '''class Engine:
    def transfer_worker(self, reqs, kv_chunk, executor, target_rank_registration_info, prefill_unique_rank, skip_state):
        polls = []
        dst_ranks_infos = []
        for req in reqs:
            if True:
                if True:
                    if True:
                        if kv_chunk.is_last_chunk:
                            if kv_chunk.state_indices and not skip_state:
                                self.maybe_send_extra(
                                    req,
                                    kv_chunk.state_indices,
                                    executor,
                                    target_rank_registration_info,
                                )
                            ret = self.send_aux(req)
                            polls.append(True if ret == 0 else False)
                            dst_ranks_infos.append((req.endpoint, req.dst_port, req.room))
                            if len(polls) == req.required_dst_info_num:
                                status = KVPoll.Success if all(polls) else KVPoll.Failed
                                self.update_status(req.room, status)
                                for endpoint, dst_port, room in dst_ranks_infos:
                                    self.sync_status_to_decode_endpoint(endpoint, dst_port, room, status, prefill_unique_rank)
'''


def sha(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def run(source, results, *, skip=False):
    context = {"KVPoll": SimpleNamespace(Success="success", Failed="failed")}
    exec(compile(source, "<fixture>", "exec"), context)
    engine = context["Engine"]()
    outcomes = []
    engine.maybe_send_extra = lambda req, *_: req.extra
    engine.send_aux = lambda req: req.aux
    engine.update_status = lambda room, status: outcomes.append(("status", status))
    engine.sync_status_to_decode_endpoint = lambda endpoint, port, room, status, rank: outcomes.append(("notify", status))
    reqs = [SimpleNamespace(extra=extra, aux=aux, endpoint="fixture", dst_port=1000 + rank,
                            room=7, required_dst_info_num=len(results))
            for rank, (extra, aux) in enumerate(results)]
    engine.transfer_worker(reqs, SimpleNamespace(is_last_chunk=True, state_indices=[1]), None, None, 0, skip)
    return outcomes


@pytest.mark.parametrize("extra", [1, -1, None, False])
@pytest.mark.parametrize("failed_rank", [0, 1])
def test_extra_state_failure_cannot_become_success_for_any_destination(extra, failed_rank):
    pairs = [(0, 0), (0, 0)]
    pairs[failed_rank] = (extra, 0)
    candidate = guard_extra_state(SOURCE, sha(SOURCE))
    assert candidate["original_sha256"] == sha(SOURCE)
    assert candidate["candidate_sha256"] == sha(candidate["source"])
    assert run(SOURCE, pairs).count(("notify", "success")) == 2
    assert run(candidate["source"], pairs) == [("status", "failed"), ("notify", "failed"), ("notify", "failed")]


def test_success_and_existing_skip_semantics_are_preserved():
    candidate = guard_extra_state(SOURCE, sha(SOURCE))["source"]
    assert run(candidate, [(0, 0), (0, 0)]) == [("status", "success"), ("notify", "success"), ("notify", "success")]
    assert run(candidate, [(1, 0)], skip=True) == [("status", "success"), ("notify", "success")]
    assert run(candidate, [(0, 1)]) == [("status", "failed"), ("notify", "failed")]


@pytest.mark.parametrize("change", ["digest", "missing_anchor", "duplicate_vote", "collision", "foreign_branch"])
def test_candidate_requires_reviewed_digest_and_expected_branch(change):
    source = SOURCE
    expected = sha(source)
    if change == "digest":
        expected = "0" * 64
    elif change == "missing_anchor":
        source = source.replace("self.maybe_send_extra(", "self.other(")
        expected = sha(source)
    elif change == "duplicate_vote":
        source += "\n" + " " * 28 + "polls.append(True if ret == 0 else False)\n"
        expected = sha(source)
    elif change == "collision":
        source += "\n# _pilot_extra_state_result\n"
        expected = sha(source)
    else:
        source = source.replace("def transfer_worker(", "def another_worker(")
        expected = sha(source)
    with pytest.raises(ValueError):
        guard_extra_state(source, expected)


TRANSFER = '''class MooncakeKVManager:
    def _transfer_data(self, mooncake_session_id, transfer_blocks):
        if not transfer_blocks:
            return 0

        src_addrs, dst_addrs, lengths = zip(*transfer_blocks)
        # XXX(MUSA): Measure the time taken for batch transfer.
        start_time = time.perf_counter()
        ret = self.engine.batch_transfer_sync(
            mooncake_session_id, list(src_addrs), list(dst_addrs), list(lengths)
        )
        end_time = time.perf_counter()
        total_length = sum(lengths)
        logger.info(
            "Transfer kv time: %.2f ms, length: %d",
            (end_time - start_time) * 1000,
            total_length,
        )
        return ret
'''


def transfer_manager(source, invoke):
    namespace = {"time": time, "logger": logging.getLogger("test.pd_batch")}
    exec(compile(source, "<synthetic-transfer>", "exec"), namespace)
    manager = namespace["MooncakeKVManager"]()
    manager.engine = SimpleNamespace(batch_transfer_sync=invoke)
    return manager


def test_eight_ranks_send_all_ninety_opaque_descriptors_in_bounded_batches(monkeypatch):
    monkeypatch.setenv("PILOT_PD_TRANSFER_BATCH_BLOCKS", "12")
    candidate = bound_transfer_batches(TRANSFER, sha(TRANSFER), 12)
    assert candidate["original_sha256"] == sha(TRANSFER) and candidate["candidate_sha256"] == sha(candidate["source"])
    assert candidate["matched_method_sha256"] == "c097f3ebb4962cbcae85a4c18a7eab64103f972884e52fd0184b01f6ccfdfa1d"
    assert candidate["matched_call_sha256"] == "aa844a898a44b9cc915471391d1398117aa12e89281d186d1e2d4e2e9983a21c"
    assert candidate["transfer_batch_blocks"] == 12
    # Distinct objects carry identity only; none of the test values represent a memory address.
    descriptors = [[(object(), object(), 16 + n) for n in range(90)] for _ in range(8)]
    calls = [[] for _ in descriptors]
    wave = threading.Barrier(8, timeout=8)
    active, peak = 0, 0
    lock = threading.Lock()

    def invoke(rank, sources, destinations, lengths):
        nonlocal active, peak
        batch = list(zip(sources, destinations, lengths, strict=True))
        with lock:
            calls[rank].append(batch)
            active += len(batch)
            peak = max(active, peak)
        wave.wait()
        with lock:
            active -= len(batch)
        wave.wait()
        return 0

    manager = transfer_manager(candidate["source"], invoke)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(manager._transfer_data, range(8), descriptors))
    assert results == [0] * 8 and peak == 96 and active == 0
    for rank in range(8):
        assert [len(batch) for batch in calls[rank]] == [12] * 7 + [6]
        assert [entry for batch in calls[rank] for entry in batch] == descriptors[rank]


@pytest.mark.parametrize("outcome", [-5, 11, None, False, 0.0, OSError("transport closed")])
def test_bounded_transfer_stops_at_first_unconfirmed_batch_without_replay(monkeypatch, outcome):
    monkeypatch.setenv("PILOT_PD_TRANSFER_BATCH_BLOCKS", "12")
    candidate = bound_transfer_batches(TRANSFER, sha(TRANSFER), 12)
    calls = []

    def invoke(session, sources, destinations, lengths):
        calls.append((session, lengths))
        if len(calls) == 1:
            return 0
        if isinstance(outcome, OSError):
            raise outcome
        return outcome

    manager = transfer_manager(candidate["source"], invoke)
    values = [(None, None, n + 1) for n in range(30)]
    if type(outcome) is int:
        assert manager._transfer_data("peer", values) == outcome
    else:
        with pytest.raises(OSError if isinstance(outcome, OSError) else RuntimeError):
            manager._transfer_data("peer", values)
    assert calls == [("peer", list(range(1, 13))), ("peer", list(range(13, 25)))]


def test_batch_candidate_requires_matching_source_layout_and_frozen_environment(monkeypatch):
    for invalid in (True, 0, 33, "12", 2.5):
        with pytest.raises(ValueError):
            bound_transfer_batches(TRANSFER, sha(TRANSFER), invalid)
    with pytest.raises(ValueError, match="digest"):
        bound_transfer_batches(TRANSFER, "b" * 64, 12)
    for changed in (TRANSFER.replace("return ret", "return 0"), TRANSFER + TRANSFER):
        with pytest.raises(ValueError, match="layout"):
            bound_transfer_batches(changed, sha(changed), 12)
    candidate = bound_transfer_batches(TRANSFER, sha(TRANSFER), 12)
    with pytest.raises(ValueError, match="layout"):
        bound_transfer_batches(candidate["source"], candidate["candidate_sha256"], 12)
    calls = []
    for value in (None, "8", "012"):
        if value is None:
            monkeypatch.delenv("PILOT_PD_TRANSFER_BATCH_BLOCKS", raising=False)
        else:
            monkeypatch.setenv("PILOT_PD_TRANSFER_BATCH_BLOCKS", value)
        manager = transfer_manager(candidate["source"], lambda *args: calls.append(args))
        with pytest.raises(RuntimeError, match="frozen"):
            manager._transfer_data("peer", [(None, None, 8)])
        assert manager._transfer_data("peer", []) == 0 and not calls
    original = transfer_manager(TRANSFER, lambda peer, src, dst, lengths: calls.append(lengths) or 0)
    assert original._transfer_data("peer", [(None, None, 8)] * 90) == 0 and calls == [[8] * 90]


def test_optional_batch_byte_evidence_distinguishes_attempt_from_completion(monkeypatch, caplog):
    monkeypatch.setenv("PILOT_PD_TRANSFER_BATCH_BLOCKS", "2")
    answers = iter([0, -1])
    actual = bound_transfer_batches(TRANSFER, sha(TRANSFER), 2, observe_bytes=True)
    model = transfer_manager(actual["source"], lambda *args: next(answers))
    with caplog.at_level(logging.INFO, logger="test.pd_batch"):
        assert model._transfer_data("peer", [(object(), object(), n) for n in (4, 32, 128, 512, 64)]) == -1
    row, = [r.getMessage() for r in caplog.records if r.getMessage().startswith("PD transfer bytes:")]
    assert "blocks=5 completed=2 total_bytes=740 completed_bytes=36" in row
    assert "min_block_bytes=4 max_block_bytes=512 last_offset=2 last_bytes=640 last_ms=" in row
    assert "slowest_ms=" in row and row.endswith("status=-1")
    assert "PD transfer bytes" not in bound_transfer_batches(TRANSFER, sha(TRANSFER), 2)["source"]
