"""Match measured HTTP requests to Prefill rank timings from the same bootstrap room."""

import json
import math

from .pd_trace_sglang import parse_events, unique_probe_room
from .store import digest


def _rank_intervals(events, room, ranks):
    started, finished = {}, {}
    for row in events:
        kind = row["event"]
        if (
            type(row.get("room")) is not int
            or row["room"] != room
            or kind not in {"extra_started", "extra_result"}
        ):
            continue
        rank, stamp = row.get("rank"), row.get("time")
        if (
            type(rank) is not int
            or rank not in range(ranks)
            or type(row.get("logical_gpu")) is not int
            or row["logical_gpu"] != rank
            or type(stamp) not in (float, int)
            or not math.isfinite(stamp)
        ):
            return None
        if kind == "extra_started":
            if rank in started:
                return None
            started[rank] = stamp
        elif (
            rank not in started
            or rank in finished
            or type(row.get("return_code")) is not int
            or row["return_code"] != 0
            or stamp <= started[rank]
        ):
            return None
        else:
            finished[rank] = {"start_s": started[rank], "end_s": stamp}
    return finished if len(finished) == ranks else None


def summarize_timing(logs, samples, ranks, alias):
    if (
        type(logs) is not dict
        or set(logs) != {"prefill", "decode"}
        or type(ranks) is not int
        or not 1 <= ranks <= 8
    ):
        raise ValueError("Expected logs from both roles of one TP group")
    events = {}
    for role, lines in logs.items():
        if (
            type(lines) is not list
            or len(lines) > 4096
            or any(type(line) is not str or len(line) > 8192 for line in lines)
        ):
            raise ValueError("Invalid bounded model trace")
        events[role] = [
            event for i in range(0, len(lines), 200) for event in parse_events(lines[i : i + 200])
        ]
    rows, complete, majority = [], 0, 0
    for sample in samples:
        marker, ttft = sample["request_id"], sample.get("ttft_ms")
        row = {"request_id": marker, "ttft_ms": ttft, "state": "incomplete"}
        rows.append(row)
        if (
            sample["http_status"] != 200
            or sample.get("response_model") != alias
            or not sample.get("output_sha256")
            or sample["output_sha256"] != sample["expected_output_sha256"]
            or type(ttft) not in (int, float)
            or not math.isfinite(ttft)
            or ttft <= 0
        ):
            continue
        room = unique_probe_room(events, marker)
        if room is None:
            continue
        intervals = _rank_intervals(events["prefill"], room, ranks)
        if not intervals:
            continue
        elapsed = {rank: (pair["end_s"] - pair["start_s"]) * 1000 for rank, pair in intervals.items()}
        if max(elapsed.values()) > ttft:
            continue
        longest = max(elapsed.values())
        row.update(
            state="observed",
            bootstrap_room=room,
            prefill_rank_intervals={str(rank): pair for rank, pair in sorted(intervals.items())},
            rank_duration_ms={str(r): round(ms, 3) for r, ms in sorted(elapsed.items())},
            longest_rank_ms=round(longest, 3),
            fraction_of_ttft=round(longest / ttft, 4),
        )
        complete += 1
        majority += longest > ttft / 2
    return {
        "stage": "extra_state",
        "ranks_per_request": ranks,
        "samples": rows,
        "complete_requests": complete,
        "total_requests": len(rows),
        "over_half_of_ttft": majority,
        "next_check": "compare_state_transfer_path"
        if majority >= 2 and majority * 2 > len(rows)
        else "collect_more_timing"
        if complete < len(rows)
        else "inspect_other_stages",
    }


def read_timing(db, task_id, observation_id):
    if not db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='pd_workload_timings'"
    ).fetchone():
        return None
    row = db.execute(
        "SELECT sha256,report FROM pd_workload_timings WHERE task_id=? AND observation_id=? "
        "ORDER BY json_extract(report,'$.complete_requests') DESC,rowid DESC LIMIT 1",
        (task_id, observation_id),
    ).fetchone()
    if not row:
        return None
    report = json.loads(row[1])
    if (
        digest(report) != row[0]
        or report["task_id"] != task_id
        or report["observation_id"] != observation_id
    ):
        raise ValueError("Stored timing report failed its integrity check")
    return {**report, "evidence_sha256": row[0]}


def timing_summary(db, task_id, observation_id, measurement_sha256):
    report = read_timing(db, task_id, observation_id)
    if not report:
        return None
    if report["measurement_sha256"] != measurement_sha256:
        raise ValueError("Timing report refers to a different measured workload")
    keys = ("run_id", "observation_id", "stage", "source", "complete_requests", "total_requests",
            "over_half_of_ttft", "next_check", "evidence_sha256")
    result = {key: report[key] for key in keys}
    shares = [row["fraction_of_ttft"] for row in report["samples"] if row["state"] == "observed"]
    if shares:
        result["observed_fraction_of_ttft"] = {"min": min(shares), "max": max(shares)}
    return result


def attach_timing(service, task_id, payload):
    from .pd_owned_run import _stored_run
    from .pd_workload import Lookup, details

    if type(payload) is not dict or set(payload) != {"observation_id", "logs"}:
        raise ValueError("Specify an observation ID and both roles' bounded trace lines")
    lookup = Lookup(task_id=task_id, observation_id=payload["observation_id"])
    original = details(service, lookup.model_dump())
    summary, receipt = original["summary"], original["receipt"]
    task = service.get(task_id)
    plan = task["plan"]
    if (
        summary["source"] != "pilot_router_channel"
        or summary.get("controlled_sampling") is not True
        or plan["mode"] != "sglang_pd"
        or (plan.get("pd_parallel") or {}).get("dp_size", 1) != 1
        or digest(plan) != receipt["plan_digest"]
    ):
        raise ValueError(
            "Timing requires verified sampler inputs from a matching single-TP-group PD plan"
        )
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        history, bindings = _stored_run(db, task_id, receipt["run_id"])
        if (
            history.get("execution_mode") != "disaggregated_pair"
            or history.get("plan_digest") != receipt["plan_digest"]
            or not history.get("container_cleanup_confirmed")
            or any(
                b.get("workspace", {}).get("owner_namespace") != digest(str(service.root))
                for b in bindings.values()
            )
        ):
            raise ValueError(
                "Timing requires a settled model pair from the current Owner workspace"
            )
        prefill = next(node for node in plan["nodes"] if node["role"] == "prefill")
        report = {
            **summarize_timing(
                payload["logs"],
                receipt["samples"],
                len(prefill["gpu_ids"]),
                plan["served_model_name"],
            ),
            "source": "owner_supplied_engine_trace",
            "task_id": task_id,
            "run_id": receipt["run_id"],
            "observation_id": lookup.observation_id,
            "measurement_sha256": original["sha256"],
            "trace_sha256": digest(payload["logs"]),
        }
        checksum = digest(report)
        db.execute(
            "CREATE TABLE IF NOT EXISTS pd_workload_timings(sha256 TEXT PRIMARY KEY,task_id TEXT NOT NULL,"
            "observation_id TEXT NOT NULL,report TEXT NOT NULL)"
        )
        db.execute(
            "INSERT OR IGNORE INTO pd_workload_timings VALUES(?,?,?,?)",
            (checksum, task_id, lookup.observation_id, json.dumps(report, allow_nan=False)),
        )
    return {**report, "evidence_sha256": checksum}
