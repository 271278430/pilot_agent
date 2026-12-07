"""Bind node-to-node transfer counters to a reviewed round and its two container control channels."""

import json
import re
import time
from contextlib import contextmanager

from .store import digest

ROLES = ("prefill", "decode")
COUNTERS = (
    "bytes_sent",
    "bytes_received",
    "streams_opened",
    "streams_completed",
    "streams_aborted",
    "active_streams",
)


def reconcile(review, receipts):
    """Only matching endpoint identities and counters can confirm use of the direct data path."""
    if type(receipts) is not dict or set(receipts) != set(ROLES):
        raise ValueError("Both transport endpoints must return their own final counters")
    checked = {}
    for role, peer in (ROLES, ROLES[::-1]):
        row = receipts[role]
        expected = {
            key: review[key]
            for key in ("schema", "data_path", "run_id", "challenge", "review_sha256", "deadline")
        }
        expected.update(
            role=role,
            recipe_sha256=review["recipes"][role],
            peer_recipe_sha256=review["recipes"][peer],
        )
        if (
            type(row) is not dict
            or set(row) != {*expected, *COUNTERS, "closed"}
            or any(type(row.get(k)) is not type(v) or row[k] != v for k, v in expected.items())
            or type(row.get("closed")) is not bool
            or any(type(row.get(k)) is not int or not 0 <= row[k] <= 2**63 - 1 for k in COUNTERS)
        ):
            raise ValueError("Transport endpoint scope or final counters differ from the review")
        if (row["streams_opened"] != row["streams_completed"] + row["streams_aborted"] + row["active_streams"]
                or row["closed"] and row["active_streams"]):
            raise ValueError("Transport stream counts conflict with endpoint lifetime")
        checked[role] = {key: row[key] for key in (*COUNTERS, "closed")}
    p, d = (checked[r] for r in ROLES)
    matched = p["bytes_sent"] == d["bytes_received"] and p["bytes_received"] == d["bytes_sent"]
    drained = all(
        r["closed"]
        and r["streams_opened"] == r["streams_completed"] > 0
        and r["streams_aborted"] == r["active_streams"] == 0
        for r in checked.values()
    )
    observed = matched and p["bytes_sent"] + d["bytes_sent"] > 0
    return {
        "challenge": review["challenge"],
        "review_sha256": review["review_sha256"],
        "endpoints": checked,
        "bytes_reconciled": observed,
        "clean_completion": observed and drained and p["streams_opened"] == d["streams_opened"],
    }


class PeerPathReport:
    def __init__(self, store, task_id, *, run_id, deadline, recipes):
        self.store, self.task_id = store, task_id
        self.run_id, self.deadline, self.recipes = run_id, deadline, dict(recipes)
        self.challenges = ()

    def review(self, challenge, role_evidence_sha256):
        from .pd_peer_data import review_digest

        if challenge not in self.challenges or time.time() >= self.deadline:
            raise ValueError("The peer path review is outside this round or lease")
        checksum = review_digest(
            run_id=self.run_id,
            challenge=challenge,
            recipes=self.recipes,
            role_evidence_sha256=role_evidence_sha256,
        )
        review = {
            "schema": 1,
            "data_path": "peer_ssh_stdio",
            "run_id": self.run_id,
            "challenge": challenge,
            "recipes": self.recipes,
            "role_evidence_sha256": role_evidence_sha256,
            "review_sha256": checksum,
            "deadline": self.deadline,
        }
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            if (
                self.challenges.index(challenge)
                and not db.execute(
                    "SELECT 1 FROM pd_peer_paths WHERE run_id=? AND challenge=? AND task_id=?",
                    (self.run_id, self.challenges[0], self.task_id),
                ).fetchone()
            ):
                raise ValueError("Review the single-rank control first")
            db.execute(
                "INSERT OR IGNORE INTO pd_peer_paths VALUES(?,?,?,?,NULL)",
                (self.run_id, challenge, self.task_id, json.dumps(review)),
            )
            saved, final = db.execute(
                "SELECT review,final FROM pd_peer_paths WHERE run_id=? AND challenge=? AND task_id=?",
                (self.run_id, challenge, self.task_id),
            ).fetchone()
            if json.loads(saved) != review or final is not None:
                raise ValueError("Peer path round was already closed or differently bound")
        return checksum

    def finish(self, results):
        if isinstance(results, dict):
            results = [results]
        if type(results) is not list or not 1 <= len(results) <= 2:
            raise ValueError("Expected final counters for one or two reviewed rounds")
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute(
                "SELECT challenge,review,final FROM pd_peer_paths WHERE task_id=? AND run_id=?",
                (self.task_id, self.run_id),
            ).fetchall()
            reviews = {challenge: json.loads(raw) for challenge, raw, _ in rows}
            existing = {
                challenge: json.loads(value) for challenge, _, value in rows if value is not None
            }
            pending = {}
            for pair in results:
                challenge = pair["prefill"]["challenge"]
                if challenge not in reviews or challenge in pending:
                    raise ValueError("Final counters do not match a unique admitted round")
                proof = reconcile(reviews[challenge], pair)
                if not all(endpoint["closed"] for endpoint in proof["endpoints"].values()):
                    raise ValueError("Live stream counters cannot serve as final endpoint receipts")
                pending[challenge] = {"receipts": pair, "sha256": digest(proof)}
                if challenge in existing and existing[challenge] != pending[challenge]:
                    raise ValueError("Final peer counters have already been recorded")
            for challenge, final in pending.items():
                db.execute(
                    "UPDATE pd_peer_paths SET final=? WHERE run_id=? AND challenge=? AND task_id=? AND final IS NULL",
                    (json.dumps(final), self.run_id, challenge, self.task_id),
                )
        return set(self.challenges) == (pending.keys() | existing.keys())


@contextmanager
def collect_final_counters(report, collect):
    """A missing final observation must preserve the model outcome and its independent cleanup path."""
    try:
        yield
    finally:
        if report is not None:
            error = None
            try:
                if not report.finish(collect()):
                    error = "MissingRound"
            except Exception as exc:
                error = type(exc).__name__
            with report.store.db() as db:
                db.execute(
                    "UPDATE pd_rehearsal_runs SET receipt=json_set(receipt,'$.peer_path_collection',?,"
                    "'$.peer_path_collection_error',?) WHERE id=? AND task_id=?",
                    ("incomplete" if error else "finished", error, report.run_id, report.task_id),
                )


def retained_rounds(db, task_id, run_id, *, recipes, deadline):
    from .pd_peer_data import review_digest

    rows = db.execute(
        "SELECT challenge,review,final FROM pd_peer_paths WHERE task_id=? AND run_id=? ORDER BY rowid LIMIT 3",
        (task_id, run_id),
    ).fetchall()
    if len(rows) > 2:
        raise ValueError("Too many peer transport reviews for one run")
    reports = []
    for challenge, raw, final in rows:
        review = json.loads(raw)
        if (
            not isinstance(challenge, str)
            or not re.fullmatch(r"[0-9a-f]{32}", challenge)
            or review["challenge"] != challenge
            or review["run_id"] != run_id
            or review["recipes"] != recipes
            or review["schema"] != 1
            or review["data_path"] != "peer_ssh_stdio"
            or review["deadline"] != deadline
            or review_digest(
                run_id=run_id,
                challenge=challenge,
                recipes=recipes,
                role_evidence_sha256=review["role_evidence_sha256"],
            )
            != review["review_sha256"]
        ):
            raise ValueError("Archived peer port review failed verification")
        if final is None:
            reports.append(
                {
                    "challenge": challenge,
                    "review_sha256": review["review_sha256"],
                    "state": "awaiting_final_counters",
                }
            )
            continue
        saved = json.loads(final)
        validated = reconcile(review, saved["receipts"])
        if digest(validated) != saved["sha256"]:
            raise ValueError("Archived peer transfer counters failed verification")
        reports.append({**validated, "state": "recorded", "evidence_sha256": saved["sha256"]})
    return reports


def sample_request_window(report, probe, point, collect):
    """Observe the admitted model channels directly before dispatch or after the matching response."""
    if point not in ("before", "after") or report.challenges != (probe,):
        raise ValueError("Request snapshot does not belong to the admitted model probe")
    observation = {
        "run_id": report.run_id,
        "probe_id": probe,
        "point": point,
        "start_ns": time.monotonic_ns(),
    }
    try:
        with report.store.db() as db:
            row = db.execute(
                "SELECT review FROM pd_peer_paths WHERE task_id=? AND run_id=? AND challenge=?",
                (report.task_id, report.run_id, probe),
            ).fetchone()
        if not row:
            raise ValueError("Missing peer route review")
        review = json.loads(row[0])
        counters = reconcile(review, collect())
        if any(v["closed"] for v in counters["endpoints"].values()):
            raise ValueError("The probe requires a live data path")
        observation.update(review_sha256=review["review_sha256"], endpoints=counters["endpoints"])
    except Exception as exc:
        observation["error_type"] = type(exc).__name__
    observation["end_ns"] = time.monotonic_ns()
    with report.store.db() as db:
        db.execute(
            "INSERT INTO pd_peer_probe_windows VALUES(?,?,?,?,?,?)",
            (
                report.run_id,
                probe,
                point,
                report.task_id,
                json.dumps(observation),
                digest(observation),
            ),
        )


def _request_window(db, history, reviews):
    if history.get("execution_mode") != "disaggregated_pair" or len(reviews) != 1:
        return None
    review = reviews[0]
    probe = review["challenge"]
    rows = db.execute(
        "SELECT point,raw,sha256 FROM pd_peer_probe_windows WHERE task_id=? AND run_id=? AND probe_id=?",
        (history["task_id"], history["run_id"], probe),
    ).fetchall()
    if not rows:
        return None
    points = {}
    for point, raw, checksum in rows:
        value = json.loads(raw)
        if (
            digest(value) != checksum
            or point not in ("before", "after")
            or value["point"] != point
            or value["run_id"] != history["run_id"]
            or value["probe_id"] != probe
        ):
            raise ValueError("Archived probe window failed its integrity check")
        points[point] = value
    result = {
        "probe_id": probe,
        "scope": "native_data_channel_during_owner_request",
        "state": "incomplete",
        "evidence_sha256": digest(points),
    }
    if set(points) != {"before", "after"} or any("error_type" in v for v in points.values()):
        return result
    before, after = points["before"], points["after"]
    stages = [s.get("stage") for s in history.get("stages", []) if s.get("probe_id") == probe]
    if (
        stages
        not in (
            ["send_probe", "probe_dispatched", "generation_observed"],
            ["send_probe", "probe_dispatched", "generation_failed"],
        )
        or not before["start_ns"] <= before["end_ns"] <= after["start_ns"] <= after["end_ns"]
        or any(v.get("review_sha256") != review["review_sha256"] for v in points.values())
    ):
        return result
    deltas = {
        role: {
            k: after["endpoints"][role][k] - before["endpoints"][role][k]
            for k in ("bytes_sent", "bytes_received")
        }
        for role in ROLES
    }
    p, d = (deltas[r] for r in ROLES)
    agrees = (
        all(value >= 0 for counts in deltas.values() for value in counts.values())
        and p["bytes_sent"] == d["bytes_received"]
        and d["bytes_sent"] == p["bytes_received"]
        and p["bytes_sent"] + d["bytes_sent"] > 0
    )
    return {**result, "state": "reconciled" if agrees else "unreconciled", "endpoints": deltas}


def path_observation(db, history, recipes):
    try:
        rounds = retained_rounds(
            db,
            history["task_id"],
            history["run_id"],
            recipes=recipes,
            deadline=history["deadline"],
        )
        request = _request_window(db, history, rounds)
        return {
            "collection": history.get("peer_path_collection", "unknown"),
            **({"collection_issue": {
                "TimeoutError": "timed_out", "ValueError": "receipt_rejected", "MissingRound": "missing_round"
            }.get(history.get("peer_path_collection_error"), "collector_error")}
               if history.get("peer_path_collection") == "incomplete" else {}),
            "rounds": rounds,
            **({"request_window": request} if request else {}),
        }
    except (ValueError, KeyError, TypeError):
        return {"collection": "integrity_unconfirmed", "rounds": []}
