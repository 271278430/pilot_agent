import hashlib
import json
import math
import os
import sqlite3
import time
import uuid

from repopilot.environment import process_running, process_start_id

from . import serving_transport
from .serving_replicas import distributed_target
from .store import digest


def metrics(db, service_id, *, task_id=None, since=None, lane=None, revision=None, through_rowid=None, started_through=None):
    where, params = ["service_id=?"], [service_id]
    if task_id is not None:
        where.append("task_id IN (SELECT value FROM json_each(?))")
        params.append(json.dumps([task_id] if isinstance(task_id, str) else task_id))
    for column, value in (("lane", lane), ("revision", revision)):
        if value is not None:
            where.append(f"{column}=?")
            params.append(value)
    if since is not None:
        where.append("created>=?")
        params.append(since)
    if through_rowid is not None:
        where.append("rowid<=?")
        params.append(through_rowid)
    if started_through is not None:
        where.append("started<=?")
        params.append(started_through)
    sql = " FROM serving_requests WHERE " + " AND ".join(where)
    counts = {row[0]: row[1] for row in db.execute("SELECT status,count(*)" + sql + " GROUP BY status", params)}
    settled = sql + " AND task_id IS NOT NULL AND ended IS NOT NULL"
    n, successful, referenced, correct, tokens, first, last = db.execute(
        "SELECT count(*),count(CASE WHEN status='succeeded' THEN 1 END),count(quality),coalesce(sum(quality),0),"
        "coalesce(sum(CASE WHEN status='succeeded' THEN json_extract(evidence,'$.completion_tokens') END),0),"
        "min(created),max(ended)"
        + settled, params).fetchone()
    latency, queue, ttft = None, None, None
    first_token = settled + " AND status='succeeded' AND json_type(evidence,'$.router_ttft_ms') IN ('integer','real')"
    observed = db.execute("SELECT count(*)" + first_token, params).fetchone()[0]
    if observed:
        ttft = db.execute("SELECT json_extract(evidence,'$.router_ttft_ms') AS ttft" + first_token +
                          " ORDER BY ttft LIMIT 1 OFFSET ?", [*params, math.ceil(observed * .95) - 1]).fetchone()[0]
    if n:
        offset = [*params, math.ceil(n * .95) - 1]
        latency = db.execute("SELECT (ended-created)*1000 AS latency" + settled + " ORDER BY latency LIMIT 1 OFFSET ?", offset).fetchone()[0]
        queue = db.execute("SELECT (started-created)*1000 AS wait" + settled + " ORDER BY wait LIMIT 1 OFFSET ?", offset).fetchone()[0]
    duration = last - first if n else 0
    return {"counts": counts, "sample_count": n, "p95_ms": latency,
            "queue_p95_ms": queue, "router_ttft_samples": observed, "router_ttft_p95_ms": ttft,
            "window_seconds": duration, "completion_tokens": tokens,
            "requests_per_second": successful / duration if duration > 0 else None,
            "completion_tokens_per_second": tokens / duration if duration > 0 else None,
            "error_rate": (n - successful) / n if n else None,
            "quality_samples": referenced, "quality_rate": correct / referenced if referenced else None}


class ServingRequests:
    def __init__(self, control):
        self.control, self.store = control, control.infra.store

    @staticmethod
    def sweep(db, service_id):
        stamp = time.time()
        for row in db.execute("SELECT * FROM serving_requests WHERE service_id=? AND status IN ('queued','running')",
                              (service_id,)).fetchall():
            if row["status"] == "queued" and row["deadline"] <= stamp:
                status = "expired"
            elif row["status"] == "running" and row["deadline"] + 5 <= stamp:
                status = "unknown"
            elif not process_running(row["pid"], row["process_start"]):
                status = "unknown" if row["status"] == "running" else "cancelled"
            else:
                continue
            reason = "deadline" if status == "expired" else "dispatcher_unconfirmed" if row["deadline"] + 5 <= stamp else "dispatcher_exited"
            db.execute("UPDATE serving_requests SET status=?,ended=?,reason=? WHERE service_id=? AND request_id=?",
                       (status, stamp, reason, service_id, row["request_id"]))
            if status == "unknown":
                db.execute("UPDATE serving_members SET phase='uncertain',reason='dispatcher_exited' "
                           "WHERE service_id=? AND task_id=? AND (phase='ready' OR "
                           "(phase='unhealthy' AND json_extract(snapshot,'$.backend') IN ('pd_site_v1','vllm_ray_cuda_v1')))", (service_id, row["task_id"]))

    def receipt(self, row, *, db=None, transfer_cache=None, transfer_details=False, transfer_reference=False):
        evidence = json.loads(row["evidence"])
        if "pd_transfer" in evidence:
            from .serving_pd import online_transfer_receipt

            evidence["pd_transfer"] = online_transfer_receipt(db, row, evidence, {} if transfer_cache is None else transfer_cache, transfer_details)
            if transfer_reference and "collection_sha256" in evidence["pd_transfer"]:
                evidence["pd_transfer"].pop("decision")
        if "output_chars" in evidence:
            evidence["output_scope"] = "complete" if row["status"] == "succeeded" else "confirmed_prefix"
        return {**{k: row[k] for k in ("service_id", "request_id", "status", "attempt_id", "task_id", "lane", "revision",
                                        "created", "started", "ended", "reason")},
                "cancel_requested": bool(row["cancel"]), **evidence,
                "quality_passed": None if row["quality"] is None else bool(row["quality"])}

    @staticmethod
    def rollback_observation(db, group):
        sid = group["service_id"]
        change = db.execute("SELECT revision,detail FROM serving_changes WHERE service_id=? AND action='rollback' "
                            "ORDER BY revision DESC LIMIT 1", (sid,)).fetchone()
        if change is None:
            return None
        revision = change["revision"]
        recovery = json.loads(change["detail"]).get("recovery")
        if recovery is None:
            return {"revision": revision, "status": "unrecorded"}
        inflight = db.execute("""
            SELECT p.value,r.status,r.ended,r.reason,r.quality FROM json_each(?) p
            LEFT JOIN serving_requests r ON r.service_id=? AND r.request_id=json_extract(p.value,'$.request_id')
                AND r.attempt_id=json_extract(p.value,'$.attempt_id') AND r.task_id=json_extract(p.value,'$.task_id')
            ORDER BY p.key
        """, (json.dumps(recovery["inflight"]), sid))
        outcomes = [{**json.loads(r["value"]), "status": r["status"], "ended": r["ended"], "reason": r["reason"],
                     "quality_passed": None if r["quality"] is None else bool(r["quality"])} for r in inflight]
        reply = db.execute("""
            SELECT r.request_id,r.attempt_id,r.task_id,r.ended,r.quality FROM serving_requests r
            WHERE r.service_id=? AND r.revision=? AND r.lane='baseline' AND r.status='succeeded'
                AND r.attempt_id IS NOT NULL AND r.ended IS NOT NULL AND r.quality IS NOT 0
                AND (?=0 OR r.quality=1) AND json_extract(r.evidence,'$.identity_before_send')=1
                AND json_extract(r.evidence,'$.identity_after_stream')=1
                AND EXISTS (SELECT 1 FROM json_each(?) b WHERE b.key=r.task_id
                    AND b.value=json_extract(r.evidence,'$.deployment.launch_id'))
            ORDER BY r.ended,r.rowid LIMIT 1
        """, (sid, revision, recovery["reference_required"], json.dumps(recovery["baseline_launches"]))).fetchone()
        detected, routed = recovery["detected_at"], recovery["routed_at"]
        report = {"revision": revision, "status": "awaiting_reply", "trigger": recovery["trigger"], "detected_at": detected,
                  "routed_at": routed, "candidate_task_id": recovery["candidate_task_id"],
                  "from_percent": recovery["from_percent"], "reference_required": recovery["reference_required"], "inflight": outcomes,
                  "route_switch_ms": (routed - detected) * 1000 if detected is not None and routed >= detected else None}
        if reply is not None:
            ended = reply["ended"]
            report.update(status="observed", first_baseline_reply={k: reply[k] for k in ("request_id", "attempt_id", "task_id", "ended")},
                          recovery_ms=(ended - detected) * 1000 if report["route_switch_ms"] is not None and ended >= routed else None)
            report["first_baseline_reply"]["quality_passed"] = None if reply["quality"] is None else bool(reply["quality"])
        elif group["revision"] > revision and not db.execute(
                "SELECT 1 FROM serving_requests WHERE service_id=? AND revision=? AND lane='baseline' AND status='running' LIMIT 1",
                (sid, revision)).fetchone():
            report["status"] = "closed_without_reply"
        return report

    @staticmethod
    def alerts(db, service_id, task_id, since):
        scope = " AND task_id IN (SELECT value FROM json_each(?))" if task_id is not None else ""
        params = [service_id, since]
        if task_id is not None:
            params.append(json.dumps([task_id] if isinstance(task_id, str) else task_id))
        rows = db.execute("""
            WITH incidents AS (
                SELECT rowid AS sequence,request_id,attempt_id,ended,
                    CASE WHEN status='succeeded' AND quality=0 THEN 'output_mismatch'
                         WHEN status IN ('failed','expired','unknown') THEN coalesce(reason,'outcome_unknown')
                         WHEN status='rejected' AND reason IN ('rate_limit','queue_full','no_healthy_replica') THEN reason
                    END AS kind
                FROM serving_requests WHERE service_id=? AND created>=? AND ended IS NOT NULL
            """ + scope + """
            ), ranked AS (
                SELECT *,count(*) OVER(PARTITION BY kind) AS occurrences,
                       row_number() OVER(PARTITION BY kind ORDER BY ended DESC,sequence DESC) AS position
                FROM incidents WHERE kind IS NOT NULL
            )
            SELECT kind,occurrences,ended AS last_seen,request_id,attempt_id
            FROM ranked WHERE position=1 ORDER BY last_seen DESC,kind
        """, params)
        return [dict(row) for row in rows]

    @staticmethod
    def member(db, service_id, lane, policy, allowed, output_limit):
        rows = db.execute("SELECT m.*, (SELECT count(*) FROM serving_requests r WHERE r.service_id=m.service_id "
                          "AND r.task_id=m.task_id AND r.status='running') AS active, "
                          "(SELECT max(r.started) FROM serving_requests r WHERE r.service_id=m.service_id "
                          "AND r.task_id=m.task_id) AS recent FROM serving_members m WHERE service_id=? AND phase='ready' "
                          "AND role=? AND (json_type(snapshot,'$.deadline') IS NULL OR json_extract(snapshot,'$.deadline')>?) "
                          "ORDER BY active,recent,task_id", (service_id, lane, time.time())).fetchall()
        rows = [r for r in rows if (allowed is None or r["task_id"] in allowed)
                and json.loads(r["snapshot"])["max_output_tokens"] >= output_limit]
        if lane == "baseline" and not rows:
            return ServingRequests.member(db, service_id, "fallback", policy, allowed, output_limit)
        for row in rows:
            frozen = json.loads(row["snapshot"])
            if row["active"] < min(policy["per_replica"], frozen.get("max_concurrency", policy["per_replica"])):
                return row

    def claim(self, db, row, group, allowed, output_limit, route=None):
        sid, rid = row["service_id"], row["request_id"]
        policy = json.loads(group["policy"])
        head = db.execute("SELECT request_id FROM serving_requests WHERE service_id=? AND status='queued' ORDER BY rowid LIMIT 1",
                          (sid,)).fetchone()
        active = db.execute("SELECT count(*) FROM serving_requests WHERE service_id=? AND status='running'", (sid,)).fetchone()[0]
        release = json.loads(group["release"])
        if route is not None:
            from .serving_comparison import matches_route

            if not matches_route(self.control, db, group, route):
                db.execute("UPDATE serving_requests SET status='rejected',reason='service_changed',ended=? WHERE service_id=? AND request_id=?",
                           (time.time(), sid, rid))
                return
        if release.get("rollback_pending") and release.get("state") == "retained":
            return
        fraction = release.get("percent", 0) if release.get("state") == "active" else 0
        bucket = int.from_bytes(hashlib.sha256((sid + "/" + rid).encode()).digest()[:8], "big") % 100
        lane = "canary" if bucket < fraction else "baseline"
        if not head or head[0] != rid or active >= policy["max_concurrency"]:
            return
        self.control.hold_unreviewed_profiles(db, sid)
        member = self.member(db, sid, lane, policy, allowed, output_limit)
        if not member:
            if lane == "canary" and not db.execute(
                    "SELECT 1 FROM serving_members WHERE service_id=? AND role='canary' AND phase='ready'", (sid,)).fetchone():
                lane, member = "baseline", self.member(db, sid, "baseline", policy, allowed, output_limit)
            if not member:
                return
        frozen = json.loads(member["snapshot"])
        if route is not None and (lane != "baseline" or member["role"] != "baseline" or member["task_id"] != route["task_id"]):
            db.execute("UPDATE serving_requests SET status='rejected',reason='service_changed',ended=? WHERE service_id=? AND request_id=?",
                       (time.time(), sid, rid))
            return
        target = {key: frozen[key] for key in ("machine_id", "candidate_id", "digest", "launch_id", "test_id")}
        if "gpu_ids" in frozen:
            target["allocated_gpu_ids"] = frozen["gpu_ids"]
        if "allocated_nodes" in frozen:
            target.update(backend=frozen["backend"], allocated_nodes=frozen["allocated_nodes"], run_id=frozen["run_id"])
            if "pd_online_protocol" in frozen:
                target["pd_online_protocol"] = frozen["pd_online_protocol"]
        evidence = {"deployment": target}
        if route is not None:
            evidence.update(comparison_id=route["comparison_id"], comparison_step=route["step"])
            if route.get("batch"):
                evidence["comparison_batch"] = True
        if "allocated_nodes" in frozen:
            evidence["max_tokens"] = output_limit
        db.execute("UPDATE serving_requests SET status='running',attempt_id=?,task_id=?,lane=?,revision=?,started=?,evidence=? "
                   "WHERE service_id=? AND request_id=?", (uuid.uuid4().hex, member["task_id"], lane, group["revision"],
                                                           time.time(), json.dumps(evidence), sid, rid))
        return frozen

    def cancel(self, request, allowed):
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            self.control.authorize(db, request, allowed)
            row = self.lookup(db, request.service_id, request.request_id)
            if not row:
                raise ValueError("Unknown serving request")
            if row["status"] == "queued":
                db.execute("UPDATE serving_requests SET status='cancelled',ended=?,reason='owner_cancelled',cancel=1 "
                           "WHERE service_id=? AND request_id=?", (time.time(), request.service_id, request.request_id))
            elif row["status"] == "running":
                db.execute("UPDATE serving_requests SET cancel=1 WHERE service_id=? AND request_id=?",
                           (request.service_id, request.request_id))
            return self.receipt(self.lookup(db, request.service_id, request.request_id), db=db)

    @staticmethod
    def lookup(db, sid, rid):
        return db.execute("SELECT * FROM serving_requests WHERE service_id=? AND request_id=?", (sid, rid)).fetchone()

    def generate(self, request, allowed, *, route=None):
        sid, rid = request.service_id, request.request_id
        received = time.perf_counter()
        fingerprint = digest(request.model_dump())
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            group = self.control.group(db, sid)
            self.control.authorize(db, request, allowed)
            self.sweep(db, sid)
            old = self.lookup(db, sid, rid)
            if old:
                if old["fingerprint"] != fingerprint:
                    raise ValueError("Request ID already used for different generation inputs")
                return self.receipt(old, db=db)
            policy, stamp = json.loads(group["policy"]), time.time()
            deadline = stamp + request.timeout_seconds
            reason = None
            if group["lifecycle"] != "active":
                reason = "service_retiring"
            elif request.max_tokens > policy["max_output_tokens"] or len(request.prompt.encode()) > policy["max_input_bytes"]:
                reason = "request_budget"
            elif db.execute("SELECT count(*) FROM serving_requests WHERE service_id=? AND created>=? AND status!='rejected'",
                            (sid, stamp - 60)).fetchone()[0] >= policy["requests_per_minute"]:
                reason = "rate_limit"
            db.execute("INSERT INTO serving_requests(service_id,request_id,fingerprint,status,created,deadline,pid,process_start) "
                       "VALUES(?,?,?,'queued',?,?,?,?)", (sid, rid, fingerprint, stamp, deadline, os.getpid(), process_start_id(os.getpid())))
            row = self.lookup(db, sid, rid)
            frozen = None if reason else self.claim(db, row, group, allowed, request.max_tokens, route)
            if route is not None and not frozen and (current := self.lookup(db, sid, rid))["status"] != "queued":
                return self.receipt(current, db=db)
            if not reason and not frozen:
                pending = db.execute("SELECT count(*) FROM serving_requests WHERE service_id=? AND status='queued'", (sid,)).fetchone()[0]
                capacity = db.execute("SELECT max(json_extract(snapshot,'$.max_output_tokens')) FROM serving_members WHERE service_id=? "
                                      "AND role IN ('baseline','fallback','canary') AND phase='ready' AND (json_type(snapshot,'$.deadline') "
                                      "IS NULL OR json_extract(snapshot,'$.deadline')>?)", (sid, stamp)).fetchone()[0]
                if pending > policy["max_queue"]:
                    reason = "queue_full"
                elif capacity is None:
                    reason = "no_healthy_replica"
                elif capacity < request.max_tokens:
                    reason = "request_budget"
            if reason:
                db.execute("UPDATE serving_requests SET status='rejected',reason=?,ended=? WHERE service_id=? AND request_id=?",
                           (reason, stamp, sid, rid))
                return self.receipt(self.lookup(db, sid, rid), db=db)
        while not frozen:
            time.sleep(min(.06, max(.005, deadline - time.time())))
            with self.store.db() as db:
                db.execute("BEGIN IMMEDIATE")
                self.sweep(db, sid)
                row = self.lookup(db, sid, rid)
                if row["status"] != "queued":
                    return self.receipt(row, db=db)
                frozen = self.claim(db, row, self.control.group(db, sid), allowed, request.max_tokens, route)
        return self.execute(request, frozen, deadline, received)

    def execute(self, request, frozen, deadline, received):
        sid, rid = request.service_id, request.request_id
        replicas = self.control.replicas
        distributed = distributed_target(frozen)
        domain = "ray" if frozen.get("backend") == "vllm_ray_cuda_v1" else "pd"
        deadline = min(deadline, frozen.get("deadline", deadline))
        with self.store.db() as db:
            row = self.lookup(db, sid, rid)
            attempt, evidence = row["attempt_id"], json.loads(row["evidence"])
        text, status, reason, quarantine = "", "failed", "replica_unavailable", True
        last_check = 0
        first_content_ns = None

        def interrupted():
            nonlocal last_check, reason
            with self.store.db() as db:
                row = self.lookup(db, sid, rid)
            if row["cancel"] or row["status"] != "running":
                return True
            if time.monotonic() - last_check >= 1:
                try:
                    replicas.authority(frozen)
                except ValueError:
                    reason = "authorization_changed"
                    return True
                last_check = time.monotonic()
            return False

        def progress(sample):
            nonlocal first_content_ns
            if (evidence.get("comparison_id") and first_content_ns is None and type(sample.get("output_chars")) is int
                    and sample["output_chars"] > 0):
                first_content_ns = time.perf_counter_ns()
            evidence.update(sample)
            with self.store.db() as db:
                db.execute("UPDATE serving_requests SET evidence=? WHERE service_id=? AND request_id=? AND status='running'",
                           (json.dumps(evidence), sid, rid))

        try:
            with replicas.engine(frozen, verify_pd=False) as engine:
                if distributed:
                    reason = "stream_interrupted"
                    if evidence.get("comparison_batch"):
                        evidence["host_forward_started_ns"] = time.perf_counter_ns()
                    text, sample = engine.generate(request, attempt, deadline, interrupted, progress, received)
                    evidence[domain + "_attempt_settled"] = True
                else:
                    reason = "acceptance_denied"
                    profile = replicas.accepted_chat(frozen, engine)
                    reason = "stream_interrupted"
                    if evidence.get("comparison_batch"):
                        evidence["host_forward_started_ns"] = time.perf_counter_ns()
                    text, sample = serving_transport.generate(engine.endpoint(), request, attempt, deadline, interrupted,
                                                             progress, received, engine.candidate["serving"], profile)
                if evidence.get("comparison_batch"):
                    evidence["host_forward_finished_ns"] = time.perf_counter_ns()
                evidence.update(sample)
                reason = "identity_changed"
                if not distributed:
                    replicas.identity(engine, frozen)
                evidence["identity_after_stream"] = True
                reason = "authorization_changed"
                replicas.authority(frozen)
                status, reason, quarantine = "succeeded", None, False
        except (ValueError, OSError, RuntimeError, LookupError, TypeError):
            pass
        except Exception:
            reason = "transport_error"
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = self.lookup(db, sid, rid)
            if row["cancel"] or time.time() >= deadline:
                status = "cancelled" if row["cancel"] else "expired"
                reason, quarantine = ("owner_cancelled" if row["cancel"] else "deadline"), False
            uncertain = distributed and evidence.get(domain + "_dispatch_intent") and not evidence.get(domain + "_attempt_settled")
            if uncertain and status == "failed":
                status = "unknown"
            quality = None if request.expected_output is None else int(status == "succeeded" and text == request.expected_output)
            if evidence.get("comparison_id"):
                evidence["host_first_content_ns"] = first_content_ns
            db.execute("UPDATE serving_requests SET status=?,reason=?,ended=?,quality=?,evidence=? "
                       "WHERE service_id=? AND request_id=? AND status='running'",
                       (status, reason, time.time(), quality, json.dumps(evidence), sid, rid))
            if quarantine or uncertain:
                db.execute("UPDATE serving_members SET phase=?,reason=? WHERE service_id=? AND task_id=? "
                           "AND (phase='ready' OR (phase='unhealthy' AND ?)) AND json(snapshot)=json(?)",
                           ("uncertain" if uncertain else "unhealthy", reason, sid, frozen["task_id"], bool(uncertain), json.dumps(frozen)))
            elif status == "succeeded" and not distributed and "chat_generation" not in frozen:
                db.execute("UPDATE serving_members SET snapshot=? WHERE service_id=? AND task_id=? AND phase='ready' AND json(snapshot)=json(?)",
                           (json.dumps({**frozen, "chat_generation": profile}), sid, frozen["task_id"], json.dumps(frozen)))
            result = self.receipt(self.lookup(db, sid, rid))
        if "pd_transfer" in evidence and evidence.get("pd_dispatch_intent") and time.time() < deadline:
            from .serving_pd import archive_online_transfer

            try:
                proof = engine.collect_transfer(sid, rid, attempt, deadline)
                with self.store.db() as db:
                    db.execute("BEGIN IMMEDIATE")
                    index = archive_online_transfer(db, engine.task, sid, rid, attempt, proof)
                    db.execute("UPDATE serving_requests SET evidence=json_set(evidence,'$.pd_transfer',json(?)) "
                               "WHERE service_id=? AND request_id=? AND attempt_id=?", (json.dumps(index), sid, rid, attempt))
                    result = self.receipt(self.lookup(db, sid, rid))
            except (LookupError, OSError, RuntimeError, TypeError, ValueError, sqlite3.Error):
                pass
        if result["status"] == "succeeded":
            result["text"] = text
        return result
