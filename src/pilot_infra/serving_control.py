import json
import time
from typing import Annotated

import httpx
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .serving_replicas import ServingReplicas
from .serving_requests import ServingRequests, metrics
from .store import digest

ServiceID = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")]
TaskID = Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]
RequestID = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]{1,100}$")]


class Contract(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", allow_inf_nan=False)


class Policy(Contract):
    max_concurrency: int = Field(4, ge=1, le=128)
    per_replica: int = Field(2, ge=1, le=32)
    max_queue: int = Field(16, ge=0, le=512)
    requests_per_minute: int = Field(120, ge=1, le=10000)
    max_input_bytes: int = Field(8192, ge=1, le=65536)
    max_output_tokens: int = Field(256, ge=1, le=1024)
    max_replicas: int = Field(8, ge=1, le=32)
    max_gpus: int = Field(16, ge=1, le=256)
    queue_threshold: int = Field(2, ge=1, le=512)
    cooldown_seconds: int = Field(60, ge=1, le=86400)
    idle_seconds: int = Field(300, ge=1, le=86400)
    metrics_window_seconds: int = Field(3600, ge=60, le=86400)


class ServingQuery(Contract):
    service_id: ServiceID | None = None
    request_id: RequestID | None = None

    @model_validator(mode="after")
    def receipt_service(self):
        if self.request_id and not self.service_id:
            raise ValueError("Looking up a request requires its service_id")
        return self


class View(ServingQuery):
    task_id: TaskID | None = None


class Target(Contract):
    service_id: ServiceID


class Create(Target):
    task_id: TaskID
    policy: Policy = Field(default_factory=Policy)


class Change(Target):
    expected_revision: int = Field(ge=1)
    request_id: RequestID


class Scale(Change):
    task_ids: list[TaskID] = Field(min_length=1, max_length=32)
    standby_task_ids: list[TaskID] = Field(default_factory=list, max_length=32)

    @model_validator(mode="after")
    def unique_tasks(self):
        task_ids = self.task_ids + self.standby_task_ids
        if len(task_ids) != len(set(task_ids)):
            raise ValueError("Replica tasks must be distinct")
        return self


class Release(Change):
    candidate_task_id: TaskID
    steps: list[Annotated[int, Field(ge=1, le=100)]] = Field(default_factory=lambda: [10, 50, 100], min_length=2, max_length=8)
    min_samples: int = Field(8, ge=1, le=10000)
    max_error_rate: float = Field(.02, ge=0, le=1)
    max_p95_ms: float | None = Field(None, gt=0, le=600000)
    max_ttft_p95_ms: float | None = Field(None, gt=0, le=600000)
    min_quality_rate: float | None = Field(None, ge=0, le=1)
    rollback_seconds: int = Field(300, ge=1, le=86400)

    @model_validator(mode="after")
    def increasing_steps(self):
        if self.steps != sorted(set(self.steps)) or self.steps[-1] != 100:
            raise ValueError("Release steps must increase to 100 percent")
        return self


class Generate(Target):
    request_id: RequestID
    prompt: str = Field(min_length=1, max_length=65536)
    expected_output: str | None = Field(None, min_length=1, max_length=65536)
    max_tokens: int = Field(32, ge=1, le=1024)
    timeout_seconds: float = Field(30, gt=0, le=300)


class Cancel(Target):
    request_id: RequestID


class ServingControl:
    contracts = {"list": View, "view": View, "create": Create, "scale": Scale, "release": Release,
                 "rollback": Change, "retire": Change, "reconcile": Target, "generate": Generate, "cancel": Cancel}

    def __init__(self, infra):
        self.infra, self.replicas = infra, ServingReplicas(infra)
        self.requests = ServingRequests(self)
        with infra.store.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS serving_services(service_id TEXT PRIMARY KEY, origin TEXT NOT NULL,
                    revision INTEGER NOT NULL, policy TEXT NOT NULL, release TEXT NOT NULL, last_scale REAL NOT NULL,
                    created REAL NOT NULL, definition TEXT NOT NULL, desired TEXT NOT NULL, lifecycle TEXT NOT NULL DEFAULT 'active');
                CREATE TABLE IF NOT EXISTS serving_members(service_id TEXT NOT NULL, task_id TEXT NOT NULL,
                    snapshot TEXT NOT NULL, role TEXT NOT NULL, phase TEXT NOT NULL, job_id TEXT, reason TEXT,
                    activated REAL, stopped REAL, elastic INTEGER NOT NULL DEFAULT 0, gpu_seconds REAL NOT NULL DEFAULT 0,
                    PRIMARY KEY(service_id,task_id));
                CREATE UNIQUE INDEX IF NOT EXISTS serving_task_owner ON serving_members(task_id) WHERE phase!='released';
                CREATE TABLE IF NOT EXISTS serving_commands(service_id TEXT, request_id TEXT, fingerprint TEXT NOT NULL,
                    PRIMARY KEY(service_id,request_id));
                CREATE TABLE IF NOT EXISTS serving_changes(service_id TEXT, revision INTEGER, changed REAL NOT NULL,
                    action TEXT NOT NULL, detail TEXT NOT NULL, PRIMARY KEY(service_id,revision));
                CREATE TABLE IF NOT EXISTS serving_requests(service_id TEXT, request_id TEXT, fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL, created REAL NOT NULL, deadline REAL NOT NULL, pid INTEGER NOT NULL, process_start TEXT,
                    attempt_id TEXT UNIQUE, task_id TEXT, lane TEXT, revision INTEGER, started REAL, ended REAL, reason TEXT,
                    cancel INTEGER NOT NULL DEFAULT 0, quality INTEGER, evidence TEXT NOT NULL DEFAULT '{}',
                    PRIMARY KEY(service_id,request_id));
                CREATE INDEX IF NOT EXISTS serving_request_capacity ON serving_requests(service_id,status,task_id);
                CREATE INDEX IF NOT EXISTS serving_request_window ON serving_requests(service_id,created);
                CREATE INDEX IF NOT EXISTS serving_request_stage ON serving_requests(service_id,revision,lane);
            """)
            db.execute("BEGIN IMMEDIATE")
            for table, name, definition in (("serving_services", "desired", "TEXT NOT NULL DEFAULT '[]'"),
                                            ("serving_services", "lifecycle", "TEXT NOT NULL DEFAULT 'active'"),
                                            ("serving_members", "gpu_seconds", "REAL NOT NULL DEFAULT 0")):
                if name not in {row["name"] for row in db.execute("PRAGMA table_info(" + table + ")")}:
                    db.execute("ALTER TABLE " + table + " ADD COLUMN " + name + " " + definition)
                    if name == "desired":
                        db.execute("UPDATE serving_services SET desired=json_array(origin)")

    def validate(self, action, args):
        if action not in self.contracts:
            raise ValueError("Unknown serving operation")
        return self.contracts[action].model_validate(args)

    @staticmethod
    def group(db, sid):
        row = db.execute("SELECT * FROM serving_services WHERE service_id=?", (sid,)).fetchone()
        if not row:
            raise ValueError("Unknown serving service")
        return row

    @staticmethod
    def members(db, sid):
        return db.execute("SELECT * FROM serving_members WHERE service_id=? ORDER BY rowid", (sid,)).fetchall()

    def scope(self, action, args):
        request = self.validate(action, args)
        if action in {"list", "view"} and request.task_id:
            return [request.task_id]
        with self.infra.store.db() as db:
            if action in {"list", "view"} and request.service_id:
                return sorted(m["task_id"] for m in self.members(db, request.service_id))
            return sorted(self.targets(db, request))

    def maintenance_candidates(self):
        with self.infra.store.db() as db:
            return [r[0] for r in db.execute("""
                SELECT s.service_id FROM serving_services s
                WHERE s.lifecycle='retiring' OR json_extract(s.release,'$.state') IN ('active','retained')
                OR EXISTS(SELECT 1 FROM serving_members m WHERE m.service_id=s.service_id
                          AND m.phase!='released' AND (m.phase!='ready' OR m.role!='baseline' OR m.elastic=1))
                OR EXISTS(SELECT 1 FROM serving_requests r WHERE r.service_id=s.service_id AND r.status IN ('queued','running'))
                ORDER BY s.created
            """)]

    def targets(self, db, request):
        ids = {t for t in (getattr(request, "task_id", None), getattr(request, "candidate_task_id", None))
               if t}
        ids.update(getattr(request, "task_ids", []))
        ids.update(getattr(request, "standby_task_ids", []))
        if request.service_id:
            ids.update(m["task_id"] for m in self.members(db, request.service_id) if m["phase"] != "released")
            if not ids:
                row = db.execute("SELECT origin FROM serving_services WHERE service_id=?", (request.service_id,)).fetchone()
                if row:
                    ids.add(row["origin"])
        return ids

    def authorize(self, db, request, allowed):
        if allowed is not None and not self.targets(db, request).issubset(allowed):
            raise ValueError("Serving task scope changed; review the current service")

    def call(self, action, args, *, allowed_tasks=None):
        request = self.validate(action, args)
        if action in {"list", "view"}:
            return self.view(request, single=action == "view" and not request.task_id)
        if action == "generate":
            return self.requests.generate(request, allowed_tasks)
        if action == "cancel":
            return self.requests.cancel(request, allowed_tasks)
        if action == "reconcile":
            return self.reconcile(request, allowed_tasks)
        if action == "create":
            self.create(request, allowed_tasks)
        else:
            self.change(action, request, allowed_tasks)
        return self.view(View(service_id=request.service_id), single=True)

    def view(self, request, *, single):
        with self.infra.store.db() as db:
            db.execute("BEGIN")
            if single and not request.service_id:
                raise ValueError("A service_id or task_id is required")
            query, args = "SELECT * FROM serving_services s WHERE 1=1", []
            if request.service_id:
                query += " AND s.service_id=?"
                args.append(request.service_id)
            if request.task_id:
                query += " AND EXISTS(SELECT 1 FROM serving_members m WHERE m.service_id=s.service_id AND m.task_id=?)"
                args.append(request.task_id)
            groups = db.execute(query + " ORDER BY s.created DESC", args).fetchall()
            views = []
            for group in groups:
                sid = group["service_id"]
                if request.request_id:
                    row = self.requests.lookup(db, sid, request.request_id)
                    visible = row is not None and (not request.task_id or row["task_id"] == request.task_id)
                    views.append({"service_id": sid, "receipt": self.requests.receipt(row) if visible else None})
                    continue
                members = [m for m in self.members(db, sid) if not request.task_id or m["task_id"] == request.task_id]
                release = json.loads(group["release"])
                policy = json.loads(group["policy"])
                since = time.time() - policy.get("metrics_window_seconds", 3600)
                view = {"service_id": sid, "revision": group["revision"], "lifecycle": group["lifecycle"],
                        "members": [{**{k: m[k] for k in ("task_id", "role", "phase", "job_id", "reason")},
                                     "candidate_id": json.loads(m["snapshot"])["candidate_id"],
                                     "max_output_tokens": json.loads(m["snapshot"])["max_output_tokens"],
                                     "gpu_seconds": round(m["gpu_seconds"] + (max(0, time.time() - m["activated"])
                                                          * json.loads(m["snapshot"])["gpus"] if m["activated"] else 0), 2)}
                                    for m in members],
                        "metrics": metrics(db, sid, task_id=request.task_id, since=since),
                        "alerts_since": since, "alerts": self.requests.alerts(db, sid, request.task_id, since)}
                if request.task_id:
                    view["release"] = {k: release[k] for k in ("state", "percent") if k in release}
                else:
                    history = db.execute("SELECT revision,changed,action,detail FROM serving_changes WHERE service_id=? "
                                         "ORDER BY revision DESC LIMIT 20", (sid,)).fetchall()
                    recent = db.execute("SELECT * FROM serving_requests WHERE service_id=? ORDER BY rowid DESC LIMIT 20",
                                        (sid,)).fetchall()
                    configured = json.loads(group["desired"])
                    view.update(policy=policy, release=release, desired_task_ids=configured,
                                desired_replicas=len(configured) + sum(1 for m in members if m["elastic"] and m["role"] == "baseline"),
                                ready_replicas=sum(1 for m in members if m["role"] in {"baseline", "canary", "fallback"} and m["phase"] == "ready"),
                                history=[{**dict(r), "detail": json.loads(r["detail"])} for r in history],
                                recent_requests=[self.requests.receipt(r) for r in recent])
                views.append(view)
            if single and not views:
                raise ValueError("Unknown serving service")
            return views[0] if single else {"services": views}

    @staticmethod
    def record(db, sid, action, detail):
        db.execute("UPDATE serving_services SET revision=revision+1 WHERE service_id=?", (sid,))
        db.execute("INSERT INTO serving_changes SELECT service_id,revision,?,?,? FROM serving_services WHERE service_id=?",
                   (time.time(), action, json.dumps(detail), sid))

    @staticmethod
    def attach(db, sid, frozen, role, *, elastic=0):
        ready = bool(frozen.get("test_id"))
        task = db.execute("SELECT state FROM tasks WHERE id=?", (frozen["task_id"],)).fetchone()
        state = json.loads(task["state"])
        if (state.get("active_job") or db.execute("SELECT 1 FROM operations WHERE task_id=? AND status IN ('running','submitted','unknown')",
                                                  (frozen["task_id"],)).fetchone()
                or state.get("service_candidate") != (frozen["candidate_id"] if ready else None)):
            raise ValueError("Deployment changed before attachment")
        if ready:
            change = db.execute("SELECT id FROM operations WHERE task_id=? AND action IN ('launch','rollback','stop') "
                                "AND json_extract(data,'$.dispatch_state') IS NOT 'not_started' ORDER BY rowid DESC LIMIT 1",
                                (frozen["task_id"],)).fetchone()
            accepted = state.get("experiments") or []
            if not change or change[0] != frozen["launch_id"] or not accepted or accepted[-1].get("job_id") != frozen["test_id"]:
                raise ValueError("Launch or acceptance changed before attachment")
        prior = db.execute("SELECT service_id,phase FROM serving_members WHERE task_id=? AND phase!='released'",
                           (frozen["task_id"],)).fetchone()
        if prior and prior["service_id"] != sid:
            raise ValueError("Deployment already belongs to another serving service")
        db.execute("INSERT INTO serving_members(service_id,task_id,snapshot,role,phase,activated,elastic) "
                   "VALUES(?,?,?,?,?,?,?) ON CONFLICT(service_id,task_id) DO UPDATE SET snapshot=excluded.snapshot,"
                   "role=excluded.role,phase=excluded.phase,job_id=NULL,reason=NULL,activated=excluded.activated,"
                   "stopped=NULL,elastic=excluded.elastic",
                   (sid, frozen["task_id"], json.dumps(frozen), role, "ready" if ready else "cold",
                    time.time() if ready else None, elastic))

    def create(self, request, allowed):
        sid, definition = request.service_id, digest(request.model_dump())
        with self.infra.store.db() as db:
            old = db.execute("SELECT definition FROM serving_services WHERE service_id=?", (sid,)).fetchone()
            if old and old[0] == definition:
                self.authorize(db, request, allowed)
                return
        frozen = self.replicas.freeze(request.task_id)
        if frozen["gpus"] > request.policy.max_gpus:
            raise ValueError("Baseline exceeds the service GPU budget")
        with self.infra.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            self.authorize(db, request, allowed)
            row = db.execute("SELECT definition FROM serving_services WHERE service_id=?", (sid,)).fetchone()
            if row:
                if row[0] != definition:
                    raise ValueError("Service ID already bound to another definition")
                return
            stamp = time.time()
            db.execute("INSERT INTO serving_services(service_id,origin,revision,policy,release,last_scale,created,definition,desired) "
                       "VALUES(?,?,0,?,'{}',?,?,?,?)",
                       (sid, request.task_id, request.policy.model_dump_json(), stamp, stamp, definition, json.dumps([request.task_id])))
            self.attach(db, sid, frozen, "baseline")
            self.record(db, sid, "create", {"task_id": request.task_id})

    def change(self, action, request, allowed):
        fields = request.model_dump()
        if fields.get("max_ttft_p95_ms") is None:
            fields.pop("max_ttft_p95_ms", None)
        sid, fingerprint = request.service_id, digest([action, fields])

        def current(db):
            self.authorize(db, request, allowed)
            group = self.group(db, sid)
            old = db.execute("SELECT fingerprint FROM serving_commands WHERE service_id=? AND request_id=?",
                             (sid, request.request_id)).fetchone()
            if old:
                if old[0] != fingerprint:
                    raise ValueError("Serving control request ID conflict")
                return None
            if group["revision"] != request.expected_revision:
                raise ValueError("Serving revision conflict; reload current service")
            if group["lifecycle"] != "active":
                raise ValueError("Serving service has already entered retirement")
            return group

        with self.infra.store.db() as db:
            if not current(db):
                return
            existing = {m["task_id"]: m for m in self.members(db, sid) if m["phase"] != "released"}
        newcomers = {}
        if action == "scale":
            for tid in request.task_ids + request.standby_task_ids:
                if tid not in existing:
                    newcomers[tid] = self.replicas.freeze(tid, allow_cold=True)
        elif action == "release":
            if request.candidate_task_id in existing:
                raise ValueError("Release requires a distinct accepted deployment")
            newcomers[request.candidate_task_id] = self.replicas.freeze(request.candidate_task_id)
        with self.infra.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            group = current(db)
            if not group:
                return
            members = [m for m in self.members(db, sid) if m["phase"] != "released"]
            policy, release = json.loads(group["policy"]), json.loads(group["release"])
            origin = json.loads(members[0]["snapshot"]) if members else {}
            if any(snapshot["model"] != origin.get("model") for snapshot in newcomers.values()):
                raise ValueError("Replicas must serve the same immutable model weights")
            if action == "retire":
                stamp = time.time()
                if release.get("state") in {"active","retained"}:
                    release.update(state="retired", percent=0)
                db.execute("UPDATE serving_services SET lifecycle='retiring',desired='[]',release=? WHERE service_id=?", (json.dumps(release), sid))
                db.execute("UPDATE serving_members SET role='drain',elastic=0 WHERE service_id=? AND phase!='released'", (sid,))
                db.execute("UPDATE serving_requests SET status='rejected',reason='service_retiring',ended=? "
                           "WHERE service_id=? AND status='queued'", (stamp, sid))
            elif action == "rollback":
                self.rollback(db, sid, release, "owner_rollback")
            else:
                if release.get("state") in {"active", "retained"}:
                    raise ValueError("A release is still active or within its rollback window")
                if action == "scale" and not set(request.task_ids + request.standby_task_ids).issubset(
                    {m["task_id"] for m in members} | set(newcomers)
                ):
                    raise ValueError("Replica membership changed during review; retry")
                counted = [json.loads(m["snapshot"]) for m in members if m["role"] != "standby" or m["phase"] != "cold"
                           or action == "scale" and m["task_id"] in request.task_ids]
                counted += [s for tid, s in newcomers.items() if action == "release" or tid in request.task_ids or s.get("test_id")]
                if len(counted) > policy["max_replicas"] or sum(s["gpus"] for s in counted) > policy["max_gpus"]:
                    raise ValueError("Replicas exceed the service budget including surge capacity")
                if action == "release":
                    if not any(m["role"] == "baseline" and m["phase"] == "ready" for m in members):
                        raise ValueError("Release requires a healthy original baseline")
                    tid = request.candidate_task_id
                    self.attach(db, sid, newcomers[tid], "canary")
                    release = {**request.model_dump(exclude={"service_id", "expected_revision", "request_id"}),
                               "baseline_task_ids": json.loads(group["desired"]),
                               "state": "active", "index": 0, "percent": request.steps[0], "since": time.time(), "windows": []}
                    db.execute("UPDATE serving_services SET release=? WHERE service_id=?", (json.dumps(release), sid))
                else:
                    roles = {**dict.fromkeys(request.standby_task_ids, "standby"), **dict.fromkeys(request.task_ids, "baseline")}
                    for m in members:
                        role = roles.get(m["task_id"], "fallback" if m["role"] == "baseline" else "drain")
                        if role in {"baseline", "standby"} and m["phase"] not in {"ready", "cold"}:
                            raise ValueError("Replica has an unsettled operation or needs recovery")
                        if role == "standby" and m["phase"] == "ready":
                            raise ValueError("A standby must be a stopped frozen deployment")
                        db.execute("UPDATE serving_members SET role=?,elastic=0 WHERE service_id=? AND task_id=?",
                                   (role, sid, m["task_id"]))
                    for tid, frozen in newcomers.items():
                        if roles[tid] == "standby" and frozen.get("test_id"):
                            raise ValueError("A standby must be a stopped frozen deployment")
                        self.attach(db, sid, frozen, roles[tid])
                    db.execute("UPDATE serving_services SET last_scale=?,desired=? WHERE service_id=?",
                               (time.time(), json.dumps(request.task_ids), sid))
            db.execute("INSERT INTO serving_commands VALUES(?,?,?)", (sid, request.request_id, fingerprint))
            self.record(db, sid, action, {**request.model_dump(exclude={"expected_revision", "service_id"}),
                                         "previous_desired_task_ids": json.loads(group["desired"])})

    @staticmethod
    def rollback(db, sid, release, reason):
        if release.get("state") not in {"active", "retained"}:
            raise ValueError("No release is eligible for rollback")
        if reason == "owner_rollback" and release["state"] == "retained" and time.time() >= release["retain_until"]:
            raise ValueError("Rollback retention window expired")
        baseline_role = "reserve" if release["state"] == "retained" else "baseline"
        if not db.execute("SELECT 1 FROM serving_members WHERE service_id=? AND role=? AND phase='ready'",
                          (sid, baseline_role)).fetchone():
            raise ValueError("Original baseline requires verified recovery")
        db.execute("UPDATE serving_members SET role='baseline' WHERE service_id=? AND role='reserve'", (sid,))
        db.execute("UPDATE serving_members SET role='drain' WHERE service_id=? AND task_id=?", (sid, release["candidate_task_id"]))
        release.update(state="rolled_back", percent=0, reason=reason, rolled_back_at=time.time())
        db.execute("UPDATE serving_services SET release=?,desired=? WHERE service_id=?",
                   (json.dumps(release), json.dumps(release["baseline_task_ids"]), sid))

    def release_step(self, db, group):
        sid, release = group["service_id"], json.loads(group["release"])
        if release.get("state") not in {"active", "retained"}:
            return
        candidate = db.execute("SELECT phase FROM serving_members WHERE service_id=? AND task_id=?",
                               (sid, release["candidate_task_id"])).fetchone()
        if candidate["phase"] != "ready" or release.get("rollback_pending"):
            self.gated_rollback(db, sid, release, release.get("rollback_pending") or "candidate_unhealthy")
            return
        if release["state"] != "active":
            stamp = time.time()
            until = release["retain_until"]
            observation = metrics(db, sid, revision=group["revision"], task_id=release["candidate_task_id"], started_through=until)
            failures = self.failed_gates(release, observation)
            if not failures:
                if stamp < until or observation["counts"].get("running"):
                    return
                failures = self.sample_shortfalls(release, observation)
            release["windows"].append({"since": release["since"], "until": min(stamp, until), "evaluated_at": stamp,
                                       "revision": group["revision"], "percent": 100, "candidate": observation})
            if failures:
                self.gated_rollback(db, sid, release, ",".join(failures))
            else:
                db.execute("UPDATE serving_members SET role='drain' WHERE service_id=? AND role='reserve'", (sid,))
                release["state"] = "completed"
                db.execute("UPDATE serving_services SET release=? WHERE service_id=?", (json.dumps(release), sid))
                self.record(db, sid, "retention_ended", {})
            return
        cutoff = release.get("window_cutoff", {})
        window = {lane: metrics(db, sid, revision=group["revision"], lane=lane, through_rowid=cutoff.get("last_rowid"),
                                started_through=cutoff.get("closed_at"))
                  for lane in ("baseline", "canary")}
        failures = self.failed_gates(release, window["canary"])
        if not failures and any(self.sample_shortfalls(release, v) for v in window.values()):
            return
        if not failures and any(v["counts"].get("running") for v in window.values()):
            if not cutoff:
                last = db.execute("SELECT max(rowid) FROM serving_requests WHERE service_id=? AND revision=?",
                                  (sid, group["revision"])).fetchone()[0]
                release["window_cutoff"] = {"last_rowid": last, "closed_at": time.time()}
                db.execute("UPDATE serving_services SET release=? WHERE service_id=?", (json.dumps(release), sid))
            return
        stamp = time.time()
        release.pop("window_cutoff", None)
        release["windows"].append({"since": release["since"], "until": cutoff.get("closed_at", stamp), "evaluated_at": stamp,
                                   "revision": group["revision"], "percent": release["percent"], **window})
        if failures:
            self.gated_rollback(db, sid, release, ",".join(failures))
            return
        release["index"] += 1
        release.update(percent=release["steps"][release["index"]], since=time.time())
        if release["percent"] == 100:
            db.execute("UPDATE serving_members SET role='reserve' WHERE service_id=? AND role='baseline'", (sid,))
            db.execute("UPDATE serving_members SET role='baseline' WHERE service_id=? AND role='canary'", (sid,))
            release.update(state="retained", retain_until=time.time() + release["rollback_seconds"])
            db.execute("UPDATE serving_services SET desired=? WHERE service_id=?", (json.dumps([release["candidate_task_id"]]), sid))
        db.execute("UPDATE serving_services SET release=? WHERE service_id=?", (json.dumps(release), sid))
        self.record(db, sid, "advance_release", {"percent": release["percent"]})

    @staticmethod
    def sample_shortfalls(release, observation):
        minimum = release["min_samples"]
        missing = []
        if release.get("max_ttft_p95_ms") is not None and observation["router_ttft_samples"] < minimum:
            missing.append("ttft_sample_shortfall")
        if release["min_quality_rate"] is not None and observation["quality_samples"] < minimum:
            missing.append("quality_sample_shortfall")
        if not missing and observation["sample_count"] < minimum:
            missing.append("request_sample_shortfall")
        return missing

    @staticmethod
    def failed_gates(release, candidate):
        failures = []
        if candidate["sample_count"] < release["min_samples"]:
            return failures
        if candidate["error_rate"] > release["max_error_rate"]:
            failures.append("error_rate")
        if release["max_p95_ms"] is not None and candidate["p95_ms"] > release["max_p95_ms"]:
            failures.append("p95_ms")
        if (release.get("max_ttft_p95_ms") is not None and candidate["router_ttft_samples"] >= release["min_samples"]
                and candidate["router_ttft_p95_ms"] > release["max_ttft_p95_ms"]):
            failures.append("ttft_p95_ms")
        if (release["min_quality_rate"] is not None and candidate["quality_samples"] >= release["min_samples"]
                and candidate["quality_rate"] < release["min_quality_rate"]):
            failures.append("quality_rate")
        return failures

    def gated_rollback(self, db, sid, release, reason):
        role = "reserve" if release["state"] == "retained" else "baseline"
        available = db.execute("SELECT 1 FROM serving_members WHERE service_id=? AND role=? AND phase='ready'", (sid, role)).fetchone()
        if available:
            release.pop("rollback_pending", None)
            self.rollback(db, sid, release, reason)
            self.record(db, sid, "rollback", {"reason": reason})
        elif not release.get("rollback_pending"):
            release.update(rollback_pending=reason, percent=0)
            db.execute("UPDATE serving_services SET release=? WHERE service_id=?", (json.dumps(release), sid))
            self.record(db, sid, "rollback_waiting_for_baseline", {"reason": reason})

    def elastic_step(self, db, group):
        sid, policy = group["service_id"], json.loads(group["policy"])
        stamp = time.time()
        if stamp - group["last_scale"] < policy["cooldown_seconds"]:
            return
        if json.loads(group["release"]).get("state") in {"active", "retained"}:
            return
        members = [m for m in self.members(db, sid) if m["phase"] != "released"]
        if any(m["role"] != "standby" and m["phase"] != "ready" for m in members):
            return
        recent = db.execute("SELECT count(*) FROM serving_requests WHERE service_id=? AND (status='queued' OR "
                            "(reason='queue_full' AND created>?))", (sid, stamp - policy["cooldown_seconds"])).fetchone()[0]
        placed = [m for m in members if m["role"] != "standby"]
        if recent >= policy["queue_threshold"]:
            budget = policy["max_gpus"] - sum(json.loads(m["snapshot"])["gpus"] for m in placed)
            member = next((m for m in members if m["role"] == "standby" and m["phase"] == "cold"
                           and json.loads(m["snapshot"])["gpus"] <= budget), None)
            if not member or len(placed) >= policy["max_replicas"]:
                return
            role, action = "baseline", "elastic_expand"
        else:
            if db.execute("SELECT 1 FROM serving_requests WHERE service_id=? AND (status IN ('queued','running') OR "
                          "ended>?) LIMIT 1", (sid, stamp - policy["idle_seconds"])).fetchone():
                return
            member = next((m for m in reversed(placed) if m["elastic"] and m["role"] == "baseline"
                           and m["activated"] and stamp - m["activated"] >= policy["idle_seconds"]), None)
            if not member or len(placed) <= 1:
                return
            role, action = "drain", "elastic_drain"
        db.execute("UPDATE serving_members SET role=?,elastic=1 WHERE service_id=? AND task_id=?", (role, sid, member["task_id"]))
        db.execute("UPDATE serving_services SET last_scale=? WHERE service_id=?", (stamp, sid))
        self.record(db, sid, action, {"task_id": member["task_id"]})

    def update_member(self, member, *, phase, reason=None, snapshot=None):
        frozen = snapshot or json.loads(member["snapshot"])
        if phase == "released" and member["elastic"]:
            frozen = {k: v for k, v in frozen.items() if k not in {"launch_id", "test_id", "container_id", "started_at"}}
            phase, role = "cold", "standby"
        else:
            role = member["role"]
        with self.infra.store.db() as db:
            timestamp = time.time()
            ended = phase in {"cold", "released"}
            accrued = member["gpu_seconds"]
            if ended and member["activated"]:
                accrued += max(0, timestamp - member["activated"]) * frozen["gpus"]
            db.execute("UPDATE serving_members SET phase=?,role=?,reason=?,snapshot=?,job_id=NULL,"
                       "gpu_seconds=?,activated=CASE WHEN ? THEN NULL WHEN ? IS NOT NULL THEN coalesce(activated,?) ELSE activated END,"
                       "stopped=CASE WHEN ? IN ('cold','released') THEN ? ELSE NULL END "
                       "WHERE service_id=? AND task_id=? AND phase=? AND role=? AND job_id IS ? AND snapshot=?",
                       (phase, role, reason, json.dumps(frozen), accrued, ended, frozen.get("launch_id"), timestamp, phase, timestamp,
                        member["service_id"], member["task_id"], member["phase"], member["role"], member["job_id"], member["snapshot"]))

    def settle(self, member):
        phase, tid = member["phase"], member["task_id"]
        job = self.infra.store.operation(member["job_id"])
        if job["status"] in {"submitted", "running"}:
            data = job["data"]
            if self.infra.spawn_jobs and time.time() - data.get("submitted_epoch", time.time()) > 30:
                from repopilot.environment import process_running

                if not data.get("pid") or not process_running(data["pid"], data.get("worker_start_id")):
                    self.infra.store.reconcile_worker(job["id"], missing=True, expected_worker=(
                        job["status"], data.get("pid"), data.get("worker_start_id")))
            return
        if job["status"] == "unknown":
            return
        state = self.infra.store.get(tid)["state"]
        if phase == "stopping":
            if job["status"] == "completed" and not state.get("service_candidate"):
                self.update_member(member, phase="released")
            else:
                self.update_member(member, phase="uncertain", reason="stop_unconfirmed")
        elif phase == "launching":
            result = job["data"].get("result", {}).get("identity", {})
            if job["status"] == "completed" and result.get("passed") and result.get("container_id") and result.get("started_at"):
                frozen = {**json.loads(member["snapshot"]), "launch_id": job["id"], "container_id": result["container_id"],
                          "started_at": result["started_at"]}
                self.update_member(member, phase="untested", snapshot=frozen)
            elif not state.get("active_job") and not state.get("service_candidate"):
                self.update_member(member, phase="released", reason="cold_start_failed")
            else:
                self.update_member(member, phase="uncertain", reason="cold_start_unconfirmed")
        elif phase == "testing":
            try:
                if job["status"] != "completed":
                    raise ValueError("Tests failed")
                frozen = self.replicas.freeze(tid)
                if frozen["launch_id"] != json.loads(member["snapshot"])["launch_id"] or frozen["test_id"] != job["id"]:
                    raise ValueError("Cold acceptance belongs to another generation")
                self.update_member(member, phase="ready", snapshot=frozen)
            except (ValueError, RuntimeError, OSError):
                self.update_member(member, phase="cleanup", reason="acceptance_failed")

    def step(self, member):
        phase, role, sid = member["phase"], member["role"], member["service_id"]
        if member["job_id"]:
            self.settle(member)
            return
        if phase == "released" or role == "standby":
            return
        try:
            if role == "drain" or phase == "cleanup":
                if phase == "cold":
                    self.update_member(member, phase="released")
                else:
                    self.replicas.dispatch(sid, member, "stop")
            elif phase == "cold":
                self.replicas.dispatch(sid, member, "launch")
            elif phase == "untested":
                self.replicas.dispatch(sid, member, "test")
            elif phase in {"ready", "unhealthy"}:
                with self.replicas.engine(json.loads(member["snapshot"])) as engine:
                    with httpx.Client(trust_env=False, follow_redirects=False, timeout=3) as client:
                        with client.stream("GET", engine.endpoint().rstrip("/") + "/health") as response:
                            response.raise_for_status()
                if phase == "unhealthy" and member["reason"] == "health_check_failed":
                    self.update_member(member, phase="ready")
                elif phase == "unhealthy":
                    previous = json.loads(member["snapshot"])
                    frozen = self.replicas.freeze(member["task_id"])
                    if frozen["test_id"] != previous.get("test_id") and frozen["launch_id"] == previous.get("launch_id"):
                        self.update_member(member, phase="ready", snapshot=frozen)
        except (ValueError, OSError, RuntimeError, httpx.HTTPError):
            if role == "drain" or phase == "cleanup":
                self.update_member(member, phase="uncertain", reason="original_generation_unconfirmed")
            elif phase == "cold":
                self.update_member(member, phase="released", reason="cold_start_denied")
            elif phase == "untested":
                self.update_member(member, phase="cleanup", reason="acceptance_denied")
            elif phase == "ready":
                self.update_member(member, phase="unhealthy", reason="health_check_failed")

    def reconcile(self, request, allowed):
        sid = request.service_id
        with self.infra.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            self.authorize(db, request, allowed)
            self.group(db, sid)
            self.requests.sweep(db, sid)
            members = self.members(db, sid)
        for member in members:
            self.step(member)
        with self.infra.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            self.authorize(db, request, allowed)
            group = self.group(db, sid)
            if group["lifecycle"] != "active":
                if group["lifecycle"] == "retiring" and not db.execute(
                    "SELECT 1 FROM serving_members WHERE service_id=? AND phase!='released'", (sid,)
                ).fetchone():
                    db.execute("UPDATE serving_services SET lifecycle='retired' WHERE service_id=?", (sid,))
                    self.record(db, sid, "retired", {"cleanup_confirmed": True})
                db.commit()
                return self.view(View(service_id=sid), single=True)
            baseline = [m for m in self.members(db, sid) if m["role"] == "baseline" and m["phase"] != "released"]
            if set(json.loads(group["desired"])).issubset(m["task_id"] for m in baseline if m["phase"] == "ready"):
                db.execute("UPDATE serving_members SET role='drain' WHERE service_id=? AND role='fallback'", (sid,))
            elif not baseline:
                previous = [m["task_id"] for m in self.members(db, sid) if m["role"] == "fallback" and m["phase"] == "ready"]
                if previous:
                    db.execute("UPDATE serving_services SET desired=? WHERE service_id=?", (json.dumps(previous), sid))
                    db.execute("UPDATE serving_members SET role='baseline' WHERE service_id=? AND role='fallback' AND phase='ready'", (sid,))
                    self.record(db, sid, "scale_rollback", {"task_ids": previous})
            self.release_step(db, group)
            self.elastic_step(db, self.group(db, sid))
        return self.view(View(service_id=sid), single=True)
