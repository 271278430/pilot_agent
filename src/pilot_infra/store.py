"""Transactional business state; full conversations remain in official Sessions."""

import hashlib
import json
import os
import re
import sqlite3
import stat
import sys
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

from repopilot.environment import process_running, process_start_id
from repopilot.storage import atomic_json, now

from .contracts import DEFAULT_DEPLOYMENT_MEMORY_LIMIT, InfraPlan


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()


def read_private_archive(path, max_bytes=65536):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not 0 < info.st_size <= max_bytes:
        raise ValueError("Invalid local diagnostic file")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        if not os.path.samestat(info, os.fstat(stream.fileno())):
            raise ValueError("Local diagnostic file changed")
        data = stream.read(info.st_size + 1)
    if len(data) != info.st_size:
        raise ValueError("Local diagnostic file size changed")
    return data


class InfraStore:
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.base = self.root / "runs/pilot-infra"
        self.base.mkdir(parents=True, exist_ok=True)
        if self.base.is_symlink() or not self.base.resolve().is_relative_to(self.root):
            raise ValueError("Infra store escapes project")
        self.database = self.base / "infra.sqlite3"
        with self.db() as c:
            c.executescript("""
            CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY, request_id TEXT UNIQUE, plan TEXT, state TEXT, revision INTEGER, created TEXT);
            CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT, kind TEXT, data TEXT, created TEXT);
            CREATE TABLE IF NOT EXISTS bindings(session_id TEXT PRIMARY KEY, task_id TEXT, kind TEXT);
            CREATE TABLE IF NOT EXISTS controls(task_id TEXT, request_id TEXT, payload TEXT, PRIMARY KEY(task_id, request_id));
            CREATE TABLE IF NOT EXISTS operations(id TEXT PRIMARY KEY, task_id TEXT, action TEXT, status TEXT, data TEXT);
            CREATE TABLE IF NOT EXISTS deployment_decisions(id TEXT PRIMARY KEY, created TEXT NOT NULL, report TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS deployment_decision_shares(session_id TEXT NOT NULL, decision_id TEXT NOT NULL, PRIMARY KEY(session_id,decision_id));
            CREATE INDEX IF NOT EXISTS deployment_task_placement ON tasks(
                json_extract(plan,'$.machine_id'),json_extract(plan,'$.model_asset'),
                json_extract(plan,'$.image_asset'),json_extract(plan,'$.gpu_ids')
            ) WHERE json_valid(plan);
            CREATE INDEX IF NOT EXISTS deployment_task_operations ON operations(task_id)
                WHERE action IN ('launch','rollback','test');
            CREATE UNIQUE INDEX IF NOT EXISTS calibration_task_operation ON operations(task_id) WHERE action='calibrate';
            CREATE TABLE IF NOT EXISTS locks(resource TEXT PRIMARY KEY, task_id TEXT);
            CREATE TABLE IF NOT EXISTS gpu_reservations(task_id TEXT, resource TEXT, acquired REAL, released REAL);
            CREATE UNIQUE INDEX IF NOT EXISTS active_gpu_reservation ON gpu_reservations(resource) WHERE released IS NULL;
            CREATE INDEX IF NOT EXISTS task_gpu_reservations ON gpu_reservations(task_id);
            CREATE TRIGGER IF NOT EXISTS observe_gpu_acquire AFTER INSERT ON locks WHEN NEW.resource GLOB '*:gpu:[0-9]*'
            BEGIN
                INSERT INTO gpu_reservations VALUES(NEW.task_id, NEW.resource, (julianday('now')-2440587.5)*86400, NULL);
            END;
            CREATE TRIGGER IF NOT EXISTS observe_gpu_release AFTER DELETE ON locks WHEN OLD.resource GLOB '*:gpu:[0-9]*'
            BEGIN
                UPDATE gpu_reservations SET released=(julianday('now')-2440587.5)*86400
                WHERE task_id=OLD.task_id AND resource=OLD.resource AND released IS NULL;
            END;
            INSERT OR IGNORE INTO gpu_reservations
            SELECT task_id,resource,NULL,NULL FROM locks WHERE resource GLOB '*:gpu:[0-9]*';
            CREATE TABLE IF NOT EXISTS optimization_experiments(
                id TEXT PRIMARY KEY, task_id TEXT NOT NULL, request_id TEXT NOT NULL, config TEXT NOT NULL, state TEXT NOT NULL,
                UNIQUE(task_id,request_id)
            );
            """)

    @contextmanager
    def db(self):
        connection = sqlite3.connect(self.database, timeout=30)
        connection.row_factory = sqlite3.Row
        try:
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    @staticmethod
    def unsettled_rehearsal_tasks(db):
        """Return drafts whose trial still owns resources or lacks verified container removal."""
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pd_rehearsal_runs'").fetchone():
            return set()
        return {row[0] for row in db.execute(
            """SELECT DISTINCT r.task_id FROM pd_rehearsal_runs r
               WHERE json_type(r.receipt, '$.container_cleanup_confirmed') IS NOT 'true'
                  OR EXISTS (SELECT 1 FROM locks WHERE task_id = 'pd-rehearsal-' || r.id)""")}

    def require_available_assets(self, *identities):
        from .asset_service import AssetService
        from .resource_registry import ResourceRegistry

        if (self.root / ".local/resources/registry.sqlite3").is_file():
            with ResourceRegistry(self.root).db() as registry:
                for identity in set(identities):
                    AssetService.require_available_registration(registry, "asset", identity)

    def directory(self, task_id):
        if not re.fullmatch(r"[a-f0-9]{32}", task_id):
            raise ValueError("Invalid task identity")
        path = self.base / task_id
        if path.is_symlink() or not path.resolve().is_relative_to(self.base):
            raise ValueError("Task directory escape")
        return path

    def path(self, task_id, relative):
        part = Path(relative)
        if part.is_absolute() or ".." in part.parts or re.match(r"^[A-Za-z]:", str(relative)):
            raise ValueError("Task path escape")
        base = self.directory(task_id)
        path = base / part
        for ancestor in [path, *path.parents]:
            if ancestor == self.base:
                break
            if ancestor.is_symlink():
                raise ValueError("Task symlink denied")
        if not path.resolve().is_relative_to(base):
            raise ValueError("Task path escape")
        return path

    def get(self, task_id):
        self.directory(task_id)
        with self.db() as c:
            row = c.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if not row:
            raise ValueError("Unknown Infra task")
        return {
            "id": row["id"],
            "plan": json.loads(row["plan"]),
            "state": json.loads(row["state"]),
            "revision": row["revision"],
            "created": row["created"],
        }

    def list(self):
        with self.db() as c:
            ids = [r[0] for r in c.execute("SELECT id FROM tasks ORDER BY created DESC")]
        return [self.get(value) for value in ids]

    def create(self, request):
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            task_id = self.create_record(c, request)
        task = self.get(task_id)
        self.sync(task)
        return task

    def create_record(self, c, request):
        """Create under the caller's transaction, including resource activation."""
        payload = request.plan.model_dump()
        previous = c.execute(
            "SELECT id, plan FROM tasks WHERE request_id=?", (request.request_id,)
        ).fetchone()
        if previous:
            if json.loads(previous["plan"]) != payload:
                raise ValueError("Request ID reused with different plan")
            task_id = previous["id"]
        else:
            self.require_available_assets(payload["model_asset"], payload["image_asset"])
            task_id = uuid.uuid4().hex
            self.directory(task_id).mkdir(parents=True)
            state = {
                "status": "draft",
                "phase": "plan",
                "candidates": [],
                "experiments": [],
                "incidents": [],
                "hypotheses": [],
                "strategy": {"mode": "single", "reason": "默认单主控"},
                "strategy_history": [],
                "outcome": {},
                "repairs": 0,
                "active_job": None,
                "session_id": None,
                "budget_revision": 1,
                "max_tokens": payload["max_tokens"],
            }
            c.execute(
                "INSERT INTO tasks VALUES(?,?,?,?,?,?)",
                (task_id, request.request_id, json.dumps(payload), json.dumps(state), 1, now()),
            )
        return task_id

    def sync(self, task):
        # A caller may hold an older task snapshot. Serialize with database
        # writers and publish the current state, not that snapshot's budget.
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT state FROM tasks WHERE id=?", (task["id"],)).fetchone()
            if not row:
                raise ValueError("Unknown Infra task")
            state = json.loads(row[0])
            atomic_json(
                self.path(task["id"], "budget-policy.json"),
                {"max_tokens": state["max_tokens"], "revision": state["budget_revision"]},
            )

    def update(self, task_id, **values):
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT state FROM tasks WHERE id=?", (task_id,)).fetchone()
            if not row:
                raise ValueError("Unknown Infra task")
            state = {**json.loads(row[0]), **values}
            c.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), task_id))
        task = self.get(task_id)
        self.sync(task)
        return task

    def revise(self, task_id, request):
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            if not row:
                raise ValueError("Unknown task")
            payload = request.model_dump()
            old = c.execute(
                "SELECT payload FROM controls WHERE task_id=? AND request_id=?",
                (task_id, request.request_id),
            ).fetchone()
            if old:
                if json.loads(old[0]) != payload:
                    raise ValueError("Control ID reused with different payload")
            else:
                state = json.loads(row["state"])
                if row["revision"] != request.expected_revision:
                    raise ValueError("Plan revision conflict; reload current task")
                if state["status"] != "draft":
                    raise ValueError("Only an unstarted draft can be revised")
                self.require_available_assets(request.plan.model_asset, request.plan.image_asset)
                c.execute(
                    "UPDATE tasks SET plan=?, revision=revision+1 WHERE id=?",
                    (request.plan.model_dump_json(), task_id),
                )
                state.update(
                    max_tokens=request.plan.max_tokens, budget_revision=state["budget_revision"] + 1
                )
                c.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), task_id))
                c.execute(
                    "INSERT INTO controls VALUES(?,?,?)",
                    (task_id, request.request_id, json.dumps(payload)),
                )
        task = self.get(task_id)
        self.sync(task)
        return task

    def bind(self, session_id, task_id, kind="execution"):
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,120}", session_id):
            raise ValueError("Invalid official Session identity")
        self.get(task_id)
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            old = c.execute(
                "SELECT task_id FROM bindings WHERE session_id=?", (session_id,)
            ).fetchone()
            if old and old[0] != task_id:
                raise ValueError("Session already bound to another Infra task")
            row = c.execute("SELECT state FROM tasks WHERE id=?", (task_id,)).fetchone()
            state = json.loads(row[0])
            other = c.execute(
                "SELECT session_id FROM bindings WHERE task_id=? AND session_id<>?",
                (task_id, session_id),
            ).fetchone()
            if other or state.get("session_id") not in {None, session_id}:
                raise ValueError(
                    "Infra task already has a root Session; open that task or use a new request ID"
                )
            c.execute("INSERT OR IGNORE INTO bindings VALUES(?,?,?)", (session_id, task_id, kind))
            state["session_id"] = session_id
            c.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), task_id))

    def binding(self, session_id):
        with self.db() as c:
            row = c.execute(
                "SELECT task_id FROM bindings WHERE session_id=?", (session_id,)
            ).fetchone()
        return self.get(row[0]) if row else None

    def event(self, task_id, kind, data):
        with self.db() as c:
            c.execute(
                "INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                (task_id, kind, json.dumps(data, ensure_ascii=False), now()),
            )

    def events(self, task_id):
        with self.db() as c:
            return [
                {**dict(row), "data": json.loads(row["data"])}
                for row in c.execute(
                    "SELECT * FROM events WHERE task_id=? ORDER BY seq", (task_id,)
                )
            ]

    def acquire(self, task):
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            self.reserve_devices(c, task)

    @staticmethod
    def reserve_devices(db, task):
        for gpu in task["plan"]["gpu_ids"]:
            resource = f"{task['plan']['machine_id']}:gpu:{gpu}"
            row = db.execute("SELECT task_id FROM locks WHERE resource=?", (resource,)).fetchone()
            if row and row[0] != task["id"]:
                raise ValueError("GPU resource is owned by another Pilot task")
            db.execute("INSERT OR IGNORE INTO locks VALUES(?,?)", (resource, task["id"]))

    @staticmethod
    def online_member(db, task_id):
        return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='serving_members'").fetchone() and db.execute(
            "SELECT 1 FROM serving_members WHERE task_id=? AND phase!='released' LIMIT 1", (task_id,)).fetchone()

    def release(self, task_id):
        with self.db() as c:
            c.execute("DELETE FROM locks WHERE task_id=?", (task_id,))

    def claim(self, task_id, action, data, *, owner=None, optimization=None, cleanup=None):
        operation_id = uuid.uuid4().hex
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            if cleanup:
                previous, reason = cleanup
                changed = c.execute("""UPDATE tasks SET state=json_set(state,'$.authority_cleanup_job',?)
                    WHERE id=? AND json_extract(state,'$.active_job') IS NULL
                    AND json_extract(state,'$.authority_stop_reason')=?
                    AND json_extract(state,'$.service_candidate')=?
                    AND json_extract(state,'$.authority_cleanup_job') IS ?""",
                    (operation_id, task_id, reason, data["candidate_id"], previous))
                if not changed.rowcount:
                    return None
                c.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                          (task_id, "authority_cleanup_submitted", json.dumps({"job_id": operation_id, "reason": reason}), now()))
            if optimization:
                from .inference_optimization import bind_stage

                bind_stage(c, task_id, operation_id, action, data, optimization)
            pending = c.execute(
                "SELECT id FROM operations WHERE task_id=? AND status IN ('submitted','running','unknown')",
                (task_id,),
            ).fetchone()
            if pending:
                raise ValueError("Inspect the existing operation before another mutation")
            if owner:
                consumer = data["consumer_task_id"]
                rows = c.execute("SELECT id,state FROM tasks WHERE id IN (?,?)", (consumer, task_id)).fetchall()
                for row in rows:
                    state = json.loads(row["state"])
                    profiling = action == "test" and consumer == task_id and owner["plan"]["workload"].get("operator_profile")
                    if row["id"] == task_id and (action in {"launch", "rollback", "stop"} or optimization or profiling) and self.online_member(c, task_id):
                        if action != "stop" or not state.get("authority_stop_reason"):
                            raise ValueError("在线副本由服务控制器管理；请在独立候选部署上调优")
                    if state.get("active_job"):
                        raise ValueError("Existing job must settle before another operation")
                    if row["id"] == consumer and action != "stop" and state["status"] != "running":
                        raise ValueError("Start or resume this task before submitting a job")
                self.reserve_devices(c, owner)
                data = {**data, "submitted_epoch": time.time()}
                c.execute("UPDATE tasks SET state=json_set(state,'$.active_job',?) WHERE id IN (?,?)",
                          (operation_id, task_id, consumer))
                c.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                          (consumer, "job_submitted", json.dumps({"id": operation_id, "action": action, **data}), now()))
            c.execute(
                "INSERT INTO operations VALUES(?,?,?,?,?)",
                (operation_id, task_id, action, "submitted", json.dumps(data)),
            )
        return operation_id

    def operations(self, task_id):
        with self.db() as db:
            ids = [
                r[0]
                for r in db.execute(
                    "SELECT id FROM operations WHERE task_id=? ORDER BY rowid", (task_id,)
                )
            ]
        return [self.operation(i) for i in ids]

    @staticmethod
    def service_launch(db, task_id, candidate_id):
        row = db.execute(
            "SELECT id,action,status,data FROM operations WHERE task_id=? "
            "AND action IN ('launch','rollback','stop') AND json_extract(data,'$.dispatch_state') IS NOT 'not_started' "
            "ORDER BY rowid DESC LIMIT 1", (task_id,)
        ).fetchone()
        if not row or row["action"] != "launch" or row["status"] != "completed":
            return None
        data = json.loads(row["data"])
        identity = data.get("result", {}).get("identity") or {}
        if (data.get("consumer_task_id") == task_id and data.get("candidate_id") == candidate_id
                and identity.get("passed") is True and identity.get("container_id")):
            return row["id"]

    @staticmethod
    def owner_test_job(db, task_id, launch_id):
        return db.execute(
            "SELECT id,status FROM operations WHERE task_id=? AND action='test' "
            "AND json_extract(data,'$.owner_launch_job_id')=? AND json_extract(data,'$.dispatch_state') IS NOT 'not_started'",
            (task_id, launch_id),
        ).fetchone()

    @staticmethod
    def current_test_blocker(db, task_id, state, plan):
        if state["status"] != "paused" or time.time() >= state.get("deadline_epoch", 0):
            return "Current service requires a paused task with a valid deadline"
        if plan["workload"].get("operator_profile") and InfraStore.online_member(db, task_id):
            return "Use an independent deployment for service profiling"
        if state.get("active_job") or db.execute(
            "SELECT 1 FROM operations WHERE task_id=? AND status IN ('submitted','running','unknown')", (task_id,)
        ).fetchone():
            return "Existing job must settle before testing the current service"
        locks = {r[0] for r in db.execute("SELECT resource FROM locks WHERE task_id=?", (task_id,))}
        if not all(f"{plan['machine_id']}:gpu:{gpu}" in locks for gpu in plan["gpu_ids"]):
            return "Original deployment no longer owns all approved devices"

    def claim_current_test(self, task_id, request):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT state,plan FROM tasks WHERE id=?", (task_id,)).fetchone()
            state, plan = json.loads(row["state"]), json.loads(row["plan"])
            if (plan["kind"] != "deploy_verify" or plan.get("engine_source_profile")
                    or state.get("service_candidate") != request.candidate_id
                    or self.service_launch(db, task_id, request.candidate_id) != request.launch_job_id):
                raise ValueError("Current service differs from the reviewed launch")
            existing = self.owner_test_job(db, task_id, request.launch_job_id)
            if existing:
                return existing["id"], False
            blocker = self.current_test_blocker(db, task_id, state, plan)
            if blocker:
                raise ValueError(blocker)
            operation = uuid.uuid4().hex
            data = {"consumer_task_id": task_id, "candidate_id": request.candidate_id,
                    "owner_launch_job_id": request.launch_job_id}
            db.execute("INSERT INTO operations VALUES(?,?,?,?,?)",
                       (operation, task_id, "test", "submitted", json.dumps(data)))
            state["active_job"] = operation
            db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), task_id))
            db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                       (task_id, "job_submitted", json.dumps({**data, "id": operation, "action": "test"}), now()))
        return operation, True

    def record_worker(self, operation_id, pid):
        start_id = process_start_id(pid)
        with self.db() as db:
            db.execute("UPDATE operations SET data=json_set(data,'$.pid',?,'$.worker_start_id',"
                       "coalesce(json_extract(data,'$.worker_start_id'),?),'$.submitted_epoch',?,'$.dispatch_state','started') "
                       "WHERE id=? AND status IN ('submitted','running') AND (json_extract(data,'$.pid') IS NULL "
                       "OR json_extract(data,'$.pid')=?)", (pid, start_id, time.time(), operation_id, pid))

    def fail_worker_start(self, operation_id, stage):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT task_id,action,data FROM operations WHERE id=? AND status='submitted' "
                             "AND json_extract(data,'$.pid') IS NULL", (operation_id,)).fetchone()
            if not row:
                return
            owner_id = row["task_id"]
            data = json.loads(row["data"])
            task_id = data.get("consumer_task_id", owner_id)
            failure = {"dispatch_state": "not_started", "dispatch_stage": stage, "error": "Worker failed to start"}
            data.update(failure, ended_epoch=time.time())
            db.execute("UPDATE operations SET status='failed',data=? WHERE id=?", (json.dumps(data), operation_id))
            if data.get("owner_baseline_request_id"):
                db.execute("UPDATE tasks SET state=json_set(state,'$.status','paused','$.phase','review','$.error',?) "
                           "WHERE id=? AND json_extract(state,'$.active_job')=? AND json_extract(state,'$.status')='running'",
                           (failure["error"], task_id, operation_id))
            db.execute("UPDATE tasks SET state=json_set(state,'$.active_job',null) "
                       "WHERE id IN (?,?) AND json_extract(state,'$.active_job')=?", (owner_id, task_id, operation_id))
            if row["action"] == "calibrate":
                outcome = {"task_id": task_id, "kind": "capacity_calibration", "job_id": operation_id,
                           "passed": False, "capacity_verified": False, **failure}
                db.execute("UPDATE tasks SET state=json_set(state,'$.status','failed','$.phase','failed','$.error',?,"
                           "'$.outcome',json(?)) WHERE id=?", (failure["error"], json.dumps(outcome), task_id))
            db.execute("DELETE FROM locks WHERE task_id=? AND EXISTS (SELECT 1 FROM tasks WHERE id=? "
                       "AND json_extract(state,'$.service_candidate') IS NULL AND json_extract(state,'$.active_job') IS NULL)",
                       (owner_id, owner_id))
            receipt = {"id": operation_id, "action": row["action"], "candidate_id": data.get("candidate_id"), **failure}
            db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                       (task_id, "job_start_failed", json.dumps(receipt), now()))

    def reconcile_worker(self, operation_id, missing=False, *, expected_worker=None):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            job = db.execute("SELECT task_id,status,data FROM operations WHERE id=?", (operation_id,)).fetchone()
            data = json.loads(job["data"])
            if expected_worker is not None and expected_worker != (job["status"], data.get("pid"), data.get("worker_start_id")):
                return
            scope = (job["task_id"], data.get("consumer_task_id", job["task_id"]), operation_id)
            if job["status"] in {"completed", "failed", "cancelled"}:
                db.execute("UPDATE tasks SET state=json_set(state,'$.active_job',null) "
                           "WHERE id IN (?,?) AND json_extract(state,'$.active_job')=?", scope)
            elif missing and job["status"] in {"submitted", "running"}:
                db.execute("UPDATE operations SET status='unknown',data=json_set(data,'$.error',?) WHERE id=?",
                           ("Worker absent; container effects require inspect/recovery", operation_id))
                db.execute("UPDATE tasks SET state=json_set(state,'$.status','paused','$.error',?) "
                           "WHERE id IN (?,?) AND json_extract(state,'$.active_job')=?",
                           ("执行器意外退出，原操作状态待核对。保留 Job 并禁止自动重放。", *scope))

    def latest_test(self, owner_id, consumer_id, candidate_id):
        with self.db() as db:
            row = db.execute(
                "SELECT id FROM operations WHERE task_id=? AND action='test' "
                "AND json_extract(data,'$.consumer_task_id')=? AND json_extract(data,'$.candidate_id')=? "
                "ORDER BY rowid DESC LIMIT 1", (owner_id, consumer_id, candidate_id),
            ).fetchone()
        return self.operation(row[0]) if row else None

    def start_operation(self, operation_id, *, worker_pid=None):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT status,data FROM operations WHERE id=?", (operation_id,)
            ).fetchone()
            if not row or row["status"] != "submitted":
                raise ValueError("Worker cannot replay an already claimed operation")
            data = {**json.loads(row["data"]), "started_epoch": time.time()}
            if worker_pid is not None:
                start_id = process_start_id(worker_pid)
                if not start_id and (os.name == "nt" or sys.platform.startswith("linux")):
                    raise ValueError("Cannot bind the calibration Worker process identity")
                if data.get("pid") not in (None, worker_pid) or data.get("worker_start_id") not in (None, start_id):
                    raise ValueError("Calibration Worker differs from the dispatched process")
                data.update(pid=worker_pid, worker_start_id=start_id, dispatch_state="started")
            db.execute(
                "UPDATE operations SET status=?,data=? WHERE id=?",
                ("running", json.dumps(data), operation_id),
            )
        return self.operation(operation_id)

    def calibration_recovery(self, task_id, operation_id):
        return self.recovery_claim(task_id, operation_id, "calibrate")

    @contextmanager
    def recovery_claim(self, task_id, operation_id, action):
        job = self.operation(operation_id)
        if job["task_id"] != task_id or job["action"] != action:
            raise ValueError("Recovery requires the original Job")
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT status,data FROM operations WHERE id=?", (operation_id,)).fetchone()
            data = json.loads(row["data"])
            pending = row["status"] == "unknown"
            if pending:
                if (data.get("pid") and process_running(data["pid"], data.get("worker_start_id"))
                        or data.get("recovery_pid") and process_running(data["recovery_pid"], data.get("recovery_start_id"))):
                    raise ValueError("Original Worker or recovery is still running")
                pid = os.getpid()
                start_id = process_start_id(pid)
                if not start_id and (os.name == "nt" or sys.platform.startswith("linux")):
                    raise ValueError("Cannot bind the recovery process identity")
                db.execute("UPDATE operations SET data=json_set(data,'$.recovery_pid',?,'$.recovery_start_id',?) WHERE id=?",
                           (pid, start_id, operation_id))
            elif row["status"] not in {"completed", "failed", "cancelled"}:
                raise ValueError("Original Job is still active")
        try:
            yield self.operation(operation_id) if pending else None
        finally:
            if pending:
                with self.db() as db:
                    db.execute("UPDATE operations SET data=json_remove(data,'$.recovery_pid','$.recovery_start_id') WHERE id=? "
                               "AND json_extract(data,'$.recovery_pid')=? AND json_extract(data,'$.recovery_start_id') IS ?",
                               (operation_id, pid, start_id))

    def settle_operation(self, operation_id, owner_id, task_id, status, result, action, candidate_id, *, recovering=False):
        """Publish the terminal Job state, ownership changes and event together."""
        if status not in {"completed", "failed", "cancelled", "unknown"}:
            raise ValueError("Invalid Job settlement state")
        measurement_recorded = False
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            operation = db.execute("SELECT * FROM operations WHERE id=?", (operation_id,)).fetchone()
            expected = "unknown" if recovering else "running"
            if not operation or operation["task_id"] != owner_id or operation["status"] != expected:
                raise ValueError("Original Job is not running under the expected owner")
            data = json.loads(operation["data"])
            if recovering and action != "calibrate" and not (action == "launch" and data.get("owner_baseline_request_id")):
                raise ValueError("Recovery requires a reviewed original Job")
            if (data.get("consumer_task_id") != task_id or operation["action"] != action
                    or data.get("candidate_id") != candidate_id):
                raise ValueError("Original Job scope changed before settlement")
            data.update(result=result, ended_epoch=time.time())
            states = {}
            for identity in {owner_id, task_id}:
                row = db.execute("SELECT state FROM tasks WHERE id=?", (identity,)).fetchone()
                if not row:
                    raise ValueError("Job task disappeared before settlement")
                state = json.loads(row["state"])
                if data.get("owner_launch_job_id") or data.get("owner_baseline_request_id"):
                    state["notified_jobs"] = sorted({*(state.get("notified_jobs") or []), operation_id})
                if data.get("owner_baseline_request_id") and state.get("active_job") == operation_id:
                    if recovering:
                        state["service_candidate"] = None
                    if state["status"] == "running" or status == "unknown":
                        state.update(status="paused", phase="recover" if status == "unknown" else "review",
                                     error=result.get("error"))
                if action == "calibrate":
                    if owner_id != task_id or state.get("active_job") != operation_id:
                        raise ValueError("Calibration ownership changed before settlement")
                    if result.get("cleanup_confirmed") is not True:
                        status = "unknown"
                    elif status == "completed" and (result.get("passed") is not True or result.get("capacity_verified") is not False):
                        status = "failed"
                    elif state.get("cancel_requested"):
                        status = "cancelled"
                    elif status == "completed":
                        lease = db.execute("SELECT data FROM resource_grants WHERE task_id=?", (task_id,)).fetchone()
                        grant = json.loads(lease["data"]) if lease else {}
                        if (grant.get("revoked", True) or data["ended_epoch"] >= min(grant["expires_at"], state["deadline_epoch"])
                                or state.get("authority_stop_reason") or state["status"] == "cancelled"
                                or not recovering and state["status"] != "running"):
                            status = "cancelled"
                    state.update(status="paused" if status == "unknown" else status,
                                 phase="recover" if status == "unknown" else status, error=result.get("error"))
                    if status == "unknown" and "recovery_check" in result:
                        state["recovery_check"] = result["recovery_check"]
                    if status != "unknown":
                        state.pop("recovery_check", None)
                        state["outcome"] = {"task_id": task_id, "kind": "capacity_calibration", "job_id": operation_id,
                                            "passed": status == "completed", "capacity_verified": False, "cleanup_confirmed": True,
                                            "evidence": f"jobs/{operation_id}/result.json",
                                            "evidence_sha256": result.get("evidence_sha256"),
                                            "missing_measurements": result.get("missing_measurements", [])}
                        if "failure_log" in result:
                            state["outcome"]["failure_log"] = result["failure_log"]
                if identity == task_id and status == "completed" and action in {"test", "rollback"}:
                    expected_state = "paused" if data.get("owner_launch_job_id") else "running"
                    if (state["status"] == expected_state and state.get("active_job") == operation_id
                            and data["ended_epoch"] < state.get("deadline_epoch", 0)):
                        state["experiments"].append(result)
                        measurement_recorded = True
                        if not data.get("owner_launch_job_id"):
                            state["phase"] = "review"
                    else:
                        status = "cancelled"
                if status != "unknown" and state.get("active_job") == operation_id:
                    state["active_job"] = None
                states[identity] = state
                db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), identity))
            owner_state = states[owner_id]
            db.execute("UPDATE operations SET status=?,data=? WHERE id=?",
                       (status, json.dumps(data), operation_id))
            event = {"id": operation_id, "action": action, "candidate_id": candidate_id,
                     "status": status, "result": result, "evidence": f"jobs/{operation_id}/result.json"}
            if status != "unknown" and not owner_state.get("service_candidate") and not owner_state.get("active_job"):
                db.execute("DELETE FROM locks WHERE task_id=?", (owner_id,))
            db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                       (task_id, "job_settled", json.dumps(event, ensure_ascii=False), now()))
        self.sync({"id": owner_id})
        if task_id != owner_id:
            self.sync({"id": task_id})
        return measurement_recorded

    def operation(self, operation_id, status=None, **values):
        with self.db() as c:
            row = c.execute("SELECT * FROM operations WHERE id=?", (operation_id,)).fetchone()
            if not row:
                raise ValueError("Unknown operation")
            data = {**json.loads(row["data"]), **values}
            if status:
                c.execute(
                    "UPDATE operations SET status=?,data=? WHERE id=?",
                    (status, json.dumps(data), operation_id),
                )
        return {
            "id": operation_id,
            "task_id": row["task_id"],
            "action": row["action"],
            "status": status or row["status"],
            "data": data,
        }


def asset_on_machine(asset, machine):
    if asset.get("server_id"):
        return asset["server_id"] == machine["id"]
    return machine.get("transport", "local") == "local"


def deployment_assets(catalog, machine_id, model_id, image_id):
    machine = next((m for m in catalog["machines"] if m["id"] == machine_id), None)
    if machine is None:
        return None, None, None
    model = next((row for row in catalog["models"]
                  if row["id"] == model_id and asset_on_machine(row, machine)), None)
    image = next((row for row in catalog["images"]
                  if row["id"] == image_id and asset_on_machine(row, machine)), None)
    return machine, model, image


class AssetRegistry:
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.path = self.root / ".local/infra-assets.json"
        self.authority_validator = None

    def place_plan(self, plan, previous=None):
        """Fill omitted placement only from a saved plan or an unambiguous asset registration."""
        if (not isinstance(plan, dict) or not {"model_asset", "image_asset"} <= plan.keys()
                or {"machine_id", "gpu_ids"} <= plan.keys()):
            return plan
        plan = dict(plan)
        if (previous and {"machine_id", "gpu_ids"} <= previous.keys()
                and plan.get("machine_id", previous["machine_id"]) == previous["machine_id"]):
            plan.setdefault("machine_id", previous["machine_id"])
            plan.setdefault("gpu_ids", previous["gpu_ids"])
            return plan
        catalog = self.read()
        candidates = []
        for machine in catalog["machines"]:
            if "machine_id" in plan and machine["id"] != plan["machine_id"]:
                continue
            if not machine.get("enabled", True) or not machine.get("executor_available", True):
                continue
            _, model, image = deployment_assets(catalog, machine["id"], plan.get("model_asset"), plan.get("image_asset"))
            if model and image:
                candidates.append(machine)
        if len(candidates) != 1:
            raise ValueError("请选择同时登记了目标模型和镜像的节点（machine_id）")
        machine = candidates[0]
        plan["machine_id"] = machine["id"]
        if "gpu_ids" not in plan:
            devices = machine.get("allowed_gpu_ids", [])
            if len(devices) != 1:
                raise ValueError("请明确选择目标节点上的设备（gpu_ids）")
            plan["gpu_ids"] = list(devices)
        return plan

    def read(self):
        from .resource_registry import ResourceRegistry

        value = (
            json.loads(self.path.read_text(encoding="utf-8"))
            if self.path.is_file()
            else {"machines": [], "models": [], "images": []}
        )
        value["machines"] = ResourceRegistry(self.root).asset_machines(value["machines"])
        from .asset_service import AssetService
        from .engine_source import catalog

        models, images = AssetService(self.root).projected()
        value["models"] += models
        value["images"] += images
        value["engine_source_profiles"] = catalog(self.root, value["machines"], value["images"])
        value["ready"] = any(
            m.get("executor_available")
            and m.get("enabled", True)
            and m.get("permission_mode", "review") == "review"
            and m.get("worker_version_current", True)
            and {"inference", "containers"}.issubset(
                m.get("permitted_operations", ["inference", "containers"])
            )
            and (m.get("allowed_gpu_ids") or m.get("approvable_gpu_ids"))
            and any(asset_on_machine(a, m) for a in value["models"])
            and any(
                asset_on_machine(a, m)
                and a.get("backend", "docker") == "docker"
                and a.get("engine", "sglang") in {"sglang", "vllm"}
                for a in value["images"]
            )
            for m in value["machines"]
        )
        return value

    def validate(self, plan, cleanup=False, *, target_plan=None):
        plan = InfraPlan.model_validate(plan)
        authority = InfraPlan.model_validate(target_plan) if target_plan is not None else plan
        if target_plan is not None and (not plan.target_task_id or plan.authorization_id or
                                        authority.kind != "deploy_verify" or not authority.authorization_id):
            raise ValueError("关联任务须沿用目标部署的原授权")
        if not cleanup and plan.kind == "capacity_calibration" and not plan.authorization_id:
            raise ValueError("Capacity calibration requires an approved resource proposal")
        machine, model, image = deployment_assets(
            self.read(), plan.machine_id, plan.model_asset, plan.image_asset
        )
        if not machine or not model or not image:
            raise ValueError("Machine, model and image must be registered before execution")
        if model.get("server_id") != image.get("server_id"):
            raise ValueError("模型与镜像必须位于同一目标节点")
        if not cleanup and image.get("backend", "docker") != "docker":
            raise ValueError("Model deployment requires Docker; host-process runtimes are retired")
        if not cleanup and plan.workload.operator_profile and (image.get("engine", "sglang") != "sglang" or plan.kind != "deploy_verify"
                or image.get("server_id") and (machine.get("service_profile_supported") is not True or not authority.authorization_id)):
            raise ValueError("Service profiles require a managed SGLang deployment and a capable approved executor for remote collection")
        if not cleanup and image.get("engine", "sglang") not in {"sglang", "vllm"}:
            raise ValueError("Engine has no admitted container adapter")
        if not cleanup:
            from .container_runtime import admit_backend
            from .fleet_worker import scheduler_args, sglang_page_size
            from .parallel_layout import single_layout

            admit_backend(image, plan.serving.attention_backend)
            sglang_page_size(plan.serving.page_size, image.get("engine", "sglang"))
            single_layout(plan.model_dump(), model, image)
            scheduler_args(plan.serving.model_dump(), image.get("engine", "sglang"), image)
        if cleanup:
            pass
        elif authority.authorization_id:
            if self.authority_validator is None:
                raise ValueError("Reviewed task authority is unavailable")
            grant = self.authority_validator(authority)
            if target_plan is not None:
                if not grant or grant.get("task_id") != plan.target_task_id:
                    raise ValueError("该授权不属于目标部署")
                if plan.serving.mem_fraction_static > authority.serving.mem_fraction_static:
                    raise ValueError("单机部署显存比例超过目标部署的获批上限")
        elif plan.serving.mem_fraction_static > DEFAULT_DEPLOYMENT_MEMORY_LIMIT:
            raise ValueError("提高单机部署显存比例需要独立资源审批")
        elif plan.serving.mem_fraction_static > machine.get("max_deployment_memory_fraction", DEFAULT_DEPLOYMENT_MEMORY_LIMIT):
            raise ValueError("单机部署显存比例超过节点所有者上限")
        elif not set(plan.gpu_ids).issubset(machine["allowed_gpu_ids"]):
            raise ValueError("GPU is outside the machine execution quota")
        if (not cleanup and not machine.get("executor_available", True)) or (
            not cleanup and not machine.get("enabled", True)
        ):
            raise ValueError("This server has no admitted inference executor")
        if (not model.get("server_id") and not Path(model["path"]).is_dir()) or not model.get(
            "manifest_digest"
        ):
            raise ValueError("Registered model manifest is unavailable")
        if not re.fullmatch(r"sha256:[a-f0-9]{64}", image["digest"]):
            raise ValueError("Image must be bound to an immutable Docker image digest")
        if plan.engine_source_profile and not cleanup:
            from .engine_source import profile

            if image.get("server_id") and not (machine.get("operator_module_supported") is True and authority.authorization_id and plan.workload.operator_profile):
                raise ValueError("远端推理任务尚不支持所选引擎源码制品；请选择已授权且支持采样的单模块配方")
            recipe = profile(self.root, plan.engine_source_profile)
            if image.get("server_id") or recipe["backend"] == "sglang-node-module":
                from .remote_operator import check_image

                check_image(recipe, image)
            if (
                image.get("backend", "docker") != "docker"
                or image.get("engine", "sglang") != "sglang"
                or recipe["image_id"] != image["id"]
            ):
                raise ValueError("Engine source recipe differs from the selected runtime")
        if image.get("server_id") and not cleanup:
            from .asset_service import AssetService

            fleet = AssetService(self.root)
            executor = fleet.executor(plan.machine_id)
            if image.get("platform") != executor["platform"]:
                raise ValueError("镜像栈与目标设备平台不匹配")
            if model.get("server_id") != plan.machine_id:
                raise ValueError("目标节点必须有已核验的模型资产")
            if (
                model.get("manifest", {}).get("config", {}).get("model_type")
                not in image["stack_recipe"]["model_types"]
            ):
                raise ValueError("模型类型不在兼容配方的支持证据范围")
            config = model["manifest"]["config"]
            if (config.get("quantization_config") or {}).get("quant_method", "none") not in image[
                "stack_recipe"
            ].get("quantizations", ["none"]):
                raise ValueError("量化方式不在兼容栈支持范围")
            environment = image.get("environment", {})
            if not environment.get("modules", {}).get(image["engine"]):
                raise ValueError("节点镜像未核验对应引擎依赖")
            for constraint in image["stack_recipe"].get("runtime_versions", []):
                if (
                    environment.get("packages", {}).get(constraint["package"])
                    != constraint["version"]
                ):
                    raise ValueError("镜像依赖版本不符合配方：" + constraint["package"])
        return machine, model, image
