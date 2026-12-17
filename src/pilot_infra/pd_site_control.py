"""Node-local journal for the approved Prefill, Decode and router lifecycle."""

import errno
import hashlib
import json
import math
import os
import re
import sqlite3
import stat
import sys
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

from .pd_site_lane import _check_output, binding, validate_step
from .pd_site_probe import validate_probe_scope
from .pd_site_protocol import (
    ADMISSION,
    CONTROL,
    PROTOCOL,
    SITE_TIMEOUTS,
    head_slice_sources,
    rdma_model_material,
)


def _json(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def _kernel_boot():
    if sys.platform != "linux":
        return None
    value = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
    if not re.fullmatch("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", value):
        raise ValueError("Linux site boot identity is unavailable")
    return value


def _private(path, *, directory=False):
    info = path.lstat()
    kind = stat.S_ISDIR if directory else stat.S_ISREG
    if (not kind(info.st_mode) or path.is_symlink() or (not directory and info.st_nlink != 1)
            or (os.name == "posix" and (info.st_uid not in (0, os.geteuid()) or info.st_mode & 0o077))):
        raise ValueError("Control journal must be private to its site owner")
    return info


def _approval(scope):
    return {key: value for key, value in scope.items() if key != "run_id"}


def _recipe(scope, body, *, submitted=False):
    required = {"node", "peers", "model_path", "served_model_name", "transport", "duration_seconds",
                "pd_parallel", "pd_runtime", "material"}
    if "pd_dp_protocol" in body:
        from .pd_attention_dp_sources import attention_dp_candidate_sources, attention_dp_sources

        if (body.get("pd_dp_protocol") != "attention_dp2_gateway_v1" or body.get("transport") != "ssh_tcp"
                or body.get("upstream_sources") != attention_dp_sources(scope["role"])
                or body.get("dp_capture_sources") != attention_dp_candidate_sources(scope["role"], gateway=True)
                or not isinstance(body.get("dp_gateway_profile_sha256"), str)
                or not re.fullmatch("[0-9a-f]{64}", body["dp_gateway_profile_sha256"])):
            raise ValueError("Gateway launch requires the reviewed physical DP2 material")
        required |= {"pd_dp_protocol", "upstream_sources", "dp_capture_sources", "dp_gateway_profile_sha256"}
    if "rdma_model" in body:
        if body.get("transport") != "rdma":
            raise ValueError("RDMA model material requires the reviewed transport")
        rdma_model_material(body["rdma_model"], scope["role"])
        required.add("rdma_model")
    if "head_slice_sources" in body:
        from .pd_site_decode import AUX_SOURCES
        from .pd_site_prefill import SLICE_VERSIONS

        pins = body["head_slice_sources"]
        historical = (submitted and "pd_aux_protocol" not in body and
                      (pins in SLICE_VERSIONS if scope["role"] == "prefill" else pins == AUX_SOURCES))
        if (body.get("transport") != "ssh_tcp"
                or not historical and pins != head_slice_sources(scope["role"], aux_protocol=body.get("pd_aux_protocol"))):
            raise ValueError("Head-slice capture requires the original role's approved SSH/TCP sources")
        required.add("head_slice_sources")
    if "pd_aux_protocol" in body:
        if body["pd_aux_protocol"] != "source_rank_v1" or "head_slice_sources" not in body:
            raise ValueError("Source-ranked auxiliary frames require the reviewed role sources")
        required.add("pd_aux_protocol")
    if "image_python_path" in body:
        from .fleet_worker import validate_image_python_path

        if not validate_image_python_path(body["image_python_path"]):
            raise ValueError("Invalid site image Python path")
        required.add("image_python_path")
    if "runtime_packages" in body:
        from .pd_site_packages import validate_material

        node = body.get("node")
        limits = node.get("limits") if isinstance(node, dict) else None
        validate_material(body["runtime_packages"], scope["image_digest"], limits.get("disk_gib") if isinstance(limits, dict) else None)
        required.add("runtime_packages")
    if (set(body) != required or type(body["node"]) is not dict
            or any(body["node"].get(k) != scope[k] for k in ("server_id", "role"))
            or type(body["duration_seconds"]) is not int or not 120 <= body["duration_seconds"] <= 14400
            or type(body["material"]) is not dict):
        raise ValueError("Invalid site control recipe")
    return hashlib.sha256(_json(body).encode()).hexdigest()


def _authorize(backend, scope, recipe):
    checks = backend.admit(scope, recipe)
    managed = recipe.get("pd_dp_protocol") == "attention_dp2_gateway_v1"
    if (type(checks) is not dict or set(checks) != ADMISSION | ({"dp_gateway_profile_sha256"} if managed else set())
            or any(type(checks[k]) is not bool for k in ADMISSION)
            or managed and checks["dp_gateway_profile_sha256"] != recipe["dp_gateway_profile_sha256"]):
        raise ValueError("Incomplete local site admission")
    return checks


def _managed_engine(value, recipe):
    if (type(value) is not dict or set(value) != {"container_id", "runtime_sha256", "holder_profile_sha256"}
            or any(not isinstance(v, str) or not re.fullmatch("[a-f0-9]{64}", v) for v in value.values())
            or value["holder_profile_sha256"] != recipe["rdma_model"]["holder_profile_sha256"]):
        raise ValueError("The original RDMA model engine has no verified process identity")
    return value


def _gateway_holder(value, recipe):
    from .pd_site_gateway_control import HOLDER_FIELDS

    if (type(value) is not dict or set(value) != HOLDER_FIELDS or value["profile_sha256"] != recipe["dp_gateway_profile_sha256"]
            or any(type(value[k]) is not str or not re.fullmatch("[0-9a-f]{64}", value[k]) for k in HOLDER_FIELDS-{"netns"})
            or type(value["netns"]) is not list or len(value["netns"]) != 2 or any(type(i) is not int or i <= 0 for i in value["netns"])):
        raise ValueError("Gateway launch lacks its original approved holder")
    return value


class PDSiteControl:
    """Serialize one task per lock; journal launch before contacting the local backend.

    The backend checks the owner-installed recipe and live site resources. It launches
    exactly that recipe with an autonomous lease, durably fences late effects, and
    returns a submitted boolean from settle only after verifying removal. An
    ambiguous launch requires fence/settle, even if the process died before I/O.
    """

    def __init__(self, state_dir, backend, *, initialize=False, clock=time.time, monotonic=time.monotonic, boot_id=_kernel_boot):
        self.root = Path(state_dir).absolute()
        if self.root.resolve(strict=True) != self.root:
            raise ValueError("Control journal must use its original directory")
        _private(self.root, directory=True)
        self.backend, self.clock, self.monotonic = backend, clock, monotonic
        self.boot = boot_id()
        self.database = self.root / "control.sqlite3"
        marker = self.root / "control-store-id"
        create = initialize and not os.path.lexists(marker) and not os.path.lexists(self.database)
        if create:
            fd = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as f:
                f.write(uuid.uuid4().hex.encode("ascii"))
                f.flush()
                os.fsync(f.fileno())
            os.close(os.open(self.database, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
        info = _private(marker)
        if info.st_size != 32:
            raise ValueError("Invalid original control journal")
        self.store_id = marker.read_text(encoding="ascii")
        if not re.fullmatch("[a-f0-9]{32}", self.store_id):
            raise ValueError("Invalid original control journal")
        _private(self.database)
        with self._db(creating=create) as db:
            if create:
                db.executescript("""
                    CREATE TABLE identity (id TEXT PRIMARY KEY);
                    CREATE TABLE approvals (task_id TEXT PRIMARY KEY, scope TEXT NOT NULL, recipe TEXT NOT NULL);
                    CREATE TABLE runs (run_id TEXT PRIMARY KEY, task_id TEXT UNIQUE NOT NULL, scope TEXT NOT NULL,
                        phase TEXT NOT NULL, baseline TEXT, lease REAL, boot TEXT, mono_deadline REAL,
                        acknowledged INTEGER NOT NULL DEFAULT 0,
                        settled_submission INTEGER, last_sweep REAL NOT NULL DEFAULT 0);
                    CREATE TABLE events (seq INTEGER PRIMARY KEY, run_id TEXT NOT NULL, kind TEXT NOT NULL, at REAL NOT NULL);
                    CREATE INDEX run_events ON events(run_id, seq);
                """)
                db.execute("INSERT INTO identity VALUES(?)", (self.store_id,))
        if create and os.name == "posix":
            fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)

    @contextmanager
    def _db(self, *, write=False, creating=False):
        _private(self.database)
        db = sqlite3.connect(self.database.as_uri() + "?mode=rw", uri=True, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA synchronous=FULL")
            with db:
                if write:
                    db.execute("BEGIN IMMEDIATE")
                if not creating and not db.execute("SELECT 1 FROM identity WHERE id=?", (self.store_id,)).fetchone():
                    raise ValueError("Original control journal changed")
                yield db
        finally:
            db.close()

    def _live(self, until):
        if self.clock() >= until:
            raise TimeoutError("Site control request expired")

    @contextmanager
    def _task_lock(self, task_id, until):
        # Keep the inode for the lifetime of the task. Closing the fd releases the
        # OS lock on both normal exit and process death. Other tasks stay independent.
        path = self.root / ("task-" + task_id + ".lock")
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
        fd = os.open(path, flags, 0o600)
        end = time.monotonic() + max(0, until - self.clock())
        try:
            if not os.path.samestat(os.fstat(fd), _private(path)):
                raise ValueError("Original task lock changed")
            while True:
                self._live(until)
                if time.monotonic() >= end:
                    raise TimeoutError("Site control task is busy")
                try:
                    if os.name == "nt":
                        import msvcrt
                        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                    else:
                        import fcntl
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except OSError as error:
                    if error.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                        raise
                    time.sleep(min(0.025, max(0, end - time.monotonic())))
            yield
        finally:
            os.close(fd)

    def _event(self, db, run_id, kind):
        db.execute("INSERT INTO events(run_id,kind,at) VALUES(?,?,?)", (run_id, kind, self.clock()))

    def handle(self, request):
        if (type(request) is not dict or set(request) != {"protocol", "action", "scope", "body", "nonce", "expires_at"}
                or request["protocol"] != PROTOCOL or type(request["action"]) is not str or request["action"] not in CONTROL
                or type(request["scope"]) is not dict or type(request["body"]) is not dict
                or type(request["nonce"]) is not str or not re.fullmatch("[a-f0-9]{32}", request["nonce"])
                or not _finite(request["expires_at"]) or len(_json(request).encode()) > 128 * 1024):
            raise ValueError("Invalid site control request")
        action, scope, body = (request[k] for k in ("action", "scope", "body"))
        now = self.clock()
        until = min(request["expires_at"], now + SITE_TIMEOUTS[action])
        self._live(until)
        if scope.get("role") not in ("prefill", "decode") or ("run_id" in scope) != (action not in {"admit", "lane_probe"}):
            raise ValueError("Invalid site control scope")
        # The same fields bind both PD roles; only the HTTP observer requires Prefill.
        validate_probe_scope({**scope, "run_id": scope.get("run_id", "0" * 32), "role": "prefill"})
        if action == "admit":
            return self._admit(scope, body, until)
        if action in {"fence", "settle"} and body:
            raise ValueError("Cleanup accepts only the original run identity")
        if action == "lane_probe":
            step, challenge, end = validate_step(scope, body, now)
            until = min(until, end)
            mono_end = self.monotonic() + (until - now)
        self._approved(scope)
        with self._task_lock(scope["task_id"], until):
            approved = self._approved(scope)
            if action == "lane_probe":
                with self._db() as db:
                    if db.execute("SELECT 1 FROM runs WHERE task_id=?", (scope["task_id"],)).fetchone():
                        raise ValueError("Site approval already consumed by an original run")
                limit = min(until, self.clock() + (mono_end - self.monotonic()))
                self._live(limit)
                receipt = self.backend.probe_lane(scope, body, limit)
                self._live(limit)
                if self.monotonic() >= mono_end:
                    raise TimeoutError("Original site probe expired")
                if (type(receipt) is not dict or type(receipt.get("port")) is not int or not 1024 <= receipt["port"] <= 65535
                        or not isinstance(receipt.get("carrier_id"), str) or not re.fullmatch("[0-9a-f]{64}", receipt["carrier_id"])):
                    raise ValueError("Invalid original carrier receipt")
                _check_output({k: v for k, v in receipt.items() if k != "carrier_id"},
                              step, binding(scope, challenge), receipt["port"])
                return receipt
            with self._db() as db:
                run = db.execute("SELECT * FROM runs WHERE task_id=? OR run_id=?",
                                 (scope["task_id"], scope["run_id"])).fetchone()
            if run and run["scope"] != _json(scope):
                raise ValueError("Control receipt belongs to another run")
            if action in {"dp_gateway_prepare", "dp_gateway_exchange", "dp_gateway_close"}:
                if (not run or run["phase"] != "submitted" or run["boot"] != self.boot or not run["acknowledged"]
                        or self.clock() >= run["lease"] or self.monotonic() >= run["mono_deadline"]):
                    raise ValueError("Gateway requires the original submitted model lease")
                result = self.backend.gateway_operation(action, scope, body)
                self._live(min(run["lease"], until))
                return result
            if action == "launch":
                return self._launch(scope, body, approved, run, until)
            if action == "fence":
                return self._fence(scope, run, until)
            return self._settle(scope, run, until)

    def _admit(self, scope, body, until):
        fingerprint = _recipe(scope, body)
        checks = _authorize(self.backend, scope, body)
        self._live(until)
        if not all(checks.values()):
            return checks
        with self._task_lock(scope["task_id"], until), self._db(write=True) as db:
            self._live(until)
            old = db.execute("SELECT * FROM approvals WHERE task_id=?", (scope["task_id"],)).fetchone()
            if db.execute("SELECT 1 FROM runs WHERE task_id=?", (scope["task_id"],)).fetchone():
                raise ValueError("Site approval already consumed by an original run")
            if old and json.loads(old["scope"])["review_digest"] == scope["review_digest"]:
                if old["scope"] != _json(scope) or old["recipe"] != fingerprint:
                    raise ValueError("Site approval does not match its frozen recipe")
            else:
                db.execute("INSERT OR REPLACE INTO approvals VALUES(?,?,?)", (scope["task_id"], _json(scope), fingerprint))
        return checks

    def _approved(self, scope):
        with self._db() as db:
            row = db.execute("SELECT scope,recipe FROM approvals WHERE task_id=?", (scope["task_id"],)).fetchone()
        if not row or row["scope"] != _json(_approval(scope)):
            raise ValueError("Missing original local site admission")
        return row["recipe"]

    def _launch(self, scope, body, approved, run, until):
        baseline, lease = body.get("baseline_sha256"), body.get("lease_deadline")
        recipe = {k: v for k, v in body.items() if k not in {"baseline_sha256", "lease_deadline"}}
        if (type(baseline) is not str or not re.fullmatch("[a-f0-9]{64}", baseline) or not _finite(lease)
                or _recipe(scope, recipe, submitted=bool(run and run["phase"] == "submitted")) != approved
                or not 0 < lease - self.clock() <= recipe["duration_seconds"]):
            raise ValueError("Launch differs from approved site recipe, baseline or lease")
        receipt = {"submitted": True, "baseline_sha256": baseline}
        if run:
            if (run["phase"] == "submitted" and run["lease"] == lease and run["baseline"] == baseline
                    and run["boot"] == self.boot and run["mono_deadline"] > self.monotonic()):
                if "rdma_model" in recipe:
                    with self._db() as db:
                        row = db.execute("SELECT engine FROM rdma_submissions WHERE run_id=?", (scope["run_id"],)).fetchone()
                    receipt["managed_engine"] = _managed_engine(json.loads(row["engine"]) if row else None, recipe)
                if recipe.get("pd_dp_protocol") == "attention_dp2_gateway_v1":
                    with self._db() as db:
                        row = db.execute("SELECT holder FROM gateway_submissions WHERE run_id=?", (scope["run_id"],)).fetchone()
                    receipt["dp_gateway_holder"] = _gateway_holder(json.loads(row["holder"]) if row else None, recipe)
                return receipt
            raise ValueError("Original run has an outstanding, fenced or different launch")
        if not all(_authorize(self.backend, _approval(scope), recipe).values()):
            raise ValueError("Live site admission failed before launch")
        mono_deadline = self.monotonic() + (lease - self.clock())
        with self._db(write=True) as db:
            self._live(min(until, lease))
            db.execute("""INSERT INTO runs(run_id,task_id,scope,phase,baseline,lease,boot,mono_deadline)
                          VALUES(?,?,?,'intent',?,?,?,?)""",
                       (scope["run_id"], scope["task_id"], _json(scope), baseline, lease, self.boot, mono_deadline))
            self._event(db, scope["run_id"], "launch_intent")
        self._live(min(until, lease))
        result = self.backend.launch(scope, recipe, baseline, lease)
        if "rdma_model" in recipe:
            receipt["managed_engine"] = _managed_engine(result, recipe)
        elif recipe.get("pd_dp_protocol") == "attention_dp2_gateway_v1":
            receipt["dp_gateway_holder"] = _gateway_holder(result, recipe)
        elif result is not True:
            raise ValueError("Original launch has no confirmed submission")
        with self._db(write=True) as db:
            if "dp_gateway_holder" in receipt:
                db.execute("CREATE TABLE IF NOT EXISTS gateway_submissions (run_id TEXT PRIMARY KEY, holder TEXT NOT NULL)")
                db.execute("INSERT INTO gateway_submissions VALUES(?,?)", (scope["run_id"], _json(receipt["dp_gateway_holder"])))
            if "managed_engine" in receipt:
                db.execute("CREATE TABLE IF NOT EXISTS rdma_submissions (run_id TEXT PRIMARY KEY, engine TEXT NOT NULL)")
                db.execute("INSERT INTO rdma_submissions VALUES(?,?)", (scope["run_id"], _json(receipt["managed_engine"])))
            db.execute("UPDATE runs SET phase='submitted',acknowledged=1 WHERE run_id=?", (scope["run_id"],))
            self._event(db, scope["run_id"], "submitted")
        self._live(min(until, lease))
        if self.monotonic() >= mono_deadline:
            raise TimeoutError("Original site lease expired during launch")
        return receipt

    def _fence(self, scope, run, until):
        if run and run["phase"] in ("fenced", "settled"):
            return {"fenced": True}
        if not run or run["phase"] != "fencing":
            with self._db(write=True) as db:
                if run:
                    db.execute("UPDATE runs SET phase='fencing' WHERE run_id=?", (scope["run_id"],))
                else:
                    db.execute("INSERT INTO runs(run_id,task_id,scope,phase) VALUES(?,?,?,'fencing')",
                               (scope["run_id"], scope["task_id"], _json(scope)))
                self._event(db, scope["run_id"], "fence_intent")
        self._live(until)
        if self.backend.fence(scope) is not True:
            raise ValueError("Original backend fence is unconfirmed")
        with self._db(write=True) as db:
            db.execute("UPDATE runs SET phase='fenced' WHERE run_id=?", (scope["run_id"],))
            self._event(db, scope["run_id"], "fenced")
        self._live(until)
        return {"fenced": True}

    def _settle(self, scope, run, until):
        if not run or run["phase"] not in ("fenced", "settled"):
            raise ValueError("Settle requires a confirmed original fence")
        if run["phase"] == "settled":
            submitted = bool(run["settled_submission"])
        else:
            self._live(until)
            submitted = self.backend.settle(scope)
            if (type(submitted) is not bool or (submitted and run["baseline"] is None)
                    or (not submitted and run["acknowledged"])):
                raise ValueError("Backend settlement contradicts original submission")
            with self._db(write=True) as db:
                db.execute("UPDATE runs SET phase='settled',settled_submission=? WHERE run_id=?", (submitted, scope["run_id"]))
                self._event(db, scope["run_id"], "settled")
        self._live(until)
        return {"fenced": True, "restored": True, "submitted": submitted,
                "baseline_sha256": run["baseline"] if submitted else None}

    def sweep_expired(self, *, limit=16):
        """Resume original expired runs locally, including a crash after submission intent."""
        if type(limit) is not int or not 1 <= limit <= 64:
            raise ValueError("Unsupported sweep limit")
        with self._db(write=True) as db:
            now = self.clock()
            rows = db.execute("""SELECT scope,run_id FROM runs WHERE phase!='settled' AND lease IS NOT NULL
                                AND (lease<=? OR mono_deadline<=? OR boot IS NOT ?)
                                ORDER BY last_sweep,lease,run_id LIMIT ?""", (now, self.monotonic(), self.boot, limit)).fetchall()
            db.executemany("UPDATE runs SET last_sweep=? WHERE run_id=?", [(now, r["run_id"]) for r in rows])
        settled = 0
        for row in rows:
            scope = json.loads(row["scope"])
            try:
                for action in ("fence", "settle"):
                    self.handle({"protocol": PROTOCOL, "action": action, "scope": scope, "body": {},
                                 "expires_at": self.clock() + SITE_TIMEOUTS[action], "nonce": uuid.uuid4().hex})
                settled += 1
            except Exception:
                # A missing backend or inconclusive receipt remains eligible on the next pass.
                continue
        return {"checked": len(rows), "settled": settled, "pending": len(rows) - settled}

    def record(self, run_id):
        """Read the site's private journal; this operation is not exposed by the control RPC."""
        with self._db() as db:
            db.execute("BEGIN")
            row = db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if not row:
                raise ValueError("Unknown original site run")
            events = db.execute("SELECT kind,at FROM events WHERE run_id=? ORDER BY seq", (run_id,))
            return {"scope": json.loads(row["scope"]), "phase": row["phase"], "baseline_sha256": row["baseline"],
                    "lease_deadline": row["lease"], "acknowledged": bool(row["acknowledged"]),
                    "submitted": bool(row["settled_submission"]) if row["settled_submission"] is not None else None,
                    "events": [dict(event) for event in events]}
