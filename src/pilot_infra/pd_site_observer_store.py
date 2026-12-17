"""Durable, node-local enrollment and one-shot HTTP evidence for the PD observer."""

import argparse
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

from .pd_site_probe import (
    _unique,
    _valid_namespace,
    probe_body,
    probe_site_http,
    validate_probe_scope,
)
from .pd_site_protocol import SITE_TIMEOUTS, head_slice_sources, rdma_model_material
from .rdma_topology import sender_vf_profile


def _json(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _boot_id():
    return Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()


def _private(path, *, directory=False):
    info = path.lstat()
    required = stat.S_ISDIR if directory else stat.S_ISREG
    if (not required(info.st_mode) or path.is_symlink() or (not directory and info.st_nlink != 1)
            or (os.name == "posix" and (info.st_uid not in (0, os.geteuid()) or info.st_mode & 0o077))):
        raise ValueError("Observer state must be private to its site owner")


def _read(path, limit):
    _private(path)
    with path.open("rb") as source:
        data = source.read(limit + 1)
    if not 0 < len(data) <= limit:
        raise ValueError("Invalid observer enrollment or baseline size")
    return data


def _site_scope(scope):
    if not isinstance(scope, dict) or scope.get("role") not in ("prefill", "decode"):
        raise ValueError("Invalid PD observer role")
    # The two roles share the same run identity schema. Only Prefill is a probe endpoint.
    validate_probe_scope({**scope, "role": "prefill"})


def _baseline_fields(role):
    fields = {"scope", "acceptance_probe_id", "served_model_name", "lease_deadline", "boot_id", "site_netns", "baseline_sha256"}
    if role == "prefill":
        fields.add("router_port")
    return fields


def _slice_binding(role, material):
    from .pd_site_decode import AUX_SOURCES
    from .pd_site_prefill import SLICE_VERSIONS

    if "pd_aux_protocol" in material:
        if material["pd_aux_protocol"] != "source_rank_v1" or "head_slice_sources" not in material:
            raise ValueError("Invalid protocol or missing role sources in the head-slice binding")
        known = (head_slice_sources(role, aux_protocol=material["pd_aux_protocol"]),)
    elif "head_slice_sources" in material:
        known = SLICE_VERSIONS if role == "prefill" else (head_slice_sources(role), AUX_SOURCES)
    else:
        return {}
    if material["head_slice_sources"] not in known or "native_elf_sha256" in material:
        raise ValueError("Invalid role sources in the head-slice binding")
    return {key: material[key] for key in ("head_slice_sources", "pd_aux_protocol") if key in material}


def _pinned_fields(frozen, fields):
    if {"pd_dp_protocol", "dp_capture_sources"}.intersection(frozen):
        fields = fields | _dp_binding(frozen["scope"]["role"], frozen).keys()
    if "head_slice_sources" in frozen or "pd_aux_protocol" in frozen:
        fields = fields | _slice_binding(frozen["scope"]["role"], frozen).keys()
    if "native_elf_sha256" in frozen:
        value = frozen["native_elf_sha256"]
        if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value):
            raise ValueError("Invalid prelaunch Mooncake ELF digest")
        fields = fields | {"native_elf_sha256"}
    pins = {"rdma_sender_vf", "rdma_receiver_vf"} & frozen.keys()
    if pins:
        key = "rdma_sender_vf" if frozen["scope"]["role"] == "prefill" else "rdma_receiver_vf"
        if pins != {key}:
            raise ValueError("VF pin belongs to the other model role")
        profile = frozen[key]
        device = sender_vf_profile(profile)
        if ("native_elf_sha256" not in frozen
                or profile["namespace"]["boot_id"] != frozen["boot_id"] or device["path"]["netns"] == frozen["site_netns"]):
            raise ValueError("VF requires the original boot, library and isolated namespace")
        fields = fields | {key}
    if "rdma_model" in frozen:
        model = rdma_model_material(frozen["rdma_model"], frozen["scope"]["role"])
        if not pins or model["native_elf_sha256"] != frozen["native_elf_sha256"]:
            raise ValueError("Managed model baseline requires its original transport library and VF")
        fields = fields | {"rdma_model"}
    return fields


def _dp_binding(role, material):
    from .pd_attention_dp_sources import attention_dp_candidate_sources

    if not {"pd_dp_protocol", "dp_capture_sources", "dp_gateway_profile_sha256"}.intersection(material):
        return {}
    gateway = material.get("pd_dp_protocol") == "attention_dp2_gateway_v1"
    if (material.get("pd_dp_protocol") not in ("attention_dp2_tcp_v1", "attention_dp2_gateway_v1")
            or material.get("dp_capture_sources") != (attention_dp_candidate_sources(role, gateway=True) if gateway else attention_dp_candidate_sources(role))
            or gateway != ("dp_gateway_profile_sha256" in material)
            or gateway and (type(material["dp_gateway_profile_sha256"]) is not str or not re.fullmatch("[a-f0-9]{64}", material["dp_gateway_profile_sha256"]))
            or {"rdma_model", "native_elf_sha256", "pd_aux_protocol", "head_slice_sources", "online_capture_plan"}.intersection(material)):
        raise ValueError("DP2 observation requires its reviewed protocol, holder and role sources")
    return {k: material[k] for k in ({"pd_dp_protocol", "dp_capture_sources"} | ({"dp_gateway_profile_sha256"} if gateway else set()))}


def _verified_baseline(raw, expected):
    if not isinstance(raw, bytes) or hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("Original observer baseline digest differs from its frozen enrollment")
    return raw


class PDObserverStore:
    """The site enrolls or fences locally. The probe RPC can only consume a live enrollment."""

    def __init__(self, private_dir, *, initialize=False, clock=time.time, boot_id=_boot_id, readonly=False):
        self.readonly = readonly
        if readonly and initialize:
            raise ValueError("Read-only observer access cannot initialize a store")
        self.root = Path(private_dir).absolute()
        if self.root.resolve(strict=True) != self.root:
            raise ValueError("Observer state must use its original directory")
        _private(self.root, directory=True)
        self.database = self.root / "observer.sqlite3"
        self.clock, self.boot_id = clock, boot_id
        marker = self.root / "observer-store-id"
        creating = initialize and not marker.exists() and not self.database.exists()
        if creating:
            fd = os.open(marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            with os.fdopen(fd, "wb") as output:
                output.write(uuid.uuid4().hex.encode("ascii"))
                output.flush()
                os.fsync(output.fileno())
            os.close(os.open(self.database, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
        self.store_id = _read(marker, 32).decode("ascii")
        if not re.fullmatch("[0-9a-f]{32}", self.store_id):
            raise ValueError("Invalid original observer store identity")
        _private(self.database)
        with self._db(creating=creating) as db:
            if not creating:
                if not readonly:
                    self._sampling_table(db)
                return
            db.executescript("""
                CREATE TABLE store_identity(id TEXT PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS runs (
                    run_id TEXT PRIMARY KEY, scope TEXT NOT NULL, frozen TEXT, baseline BLOB,
                    probe_id TEXT UNIQUE, router_key TEXT, lifecycle TEXT NOT NULL,
                    probe_state TEXT NOT NULL DEFAULT 'unclaimed', result TEXT
                );
                CREATE UNIQUE INDEX IF NOT EXISTS owned_router ON runs(router_key)
                    WHERE lifecycle != 'retired' OR probe_state = 'unknown';
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY, run_id TEXT NOT NULL, kind TEXT NOT NULL, recorded_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS run_events ON events(run_id, seq);
            """)
            db.execute("INSERT INTO store_identity VALUES(?)", (self.store_id,))
            self._sampling_table(db)

    @staticmethod
    def _sampling_table(db):
        db.execute("""CREATE TABLE IF NOT EXISTS online_requests (
            run_id TEXT NOT NULL, service TEXT NOT NULL, request TEXT NOT NULL, attempt TEXT NOT NULL,
            binding TEXT, deadline REAL NOT NULL, status TEXT NOT NULL, result TEXT,
            PRIMARY KEY(run_id,service,request), UNIQUE(run_id,attempt))""")
        # These are Host request identifiers. Measurements enter through capture_baseline.
        db.execute("""CREATE TABLE IF NOT EXISTS baseline_requests (
            run_id TEXT PRIMARY KEY, binding TEXT NOT NULL, boot TEXT NOT NULL, expires REAL NOT NULL,
            monotonic_deadline REAL NOT NULL DEFAULT 0)""")
        if not any(row["name"] == "monotonic_deadline" for row in db.execute("PRAGMA table_info(baseline_requests)")):
            if not db.in_transaction:
                db.execute("BEGIN IMMEDIATE")
            if not any(row["name"] == "monotonic_deadline" for row in db.execute("PRAGMA table_info(baseline_requests)")):
                db.execute("ALTER TABLE baseline_requests ADD COLUMN monotonic_deadline REAL NOT NULL DEFAULT 0")
        db.execute("CREATE INDEX IF NOT EXISTS baseline_deadlines ON baseline_requests(boot,expires,monotonic_deadline)")

    def pending_baselines(self):
        """Expose active requests only to the local independent sampler."""
        with self._db() as db:
            rows = db.execute("""SELECT binding FROM baseline_requests WHERE boot=? AND expires>? AND monotonic_deadline>?
                AND NOT EXISTS (SELECT 1 FROM runs WHERE runs.run_id=baseline_requests.run_id)
                ORDER BY expires,run_id LIMIT 32""", (self.boot_id(), self.clock(), time.monotonic()))
            return [json.loads(row["binding"]) for row in rows]

    @contextmanager
    def _db(self, *, write=False, creating=False):
        db = sqlite3.connect(self.database.as_uri() + ("?mode=ro" if self.readonly else "?mode=rw"), uri=True, timeout=10)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA synchronous=FULL")
            with db:
                if not creating and not db.execute("SELECT 1 FROM store_identity WHERE id=?", (self.store_id,)).fetchone():
                    raise ValueError("Original observer database identity changed")
                if write:
                    db.execute("BEGIN IMMEDIATE")
                yield db
        finally:
            db.close()

    def _event(self, db, run_id, kind):
        db.execute("INSERT INTO events(run_id,kind,recorded_at) VALUES(?,?,?)", (run_id, kind, self.clock()))

    def _live(self, frozen):
        return frozen["lease_deadline"] > self.clock() and frozen["boot_id"] == self.boot_id()

    def _enrollment_dir(self, task_id, run_id):
        if not all(isinstance(v, str) and re.fullmatch("[0-9a-f]{32}", v) for v in (task_id, run_id)):
            raise ValueError("Invalid observer enrollment identity")
        directory = self.root / "enrollments"
        _private(directory, directory=True)
        return directory

    def capture_baseline(self, task_id, run_id):
        """Called by the site's prelaunch observer while the owned service has not been started."""
        directory = self._enrollment_dir(task_id, run_id)
        frozen = json.loads(_read(directory / (run_id + ".before.json"), 16384), object_pairs_hook=_unique)
        scope = frozen.get("scope") if isinstance(frozen, dict) else None
        _site_scope(scope)
        marker, model = frozen.get("acceptance_probe_id"), frozen.get("served_model_name")
        if (set(frozen) != _pinned_fields(frozen, _baseline_fields(scope["role"])) or scope["task_id"] != task_id or scope["run_id"] != run_id
                or not isinstance(marker, str) or not re.fullmatch(r"[0-9a-f]{32}", marker)
                or not isinstance(model, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", model)
                or not _valid_namespace(frozen["site_netns"]) or not isinstance(frozen["boot_id"], str)
                or not re.fullmatch(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", frozen["boot_id"])
                or type(frozen["lease_deadline"]) not in (int, float) or not math.isfinite(frozen["lease_deadline"])
                or ("router_port" in frozen and (type(frozen["router_port"]) is not int or not 1024 <= frozen["router_port"] <= 65535))):
            raise ValueError("Invalid prelaunch observer binding")
        raw = _read(directory / (run_id + ".baseline"), 2 * 1024 * 1024)
        _verified_baseline(raw, frozen["baseline_sha256"])
        snapshot = _json(frozen)
        with self._db(write=True) as db:
            if not self._live(frozen):
                raise ValueError("Original observer lease or boot is no longer current")
            pending = db.execute("SELECT * FROM baseline_requests WHERE run_id=?", (run_id,)).fetchone()
            if pending:
                binding = json.loads(pending["binding"])
                if (pending["boot"] != frozen["boot_id"] or pending["expires"] <= self.clock()
                        or pending["monotonic_deadline"] <= time.monotonic()
                        or _slice_binding(scope["role"], binding) != _slice_binding(scope["role"], frozen)
                        or _dp_binding(scope["role"], binding) != _dp_binding(scope["role"], frozen)
                        or any(frozen.get(key) != value for key, value in binding.items())):
                    raise ValueError("Prelaunch sample differs from the pending Host request")
            existing = db.execute("SELECT lifecycle,frozen FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if existing:
                if existing["lifecycle"] != "baselined" or existing["frozen"] != snapshot:
                    raise ValueError("Prelaunch baseline cannot replace an existing run or observation")
            else:
                if (not pending and "head_slice_sources" in frozen
                        and frozen["head_slice_sources"] != head_slice_sources(scope["role"], aux_protocol=frozen.get("pd_aux_protocol"))):
                    raise ValueError("Previous head-slice sources require the original sampling request")
                try:
                    db.execute("""INSERT INTO runs(run_id,scope,frozen,baseline,probe_id,lifecycle)
                        VALUES(?,?,?,?,?,'baselined')""", (run_id, _json(scope), snapshot, raw, marker))
                except sqlite3.IntegrityError:
                    raise ValueError("Observer marker already belongs to another run") from None
                self._event(db, run_id, "baseline_recorded")
            db.execute("DELETE FROM baseline_requests WHERE run_id=?", (run_id,))
        return {"state_sha256": frozen["baseline_sha256"]}

    def _await_local_sample(self, scope, body, until):
        if type(body) is not dict:
            raise ValueError("Invalid independent baseline sampling request")
        node = body.get("node")
        marker, model, lease = (body.get(k) for k in ("acceptance_probe_id", "served_model_name", "lease_deadline"))
        now = self.clock()
        if (not isinstance(node, dict) or node.get("role") != scope["role"] or node.get("server_id") != scope["server_id"]
                or type(marker) is not str or not re.fullmatch("[0-9a-f]{32}", marker)
                or type(model) is not str or not re.fullmatch("[A-Za-z0-9_.-]{1,80}", model)
                or type(lease) not in (float, int) or not math.isfinite(lease) or not now < lease <= now + 14400):
            raise ValueError("Invalid independent baseline sampling request")
        binding = {"scope": scope, "acceptance_probe_id": marker, "served_model_name": model, "lease_deadline": lease}
        binding.update(_slice_binding(scope["role"], body))
        binding.update(_dp_binding(scope["role"], body))
        if "rdma_model" in body:
            binding["rdma_model"] = rdma_model_material(body["rdma_model"], scope["role"])
        if scope["role"] == "prefill":
            port = node["ports"].get("router") if isinstance(node.get("ports"), dict) else None
            if type(port) is not int or not 1024 <= port <= 65535:
                raise ValueError("Invalid original router port")
            binding["router_port"] = port
        run_id, boot = scope["run_id"], self.boot_id()
        expires = min(lease, until, now + SITE_TIMEOUTS["baseline"])
        # Cap even a backwards wall-clock adjustment. A duplicate cannot extend the original call.
        end = time.monotonic() + (expires - now)
        with self._db(write=True) as db:
            if db.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone():
                return  # The caller now validates the frozen original and lifecycle.
            existing = db.execute("SELECT * FROM baseline_requests WHERE run_id=?", (run_id,)).fetchone()
            if existing:
                if existing["binding"] != _json(binding) or existing["boot"] != boot:
                    raise ValueError("Original sampling request already bound to another scope or marker")
                expires = min(expires, existing["expires"])
                end = min(end, existing["monotonic_deadline"])
            else:
                if ("head_slice_sources" in body
                        and body["head_slice_sources"] != head_slice_sources(scope["role"], aux_protocol=body.get("pd_aux_protocol"))):
                    raise ValueError("Invalid role sources in the head-slice baseline request")
                if db.execute("""SELECT COUNT(*) FROM baseline_requests
                    WHERE boot=? AND expires>? AND monotonic_deadline>?""", (boot, self.clock(), time.monotonic())).fetchone()[0] >= 32:
                    raise ValueError("Independent baseline sampler is at capacity")
                db.execute("INSERT INTO baseline_requests VALUES(?,?,?,?,?)", (run_id, _json(binding), boot, expires, end))
        while True:
            wall, elapsed = self.clock(), time.monotonic()
            if wall >= expires or elapsed >= end:
                break
            with self._db() as db:
                if db.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone():
                    return
            time.sleep(0.05)
        with self._db(write=True) as db:
            db.execute("""UPDATE baseline_requests SET monotonic_deadline=0 WHERE run_id=? AND boot=?
                AND (expires<=? OR monotonic_deadline<=?)""", (run_id, boot, wall, elapsed))
        raise TimeoutError("Independent sampler did not capture this baseline in time")

    def baseline(self, request, *, await_sample=False):
        """Serve the Host baseline RPC from previously recorded local evidence."""
        if (not isinstance(request, dict) or request.get("protocol") != "pilot-pd-site-v1"
                or request.get("action") != "baseline" or not isinstance(request.get("nonce"), str)
                or not re.fullmatch(r"[0-9a-f]{32}", request["nonce"])):
            raise ValueError("Invalid observer baseline request")
        scope, body = request.get("scope"), request.get("body")
        _site_scope(scope)
        until = request.get("expires_at")
        if type(until) not in (float, int) or not math.isfinite(until) or until <= self.clock():
            raise ValueError("Observer baseline request expired")
        if await_sample:
            self._await_local_sample(scope, body, until)
        with self._db() as db:
            row = db.execute("SELECT frozen,baseline FROM runs WHERE run_id=? AND scope=? AND lifecycle='baselined'",
                             (scope["run_id"], _json(scope))).fetchone()
            if not row:
                raise ValueError("Prelaunch baseline is not available for this run")
            original = json.loads(row["frozen"])
            node = body.get("node") if isinstance(body, dict) else None
            if (not self._live(original) or not isinstance(node, dict)
                    or node.get("role") != scope["role"] or node.get("server_id") != scope["server_id"]
                    or any(body.get(k) != original[k] for k in ("acceptance_probe_id", "served_model_name"))
                    or type(body.get("lease_deadline")) not in (int, float) or body["lease_deadline"] != original["lease_deadline"]
                    or (scope["role"] == "prefill" and (not isinstance(node.get("ports"), dict)
                        or type(node["ports"].get("router")) is not int or node["ports"]["router"] != original["router_port"]))):
                raise ValueError("Baseline request differs from original local enrollment")
            if ("rdma_model" in body or "rdma_model" in original) and body.get("rdma_model") != original.get("rdma_model"):
                raise ValueError("Managed model baseline differs from the requested original enrollment")
            if _dp_binding(scope["role"], original) != _dp_binding(scope["role"], body):
                raise ValueError("DP2 baseline differs from the original diagnostic enrollment")
            if any((key in body) != (key in original) or body.get(key) != original.get(key)
                   for key in ("head_slice_sources", "pd_aux_protocol")):
                raise ValueError("Head-slice baseline differs from the requested original enrollment")
            _verified_baseline(row["baseline"], original["baseline_sha256"])
            return {"state_sha256": original["baseline_sha256"]}

    def register_from_site(self, task_id, run_id):
        """Bind the actual router to the original prelaunch bytes or a legacy probe-only enrollment."""
        directory = self._enrollment_dir(task_id, run_id)
        frozen = json.loads(_read(directory / (run_id + ".json"), 16384), object_pairs_hook=_unique)
        fields = {"scope", "acceptance_probe_id", "served_model_name", "router_port", "router_netns", "site_netns",
                  "router_identity", "router_watch", "lease_deadline", "boot_id", "baseline_sha256"}
        if not isinstance(frozen, dict) or set(frozen) != _pinned_fields(frozen, fields):
            raise ValueError("Invalid trusted observer enrollment")
        scope = frozen["scope"]
        validate_probe_scope(scope)
        probe_id = frozen["acceptance_probe_id"]
        router = frozen["router_identity"]
        watch = frozen["router_watch"]
        if (not isinstance(watch, dict) or set(watch) != {"init_pid", "role_pids"}
                or not isinstance(watch["role_pids"], list) or not 1 <= len(watch["role_pids"]) <= 128
                or any(type(pid) is not int or not 0 < pid < 2**31 for pid in [watch["init_pid"], *watch["role_pids"]])
                or len(set(watch["role_pids"])) != len(watch["role_pids"])):
            raise ValueError("Invalid original router process identities")
        probe_body(probe_id, frozen["served_model_name"], frozen["router_port"], router)
        if (scope["task_id"] != task_id or scope["run_id"] != run_id
                or not isinstance(router, dict) or set(router) != {"container_id", "runtime_sha256"}
                or any(not isinstance(v, str) or not re.fullmatch(r"[a-f0-9]{64}", v) for v in router.values())
                or not all(_valid_namespace(frozen[key]) for key in ("router_netns", "site_netns"))
                or frozen["router_netns"] == frozen["site_netns"]
                or type(frozen["lease_deadline"]) not in (int, float) or not math.isfinite(frozen["lease_deadline"])
                or not isinstance(frozen["boot_id"], str) or not re.fullmatch(
                    "[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", frozen["boot_id"])):
            raise ValueError("Invalid original node, lease or router binding")
        record = _json(frozen)
        router_key = _json([frozen["boot_id"], frozen["router_netns"]])
        with self._db(write=True) as db:
            if not self._live(frozen):
                raise ValueError("Original observer lease or boot is no longer current")
            row = db.execute("SELECT frozen,lifecycle,baseline FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if row and row["lifecycle"] == "baselined":
                binding = {k: frozen[k] for k in _pinned_fields(frozen, _baseline_fields("prefill"))}
                if row["frozen"] != _json(binding):
                    raise ValueError("Router enrollment differs from the frozen prelaunch baseline")
                _verified_baseline(row["baseline"], frozen["baseline_sha256"])
                try:
                    db.execute("UPDATE runs SET frozen=?,router_key=?,lifecycle='active' WHERE run_id=?",
                               (record, router_key, run_id))
                except sqlite3.IntegrityError:
                    raise ValueError("Observer router already belongs to another run") from None
                self._event(db, run_id, "enrolled")
            elif row:
                if row["lifecycle"] != "active" or row["frozen"] != record:
                    raise ValueError("Observer run already fenced or bound to another enrollment")
            else:
                # Older standalone HTTP observers can still enroll. They have no prelaunch receipt.
                if {"rdma_sender_vf", "head_slice_sources", "pd_dp_protocol"} & frozen.keys() or (directory / (run_id + ".before.json")).exists():
                    raise ValueError("Capture the trusted prelaunch baseline before enrolling the router")
                baseline = _read(directory / (run_id + ".baseline"), 2 * 1024 * 1024)
                _verified_baseline(baseline, frozen["baseline_sha256"])
                try:
                    db.execute("""INSERT INTO runs(run_id,scope,frozen,baseline,probe_id,router_key,lifecycle)
                        VALUES(?,?,?,?,?,?,'active')""", (run_id, _json(scope), record, baseline, probe_id,
                            router_key))
                except sqlite3.IntegrityError:
                    raise ValueError("Observer marker or router already belongs to another run") from None
                self._event(db, run_id, "enrolled")
        return self.record(scope)

    def lookup_run(self, task_id, run_id):
        with self._db() as db:
            row = db.execute("SELECT frozen FROM runs WHERE run_id=? AND lifecycle='active'", (run_id,)).fetchone()
        if row:
            frozen = json.loads(row["frozen"])
            if frozen["scope"]["task_id"] == task_id and self._live(frozen):
                return frozen
        return None

    def claim_probe(self, scope, probe_id):
        validate_probe_scope(scope)
        with self._db(write=True) as db:
            row = db.execute("""SELECT frozen FROM runs WHERE run_id=? AND scope=? AND probe_id=?
                AND lifecycle='active' AND probe_state='unclaimed'""",
                (scope["run_id"], _json(scope), probe_id)).fetchone()
            if not row or not self._live(json.loads(row["frozen"])):
                return False
            db.execute("UPDATE runs SET probe_state='unknown' WHERE run_id=?", (scope["run_id"],))
            self._event(db, scope["run_id"], "claimed")
        return True

    def probe(self, request):
        """Called by the authenticated site service from the original, retained router netns."""
        result = probe_site_http(request, self.lookup_run, self.claim_probe)
        scope = request["scope"]
        with self._db(write=True) as db:
            row = db.execute("""SELECT frozen,lifecycle FROM runs WHERE run_id=? AND scope=?
                AND probe_id=? AND probe_state='unknown'""",
                (scope["run_id"], _json(scope), result["request_id"])).fetchone()
            if not row:
                raise ValueError("Original observer claim unavailable")
            live = row["lifecycle"] == "active" and self._live(json.loads(row["frozen"]))
            db.execute("UPDATE runs SET probe_state='completed',result=? WHERE run_id=?",
                       (_json(result), scope["run_id"]))
            self._event(db, scope["run_id"], "completed" if live else "completed_after_close")
        if not live:
            raise ValueError("Original probe completed after fence or lease expiration")
        return result

    def fence(self, scope):
        """Freeze an existing or not-yet-enrolled operation from the local lifecycle controller."""
        _site_scope(scope)
        run_id, identity = scope["run_id"], _json(scope)
        with self._db(write=True) as db:
            pending = db.execute("SELECT binding FROM baseline_requests WHERE run_id=?", (run_id,)).fetchone()
            if pending:
                if json.loads(pending["binding"])["scope"] != scope:
                    raise ValueError("Observer scope differs from the pending baseline request")
                db.execute("DELETE FROM baseline_requests WHERE run_id=?", (run_id,))
            row = db.execute("SELECT scope,lifecycle FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if row and row["scope"] != identity:
                raise ValueError("Observer scope differs from original run")
            if not row:
                db.execute("INSERT INTO runs(run_id,scope,lifecycle) VALUES(?,?,'fenced')", (run_id, identity))
            elif row["lifecycle"] in {"baselined", "active"}:
                db.execute("UPDATE runs SET lifecycle='fenced' WHERE run_id=?", (run_id,))
            else:
                return
            self._event(db, run_id, "fenced")

    def retire(self, scope):
        _site_scope(scope)
        run_id = scope["run_id"]
        with self._db(write=True) as db:
            row = db.execute("SELECT lifecycle FROM runs WHERE run_id=? AND scope=?", (run_id, _json(scope))).fetchone()
            if not row or row["lifecycle"] not in {"fenced", "retired"}:
                raise ValueError("Fence the original observer enrollment before retirement")
            if row["lifecycle"] == "fenced":
                db.execute("DELETE FROM online_requests WHERE run_id=?", (run_id,))
                db.execute("UPDATE runs SET lifecycle='retired' WHERE run_id=?", (run_id,))
                self._event(db, run_id, "retired")

    def mark_observation_closed(self, scope):
        """Record the first completed Host close, after the local capture has stopped."""
        _site_scope(scope)
        run_id = scope["run_id"]
        with self._db(write=True) as db:
            row = db.execute("SELECT lifecycle FROM runs WHERE run_id=? AND scope=?",
                             (run_id, _json(scope))).fetchone()
            if not row or row["lifecycle"] not in {"fenced", "retired"}:
                raise ValueError("Original observer window has not been fenced")
            if not db.execute("SELECT 1 FROM events WHERE run_id=? AND kind='observation_closed'", (run_id,)).fetchone():
                self._event(db, run_id, "observation_closed")

    def record(self, scope):
        """Local audit. Retirement closes observation and preserves uncertain HTTP outcomes."""
        _site_scope(scope)
        with self._db() as db:
            db.execute("BEGIN")
            row = db.execute("SELECT lifecycle,probe_state,result,frozen FROM runs WHERE run_id=? AND scope=?",
                             (scope["run_id"], _json(scope))).fetchone()
            if not row:
                raise ValueError("Unknown observer run scope")
            events = db.execute("SELECT kind,recorded_at FROM events WHERE run_id=? ORDER BY seq", (scope["run_id"],))
            return {"scope": scope, "lifecycle": row["lifecycle"], "probe_state": row["probe_state"],
                    "enrollment": json.loads(row["frozen"]) if row["frozen"] else None,
                    "completion": json.loads(row["result"]) if row["result"] else None,
                    "events": [dict(event) for event in events]}

    def original_baseline(self, scope):
        _site_scope(scope)
        with self._db() as db:
            row = db.execute("SELECT baseline,frozen FROM runs WHERE run_id=? AND scope=?", (scope["run_id"], _json(scope))).fetchone()
        if not row or row["baseline"] is None:
            raise ValueError("Unknown observer baseline")
        return _verified_baseline(row["baseline"], json.loads(row["frozen"])["baseline_sha256"])


def main(argv=None):
    parser = argparse.ArgumentParser(description="Site-local PD observer enrollment and one-shot probe")
    parser.add_argument("--state-dir", required=True)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("capture-baseline", "register"):
        enroll = actions.add_parser(action)
        enroll.add_argument("--task-id", required=True)
        enroll.add_argument("--run-id", required=True)
    for action in ("init", "pending-baselines", "baseline", "probe", "fence", "retire", "record"):
        actions.add_parser(action)
    args = parser.parse_args(argv)
    store = PDObserverStore(args.state_dir, initialize=args.action == "init")
    if args.action == "init":
        result = {"initialized": True}
    elif args.action == "pending-baselines":
        result = store.pending_baselines()
    elif args.action == "capture-baseline":
        result = store.capture_baseline(args.task_id, args.run_id)
    elif args.action == "register":
        result = store.register_from_site(args.task_id, args.run_id)
    else:
        data = sys.stdin.buffer.read(128 * 1024 + 1)
        if len(data) > 128 * 1024:
            raise ValueError("Observer input exceeds site protocol budget")
        value = json.loads(data, object_pairs_hook=_unique)
        if args.action in {"probe", "baseline"}:
            actual = store.probe(value) if args.action == "probe" else store.baseline(value)
            result = {key: value[key] for key in ("protocol", "action", "nonce", "scope")}
            result["result"] = actual
        else:
            if args.action == "fence":
                store.fence(value)
            elif args.action == "retire":
                store.retire(value)
            result = store.record(value)
    print(_json(result))


if __name__ == "__main__":
    main()
