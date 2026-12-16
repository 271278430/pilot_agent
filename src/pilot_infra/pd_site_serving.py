import base64
import hashlib
import http.client
import io
import json
import math
import re
import select
import socket
import threading
import time

from .inference_stream import GenerationStream
from .pd_site_probe import (
    CONCURRENT_PROTOCOL,
    ONLINE_PROTOCOLS,
    PATH,
    _current_netns,
    _reject_number,
    _unique,
    encode_generation,
    generation_body,
    generation_protocol,
    verified_probe_reply,
)
from .pd_site_protocol import online_rank_capture
from .pd_site_runtime import observe_runtime, verify_router_connection


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def _key(scope, body):
    fields = ("service_id", "request_id", "attempt")
    for key, pattern in zip(fields, (r"[a-zA-Z0-9_-]{1,64}", r"[a-zA-Z0-9_-]{1,100}", r"[a-f0-9]{32}"), strict=True):
        if type(body.get(key)) is not str or not re.fullmatch(pattern, body[key]):
            raise ValueError("Invalid online request binding")
    return scope["run_id"], *(body[k] for k in fields)


def _components(observer, scope, plan, *, receipt=None):
    if (type(plan) is not dict or _digest(plan) != scope["plan_digest"] or plan.get("pd_online_serving") is not True
            or plan.get("pd_online_protocol") not in ONLINE_PROTOCOLS or plan.get("mode") != "sglang_pd" or plan.get("pd_transport") != "ssh_tcp"):
        raise ValueError("This PD run has no approved online traffic")
    node, = [n for n in plan["nodes"] if n["role"] == scope["role"] and n["server_id"] == scope["server_id"]]
    record = observer._record(scope)
    frozen = record["enrollment"]
    if scope["role"] == "prefill" and (record["lifecycle"] != "active" or record["probe_state"] != "completed"
            or plan["served_model_name"] != frozen.get("served_model_name")
            or not verified_probe_reply(record.get("completion"), frozen["served_model_name"], frozen["acceptance_probe_id"], plan["pd_online_protocol"])):
        raise ValueError("Online PD requires its original accepted router")
    live = observer._readiness(scope, arm=False)
    if (set(live) != ({"engine", "router"} if scope["role"] == "prefill" else {"engine"})
            or any(v.get("state") != "ready" for v in live.values()) or live["engine"].get("gpu_ids") != node["gpu_ids"]
            or "router" in live and (live["router"]["port"] != frozen["router_port"] or live["router"]["port"] != node["ports"]["router"])):
        raise ValueError("Online PD generation or device binding changed")
    components = {role: {k: row[k] for k in ("container_id", "runtime_sha256")} for role, row in live.items()}
    if receipt is not None:
        body = {"engine_identity": components["engine"], "request_id": frozen["acceptance_probe_id"]}
        if scope["role"] == "prefill":
            original = observer._sealed_prefill(scope, body, frozen)
            saved = original["diagnostic"]
            if saved["status"] != "observed" or not all(row.get("transfer_source") for row in saved["ranks"]):
                raise ValueError("Online PD requires its sealed Prefill acceptance")
        else:
            original = saved = observer._sealed_decode(scope, body, frozen)
            if not all(row.get("received_content") and row.get("status") == "committed" for row in saved["ranks"]):
                raise ValueError("Online PD requires its sealed Decode acceptance")
        if len(saved["ranks"]) != len(node["gpu_ids"]) or _digest(original) != receipt:
            raise ValueError("Online PD acceptance does not cover the reviewed devices")
    return components, frozen


class StreamInput(io.RawIOBase):
    def __init__(self, sock, stream):
        self.source = sock.makefile("rb", buffering=0)
        self.stream = stream

    def makefile(self, mode):
        return io.BufferedReader(self)

    def readable(self):
        return True

    def readinto(self, buffer):
        while True:
            self.stream.check()
            if select.select([self.source], [], [], .25)[0]:
                return self.source.readinto(buffer)

    def close(self):
        self.source.close()
        super().close()


class OnlineStream:
    def __init__(self, model, deadline):
        self.stream = GenerationStream(model=model)
        self.lock = threading.RLock()
        self.stop = threading.Event()
        self.started = time.perf_counter()
        self.heartbeat = time.monotonic()
        self.end = self.heartbeat + deadline - time.time()
        self.deadline = deadline
        self.first = self.last = None
        self.chunks = 0
        self.status = "running"
        self.delivered = False
        self.channel = None
        self.worker = None
        self.protocol = None

    def sample(self):
        with self.lock:
            text, usage = self.stream.output, self.stream.usage
            n = usage.get("completion_tokens")
            return {"output_chars": len(text), "output_sha256": hashlib.sha256(text.encode()).hexdigest(), "content_chunks": self.chunks,
                    "ttft_ms": (self.first - self.started) * 1000 if self.first is not None else None,
                    "tpot_estimate_ms": (self.last - self.first) * 1000 / (n - 1) if self.chunks > 1 and type(n) is int and n > 1 else None,
                    "prompt_tokens": usage.get("prompt_tokens"), "completion_tokens": n,
                    **({"finish_reason": self.stream.finish} if self.stream.finish else {}),
                    **({"generation_protocol": self.protocol} if self.protocol else {})}

    def abort(self):
        self.stop.set()
        with self.lock:
            if self.channel is not None:
                try:
                    self.channel.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def check(self):
        now = time.monotonic()
        if self.stop.is_set() or now >= self.end or time.time() >= self.deadline or now - self.heartbeat >= 20:
            raise InterruptedError("Original online request expired")

    def consume(self, response, model, limit):
        lengths = response.headers.get_all("Content-Length", [])
        encodings = response.headers.get_all("Transfer-Encoding", [])
        if (response.status != 200 or response.getheader("Content-Type", "").split(";")[0].strip().lower() != "text/event-stream"
                or response.getheader("Content-Encoding", "identity").strip().lower() != "identity"
                or len(lengths) > 1 or lengths and encodings or encodings and [v.lower() for v in encodings] != ["chunked"]
                or lengths and (not re.fullmatch(r"[0-9]{1,8}", lengths[0]) or int(lengths[0]) > 512 << 10)):
            raise ValueError("Invalid router generation response")
        total = frames = 0
        seen_model = False
        while True:
            self.check()
            line = response.readline(65537)
            total += len(line)
            if not line or not line.endswith(b"\n") or len(line) > 65536 or total > 512 << 10:
                raise ValueError("Incomplete or oversized router stream")
            if not line.startswith(b"data:"):
                if line.strip() and not line.startswith(b":"):
                    raise ValueError("Unsupported router event")
                continue
            data = line[5:].strip()
            frames += 1
            if frames > 4096:
                raise ValueError("Router frame limit exceeded")
            with self.lock:
                if data == b"[DONE]":
                    if (not self.stream.response_id or not seen_model or not self.stream.output or not self.stream.finish
                            or not self.stream.completed_chat_usage(limit)):
                        raise ValueError("Incomplete router generation")
                    return
                frame = json.loads(data, object_pairs_hook=_unique, parse_constant=_reject_number)
                changed = self.stream.accept_chat(frame)
                if "model" in frame:
                    seen_model = seen_model or frame["model"] == model
                if changed:
                    self.last = time.perf_counter()
                    self.first = self.first or self.last
                    self.chunks += 1

    def send(self, frozen, body, valid):
        if (_current_netns() != frozen["router_netns"] or frozen["site_netns"] == frozen["router_netns"]
                or observe_runtime(frozen["router_watch"], frozen["router_netns"]) != frozen["router_identity"]):
            raise ValueError("Online request cannot reach its bound router namespace")
        self.check()
        conn = http.client.HTTPConnection("127.0.0.1", frozen["router_port"], timeout=min(5, self.end - time.monotonic()))
        conn.response_class = lambda sock, **options: http.client.HTTPResponse(StreamInput(sock, self), **options)
        done = threading.Event()

        def guard():
            while not done.wait(.5):
                try:
                    self.check()
                    valid()
                except Exception:
                    self.abort()
                    return

        guard_thread = threading.Thread(target=guard, daemon=True)
        guard_thread.start()
        try:
            conn.connect()
            with self.lock:
                self.channel = conn.sock.dup()
            self.check()
            conn.sock.settimeout(max(.01, self.end - time.monotonic()))
            verify_router_connection(frozen, conn.sock, self.deadline)
            valid()
            self.check()
            model = frozen["served_model_name"]
            payload = generation_body(model, body["attempt"], body["prompt"], body["max_tokens"], stream=True)
            encoded = encode_generation(payload)
            conn.request("POST", PATH, encoded, {"Content-Type": "application/json", "X-Request-ID": body["attempt"],
                                                 "Accept-Encoding": "identity"})
            with self.lock:
                self.protocol = generation_protocol(payload, encoded, version=body["plan"]["pd_online_protocol"])
            with conn.getresponse() as response:
                self.consume(response, model, body["max_tokens"])
            self.check()
            valid()
        finally:
            done.set()
            conn.close()
            with self.lock:
                if self.channel is not None:
                    self.channel.close()
                self.channel = None


class PDOnlineRequests:
    def __init__(self, observer):
        self.observer = observer
        self.store = observer.store
        self.lock = threading.RLock()
        self.changed = threading.Condition(self.lock)
        self.cleaner = None
        self.live = {}
        self.closed = False

    def close(self):
        with self.lock:
            self.closed = True
        self.close_run()

    def close_run(self, run_id=None):
        with self.lock:
            owned = [(key, stream) for key, stream in self.live.items() if run_id is None or key[0] == run_id]
            for _, stream in owned:
                stream.abort()
        end = time.monotonic() + 5
        for _, stream in owned:
            if stream.worker is not None:
                stream.worker.join(max(0, end - time.monotonic()))
        with self.lock:
            for key, stream in owned:
                if stream.worker is not None and stream.worker.is_alive():
                    raise TimeoutError("Original online request has not closed")
                if self.live.get(key) is stream:
                    del self.live[key]
            self.changed.notify_all()

    def release_outputs(self):
        with self.changed:
            while self.live and not self.closed:
                now = time.monotonic()
                deadlines = []
                for key, stream in list(self.live.items()):
                    if stream.status != "running":
                        end = min(stream.heartbeat + 20, stream.end)
                        if now >= end:
                            del self.live[key]
                        else:
                            deadlines.append(end)
                if self.live:
                    self.changed.wait(timeout=max(.01, min(deadlines) - now) if deadlines else None)
            self.cleaner = None

    def handle(self, request):
        scope, body, action = request["scope"], request["body"], request["action"]
        if action == "serving_identity" and (set(body) == {"plan", "receipt_sha256"} and type(body["receipt_sha256"]) is str
                                             or set(body) == {"plan", "runtime_only"} and body["runtime_only"] is True):
            identities, _ = _components(self.observer, scope, body["plan"], receipt=body.get("receipt_sha256"))
            capture = self.observer._captures.get(scope["run_id"])
            return {"components": identities, **({"rank_capture": True} if capture and capture.keep_channel and not capture.closed
                                                  and (body["plan"]["pd_online_protocol"] != CONCURRENT_PROTOCOL
                                                       or capture.concurrent_limit == body["plan"]["max_concurrency"])
                                                  and online_rank_capture(body["plan"]) else {})}
        if action in {"serving_arm_transfer", "serving_collect_transfer", "serving_cancel_transfer"}:
            return self.transfer(request)
        if scope["role"] != "prefill":
            raise ValueError("Online requests require the original Prefill router")
        key = _key(scope, body)
        names = {"service_id", "request_id", "attempt"}
        if action == "serving_begin" and set(body) == names | {"plan", "components", "prompt_b64", "max_tokens", "deadline", "receipt_sha256"}:
            return self.begin(scope, body, key)
        renew = action == "serving_read" and set(body) == names | {"renew"} and body["renew"] is True
        if action not in {"serving_read", "serving_cancel"} or set(body) != names and not renew:
            raise ValueError("Invalid online PD action")
        with self.lock, self.store._db(write=action == "serving_cancel") as db:
            run = db.execute("SELECT lifecycle FROM runs WHERE run_id=? AND scope=?",
                             (key[0], json.dumps(scope, sort_keys=True, separators=(",", ":")))).fetchone()
            if not run:
                raise ValueError("Original PD enrollment is unavailable")
            row = db.execute("SELECT * FROM online_requests WHERE run_id=? AND service=? AND request=? AND attempt=?", key).fetchone()
            stream = self.live.get(key)
            if action == "serving_cancel" and run["lifecycle"] == "active":
                if not row:
                    self.capacity(db, key[0], None)
                    db.execute("INSERT INTO online_requests VALUES(?,?,?,?,NULL,0,'cancelled',NULL)", key)
                elif row["status"] == "running":
                    db.execute("UPDATE online_requests SET status='cancelled' WHERE run_id=? AND attempt=?", (key[0], key[3]))
                if stream and stream.status == "running":
                    stream.abort()
                return {"status": row["status"] if row and row["status"] != "running" else "cancelled",
                        **({"sample": stream.sample()} if stream else {"sample": json.loads(row["result"])} if row and row["result"] else {})}
            if not row:
                return {"status": "unknown"}
            if row["status"] == "running" and stream and stream.status != "running":
                return {"status": "unknown"}
            if stream and run["lifecycle"] == "active" and time.time() < row["deadline"]:
                with stream.lock:
                    if renew and row["status"] == "running":
                        stream.heartbeat = time.monotonic()
                    elif renew:
                        stream.delivered = True
                    return {"status": row["status"], "sample": stream.sample(), **({"text": stream.stream.output} if renew else {})}
            return {"status": "unknown" if row["status"] == "running" else row["status"],
                    **({"sample": json.loads(row["result"])} if row["result"] else {})}

    def transfer(self, request):
        scope, body = request["scope"], request["body"]
        key = _key(scope, body)
        arm = request["action"] == "serving_arm_transfer"
        cancel = request["action"] == "serving_cancel_transfer"
        fields = {"plan", "service_id", "request_id", "attempt", "receipt_sha256", "engine_identity"}
        if set(body) != (fields | {"deadline"} if arm else fields) or not online_rank_capture(body["plan"]):
            raise ValueError("Invalid online transfer capture")
        concurrent = body["plan"]["pd_online_protocol"] == CONCURRENT_PROTOCOL
        if cancel and not concurrent:
            raise ValueError("Cancellation requires the concurrent observation protocol")
        components, frozen = _components(self.observer, scope, body["plan"], receipt=body["receipt_sha256"])
        if body["engine_identity"] != components["engine"] or key[-1] == frozen["acceptance_probe_id"]:
            raise ValueError("Original online transfer engine or attempt differs")
        capture = self.observer._captures.get(scope["run_id"])
        observe = {"request_id": key[-1], "engine_identity": components["engine"]}
        if capture and capture.keep_channel and not capture.closed:
            self.observer._readiness(scope)
            with capture.lock:
                if concurrent and capture.concurrent_limit != body["plan"]["max_concurrency"]:
                    raise ValueError("Original concurrent capture enrollment differs from the plan")
                if arm:
                    deadline = body["deadline"]
                    if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline > time.time() + 300:
                        raise ValueError("Invalid online transfer deadline")
                    if concurrent:
                        capture.arm_attempt(key, deadline)
                    else:
                        capture.start_online(key, deadline)
                    return {"armed": True}
                if cancel:
                    capture.cancel_attempt(key)
                    return {"cancelled": True}
                collect = {**request, "action": "collect", "body": observe}
                if concurrent:
                    capture.collect_attempt(key, collect)
                elif capture.online_key == key:
                    if scope["role"] == "prefill":
                        capture.collect_diagnostic(collect)
                    else:
                        capture.collect(collect)
        if arm or cancel:
            raise ValueError("Original online capture channel is unavailable")
        read = self.observer._sealed_prefill if scope["role"] == "prefill" else self.observer._sealed_decode
        receipt = read(scope, observe, frozen, key)
        if concurrent:
            return {**receipt, "capture_window": self.observer._sealed_online_window(scope, observe, frozen, key, receipt)}
        return receipt

    def capacity(self, db, run_id, concurrency, *, protocol=None):
        count, active = db.execute("SELECT count(*),count(*) FILTER (WHERE status='running' AND deadline>?) "
                                   "FROM online_requests WHERE run_id=?", (time.time(), run_id)).fetchone()
        if count >= 4096 or concurrency is not None and active >= concurrency:
            raise ValueError("Approved PD request capacity exhausted")
        if concurrency is None:
            return
        if protocol == CONCURRENT_PROTOCOL:
            occupied = db.execute("SELECT count(*) FROM online_requests WHERE run_id=? AND binding IS NOT NULL AND status!='succeeded'",
                                  (run_id,)).fetchone()[0]
            if occupied >= concurrency:
                raise ValueError("Approved PD request capacity has no confirmed free slot")
            return
        for row in db.execute("SELECT * FROM online_requests WHERE run_id=? AND binding IS NOT NULL AND status!='succeeded' LIMIT 9", (run_id,)):
            stream = self.live.get((run_id, row["service"], row["request"], row["attempt"]))
            if row["status"] != "running" or row["deadline"] <= time.time() or not stream or stream.status != "running":
                raise ValueError("An earlier PD generation has no confirmed completion")

    def begin(self, scope, body, key):
        plan = body["plan"]
        if type(body["receipt_sha256"]) is not str or type(body["prompt_b64"]) is not str or len(body["prompt_b64"]) > 87384:
            raise ValueError("Invalid online prompt or acceptance binding")
        prompt = base64.b64decode(body["prompt_b64"], validate=True)
        if not 0 < len(prompt) <= 65536:
            raise ValueError("Invalid online prompt size")
        body = {**body, "prompt": prompt.decode("utf-8")}
        components, frozen = _components(self.observer, scope, plan, receipt=body["receipt_sha256"])
        deadline = body["deadline"]
        if (components != body["components"] or type(deadline) not in (float, int) or not math.isfinite(deadline)
                or not time.time() < deadline <= min(frozen["lease_deadline"], time.time() + 300)
                or type(body["max_tokens"]) is not int or not 1 <= body["max_tokens"] <= plan["max_new_tokens"]):
            raise ValueError("Online generation differs from the approved identity or limits")
        binding = _digest(body)
        with self.lock:
            if self.closed:
                raise ValueError("PD observer is shutting down")
            with self.store._db(write=True) as db:
                run = db.execute("SELECT scope,lifecycle,probe_state FROM runs WHERE run_id=?", (key[0],)).fetchone()
                if not run or json.loads(run["scope"]) != scope or run["lifecycle"] != "active" or run["probe_state"] != "completed":
                    raise ValueError("PD router is no longer accepting this run")
                prior = db.execute("SELECT * FROM online_requests WHERE run_id=? AND service=? AND request=?", key[:3]).fetchone()
                if prior:
                    if prior["attempt"] != key[3] or prior["binding"] != binding:
                        raise ValueError("Online PD attempt was already bound or cancelled")
                    return {"status": "unknown" if prior["status"] == "running" and key not in self.live else prior["status"]}
                self.capacity(db, key[0], plan["max_concurrency"], protocol=plan["pd_online_protocol"])
                if len(self.live) >= 64:
                    released = next((k for k, v in self.live.items() if v.delivered and v.status != "running"), None)
                    if released is None:
                        raise ValueError("PD observer stream capacity exhausted")
                    del self.live[released]
                db.execute("INSERT INTO online_requests VALUES(?,?,?,?,?,?,'running',NULL)", (*key, binding, deadline))
            stream = self.live[key] = OnlineStream(frozen["served_model_name"], deadline)
            stream.worker = threading.Thread(target=self.run, args=(scope, key, frozen, body, stream), daemon=True)
            try:
                if self.cleaner is None:
                    cleaner = threading.Thread(target=self.release_outputs, daemon=True)
                    cleaner.start()
                    self.cleaner = cleaner
                stream.worker.start()
            except RuntimeError:
                del self.live[key]
                self.changed.notify_all()
                raise
        return {"status": "running"}

    def run(self, scope, key, frozen, body, stream):
        def current():
            live, _ = _components(self.observer, scope, body["plan"])
            if live != body["components"]:
                raise ValueError("Original online PD processes changed")

        try:
            stream.send(frozen, body, current)
            status = "succeeded"
        except Exception:
            status = "failed"
        with self.lock:
            try:
                with self.store._db(write=True) as db:
                    db.execute("UPDATE online_requests SET status=CASE WHEN status='running' THEN ? ELSE status END,result=? "
                               "WHERE run_id=? AND attempt=? AND status IN ('running','cancelled')",
                               (status, json.dumps(stream.sample()), key[0], key[3]))
                stream.status = status
            except Exception:
                stream.status = "unknown"
            stream.heartbeat = time.monotonic()
            self.changed.notify_all()
