import hashlib
import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from pilot_infra.engine import QUALITY, SGLangEngine
from pilot_infra.operator_experiment import LOCAL_CHECKS
from pilot_infra.store import digest
from pilot_infra.worker import run
from tests.test_pilot_infra import plan, start
from tests.test_resource_authority import approved, fixture, proposal
from tests.test_serving_control import route_ids


@pytest.mark.pilot_scenario("online_optimization", workflow="tuning_canary_rollback")
def test_authorized_tuning_http_traffic_canary_recovery_and_retirement(tmp_path, monkeypatch):
    infra, resources, observation = fixture(tmp_path)
    for card in observation["gpus"]:
        card.update(uuid="GPU-" + str(card["index"]), driver="1.0")
    observation["gpu_processes"][0]["gpu_uuid"] = observation["gpus"][0]["uuid"]
    registered = resources.registry.get(plan()["machine_id"])
    resources.registry.policy({"server_id": registered["id"], "expected_revision": registered["revision"],
                               "policy": {**registered["policy"], "approvable_gpu_ids": [1, 2, 7]}})
    resources.observe({"server_id": plan()["machine_id"]})
    live, failures, received = {}, {}, []
    outstanding, release = threading.Event(), threading.Event()
    answers = dict(zip((q[0] for q in QUALITY), ["A", "4", "猫", '{"ok":true}'], strict=True))

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            task, route = self.path.strip("/").split("/", 1)
            self.send_response(200)
            self.end_headers()
            if route == "server_info":
                self.wfile.write(json.dumps(live[task]["settings"]).encode())

        def do_POST(self):
            task, route = self.path.strip("/").split("/", 1)
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            received.append((task, self.headers["X-Request-ID"], route))
            self.send_response(200)
            self.end_headers()
            rid = uuid.uuid4().hex
            if route == "generate":
                if live[task]["settings"]["max_running_requests"] == 8:
                    time.sleep(.20)
                tokens = body["sampling_params"]["max_new_tokens"]
                chunks = [{"text": "x", "meta_info": {"id": rid, "prompt_tokens": len(body["input_ids"]), "completion_tokens": tokens,
                           "cached_tokens": 0, "finish_reason": {"type": "length"}}}]
            else:
                prompt = body["messages"][0]["content"]
                output = failures.get(task, {}).get(prompt, answers.get(prompt, "ok"))
                chunks = [{"id": rid, "model": body["model"], "choices": [{"delta": {"content": output}}]},
                          {"id": rid, "model": body["model"], "choices": [{"finish_reason": "stop"}],
                           "usage": {"completion_tokens": 1, "prompt_tokens": 2}}]
                if prompt == "in flight":
                    outstanding.set()
                    release.wait(45)
            for chunk in chunks:
                self.wfile.write(b"data: " + json.dumps(chunk).encode() + b"\n\n")
            self.wfile.write(b"data: [DONE]\n\n")

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        runner = threading.Thread(target=server.serve_forever, daemon=True)
        runner.start()

        class Engine(SGLangEngine):
            def endpoint(self):
                return f"http://127.0.0.1:{server.server_port}/" + self.task["id"]

            def launch(self, cancelled):
                candidate, tid = self.candidate, self.task["id"]
                live[tid] = {"settings": {"max_running_requests": candidate["serving"]["max_running_requests"]},
                    "identity": {"passed": True, "docker": True, "runtime": "docker", "engine": "sglang",
                    "container_id": uuid.uuid4().hex, "started_at": str(time.time()), "config_digest": candidate["digest"],
                    "model_manifest": candidate["model_manifest_digest"], "image": candidate["image_digest"],
                    "device_uuid_digest": digest(["GPU-" + str(i) for i in self.task["plan"]["gpu_ids"]]),
                    "checks": dict.fromkeys(LOCAL_CHECKS, True)}}
                return {"passed": True, "identity": self.verify_identity()}

            def verify_identity(self, ready=True):
                return live.get(self.task["id"], {}).get("identity", {"passed": False})

            def stop(self):
                live.pop(self.task["id"], None)

            def logs(self):
                return ""

        infra.engine_factory = Engine
        monkeypatch.setattr("pilot_infra.worker.machine_probe", lambda: {"gpu": {"exit_code": 0, "stdout": "\n".join(
            f"{i}, GPU-{i}, Test device, 1.0, 81920, 70000, 1" for i in (1, 2))}})
        def settle(job):
            return run(tmp_path, job, Engine, lambda *args: {})
        def serving(action, **args):
            return infra.dispatch("infra-serving-" + action, "", "owner", {"service_id": "chat", **args})
        def optimize(action, **args):
            return infra.dispatch("infra-optimization-" + action, "", "owner", args)
        def deploy(gpu, diagnose=False):
            load = {"concurrency": [1], "input_lengths": [16], "requests_per_case": 2, "max_new_tokens": 8, "burst_interval_ms": 20}
            task = start(infra, approved(resources, proposal(resources, "session-" + str(gpu), plan=plan(
                gpu_ids=[gpu], workload=load, serving={"max_running_requests": 8}))))
            tid = task["id"]
            c = infra.candidate(task, {"request_id": uuid.uuid4().hex, "serving": task["plan"]["serving"], "reason": "supervised base release"})
            settle(infra.submit(task, "launch", c["id"])["job_id"])
            if diagnose:
                failures[tid] = {QUALITY[0][0]: "incorrect"}
                fail = infra.submit(task, "test", c["id"])["job_id"]
                assert not settle(fail)["passed"]
                evidence = optimize("inspect", task_id=tid)["diagnostics"][0]
                assert evidence["job_id"] == fail and evidence["finding"] == "quality"
                failures[tid].clear()
            operation = infra.submit(task, "test", c["id"])["job_id"]
            assert settle(operation)["passed"]
            return tid, operation
        def stored_result(tid, job):
            blob = infra.store.path(tid, f"jobs/{job}/result.json").read_bytes()
            assert hashlib.sha256(blob).hexdigest() == infra.store.operation(job)["data"]["result"]["evidence_sha256"]
            return json.loads(blob)
        def member(view, tid):
            return next(item for item in view["members"] if item["task_id"] == tid)
        try:
            original, _ = deploy(1)
            serving("create", task_id=original)
            target, baseline = deploy(2, diagnose=True)
            experiment = optimize("prepare", task_id=target, baseline_job_id=baseline, request_id="review-scheduler",
                                  factor="max_running_requests", value=4, objective="ttft_p95_ms", minimum_gain_pct=1.0,
                                  maximum_rollback_regression_pct=10.)
            ref = {"task_id": target, "experiment_id": experiment["experiment_id"]}
            def advance_stage(stage):
                current = optimize("advance", **ref)
                assert current["status"] == stage + "_pending"
                settle(current["jobs"][stage])
                return current["jobs"][stage]
            advance_stage("launch")
            reference = max(row["ttft_ms"] for row in stored_result(target, baseline)["cases"][0]["rows"])
            for stage in ("test", "confirm"):
                measured_job = advance_stage(stage)
                observed = max(row["ttft_ms"] for row in stored_result(target, measured_job)["cases"][0]["rows"])
                report = optimize("inspect", **ref)
                if stage == "test":
                    with pytest.raises(ValueError, match="needs independent confirmation"):
                        infra.finish(infra.store.get(target))
                    with pytest.raises(ValueError, match="needs independent confirmation"):
                        serving("release", expected_revision=1, request_id="early-release", candidate_task_id=target)
                if (reference - observed) / reference * 100 < 1.0:
                    assert report["status"] == "rollback_required" and report["assessment"]["accepted"] is False
                    advance_stage("rollback")
                    advance_stage("rollback_test")
                    break
                assert report["status"] == ("confirm_required" if stage == "test" else "accepted")
            measured = optimize("inspect", **ref)
            if measured["status"] == "accepted":
                assert measured["capacity_validation"]["holdout_job_id"] == measured["jobs"]["confirm"]
                expected = measured["candidate_id"]
            else:
                assert measured["status"] == "restored"
                expected = measured["baseline_candidate"]
            assert infra.store.get(target)["state"]["service_candidate"] == expected
            assert [m["task_id"] for m in serving("view")["members"]] == [original]
            serving("release", expected_revision=1, request_id="canary-release", candidate_task_id=target, steps=[50, 100],
                    min_samples=1, min_quality_rate=1.0, max_p95_ms=20000)
            failures[target]["live check"] = "regression"
            for lane, rid in route_ids().items():
                result = serving("generate", request_id=rid, prompt="live check", expected_output="ok")
                assert result["lane"] == lane
            assert serving("reconcile")["release"]["reason"] == "quality_rate"
            stop = member(serving("reconcile"), target)
            settle(stop["job_id"])
            ready = serving("reconcile")
            assert {m["task_id"]: m["phase"] for m in ready["members"]} == {original: "ready", target: "released"}
            incident, = ready["alerts"]
            assert incident["kind"] == "output_mismatch" and incident["occurrences"] == 1
            trace = serving("view", request_id=incident["request_id"])["receipt"]
            assert trace["task_id"] == target and trace["attempt_id"] == incident["attempt_id"]
            assert trace["identity_before_send"] and trace["identity_after_stream"]
            assert trace["deployment"]["allocated_gpu_ids"] == [2]
            assert stored_result(target, trace["deployment"]["test_id"])["passed"]
            with ThreadPoolExecutor(1) as pool:
                ongoing = pool.submit(serving, "generate", request_id="before-drain", prompt="in flight", timeout_seconds=60)
                assert outstanding.wait(20)
                assert serving("retire", expected_revision=ready["revision"], request_id="retire-service")["lifecycle"] == "retiring"
                assert serving("generate", request_id="after-drain", prompt="late")["reason"] == "service_retiring"
                assert member(serving("reconcile"), original)["job_id"] is None
                release.set()
                assert ongoing.result(20)["task_id"] == original
            settle(member(serving("reconcile"), original)["job_id"])
            assert serving("reconcile")["lifecycle"] == "retired" and not live
            for tid, count, correct in ((original, 2, 1), (target, 1, 0)):
                allocation = optimize("inspect", task_id=tid)["allocation"]
                online = allocation["online_requests"]
                assert online["assigned"] == online["succeeded"] == count and online["unresolved"] == 0
                assert online["quality_checked"] == 1 and online["quality_passed"] == correct
                assert online["gpu_seconds_per_success"] == pytest.approx(allocation["gpu_seconds"] / count)
            assert len({rid for _, rid, _ in received}) == len(received)
            with infra.store.db() as db:
                assert not db.execute("SELECT 1 FROM locks WHERE task_id IN (?,?)", (target, original)).fetchone()
                allocations = db.execute("SELECT * FROM gpu_reservations WHERE task_id IN (?,?)", (target, original)).fetchall()
                assert {r["task_id"] for r in allocations} == {target, original} and all(r["released"] >= r["acquired"] for r in allocations)
                assert not db.execute("SELECT 1 FROM operations WHERE status IN ('submitted','running','unknown')").fetchone()
                requests = db.execute("SELECT status,task_id,attempt_id FROM serving_requests WHERE service_id='chat'").fetchall()
                assert sorted(r["status"] for r in requests) == ["rejected", "succeeded", "succeeded", "succeeded"]
                archived = [(r["task_id"], r["attempt_id"], "v1/chat/completions") for r in requests if r["attempt_id"]]
                for row in db.execute("SELECT id,task_id FROM operations WHERE action='test'"):
                    raw = stored_result(row["task_id"], row["id"])
                    assert raw["job_id"] == row["id"]
                    archived.extend((row["task_id"], q["client_request_id"], "v1/chat/completions") for q in raw["quality"])
                    archived.extend((row["task_id"], s["client_request_id"], "generate") for case in raw["cases"] for s in [*case["warmup"], *case["rows"]])
                assert sorted(archived) == sorted(received)
        finally:
            release.set()
            server.shutdown()
            runner.join(5)
            assert not runner.is_alive()
