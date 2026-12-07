"""Collect a small streaming workload inside the approved router's network namespace."""

import argparse
import concurrent.futures
import hashlib
import http.client
import json
import math
import re
import socket
import threading
import time
import uuid


def fingerprint(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _read_stream(response, row, alias, started, until, max_tokens):
    identity = None
    output = []
    received = 0
    finished = False
    final_counts = []
    while received < 262144 and time.perf_counter() < until:
        line = response.readline(16385)
        received += len(line)
        if not line or len(line) > 16384 or received > 262144 or time.perf_counter() >= until:
            return
        if not line.startswith(b"data:"):
            continue
        payload = line[5:].strip()
        if payload == b"[DONE]":
            if finished:
                content = "".join(output).strip()
                row["output_sha256"] = fingerprint(content)
                if final_counts and len(set(final_counts)) == 1:
                    count = final_counts[0]
                    if type(count) is int and (count > 0 or not content):
                        row["output_tokens"] = count
            return
        frame = json.loads(payload)
        frame_id = frame.get("id")
        if (
            not isinstance(frame_id, str)
            or not 1 <= len(frame_id) <= 256
            or not frame_id.strip()
            or (identity is not None and identity != frame_id)
            or frame.get("model") != alias
        ):
            return
        identity = frame_id
        row["response_model"] = alias
        choices = frame.get("choices")
        if not isinstance(choices, list) or len(choices) > 1:
            return
        if choices:
            choice = choices[0]
            if finished or type(choice.get("index", 0)) is not int or choice.get("index", 0) != 0:
                return
            delta = (choice.get("delta") or {}).get("content")
            if delta is not None and not isinstance(delta, str):
                return
            if delta:
                output.append(delta)
                if row["ttft_ms"] is None:
                    row["ttft_ms"] = (time.perf_counter() - started) * 1000
            finish = choice.get("finish_reason")
            if finish not in {None, "stop"}:
                return
            finished = finish == "stop"
        if finished and frame.get("usage") is not None:
            usage = frame["usage"]
            count = usage.get("completion_tokens") if isinstance(usage, dict) else None
            final_counts.append(count if type(count) is int and 0 <= count <= max_tokens else None)


def _one(port, alias, index, timeout, until, lease_expired):
    expected = ("OK", "BLUE", "GREEN", "RED")[index % 4]
    body = {
        "model": alias,
        "messages": [{"role": "user", "content": f"Reply with exactly the word {expected}."}],
        "stream": True,
        "stream_options": {"include_usage": True},
        "temperature": 0,
        "max_tokens": 8,
        "chat_template_kwargs": {"enable_thinking": False},
    }
    marker = uuid.uuid4().hex
    row = {
        "request_id": marker,
        "payload_sha256": fingerprint(json.dumps(body, sort_keys=True, separators=(",", ":"))),
        "expected_output_sha256": fingerprint(expected),
        "http_status": None,
        "response_model": None,
        "ttft_ms": None,
        "output_tokens": None,
        "output_sha256": None,
    }
    started = time.perf_counter()
    end = min(started + timeout, until)
    if end <= started or lease_expired.is_set():
        return None
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=end - started)
    timer = None
    try:
        conn.connect()
        transport = conn.sock

        def expire():
            if end == until:
                lease_expired.set()
            try:
                transport.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        timer = threading.Timer(max(0, end - time.perf_counter()), expire)
        timer.daemon = True
        timer.start()
        if lease_expired.is_set() or time.perf_counter() >= end:
            return None
        conn.request(
            "POST",
            "/v1/chat/completions",
            json.dumps({**body, "user": marker}).encode("utf-8"),
            {
                "Content-Type": "application/json",
                "X-Request-Id": marker,
                "x-pilot-probe-id": marker,
            },
        )
        with conn.getresponse() as response:
            row["http_status"] = response.status
            media_type = response.getheader("Content-Type", "").split(";", 1)[0].strip().lower()
            if response.status == 200 and media_type == "text/event-stream":
                _read_stream(response, row, alias, started, end, body["max_tokens"])
    except TimeoutError:
        # Some socket timers round down. Once the lease-bound timer fires, a
        # later wave cannot spend the same last fraction of a millisecond.
        if end == until:
            lease_expired.set()
    except (
        OSError,
        ValueError,
        TypeError,
        IndexError,
        KeyError,
        AttributeError,
        http.client.HTTPException,
    ):
        pass  # Keep this attempt in the denominator; partial or malformed streams have no output hash.
    finally:
        if timer:
            timer.cancel()
        conn.close()
    row["latency_ms"] = (time.perf_counter() - started) * 1000
    return row


def _batch(port, alias, requests, concurrency, timeout, until, lease_expired):
    if (
        type(port) is not int
        or not 1 <= port <= 65535
        or not isinstance(alias, str)
        or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,80}", alias)
        or type(requests) is not int
        or not 1 <= requests <= 8
        or type(concurrency) is not int
        or not 1 <= concurrency <= min(requests, 4)
        or type(timeout) is not int
        or not 1 <= timeout <= 300
    ):
        raise ValueError("Invalid router, model alias or bounded workload")
    started = time.perf_counter()
    samples = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        for first in range(0, requests, concurrency):
            if lease_expired.is_set() or time.perf_counter() >= until:
                break
            jobs = [
                pool.submit(_one, port, alias, i, timeout, until, lease_expired)
                for i in range(first, min(requests, first + concurrency))
            ]
            samples.extend(row for job in jobs if (row := job.result()) is not None)
    return {
        "samples": samples,
        "concurrency": concurrency,
        "elapsed_ms": (time.perf_counter() - started) * 1000,
    }


def collect(port, alias, *, requests=4, concurrency=1, timeout=60):
    return _batch(port, alias, requests, concurrency, timeout, math.inf, threading.Event())


def collect_verified_workload(port, alias, *, requests, concurrency, timeout, deadline):
    """Run the same ordered request waves twice under one absolute Unix lease deadline."""
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise ValueError("Invalid workload deadline")
    # Sample monotonic time first so a scheduling pause between clocks can
    # only shorten the authorised interval.
    until = time.perf_counter() + (deadline - time.time())
    if until <= time.perf_counter():
        raise TimeoutError("Workload lease expired before warmup")
    lease_expired = threading.Event()
    warmup = _batch(port, alias, requests, concurrency, timeout, until, lease_expired)
    # A second clock check also respects a lease that expired across a wall-clock adjustment.
    until = min(until, time.perf_counter() + max(0, deadline - time.time()))
    measured = _batch(port, alias, requests, concurrency, timeout, until, lease_expired)
    return {"warmup": warmup, "measured": measured}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--requests", type=int, default=4)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--timeout", type=int, default=60)
    args = parser.parse_args()
    print(
        json.dumps(
            collect(
                args.port,
                args.model,
                requests=args.requests,
                concurrency=args.concurrency,
                timeout=args.timeout,
            )
        )
    )
