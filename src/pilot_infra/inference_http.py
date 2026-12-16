"""Cancellable inference streams with a wall-clock bound, independent of the Agent loop."""

import asyncio
import json
import threading
import time
import uuid

import httpx

from .fleet_worker import validate_adapter_options
from .inference_stream import GenerationStream
from .store import digest

MEASUREMENT_STREAM_BYTES = 8 << 20
MAX_STREAM_FRAMES = 4096


def chat_payload(model, serving, adapter, prompt, *, limit=None):
    options = validate_adapter_options(adapter)
    max_tokens = min(serving["max_new_tokens"], options.get("max_tokens", serving["max_new_tokens"]))
    return {"model": model, "messages": [{"role": "user", "content": prompt}], "temperature": 0,
            "stop": options.get("stop", serving.get("stop", [])), "max_tokens": min(max_tokens, limit) if limit is not None else max_tokens,
            "chat_template_kwargs": {"enable_thinking": False}, "stream_options": {"include_usage": True}}


async def stream_events(response, byte_limit):
    if response.headers.get("Content-Encoding", "identity").strip().lower() != "identity":
        raise ValueError("Unexpected stream encoding")
    total = count = 0
    buffer = bytearray()
    async for chunk in response.aiter_bytes():
        total += len(chunk)
        if total > byte_limit:
            raise ValueError("Response exceeds stream byte limit")
        for part in chunk.splitlines(keepends=True):
            buffer.extend(part)
            if not part.endswith((b"\n", b"\r")):
                continue
            if buffer.startswith(b"data:"):
                count += 1
                if count > MAX_STREAM_FRAMES:
                    raise ValueError("Response exceeds stream event limit")
                yield bytes(buffer[5:]).strip()
            buffer.clear()
    if buffer.startswith(b"data:"):
        if count >= MAX_STREAM_FRAMES:
            raise ValueError("Response exceeds stream event limit")
        yield bytes(buffer[5:]).strip()


class RequestGuard:
    def __init__(self, cancelled=lambda: False, deadline_epoch=None, *, measurement_id=None):
        self.callback, self.deadline = cancelled, deadline_epoch
        self.measurement_id = measurement_id
        self.stopped, self.closed = threading.Event(), threading.Event()
        self.lock = threading.Lock()

    def interrupted(self):
        if self.deadline is not None and time.time() >= self.deadline:
            self.stopped.set()
        return self.stopped.is_set()

    def cancel(self):
        self.stopped.set()

    def check(self):
        with self.lock:
            if self.interrupted() or self.callback():
                self.stopped.set()
                raise InterruptedError("Inference operation cancelled or deadline reached")

    def monitor(self):
        while not self.closed.wait(0.2):
            try:
                self.check()
            except Exception:
                self.stopped.set()
                return

    def __enter__(self):
        self.check()
        self.thread = threading.Thread(target=self.monitor, daemon=True, name="pilot-request-guard")
        self.thread.start()
        return self

    def __exit__(self, kind, value, traceback):
        if kind is not None:
            self.stopped.set()
        self.closed.set()
        self.thread.join(timeout=0.5)


def cached_input_tokens(usage):
    return usage.get("cached_tokens", (usage.get("prompt_tokens_details") or {}).get("cached_tokens"))


async def _stream(url, payload, sglang_native, timeout, guard, client_request_id):
    started = time.perf_counter()
    first, last_content, content_chunks = None, None, 0
    stream = GenerationStream(sglang_native, payload.get("model"))
    events, ended = [], False
    request_proof = {}

    async def consume():
        nonlocal first, last_content, content_chunks, ended
        async with httpx.AsyncClient(timeout=timeout, trust_env=False) as client:
            body = {**payload, "stream": True}
            # SGLang routers can drop headers but forward the OpenAI user field.
            if not sglang_native and httpx.URL(url).path.endswith("/chat/completions"):
                body.setdefault("user", client_request_id)
                request_proof["request_payload_sha256"] = digest(body)
            elif not sglang_native and httpx.URL(url).path.endswith("/completions") and "cache_salt" in body:
                request_proof["request_payload_sha256"] = digest(body)
            headers = {"X-Request-ID": client_request_id, "Accept-Encoding": "identity"}
            async with client.stream("POST", url, json=body, headers=headers) as response:
                response.raise_for_status()
                async for data in stream_events(response, MEASUREMENT_STREAM_BYTES):
                    if data == b"[DONE]":
                        ended = True
                        break
                    item = json.loads(data)
                    events.append(item)
                    if stream.accept(item):
                        stamp = time.perf_counter() - started
                        if first is None:
                            first = stamp
                        last_content = stamp
                        content_chunks += 1

    async def interrupted():
        while not guard.interrupted():
            await asyncio.sleep(0.05)

    consumer = asyncio.create_task(consume())
    tasks = {consumer, asyncio.create_task(interrupted())}
    remaining = timeout
    task_bound = False
    if guard.deadline is not None:
        task_remaining = max(0, guard.deadline - time.time())
        task_bound = task_remaining <= timeout
        remaining = min(remaining, task_remaining)
    try:
        done, _ = await asyncio.wait(tasks, timeout=remaining, return_when=asyncio.FIRST_COMPLETED)
        if guard.interrupted():
            raise InterruptedError("Inference operation cancelled or total deadline reached")
        if consumer not in done:
            if task_bound:
                raise InterruptedError("Inference task total deadline reached")
            return {"ok": False, "error": "Request total timeout reached", "events": events,
                    "latency_ms": (time.perf_counter() - started) * 1000}
        consumer.result()
        output, final = stream.output, stream.usage
        tokens = final.get("completion_tokens")
        complete = ended and bool(output) and first is not None and type(tokens) is int and tokens > 0
        return {
            "ok": complete, "output": output,
            "ttft_ms": first * 1000 if first is not None else None,
            "latency_ms": (time.perf_counter() - started) * 1000,
            "input_tokens": final.get("prompt_tokens"), "output_tokens": tokens,
            "cached_input_tokens": cached_input_tokens(final),
            "tpot_estimate_ms": (last_content - first) * 1000 / (tokens - 1)
            if complete and tokens > 1 and content_chunks > 1 else None,
            "content_chunks": content_chunks,
            **({"sse_done": ended, **request_proof} if request_proof else {}),
            "timing_scope": "client_stream_chunks; usage and DONE trailers excluded from TPOT estimate",
            "events": events,
            "error": None if complete else "Incomplete stream, empty output or missing actual token usage",
        }
    except InterruptedError:
        raise
    except Exception as exc:
        return {"ok": False, "error": str(exc)[:1000], "events": events,
                "latency_ms": (time.perf_counter() - started) * 1000}
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def request(url, payload, *, sglang_native=False, timeout=90, guard=None, client_request_id=None):
    if guard is None:
        with RequestGuard() as own_guard:
            return request(url, payload, sglang_native=sglang_native, timeout=timeout, guard=own_guard, client_request_id=client_request_id)
    guard.check()
    client_request_id = client_request_id or uuid.uuid4().hex
    started_at = time.time()
    start_ns = time.perf_counter_ns() if guard.measurement_id else None
    result = asyncio.run(_stream(url, payload, sglang_native, timeout, guard, client_request_id))
    if start_ns is not None:
        result.update(client_clock_id=guard.measurement_id, started_ns=start_ns, finished_ns=time.perf_counter_ns())
    return {**result, "client_request_id": client_request_id,
            "started_at": started_at, "finished_at": time.time()}
