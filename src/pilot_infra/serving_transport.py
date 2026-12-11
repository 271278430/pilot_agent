import asyncio
import hashlib
import json
import time

import httpx

from .inference_http import RequestGuard, stream_frame

CHECKPOINT_INTERVAL_SECONDS = .5


def generate(endpoint, model, request, attempt, deadline, cancelled, progress, received):
    output = ""
    usage = {}
    first = last_content = None
    content_chunks = 0
    started = time.monotonic()
    checkpoint_chars, checkpoint_time = 0, started

    def sample():
        tokens = usage.get("completion_tokens")
        return {"output_chars": len(output), "output_sha256": hashlib.sha256(output.encode()).hexdigest(),
                "ttft_ms": (first - started) * 1000 if first is not None else None,
                "router_ttft_ms": (first - received) * 1000 if first is not None else None,
                "content_chunks": content_chunks, "prompt_tokens": usage.get("prompt_tokens"), "completion_tokens": tokens,
                "tpot_estimate_ms": (last_content - first) * 1000 / (tokens - 1)
                if content_chunks > 1 and type(tokens) is int and tokens > 1 else None}

    def checkpoint():
        nonlocal checkpoint_chars, checkpoint_time
        stamp = time.monotonic()
        if len(output) != checkpoint_chars and (not checkpoint_chars or stamp - checkpoint_time >= CHECKPOINT_INTERVAL_SECONDS):
            progress(sample())
            checkpoint_chars, checkpoint_time = len(output), time.monotonic()

    async def consume():
        nonlocal output, usage, first, last_content, content_chunks
        body = {"model": model, "messages": [{"role": "user", "content": request.prompt}],
                "max_tokens": request.max_tokens, "stream": True, "temperature": 0,
                "stream_options": {"include_usage": True}, "user": attempt}
        async with httpx.AsyncClient(trust_env=False, follow_redirects=False) as client:
            async with client.stream("POST", endpoint.rstrip("/") + "/v1/chat/completions",
                                     json=body, headers={"X-Request-ID": attempt, "Accept-Encoding": "identity"},
                                     timeout=max(.01, deadline - time.time())) as response:
                response.raise_for_status()
                if response.headers.get("Content-Encoding", "identity") != "identity":
                    raise ValueError("Unexpected stream encoding")
                total, buffer, finished = 0, b"", False
                async for chunk in response.aiter_raw():
                    total += len(chunk)
                    if total > 512 * 1024:
                        raise ValueError("Response exceeds stream limit")
                    buffer += chunk
                    while b"\n" in buffer:
                        line, buffer = buffer.split(b"\n", 1)
                        if not line.startswith(b"data:"):
                            continue
                        payload = line[5:].strip()
                        if payload == b"[DONE]":
                            if not finished or not output or any(type(usage.get(k)) is not int or usage[k] <= 0
                                                                for k in ("prompt_tokens", "completion_tokens")):
                                raise ValueError("Incomplete generation receipt")
                            if usage["completion_tokens"] > request.max_tokens:
                                raise ValueError("Reported output exceeds request budget")
                            return
                        frame = json.loads(payload)
                        choices = frame.get("choices") or []
                        if len(choices) > 1:
                            raise ValueError("Unexpected parallel choices")
                        updated, metadata, changed = stream_frame(frame, False, output, usage)
                        if changed and finished or len(updated) > 65536:
                            raise ValueError("Invalid generation length or termination")
                        output, usage = updated, metadata
                        if changed:
                            last_content = time.monotonic()
                            content_chunks += 1
                            if first is None:
                                first = last_content
                                checkpoint()
                        if choices and choices[0].get("finish_reason") in {"stop", "length"}:
                            finished = True
                raise ValueError("Inference stream interrupted")

    async def run(guard):
        reader = asyncio.create_task(consume())
        try:
            while not reader.done():
                if guard.interrupted() or time.time() >= deadline:
                    raise InterruptedError("Request cancelled or deadline reached")
                checkpoint()
                await asyncio.wait({reader}, timeout=min(.08, max(.001, deadline - time.time())))
            await reader
        finally:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

    try:
        with RequestGuard(cancelled, deadline) as guard:
            asyncio.run(run(guard))
        return output, sample()
    finally:
        progress(sample())
