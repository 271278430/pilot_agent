import asyncio
import hashlib
import json
import time

import httpx

from .inference_http import GenerationStream, RequestGuard, stream_events

CHECKPOINT_INTERVAL_SECONDS = .5


def generate(endpoint, model, request, attempt, deadline, cancelled, progress, received):
    stream = GenerationStream(model=model)
    first = last_content = None
    content_chunks = 0
    started = time.monotonic()
    checkpoint_chars, checkpoint_time = 0, started

    def sample():
        output, usage = stream.output, stream.usage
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
        if len(stream.output) != checkpoint_chars and (not checkpoint_chars or stamp - checkpoint_time >= CHECKPOINT_INTERVAL_SECONDS):
            progress(sample())
            checkpoint_chars, checkpoint_time = len(stream.output), time.monotonic()

    async def consume():
        nonlocal first, last_content, content_chunks
        body = {"model": model, "messages": [{"role": "user", "content": request.prompt}],
                "max_tokens": request.max_tokens, "stream": True, "temperature": 0,
                "stream_options": {"include_usage": True}, "user": attempt}
        async with httpx.AsyncClient(trust_env=False, follow_redirects=False) as client:
            async with client.stream("POST", endpoint.rstrip("/") + "/v1/chat/completions",
                                     json=body, headers={"X-Request-ID": attempt, "Accept-Encoding": "identity"},
                                     timeout=max(.01, deadline - time.time())) as response:
                response.raise_for_status()
                async for payload in stream_events(response, 512 << 10):
                    if payload == b"[DONE]":
                        usage = stream.usage
                        if not stream.finish or not stream.output or any(type(usage.get(k)) is not int or usage[k] <= 0
                                                                        for k in ("prompt_tokens", "completion_tokens")):
                            raise ValueError("Incomplete generation receipt")
                        if usage["completion_tokens"] > request.max_tokens:
                            raise ValueError("Reported output exceeds request budget")
                        return
                    if stream.accept(json.loads(payload)):
                        last_content = time.monotonic()
                        content_chunks += 1
                        if first is None:
                            first = last_content
                            checkpoint()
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
        return stream.output, sample()
    finally:
        progress(sample())
