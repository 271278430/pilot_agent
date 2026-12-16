import base64
import hashlib
import http.client
import json
import math
import os
import re
import socket
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path

if __package__:
    from .inference_stream import GenerationStream
else:
    from inference_stream import GenerationStream

CHAT = "ray-chat-sse-v1"
TEXT = "ray-sse-v1"
TERMINAL_STATUS = {"engine_error": "failed", "client_cancelled": "cancelled"}
UNPUBLISHED_FILES = {"arm.pending", "disarmed.pending", "renew"}


def encoded(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()


def engine_request_id(version, attempt):
    if version == CHAT:
        return "chatcmpl-" + attempt
    if version == TEXT:
        return "cmpl-" + attempt + "-0"
    raise ValueError("Unsupported Ray generation protocol")


def request_body(model, attempt, prompt, limit, version=TEXT):
    if version == CHAT:
        inputs = {"messages": [{"role": "user", "content": prompt}], "chat_template_kwargs": {"enable_thinking": False}}
    elif version == TEXT:
        inputs = {"prompt": prompt}
    else:
        raise ValueError("Unsupported Ray generation protocol")
    return {"model": model, "request_id": attempt, **inputs, "n": 1, "temperature": 0,
            "max_tokens": limit, "stream": True, "stream_options": {"include_usage": True}}


def generation_protocol(body):
    canonical = json.dumps(body, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()
    chat = "messages" in body
    return {"version": CHAT if chat else TEXT, "method": "POST", "path": "/v1/chat/completions" if chat else "/v1/completions",
            **({"enable_thinking": False} if chat else {}), "model": body["model"],
            "stream": True, "temperature": 0, "max_tokens": body["max_tokens"], "n": 1,
            "request_sha256": hashlib.sha256(canonical).hexdigest(), "wire_sha256": hashlib.sha256(encoded(body)).hexdigest()}


def save(path, value):
    temp = path.with_suffix(".pending")
    temp.write_bytes(encoded(value))
    temp.replace(path)


def load(path):
    data = path.read_bytes()
    if len(data) > 410000:
        raise ValueError("Oversized Ray attempt")
    return json.loads(data)


def unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate field in Ray stream")
    return result


@contextmanager
def locked(path):
    import fcntl

    with path.open("a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        yield


def contains_only(directory, names):
    return all(path.name in names and path.is_file() for path in directory.iterdir())


def arm(root, config, key):
    fields = {"attempt", "request_id", "service_id", "deadline", "max_tokens", "wire_sha256"}
    if (set(key) != fields or type(key["deadline"]) not in (int, float) or not math.isfinite(key["deadline"])
            or not time.time() < key["deadline"] <= min(config["deadline"], time.time() + 300)
            or type(key["max_tokens"]) is not int or not 1 <= key["max_tokens"] <= config["max_tokens"]
            or not re.fullmatch("[a-f0-9]{64}", key["wire_sha256"])
            or not re.fullmatch("[A-Za-z0-9_-]{1,100}", key["request_id"]) or not re.fullmatch("[A-Za-z0-9_-]{1,64}", key["service_id"])):
        raise ValueError("Ray request exceeds its reviewed scope")
    with locked(root / ".lock"):
        objects = [p for p in root.iterdir() if p.is_dir()]
        directory = root / key["attempt"]
        registration = directory / "arm.json"
        renewal = directory / "renew"
        if directory.exists():
            if (directory / "disarmed.json").exists() or not registration.is_file() or load(registration) != key:
                raise ValueError("Ray attempt identity changed")
            if not renewal.is_file():
                if not contains_only(directory, {"arm.json", "renew"}):
                    raise ValueError("Original Ray attempt may already have been dispatched")
                with renewal.open("a"):
                    pass
            return {"armed": True}
        if len(objects) >= 4096:
            raise ValueError("Ray request ledger exhausted")
        active = 0
        for entry in objects:
            if (entry / "disarmed.json").is_file():
                continue
            prior_registration = entry / "arm.json"
            if not prior_registration.is_file():
                if contains_only(entry, UNPUBLISHED_FILES):
                    continue
                raise ValueError("Ray attempt has records without its registration")
            prior = load(prior_registration)
            if (prior["service_id"], prior["request_id"]) == (key["service_id"], key["request_id"]):
                raise ValueError("Ray request already has an original attempt")
            if not (entry / "settled").exists() and (prior["deadline"] > time.time() or (entry / "claim").exists()):
                active += 1
        if active >= config["max_concurrency"]:
            raise ValueError("Ray request concurrency exhausted")
        directory.mkdir(mode=0o700)
        renewal.touch()
        save(registration, key)
    return {"armed": True}


def disarm(root, value):
    if set(value) != {"service_id", "request_id", "attempt"}:
        raise ValueError("Invalid Ray withdrawal")
    directory = root / value["attempt"]
    with locked(root / ".lock"):
        if not directory.exists():
            if sum(p.is_dir() for p in root.iterdir()) >= 4096:
                raise ValueError("Ray request ledger exhausted")
            directory.mkdir(mode=0o700)
        marker = directory / "disarmed.json"
        registration = directory / "arm.json"
        allowed = UNPUBLISHED_FILES
        if registration.is_file() or marker.is_file():
            allowed = allowed | {"arm.json", "disarmed.json", "cancel"}
        if not contains_only(directory, allowed):
            raise ValueError("Original Ray attempt may already have been dispatched")
        if registration.exists():
            original = load(registration)
            if any(original[k] != v for k, v in value.items()):
                raise ValueError("Ray withdrawal belongs to a different attempt")
        if marker.exists() and load(marker) != value:
            raise ValueError("Ray withdrawal identity changed")
        save(marker, value)
        registration.unlink(missing_ok=True)
    return {"disarmed": True}


def record_prefix(directory, sample):
    count, signature = sample["output_chars"], sample["output_sha256"]
    path = directory / "prefixes"
    line = f"{count} {signature}\n".encode()
    with locked(directory / "prefix.lock"), path.open("a+b") as f:
        size = f.tell()
        if size >= len(line):
            f.seek(-len(line), os.SEEK_END)
            if f.read() == line:
                return
        if size + len(line) > 4096 * 72:
            raise ValueError("Ray prefix ledger exhausted")
        f.write(line)


def confirmed_prefix(directory, count, signature):
    try:
        text = load(directory / "sample.json")["text"]
        if len(text) >= count:
            return hashlib.sha256(text[:count].encode()).hexdigest() == signature
    except FileNotFoundError:
        pass
    path = directory / "prefixes"
    return path.is_file() and path.stat().st_size <= 4096 * 72 and f"{count} {signature}".encode() in path.read_bytes().splitlines()


def engine_error(frame, attempt, model, *, chat=False):
    response_id = ("chatcmpl-" if chat else "cmpl-") + attempt
    kind = "chat.completion.chunk" if chat else "text_completion"
    if (type(frame) is not dict or frame.get("id", response_id) != response_id
            or frame.get("model", model) != model):
        return False
    if set(frame) == {"error"} or frame.get("object") == "error":
        error = frame.get("error", frame)
        return (type(error) is dict and error.get("id", response_id) == response_id and error.get("model", model) == model
                and all(type(error.get(k)) is str and error[k] for k in ("message", "type")))
    choices = frame.get("choices")
    return (frame.get("id") == response_id and frame.get("model") == model and frame.get("object") == kind
            and type(choices) is list and len(choices) == 1 and type(choices[0]) is dict and type(choices[0].get("index")) is int
            and choices[0]["index"] == 0 and choices[0].get("finish_reason") in ("error", "abort"))


def valid_choice(choice, chat):
    if (type(choice) is not dict or type(choice.get("index")) is not int or choice["index"] != 0
            or any(choice.get(k) is not None for k in ("message", "refusal", "error", "tool_calls", "function_call"))):
        return False
    if not chat:
        return type(choice.get("text")) is str and choice.get("delta") is None
    delta = choice.get("delta")
    return (choice.get("text") is None and type(delta) is dict and delta.get("role") in (None, "assistant")
            and (delta.get("content") is None or type(delta["content"]) is str)
            and all(v is None for k, v in delta.items() if k not in {"role", "content"}))


def generate(directory, config, key, prompt):
    body = request_body(config["model"], key["attempt"], prompt, key["max_tokens"], config["version"])
    chat = config["version"] == CHAT
    response_id = ("chatcmpl-" if chat else "cmpl-") + key["attempt"]
    proof = generation_protocol(body)
    if (type(prompt) is not str or not 0 < len(prompt.encode()) <= 65536 or proof["wire_sha256"] != key["wire_sha256"]
            or config["role"] != "head"):
        raise ValueError("Ray generation differs from its original attempt")
    with locked(directory.parent / ".lock"):
        if (directory / "disarmed.json").exists():
            raise ValueError("Ray request was withdrawn before dispatch")
        with (directory / "claim").open("x"):
            pass
    stream = GenerationStream(model=body["model"])
    deadline = min(config["deadline"], key["deadline"])
    conn = http.client.HTTPConnection("127.0.0.1", config["port"], timeout=max(.01, min(5, deadline - time.time())))
    first = last = None
    chunks = 0
    sent = False
    start = time.perf_counter()

    def live():
        return time.time() < deadline and not (directory / "cancel").exists() and time.time() - (directory / "renew").stat().st_mtime < 20

    def sample(status):
        usage, text = stream.usage, stream.output
        count = usage.get("completion_tokens")
        return {"status": status, "text": text, "sample": {"output_chars": len(text), "output_sha256": hashlib.sha256(text.encode()).hexdigest(),
                "content_chunks": chunks, "prompt_tokens": usage.get("prompt_tokens"), "completion_tokens": count,
                "ttft_ms": (first - start) * 1000 if first is not None else None,
                "tpot_estimate_ms": (last - first) * 1000 / (count - 1) if chunks > 1 and type(count) is int and count > 1 else None,
                **({"finish_reason": stream.finish} if stream.finish else {}), **({"generation_protocol": proof} if sent else {})}}

    done = threading.Event()
    status = "failed"
    terminal = None
    try:
        if not live():
            raise InterruptedError("Ray request expired before send")
        conn.connect()
        channel = conn.sock
        def guard():
            while not done.wait(.2):
                if not live():
                    try:
                        channel.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    return
        threading.Thread(target=guard, daemon=True).start()
        if not live():
            raise InterruptedError("Ray request cancelled before send")
        channel.settimeout(max(.01, deadline - time.time()))
        conn.request("POST", proof["path"], encoded(body), {"Content-Type": "application/json", "X-Request-Id": key["attempt"],
                                                                "Accept-Encoding": "identity"})
        sent = True
        save(directory / "sample.json", sample("running"))
        with conn.getresponse() as response:
            lengths = response.headers.get_all("Content-Length", [])
            encodings = response.headers.get_all("Transfer-Encoding", [])
            if (response.status != 200 or response.getheader("X-Request-Id") != key["attempt"]
                    or response.getheader("Content-Type", "").split(";")[0].strip().lower() != "text/event-stream"
                    or response.getheader("Content-Encoding", "identity").lower() != "identity"
                    or len(lengths) > 1 or encodings and (lengths or [v.lower() for v in encodings] != ["chunked"])
                    or lengths and (not re.fullmatch("[0-9]{1,8}", lengths[0]) or int(lengths[0]) > 512 << 10)):
                raise ValueError("Ray stream has a different HTTP identity")
            total = frames = 0
            updated = time.monotonic()
            while live():
                line = response.readline(65537)
                if not live():
                    break
                total += len(line)
                if not line or not line.endswith(b"\n") or len(line) > 65536 or total > 512 << 10:
                    raise ValueError("Unfinished or oversized Ray stream")
                if not line.startswith(b"data:"):
                    if line.strip() and not line.startswith(b":"):
                        raise ValueError("Unexpected Ray stream event")
                    continue
                data = line[5:].strip()
                frames += 1
                if frames > 4096:
                    raise ValueError("Ray stream frame budget exceeded")
                if data == b"[DONE]":
                    usage = stream.usage
                    if (not stream.output or not stream.finish or not chunks
                            or any(type(usage.get(k)) is not int or usage[k] <= 0 for k in ("prompt_tokens", "completion_tokens", "total_tokens"))
                            or usage["total_tokens"] != usage["prompt_tokens"] + usage["completion_tokens"] or usage["completion_tokens"] > key["max_tokens"]):
                        raise ValueError("Incomplete Ray completion")
                    status = "succeeded"
                    break
                frame = json.loads(data, object_pairs_hook=unique)
                if engine_error(frame, key["attempt"], config["model"], chat=chat):
                    terminal = "engine_error"
                    raise ValueError("Ray engine ended this request with an error")
                if (type(frame) is not dict or frame.get("id") != response_id or frame.get("model") != config["model"]
                        or frame.get("object") != ("chat.completion.chunk" if chat else "text_completion")):
                    raise ValueError("Ray stream belongs to a different request")
                choices = frame.get("choices")
                if (type(choices) is not list or len(choices) > 1 or not choices and type(frame.get("usage")) is not dict
                        or any(not valid_choice(c, chat) for c in choices)):
                    raise ValueError("Invalid Ray completion choice")
                if stream.accept(frame):
                    last = time.perf_counter()
                    first = first or last
                    chunks += 1
                    if chunks == 1 or time.monotonic() - updated >= .2:
                        save(directory / "sample.json", sample("running"))
                        updated = time.monotonic()
    finally:
        done.set()
        conn.close()
        if status != "succeeded" and terminal is None and sent and (directory / "cancel").exists():
            terminal = "client_cancelled"
            status = TERMINAL_STATUS[terminal]
        settled = sample(status)
        save(directory / "receipt.json", {**{k: v for k, v in settled.items() if k != "text"},
                                         **({"terminal_event": terminal} if terminal else {})})
        save(directory / "sample.json", settled)
        if stream.output:
            retain_until = min(deadline, time.time() + 20)
            while time.time() < retain_until:
                if (directory / "delivered").exists() or (directory / "cancel").exists():
                    break
                time.sleep(.2)
        (directory / "sample.json").unlink(missing_ok=True)


def dispatch(root, config, action, value):
    attempt = value.get("attempt")
    if type(attempt) is not str or not re.fullmatch("[a-f0-9]{32}", attempt) or config["version"] not in (TEXT, CHAT):
        raise ValueError("Invalid Ray request identity")
    if action == "arm":
        return arm(root, config, value)
    if action == "disarm":
        return disarm(root, value)
    directory = root / attempt
    key = load(directory / "arm.json")
    if any(value.get(k) != key[k] for k in ("service_id", "request_id", "attempt")):
        raise ValueError("Invalid original Ray attempt")
    if action == "generate" and set(value) == {"attempt", "service_id", "request_id", "prompt"}:
        generate(directory, config, key, value["prompt"])
        return {"submitted": True}
    fields = {"attempt", "service_id", "request_id"}
    challenge = {}
    if action == "read" and set(value) == fields | {"prefix_chars", "prefix_sha256"}:
        count, signature = value["prefix_chars"], value["prefix_sha256"]
        if type(count) is not int or not 0 < count <= 65536 or type(signature) is not str or not re.fullmatch("[a-f0-9]{64}", signature):
            raise ValueError("Invalid Ray prefix challenge")
        challenge = {"prefix_verified": confirmed_prefix(directory, count, signature)}
    elif action == "release_terminal" and set(value) == fields | {"finished_at_ns", "terminal_event", "wire_sha256"}:
        event = value["terminal_event"]
        finished = load(directory / "finished.json")
        if (event not in TERMINAL_STATUS or value["wire_sha256"] != key["wire_sha256"] or finished.get("wire_sha256") != key["wire_sha256"]
                or type(value["finished_at_ns"]) is not int or value["finished_at_ns"] <= 0 or value["finished_at_ns"] != finished.get("completed_at_ns")
                or finished.get("request_id") != attempt or finished.get("engine_request_id") != engine_request_id(config["version"], attempt)
                or finished.get("event") != "request_finished"):
            raise ValueError("Ray worker has no matching terminal event")
        if config["role"] == "head":
            receipt = load(directory / "receipt.json")
            if (receipt.get("status") != TERMINAL_STATUS[event] or receipt.get("terminal_event") != event
                    or receipt["sample"].get("generation_protocol", {}).get("wire_sha256") != key["wire_sha256"]):
                raise ValueError("Ray head has no matching terminal receipt")
        (directory / "settled").touch()
        return {"released": True}
    elif set(value) != fields:
        raise ValueError("Unexpected Ray action fields")
    if action in {"forward", "finished"}:
        return load(directory / (action + ".json"))
    if action == "release":
        if (not (directory / "forward.json").is_file()
                or config["role"] == "head" and load(directory / "receipt.json").get("status") != "succeeded"):
            raise ValueError("Ray attempt has no verified completion")
        (directory / "delivered").touch()
        (directory / "settled").touch()
        return {"released": True}
    if action == "cancel":
        (directory / "cancel").touch()
    elif action == "poll":
        if time.time() < min(config["deadline"], key["deadline"]):
            (directory / "renew").touch()
    elif action != "read":
        raise ValueError("Unknown Ray online action")
    if action == "poll":
        try:
            result = load(directory / "sample.json")
            if result["sample"]["output_chars"]:
                record_prefix(directory, result["sample"])
            return result
        except FileNotFoundError:
            pass
    if (directory / "receipt.json").exists():
        return {**load(directory / "receipt.json"), **challenge}
    return {"status": "cancelled" if (directory / "cancel").exists() else "running"}


if __name__ == "__main__":
    request = json.loads(os.environ.pop("PILOT_RAY_REQUEST"))
    if sys.argv[1] == "generate":
        request["prompt"] = base64.b64decode(request["prompt"], validate=True).decode()
    result = dispatch(Path("/runtime/online"), load(Path("/runtime/online.json")), sys.argv[1], request)
    print(json.dumps(result, separators=(",", ":"), allow_nan=False))
