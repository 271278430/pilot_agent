"""Fixed HTTP acceptance request for a site observer inside the owned router's netns."""

import hashlib
import http.client
import json
import math
import os
import re
import socket
import time
from threading import Timer

from .inference_stream import matches_protocol
from .pd_site_runtime import observe_runtime, verify_router_connection

PATH = "/v1/chat/completions"
MAX_RESPONSE = 64 * 1024
ONLINE_PROTOCOL = "pd-sse-v2"
CONCURRENT_PROTOCOL = "pd-sse-v3"
ONLINE_PROTOCOLS = (ONLINE_PROTOCOL, CONCURRENT_PROTOCOL)


def _matches(value, pattern):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def expected_word(probe_id):
    if not _matches(probe_id, r"[a-f0-9]{32}"):
        raise ValueError("Invalid PD acceptance request identity")
    return ("OK", "BLUE", "GREEN", "RED")[int(probe_id[-2:], 16) % 4]


def generation_body(model, marker, prompt, max_tokens, *, stream):
    payload = {"model": model, "user": marker, "messages": [{"role": "user", "content": prompt}],
               "stream": stream, "max_tokens": max_tokens, "temperature": 0, "chat_template_kwargs": {"enable_thinking": False}}
    if stream:
        payload["stream_options"] = {"include_usage": True}
    return payload


def encode_generation(payload):
    return json.dumps(payload, separators=(",", ":"), allow_nan=False).encode()


def generation_protocol(payload, encoded, *, version=ONLINE_PROTOCOL):
    if version not in ONLINE_PROTOCOLS:
        raise ValueError("Unsupported PD generation protocol")
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()
    return {"version": version, "method": "POST", "path": PATH, "model": payload["model"],
            "stream": payload["stream"], "max_tokens": payload["max_tokens"], "temperature": payload["temperature"],
            "enable_thinking": payload["chat_template_kwargs"]["enable_thinking"],
            "request_sha256": hashlib.sha256(canonical).hexdigest(), "wire_sha256": hashlib.sha256(encoded).hexdigest()}


def short_answer_body(probe_id, model):
    return generation_body(model, probe_id, f"Reply with exactly the word {expected_word(probe_id)}.", 8, stream=False)


def verified_probe_reply(http, model, marker, protocol):
    fields = {"request_id", "path", "status", "model", "output"}
    if protocol:
        fields.add("generation_protocol")
    if (type(http) is not dict or set(http) != fields or http["request_id"] != marker or http["model"] != model
            or http["path"] != PATH or type(http["status"]) is not int or http["status"] != 200
            or type(http["output"]) is not str or http["output"].strip() != expected_word(marker)):
        return False
    if protocol is None:
        return True
    payload = short_answer_body(marker, model)
    return protocol in ONLINE_PROTOCOLS and matches_protocol(http["generation_protocol"], generation_protocol(payload, encode_generation(payload), version=protocol))


def probe_body(probe_id, model, port, router_identity, *, protocol=None):
    if not _matches(model, r"[A-Za-z0-9_.-]{1,80}") or type(port) is not int or not 1024 <= port <= 65535:
        raise ValueError("Invalid frozen PD router endpoint")
    if (type(router_identity) is not dict or set(router_identity) != {"container_id", "runtime_sha256"}
            or any(not _matches(i, r"[a-f0-9]{64}") for i in router_identity.values())):
        raise ValueError("Invalid frozen PD router generation")
    if protocol is not None and protocol not in ONLINE_PROTOCOLS:
        raise ValueError("Unsupported PD generation protocol")
    return {"request_id": probe_id, "path": PATH, "port": port, "router_identity": dict(router_identity),
            **({"generation_protocol_version": protocol} if protocol else {}), **short_answer_body(probe_id, model)}


def _current_netns():
    ns = os.stat("/proc/self/ns/net")
    return [ns.st_dev, ns.st_ino]


def _valid_namespace(value):
    return isinstance(value, list) and len(value) == 2 and all(type(i) is int and i > 0 for i in value)


def validate_probe_scope(scope):
    hashes = {"plan_digest", "review_digest", "node_identity", "model_digest"}
    ids = {"task_id", "run_id", "executor_epoch"}
    if (not isinstance(scope, dict) or set(scope) != hashes | ids | {"role", "server_id", "image_digest"}
            or any(not _matches(scope.get(k), r"[a-f0-9]{64}") for k in hashes)
            or any(not _matches(scope.get(k), r"[a-f0-9]{32}") for k in ids)
            or not _matches(scope.get("image_digest"), r"sha256:[a-f0-9]{64}")
            or not _matches(scope.get("server_id"), r"[A-Za-z0-9_-]{1,64}") or scope.get("role") != "prefill"):
        raise ValueError("Invalid PD probe scope")


def _unique(pairs):
    result = dict(pairs)
    if len(pairs) != len(result):
        raise ValueError("Duplicate field in PD router response")
    return result


def _reject_number(_):
    raise ValueError("Invalid JSON number in PD router response")


def _completion(response, model, probe_id):
    if (response.status != 200 or response.headers.get_content_type() != "application/json"
            or response.headers.get("Content-Encoding", "identity").lower() != "identity"):
        raise ValueError("PD router did not return an uncompressed JSON completion")
    lengths = response.headers.get_all("Content-Length", [])
    encodings = response.headers.get_all("Transfer-Encoding", [])
    if (len(lengths) > 1 or lengths and encodings
            or encodings and (len(encodings) != 1 or encodings[0].lower() != "chunked")
            or lengths and (not re.fullmatch(r"[0-9]{1,8}", lengths[0]) or int(lengths[0]) > MAX_RESPONSE)):
        raise ValueError("Invalid PD router response framing or size")
    raw = response.read(MAX_RESPONSE + 1)
    if len(raw) > MAX_RESPONSE or lengths and int(lengths[0]) != len(raw):
        raise ValueError("PD router response size differs from its bounded frame")
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique, parse_constant=_reject_number)
        choices = value["choices"]
        if (value["model"] != model or not isinstance(choices, list) or len(choices) != 1
                or choices[0]["finish_reason"] != "stop" or choices[0]["message"]["role"] != "assistant"):
            raise ValueError("Unexpected model or incomplete PD completion")
        output = choices[0]["message"]["content"]
        if not isinstance(output, str) or output.strip() != expected_word(probe_id):
            raise ValueError("PD completion did not pass the exact short-answer check")
    except (KeyError, IndexError, TypeError, RecursionError, UnicodeError, json.JSONDecodeError):
        raise ValueError("Malformed PD completion") from None
    return {"request_id": probe_id, "path": PATH, "status": response.status,
            "model": value["model"], "output": output.strip()}


def observe_router(frozen):
    return observe_runtime(frozen["router_watch"], frozen["router_netns"])


def probe_site_http(request, lookup_run, claim_probe, *, observe_router_now=None):
    """Run once after the site has entered the run's independently observed router netns.

    lookup_run(task_id, run_id) reads trusted site state recorded by the observer. Its
    scope equals the original run scope. The row also contains acceptance_probe_id,
    served_model_name, router_port, lease_deadline, router_netns and site_netns. Each
    namespace identifier is a [device, inode] pair taken from the kernel. The site
    keeps the owned namespace alive through verification. claim_probe(scope, probe_id)
    must atomically check the original live binding and persist the first claim before
    returning True. A timeout never releases that claim. Neither callback reads
    configuration from the incoming request. The returned dict is the RPC result.
    """
    if (not isinstance(request, dict) or request.get("protocol") != "pilot-pd-site-v1"
            or request.get("action") != "probe" or not _matches(request.get("nonce"), r"[a-f0-9]{32}")):
        raise ValueError("Invalid PD probe envelope")
    scope = request.get("scope")
    validate_probe_scope(scope)
    frozen = lookup_run(scope["task_id"], scope["run_id"])
    if (not isinstance(frozen, dict) or frozen.get("scope") != scope
            or not _valid_namespace(frozen.get("router_netns")) or not _valid_namespace(frozen.get("site_netns"))
            or frozen["router_netns"] == frozen["site_netns"] or _current_netns() != frozen["router_netns"]):
        raise ValueError("PD probe is outside the original isolated router namespace")
    probe_id, model, port = frozen["acceptance_probe_id"], frozen["served_model_name"], frozen["router_port"]
    router_identity = frozen["router_identity"]
    supplied = request.get("body")
    if type(supplied) is not dict:
        raise ValueError("Missing PD probe body")
    protocol = supplied.get("generation_protocol_version")
    body = probe_body(probe_id, model, port, router_identity, protocol=protocol)
    # Send the payload constructed from the local freeze. The caller may not introduce
    # another prompt, marker, port, URL, header or sampling parameter.
    if json.dumps(request.get("body"), sort_keys=True, allow_nan=False) != json.dumps(body, sort_keys=True):
        raise ValueError("PD request differs from the frozen probe")
    limits = [request.get("expires_at"), frozen.get("lease_deadline")]
    if any(type(t) not in (int, float) or not math.isfinite(t) for t in limits):
        raise ValueError("Missing PD probe deadline")
    until = min(*limits, time.time() + 600)
    if until <= time.time():
        raise TimeoutError("PD probe lease or call expired")
    observe = observe_router_now or observe_router
    if observe(frozen) != router_identity:
        raise ValueError("PD router generation changed before the request")
    if claim_probe(scope, probe_id) is not True:
        raise ValueError("PD acceptance request already claimed or run no longer active")
    timeout = until - time.time()
    if timeout <= 0:
        raise TimeoutError("PD probe expired before connecting")
    payload = short_answer_body(probe_id, model)
    encoded = encode_generation(payload)
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    timer = None
    try:
        conn.connect()
        channel = conn.sock
        def abort():
            try:
                channel.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        left = until - time.time()
        if left <= 0:
            raise TimeoutError("PD probe expired during connection")
        timer = Timer(left, abort)
        timer.daemon = True
        timer.start()
        verify_router_connection(frozen, channel, until)
        # http.client neither follows 3xx nor uses proxy environment variables.
        conn.request("POST", PATH, encoded, {"Content-Type": "application/json", "X-Request-Id": probe_id})
        with conn.getresponse() as response:
            result = _completion(response, model, probe_id)
        if observe(frozen) != router_identity:
            raise ValueError("PD router generation changed during the request")
        if time.time() >= until:
            raise TimeoutError("PD probe response arrived after its deadline")
        if protocol:
            result["generation_protocol"] = generation_protocol(payload, encoded, version=protocol)
        return result
    finally:
        if timer is not None:
            timer.cancel()
        conn.close()
