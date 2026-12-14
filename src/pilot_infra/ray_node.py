import base64
import hashlib
import importlib.util
import ipaddress
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path


def checked_network(info, site, members, permitted=()):
    if (not isinstance(info, dict) or info.get("Id") != site["network_id"] or info.get("Scope") != "swarm"
            or info.get("Driver") != "overlay" or info.get("Internal") is not True or info.get("Attachable") is not True
            or "encrypted" not in (info.get("Options") or {}) or info.get("Ingress") is not False
            or (info.get("Labels") or {}).get("pilot.ray.members") != ",".join(sorted(members))):
        raise ValueError("Ray requires a dedicated, internal encrypted overlay enrolled for these two servers")
    ranges = [ipaddress.ip_network(row["Subnet"]) for row in info["IPAM"]["Config"] if "Subnet" in row]
    for key in ("head_address", "worker_address"):
        address = ipaddress.ip_address(site[key])
        if not any(address in net and address not in {net.network_address, net.broadcast_address} for net in ranges):
            raise ValueError("Reviewed Ray address is outside its enrolled overlay")
    for key, container in (info.get("Containers") or {}).items():
        if key.startswith("lb-") and container.get("Name") == info["Name"] + "-endpoint":
            continue
        if container.get("Name") not in permitted:
            raise ValueError("Ray overlay already has an unrelated endpoint")


def gpu_inventory(worker, gpu):
    def query(fields):
        return subprocess.run(["nvidia-smi", fields, "--format=csv,noheader,nounits"], check=True, timeout=10,
                              capture_output=True, text=True).stdout

    inventory = {}
    for line in query("--query-gpu=index,uuid").splitlines():
        index, uuid = map(str.strip, line.split(","))
        if not index.isdigit() or not re.fullmatch(r"GPU-[0-9a-fA-F-]{36}", uuid):
            raise ValueError("CUDA GPU identity unknown")
        inventory[uuid] = int(index)
    if gpu in worker.cuda_busy_devices(query("--query-compute-apps=gpu_uuid,pid"), inventory):
        raise ValueError("Reviewed CUDA GPU is occupied")
    return next(key for key, index in inventory.items() if index == gpu)


def container_args(data, name, uuid, labels, config, worker):
    limits = data["limits"]
    memory = limits["memory_gib"]
    if memory < 4 or limits["cpu_cores"] < 2:
        raise ValueError("Ray nodes require at least 4 GiB RAM and 2 CPU cores")
    command = worker.vllm_uuid_command(["python3", "-B", "-c", data["bootstrap"], json.dumps(config, separators=(",", ":"))],
                                       data.get("vllm_uuid_compat"))
    return ["create", "--rm", "--name", name, "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--user", "65534:65534", "--pids-limit", "512", "--cpu-quota", str(limits["cpu_cores"] * 100000),
            "--memory", str(int(memory * 1024**3)), "--memory-swap", str(int(memory * 1024**3)), "--shm-size", "256m",
            "--network", data["site"]["network_id"], "--ip", config["address"], "--gpus", "device=" + uuid,
            "--mount", "type=bind,src=" + data["model_path"] + ",dst=/model,readonly", "--log-driver", "none",
            "--tmpfs", "/tmp:rw,nosuid,nodev,size=512m,mode=1777", "--tmpfs", "/runtime:rw,nosuid,nodev,size=512m,mode=1777",
            *[item for key, val in labels.items() for item in ("--label", key + "=" + val)],
            "-e", "CUDA_VISIBLE_DEVICES=" + uuid, "-e", "PYTHONDONTWRITEBYTECODE=1", "--entrypoint", "python3",
            data["image_digest"], "-B", "-c", worker.LEASE_SUPERVISOR, str(data["deadline"]), *command]


def verify_process(worker, container, record, *, online=False):
    top = worker.docker(["top", container["Id"], "-eo", "pid"]).stdout.splitlines()
    if not top or top[0].strip().lower() != "pid":
        raise ValueError("Cannot observe Ray container processes")
    rows = subprocess.run(["nvidia-smi", "--query-compute-apps=gpu_uuid,pid", "--format=csv,noheader,nounits"],
                          check=True, capture_output=True, text=True, timeout=10).stdout.splitlines()
    pids = {int(pid) for uuid, pid in (map(str.strip, line.split(",")) for line in rows if line.strip())
            if pid.isdigit() and uuid == record["gpu_uuid"]}
    for line in top[1:]:
        if line.strip().isdigit() and int(line) in pids:
            host_pid = int(line)
            status = Path(f"/proc/{host_pid}/status").read_text()
            match = re.search(r"^NSpid:\s+([0-9\t ]+)$", status, re.M)
            if match and len(match[1].split()) >= 2 and int(match[1].split()[-1]) == record["pid"]:
                generation = {}
                if online:
                    parts = Path(f"/proc/{host_pid}/stat").read_text().rsplit(")", 1)[1].split()
                    generation = {"host_gpu_start_ticks": int(parts[19]), "container_started_at": container["State"]["StartedAt"]}
                return {**record, "container_id": container["Id"], "host_gpu_pid": host_pid, **generation}
    raise ValueError("Ray worker process did not match the allocated CUDA GPU and container")


HEALTH = """import http.client,json,sys
p=json.loads(sys.argv[1]);c=http.client.HTTPConnection("127.0.0.1",p["port"],timeout=10)
try:
    c.request("GET","/health")
    response=c.getresponse()
    ready=response.status==200 and len(response.read(4097))<=4096
except (OSError,http.client.HTTPException):
    ready=False
finally:
    c.close()
print(json.dumps({"ready":ready}))"""

PROBE = """import http.client,json,sys
def unique(pairs):
    result=dict(pairs)
    if len(result)!=len(pairs):
        raise ValueError("Duplicate JSON field")
    return result
def invalid(value):
    raise ValueError("Non-finite JSON number")
p=json.loads(sys.argv[1])
c=http.client.HTTPConnection("127.0.0.1",p["port"],timeout=30)
try:
    body={"model":p["model"],"prompt":"Answer with one digit. What is 2+2?","request_id":p["request"],"temperature":0,"max_tokens":8,"n":1,"stream":False}
    chat=p.get("protocol")=="ray-chat-sse-v1"
    if chat:
        body["messages"]=[{"role":"user","content":body.pop("prompt")}]
        body["chat_template_kwargs"]={"enable_thinking":False}
    c.request("POST","/v1/chat/completions" if chat else "/v1/completions",json.dumps(body),{"Content-Type":"application/json","X-Request-Id":p["request"],"Accept-Encoding":"identity"})
    r=c.getresponse()
    length,transfer=r.getheader("Content-Length"),r.getheader("Transfer-Encoding")
    if (r.status!=200 or r.getheader("Content-Type","").split(";")[0].strip().lower()!="application/json"
            or r.getheader("Content-Encoding","identity").lower()!="identity" or transfer is not None and (transfer.lower()!="chunked" or length is not None)
            or length is not None and (not length.isascii() or not length.isdigit() or len(length)>10 or int(length)>65536)):
        raise ValueError("Unexpected vLLM completion response")
    raw=r.read(65537)
    if not 0<len(raw)<=65536 or length is not None and len(raw)!=int(length):
        raise ValueError("Incomplete or oversized vLLM completion response")
    document=json.loads(raw.decode("utf-8"),object_pairs_hook=unique,parse_constant=invalid)
    print(json.dumps({"status":r.status,"request_id_header":r.getheader("X-Request-Id"),"body":document},allow_nan=False))
finally:
    c.close()"""


def completion_receipt(probe, response):
    if (not isinstance(response, dict) or type(response.get("status")) is not int or response["status"] != 200
            or response.get("request_id_header") != probe["request"] or not isinstance(response.get("body"), dict)):
        raise ValueError("Ray completion HTTP identity differs from the reviewed request")
    body = response["body"]
    if len(json.dumps(body, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")) > 65536:
        raise ValueError("Ray completion response is too large")
    choices, usage = body.get("choices"), body.get("usage")
    chat = probe.get("protocol") == "ray-chat-sse-v1"
    response_id = ("chatcmpl-" if chat else "cmpl-") + probe["request"]
    if (body.get("object") != ("chat.completion" if chat else "text_completion") or body.get("model") != probe["model"] or body.get("id") != response_id
            or any(body.get(k) is not None for k in ("error", "refusal", "status")) or not isinstance(choices, list) or len(choices) != 1
            or not isinstance(choices[0], dict) or not isinstance(usage, dict)):
        raise ValueError("Ray completion returned a different model, request or choice")
    choice = choices[0]
    message = choice.get("message")
    if chat:
        if (type(message) is not dict or message.get("role") != "assistant" or choice.get("text") is not None
                or message.get("tool_calls") not in (None, []) or any(message.get(k) is not None for k in ("function_call", "refusal"))
                or message.get("reasoning_content") not in (None, "")):
            raise ValueError("Ray chat returned an unexpected assistant message")
        output = message.get("content")
    else:
        if message is not None:
            raise ValueError("Ray text response contains a chat message")
        output = choice.get("text")
    stop = choice.get("stop_reason")
    if (type(choice.get("index")) is not int or choice["index"] != 0 or choice.get("finish_reason") != "stop"
            or any(choice.get(k) is not None for k in ("error", "refusal", "delta", "tool_calls"))
            or stop is not None and (type(stop) is not int or stop < 0)
            or not isinstance(output, str) or output.strip() != "4"):
        raise ValueError("Ray completion did not finish with the expected answer")
    prompt, completed, total = (usage.get(k) for k in ("prompt_tokens", "completion_tokens", "total_tokens"))
    if (any(type(n) is not int for n in (prompt, completed, total)) or prompt < 1 or not 1 <= completed <= 8
            or total != prompt + completed):
        raise ValueError("Ray completion token accounting is invalid")
    return {"status": response["status"], "request_id": probe["request"], "engine_response_id": body["id"], "model": body["model"],
            "output": output, "path": "/v1/chat/completions" if chat else "/v1/completions", "prompt_tokens": prompt, "completion_tokens": completed,
            "completion_response": response}


def online_action(worker, container_id, action, value):
    if action not in {"arm", "disarm", "generate", "poll", "read", "cancel", "forward", "finished", "release", "release_terminal"}:
        raise ValueError("Unknown Ray online action")
    if action == "generate":
        prompt = value["prompt"]
        if type(prompt) is not str or not 0 < len(prompt.encode()) <= 65536:
            raise ValueError("Ray prompt exceeds its input budget")
        value = {**value, "prompt": base64.b64encode(prompt.encode()).decode("ascii")}
    payload = json.dumps(value, ensure_ascii=True, separators=(",", ":"), allow_nan=False).encode()
    if len(payload) > 96 << 10:
        raise ValueError("Ray request exceeds its envelope budget")
    with os.fdopen(os.memfd_create("pilot-ray-request", os.MFD_CLOEXEC), "w+b") as stream:
        stream.write(b"PILOT_RAY_REQUEST=" + payload + b"\n")
        stream.flush()
        stream.seek(0)
        result = worker.docker(["exec", *(["--detach"] if action == "generate" else []),
                                "--env-file", f"/proc/{os.getpid()}/fd/{stream.fileno()}", container_id,
                                "python3", "-B", "/runtime/ray_online.py", action], timeout=8)
    if action == "generate":
        return {"submitted": True}
    if len(result.stdout) > 420000:
        raise ValueError("Ray online receipt exceeds its budget")
    return json.loads(result.stdout)


def dispatch(worker, root, data):
    import fcntl

    action, role, gpu = data["action"], data["role"], data["gpu_id"]
    if worker.node_identity() != data["node_identity"]:
        raise ValueError("Registered Ray node identity changed")
    site, members = data["site"], data["members"]
    if action == "inspect":
        checked_network(worker.network_info(site["network_id"]), site, members)
        result = {"gpu_uuid": gpu_inventory(worker, gpu), "network_id": site["network_id"]}
        if data.get("online"):
            flags = worker.docker(["exec", "--help"]).stdout
            with os.fdopen(os.memfd_create("pilot-ray-capability", os.MFD_CLOEXEC), "w+b") as stream:
                if not os.path.isfile(f"/proc/{os.getpid()}/fd/{stream.fileno()}") or any(f not in flags for f in ("--detach", "--env-file")):
                    raise ValueError("Ray site cannot deliver bounded in-memory requests")
            protocol = data.get("online_protocol", "ray-sse-v1")
            if protocol not in ("ray-chat-sse-v1", "ray-sse-v1"):
                raise ValueError("Unsupported Ray online protocol")
            result["online_protocol"] = protocol
        return result
    scope = worker.distributed_scope(root, data["scope"])
    if action == "fence":
        with worker.path_in(root, "submission.lock").open("a") as submitting:
            fcntl.flock(submitting, fcntl.LOCK_EX)
            return worker.fence_distributed(root, scope)
    name = "pilot-ray-" + scope["run_id"] + "-" + role
    labels = {"pilot.ray.task": scope["task_id"], "pilot.ray.run": scope["run_id"], "pilot.ray.review": scope["scope_digest"]}
    lock = worker.path_in(root, "locks/cuda-" + str(gpu) + ".json")
    journal = worker.path_in(root, "ray-runs/" + scope["run_id"] + ".json")
    with worker.path_in(root, "node-mutation.lock").open("a") as mutex:
        fcntl.flock(mutex, fcntl.LOCK_EX)
        obj = worker.inspect(name)
        if obj and (not worker.owned_container(obj, {"labels": labels}) or obj.get("Image") != data["image_digest"]):
            raise ValueError("Ray container ownership changed")
        claimed = json.loads(lock.read_text()) if lock.exists() else None
        state = json.loads(journal.read_text()) if journal.is_file() else {}
        if state and (state.get("scope") != scope or (obj and state.get("container_id", obj["Id"]) != obj["Id"])):
            raise ValueError("Ray journal or container generation changed")
        if action == "settle":
            if not worker.distributed_fenced(root, scope):
                raise ValueError("Original Ray run is not fenced")
            if state.get("online") and claimed is not None and claimed != scope:
                raise ValueError("Original Ray CUDA reservation cannot be attributed")
            if obj:
                worker.atomic(journal, {**state, "scope": scope, "container_id": obj["Id"]})
                worker.docker(["rm", "-f", obj["Id"]])
            elif state.get("creating"):
                raise ValueError("Original Docker create has no confirmed outcome")
            if worker.inspect(name):
                raise ValueError("Ray container still present")
            if claimed == scope:
                gpu_inventory(worker, gpu)
                lock.unlink()
                worker.sync_directory(lock.parent)
            if state.get("online"):
                remaining = (worker.network_info(site["network_id"]).get("Containers") or {}).values()
                if any(entry.get("Name") == name for entry in remaining):
                    raise ValueError("Ray overlay still has its owned endpoint")
            if journal.is_file():
                journal.unlink()
                worker.sync_directory(journal.parent)
            return {"restored": True, "fenced": True}
        if worker.distributed_fenced(root, scope) or time.time() >= data["deadline"]:
            raise ValueError("Ray lease expired or fenced")
        if action == "launch":
            if claimed and claimed != scope:
                raise ValueError("GPU already reserved")
            if obj:
                if not claimed or not obj["State"]["Running"]:
                    raise ValueError("Original Ray container state is inconclusive")
                return {"container_id": obj["Id"]}
            if claimed:
                raise ValueError("Original Ray launch is inconclusive; recover it before retry")
            checked_network(worker.network_info(site["network_id"]), site, members,
                            ["pilot-ray-" + scope["run_id"] + "-" + key for key in ("head", "worker")])
            uuid = gpu_inventory(worker, gpu)
            if uuid != data["gpu_uuid"]:
                raise ValueError("Reviewed CUDA identity changed")
            path = Path(data["model_path"])
            if (not path.is_absolute() or path.resolve(strict=True) != path or "," in str(path)
                    or worker.model_manifest(path, check_cancelled=lambda: time.time() >= data["deadline"]
                                             or worker.distributed_fenced(root, scope))["digest"] != data["model_digest"]):
                raise ValueError("Model content differs from reviewed manifest")
            image, = json.loads(worker.docker(["image", "inspect", data["image_digest"]]).stdout)
            if image["Id"] != data["image_digest"] or image["Config"].get("Volumes"):
                raise ValueError("Ray requires an immutable image without persistent anonymous volumes")
            worker.atomic(lock, scope)
            config = data["config"]
            args = container_args(data, name, uuid, labels, config, worker)
            if worker.distributed_fenced(root, scope) or time.time() >= data["deadline"]:
                raise ValueError("Ray launch was fenced after checking the model")
            worker.atomic(journal, {"scope": scope, "creating": True})
            result = worker.docker(args, timeout=45)
            if not re.fullmatch("[a-f0-9]{64}", result.stdout.strip()):
                raise ValueError("Original Ray launch returned an unknown container")
            cid = result.stdout.strip()
            state = {"scope": scope, "container_id": cid}
            if config.get("online"):
                state["online"] = config["online"]
            if role == "head":
                serve = config["serve"]
                state["expected_probe"] = {"request": config["binding"]["request_id"], "model": serve[serve.index("--served-model-name") + 1],
                                           "port": int(serve[serve.index("--port") + 1])}
                if config.get("online", {}).get("version") == "ray-chat-sse-v1":
                    state["expected_probe"]["protocol"] = "ray-chat-sse-v1"
            worker.atomic(journal, state)
            if worker.distributed_fenced(root, scope) or time.time() >= data["deadline"]:
                raise ValueError("Ray launch was fenced after creating its container")
            worker.docker(["start", cid], timeout=45)
            return {"container_id": cid}
        if not obj or not obj["State"]["Running"] or claimed != scope:
            raise ValueError("Original Ray container is unavailable")
        if action.startswith("online_"):
            online = state.get("online")
            if (not online or online["run_id"] != scope["run_id"] or online["deadline"] != data["deadline"]
                    or obj["Id"] != data.get("expected_container") or online["role"] != role):
                raise ValueError("Original Ray deployment has no online approval")
            endpoint = action.removeprefix("online_")
            if endpoint not in {"arm", "disarm", "release", "release_terminal", "forward", "finished"} and role != "head":
                raise ValueError("Ray requests require the approved head")
            if role == "head" and not state.get("completion_receipt"):
                raise ValueError("Original Ray head has no accepted completion")
            output = online_action(worker, obj["Id"], endpoint, data["request"])
            return verify_process(worker, obj, output, online=True) if endpoint in {"forward", "finished"} else output
        if action in {"health", "probe"}:
            probe = data["probe"]
            if role != "head" or not state or state.get("expected_probe") != probe:
                raise ValueError("Ray probe differs from the original head, model or request")
            if action == "probe":
                if "completion_receipt" in state:
                    cached = state["completion_receipt"]
                    if completion_receipt(probe, cached.get("completion_response")) != cached:
                        raise ValueError("Stored Ray completion changed")
                    return cached
                if state.get("probe_dispatched"):
                    raise ValueError("Ray completion was already dispatched; its outcome is unknown")
                worker.atomic(journal, {**state, "probe_dispatched": True})
            command = ["python3", "-B", "-c", HEALTH if action == "health" else PROBE, json.dumps(probe)]
        elif action == "collect":
            code = ("from pathlib import Path;import json;f=list(Path('/runtime').glob('forward-*.json'));"
                    "assert len(f)<=1 and all(p.stat().st_size<8192 for p in f);"
                    "print(json.dumps([json.loads(p.read_text()) for p in f]))")
            command = ["python3", "-B", "-c", code]
        else:
            raise ValueError("Unknown Ray site action")
    result = worker.docker(["exec", obj["Id"], *command], timeout=40)
    output = json.loads(result.stdout)
    if action == "probe":
        receipt = completion_receipt(probe, output)
        with worker.path_in(root, "node-mutation.lock").open("a") as mutex:
            fcntl.flock(mutex, fcntl.LOCK_EX)
            saved = json.loads(journal.read_bytes()) if journal.is_file() else {}
            if saved != {**state, "probe_dispatched": True} or worker.distributed_fenced(root, scope):
                raise ValueError("Ray completion scope changed before recording")
            worker.atomic(journal, {**saved, "completion_receipt": receipt})
        return receipt
    if action == "collect":
        return [verify_process(worker, obj, row, online=bool(state.get("online"))) for row in output]
    return output


def main():
    root, code_hash = Path(sys.argv[1]), sys.argv[2]
    module = root / "worker.py"
    if (not root.is_absolute() or module.resolve(strict=True) != module
            or hashlib.sha256(module.read_bytes()).hexdigest() != code_hash):
        raise ValueError("Registered node worker identity changed")
    spec = importlib.util.spec_from_file_location("fleet_worker", module)
    worker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(worker)
    print(json.dumps(dispatch(worker, root, json.load(sys.stdin))))


if __name__ == "__main__":
    main()
