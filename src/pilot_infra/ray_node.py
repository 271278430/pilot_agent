import hashlib
import importlib.util
import ipaddress
import json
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
    return ["create", "--rm", "--name", name, "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--user", "65534:65534", "--pids-limit", "512", "--cpu-quota", str(limits["cpu_cores"] * 100000),
            "--memory", str(int(memory * 1024**3)), "--memory-swap", str(int(memory * 1024**3)), "--shm-size", "256m",
            "--network", data["site"]["network_id"], "--ip", config["address"], "--gpus", "device=" + uuid,
            "--mount", "type=bind,src=" + data["model_path"] + ",dst=/model,readonly", "--log-driver", "none",
            "--tmpfs", "/tmp:rw,nosuid,nodev,size=512m,mode=1777", "--tmpfs", "/runtime:rw,nosuid,nodev,size=512m,mode=1777",
            *[item for key, val in labels.items() for item in ("--label", key + "=" + val)],
            "-e", "CUDA_VISIBLE_DEVICES=" + uuid, "-e", "PYTHONDONTWRITEBYTECODE=1", "--entrypoint", "python3",
            data["image_digest"], "-B", "-c", worker.LEASE_SUPERVISOR, str(data["deadline"]), "python3", "-B", "-c",
            data["bootstrap"], json.dumps(config, separators=(",", ":"))]


def verify_process(worker, container, record):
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
                return {**record, "container_id": container["Id"], "host_gpu_pid": host_pid}
    raise ValueError("Ray worker process did not match the allocated CUDA GPU and container")


PROBE = """import http.client,json,sys
p=json.loads(sys.argv[1]);c=http.client.HTTPConnection("127.0.0.1",p["port"],timeout=20)
try:
 c.request("GET","/health");r=c.getresponse();r.read(4096)
 if r.status!=200:print(json.dumps({"pending":True}));sys.exit(0)
except (OSError,http.client.HTTPException):
 print(json.dumps({"pending":True}));sys.exit(0)
c.close()
c=http.client.HTTPConnection("127.0.0.1",p["port"],timeout=30)
body={"model":p["model"],"prompt":"Answer with one digit. What is 2+2?","request_id":p["request"],"temperature":0,"max_tokens":8}
c.request("POST","/v1/completions",json.dumps(body),{"Content-Type":"application/json","X-Request-Id":p["request"]})
r=c.getresponse();raw=r.read(65537);assert len(raw)<=65536 and r.status==200
v=json.loads(raw);print(json.dumps({"status":r.status,"request_id":p["request"],"engine_response_id":v["id"],
 "model":v["model"],"output":v["choices"][0]["text"],"path":"/v1/completions","prompt_tokens":v["usage"]["prompt_tokens"],
 "completion_tokens":v["usage"]["completion_tokens"]}))"""


def dispatch(worker, root, data):
    import fcntl

    action, role, gpu = data["action"], data["role"], data["gpu_id"]
    if worker.node_identity() != data["node_identity"]:
        raise ValueError("Registered Ray node identity changed")
    site, members = data["site"], data["members"]
    if action == "inspect":
        checked_network(worker.network_info(site["network_id"]), site, members)
        return {"gpu_uuid": gpu_inventory(worker, gpu), "network_id": site["network_id"]}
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
            if obj:
                worker.atomic(journal, {"scope": scope, "container_id": obj["Id"]})
                worker.docker(["rm", "-f", obj["Id"]])
            elif state.get("creating"):
                raise ValueError("Original Docker create has no confirmed outcome")
            if worker.inspect(name):
                raise ValueError("Ray container still present")
            if claimed == scope:
                gpu_inventory(worker, gpu)
                lock.unlink()
                worker.sync_directory(lock.parent)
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
            worker.atomic(journal, {"scope": scope, "container_id": cid})
            if worker.distributed_fenced(root, scope) or time.time() >= data["deadline"]:
                raise ValueError("Ray launch was fenced after creating its container")
            worker.docker(["start", cid], timeout=45)
            return {"container_id": cid}
        if not obj or not obj["State"]["Running"] or claimed != scope:
            raise ValueError("Original Ray container is unavailable")
        if action == "probe":
            command = ["python3", "-B", "-c", PROBE, json.dumps(data["probe"])]
        elif action == "collect":
            code = ("from pathlib import Path;import json;f=list(Path('/runtime').glob('forward-*.json'));"
                    "assert len(f)<=1 and all(p.stat().st_size<8192 for p in f);"
                    "print(json.dumps([json.loads(p.read_text()) for p in f]))")
            command = ["python3", "-B", "-c", code]
        else:
            raise ValueError("Unknown Ray site action")
    result = worker.docker(["exec", obj["Id"], *command], timeout=40)
    output = json.loads(result.stdout)
    if action == "collect":
        return [verify_process(worker, obj, row) for row in output]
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
