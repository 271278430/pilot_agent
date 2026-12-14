import importlib.metadata
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path


def main():
    config = json.loads(sys.argv[1])
    if importlib.metadata.version("vllm") != "0.10.2":
        raise RuntimeError("This Ray collector requires vLLM 0.10.2 V1")
    runtime = Path("/runtime")
    (runtime / "binding.json").write_text(json.dumps(config["binding"]))
    (runtime / "pilot_ray_worker.py").write_text(config["worker"])
    if config.get("online"):
        (runtime / "online").mkdir(mode=0o700)
        (runtime / "online.json").write_text(json.dumps(config["online"]))
        for name in ("ray_online", "inference_stream"):
            (runtime / (name + ".py")).write_text(config["online_sources"][name])
    python_path = os.pathsep.join(part for part in ("/runtime", os.environ.get("PYTHONPATH")) if part)
    env = {**os.environ, "PYTHONPATH": python_path, "HOME": "/tmp", "VLLM_USE_V1": "1", "RAY_ADDRESS": config["gcs"],
           "VLLM_HOST_IP": config["address"], "GLOO_SOCKET_IFNAME": "eth0", "NCCL_SOCKET_IFNAME": "eth0",
           "NCCL_IB_DISABLE": "1", "HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1"}
    cluster_env = {key: value for key, value in env.items() if key != "RAY_ADDRESS"}
    processes = []
    try:
        cluster = subprocess.Popen(config["ray"], env=cluster_env, start_new_session=True)
        processes.append(cluster)
        if config.get("serve"):
            check = ("import ray,sys;ray.init(address=sys.argv[1],logging_level='ERROR');"
                     "assert len([n for n in ray.nodes() if n['Alive'] and n['Resources'].get('GPU')==1])==2")
            while time.time() < config["deadline"] and cluster.poll() is None:
                try:
                    if subprocess.run([sys.executable, "-c", check, config["gcs"]], env=env, timeout=8).returncode == 0:
                        break
                except subprocess.TimeoutExpired:
                    pass
                time.sleep(1)
            if time.time() >= config["deadline"] or cluster.poll() is not None:
                raise RuntimeError("Ray did not register both reviewed GPU workers")
            processes.append(subprocess.Popen(config["serve"], env=env, start_new_session=True))
        while time.time() < config["deadline"] and all(proc.poll() is None for proc in processes):
            time.sleep(0.5)
    finally:
        for proc in reversed(processes):
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)


if __name__ == "__main__":
    main()
