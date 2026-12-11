"""Read-only Docker inventory; secrets and arbitrary daemon commands are excluded."""

import inspect
import re

from .fleet_worker import image_store_info


def image_storage(inventory, *, expected_store=None):
    daemon = inventory.get("daemon") if isinstance(inventory.get("daemon"), dict) else {}
    containers = inventory.get("containers")
    ownership = ([row.get("owned") if isinstance(row, dict) else None for row in containers]
                 if isinstance(containers, list) else [])
    known = isinstance(containers, list) and all(type(value) is bool for value in ownership)
    external = sum(value is False for value in ownership)
    identity = daemon.get("identity_sha256")
    private = bool(re.fullmatch(r"[0-9a-f]{64}", str(expected_store)) and inventory.get("image_store_sha256") == expected_store)
    return {
        "scope": "registered_dedicated_daemon" if private else "node_docker_daemon",
        "shared_images_preserved": True,
        "isolation": {
            "status": "external_containers_observed" if external else "dedicated_store_verified" if private else "unverified",
            "daemon_identity_sha256": identity if isinstance(identity, str) and re.fullmatch(r"[a-f0-9]{64}", identity) else None,
            "docker_root_on_data_disk": daemon.get("data_disk") if type(daemon.get("data_disk")) is bool else None,
            "observed_external_containers": external if known or external else None,
            "inventory_complete": inventory.get("truncated") is False and known and isinstance(inventory.get("images"), list),
            "dedicated_endpoint_verified": private,
            "content_store_verified": private,
            "snapshot_store_verified": private,
        },
    }


def inventory(request):
    import hashlib
    import json
    import os
    import re
    import subprocess
    from pathlib import Path

    password = os.environ.get("PILOT_NODE_DOCKER_SUDO_PASSWORD")
    prefix = (
        ["sudo", "-S", "-p", "", "/usr/bin/docker"]
        if password
        else ["sudo", "-n", "/usr/bin/docker"]
        if os.environ.get("PILOT_NODE_DOCKER_USE_SUDO") == "1"
        else ["docker"]
    )
    store = request.get("image_store")
    if store:
        image_store_info(store, request["owner_namespace"], prefix, password, expected=store["sha256"])
        prefix += ["--host", "unix://" + store["root"] + "/engine.sock"]

    def docker(args):
        env = {
            k: v
            for k, v in os.environ.items()
            if k not in {"PILOT_NODE_DOCKER_SUDO_PASSWORD", "PILOT_NODE_DOCKER_USE_SUDO"} and (not store or not k.startswith("DOCKER_"))
        }
        result = subprocess.run(
            [*prefix, *args],
            input=password + "\n" if password else None,
            capture_output=True,
            text=True,
            env=env,
            timeout=15,
        )
        if result.returncode:
            raise ValueError("节点Docker访问失败或所选对象已变化")
        return result.stdout

    info = json.loads(docker(["info", "--format", "{{json .}}"]))
    owned = {}
    root = Path(request["root"]) if request.get("root") else None
    if root and root.is_dir() and not root.is_symlink():
        marker = root / "pilot-executor.json"
        if (
            marker.is_file()
            and json.loads(marker.read_text()).get("owner_namespace") == request["owner_namespace"]
        ):
            for path in (root / "services").glob("*.json"):
                if path.is_symlink():
                    continue
                record = json.loads(path.read_text())
                if record.get("container_id"):
                    owned[record["container_id"]] = {
                        "task_id": path.stem,
                        "kind": "inference",
                        "labels": record["labels"],
                    }
            for path in (root / "operations").glob("*.json"):
                if path.is_symlink():
                    continue
                record = json.loads(path.read_text()).get("adapter_container") or {}
                if record.get("container_id"):
                    owned[record["container_id"]] = {
                        "task_id": record["labels"].get("pilot.adapter.task"),
                        "kind": "adapter",
                        "labels": record["labels"],
                    }
            for workspace in list((root / "workspaces").glob("pilot-workbench-*"))[:256]:
                if workspace.is_symlink() or not re.fullmatch(
                    r"pilot-workbench-[a-f0-9]{32}", workspace.name
                ):
                    continue
                task_id = workspace.name.removeprefix("pilot-workbench-")
                lease = workspace / "lease.json"
                if (
                    not lease.is_file()
                    or lease.is_symlink()
                    or json.loads(lease.read_text()) != {"task_id": task_id, "root": str(workspace)}
                ):
                    continue
                for cid in list((workspace / "jobs").glob("*/container.cid"))[:256]:
                    if cid.is_symlink() or not re.fullmatch(r"[a-f0-9]{32}", cid.parent.name):
                        continue
                    identity = cid.read_text().strip()
                    if re.fullmatch(r"[a-f0-9]{64}", identity):
                        owned[identity] = {
                            "task_id": task_id,
                            "kind": "software",
                            "labels": {"pilot.workbench": task_id},
                        }
    ids = list(dict.fromkeys(docker(["image", "ls", "-q", "--no-trunc"]).splitlines()))
    images = []
    images_truncated = len(ids) > 256
    for start in range(0, min(len(ids), 256), 32):
        for image in json.loads(docker(["image", "inspect", *ids[start : start + 32]])):
            images.append(
                {k: image.get(k) for k in ("Id", "RepoTags", "RepoDigests", "Size", "Created")}
            )
    ids = docker(["ps", "-aq", "--no-trunc"]).splitlines()
    containers = []
    candidates = set(request.get("model_paths", [])) if request.get("discover_models") else set()
    for start in range(0, min(len(ids), 512), 32):
        for container in json.loads(docker(["inspect", *ids[start : start + 32]])):
            if request.get("discover_models") and container["State"]["Status"] == "running":
                candidates.update(m["Source"] for m in container.get("Mounts", []) if m.get("Type") == "bind")
            expected = owned.get(container["Id"])
            ours = bool(
                expected
                and all(
                    container["Config"].get("Labels", {}).get(k) == v
                    for k, v in expected["labels"].items()
                )
            )
            containers.append(
                {
                    "id": container["Id"],
                    "name": container["Name"].lstrip("/"),
                    "image": container["Image"],
                    "state": container["State"]["Status"],
                    "started_at": container["State"].get("StartedAt"),
                    "owned": ours,
                    "task_id": expected["task_id"] if ours else None,
                    "kind": expected["kind"] if ours else "external",
                    "ports": container.get("NetworkSettings", {}).get("Ports", {}),
                }
            )
    machine = hashlib.sha256(Path("/etc/machine-id").read_text().strip().encode()).hexdigest()
    daemon_id = info.get("ID")
    daemon_identity = None
    if isinstance(daemon_id, str) and re.fullmatch(r"[A-Za-z0-9:-]{1,128}", daemon_id):
        daemon_identity = hashlib.sha256((machine + ":" + daemon_id).encode()).hexdigest()
    root_path = info.get("DockerRootDir")
    data_disk = None
    if isinstance(root_path, str) and Path(root_path).is_absolute():
        try:
            data_disk = Path(root_path).stat().st_dev != Path("/").stat().st_dev
        except OSError:
            pass
    models = []
    for raw in sorted(candidates)[:256]:
        path = Path(raw)
        try:
            if (not path.is_absolute() or len(path.parts) < 3 or path.resolve(strict=True) != path
                    or path.parts[1] in {"proc", "sys", "dev", "etc", "boot"} or not path.is_dir()
                    or not (path / "config.json").is_file() or (path / "config.json").is_symlink()):
                continue
            with os.scandir(path) as children:
                names = set()
                for i, entry in enumerate(children):
                    if i >= 1024:
                        break
                    if entry.is_file(follow_symlinks=False):
                        names.add(entry.name)
            if (not any(n.endswith(".safetensors") for n in names)
                    or not ("tokenizer.json" in names or any(n.endswith(".model") for n in names))):
                continue
            stat = path.stat()
            token = hashlib.sha256(json.dumps([machine, str(path), stat.st_dev, stat.st_ino]).encode()).hexdigest()
            models.append({"candidate_id":token, "path":str(path), "label":path.name[:100]})
        except (OSError, ValueError):
            continue
    return {
        "daemon": {
            "version": info["ServerVersion"],
            "root": root_path,
            "data_disk": data_disk,
            "identity_sha256": daemon_identity,
            "driver": info.get("Driver"),
            "runtimes": sorted(info.get("Runtimes", {})),
        },
        "images": images,
        **({"image_store_sha256": store["sha256"]} if store else {}),
        "containers": containers,
        "machine_identity": machine,
        "model_directories": models,
        "model_paths_truncated": len(candidates) > 256,
        "truncated": images_truncated or len(ids) > 512,
        "management_boundary": "外部容器仅查看；Pilot容器通过所属任务停止/恢复，不开放任意Docker命令",
    }


def program():
    return (
        inspect.getsource(image_store_info) + "\n" + inspect.getsource(inventory)
        + "\nimport json,sys\ntry:\n value=inventory(json.load(sys.stdin));print(json.dumps({'ok':True,'value':value}))\nexcept Exception as e:\n print(json.dumps({'ok':False,'error':str(e)[:500]}))"
    )
