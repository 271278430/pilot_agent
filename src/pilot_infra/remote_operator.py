import base64
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

from repopilot.storage import atomic_json

from .fleet_worker import operator_member, operator_wheel, operator_wheel_version
from .store import digest


def registered_profiles(root):
    directory = Path(root) / ".local/operator-modules"
    return [json.loads(path.read_bytes()) for path in sorted(directory.glob("*/profile.json")) if path.parent.name[:1] != "."]


def registered_swiglu_source(root, profile):
    from .software_templates import SWIGLU_MODULE

    sources = set()
    for recipe in registered_profiles(root):
        if (recipe.get("module") != SWIGLU_MODULE or recipe.get("backend") != "sglang-node-module" or recipe.get("version") != "0.5.17"
                or recipe.get("server_id") != profile["server_id"] or recipe.get("image_digest") != profile["image_digest"]):
            continue
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", str(recipe.get("id"))):
            raise ValueError("Invalid registered operator profile")
        path = Path(root).resolve() / ".local/operator-modules" / recipe["id"] / "source" / SWIGLU_MODULE
        if path.resolve() != path or not path.is_file() or path.stat().st_nlink != 1 or path.stat().st_size > 400000:
            raise ValueError("Registered SwiGLU module source is unavailable")
        source = path.read_bytes()
        if hashlib.sha256(source).hexdigest() != recipe.get("baseline_sha256"):
            raise ValueError("Registered SwiGLU module source changed")
        sources.add(source.decode())
    if len(sources) > 1:
        raise ValueError("Conflicting SwiGLU module sources for the registered image")
    return next(iter(sources), None)


def image_binding(image):
    env = image.get("environment") or {}
    return {"backend": "sglang-node-module", "server_id": image.get("server_id"), "image_id": image.get("id"), "image_digest": image.get("digest"),
            "runtime_packages_sha256": env.get("runtime_packages_sha256"), "version": (env.get("packages") or {}).get("sglang")}


def image_matches(recipe, image):
    return bool(image and image.get("server_id") and image.get("backend") == "docker" and image.get("engine") == "sglang"
                and re.fullmatch(r"sha256:[0-9a-f]{64}", str(image.get("digest")))
                and operator_wheel_version(recipe.get("version")) is not None and re.fullmatch("[0-9a-f]{64}", str(recipe.get("runtime_packages_sha256")))
                and all(recipe.get(k) == v for k, v in image_binding(image).items()))


def check_image(recipe, image):
    if not image_matches(recipe, image):
        raise ValueError("Registered SGLang image, source node or frozen runtime packages differ")


def register(infra, request):
    from .asset_service import AssetService
    from .engine_source import profiles

    fields = {"id", "label", "server_id", "image_id", "module"}
    expected = {"expected_image_digest", "expected_runtime_packages_sha256"}
    if (not isinstance(request, dict) or set(request) not in (fields, fields | expected)
            or not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", str(request["id"]))
            or not isinstance(request["id"], str) or not all(isinstance(request[k], str) and re.fullmatch("[a-zA-Z0-9_-]{1,80}", request[k])
                                                            for k in ("server_id", "image_id"))
            or not isinstance(request["label"], str) or not 1 <= len(request["label"]) <= 100 or not request["label"].isprintable()):
        raise ValueError("Supply a profile id, label, registered server, image and operator module")
    module = operator_member(request["module"])
    assets = infra.assets.read()
    machine = next((m for m in assets["machines"] if m["id"] == request["server_id"]), {})
    image = next((i for i in assets["images"] if i["id"] == request["image_id"] and i.get("server_id") == request["server_id"]), {})
    fleet = AssetService(infra.root)
    executor = fleet.executor(request["server_id"])
    server = infra.resources.registry.get(request["server_id"])
    if machine.get("operator_module_supported") is not True or not infra.resources.registry.operator_registration_supported(server, executor):
        raise ValueError("Operator registration requires a capable executor and Owner source-edit policy")
    env = image.get("environment") or {}
    base = Path(infra.root).resolve() / ".local/operator-modules"
    dest = base / request["id"]
    if dest.resolve() != dest:
        raise ValueError("Operator profile directory changed")
    if expected <= request.keys() and (request["expected_image_digest"] != image.get("digest")
                                      or request["expected_runtime_packages_sha256"] != env.get("runtime_packages_sha256")):
        raise ValueError("The selected image or runtime package digest changed before operator registration")
    recipe = {**{k: request[k] for k in fields}, **image_binding(image), "build_timeout": 60, "source_root": str(dest / "source")}
    check_image(recipe, image)
    probe = fleet.transport.call(server, executor, "probe", {})
    if (probe.get("worker_sha256") != executor["probe"]["worker_sha256"] or probe.get("executor_epoch") != executor["probe"]["executor_epoch"]
            or type(probe.get("sglang_operator_module")) is not int or probe["sglang_operator_module"] != 1):
        raise ValueError("Registered operator executor changed")
    observed = fleet.transport.call(server, executor, "read_operator_module", {"runtime_packages_sha256": recipe["runtime_packages_sha256"], "module": module})
    wire = observed["source"]
    if not isinstance(wire, str) or not 0 < len(wire) <= 533336:
        raise ValueError("Invalid bounded operator source")
    source = base64.b64decode(wire, validate=True)
    original = hashlib.sha256(source).hexdigest()
    if original != observed["sha256"] or len(source) > 400000:
        raise ValueError("Registered operator source changed in transit")
    compile(source, module, "exec")
    fresh = infra.assets.read()
    current = next((i for i in fresh["images"] if i["id"] == request["image_id"] and i.get("server_id") == request["server_id"]), None)
    if not image_matches(recipe, current) or not any(m["id"] == request["server_id"] and m.get("operator_module_supported") is True for m in fresh["machines"]):
        raise ValueError("Operator registration changed while reading the frozen module")
    recipe.update(baseline_sha256=original, source_digest=digest({module: original}))
    answer = {k: recipe[k] for k in ("id", "backend", "server_id", "image_id", "image_digest", "module", "version", "baseline_sha256", "runtime_packages_sha256")}
    for existing in profiles(infra.root):
        if existing["id"] == request["id"]:
            if existing == recipe and hashlib.sha256((dest / "source" / module).read_bytes()).hexdigest() == original:
                return answer
            raise ValueError("Profile id already belongs to a different source recipe")
    base.mkdir(parents=True, exist_ok=True, mode=0o700)
    with tempfile.TemporaryDirectory(prefix=".register-", dir=base) as temporary:
        staged = Path(temporary) / "registration"
        target = staged / "source" / module
        target.parent.mkdir(parents=True)
        target.write_bytes(source)
        atomic_json(staged / "profile.json", recipe, private=True)
        try:
            os.rename(staged, dest)
        except OSError:
            if not dest.is_dir() or json.loads((dest / "profile.json").read_bytes()) != recipe or (dest / "source" / module).read_bytes() != source:
                raise
    return answer


def build_module(candidate, operation, recipe, destination, cancelled):
    from .engine_source import artifact_path

    destination = artifact_path(destination)
    base = destination.parent.parent
    name = recipe["module"]
    source = (base / "engine-source" / name).read_bytes()
    hashed = hashlib.sha256(source).hexdigest()
    if candidate["engine_source"]["files"] != {name: hashed}:
        raise ValueError("Remote recipe permits exactly the registered SGLang module")
    compile(source, name, "exec")
    component = operator_wheel_version(recipe["version"])
    wheel = destination / f"pilot_sglang_operator-{component}-py3-none-any.whl"
    wheel.write_bytes(operator_wheel(name, recipe["version"], source))
    runtime = destination / "runtime" / name
    runtime.parent.mkdir(parents=True)
    runtime.write_bytes(source)
    if cancelled():
        raise InterruptedError("Operator packaging cancelled before publication")
    value = {"candidate_digest": candidate["digest"], "source_digest": digest({name: hashed}), "job_id": operation,
             "wheel": wheel.relative_to(base).as_posix(), "wheel_sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
             "runtime": (destination / "runtime").relative_to(base).as_posix(), "runtime_files": {name: hashed}, "version": recipe["version"],
             "build_runtime": "pure_python_module", "build_image": recipe["image_digest"]}
    atomic_json(base / "engine-artifact.json", value, private=True)
    return {"passed": True, "artifact": value, "stage": "registered_module_packaged", "inference_verified": False}


def launch_artifact(engine):
    from .engine_source import artifact_path

    recipe = engine.candidate["engine_source"]["profile"]
    check_image(recipe, engine.image)
    artifact = engine.artifact()
    module = recipe["module"]
    base = artifact_path(engine.paths()[0])
    source = (base / artifact["runtime"] / module).read_bytes()
    if (artifact.get("version") != recipe["version"] or artifact.get("build_runtime") != "pure_python_module" or artifact.get("build_image") != engine.image["digest"]
            or hashlib.sha256(operator_wheel(module, recipe["version"], source)).hexdigest() != artifact["wheel_sha256"]):
        raise ValueError("Remote operator wheel differs from the approved candidate")
    return {"module": module, "version": recipe["version"], "baseline_sha256": recipe["baseline_sha256"], "wheel_sha256": artifact["wheel_sha256"],
            "source": base64.b64encode(source).decode("ascii"),
            "review_sha256": digest({"task_id": engine.task["id"], "candidate_digest": engine.candidate["digest"], "artifact": artifact})}


def verify_mount(infra, task, candidate, identity, assets):
    from .deployment_comparison import require
    from .engine_source import EngineSource

    recipe = candidate["engine_source"]["profile"]
    require(recipe == assets.get("engine_source_profile") and recipe["backend"] == "sglang-node-module", "operator_recipe_changed")
    check_image(recipe, assets["image"])
    artifact = EngineSource(infra).admitted(task, candidate)
    require(mount_matches(task, candidate, identity, artifact), "operator_mount_unverified")


def mount_matches(task, candidate, identity, artifact):
    recipe = candidate["engine_source"]["profile"]
    module = recipe["module"]
    files = artifact["runtime_files"]
    expected = {"module": module, "version": recipe["version"], "source_sha256": files[module], "source_digest": digest(files),
                "wheel_sha256": artifact["wheel_sha256"], "review_sha256": digest({"task_id": task["id"], "candidate_digest": candidate["digest"], "artifact": artifact}),
                "launch_operation": identity["launch_operation"], "runtime_packages_sha256": recipe["runtime_packages_sha256"], "candidate_digest": candidate["digest"]}
    return (artifact.get("version") == recipe["version"] and artifact.get("build_runtime") == "pure_python_module" and artifact["build_image"] == identity["image"]
            and files == candidate["engine_source"]["files"] and len(files) == 1 and identity["checks"].get("operator_mount") is True
            and identity.get("operator_mount") == expected)
