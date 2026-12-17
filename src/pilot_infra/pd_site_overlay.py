"""Load the three reviewed SGLang modules for one PD role into a pinned image."""

import json
import re
from pathlib import PurePosixPath

from . import pd_site_aux as aux

# Python still reads existing bytecode with -B. No process can create a named
# directory in procfs' numeric file-descriptor table, even on a writable tmpfs.
CACHE_PREFIX = "/proc/self/fd/pilot-pd-no-pyc"

# Runs first in the original CPU-only carrier and again under PID1 in the
# inference container. Finding specifications never imports the SGLang package.
INSPECT = '''import hashlib, importlib.machinery as machinery, importlib.util, json, os, stat, sys
from pathlib import Path
pins=json.loads(sys.argv[1])
spec=importlib.util.find_spec("sglang")
package=None
if spec and isinstance(spec.loader,machinery.SourceFileLoader) and spec.origin:
    init=Path(spec.origin)
    if init.name=="__init__.py" and init.parent.name=="sglang" and init.resolve(strict=True)==init:
        package=init.parent
def check(name, expected):
    target=package/name
    try:
        physical=target.resolve(strict=True)
    except FileNotFoundError:
        return ["file_missing",None]
    rel=Path(name).with_suffix("").parts
    search=[str(package)]
    for index in range(len(rel)):
        # Each parent search directory has already been resolved. A bare name
        # also resolves implicit namespaces without importing the parent package.
        child=machinery.PathFinder.find_spec(rel[index],search)
        if child is None:
            return ["module_missing",None]
        search=child.submodule_search_locations
        if index+1<len(rel) and search is None:
            return ["module_shadowed",None]
    info=target.lstat()
    if (physical!=target or child.origin!=str(target) or not isinstance(child.loader,machinery.SourceFileLoader)
            or not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or not 0<info.st_size<=2000000):
        return ["source_identity_differs",None]
    with target.open("rb") as stream:
        raw=stream.read(2000001)
        if not os.path.samestat(info,os.fstat(stream.fileno())) or len(raw)!=info.st_size:
            return ["source_identity_differs",None]
    digest=hashlib.sha256(raw).hexdigest()
    if digest!=expected:
        return ["sha256_differs",digest]
    compile(raw,str(target),"exec",dont_inherit=True)
    return ["matched",digest]
files={name:check(name,pin) if package else ["package_missing",None] for name,pin in pins.items()}
if len(sys.argv)>2:
    if (str(package)!=sys.argv[2] or not sys.dont_write_bytecode or sys.pycache_prefix!=os.environ["PYTHONPYCACHEPREFIX"]
            or any(item[0]!="matched" for item in files.values())):
        raise SystemExit("The mounted SGLang sources differ from the reviewed role")
    os.execv(sys.executable,[sys.executable,*sys.argv[3:]])
print(json.dumps({"package":str(package) if package else None,"files":files},allow_nan=False))
'''


def _package_path(value):
    if not isinstance(value, str) or not re.fullmatch(r"/[A-Za-z0-9_.+/-]+/sglang", value):
        raise ValueError("Untrusted SGLang package location in the cached image")
    path = PurePosixPath(value)
    if (str(path) != value or ".." in path.parts or value.startswith("//")
            or path.parts[1] in {"proc", "sys", "dev", "run", "tmp", "model", "jit", "runtime", "pilot-packages", "pilot-driver"}):
        raise ValueError("SGLang package overlaps a sandbox mount or uses an invalid location")
    return path


def inspect_originals(docker, holder, role, image_python_path=None, *, dp_protocol=None):
    from .fleet_worker import validate_image_python_path
    from .pd_site_bundle import selected_sources

    if dp_protocol is not None:
        from .pd_attention_dp_sources import attention_dp_sources

        if dp_protocol != "attention_dp2_gateway_v1":
            raise ValueError("Unsupported DP gateway role overlay")
        pins = attention_dp_sources(role)
    else:
        pins = {name: values[0] for name, values in selected_sources(role).items()}
        if role == "decode":
            pins[aux.CODEC] = aux.ORIGINAL_CODEC
    args = ["container", "exec", "--user", "65534:65534", "--env", "HOME=/tmp", "--env", "PYTHONPYCACHEPREFIX=" + CACHE_PREFIX]
    if validate_image_python_path(image_python_path):
        args += ["--env", "PYTHONPATH=" + image_python_path]
    raw = docker([*args, holder, "python3", "-B", "-c", INSPECT, json.dumps(pins)])
    obj = json.loads(raw)
    if not isinstance(obj, dict) or set(obj) != {"package", "files"} or not isinstance(obj["files"], dict) or set(obj["files"]) != set(pins):
        raise ValueError("Incomplete image compatibility report")
    package = _package_path(obj["package"]) if obj["package"] is not None else None
    files = {}
    for name, pin in pins.items():
        item = obj["files"][name]
        if not isinstance(item, list) or len(item) != 2:
            raise ValueError("Invalid image compatibility result")
        status, actual = item
        if ((status == "package_missing") != (package is None)
                or status not in {"matched", "file_missing", "package_missing", "sha256_differs",
                                  "module_missing", "module_shadowed", "source_identity_differs"}
                or (status in {"matched", "sha256_differs"} and (not isinstance(actual, str)
                    or not re.fullmatch(r"[a-f0-9]{64}", actual) or (status == "matched") != (pin == actual)))
                or (status not in {"matched", "sha256_differs"} and actual is not None)):
            raise ValueError("Invalid image compatibility result")
        files[name] = {"expected_sha256": pin, "actual_sha256": actual, "status": status}
    return package, files


def prepare(docker, state, scope, profile):
    from .pd_site_bundle import selected_sources, verified_sources

    if profile["relay_image_digest"] != scope["image_digest"]:
        raise ValueError("Candidate inspection requires the same pinned engine and carrier image")
    role = scope["role"]
    archive = profile["candidates"]["archive_sha256"]
    sources, candidates = verified_sources(state, archive, role, with_pins=True)
    recipe = profile["recipe"]
    protocol = recipe.get("pd_dp_protocol")
    if protocol is not None:
        from .pd_attention_dp_sources import attention_dp_candidate_sources, attention_dp_sources

        if protocol != "attention_dp2_gateway_v1":
            raise ValueError("DP diagnostic material cannot authorize a gateway mount")
        originals = attention_dp_sources(role)
        effective = attention_dp_candidate_sources(role, gateway=True)
        if (recipe.get("upstream_sources") != originals or recipe.get("dp_capture_sources") != effective
                or candidates != {name: pin for name, pin in effective.items() if pin != originals[name]}):
            raise ValueError("Installed DP overlay differs from the reviewed gateway role")
        package, files = inspect_originals(docker, profile["relay_container_id"], role, recipe.get("image_python_path"), dp_protocol=protocol)
    else:
        if set(candidates) != set(selected_sources(role)):
            raise ValueError("The installed archive is incompatible with the approved role protocol")
        package, files = inspect_originals(docker, profile["relay_container_id"], role, recipe.get("image_python_path"))
        effective = dict(candidates)
        if role == "decode":
            effective[aux.CODEC] = aux.ORIGINAL_CODEC
    compatible = all(f["status"] == "matched" for f in files.values())
    report = {"archive_sha256": archive, "compatible": compatible, "files": files, "formal_acceptance": False,
              "status": "matched" if compatible else "package_missing" if package is None else "incompatible_sources"}
    if not compatible:
        return report, None
    if set(sources) != set(candidates):
        raise ValueError("Incomplete installed role candidate set")
    mounts = []
    for name in sorted(candidates):
        source = str(sources[name])
        if not source.startswith("/") or any(char in source for char in ",\r\n\0"):
            raise ValueError("Invalid installed candidate mount source")
        mounts.append(f"type=bind,src={source},dst={package / name},readonly,bind-recursive=disabled")
    return report, {"mounts": mounts, "package": str(package), "pins": effective}


def guard(overlay, argv):
    if argv[:3] != ["python3", "-m", "sglang.launch_server"]:
        raise ValueError("Only an enrolled SGLang engine can load role candidates")
    return ["python3", "-B", "-c", INSPECT, json.dumps(overlay["pins"], sort_keys=True), overlay["package"], *argv[1:]]
