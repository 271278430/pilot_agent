"""Portable, standard-library-only node worker. No LLM and no arbitrary shell."""

import base64
import csv
import datetime
import email.utils
import hashlib
import http.client
import io
import ipaddress
import json
import math
import os
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
import zipfile
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path

try:
    import fcntl
except ImportError:  # Metadata resolution is also used by the Windows Owner UI.
    fcntl = None

SUFFIXES = {".json", ".safetensors", ".model", ".txt", ".jinja", ".jinja2", ".tiktoken"}
MIN_ASSET_BYTES = 1024
MAX_ASSET_BYTES = 2 * 1024**4
MAX_PACKAGE_BYTES = 2 * 1024**3
MAX_PACKAGE_FILE_BYTES = 192 * 1024**2
MAX_PACKAGE_FILES = 48_000
MAX_PACKAGE_ENTRIES = 1024
DEFAULT_PACKAGE_FILES = 12_000
DEFAULT_PACKAGE_FILE_BYTES = 128 * 1024**2


def operator_member(module):
    if (not isinstance(module, str) or len(module) > 200 or not re.fullmatch(r"sglang/srt/(?:[A-Za-z_]\w*/)*[A-Za-z_]\w*\.py", module, re.ASCII)
            or module.endswith("/__init__.py")):
        raise ValueError("Select a single Python operator module under sglang/srt")
    return module


def operator_wheel_version(version):
    if not isinstance(version, str) or not 1 <= len(version) <= 48:
        return None
    match = re.fullmatch(
        r"((?:[0-9]+!)?[0-9]+(?:\.[0-9]+)*(?:(?:a|b|rc)[0-9]+)?(?:\.post[0-9]+)?(?:\.dev[0-9]+)?)"
        r"(?:\+([a-z0-9]+(?:[._-][a-z0-9]+)*))?", version, re.IGNORECASE | re.ASCII)
    if not match:
        return None
    public, local = match.groups()
    return public if local is None else public + "+" + re.sub("[-_]", ".", local.lower())


def operator_wheel(module, version, source):
    operator_member(module)
    component = operator_wheel_version(version)
    if not component or not isinstance(source, bytes) or not 0 < len(source) <= 400000:
        raise ValueError("Invalid operator distribution or source size")
    metadata = "pilot_sglang_operator-" + component + ".dist-info/"
    members = {module: source, metadata + "METADATA": f"Metadata-Version: 2.1\nName: pilot-sglang-operator\nVersion: {version}\n".encode(),
               metadata + "WHEEL": b"Wheel-Version: 1.0\nGenerator: Pilot\nRoot-Is-Purelib: true\nTag: py3-none-any\n"}
    records = io.StringIO()
    for name, data in sorted(members.items()):
        hashed = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
        csv.writer(records).writerow([name, "sha256=" + hashed, str(len(data))])
    csv.writer(records).writerow([metadata + "RECORD", "", ""])
    members[metadata + "RECORD"] = records.getvalue().encode()
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        for name, data in sorted(members.items()):
            info = zipfile.ZipInfo(name)
            info.create_system = 3
            info.external_attr = 0o100444 << 16
            archive.writestr(info, data)
    return output.getvalue()


def read_operator_module(root, signature, module):
    operator_member(module)
    if not isinstance(signature, str) or not re.fullmatch("[0-9a-f]{64}", signature):
        raise ValueError("Invalid frozen runtime package identity")
    path = path_in(root, f"runtime-packages/{signature}/{module}")
    with os.fdopen(os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not 0 < info.st_size <= 400000:
            raise ValueError("Invalid frozen operator source")
        source = stream.read(400001)
        after = os.fstat(stream.fileno())
        if len(source) != info.st_size or info.st_mtime_ns != after.st_mtime_ns or not os.path.samestat(info, path.lstat()):
            raise ValueError("Frozen operator source changed")
    return source


def operator_material(root, request, operation):
    source = request["candidate"].get("engine_source")
    artifact = request.get("operator_artifact")
    if not source and artifact is None:
        return None, None
    if (not isinstance(artifact, dict) or set(artifact) != {"module", "version", "baseline_sha256", "wheel_sha256", "source", "review_sha256"}
            or request.get("action") != "launch" or request.get("distributed_run") or request.get("recipe", {}).get("engine") != "sglang"
            or not re.fullmatch("[0-9a-f]{32}", str(request.get("profile_grant_id")))
            or not re.fullmatch("[0-9a-f]{32}", str(operation))
            or not isinstance(source, dict) or set(source) != {"source_digest", "profile_digest"}
            or not all(re.fullmatch("[0-9a-f]{64}", str(h)) for h in (*source.values(), artifact["review_sha256"], artifact["wheel_sha256"]))
            or not isinstance(artifact["source"], str) or len(artifact["source"]) > 533336):
        raise ValueError("Remote engine-source loading needs a separately admitted operator module")
    env = request["image"]["environment"]
    signature = env.get("runtime_packages_sha256")
    if signature != request["candidate"].get("runtime_packages_sha256") or env["packages"].get("sglang") != artifact["version"]:
        raise ValueError("Operator runtime package or SGLang version changed")
    module = operator_member(artifact["module"])
    baseline = read_operator_module(root, signature, module)
    content = base64.b64decode(artifact["source"], validate=True)
    sha256 = hashlib.sha256(content).hexdigest()
    if (hashlib.sha256(baseline).hexdigest() != artifact["baseline_sha256"] or digest({module: sha256}) != source["source_digest"]
            or hashlib.sha256(operator_wheel(module, artifact["version"], content)).hexdigest() != artifact["wheel_sha256"]):
        raise ValueError("Operator baseline, source or approved wheel changed")
    return {"module": module, "version": artifact["version"], "source_sha256": sha256, "source_digest": source["source_digest"],
            "wheel_sha256": artifact["wheel_sha256"], "review_sha256": artifact["review_sha256"], "launch_operation": operation,
            "runtime_packages_sha256": signature, "candidate_digest": request["candidate"]["digest"]}, content


def operator_path(root, scope):
    operation = scope["launch_operation"]
    if not re.fullmatch(r"[a-f0-9]{32}", str(operation)):
        raise ValueError("Invalid operator launch generation")
    return path_in(root, f"operations/{operation}.engine.py")


def operator_file_verified(path, scope, inode):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        return (stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and 0 < info.st_size <= 400000 and not info.st_mode & 0o222
                and info.st_uid == os.getuid() and [info.st_dev, info.st_ino] == inode
                and hashlib.sha256(stream.read(400001)).hexdigest() == scope["source_sha256"] and os.path.samestat(info, path.lstat()))


def settle_operator_material(row):
    request = row["request"]
    artifact = request.get("operator_artifact")
    if isinstance(artifact, dict) and "source" in artifact:
        recorded = {**request, "operator_artifact": {k: v for k, v in artifact.items() if k != "source"}}
        row.update(request=recorded, original_request_sha256=row["request_digest"], request_digest=digest(recorded))


def check_operator_container(obj, record):
    host = (obj or {}).get("HostConfig") or {}
    ports = host.get("PortBindings") or {}
    if (not obj or obj.get("Id") != record["container_id"] or obj.get("State", {}).get("Status") != "created"
            or host.get("NetworkMode") != record["network"] or set(ports) != {"30000/tcp"} or len(ports["30000/tcp"]) != 1
            or ports["30000/tcp"][0].get("HostIp") != "127.0.0.1" or host.get("PublishAllPorts")
            or set(host.get("Tmpfs") or {}) != {"/tmp", "/jit", "/pilot-profile"} or host["Tmpfs"]["/pilot-profile"] != PROFILE_MOUNT
            or any(m.get("Type") not in {"bind", "tmpfs"} for m in obj.get("Mounts", []))
            or not all(container_contract(obj, record).values())):
        raise ValueError("Remote operator container contract differs before editable import")


def checked_loaded_kernel(value, *, package_mount=True):
    def identity(row):
        return (isinstance(row, dict) and (row.get("source") == "image" or package_mount and row.get("source") == "pilot_packages")
                and isinstance(row.get("sha256"), str) and re.fullmatch("[0-9a-f]{64}", row["sha256"]))

    if (not isinstance(value, dict) or set(value) != {"schema", "package", "native_modules", "gelu_and_mul"}
            or type(value["schema"]) is not int or value["schema"] != 1):
        return None
    package, native, export = value["package"], value["native_modules"], value["gelu_and_mul"]
    if package is None:
        return value if native is None and export is None else None
    if not identity(package) or set(package) != {"source", "sha256"} or (export is not None and type(export) is not bool):
        return None
    if native is not None:
        if (not isinstance(native, list) or not 1 <= len(native) <= 8 or not all(
            identity(row) and set(row) == {"name", "source", "sha256"} and isinstance(row["name"], str)
            and len(row["name"]) <= 128 and re.fullmatch(r"sgl_kernel(?:\.[A-Za-z_][a-zA-Z0-9_]*)*", row["name"]) for row in native
        ) or [row["name"] for row in native] != sorted({row["name"] for row in native})):
            return None
    return value


KERNEL_IMPORT_PROBE = """import hashlib, importlib.machinery as machinery, json, os, re, stat, sys, sysconfig, time
from pathlib import Path

def record_kernel(output, roots):
    result = {'schema': 1, 'package': None, 'gelu_and_mul': None, 'native_modules': None}
    budget = 128 * 1024**2
    deadline = time.monotonic() + 2

    def identity(name, module, loaders):
        nonlocal budget
        spec = getattr(module, '__spec__', None)
        if (not spec or spec.name != name or getattr(spec, '_initializing', False) or type(spec.loader) not in loaders or spec.loader.name != name
                or not isinstance(spec.origin, str) or vars(module).get('__loader__') is not spec.loader):
            return None
        path = Path(spec.origin)
        suffixes = machinery.EXTENSION_SUFFIXES if type(spec.loader) is machinery.ExtensionFileLoader else machinery.SOURCE_SUFFIXES
        sources = {source for root, source in roots.items() if path.is_relative_to(root / 'sgl_kernel')}
        if (path != Path(spec.loader.path) or spec.origin != vars(module).get('__file__')
                or not str(path).endswith(tuple(suffixes)) or len(sources) != 1 or not path.is_absolute()
                or '..' in path.parts or path.resolve(strict=True) != path):
            return None
        flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_NONBLOCK', 0) | getattr(os, 'O_BINARY', 0)
        with os.fdopen(os.open(path, flags), 'rb') as f:
            initial = os.fstat(f.fileno())
            if not stat.S_ISREG(initial.st_mode) or not 0 <= initial.st_size <= min(64 * 1024**2, budget):
                return None
            remaining = initial.st_size
            budget -= remaining
            checksum = hashlib.sha256()
            while remaining:
                if time.monotonic() >= deadline:
                    return None
                block = f.read(min(remaining, 1024**2))
                if not block:
                    return None
                checksum.update(block)
                remaining -= len(block)
            final = os.fstat(f.fileno())
            if (f.read(1) or (initial.st_size, initial.st_mtime_ns) != (final.st_size, final.st_mtime_ns)
                    or not os.path.samestat(initial, path.lstat())):
                return None
        return {'source': sources.pop(), 'sha256': checksum.hexdigest()}

    try:
        package = sys.modules.get('sgl_kernel')
        result['package'] = identity('sgl_kernel', package, (machinery.SourceFileLoader, machinery.ExtensionFileLoader))
        if result['package']:
            table = vars(package)
            result['gelu_and_mul'] = True if 'gelu_and_mul' in table else None if '__getattr__' in table else False
            names = sorted(name for name, mod in tuple(sys.modules.items()) if isinstance(name, str)
                           and (name == 'sgl_kernel' or name.startswith('sgl_kernel.'))
                           and isinstance(getattr(getattr(mod, '__spec__', None), 'loader', None), machinery.ExtensionFileLoader))
            if 1 <= len(names) <= 8 and all(len(n) <= 128 and re.fullmatch(r'sgl_kernel(?:\\.[A-Za-z_][a-zA-Z0-9_]*)*', n) for n in names):
                found = [identity(n, sys.modules[n], (machinery.ExtensionFileLoader,)) for n in names]
                if all(found):
                    result['native_modules'] = [dict(name=n, **row) for n, row in zip(names, found)]
    except (AttributeError, OSError, TypeError, ValueError):
        pass
    with output:
        json.dump(result, output)

capture = None
if len(sys.argv) == 5:
    try:
        roots = {Path(sysconfig.get_path(k)): 'image' for k in ('purelib', 'platlib')}
        roots.update({Path(p): 'image' for p in json.loads(sys.argv[3])})
        if sys.argv[4] == '1':
            roots[Path('/pilot-packages')] = 'pilot_packages'
        capture = open(sys.argv[2], 'x', encoding='ascii'), roots
    except (OSError, TypeError, ValueError):
        pass
"""
MODEL_CLASS_IMPORT = """import ast
import contextlib
import importlib
import importlib.util
import json
import os
import pathlib
import sys

names = json.loads(sys.argv[1])
try:
    # Registry discovery may log missing optional imports for unrelated models.
    with open(os.devnull, 'w') as quiet, contextlib.redirect_stderr(quiet):
        from sglang.srt.models.registry import ModelRegistry
        model, selected = ModelRegistry.resolve_model_cls(names)
        if not isinstance(model, type) or selected not in names or not model.__module__.startswith('sglang.srt.models.'):
            raise ValueError('No verified native model class')
except Exception:
    # Some image versions wrap the selected model's import error in a generic registry error.
    # Look only at literal EntryClass declarations in the installed engine, never at model files.
    spec = importlib.util.find_spec('sglang')
    roots = list(spec.submodule_search_locations or []) if spec else []
    if len(roots) == 1:
        sources = sorted((pathlib.Path(roots[0]) / 'srt/models').glob('*.py'))
        matches = {}
        encoded_names = [name.encode('ascii') for name in names]
        for source in sources[:512]:
            if not source.stem.isidentifier() or source.is_symlink() or not source.is_file() or source.stat().st_size > 2_000_000:
                continue
            try:
                raw = source.read_bytes()
                if b'EntryClass' not in raw or not any(name in raw for name in encoded_names):
                    continue
                tree = ast.parse(raw)
            except (SyntaxError, ValueError, OSError):
                continue
            for stmt in tree.body:
                if not isinstance(stmt, ast.Assign) or not any(isinstance(t, ast.Name) and t.id == 'EntryClass' for t in stmt.targets):
                    continue
                values = stmt.value.elts if isinstance(stmt.value, (ast.Tuple, ast.List)) else [stmt.value]
                for value in values:
                    if isinstance(value, ast.Name) and value.id in names:
                        matches.setdefault(value.id, []).append(source.stem)
        for name in names:
            candidates = matches.get(name, [])
            if len(candidates) == 1:
                # Preserve the decisive exception without chaining unrelated registry discovery errors.
                try:
                    importlib.import_module('sglang.srt.models.' + candidates[0])
                except Exception as cause:
                    raise cause from None
                break
    raise
"""
MODEL_CLASS_PROBE = KERNEL_IMPORT_PROBE + "\ntry:\n" + textwrap.indent(MODEL_CLASS_IMPORT, "    ") + """
finally:
    if capture:
        try:
            record_kernel(*capture)
        except Exception:
            pass
"""
TOOLKIT_PROBE = r"""def image_toolkits(cuda_manifest, package_query):
    import json, re, subprocess
    from pathlib import Path

    versions = {}
    version = r"(?:0|[1-9][0-9]{0,2})\.(?:0|[1-9][0-9]{0,2})\.(?:0|[1-9][0-9]{0,2})"
    try:
        path = Path(cuda_manifest)
        if path.is_file() and path.stat().st_size <= 65536:
            with path.open("rb") as stream:
                toolkit = json.loads(stream.read(65537))["cuda"]
            if toolkit.get("name") == "CUDA SDK" and re.fullmatch(version, str(toolkit.get("version"))):
                versions["cuda_version_json"] = toolkit["version"]
    except (AttributeError, KeyError, OSError, TypeError, ValueError, RecursionError):
        pass
    try:
        if Path(package_query).is_file():
            result = subprocess.run([package_query, "-W", "-f=${db:Status-Status} ${Version}", "musa-toolkit"],
                                    capture_output=True, timeout=2, check=False)
            matched = re.fullmatch(r"installed (" + version + r")(?:-[0-9][0-9A-Za-z.+]{0,39})?", result.stdout[:160].decode("ascii").strip())
            if result.returncode == 0 and len(result.stdout) <= 160 and matched:
                versions["musa_toolkit_package"] = matched[1]
    except (OSError, ValueError, subprocess.TimeoutExpired):
        pass
    return versions
"""

CALIBRATION_ENGINE_HOOK = """def calibration_engine(engine):
    import inspect
    from sglang.srt.managers.scheduler import run_scheduler_process

    if not isinstance(engine, type):
        from sglang.utils import LazyImport
        if (type(engine) is not LazyImport or vars(engine).get('module_name') != 'sglang.srt.entrypoints.engine'
                or vars(engine).get('class_name') != 'Engine'):
            return None
        from sglang.srt.entrypoints.engine import Engine
        engine = Engine
    if not isinstance(engine, type) or getattr(engine, 'run_scheduler_process_func', None) is not run_scheduler_process:
        return None
    if not {'server_args', 'pipe_writer', 'gpu_id', 'tp_rank'} <= inspect.signature(run_scheduler_process).parameters.keys():
        return None
    return engine
"""

CALIBRATION_HOOK_PROBE = CALIBRATION_ENGINE_HOOK + """import sglang

class CalibrationHookMismatchError(ValueError):
    pass

if calibration_engine(sglang.Engine) is None:
    raise CalibrationHookMismatchError('Unsupported scheduler interface')
print('PILOT_CALIBRATION_HOOK_OK')
"""


IMAGE_PROBE = TOOLKIT_PROBE + """import importlib.metadata as m,importlib.util as u,json,os,platform,pathlib,re,stat,subprocess,sys,tempfile,time
names=['torch','torch_musa','torch_npu','sglang','vllm','ray','sglang_router','mooncake']
versions={d.metadata['Name'].lower().replace('-','_'):d.version for d in m.distributions()}
modules={n:u.find_spec(n) is not None for n in names}
spec=u.find_spec('sglang');dirs=list(spec.submodule_search_locations or []) if spec else []
modules['sglang_ray']=any((pathlib.Path(p)/'srt/ray/engine.py').is_file() for p in dirs)
cold_import=os.environ.get('PILOT_PD_COLD_IMPORT')=='1'
ngram_probe=os.environ.get('PILOT_IMAGE_PROBE_PROFILE')=='sglang_ngram'
deadline=time.monotonic()+(390 if cold_import else 125)
def check_command(argv,flags=(),timeout=8,collect_flags=False):
 try:
  remaining=deadline-time.monotonic()
  if remaining<=0:return {'status':'timeout','exit_code':None,'missing_flags':[],'missing_modules':[]}
  with tempfile.TemporaryFile() as output,tempfile.TemporaryFile() as error:
   p=subprocess.run(argv,stdout=output,stderr=error,timeout=min(timeout,remaining))
   output.seek(0);text=output.read(1024*1024).decode('utf-8',errors='replace')
   error.seek(max(0,error.tell()-65536));detail=error.read(65536).decode('utf-8',errors='replace')
  missing_flags=[f for f in flags if not re.search(r'(?<![A-Za-z0-9-])'+re.escape(f)+r'(?![A-Za-z0-9-])',text)] if p.returncode==0 else []
  missing_modules=sorted(set(re.findall(r"ModuleNotFoundError: No module named ['\\\"]([A-Za-z0-9_.]{1,80})['\\\"]",detail)))[:3]
  found=sorted(set(re.findall(r'(?<![A-Za-z0-9-])--[a-z][a-z0-9-]{0,79}(?![A-Za-z0-9-])',text))) if collect_flags and p.returncode==0 else []
  result={'status':'ok' if p.returncode==0 and not missing_flags and len(found)<=1024 else 'failed',
          'exit_code':p.returncode,'missing_flags':missing_flags,'missing_modules':missing_modules}
  if p.returncode!=0:
   exceptions=re.findall(r'^([A-Za-z_][A-Za-z0-9_.]*(?:Error|Exception)):',detail,re.M)
   result['exception']=exceptions[-1].rsplit('.',1)[-1][:80] if exceptions else None
   missing_dist=re.findall(r'No package metadata was found for ([A-Za-z0-9_.-]{1,100})',detail)
   imported=re.findall(r"cannot import name '([A-Za-z_][A-Za-z0-9_]*)' from '([A-Za-z0-9_.]+)'",detail)
   libraries=re.findall(r'([A-Za-z0-9_+-]+\\.so(?:\\.[0-9]+)*): cannot open shared object',detail)
   libraries+=re.findall(r'^RuntimeError: Cannot find library ([A-Za-z0-9_+-]+\\.so(?:\\.[0-9]+)*)[,; ]',detail,re.M)
   result['missing_distributions']=missing_dist[-3:]
   result['missing_libraries']=libraries[-3:]
   result['incompatible_imports']=['.'.join((mod,name))[:160] for name,mod in imported[-3:]]
   frames=re.findall(r'File "[^"\\n]*/([A-Za-z0-9_]+/[A-Za-z0-9_]+\\.py)", line ([0-9]+), in ([A-Za-z0-9_<>]+)',detail)
   if frames:
    file,line,fn=frames[-1];result['last_frame']={'file':file,'line':int(line),'function':fn}
   if re.search(r'(?:no|cannot find|unavailable|not available|not found).{0,40}(?:MUSA|GPU|CUDA) device|(?:MUSA|GPU|CUDA) device.{0,40}(?:unavailable|not found|not available)|no accelerator|Failed to infer device',detail,re.I):
    result['device_unavailable']=True
   if ('torch_musa/core/_lazy_init.py' in detail and '._musa_init(' in detail
       and result.get('exception')=='RuntimeError'):
    result['device_initialization']='musa'
  if collect_flags and result['status']=='ok':result['available_flags']=found
  return result
 except subprocess.TimeoutExpired:return {'status':'timeout','exit_code':None,'missing_flags':[],'missing_modules':[]}
 except OSError:return {'status':'unavailable','exit_code':None,'missing_flags':[],'missing_modules':[]}
not_checked={'status':'not_checked','exit_code':None,'missing_flags':[],'missing_modules':[]}
router_detail=dict(not_checked);engine_detail=dict(not_checked);ray_detail=dict(not_checked);rdma_map_detail=dict(not_checked);rdma_import_detail=dict(not_checked);server_detail=dict(not_checked)
config_detail=dict(not_checked);sampling_detail=dict(not_checked);grammar_detail=dict(not_checked)
runtime_detail=dict(not_checked);model_detail=dict(not_checked)
vllm_detail=dict(not_checked)
if modules['vllm'] and os.environ.get('PILOT_IMAGE_PROBE_PROFILE')=='vllm_parallel':
 vllm_detail=check_command([sys.executable,'-B','-m','vllm.entrypoints.openai.api_server','--help=all'],['--model','--tensor-parallel-size'],timeout=60,collect_flags=True)
 if vllm_detail['status']!='ok':
  vllm_detail=check_command([sys.executable,'-B','-m','vllm.entrypoints.openai.api_server','--help'],['--model','--tensor-parallel-size'],timeout=40,collect_flags=True)
if modules['sglang_router'] and not ngram_probe:
 flags=['--pd-disaggregation','--prefill','--decode','--host','--port']
 router_detail=check_command([sys.executable,'-B','-m','sglang_router.launch_router','--help'],flags,collect_flags=True)
 if router_detail['status']=='ok':
  engine_detail=check_command([sys.executable,'-B','-c','from sglang_router.router import Router; assert callable(Router)'])
if modules['ray'] and not ngram_probe:
 flags=['--block','--head','--port','--address','--node-ip-address','--num-cpus','--num-gpus','--temp-dir',
        '--node-manager-port','--object-manager-port','--dashboard-agent-listen-port','--dashboard-agent-grpc-port',
        '--runtime-env-agent-port','--metrics-export-port','--worker-port-list','--include-dashboard',
        '--dashboard-host','--dashboard-port','--ray-client-server-port']
 ray_detail=check_command([sys.executable,'-B','-m','ray.scripts.scripts','start','--help'],flags)
if modules['sglang'] and not ngram_probe:
 # SGLang's full import may initialize the accelerator, even for a CPU image
 # check. Exercise only the two source functions in the isolated container;
 # this does not establish that the engine can import or use the mapping.
 code=("import ast,importlib.util,json,os,pathlib\\n"
       "spec=importlib.util.find_spec('sglang'); roots=list(spec.submodule_search_locations or []); assert len(roots)==1\\n"
       "path=pathlib.Path(roots[0])/'srt/distributed/device_communicators/mooncake_transfer_engine.py'\\n"
       "raw=path.read_bytes(); assert len(raw)<=2000000; tree=ast.parse(raw)\\n"
       "names={'parse_ib_device_config','get_ib_devices_for_gpu'}\\n"
       "funcs=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names]\\n"
       "assert len(funcs)==2 and {n.name for n in funcs}==names\\n"
       "future=ast.ImportFrom(module='__future__',names=[ast.alias(name='annotations')],level=0)\\n"
       "module=ast.fix_missing_locations(ast.Module(body=[future,*funcs],type_ignores=[])); ns={'json':json,'os':os}\\n"
       "exec(compile(module,str(path),'exec'),ns); f=ns['get_ib_devices_for_gpu']\\n"
       "p=__PILOT_MAP_LITERAL__\\nassert f(p,0)=='pilot_hca0' and f(p,1)=='pilot_hca1'\\n"
       "try: f(p,2)\\nexcept ValueError: pass\\nelse: raise AssertionError('missing GPU accepted')\\n").replace('__PILOT_MAP_LITERAL__',repr(json.dumps({'0':'pilot_hca0','1':'pilot_hca1'},separators=(',',':'))))
 rdma_map_detail=check_command([sys.executable,'-B','-c',code])
 if os.environ.get('PILOT_IMAGE_PROBE_PROFILE')=='sglang_pd':
  import_code=("import json; from sglang.srt.distributed.device_communicators.mooncake_transfer_engine "
               "import get_ib_devices_for_gpu as f; "
               "p=json.dumps({'0':'pilot_hca0','1':'pilot_hca1'}); "
               "assert f(p,0)=='pilot_hca0' and f(p,1)=='pilot_hca1'")
  rdma_import_detail=check_command([sys.executable,'-B','-c',import_code],timeout=270 if cold_import else 60)
  server_flags=['--model-path','--served-model-name','--host','--port','--disaggregation-mode',
                '--disaggregation-transfer-backend','--disaggregation-bootstrap-port','--tp-size',
                '--context-length','--mem-fraction-static','--max-running-requests']
  server_detail=check_command([sys.executable,'-B','-m','sglang.launch_server','--help'],server_flags,timeout=90 if cold_import else 45,collect_flags=True)
  # GPU initialization can mask configuration imports further down the server's import chain.
  config_detail=check_command([sys.executable,'-B','-c','from transformers import AutoConfig, PretrainedConfig'],timeout=20)
  if any((pathlib.Path(p)/'srt/sampling/custom_logit_processor.py').is_file() for p in dirs):
   sampling_detail=check_command([sys.executable,'-B','-c','import sglang.srt.sampling.custom_logit_processor'],timeout=20)
  if u.find_spec('xgrammar') is not None:
   grammar_detail=check_command([sys.executable,'-B','-c','import xgrammar'],timeout=25)
  # The CLI can exit after parsing --help, before importing its HTTP runtime and scheduler.
  runtime_code=('from sglang.srt.entrypoints.http_server import launch_server; '
                'from sglang.srt.managers.scheduler import Scheduler; assert callable(launch_server) and isinstance(Scheduler,type)')
  runtime_detail=check_command([sys.executable,'-B','-c',runtime_code],timeout=90 if cold_import else 45)
  arches=json.loads(os.environ.get('PILOT_PD_MODEL_ARCHITECTURES','[]'))
  if arches:
   with tempfile.TemporaryDirectory() as directory:
    receipt=pathlib.Path(directory)/'loaded.json'
    args=[sys.executable,'-B','-c',__PILOT_MODEL_CLASS_PROBE__,json.dumps(arches),str(receipt),
          os.environ.get('PILOT_PROBE_IMAGE_ROOTS','[]'),os.environ.get('PILOT_PROBE_PACKAGE_MOUNT','0')]
    model_detail=check_command(args,timeout=90 if cold_import else 45)
    if model_detail['exit_code'] is not None:
     try:
      with os.fdopen(os.open(receipt,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0)|getattr(os,'O_NONBLOCK',0)),'rb') as f:
       if stat.S_ISREG(os.fstat(f.fileno()).st_mode) and not receipt.is_symlink():
        raw=f.read(4097)
        if len(raw)<=4096:model_detail['loaded_kernel']=json.loads(raw)
     except (OSError,ValueError):pass
if ngram_probe and versions.get('sglang')=='0.5.17':
 server_detail=check_command([sys.executable,'-B','-m','sglang.launch_server','--help'],
     ['--speculative-algorithm','--speculative-num-draft-tokens'],timeout=60,collect_flags=True)
details={'sglang_router_help':router_detail,'sglang_router_engine':engine_detail,'ray_start_help':ray_detail,
         'sglang_rdma_map_source':rdma_map_detail,'sglang_rdma_map_import':rdma_import_detail,
         'sglang_server_help':server_detail,'transformers_config_import':config_detail,
         'sglang_sampling_import':sampling_detail,'xgrammar_import':grammar_detail,
         'sglang_runtime_import':runtime_detail,'sglang_model_class_import':model_detail}
if versions.get('sglang')=='0.5.17' and server_detail['status']=='ok':
 details['sglang_ngram']=check_command([sys.executable,'-B','-c',
     'from sglang.srt.speculative.spec_info import SpeculativeAlgorithm; '
     'from sglang.srt.speculative.cpp_ngram.ngram_corpus import NgramCorpus; '
     'assert SpeculativeAlgorithm.NGRAM.is_ngram() and callable(NgramCorpus)'],timeout=60)
if os.environ.get('PILOT_IMAGE_PROBE_PROFILE')=='sglang_pd':
 details['sglang_calibration_hook']=check_command([sys.executable,'-B','-c',__PILOT_CALIBRATION_HOOK__],
     ['PILOT_CALIBRATION_HOOK_OK'],timeout=90 if cold_import else 45) if runtime_detail['status']=='ok' else not_checked
if os.environ.get('PILOT_IMAGE_PROBE_PROFILE')=='vllm_parallel':details['vllm_server_help']=vllm_detail
print(json.dumps({'architecture':platform.machine(),'packages':{n:versions.get(n) for n in names},'modules':modules,
                  'toolkits':image_toolkits('/usr/local/cuda/version.json','/usr/bin/dpkg-query'),
                  'cli_checks':{k:v['status']=='ok' for k,v in details.items()},'cli_diagnostics':details}))""".replace(
                      "__PILOT_MODEL_CLASS_PROBE__", repr(MODEL_CLASS_PROBE)).replace("__PILOT_CALIBRATION_HOOK__", repr(CALIBRATION_HOOK_PROBE))

# PID 1 enforces the absolute lease even if SSH/controller/node watchdog dies.
# All model code stays in the container, with no privileged host supervisor.
LEASE_SUPERVISOR = """import os,signal,subprocess,sys,time
deadline=float(sys.argv[1])
if time.time()>=deadline:sys.exit(124)
p=subprocess.Popen(sys.argv[2:],start_new_session=True)
try:
 while p.poll() is None and time.time()<deadline:time.sleep(.2)
 if p.poll() is None:
  os.killpg(p.pid,signal.SIGTERM)
  try:p.wait(timeout=5)
  except subprocess.TimeoutExpired:os.killpg(p.pid,signal.SIGKILL)
finally:
 if p.poll() is None:os.killpg(p.pid,signal.SIGKILL)
sys.exit(p.wait())
"""

_ACTIVE_DISTRIBUTED = {}

def musa_allocator_profile(packages):
    torch = packages.get("torch") if isinstance(packages, dict) else None
    if torch == "2.9.0.post1" and packages.get("torch_musa") == torch and packages.get("sglang") == "0.0.0.dev15644+gba75c5389.d20261021":
        return {"torch": torch, "torch_musa": packages["torch_musa"], "sglang": packages["sglang"], "backend": "native",
                "torch_musa_runtime": "2.9.0.post1+0217ad8",
                "memory_sha256": "ca19fa2b5416e5314e53678b65cc4a6613ab615a8851c76a3b254dbf29c4b4ba"}
    if (not isinstance(torch, str) or not re.fullmatch(r"2\.13\.[0-9]+[A-Za-z0-9.+-]{0,40}", torch)
            or packages.get("torch_musa") != "2.13.0.post1" or packages.get("sglang") != "0.5.17"):
        return None
    return {"torch": torch, "torch_musa": "2.13.0.post1", "sglang": "0.5.17", "backend": "native",
            "memory_sha256": "e23e7cca09209771069586452f1edae5233ca0ebc873b29ec85a5c6bbde400ba"}


CALIBRATION_RUNNER = """import hashlib,inspect,json,os,sys,time
from dataclasses import fields
from functools import partial
from pathlib import Path

def state_pool(scheduler, marker, device_type, torch):
    if scheduler is None:
        return None
    from sglang.srt.mem_cache.memory_pool import MambaPool
    requests = scheduler.req_to_token_pool
    parallel = getattr(scheduler, 'ps', scheduler)
    if (parallel.tp_rank != marker['rank'] or parallel.gpu_id != marker['local_gpu']
            or scheduler.tp_worker.model_runner.req_to_token_pool is not requests):
        return None
    pool = requests.mamba_pool
    cache = pool.mamba_cache
    if (not isinstance(pool, MambaPool) or type(cache) is not MambaPool.State
            or any(getattr(cache, f.name) is not None for f in fields(cache) if f.name not in ('conv', 'temporal'))
            or not isinstance(cache.conv, (list, tuple)) or not 1 <= len(cache.conv) <= 16):
        return None
    storages, addresses = [], {}
    def tensor(value):
        if (not torch.is_tensor(value) or value.layout != torch.strided or value.device.type != device_type
                or value.device.index != marker['local_gpu'] or not 3 <= value.ndim <= 8):
            raise ValueError('Unsupported state tensor')
        storage = value.untyped_storage()
        address, size = storage.data_ptr(), storage.nbytes()
        if not address or size <= 0:
            raise ValueError('Unknown state storage')
        index = addresses.get(address)
        if index is None:
            index = addresses[address] = len(storages)
            storages.append(size)
        elif storages[index] != size:
            raise ValueError('Inconsistent state storage')
        return {'device': [value.device.type, value.device.index], 'dtype': str(value.dtype).removeprefix('torch.'),
                'shape': list(value.shape), 'stride': list(value.stride()), 'offset': value.storage_offset(), 'storage': index}
    return {'slots': pool.size, 'layers': pool.num_mamba_layers, 'conv': [tensor(v) for v in cache.conv],
            'ssm': tensor(cache.temporal), 'storages': storages}

def sealed_reading(name, payload):
    import fcntl
    data = json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()
    if len(data) > 4096:
        return None
    fd = os.memfd_create(name, os.MFD_ALLOW_SEALING | os.MFD_CLOEXEC)
    try:
        if os.write(fd, data) != len(data):
            raise OSError('Incomplete calibration sample')
        fcntl.fcntl(fd, fcntl.F_ADD_SEALS, fcntl.F_SEAL_SEAL | fcntl.F_SEAL_SHRINK | fcntl.F_SEAL_GROW | fcntl.F_SEAL_WRITE)
    except BaseException:
        os.close(fd)
        raise
    return fd

def state_pool_fd(marker, pool):
    return sealed_reading('pilot-state-pool-' + marker['operation_id'], {**marker, 'pool': pool})

def allocator_checkpoints(marker, memory, stop, files, allocator=None):
    try:
        phase_file = Path('/tmp/pilot-phase')
        for phase in ('loaded', 'warmed', 'generated'):
            while not stop.wait(0.1):
                try:
                    with phase_file.open('rb') as source:
                        active = source.read(16)
                except FileNotFoundError:
                    continue
                if active == phase.encode():
                    break
            else:
                return
            stats = memory.memory_stats(marker['local_gpu'])
            reading = {name: stats[name] for name in ('allocated_bytes.all.current', 'allocated_bytes.all.peak',
                                                       'reserved_bytes.all.current', 'reserved_bytes.all.peak')}
            payload = {**marker, 'phase': phase, 'stats': reading, 'clock_ns': time.monotonic_ns(),
                       'time_namespace': os.readlink('/proc/self/ns/time')}
            if allocator:
                payload['allocator'] = allocator
            fd = sealed_reading('pilot-allocator-' + marker['operation_id'] + '-' + phase, payload)
            if fd is None:
                return
            files.append(fd)
    except (OSError, RuntimeError, AttributeError, TypeError, KeyError, ValueError):
        return

def emit_rank(operation, server, assigned_rank, assigned_gpu, scheduler, observe):
    try:
        import torch
        from sglang.srt.distributed.parallel_state import get_tensor_model_parallel_rank
        rank = get_tensor_model_parallel_rank()
        device = torch.get_device_module(server.device).current_device()
        if type(rank) is not int or type(device) is not int or rank != assigned_rank or device != assigned_gpu:
            return
        proc = Path('/proc/self')
        marker = {'operation_id': operation, 'rank': rank, 'local_gpu': device, 'pid': os.getpid(),
                  'pid_ns': (proc/'ns/pid').stat().st_ino, 'start_ticks': int((proc/'stat').read_text().rsplit(')', 1)[1].split()[19])}
        os.write(1, ('PILOT_TP_RANK ' + json.dumps(marker) + chr(10)).encode())
        if observe and server.device in ('cuda', 'musa'):
            observe(marker, torch, server.device, scheduler)
        pool = state_pool(scheduler, marker, server.device, torch)
        if pool is not None:
            return state_pool_fd(marker, pool)
    except (ImportError, AttributeError, KeyError, RuntimeError, OSError, ValueError, TypeError, IndexError):
        return

def allocator_module(option, torch, device, scheduler, local_gpu):
    from importlib.metadata import distribution, version
    if (option is True or option == 'cuda_native_allocator') and device == 'cuda':
        if version('sglang') == '0.5.17' and torch.version.cuda and not torch.version.hip and torch.cuda.memory.get_allocator_backend() == 'native':
            return torch.cuda.memory, None
        return None
    if not isinstance(option, dict) or device != 'musa':
        return None
    import torch_musa
    from torch_musa.core import memory
    if (torch._C._get_privateuse1_backend_name() != 'musa' or torch.get_device_module('musa') is not torch_musa
            or torch.musa is not torch_musa or torch_musa.current_device() != local_gpu or not torch_musa.is_initialized()
            or any(version(name) != option[name] for name in ('sglang', 'torch', 'torch_musa'))
            or str(torch.__version__) != option['torch']
            or torch_musa.__version__ != option.get('torch_musa_runtime', option['torch_musa'])
            or memory.get_allocator_backend() != option['backend'] or option['backend'] != 'native'):
        return None
    parameter = next(scheduler.tp_worker.model_runner.model.parameters(), None)
    if parameter is None or parameter.device.type != 'musa' or parameter.device.index != local_gpu:
        return None
    source = Path(distribution('torch_musa').locate_file('torch_musa/core/memory.py'))
    if not source.samefile(memory.__file__) or not 0 < source.stat().st_size <= 65536:
        return None
    with source.open('rb') as stream:
        source_bytes = stream.read(65537)
    if len(source_bytes) > 65536 or hashlib.sha256(source_bytes).hexdigest() != option['memory_sha256']:
        return None
    return memory, option

def observed_scheduler(operation, *args, measure_allocator=False, **kwargs):
    from sglang.srt.managers.scheduler import run_scheduler_process
    try:
        bound = inspect.signature(run_scheduler_process).bind(*args, **kwargs)
    except (TypeError, ValueError):
        return run_scheduler_process(*args, **kwargs)
    files = []
    stop, thread = None, None
    def start_allocator(marker, torch, device, scheduler):
        nonlocal stop, thread
        try:
            if thread is not None:
                return
            found = allocator_module(measure_allocator, torch, device, scheduler, marker['local_gpu'])
            if found is None:
                return
            import threading
            stop = threading.Event()
            memory, allocator = found
            thread = threading.Thread(target=allocator_checkpoints, args=(marker, memory, stop, files, allocator), daemon=True)
            thread.start()
        except (AttributeError, ImportError, OSError, RuntimeError, TypeError, ValueError):
            thread = None
    if {'pipe_writer', 'gpu_id', 'tp_rank', 'server_args'} <= bound.arguments.keys():
        writer = bound.arguments['pipe_writer']
        class ReadyPipe:
            def send(self, message):
                if isinstance(message, dict) and message.get('status') == 'ready':
                    caller = sys._getframe(1)
                    scheduler = caller.f_locals.get('scheduler') if caller.f_code is getattr(run_scheduler_process, '__code__', None) else None
                    fd = emit_rank(operation, bound.arguments['server_args'], bound.arguments['tp_rank'], bound.arguments['gpu_id'],
                                   scheduler, start_allocator if measure_allocator else None)
                    if fd is not None:
                        files.append(fd)
                return writer.send(message)
            def __getattr__(self, key):
                return getattr(writer, key)
        bound.arguments['pipe_writer'] = ReadyPipe()
    try:
        return run_scheduler_process(*bound.args, **bound.kwargs)
    finally:
        if thread is not None:
            stop.set()
            thread.join(timeout=1)
        for fd in files:
            os.close(fd)

""" + CALIBRATION_ENGINE_HOOK + """
def observed_engine(engine, operation, measure_allocator=False):
    try:
        observed = calibration_engine(engine)
    except (ImportError, TypeError, AttributeError, ValueError):
        return engine
    if observed is None:
        return engine
    class Engine(observed):
        run_scheduler_process_func = staticmethod(partial(observed_scheduler, operation, measure_allocator=measure_allocator))
    return Engine

def checkpoint(phase):
    marker = Path('/tmp/pilot-phase')
    temporary = marker.with_suffix('.tmp')
    temporary.write_text(phase)
    temporary.replace(marker)
    while not Path('/tmp/pilot-ack-' + phase).exists():
        time.sleep(0.1)

def run():
    load_start = time.monotonic_ns()
    import sglang
    settings, workload, operation, *options = json.loads(sys.argv[1])
    engine = observed_engine(sglang.Engine, operation, options[0] if len(options) == 1 else False)(model_path='/model', dtype='bfloat16', skip_tokenizer_init=True, log_level='info', **settings)
    windows = {'loaded': [load_start, time.monotonic_ns()]}
    try:
        checkpoint('loaded')
        def generate(inputs, count):
            rows = engine.generate(input_ids=inputs, sampling_params={'temperature': 0, 'max_new_tokens': count, 'ignore_eos': True})
            rows = [rows] if isinstance(rows, dict) else rows
            if len(rows) != len(inputs):
                raise ValueError('Incomplete result batch')
            result = []
            for ids, row in zip(inputs, rows):
                meta, output = row['meta_info'], row['output_ids']
                if (meta['prompt_tokens'] != len(ids) or meta['completion_tokens'] != count or not isinstance(output, list)
                    or len(output) != count or not all(type(token) is int and token >= 0 for token in output)):
                    raise ValueError('Unverified token counts')
                result.append(hashlib.sha256(json.dumps(output).encode()).hexdigest())
            return result
        warmup_start = time.monotonic_ns()
        generate([[33] * 16], 1)
        windows['warmed'] = [warmup_start, time.monotonic_ns()]
        checkpoint('warmed')
        prompts = [[i+1] * workload['input_tokens'] for i in range(workload['concurrency'])]
        started = time.monotonic_ns()
        hashes = generate(prompts, workload['output_tokens'])
        finished = time.monotonic_ns()
        windows['generated'] = [started, finished]
        if finished - started > 90_000_000_000:
            raise ValueError('Fixed calibration request exceeded its reviewed timeout')
        checkpoint('generated')
    finally:
        engine.shutdown()
    try:
        namespace = str(Path('/proc/self/ns/time').readlink())
    except OSError:
        namespace = None
    print('PILOT_MEMORY_' + operation + ' ' + json.dumps([namespace, windows]), flush=True)
    print('PILOT_CALIBRATION_' + operation + ' ' + json.dumps(hashes), flush=True)

if __name__ == '__main__':
    run()
"""

CALIBRATION_BOOT = """import json,os,sys
from pathlib import Path

args = json.loads(sys.argv[2])
profile = args[3] if len(args) == 4 else None
if isinstance(profile, dict) and profile.get('torch_musa_runtime') == '2.9.0.post1+0217ad8':
    from importlib.metadata import PackageNotFoundError, distribution
    from importlib.util import find_spec
    try:
        installed = distribution('setproctitle')
        spec = find_spec('setproctitle')
        if (installed.version == '1.3.8' and spec and spec.origin
                and Path(spec.origin).samefile(installed.locate_file('setproctitle/__init__.py'))):
            os.environ['SPT_NOENV'] = '1'
    except (PackageNotFoundError, OSError, ValueError):
        pass
path = Path('/tmp/pilot-calibration.py')
path.write_text(sys.argv[1])
os.execv(sys.executable, [sys.executable, str(path), sys.argv[2]])
"""
CALIBRATION_PHASES = ("loaded", "warmed", "generated")
CALIBRATION_SAMPLE_LIMIT = 4096
CALIBRATION_MEMFD_SEALS = 0x0F


def calibration_workload(value, serving):
    shape = ("input_tokens", "output_tokens", "concurrency")
    if (not isinstance(value, dict) or set(value) != set(shape)
            or any(type(value[key]) is not int for key in shape)
            or not 16 <= value["input_tokens"] <= 16384 or not 8 <= value["output_tokens"] <= 512
            or not 1 <= value["concurrency"] <= 16
            or value["input_tokens"] + value["output_tokens"] + 2 > serving["context_length"]):
        raise ValueError("Invalid fixed calibration workload")
    return value


def calibration_space(limits):
    space = int(min(limits["disk_gib"], limits["memory_gib"]) * 1024**3)
    if space < 32 * 1024**2:
        raise ValueError("Calibration scratch allowance is too small")
    chunk = min((space - 2 * 1024**2) // 4, 1024**3)
    return {"shm": 2 * chunk, "tmpfs": {
        "/tmp": f"rw,nosuid,nodev,size={chunk}",
        "/jit": f"rw,exec,nosuid,nodev,size={chunk},mode=1777",
    }}


def musa_memory_rows(raw):
    return [(int(i), "musa-" + pci.strip(), int(total) - int(used), int(used)) for i, pci, used, total in re.findall(
        r"^[ \t]*(\d+)[ \t]+[^|\r\n]+\|([^|\r\n]+)\|[ \t]*\d+%[ \t]+(\d+)MiB\((\d+)MiB\)", raw, re.M)]


def calibration_memory(platform, gpu_ids, gpu_uuids, *, timeout=2):
    try:
        if platform == "musa":
            rows = musa_memory_rows(command(["mthreads-gmi"], timeout=timeout).stdout)
        elif platform == "cuda":
            query = ["nvidia-smi", "--query-gpu=index,uuid,memory.free,memory.used", "--format=csv,noheader,nounits"]
            rows = [(int(i), u.strip(), int(free), int(used)) for i, u, free, used in csv.reader(command(query, timeout=timeout).stdout.splitlines())]
        else:
            return None
        devices = {i: (u, free, used) for i, u, free, used in rows}
        selected = [devices[i] for i in gpu_ids]
        if (len(devices) == len(rows) == len({u for _, u, _, _ in rows})
                and [u for u, _, _ in selected] == gpu_uuids
                and all(0 <= free <= 2**32 and 0 <= used <= 2**32 for _, free, used in selected)):
            return [free for _, free, _ in selected], [used for _, _, used in selected]
    except (ValueError, KeyError, OSError, csv.Error, subprocess.SubprocessError):
        pass
    return None


def calibration_idle(record, request, *, per_rank=False):
    ids, expected, minimum = record["gpu_ids"], request.get("gpu_uuids"), request.get("min_free_mib")
    floors = minimum if per_rank else [minimum] * len(ids)
    if (not isinstance(floors, list) or len(floors) != len(ids) or not all(type(n) is int and 2048 < n <= 2**32 for n in floors)
            or not isinstance(expected, list)
            or len(expected) != len(ids) or not all(isinstance(u, str) and u for u in expected) or len(set(expected)) != len(ids)):
        raise ValueError("Calibration device and memory grant missing")
    if record["platform"] == "musa":
        raw = command(["mthreads-gmi"], timeout=8).stdout
        rows = [(i, u, free) for i, u, free, _ in musa_memory_rows(raw)]
        busy = musa_busy_devices(raw, {i for i, _, _ in rows})
    else:
        raw = command(["nvidia-smi", "--query-gpu=index,uuid,memory.free", "--format=csv,noheader,nounits"], timeout=8).stdout
        rows = [(int(i), u.strip(), int(f)) for i, u, f in csv.reader(raw.splitlines())]
        apps = command(["nvidia-smi", "--query-compute-apps=gpu_uuid,pid", "--format=csv,noheader,nounits"], timeout=8)
        busy = cuda_busy_devices(apps.stdout, {u: i for i, u, _ in rows})
    inventory = {i: (u, free) for i, u, free in rows}
    if (len(inventory) != len(rows) or len({u for _, u, _ in rows}) != len(rows) or busy.intersection(ids)
            or any(i not in inventory or inventory[i][0] != expected[pos] or inventory[i][1] < floors[pos] for pos, i in enumerate(ids))):
        raise ValueError("Calibration GPU occupied, changed or below its reviewed memory floor")
    return [inventory[i][1] for i in ids]


def calibration_process_memory(platform):
    if platform == "musa":
        raw = command(["mthreads-gmi"], timeout=4).stdout
        devices = [(i, uid) for i, uid, _, _ in musa_memory_rows(raw)]
        inventory = dict(devices)
        processes = [(inventory[gpu], pid, mib) for gpu, pid, mib in musa_process_memory(raw, inventory)]
    elif platform == "cuda":
        raw = command(["nvidia-smi", "--query-gpu=index,uuid", "--format=csv,noheader,nounits"], timeout=4).stdout
        devices = [(int(i), uid.strip()) for i, uid in csv.reader(raw.splitlines())]
        fields = ["nvidia-smi", "--query-compute-apps=gpu_uuid,pid,used_gpu_memory", "--format=csv,noheader,nounits"]
        raw = command(fields, timeout=4).stdout
        processes = [(uid.strip(), int(pid), int(mib)) for uid, pid, mib in csv.reader(raw.splitlines())]
        inventory = dict(devices)
    else:
        raise ValueError("Unknown calibration device platform")
    identities = set(inventory.values())
    if len(inventory) != len(devices) or len(identities) != len(devices) or len(processes) > 8192:
        raise ValueError("Ambiguous calibration device inventory")
    memory = {}
    for uid, pid, mib in processes:
        row = memory.setdefault(pid, {})
        if uid not in identities or uid in row or pid <= 1 or not 0 < mib <= 2**27:
            raise ValueError("Incomplete GPU process residency")
        row[uid] = mib
    return inventory, memory


def calibration_process(path):
    stat_fields = (path / "stat").read_bytes().rsplit(b")", 1)[1].split()
    nspid = re.search(rb"^NSpid:[ \t]+(\d+(?:[ \t]+\d+)+)[ \t]*$", (path / "status").read_bytes(), re.M)
    if not nspid or int(nspid[1].split()[0]) != int(path.name) or stat_fields[0] == b"Z":
        raise ValueError("Unverified calibration PID namespace")
    return {"host_pid": int(path.name), "pid": int(nspid[1].split()[-1]), "start_ticks": int(stat_fields[19]),
            "pid_ns": (path / "ns/pid").stat().st_ino}


def calibration_container_pids(container, init_pid):
    rows = docker(["top", container, "-eo", "pid"], timeout=4).stdout.strip().splitlines()
    if not rows or rows[0].strip() != "PID" or len(rows) > 1025:
        raise ValueError("Unverified calibration container process inventory")
    pids = {int(line) for line in rows[1:]}
    if len(pids) != len(rows) - 1 or init_pid not in pids or not all(1 < pid < 2**31 for pid in pids):
        raise ValueError("Invalid calibration container process inventory")
    return pids


def calibration_rank_sample(obj, record, gpu_uuids, operation_id=None, diagnostic=None, *, proc=Path("/proc")):
    status = diagnostic if diagnostic is not None else {}
    status["reason"] = "container_identity"
    try:
        init_pid = obj["State"]["Pid"]
        init = calibration_process(proc / str(init_pid))
        if init["pid"] != 1 or obj["Id"] != record["container_id"]:
            return None
        status["reason"] = "container_inventory"
        pids = calibration_container_pids(record["container_id"], init_pid)
        before = {}
        for pid in pids:
            try:
                before[pid] = calibration_process(proc / str(pid))
            except FileNotFoundError:
                continue
        platform, gpu_ids = record["platform"], record["gpu_ids"]
        status["reason"] = "device_inventory"
        inventory, memory = calibration_process_memory(platform)
        devices = [[gpu, inventory[gpu]] for gpu in gpu_ids]
        if [uid for _, uid in devices] != gpu_uuids:
            return None
        selected = [(pid, allocations) for pid, allocations in memory.items() if set(allocations).intersection(gpu_uuids)]
        status.update(residents=len(selected), reason="resident_count")
        if not len(gpu_ids) <= len(selected) <= 256:
            return None
        status["reason"] = "unattributed_resident"
        if any(pid not in before or before[pid]["pid_ns"] != init["pid_ns"] or not set(allocations) <= set(gpu_uuids) for pid, allocations in selected):
            return None
        marked = None
        if operation_id is not None:
            status["reason"] = "scheduler_markers"
            log = docker(["logs", record["container_id"]], merge_streams=True, encoding="utf-8", errors="replace", timeout=4).stdout
            status["marker_count"] = sum(line.startswith("PILOT_TP_RANK ") for line in log.splitlines())
            markers = calibration_rank_markers(log, len(gpu_ids), operation_id)
            if not markers:
                return None
            marked = {m["pid"]: m for m in markers}
        elif len(selected) != len(gpu_ids):
            return None
        result, helpers = [], []
        variable = b"MUSA_VISIBLE_DEVICES=" if platform == "musa" else b"CUDA_VISIBLE_DEVICES="
        group_visibility = ",".join(str(i) for i in range(len(gpu_ids))) if platform == "musa" else ",".join(gpu_uuids)
        for pid, allocations in selected:
            path = proc / str(pid)
            status["reason"] = "process_generation"
            if calibration_process(path) != before[pid]:
                return None
            if marked is not None:
                marker = marked.get(before[pid]["pid"])
                if marker is None:
                    helpers.append({**before[pid], "memory_mib": allocations})
                    continue
                if any(marker[k] != before[pid][k] for k in ("pid", "start_ticks", "pid_ns")):
                    return None
            status["reason"] = "process_visibility"
            try:
                with (path / "environ").open("rb") as source:
                    env = source.read(65537)
            except PermissionError:
                status["reason"] = "visibility_denied"
                return None
            except FileNotFoundError:
                status["reason"] = "process_generation"
                return None
            status["reason"] = "process_generation"
            if calibration_process(path) != before[pid]:
                return None
            if len(env) > 65536:
                status["reason"] = "visibility_limit"
                return None
            visible = [v[len(variable):] for v in env.split(b"\0") if v.startswith(variable)]
            if len(visible) != 1:
                status["reason"] = "visibility_duplicate" if visible else "visibility_absent"
                return None
            status["reason"] = "visibility_invalid"
            declared = visible[0].decode("ascii")
            if not env.endswith(b"\0") or declared != group_visibility and (platform != "cuda" or declared not in gpu_uuids):
                return None
            result.append({**before[pid], "visible_devices": declared, "memory_mib": allocations})
        if len(result) != len(gpu_ids):
            status["reason"] = "scheduler_residency"
            return None
        status["reason"] = "process_generation"
        if calibration_process(proc / str(init_pid)) != init:
            return None
        proof = {}
        if marked is not None:
            status["reason"] = "container_inventory"
            final = calibration_container_pids(record["container_id"], init_pid)
            status["reason"] = "process_generation"
            if any(pid not in final or calibration_process(proc / str(pid)) != before[pid] for pid, _ in selected):
                return None
            proof = {"container_id": record["container_id"], "auxiliary_processes": helpers,
                     "markers_sha256": digest(sorted(marked.values(), key=lambda m: m["rank"]))}
        status["reason"] = "sampled"
        return {"init": init, "devices": devices, "processes": result, **proof}
    except PermissionError:
        status["reason"] = "inspection_denied"
    except (OSError, subprocess.SubprocessError, ValueError, LookupError, TypeError):
        pass
    return None


def calibration_rank_mapping(raw, gpu_ids, gpu_uuids, container_id, operation_id):
    if type(raw) is not dict or set(raw) != {"method", "platform", "operation_id", "container_id", "markers", "samples"}:
        return None
    auxiliary = raw["method"] == "sglang_tp_residency_v2"
    if (not auxiliary and raw["method"] != "sglang_tp_residency_v1" or raw["container_id"] != container_id or raw["operation_id"] != operation_id
            or type(gpu_ids) is not list or not 1 <= len(gpu_ids) <= 128 or type(gpu_uuids) is not list
            or len(gpu_uuids) != len(gpu_ids) or raw["platform"] not in ("musa", "cuda")):
        return None
    count = len(gpu_ids)
    prefix = "musa-" if raw["platform"] == "musa" else "GPU-"
    if (not all(type(i) is int and 0 <= i <= 127 for i in gpu_ids) or len(set(gpu_ids)) != count
            or not all(type(s) is str and s.startswith(prefix) and len(s) <= 128 for s in gpu_uuids) or len(set(gpu_uuids)) != count):
        return None
    markers, samples = raw["markers"], raw["samples"]
    if type(markers) is not list or len(markers) != count or type(samples) is not dict or set(samples) != {"loaded", "warmed"}:
        return None
    identity = {"pid", "start_ticks", "pid_ns"}
    process_keys = identity | {"host_pid"}
    markers_by_pid = {}
    for marker in markers:
        if (type(marker) is not dict or set(marker) != identity | {"rank", "local_gpu", "operation_id"}
                or not all(type(marker[k]) is int and 0 < marker[k] < 2**63 for k in identity)
                or marker["pid"] <= 1 or marker["pid"] >= 2**31 or marker["operation_id"] != operation_id
                or type(marker["rank"]) is not int or not 0 <= marker["rank"] < count
                or type(marker["local_gpu"]) is not int or not 0 <= marker["local_gpu"] < count):
            return None
        markers_by_pid[marker["pid"]] = marker
    if len(markers_by_pid) != count or len({m["rank"] for m in markers}) != count:
        return None
    marker_digest = digest(sorted(markers, key=lambda m: m["rank"])) if auxiliary else None
    visible = ",".join(str(i) for i in range(count)) if raw["platform"] == "musa" else ",".join(gpu_uuids)
    snapshots = []
    previous_pids, previous_hosts = {}, {}
    for phase in ("loaded", "warmed"):
        sample = samples[phase]
        fields = {"init", "devices", "processes"} | ({"container_id", "auxiliary_processes", "markers_sha256"} if auxiliary else set())
        if (type(sample) is not dict or set(sample) != fields
                or auxiliary and (sample["container_id"] != container_id or sample["markers_sha256"] != marker_digest)):
            return None
        init, devices, processes = sample["init"], sample["devices"], sample["processes"]
        if (type(init) is not dict or set(init) != process_keys or not all(type(v) is int and 0 < v < 2**63 for v in init.values())
                or init["pid"] != 1 or not 1 < init["host_pid"] < 2**31 or type(devices) is not list or len(devices) != count
                or any(type(pair) is not list or len(pair) != 2 or type(pair[0]) is not int or pair != [i, u]
                       for pair, i, u in zip(devices, gpu_ids, gpu_uuids, strict=True))
                or type(processes) is not list or len(processes) != count):
            return None
        observed = {}
        helpers = sample.get("auxiliary_processes", [])
        if type(helpers) is not list or len(processes) + len(helpers) > 256:
            return None
        hosts, pids = {}, {}
        for index, row in enumerate([*processes, *helpers]):
            scheduler = index < count
            if (type(row) is not dict or set(row) != process_keys | {"memory_mib"} | ({"visible_devices"} if scheduler else set())
                    or not all(type(row[k]) is int and 0 < row[k] < 2**63 for k in process_keys)
                    or not 1 < row["host_pid"] < 2**31 or row["host_pid"] in hosts or not 1 <= row["pid"] < 2**31 or row["pid"] in pids
                    or (row["pid"] == 1 or row["host_pid"] == init["host_pid"]) and any(row[k] != init[k] for k in process_keys)
                    or row["pid_ns"] != init["pid_ns"] or row["start_ticks"] < init["start_ticks"]):
                return None
            generation = (row["pid"], row["host_pid"], row["start_ticks"])
            if (row["pid"] in previous_pids and previous_pids[row["pid"]] != generation
                    or row["host_pid"] in previous_hosts and previous_hosts[row["host_pid"]] != generation):
                return None
            hosts[row["host_pid"]] = pids[row["pid"]] = generation
            marker, memory = markers_by_pid.get(row["pid"]), row["memory_mib"]
            if (bool(marker) != scheduler or marker and any(row[k] != marker[k] for k in identity)
                    or type(memory) is not dict or not memory or not set(memory) <= set(gpu_uuids)
                    or not all(type(mib) is int and 0 < mib <= 2**27 for mib in memory.values())):
                return None
            if not scheduler:
                continue
            claimed = gpu_uuids[marker["rank"]]
            group_visible = row["visible_devices"] == visible and marker["local_gpu"] == marker["rank"]
            one_visible = raw["platform"] == "cuda" and row["visible_devices"] == claimed and marker["local_gpu"] == 0
            if not (group_visible or one_visible):
                return None
            primary = memory.get(claimed, 0)
            secondary = max((mib for uid, mib in memory.items() if uid != claimed), default=0)
            if primary < 1024 or secondary > 256 or primary < 16 * secondary or primary * 10 < 9 * sum(memory.values()):
                return None
            observed[row["host_pid"]] = marker["rank"]
        if len(set(observed.values())) != count:
            return None
        snapshots.append((init, observed))
        previous_pids, previous_hosts = pids, hosts
    if snapshots[0] != snapshots[1]:
        return None
    return [{"rank": rank, "gpu_id": gpu_ids[rank]} for rank in sorted(snapshots[0][1].values())]


_STATE_ITEM_BYTES = {"float64": 8, "float32": 4, "float16": 2, "bfloat16": 2, "int8": 1, "uint8": 1,
                     "float8_e4m3fn": 1, "float8_e5m2": 1, "float8_e4m3fnuz": 1, "float8_e5m2fnuz": 1}


def state_tensor_slice(tensor, device, layers, slots, storages):
    if type(tensor) is not dict or set(tensor) != {"device", "dtype", "shape", "stride", "offset", "storage"}:
        raise ValueError("Incomplete state tensor")
    shape, stride, offset, storage = (tensor[k] for k in ("shape", "stride", "offset", "storage"))
    width = _STATE_ITEM_BYTES.get(tensor["dtype"]) if isinstance(tensor["dtype"], str) else None
    if (not width or digest(tensor["device"]) != digest(device)
            or not isinstance(shape, list) or not 3 <= len(shape) <= 8 or shape[:2] != [layers, slots + 1]
            or any(type(x) is not int or not 1 <= x <= 2**31 for x in shape)
            or not isinstance(stride, list) or len(stride) != len(shape) or any(type(x) is not int or not 0 <= x < 2**63 for x in stride)
            or type(offset) is not int or offset < 0 or type(storage) is not int or not 0 <= storage < len(storages)):
        raise ValueError("State tensor layout or device differs")
    inner = 1
    for size, step in reversed(tuple(zip(shape[2:], stride[2:], strict=True))):
        if size > 1 and step != inner:
            raise ValueError("Unsupported state tensor layout")
        inner *= size
    nbytes = math.prod(shape) * width
    start = offset * width
    if stride[1] == inner and (layers == 1 or stride[0] == shape[1] * inner):
        return nbytes, storage, (1, start, start + nbytes)
    if (stride[0] == inner or layers == 1) and stride[1] * width * shape[1] == storages[storage]:
        return nbytes, storage, (shape[1], start, start + layers * inner * width)
    raise ValueError("Unsupported state tensor stride")


def verify_rank_file(file, payload, host_pid, seen):
    data = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    if (type(file) is not dict or set(file) != {"host_pid", "dev", "ino", "size", "seals", "sha256"}
            or any(type(file[k]) is not int for k in ("host_pid", "dev", "ino", "size", "seals"))
            or file["host_pid"] != host_pid or not 0 <= file["dev"] < 2**64 or not 0 < file["ino"] < 2**64
            or not 0 <= file["seals"] < 2**32 or file["seals"] & CALIBRATION_MEMFD_SEALS != CALIBRATION_MEMFD_SEALS
            or not 0 < len(data) == file["size"] <= 4096 or file["sha256"] != hashlib.sha256(data).hexdigest()
            or (file["dev"], file["ino"]) in seen):
        raise ValueError("Calibration file is not bound to the original live scheduler")
    seen.add((file["dev"], file["ino"]))


def rank_state_pool(evidence, ranks, rank_evidence, gpu_uuids, total_mib):
    if evidence is None:
        return None
    if not ranks or not isinstance(evidence, list) or len(evidence) != len(ranks):
        raise ValueError("State pool lacks matching verified TP processes")
    markers = {m["rank"]: m for m in rank_evidence["markers"]}
    loaded = {p["pid"]: p["memory_mib"] for p in rank_evidence["samples"]["loaded"]["processes"]}
    observed, files = {}, set()
    for row in evidence:
        if not isinstance(row, dict) or type(rank := row.get("rank")) is not int or rank not in markers or rank in observed:
            raise ValueError("Invalid state pool rank")
        marker = markers[rank]
        if digest({k: v for k, v in row.items() if k not in {"pool", "fd_samples"}}) != digest(marker):
            raise ValueError("State pool belongs to a different scheduler")
        pool = row.get("pool")
        if type(pool) is not dict or set(pool) != {"layers", "slots", "conv", "ssm", "storages"}:
            raise ValueError("Incomplete state pool")
        samples = row.get("fd_samples")
        if type(samples) is not dict or set(samples) != {"loaded", "warmed"} or digest(samples["loaded"]) != digest(samples["warmed"]):
            raise ValueError("State pool file changed across calibration phases")
        host_pid = next((p["host_pid"] for p in rank_evidence["samples"]["loaded"]["processes"] if p["pid"] == marker["pid"]), None)
        verify_rank_file(samples["loaded"], {**marker, "pool": pool}, host_pid, files)
        layers, slots, conv, storages = (pool[k] for k in ("layers", "slots", "conv", "storages"))
        if (type(layers) is not int or not 1 <= layers <= 65536 or type(slots) is not int or not 1 <= slots < 2**31
                or not isinstance(conv, list) or not 1 <= len(conv) <= 16 or not isinstance(storages, list)
                or not 1 <= len(storages) <= len(conv) + 1 or any(type(n) is not int or n <= 0 for n in storages)):
            raise ValueError("Invalid state pool dimensions or storage")
        allocated = sum(storages)
        if (allocated > (loaded[marker["pid"]][gpu_uuids[rank]] + 1) * 2**20
                or total_mib is not None and allocated > total_mib[rank] * 2**20):
            raise ValueError("State pool exceeds scheduler residency or physical device memory")
        sizes = []
        slices = [[] for _ in storages]
        for tensor in [*conv, pool["ssm"]]:
            nbytes, storage, interval = state_tensor_slice(tensor, [rank_evidence["platform"], marker["local_gpu"]], layers, slots, storages)
            sizes.append(nbytes)
            slices[storage].append(interval)
        for capacity, spans in zip(storages, slices, strict=True):
            if not spans:
                raise ValueError("Unreferenced state tensor storage")
            repeats, cursor = spans[0][0], 0
            for count, start, end in sorted(spans):
                if count != repeats or start != cursor:
                    raise ValueError("State tensors share unrelated or overlapping storage")
                cursor = end
            if cursor * repeats != capacity:
                raise ValueError("State tensors do not cover their backing storage")
        observed[rank] = {**ranks[rank], "slots": slots, "layers": layers, "storage_bytes": allocated,
                          "conv_bytes": sum(sizes[:-1]), "ssm_bytes": sizes[-1],
                          "conv_dtypes": sorted({x["dtype"] for x in conv}), "ssm_dtype": pool["ssm"]["dtype"]}
    return [observed[rank] for rank in sorted(observed)]


def calibration_rank_markers(log, count, operation_id):
    prefix = "PILOT_TP_RANK "
    lines = [line[len(prefix):] for line in log.splitlines() if line.startswith(prefix)]
    if len(lines) != count or any(len(line) > 512 for line in lines):
        return None
    try:
        markers = [json.loads(line) for line in lines]
        if (any(type(m) is not dict or set(m) != {"pid", "start_ticks", "pid_ns", "rank", "local_gpu", "operation_id"}
                or m["operation_id"] != operation_id or any(type(m[k]) is not int for k in ("pid", "start_ticks", "pid_ns", "rank", "local_gpu"))
                or not 1 < m["pid"] < 2**31 or not 0 < m["start_ticks"] < 2**63 or not 0 < m["pid_ns"] < 2**63 or not 0 <= m["local_gpu"] < count
                or json.dumps(m) != line for m, line in zip(markers, lines, strict=True))
                or {m["rank"] for m in markers} != set(range(count)) or len({m["pid"] for m in markers}) != count):
            return None
        return markers
    except (ValueError, RecursionError):
        return None


def calibration_rank_receipt(log, samples, record, gpu_uuids, operation_id):
    ids, container = record["gpu_ids"], record["container_id"]
    markers = calibration_rank_markers(log, len(ids), operation_id)
    method = "sglang_tp_residency_v2" if any(s and "auxiliary_processes" in s for s in samples.values()) else "sglang_tp_residency_v1"
    raw = {"method": method, "platform": record["platform"], "operation_id": operation_id,
           "container_id": container, "markers": markers, "samples": samples}
    return raw if calibration_rank_mapping(raw, ids, gpu_uuids, container, operation_id) else None


def calibration_pool_sample(rank_sample, operation, *, proc=Path("/proc")):
    return calibration_memfd_sample(rank_sample, "pilot-state-pool-" + operation, proc)


def calibration_memfd_sample(rank_sample, name, proc=Path("/proc")):
    if not rank_sample or not fcntl:
        return None
    expected = "/memfd:" + name + " (deleted)"
    try:
        rows = {}
        for process in rank_sample["processes"]:
            pid = process["host_pid"]
            path = proc / str(pid)
            identity = calibration_process(path)
            if any(process[k] != v for k, v in identity.items()):
                return None
            files = []
            with os.scandir(path / "fd") as entries:
                for index, fd in enumerate(entries):
                    if index >= 4096:
                        return None
                    try:
                        if os.readlink(fd) == expected:
                            files.append(Path(fd.path))
                    except FileNotFoundError:
                        continue
            if len(files) != 1:
                return None
            with open(files[0], "rb", opener=lambda p, flags: os.open(p, flags | os.O_NONBLOCK)) as stream:
                statbuf = os.fstat(stream.fileno())
                seals = fcntl.fcntl(stream.fileno(), fcntl.F_GET_SEALS)
                if (not stat.S_ISREG(statbuf.st_mode) or statbuf.st_nlink or not 0 < statbuf.st_size <= 4096
                        or seals & CALIBRATION_MEMFD_SEALS != CALIBRATION_MEMFD_SEALS
                        or os.readlink(files[0]) != expected or not os.path.samestat(statbuf, files[0].stat())):
                    return None
                data = stream.read(4097)
            if len(data) != statbuf.st_size or calibration_process(path) != identity:
                return None
            rows[pid] = (json.loads(data), {"host_pid": pid, "dev": statbuf.st_dev, "ino": statbuf.st_ino, "seals": seals,
                                          "size": len(data), "sha256": hashlib.sha256(data).hexdigest()})
        return rows
    except (OSError, ValueError, AttributeError, LookupError, TypeError, RecursionError):
        return None


def calibration_pool_receipt(samples, ranks, gpu_ids, gpu_uuids, totals):
    if not ranks or not samples.get("loaded") or not samples.get("warmed"):
        return None
    try:
        loaded, warmed = samples["loaded"], samples["warmed"]
        if loaded.keys() != warmed.keys():
            return None
        markers = [{**raw, "fd_samples": {"loaded": file, "warmed": warmed[pid][1]}} for pid, (raw, file) in loaded.items()]
        layout = [{"rank": rank, "gpu_id": gpu} for rank, gpu in enumerate(gpu_ids)]
        rank_state_pool(markers, layout, ranks, gpu_uuids, totals)
        return markers
    except (ValueError, TypeError, KeyError):
        return None


def calibration_accounting_mode(uuids, origin):
    try:
        output = command(['nvidia-smi', '--query-gpu=uuid,accounting.mode', '--format=csv,noheader'], timeout=2).stdout
        rows = [[uid.strip(), mode.strip()] for uid, mode in csv.reader(output.splitlines()) if uid.strip() in uuids]
        if len(rows) == len(uuids) and sorted(rows) == sorted([uid, 'Enabled'] for uid in uuids):
            return {'elapsed_ns': time.monotonic_ns() - origin, 'devices': rows}
    except (OSError, ValueError, csv.Error, subprocess.SubprocessError):
        pass
    return None


def calibration_accounting_sample(residency, uuids, origin, *, proc=Path('/proc')):
    if not residency:
        return None
    try:
        started = time.monotonic_ns() - origin
        identities = {}
        for row in residency['processes']:
            uid = max(row['memory_mib'], key=row['memory_mib'].get)
            before = calibration_process(proc / str(row['host_pid']))
            if uid in identities or any(row[key] != value for key, value in before.items()):
                return None
            identities[uid] = before
        if set(identities) != set(uuids):
            return None
        deadline = time.monotonic() + 4
        readings = []
        for uid in uuids:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            data = command(['nvidia-smi', '-q', '-x', '-i', uid], timeout=remaining).stdout
            if len(data) > 8 * 1024**2:
                return None
            root = ET.fromstring(data)
            devices = root.findall('gpu')
            if root.tag != 'nvidia_smi_log' or len(devices) != 1 or devices[0].findtext('uuid') != uid:
                return None
            gpu = devices[0]
            before = identities[uid]
            pid = str(before['host_pid'])
            accounts = [a for a in gpu.findall('accounted_processes/accounted_process_info') if a.findtext('pid') == pid]
            if len(accounts) != 1:
                return None
            after = calibration_process(proc / pid)
            readings.append({'uuid': uid, 'before': before, 'after': after, 'accounted_pid': accounts[0].findtext('pid'),
                             'accounting_mode': gpu.findtext('accounting_mode'), 'architecture': gpu.findtext('product_architecture'),
                             'virtualization': gpu.findtext('gpu_virtualization_mode/virtualization_mode'),
                             'mig': gpu.findtext('mig_mode/current_mig'), 'is_running': accounts[0].findtext('is_running'),
                             'max_memory_usage': accounts[0].findtext('max_memory_usage')})
        return {'start_ns': started, 'end_ns': time.monotonic_ns() - origin, 'devices': readings}
    except (ET.ParseError, OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
        return None


def rank_driver_high_water(raw, ranks, ids, uuids, totals, trace):
    if raw is None:
        return None
    if (not trace or not totals or not ranks or ranks.get('platform') != 'cuda' or trace['source'] != 'nvidia-smi'
            or not isinstance(raw, dict) or set(raw) != {'source', 'operation_id', 'container_id', 'before_start', 'checkpoints'}
            or raw['source'] != 'nvidia_smi_accounting' or raw['operation_id'] != trace['operation_id'] or raw['container_id'] != trace['container_id']
            or not calibration_rank_mapping(ranks, ids, uuids, raw['container_id'], raw['operation_id'])
            or not isinstance(raw['checkpoints'], dict) or set(raw['checkpoints']) != set(CALIBRATION_PHASES)):
        raise ValueError('Incomplete NVIDIA process accounting evidence')
    baseline = raw['before_start']
    if (not isinstance(baseline, dict) or set(baseline) != {'devices', 'elapsed_ns'} or type(baseline['elapsed_ns']) is not int
            or not 0 <= baseline['elapsed_ns'] <= trace['windows_ns']['loaded'][0]
            or not isinstance(baseline['devices'], list) or len(baseline['devices']) != len(uuids)
            or any([uid, 'Enabled'] not in baseline['devices'] for uid in uuids)):
        raise ValueError('NVIDIA accounting was not verified before the reviewed workload started')
    by_pid = {marker['pid']: marker['rank'] for marker in ranks['markers']}
    processes = {by_pid[row['pid']]: row for row in ranks['samples']['loaded']['processes']}
    rows = [{'rank': rank, 'gpu_id': gpu, 'checkpoints': {}} for rank, gpu in enumerate(ids)]
    previous = [0] * len(ids)
    for index, phase in enumerate(CALIBRATION_PHASES):
        checkpoint = raw['checkpoints'][phase]
        high = trace['elapsed_ns'] if phase == 'generated' else trace['windows_ns'][CALIBRATION_PHASES[index + 1]][0]
        if (not isinstance(checkpoint, dict) or set(checkpoint) != {'start_ns', 'end_ns', 'devices'}
                or any(type(checkpoint[k]) is not int for k in ('start_ns', 'end_ns'))
                or not trace['windows_ns'][phase][1] <= checkpoint['start_ns'] < checkpoint['end_ns'] <= high
                or not isinstance(checkpoint['devices'], list) or len(checkpoint['devices']) != len(ids)):
            raise ValueError('NVIDIA process accounting checkpoint differs from the engine phase')
        seen = set()
        for item in checkpoint['devices']:
            if (not isinstance(item, dict) or set(item) != {'uuid', 'before', 'after', 'accounted_pid', 'architecture', 'accounting_mode',
                                                            'virtualization', 'mig', 'is_running', 'max_memory_usage'}
                    or item['uuid'] not in uuids or item['uuid'] in seen or item['accounting_mode'] != 'Enabled'
                    or item['virtualization'] != 'None' or item['mig'] not in ('Disabled', 'N/A')
                    or item['architecture'] not in ('Maxwell', 'Pascal', 'Volta', 'Turing', 'Ampere', 'Ada Lovelace', 'Ada', 'Hopper', 'Blackwell')
                    or item['is_running'] not in ('1', 'Yes', 'true', 'True') or not isinstance(item['max_memory_usage'], str)):
                raise ValueError('NVIDIA accounting does not cover the active process on the physical device')
            uid = item['uuid']
            seen.add(uid)
            rank = uuids.index(uid)
            identity = {k: processes[rank][k] for k in ('pid', 'host_pid', 'pid_ns', 'start_ticks')}
            peak = re.fullmatch(r'([1-9][0-9]{0,9}) MiB', item['max_memory_usage'])
            sample = ranks['samples']['loaded' if phase == 'loaded' else 'warmed']
            resident = next(row['memory_mib'][uid] for row in sample['processes'] if row['pid'] == identity['pid'])
            if (not peak or digest(item['before']) != digest(identity) or digest(item['after']) != digest(identity)
                    or item['accounted_pid'] != str(identity['host_pid']) or not max(previous[rank], resident) <= int(peak[1]) <= totals[rank]):
                raise ValueError('NVIDIA process accounting identity, residency or cumulative high-water mark differs')
            previous[rank] = int(peak[1])
            rows[rank]['checkpoints'][phase] = {'max_used_mib': previous[rank]}
    return {'source': raw['source'], 'scope': 'process_lifetime_to_checkpoint', 'ranks': rows}


def rank_allocator_high_water(raw, ranks, ids, uuids, totals, trace, allocator=None):
    if raw is None:
        return None
    musa = allocator is not None
    if (musa and (not allocator or musa_allocator_profile(allocator) != allocator)
            or not isinstance(raw, dict) or set(raw) != {"clock_origin_ns", "generated_residency", "checkpoints"}
            or type(raw["clock_origin_ns"]) is not int or not 0 < raw["clock_origin_ns"] < 2**63
            or not isinstance(ranks, dict) or ranks.get("platform") != ("musa" if musa else "cuda")
            or not trace or trace["source"] != ("mthreads-gmi" if musa else "nvidia-smi")
            or not totals or len(totals) != len(ids) or not isinstance(raw["checkpoints"], dict)
            or set(raw["checkpoints"]) != set(CALIBRATION_PHASES)):
        raise ValueError("Incomplete process allocator evidence")
    residency = {**ranks, "samples": {"loaded": ranks["samples"]["loaded"], "warmed": raw["generated_residency"]}}
    if not calibration_rank_mapping(residency, ids, uuids, trace["container_id"], trace["operation_id"]):
        raise ValueError("Allocator readings belong to different scheduler processes")
    markers = {m["rank"]: m for m in ranks["markers"]}
    pids = {p["pid"]: p["host_pid"] for p in ranks["samples"]["loaded"]["processes"]}
    keys = ("allocated_bytes.all.current", "allocated_bytes.all.peak", "reserved_bytes.all.current", "reserved_bytes.all.peak")
    rows = [{"rank": rank, "gpu_id": gpu, "checkpoints": {}} for rank, gpu in enumerate(ids)]
    files = set()
    for index, phase in enumerate(CALIBRATION_PHASES):
        readings = raw["checkpoints"][phase]
        low = trace["windows_ns"][phase][1]
        high = trace["elapsed_ns"] if phase == "generated" else trace["windows_ns"][CALIBRATION_PHASES[index + 1]][0]
        sample = raw["generated_residency"] if phase == "generated" else ranks["samples"][phase]
        residency_mib = {p["host_pid"]: p["memory_mib"] for p in sample["processes"]}
        if not isinstance(readings, list) or len(readings) != len(ids):
            raise ValueError("Missing allocator rank at checkpoint")
        seen = set()
        for item in readings:
            if not isinstance(item, dict) or set(item) != {"reading", "file"} or not isinstance(item["reading"], dict):
                raise ValueError("Invalid process allocator reading")
            reading = item["reading"]
            rank = reading.get("rank")
            if (type(rank) is not int or rank not in markers or rank in seen or reading.get("phase") != phase
                    or reading.get("time_namespace") != trace["time_namespace"] or type(reading.get("clock_ns")) is not int
                    or not low <= reading["clock_ns"] - raw["clock_origin_ns"] <= high
                    or ("allocator" in reading) != musa or musa and reading["allocator"] != allocator
                    or digest({k: v for k, v in reading.items() if k not in {"phase", "time_namespace", "clock_ns", "stats", "allocator"}}) != digest(markers[rank])):
                raise ValueError("Allocator reading differs from its rank, runtime or checkpoint")
            seen.add(rank)
            verify_rank_file(item["file"], reading, pids[markers[rank]["pid"]], files)
            stats = reading.get("stats")
            if (not isinstance(stats, dict) or set(stats) != set(keys)
                    or any(type(v) is not int or not 0 <= v <= totals[rank] * 2**20 for v in stats.values())):
                raise ValueError("Invalid process allocator counters")
            allocated, peak, reserved, reserved_peak = (stats[k] for k in keys)
            resident_limit = (residency_mib[item["file"]["host_pid"]][uuids[rank]] + 1) * 2**20
            if not (0 < allocated <= peak <= reserved_peak and allocated <= reserved <= min(reserved_peak, resident_limit)):
                raise ValueError("Inconsistent process allocator counters")
            rows[rank]["checkpoints"][phase] = {"allocated_bytes": allocated, "allocated_peak_bytes": peak,
                                                "reserved_bytes": reserved, "reserved_peak_bytes": reserved_peak,
                                                "elapsed_ns": reading["clock_ns"] - raw["clock_origin_ns"]}
    return {"source": "torch_musa_native_allocator" if musa else "torch_cuda_native_allocator",
            "scope": "process_since_init_or_last_reset", "ranks": rows, **({"allocator": allocator} if musa else {})}


class CalibrationMemorySampler:
    def __init__(self, record, request, operation):
        self.platform = record["platform"]
        self.devices = record["gpu_ids"]
        self.identities = request["gpu_uuids"]
        self.operation = operation
        self.container = record["container_id"]
        self.deadline = request["deadline"]
        self.origin = time.monotonic_ns()
        remaining_ms = max(0, int((self.deadline - time.time()) * 1000))
        self.until = self.origin + remaining_ms * 1_000_000
        self.interval_ms = max(500, remaining_ms // (CALIBRATION_SAMPLE_LIMIT - 1) + 1)
        self.stopped = threading.Event()
        self.thread = None
        self.rows = []
        try:
            self.namespace = os.readlink("/proc/self/ns/time")
        except OSError:
            self.namespace = None

    def __enter__(self):
        if self.namespace:
            self.thread = threading.Thread(target=self._poll, daemon=True)
            try:
                self.thread.start()
            except RuntimeError:
                self.thread = None
        return self

    def __exit__(self, *args):
        self.stop()

    def stop(self):
        if self.stopped.is_set():
            return
        self.stopped.set()
        if self.thread is not None:
            self.thread.join(timeout=3)
        self.elapsed_ns = time.monotonic_ns() - self.origin

    def _poll(self):
        while not self.stopped.is_set() and len(self.rows) < CALIBRATION_SAMPLE_LIMIT:
            start = time.monotonic_ns()
            remaining = min(self.deadline - time.time(), (self.until - start) / 1e9)
            if remaining <= 0:
                break
            reading = calibration_memory(self.platform, self.devices, self.identities, timeout=min(2, remaining))
            self.rows.append([start - self.origin, time.monotonic_ns() - self.origin, reading[1] if reading else None])
            self.stopped.wait(self.interval_ms / 1000)

    def trace(self, log):
        if self.thread is None or self.thread.is_alive():
            return None
        prefix = "PILOT_MEMORY_" + self.operation + " "
        markers = [line[len(prefix):] for line in log.splitlines() if line.startswith(prefix)]
        if len(markers) != 1 or len(markers[0]) > 512:
            return None
        try:
            namespace, windows = json.loads(markers[0])
            if self.namespace != namespace or not isinstance(windows, dict) or set(windows) != set(CALIBRATION_PHASES):
                return None
            if any(type(w) is not list or len(w) != 2 or any(type(t) is not int for t in w) for w in windows.values()):
                return None
            offsets = {p: [start - self.origin, end - self.origin] for p, (start, end) in windows.items()}
            trace = {"source": "nvidia-smi" if self.platform == "cuda" else "mthreads-gmi",
                     "operation_id": self.operation, "container_id": self.container,
                     "gpu_ids": self.devices, "gpu_uuids": self.identities, "time_namespace": namespace,
                     "interval_ms": self.interval_ms, "elapsed_ns": self.elapsed_ns,
                     "windows_ns": offsets, "samples": self.rows}
            calibration_memory_windows(trace, self.devices, self.identities, self.operation, self.container)
            return trace
        except (ValueError, TypeError):
            return None


def calibration_memory_windows(trace, gpu_ids, gpu_uuids, operation_id, container_id):
    if trace is None:
        return None
    fields = {"source", "operation_id", "container_id", "gpu_ids", "gpu_uuids", "time_namespace", "interval_ms", "elapsed_ns", "windows_ns", "samples"}
    if (not isinstance(trace, dict) or set(trace) != fields or trace["operation_id"] != operation_id
            or trace["container_id"] != container_id or trace["gpu_ids"] != gpu_ids or trace["gpu_uuids"] != gpu_uuids
            or not isinstance(gpu_ids, list) or not 1 <= len(gpu_ids) <= 8
            or any(type(i) is not int or not 0 <= i <= 127 for i in trace["gpu_ids"])
            or len(set(gpu_ids)) != len(gpu_ids)
            or not isinstance(gpu_uuids, list) or len(gpu_uuids) != len(gpu_ids) or not all(isinstance(u, str) and u for u in gpu_uuids)
            or len(set(gpu_uuids)) != len(gpu_uuids) or trace["source"] not in ("nvidia-smi", "mthreads-gmi")
            or any(u.startswith("musa-") != (trace["source"] == "mthreads-gmi") for u in gpu_uuids)
            or not isinstance(trace["time_namespace"], str) or not re.fullmatch(r"time:\[[1-9]\d{0,19}\]", trace["time_namespace"])
            or type(trace["interval_ms"]) is not int or not 500 <= trace["interval_ms"] <= 30000
            or type(trace["elapsed_ns"]) is not int or not 0 < trace["elapsed_ns"] <= 86_460_000_000_000
            or not isinstance(trace["windows_ns"], dict) or set(trace["windows_ns"]) != set(CALIBRATION_PHASES)
            or not isinstance(trace["samples"], list) or len(trace["samples"]) > CALIBRATION_SAMPLE_LIMIT):
        raise ValueError("Calibration memory trace differs from its run or device scope")
    previous = 0
    for phase in CALIBRATION_PHASES:
        window = trace["windows_ns"][phase]
        if (not isinstance(window, list) or len(window) != 2 or not all(type(t) is int for t in window)
                or not previous <= window[0] < window[1] <= trace["elapsed_ns"]
                or phase == "generated" and window[1] - window[0] > 90_000_000_000):
            raise ValueError("Invalid engine phase window")
        previous = window[1]
    previous = None
    for row in trace["samples"]:
        if not isinstance(row, list) or len(row) != 3:
            raise ValueError("Invalid memory sample")
        start, end, used = row
        if (type(start) is not int or type(end) is not int or not 0 <= start < end <= trace["elapsed_ns"]
                or previous is not None and start - previous < (trace["interval_ms"] - 1) * 1_000_000
                or used is not None and (not isinstance(used, list) or len(used) != len(gpu_ids)
                                         or any(type(m) is not int or not 0 <= m <= 2**32 for m in used))):
            raise ValueError("Invalid elapsed time or values in memory trace")
        previous = end
    result = {}
    for phase in CALIBRATION_PHASES:
        begin, finish = trace["windows_ns"][phase]
        cursor, gap, count, failures, maxima = begin, 0, 0, 0, None
        for start, end, used in trace["samples"]:
            if begin <= start <= end <= finish:
                if used is None:
                    failures += 1
                    continue
                gap = max(gap, end - cursor)
                cursor = start
                maxima = used.copy() if maxima is None else list(map(max, maxima, used))
                count += 1
        result[phase] = {"window_ms": (finish - begin + 999_999) // 1_000_000, "sample_count": count, "failed_samples": failures,
                         "max_gap_ms": (max(gap, finish - cursor) + 999_999) // 1_000_000, "sampled_max_used_mib": maxima}
    return result


ADAPTER_RUNNER = """import importlib.util,json
spec=importlib.util.spec_from_file_location('adapter','/source/adapter.py')
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
print(json.dumps(module.build_options()))
"""


def validate_adapter_options(options):
    if not isinstance(options, dict) or set(options) - {
        "max_tokens",
        "stop",
        "temperature",
        "chat_template_kwargs",
    }:
        raise ValueError("Adapter returned unsupported keys")
    if "max_tokens" in options and (
        type(options["max_tokens"]) is not int or not 8 <= options["max_tokens"] <= 1024
    ):
        raise ValueError("Unbounded output length")
    if "temperature" in options and (
        type(options["temperature"]) not in {int, float} or options["temperature"] != 0
    ):
        raise ValueError("Sampling must be deterministic")
    if "stop" in options and (
        not isinstance(options["stop"], list)
        or len(options["stop"]) > 4
        or any(not isinstance(s, str) or not 0 < len(s) <= 80 for s in options["stop"])
    ):
        raise ValueError("Invalid stop list")
    if "chat_template_kwargs" in options and options["chat_template_kwargs"] != {
        "enable_thinking": False
    }:
        raise ValueError("Unsupported template setting")
    return options


def cleanup_adapter(root, operation_id):
    row = json.loads(journal(root, operation_id).read_text())
    receipt = row.get("adapter_container")
    if not receipt:
        return
    obj = inspect(receipt["name"])
    if obj:
        if not owned_container(obj, receipt):
            raise ValueError("Foreign adapter container cleanup denied")
        docker(["rm", "--force", obj["Id"]], timeout=15)


def check_adapter(root, request, operation_id):
    if request["image"].get("image_store_sha256") != (_IMAGE_STORE or {}).get("sha256"):
        raise ValueError("Adapter verification requires the original image store")
    source = base64.b64decode(request["adapter_source"], validate=True)
    if (
        len(source) > 65536
        or hashlib.sha256(source).hexdigest() != request["candidate"]["source_sha256"]
    ):
        raise ValueError("Frozen adapter source identity/size differs")
    image = request["image"]["digest"]
    if not re.fullmatch(r"sha256:[a-f0-9]{64}", image):
        raise ValueError("Fixed node adapter image required")
    base = path_in(root, "adapters/" + operation_id)
    base.mkdir(parents=True, exist_ok=False, mode=0o755)
    path = base / "adapter.py"
    path.write_bytes(source)
    path.chmod(0o444)
    receipt = {
        "name": "pilot-adapter-" + operation_id[:24],
        "labels": {
            "pilot.adapter.operation": operation_id,
            "pilot.adapter.task": request["task_id"],
            "pilot.adapter.candidate": request["candidate"]["digest"],
        },
    }
    row = json.loads(journal(root, operation_id).read_text())
    row["adapter_container"] = receipt
    atomic(journal(root, operation_id), row)
    deadline = min(request["deadline"], time.time() + 20)
    try:
        if inspect(receipt["name"]):
            raise ValueError("Adapter container name already exists; reconcile original operation")
        args = [
            "create",
            "--name",
            receipt["name"],
            "--runtime",
            "runc",
            "--network",
            "none",
            "--read-only",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "--memory",
            "256m",
            "--cpus",
            "1",
            "--pids-limit",
            "32",
            "--user",
            "65534:65534",
            "--tmpfs",
            "/tmp:rw,nosuid,nodev,size=8m",
            "--log-driver",
            "local",
            "--log-opt",
            "max-size=1m",
            "--log-opt",
            "max-file=1",
            "--log-opt",
            "compress=false",
            "--mount",
            "type=bind,src=" + str(base) + ",dst=/source,readonly",
            "--workdir",
            "/source",
            "--entrypoint",
            "python3",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-e",
            "NVIDIA_VISIBLE_DEVICES=void",
            "-e",
            "CUDA_VISIBLE_DEVICES=",
            "-e",
            "MUSA_VISIBLE_DEVICES=",
        ]
        for key, val in receipt["labels"].items():
            args += ["--label", key + "=" + val]
        args += [
            image,
            "-I",
            "-c",
            LEASE_SUPERVISOR,
            str(deadline),
            "python3",
            "-I",
            "-c",
            ADAPTER_RUNNER,
        ]
        receipt["container_id"] = docker(args).stdout.strip()
        if not re.fullmatch(r"[a-f0-9]{64}", receipt["container_id"]):
            raise ValueError("Docker did not return a container identity")
        row = json.loads(journal(root, operation_id).read_text())
        row["adapter_container"] = receipt
        atomic(journal(root, operation_id), row)
        obj = inspect(receipt["container_id"])
        if not owned_container(obj, receipt) or obj["Image"] != image:
            raise ValueError("Node adapter container identity differs")
        if (
            obj["HostConfig"].get("Devices")
            or obj["HostConfig"].get("DeviceRequests")
            or obj["HostConfig"].get("Privileged")
        ):
            raise ValueError("Adapter CPU sandbox unexpectedly received device access")
        policy = obj["HostConfig"]
        if (
            policy.get("Runtime") != "runc"
            or policy.get("NetworkMode") != "none"
            or not policy.get("ReadonlyRootfs")
            or obj["Config"].get("User") != "65534:65534"
        ):
            raise ValueError("Adapter CPU sandbox isolation differs")
        if (
            policy.get("Memory") != 256 * 1024**2
            or policy.get("NanoCpus") != 1000000000
            or policy.get("PidsLimit") != 32
        ):
            raise ValueError("Adapter CPU sandbox limits differ")
        if {m["Destination"] for m in obj["Mounts"]} != {"/source"}:
            raise ValueError("Adapter image introduced unexpected mounts")
        docker(["start", receipt["container_id"]])
        while True:
            obj = inspect(receipt["container_id"])
            if not owned_container(obj, receipt):
                raise ValueError("Adapter container identity changed")
            if not obj["State"]["Running"]:
                if obj["State"]["ExitCode"] != 0:
                    raise ValueError("Node adapter candidate failed or exceeded its lease")
                break
            if cancelled(root, operation_id, deadline + 5):
                raise InterruptedError("Adapter check cancelled/expired")
            time.sleep(0.1)
        output = docker(["logs", receipt["container_id"]]).stdout
        if len(output.encode()) > 16000:
            raise ValueError("Adapter output exceeded budget")
        options = validate_adapter_options(json.loads(output))
        return {
            "options": options,
            "source_sha256": request["candidate"]["source_sha256"],
            "image": image,
            "execution_node": node_identity(),
            "gpu_access": False,
        }
    finally:
        cleanup_adapter(root, operation_id)


def network_info(name):
    value = docker(["network", "inspect", name], check=False)
    if value.returncode:
        if "no such" in value.stderr.casefold() or "not found" in value.stderr.casefold():
            return None
        raise ValueError("Network identity unavailable")
    return json.loads(value.stdout)[0]


def owned_container(obj, receipt):
    return bool(
        obj
        and all(obj["Config"].get("Labels", {}).get(k) == v for k, v in receipt["labels"].items())
        and (not receipt.get("container_id") or obj["Id"] == receipt["container_id"])
    )


def watch_service(root, task_id, launch_id):
    if not isinstance(launch_id, str) or not re.fullmatch(r"[a-f0-9]{32}", launch_id):
        raise ValueError("Watchdog must identify its original launch")
    while state_path(root, task_id).is_file():
        record = json.loads(state_path(root, task_id).read_text())
        if record.get("stopped") or record.get("labels", {}).get("pilot.infra.launch") != launch_id:
            return
        if cancelled(root, launch_id, record["deadline"]):
            with mutation_lock(root):
                state = state_path(root, task_id)
                if not state.is_file():
                    return
                current = json.loads(state.read_text())
                if current.get("stopped") or current.get("labels", {}).get("pilot.infra.launch") != launch_id:
                    return
                if current.get("kind") == "capacity_calibration":
                    record_calibration_failure(root, task_id, launch_id, current)
                stop_service(root, task_id, expected_launch=launch_id)
            return
        time.sleep(0.2)


@contextmanager
def mutation_lock(root, name="node-mutation.lock"):
    with path_in(root, name).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def start_service_watchdog(root, task_id, operation_id):
    watcher = subprocess.Popen(
        [sys.executable, __file__, "watch", str(root), task_id, operation_id, (_IMAGE_STORE or {}).get("sha256", "")],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
    )
    return {"pid": watcher.pid, "boot_id": boot(),
            "start_ticks": Path("/proc/" + str(watcher.pid) + "/stat").read_text().rsplit(")", 1)[1].split()[19]}


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()


def image_runtime_fingerprint(image):
    """Hash immutable image layers and runtime defaults without returning config secrets.

    Image IDs include build history and timestamps. This evidence only compares
    the image filesystem and Docker defaults; it does not establish driver,
    device, engine or network compatibility.
    """
    if not isinstance(image, dict):
        return None
    ident, rootfs, config = image.get("Id"), image.get("RootFS"), image.get("Config")
    if (not isinstance(ident, str) or not re.fullmatch(r"sha256:[a-f0-9]{64}", ident)
            or image.get("Os") != "linux" or image.get("Architecture") not in {"amd64", "arm64"}
            or not isinstance(rootfs, dict) or set(rootfs) != {"Type", "Layers"}
            or rootfs.get("Type") != "layers" or not isinstance(rootfs.get("Layers"), list)
            or not 1 <= len(rootfs["Layers"]) <= 512
            or any(not isinstance(layer, str) or not re.fullmatch(r"sha256:[a-f0-9]{64}", layer)
                   for layer in rootfs["Layers"])
            or not isinstance(config, dict) or len(config) > 256):
        return None
    optional = (image.get("Variant"), image.get("OsVersion"))
    if any(value is not None and (not isinstance(value, str) or len(value) > 128) for value in optional):
        return None
    os_features = image.get("OsFeatures")
    if os_features is not None and (
        not isinstance(os_features, list) or len(os_features) > 128
        or any(not isinstance(value, str) or len(value) > 128 for value in os_features)
    ):
        return None
    material = {"schema_version": 1, "os": image["Os"], "architecture": image["Architecture"],
                "variant": optional[0], "os_version": optional[1], "os_features": os_features,
                "rootfs": rootfs, "config": config}
    try:
        raw = json.dumps(material, sort_keys=True, ensure_ascii=False, allow_nan=False,
                         separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError, OverflowError, RecursionError, UnicodeError):
        return None
    if len(raw) > 2 * 1024**2:
        return None
    return {"schema_version": 1, "image_digest": ident, "runtime_sha256": hashlib.sha256(raw).hexdigest()}


def atomic(path, value, *, private=False):
    missing, parent = [], path.parent
    while not parent.exists():
        missing.append(parent)
        parent = parent.parent
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if os.name == "posix":
        for directory in reversed(missing):
            sync_directory(directory.parent)
    temporary = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    opener = (lambda name, flags: os.open(name, flags, 0o600)) if private else None
    with open(temporary, "w", opener=opener) as stream:
        json.dump(value, stream)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)
    if os.name == "posix":
        sync_directory(path.parent)


def identity():
    return hashlib.sha256(Path("/etc/machine-id").read_text().strip().encode()).hexdigest()


def node_identity():
    machine_id = Path("/etc/machine-id").read_text().strip()
    try:
        hardware = Path("/sys/class/dmi/id/product_uuid").read_text().strip().lower()
    except OSError:
        hardware = ""
    if not hardware or set(hardware.replace("-", "")) <= {"0", "f"}:
        hardware = ""
    return hashlib.sha256((machine_id + "\0" + hardware).encode()).hexdigest()


def boot():
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def path_in(root, relative):
    part = Path(relative)
    if part.is_absolute() or ".." in part.parts:
        raise ValueError("Node path escape")
    path = root / part
    if not path.resolve().is_relative_to(root) or any(
        p.is_symlink() for p in [path, *path.parents] if p != root.parent
    ):
        raise ValueError("Node symlink escape")
    return path


def command(args, timeout=30, check=True):
    result = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    if check and result.returncode:
        raise ValueError(
            "Node command failed: " + Path(args[0]).name + " (exit " + str(result.returncode) + ")"
        )
    return result


def cuda_busy_devices(text, gpu_map):
    """Reject incomplete or unrecognized process records before GPU allocation."""
    busy = set()
    for line in text.splitlines():
        if not line.strip():
            continue
        fields = [part.strip() for part in line.split(",")]
        if len(fields) != 2 or fields[0] not in gpu_map or not fields[1].isdigit():
            raise ValueError("GPU process occupancy could not be verified")
        busy.add(gpu_map[fields[0]])
    return busy


def musa_process_memory(text, gpu_indices):
    if "Processes:" not in text:
        raise ValueError("GPU process occupancy could not be verified")
    rows = []
    saw_process = saw_empty = False
    for line in text.split("Processes:", 1)[1].splitlines():
        row = re.fullmatch(r"\s*(\d+)\s+(\d+)\s+(.+?)\s+(\d+)MiB\s*", line)
        if row:
            index = int(row.group(1))
            if index not in gpu_indices:
                raise ValueError("GPU process occupancy could not be verified")
            saw_process = True
            rows.append((index, int(row[2]), int(row[4])))
        elif line.strip().lower() == "no running processes found":
            saw_empty = True
        elif not (not line.strip() or re.fullmatch(r"[\s+|=\-]+", line)
                  or re.fullmatch(r"\s*ID\s+PID\s+Process name\s+GPU Memory\s*", line)
                  or line.strip() == "Usage"):
            raise ValueError("GPU process occupancy could not be verified")
    if saw_process == saw_empty:
        raise ValueError("GPU process occupancy could not be verified")
    return rows


def musa_busy_devices(text, gpu_indices):
    return {gpu for gpu, _, _ in musa_process_memory(text, gpu_indices)}


def musa_capacity():
    text = command(["mthreads-gmi"]).stdout
    free = {int(r[1]): int(r[3]) - int(r[2]) for r in re.finditer(
        r"^\s*(\d+)\s+[^|]+\|[^|]+\|\s*\d+%\s+(\d+)MiB\((\d+)MiB\)", text, re.M)}
    return free, musa_busy_devices(text, free)


def _musa_pci(device, sys_root):
    resolved = device.resolve(strict=True)
    if not resolved.is_relative_to((sys_root / "devices").resolve(strict=True)):
        raise ValueError("MUSA device identity escaped sysfs")
    return resolved


def _musa_group(device, sysdev):
    info = device.lstat()
    if not stat.S_ISCHR(info.st_mode):
        raise ValueError("MUSA device node is not a character device")
    if sysdev is not None:
        major_minor = sysdev.read_text().strip()
        if major_minor != f"{os.major(info.st_rdev)}:{os.minor(info.st_rdev)}":
            raise ValueError("MUSA device node differs from sysfs")
    if info.st_mode & 0o006 == 0o006:
        return None
    if info.st_mode & 0o060 == 0o060 and info.st_gid > 0:
        return info.st_gid
    raise ValueError("MUSA device is not accessible to a non-root container")


def musa_device_bindings(gpu_ids, templates, shared=(), *, sys_root=Path("/sys"), dev_root=Path("/dev"),
                         pci_resolver=None, group_resolver=None):
    """Bind only the requested compute nodes and their matching DRM render nodes."""
    allowed = {"/dev/musa{index}", "/dev/mtgpu{index}", "/dev/mtgpu.{index}"}
    controls = {"/dev/musa_ctl", "/dev/mtgpu_ctl"}
    if (not gpu_ids or len(set(gpu_ids)) != len(gpu_ids)
            or any(type(i) is not int or not 0 <= i <= 127 for i in gpu_ids)
            or not templates or len(set(templates)) != len(templates) or not set(templates) <= allowed
            or len(set(shared)) != len(shared) or not set(shared) <= controls):
        raise ValueError("Invalid MUSA device scope")
    pci_resolver = pci_resolver or _musa_pci
    group_resolver = group_resolver or _musa_group
    devices, groups, identities = [], set(), set()
    drm_root = sys_root / "class/drm"

    def add(path, sysdev):
        group = group_resolver(path, sysdev)
        if group is not None:
            groups.add(group)
        if str(path) not in devices:
            devices.append(str(path))

    for index in sorted(gpu_ids):
        gpu_pci = None
        for template in templates:
            name = Path(template.format(index=index)).name
            sysdev = sys_root / "class/misc" / name
            pci = pci_resolver(sysdev / "device", sys_root)
            if gpu_pci is not None and gpu_pci != pci:
                raise ValueError("MUSA device templates refer to different GPUs")
            gpu_pci = pci
            add(dev_root / name, sysdev / "dev")
        if gpu_pci in identities:
            raise ValueError("MUSA GPU identities are not distinct")
        identities.add(gpu_pci)
        renders = []
        for entry in drm_root.glob("renderD*"):
            if not re.fullmatch(r"renderD\d+", entry.name):
                continue
            try:
                if pci_resolver(entry / "device", sys_root) == gpu_pci:
                    renders.append(entry)
            except (OSError, ValueError):
                continue
        if len(renders) != 1:
            raise ValueError("Cannot uniquely match MUSA GPU to a DRM render device")
        add(dev_root / "dri" / renders[0].name, renders[0] / "dev")
    for shared_path in shared:
        add(dev_root / Path(shared_path).name, None)
    return {"devices": devices, "groups": sorted(groups), "visible_ids": [str(i) for i in range(len(gpu_ids))]}


_IMAGE_STORE = None


def image_store_info(setting, namespace, prefix, password, *, expected=None):
    import hashlib
    import json
    import os
    import re
    import stat
    import subprocess
    from pathlib import Path

    root = Path(setting["root"])
    if (not root.is_absolute() or root.resolve(strict=True) != root or not root.name.startswith("pilot-")
            or not re.fullmatch("[0-9a-f]{64}", namespace)):
        raise ValueError("Dedicated image store identity is unavailable")
    endpoint, data = root / "engine.sock", root / "data"
    if (not stat.S_ISSOCK(endpoint.lstat().st_mode) or data.resolve(strict=True) != data or not data.is_dir()
            or data.stat().st_dev != root.stat().st_dev or data.stat().st_dev == Path("/").stat().st_dev):
        raise ValueError("Dedicated image store must use its Unix socket and persistent data directory")
    env = {k: v for k, v in os.environ.items() if not k.startswith(("DOCKER_", "PILOT_NODE_DOCKER_"))}

    def info(socket):
        result = subprocess.run([*prefix, "--host", "unix://" + str(socket), "info", "--format", "{{json .}}"],
                                input=password + "\n" if password else None, capture_output=True, text=True,
                                env=env, timeout=10)
        if result.returncode or len(result.stdout) > 1024**2:
            raise ValueError("Cannot verify registered Docker daemon")
        return json.loads(result.stdout)

    current = info(endpoint)
    driver = current.get("DriverStatus")
    if (current.get("ID") != setting["daemon_id"] or current.get("DockerRootDir") != str(data)
            or current.get("Driver") != "overlay2" or not isinstance(driver, list) or not driver
            or not all(isinstance(v, list) and len(v) == 2 and all(isinstance(part, str) for part in v) for v in driver)
            or not any(v[0] == "Backing Filesystem" and v[1].lower() in {"extfs", "ext4", "xfs"} for v in driver)
            or any("snapshotter" in " ".join(v).lower() or "containerd" in " ".join(v).lower() for v in driver)
            or "pilot.image-store=" + namespace not in (current.get("Labels") or [])):
        raise ValueError("Dedicated daemon label, classic image storage or root differs")
    with Path("/proc/self/mountinfo").open("rb") as table:
        raw = table.read(4 * 1024**2 + 1)
    if not raw or len(raw) > 4 * 1024**2:
        raise ValueError("Cannot verify dedicated Docker storage mounts")
    mounts = []
    for line in raw.decode(errors="surrogateescape").splitlines():
        fields = line.split()
        if len(fields) < 10 or "-" not in fields[6:]:
            raise ValueError("Invalid dedicated Docker mount table")
        location = Path(re.sub(r"\\(040|011|012|134)", lambda m: chr(int(m[1], 8)), fields[4]))
        fs = fields[fields.index("-") + 1]
        if data.is_relative_to(location):
            mounts.append((len(location.parts), fields[3], fs, location))
        elif location.is_relative_to(data):
            relative = location.relative_to(data).parts
            if not (fs == "overlay" and len(relative) == 3 and relative[0] == "overlay2" and relative[-1] == "merged"):
                raise ValueError("Image storage contains unverified nested mounts")
    backing = max(mounts, default=None)
    if not backing or backing[1] != "/" or backing[2] not in {"ext4", "xfs"} or not root.is_relative_to(backing[3]):
        raise ValueError("Dedicated image data must use a verified non-bind storage volume")
    for relative in ("overlay2", "image", "image/overlay2", "image/overlay2/imagedb", "image/overlay2/layerdb"):
        directory = data / relative
        if directory.is_symlink() or directory.exists() and (not directory.is_dir() or directory.resolve(strict=True) != directory):
            raise ValueError("Dedicated image content path leaves the storage root")
    shared = Path("/var/run/docker.sock")
    if shared.exists():
        if shared.samefile(endpoint):
            raise ValueError("Default Docker socket is not a dedicated image store")
        other = info(shared)
        if not other.get("ID") or other["ID"] == current["ID"] or not other.get("DockerRootDir"):
            raise ValueError("Dedicated and default Docker daemon identities overlap")
        other_root = Path(other["DockerRootDir"]).resolve(strict=True)
        if data.is_relative_to(other_root) or other_root.is_relative_to(data) or data.samefile(other_root):
            raise ValueError("Dedicated and default Docker storage overlap")
    binding = {"root": str(root), "daemon_id": current["ID"], "driver": current["Driver"],
               "data_device": data.stat().st_dev, "data_inode": data.stat().st_ino, "owner_namespace": namespace}
    signature = hashlib.sha256(json.dumps(binding, sort_keys=True).encode()).hexdigest()
    if expected is not None and expected != signature:
        raise ValueError("Dedicated image store generation changed")
    return signature, current


def docker(args, *, merge_streams=False, **kwargs):
    prefix, password = docker_access()
    check = kwargs.pop("check", True)
    result = subprocess.run(
        [*prefix, *args],
        input=password + "\n" if password else None,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT if merge_streams else subprocess.PIPE,
        text=True,
        env=docker_environment(),
        timeout=kwargs.pop("timeout", 30),
        **kwargs,
    )
    if password:
        result.stdout = result.stdout.replace(password, "[REDACTED]")
        if result.stderr is not None:
            result.stderr = result.stderr.replace(password, "[REDACTED]")
    if check and result.returncode:
        raise ValueError(
            "Node Docker operation failed (exit "
            + str(result.returncode)
            + "): "
            + (result.stdout if merge_streams else result.stderr)[-800:].strip()
        )
    return result


def docker_environment():
    return {
        k: v
        for k, v in os.environ.items()
        if k not in {"PILOT_NODE_DOCKER_SUDO_PASSWORD", "PILOT_NODE_DOCKER_USE_SUDO"} and
        (not globals().get("_IMAGE_STORE") or not k.startswith("DOCKER_"))
    }


def docker_access():
    # The Host may reuse its already configured local Docker credential.
    # It is never journalled, uploaded to a remote node, or injected in containers.
    password = os.environ.get("PILOT_NODE_DOCKER_SUDO_PASSWORD")
    prefix = (
        ["sudo", "-S", "-p", "", "/usr/bin/docker"]
        if password
        else ["sudo", "-n", "/usr/bin/docker"]
        if os.environ.get("PILOT_NODE_DOCKER_USE_SUDO") == "1"
        else ["docker"]
    )
    store = globals().get("_IMAGE_STORE")
    if store:
        image_store_info(store, store["owner_namespace"], prefix, password, expected=store["sha256"])
        prefix = [*prefix, "--host", "unix://" + store["root"] + "/engine.sock"]
    return prefix, password


def inspect(name):
    result = docker(["inspect", name], check=False)
    if result.returncode:
        if "no such" in result.stderr.casefold():
            return None
        raise ValueError("Docker identity unavailable")
    return json.loads(result.stdout)[0]


def sha(path, check_cancelled=None, *, max_bytes=None):
    h = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(4 * 1024**2), b""):
            size += len(chunk)
            if max_bytes is not None and size > max_bytes:
                raise AssetIntegrityError("File grew beyond its reviewed size")
            if check_cancelled and check_cancelled():
                raise InterruptedError("Model manifest cancelled or expired")
            h.update(chunk)
    if check_cancelled and check_cancelled():
        raise InterruptedError("Model manifest cancelled or expired")
    return h.hexdigest()


def model_file_signature(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def model_tree_snapshot(base, *, max_entries=None):
    """Capture names and identities without assuming the directory is immutable."""
    result = {}
    pending = [base]
    try:
        while pending:
            path = pending.pop()
            if path.is_symlink() or not path.resolve().is_relative_to(base):
                raise ValueError("Model symlink denied")
            info = path.stat()
            if not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)):
                raise ValueError("Model contains a non-regular file")
            result[path.relative_to(base).as_posix()] = model_file_signature(info)
            if stat.S_ISDIR(info.st_mode):
                # pathlib's recursive glob may silently skip unreadable
                # directories; a manifest must fail if traversal is incomplete.
                with os.scandir(path) as entries:
                    for entry in entries:
                        if max_entries is not None and len(result) + len(pending) >= max_entries:
                            raise ValueError("Tree exceeds its reviewed entry budget")
                        pending.append(Path(entry.path))
    except OSError as exc:
        raise ValueError("Model tree could not be completely inspected") from exc
    return result


def pipeline_weight_profile(base, config, files, manifest_digest):
    architectures = {"llama": "LlamaForCausalLM", "qwen2": "Qwen2ForCausalLM", "qwen3": "Qwen3ForCausalLM"}
    if (not isinstance(config, dict) or not isinstance(config.get("model_type"), str)
            or config.get("model_type") not in architectures
            or config.get("architectures") != [architectures[config["model_type"]]]
            or any(config.get(key) is not None for key in ("quantization_config", "text_config", "auto_map"))):
        return None
    layers, hidden, heads = (config.get(key) for key in ("num_hidden_layers", "hidden_size", "num_key_value_heads"))
    if not all(type(n) is int and n > 0 for n in (layers, hidden, heads)) or layers > 512:
        return None
    sizes = [[0] * (layers + 2) for _ in range(8)]
    names = set()
    header_bytes = 0
    def unique_pairs(pairs):
        items = dict(pairs)
        if len(items) != len(pairs):
            raise ValueError("Duplicate tensor header key")
        return items
    try:
        for entry in files:
            if not entry["path"].endswith(".safetensors"):
                continue
            path = base / entry["path"]
            before = path.lstat()
            if not stat.S_ISREG(before.st_mode) or before.st_size != entry["bytes"] or not path.resolve().is_relative_to(base):
                return None
            with path.open("rb") as stream:
                length = int.from_bytes(stream.read(8), "little")
                header_bytes += 8 + length
                if not 2 <= length <= min(8 * 1024**2, before.st_size - 8) or header_bytes > 32 * 1024**2:
                    return None
                entries = json.loads(stream.read(length), object_pairs_hook=unique_pairs)
            if not isinstance(entries, dict) or model_file_signature(before) != model_file_signature(path.lstat()):
                return None
            entries.pop("__metadata__", None)
            intervals = []
            for name, tensor in entries.items():
                if name in names or len(names) >= 100000 or type(tensor) is not dict or tensor.get("dtype") not in ("BF16", "F16"):
                    return None
                names.add(name)
                shape, offsets = tensor.get("shape"), tensor.get("data_offsets")
                if (not isinstance(shape, list) or not 1 <= len(shape) <= 4 or not all(type(n) is int and 0 < n <= 2**32 for n in shape)
                        or not isinstance(offsets, list) or len(offsets) != 2 or not all(type(n) is int for n in offsets)):
                    return None
                start, end = offsets
                size = 2 * math.prod(shape)
                if not 0 <= start < end <= before.st_size - 8 - length or end - start != size:
                    return None
                intervals.append((start, end))
                axis, kv = None, False
                if name == "model.embed_tokens.weight":
                    slot = 0
                elif name in ("model.norm.weight", "lm_head.weight"):
                    slot = layers + 1
                else:
                    match = re.fullmatch(r"model\.layers\.([0-9]{1,3})\.(.+)", name)
                    if not match or not 0 <= int(match[1]) < layers:
                        return None
                    slot = 1 + int(match[1])
                    field = match[2]
                    if re.fullmatch(r"(self_attn\.[qkv]_proj|mlp\.(up|gate)_proj)\.(weight|bias)", field):
                        axis = 0
                        kv = field.startswith(("self_attn.k_proj.", "self_attn.v_proj."))
                    elif field in ("self_attn.o_proj.weight", "mlp.down_proj.weight") and len(shape) == 2:
                        axis = 1
                for tp, row in enumerate(sizes, 1):
                    shards = min(tp, heads) if kv else tp
                    row[slot] += size // shards if axis is not None and shape[axis] % shards == 0 else size
            cursor = 0
            for start, end in sorted(intervals):
                if start != cursor:
                    return None
                cursor = end
            if cursor != before.st_size - 8 - length:
                return None
    except (OSError, ValueError, OverflowError, RecursionError):
        return None
    tied = config.get("tie_word_embeddings")
    if (type(tied) is not bool or not {"model.embed_tokens.weight", "model.norm.weight"} <= names
            or not tied and "lm_head.weight" not in names or not all(sizes[0])):
        return None
    required = ("self_attn.q_proj.weight", "self_attn.k_proj.weight", "self_attn.v_proj.weight", "self_attn.o_proj.weight",
                "mlp.up_proj.weight", "mlp.gate_proj.weight", "mlp.down_proj.weight", "input_layernorm.weight", "post_attention_layernorm.weight")
    if any(f"model.layers.{i}.{field}" not in names for i in range(layers) for field in required):
        return None
    profile = {"source": "dense_safetensors_v1", "manifest_sha256": manifest_digest, "config_sha256": digest(config),
               "weights_by_tp": sizes, "header_bytes": header_bytes, "tied_embeddings": tied}
    return {**profile, "sha256": digest(profile)}


def model_manifest(directory, *, max_bytes=None, check_cancelled=None, on_progress=None):
    base = Path(directory)
    if base.is_symlink() or not base.is_dir():
        raise ValueError("Model directory unavailable")
    base = base.resolve()
    initial = model_tree_snapshot(base)
    if max_bytes is not None and (type(max_bytes) is not int or max_bytes <= 0):
        raise ValueError("Model manifest size limit is invalid")
    total = sum(info[3] for info in initial.values() if stat.S_ISREG(info[2]))
    if max_bytes is not None and total > max_bytes:
        raise ValueError("Existing model exceeds the reviewed size limit")
    if check_cancelled and check_cancelled():
        raise InterruptedError("Model manifest cancelled or expired")
    files = []
    scanned = 0
    for p in sorted(base / name for name in initial if name != "."):
        if p.is_symlink() or not p.resolve().is_relative_to(base):
            raise ValueError("Model symlink denied")
        if p.is_dir():
            continue
        if not p.is_file():
            raise ValueError("Model contains a non-regular file")
        before = p.stat()
        if model_file_signature(before) != initial.get(p.relative_to(base).as_posix()):
            raise ValueError("Model changed while computing its manifest")
        hashed = sha(p, check_cancelled) if check_cancelled else sha(p)
        after = p.stat()
        if model_file_signature(before) != model_file_signature(after):
            raise ValueError("Model changed while computing its manifest")
        files.append({"path": p.relative_to(base).as_posix(), "bytes": after.st_size, "sha256": hashed})
        scanned += after.st_size
        if on_progress:
            on_progress(scanned, total)
    if not any(f["path"].endswith(".safetensors") for f in files):
        raise ValueError("Full safetensors weights missing")
    config = json.loads((base / "config.json").read_text())
    index = base / "model.safetensors.index.json"
    if index.is_file():
        shards = set(json.loads(index.read_text()).get("weight_map", {}).values())
        available = {f["path"] for f in files}
        if not shards or not shards.issubset(available):
            raise ValueError("Indexed model shards are missing")
    if not (base / "tokenizer.json").is_file() and not any(base.glob("*.model")):
        raise ValueError("Tokenizer missing")
    manifest_digest = digest(files)
    pipeline_weights = pipeline_weight_profile(base, config, files, manifest_digest)
    if model_tree_snapshot(base) != initial:
        raise ValueError("Model changed while computing its manifest")
    if check_cancelled and check_cancelled():
        raise InterruptedError("Model manifest cancelled or expired")
    return {
        "files": files,
        "digest": manifest_digest,
        "config": config,
        "bytes": sum(f["bytes"] for f in files),
        **({"pipeline_weights": pipeline_weights} if pipeline_weights else {}),
    }


def https_bytes(url):
    if urllib.parse.urlsplit(url).scheme != "https":
        raise ValueError("HTTPS source required")
    with urllib.request.urlopen(
        urllib.request.Request(url, headers={"User-Agent": "Pilot/0.8"}), timeout=30
    ) as response:
        data = response.read(16 * 1024**2 + 1)
    if len(data) > 16 * 1024**2:
        raise ValueError("Source metadata exceeds limit")
    return data


def https_json(url):
    return json.loads(https_bytes(url))


def model_source_retry(error, observed_at):
    if not isinstance(error, urllib.error.HTTPError) or error.code not in (429, 503):
        return None
    hint = {"http_status": error.code}
    header = (error.headers or {}).get("Retry-After", "").strip()
    if not header or len(header) > 128:
        return hint
    if re.fullmatch(r"[0-9]{1,12}", header):
        when = math.ceil(observed_at) + int(header)
    else:
        try:
            date = email.utils.parsedate_to_datetime(header)
            if date.tzinfo is None:
                return hint
            when = math.ceil(date.timestamp())
        except (TypeError, ValueError, OverflowError, OSError):
            return hint
    if 0 <= when <= 253402300799:
        hint["not_before_epoch"] = when
    return hint


def resolve_model(endpoint, repo, revision):
    if endpoint not in {"https://huggingface.co", "https://hf-mirror.com"} or not re.fullmatch(
        r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo
    ):
        raise ValueError("Invalid model hub")
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", revision):
        raise ValueError("Invalid revision")
    data = https_json(endpoint + "/api/models/" + repo + "/revision/" + revision + "?blobs=true")
    if not re.fullmatch(r"[a-f0-9]{40}", data.get("sha", "")):
        raise ValueError("Model revision unavailable")
    files = []
    for f in data.get("siblings", []):
        name = f["rfilename"]
        if Path(name).suffix not in SUFFIXES:
            continue
        if Path(name).is_absolute() or ".." in Path(name).parts:
            raise ValueError("Remote model path escape")
        size = f.get("size", f.get("lfs", {}).get("size"))
        expected = f.get("lfs", {}).get("sha256") or f.get("blobId")
        if (
            type(size) is not int
            or size < 0
            or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", expected or "")
        ):
            raise ValueError("File size/hash must be supplied by the fixed model revision")
        files.append({"path": name, "bytes": size, "hash": expected})
    config = data.get("config", {})
    config_file = next((f for f in files if f["path"] == "config.json"), None)
    if config_file:
        raw = https_bytes(endpoint + "/" + repo + "/resolve/" + data["sha"] + "/config.json")
        hashed = (
            hashlib.sha256(raw).hexdigest()
            if len(config_file["hash"]) == 64
            else hashlib.sha1(b"blob " + str(len(raw)).encode() + b"\0" + raw).hexdigest()
        )
        if hashed != config_file["hash"] or len(raw) != config_file["bytes"]:
            raise ValueError("Fixed model configuration hash mismatch")
        config = json.loads(raw)
    return {
        "revision": data["sha"],
        "files": files,
        "bytes": sum(f["bytes"] for f in files),
        "config": config,
    }


def alive(record):
    try:
        parts = Path("/proc/" + str(record["pid"]) + "/stat").read_text().rsplit(")", 1)[1].split()
        return (
            parts[0] != "Z" and parts[19] == record["start_ticks"] and record["boot_id"] == boot()
        )
    except (OSError, KeyError):
        return False


def journal(root, operation_id):
    if not re.fullmatch(r"[a-f0-9]{32}", operation_id):
        raise ValueError("Invalid operation")
    return path_in(root, "operations/" + operation_id + ".json")


def distributed_scope(root, value):
    if not isinstance(value, dict) or set(value) != {"run_id", "task_id", "executor_epoch", "scope_digest"}:
        raise ValueError("Invalid distributed run scope")
    for key in ("run_id", "task_id", "executor_epoch"):
        if not isinstance(value[key], str) or not re.fullmatch(r"[a-f0-9]{32}", value[key]):
            raise ValueError("Invalid distributed run identity")
    if not isinstance(value["scope_digest"], str) or not re.fullmatch(r"[a-f0-9]{64}", value["scope_digest"]):
        raise ValueError("Invalid distributed run digest")
    lease = json.loads((root / "pilot-executor.json").read_text())
    if lease.get("executor_epoch") != value["executor_epoch"]:
        raise ValueError("Executor epoch changed; original operation cannot be replayed")
    return value


def distributed_marker(root, scope):
    return path_in(root, "distributed-fences/" + scope["run_id"] + ".json")


def distributed_fenced(root, scope):
    marker = distributed_marker(root, scope)
    if not marker.exists():
        return False
    if not marker.is_file():
        raise ValueError("Distributed fence is not a regular file")
    if json.loads(marker.read_text()) != scope:
        raise ValueError("Distributed run identity conflicts with its fence")
    return True


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def fence_distributed(root, scope):
    scope = distributed_scope(root, scope)
    marker = distributed_marker(root, scope)
    if marker.parent.exists():
        if not marker.parent.is_dir():
            raise ValueError("Distributed fence directory is invalid")
    else:
        marker.parent.mkdir(mode=0o700)
        sync_directory(root)
    if not distributed_fenced(root, scope):
        atomic(marker, scope)
    # A previous attempt may have replaced the file but failed to sync its
    # directory. Even a repeated request must establish durable publication.
    sync_directory(marker.parent)
    # Fencing does not certify that a running operation has stopped or that
    # its container/network has been removed. A separate recovery check must.
    return {"fenced": True, "restored": False, "run_id": scope["run_id"], "task_id": scope["task_id"]}


def fenced_empty(root, scope):
    scope = distributed_scope(root, scope)
    if not distributed_fenced(root, scope):
        raise ValueError("Original distributed run has not been fenced")
    sync_directory(distributed_marker(root, scope).parent)
    # This provisional reconciliation only proves that this run never had a
    # submitted operation or task-owned resources. Any existing operation or
    # ambiguous record stays unknown; it does not stop Docker or claim cleanup.
    with path_in(root, "node-mutation.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"fenced": True, "restored": False, "run_id": scope["run_id"], "task_id": scope["task_id"]}
        for path in (root / "operations").glob("*.json") if (root / "operations").exists() else []:
            row = json.loads(path.read_text())
            previous_scope = row.get("request", {}).get("distributed_run")
            if previous_scope and previous_scope.get("run_id") == scope["run_id"]:
                if previous_scope != scope:
                    raise ValueError("Distributed run identity conflicts with operation")
                return {"fenced": True, "restored": False, "run_id": scope["run_id"], "task_id": scope["task_id"]}
        if state_path(root, scope["task_id"]).exists():
            return {"fenced": True, "restored": False, "run_id": scope["run_id"], "task_id": scope["task_id"]}
        for path in (root / "locks").glob("*.json") if (root / "locks").exists() else []:
            if json.loads(path.read_text()).get("task_id") == scope["task_id"]:
                return {"fenced": True, "restored": False, "run_id": scope["run_id"], "task_id": scope["task_id"]}
        return {"fenced": True, "restored": True, "run_id": scope["run_id"], "task_id": scope["task_id"]}


def recorded_process_state(record):
    """Return ended/alive/unknown without treating unreadable proc data as absence."""
    if (not isinstance(record, dict) or type(record.get("pid")) is not int or record["pid"] <= 0
            or not isinstance(record.get("start_ticks"), str) or not record["start_ticks"].isdigit()
            or record.get("boot_id") != boot()):
        return "unknown"
    try:
        fields = Path("/proc/" + str(record["pid"]) + "/stat").read_text().rsplit(")", 1)[1].split()
        if len(fields) <= 19:
            return "unknown"
        return "ended" if fields[19] != record["start_ticks"] or fields[0] == "Z" else "alive"
    except FileNotFoundError:
        return "ended"
    except (OSError, IndexError):
        return "unknown"


def fenced_settle(root, scope):
    """Experimental: settle only a completed, identified launch with no pending daemon call."""
    scope = distributed_scope(root, scope)
    if not distributed_fenced(root, scope):
        raise ValueError("Original distributed run has not been fenced")
    sync_directory(distributed_marker(root, scope).parent)
    receipt = {"fenced": True, "restored": False, "run_id": scope["run_id"], "task_id": scope["task_id"]}
    with path_in(root, "node-mutation.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return receipt
        matching = []
        for path in (root / "operations").glob("*.json") if (root / "operations").exists() else []:
            row = json.loads(path.read_text())
            previous = row.get("request", {}).get("distributed_run")
            if previous and previous.get("run_id") == scope["run_id"]:
                if previous != scope:
                    raise ValueError("Distributed run identity conflicts with operation")
                matching.append((path, row))
        if len(matching) != 1:
            return receipt
        operation_path, row = matching[0]
        request = row.get("request", {})
        operation_id = row.get("operation_id")
        if (not isinstance(operation_id, str) or not re.fullmatch(r"[a-f0-9]{32}", operation_id)
                or operation_path.stem != operation_id or row.get("request_digest") != digest(request)
                or row.get("status") != "completed" or recorded_process_state(row) != "ended"
                or request.get("action") != "launch" or request.get("task_id") != scope["task_id"]
                or request.get("machine_identity") != identity() or request.get("boot_id") != boot()):
            return receipt
        state = state_path(root, scope["task_id"])
        if not state.is_file():
            return receipt
        service = json.loads(state.read_text())
        labels = service.get("labels") or {}
        watcher = service.get("watchdog")
        if (labels.get("pilot.infra.task") != scope["task_id"] or labels.get("pilot.infra.launch") != operation_id
                or service.get("machine_identity") != identity() or service.get("boot_id") != boot()
                or not service.get("container_id") or not service.get("network_id")
                or recorded_process_state(watcher) == "unknown"):
            return receipt
        stop_service(root, scope["task_id"], expected_launch=operation_id)
    # The watchdog may be waiting on the mutation lock, so never wait for it
    # while holding that lock. Its launch binding prevents stopping a successor.
    until = time.monotonic() + 3
    while time.monotonic() < until and recorded_process_state(watcher) == "alive":
        time.sleep(.02)
    if recorded_process_state(watcher) != "ended":
        return receipt
    with path_in(root, "node-mutation.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return receipt
        current = json.loads(state.read_text()) if state.is_file() else None
        if (not current or current.get("labels") != labels or current.get("stopped") is not True
                or inspect(current["name"]) is not None or network_info(current["network"]) is not None):
            return receipt
        for path in (root / "locks").glob("*.json") if (root / "locks").exists() else []:
            if json.loads(path.read_text()).get("task_id") == scope["task_id"]:
                return receipt
        sync_directory(distributed_marker(root, scope).parent)
        receipt["restored"] = True
        return receipt


def cancelled(root, operation_id, deadline):
    scope = _ACTIVE_DISTRIBUTED.get(operation_id)
    return (
        time.time() >= deadline or path_in(root, "operations/" + operation_id + ".cancel").exists()
        or bool(scope and distributed_fenced(root, scope))
    )


def checked_asset_root(root, request):
    marker = root / "pilot-executor.json"
    config = json.loads(marker.read_text()) if marker.is_file() and not marker.is_symlink() else {}
    base = Path(config.get("asset_root", str(root / "assets")))
    if request.get("asset_root", str(base)) != str(base):
        raise ValueError("Resource root changed after operation approval")
    if not base.is_absolute() or ".." in base.parts or base == root or root.is_relative_to(base):
        raise ValueError("Invalid node resource root")
    for p in [base, *base.parents]:
        if p.is_symlink():
            raise ValueError("Node resource root cannot contain symbolic links")
    if base != root / "assets":
        owned = base / ".pilot-node-assets.json"
        if (
            owned.is_symlink()
            or not owned.is_file()
            or json.loads(owned.read_text()).get("owner_namespace") != config.get("owner_namespace")
        ):
            raise ValueError("Node resource root ownership differs")
    return base


class AssetUnavailable(ValueError):
    """The requested fixed asset is absent within the permitted acquisition scope."""


class AssetIntegrityError(ValueError):
    """Local content differs from its recorded immutable identity."""


class AssetInventoryUnavailable(ValueError):
    """The node could not establish whether the asset exists."""


def upstream_hasher(file):
    if len(file["hash"]) == 64:
        return hashlib.sha256()
    return hashlib.sha1(b"blob " + str(file["bytes"]).encode() + b"\0")


def cached_file_hash(path, file, check):
    if not path.is_file() or path.stat().st_size != file["bytes"]:
        return None
    upstream = upstream_hasher(file)
    sha256 = upstream if len(file["hash"]) == 64 else hashlib.sha256()
    with path.open("rb") as stream:
        for data in iter(lambda: stream.read(4 * 1024**2), b""):
            check()
            upstream.update(data)
            if sha256 is not upstream:
                sha256.update(data)
    return sha256.hexdigest() if upstream.hexdigest() == file["hash"] else None


def transfer_model_file(cache, file, url, path, partial, check, progress):
    size = file["bytes"]
    offset = partial.stat().st_size if partial.exists() else 0
    if offset > size:
        partial.unlink()
        raise AssetIntegrityError("Partial download exceeds frozen file size")
    upstream = upstream_hasher(file)
    sha256 = upstream if len(file["hash"]) == 64 else hashlib.sha256()

    def hash_chunk(chunk):
        upstream.update(chunk)
        if sha256 is not upstream:
            sha256.update(chunk)

    def hash_prefix():
        with partial.open("rb") as original:
            for chunk in iter(lambda: original.read(4 * 1024**2), b""):
                check()
                hash_chunk(chunk)

    received = 0
    if offset < size or not partial.exists():
        headers = {"User-Agent": "Pilot/0.8", "Accept-Encoding": "identity"}
        if offset:
            headers["Range"] = f"bytes={offset}-"
        check()
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=30) as response:
            status = getattr(response, "status", 200)
            if status == 206:
                if not offset or response.headers.get("Content-Range") != f"bytes {offset}-{size - 1}/{size}":
                    raise AssetIntegrityError("Upstream returned a different file range")
                hash_prefix()
            elif status == 200:
                offset = 0
            else:
                raise AssetUnavailable("Pinned model file could not be retrieved")
            check()
            with partial.open("ab" if offset else "wb") as stream:
                for chunk in iter(lambda: response.read(1024**2), b""):
                    check()
                    if offset + received + len(chunk) > size:
                        raise AssetIntegrityError("Download exceeds frozen file size")
                    if shutil.disk_usage(cache).free < 512 * 1024**2 + len(chunk):
                        raise ValueError("Node disk reserve exhausted")
                    stream.write(chunk)
                    hash_chunk(chunk)
                    received += len(chunk)
                    progress(offset + received)
        if offset + received < size:
            raise EOFError("Model transfer interrupted before the frozen file size")
    else:
        hash_prefix()
    check()
    if upstream.hexdigest() != file["hash"]:
        partial.unlink(missing_ok=True)
        raise AssetIntegrityError("Downloaded file hash mismatch")
    check()
    partial.replace(path)
    path.chmod(0o444)
    return sha256.hexdigest(), received, offset


def download_model(root, request, operation_id):
    max_bytes = request.get("max_bytes")
    if type(max_bytes) is not int or not MIN_ASSET_BYTES <= max_bytes <= MAX_ASSET_BYTES:
        raise ValueError("Model preparation requires a valid reviewed size limit (max_bytes)")
    source = request["source"]
    if source["kind"] == "existing":
        def progress(scanned, total):
            row = json.loads(journal(root, operation_id).read_text())
            row["progress"] = {"scanned_bytes": scanned, "expected_bytes": total}
            atomic(journal(root, operation_id), row)

        return {
            "path": source["location"],
            "manifest": model_manifest(source["location"], max_bytes=max_bytes,
                                       check_cancelled=lambda: cancelled(root, operation_id, request["deadline"]),
                                       on_progress=progress),
            "owned": False,
            "acquisition": "reused",
        }
    asset_root = checked_asset_root(root, request)
    origin = {k: source[k] for k in ("endpoint", "location", "revision")}
    cache = path_in(asset_root, "model-cache/" + digest(origin))
    metadata = path_in(cache, "source.json")
    allow_download = request.get("allow_download") is True

    def check():
        if cancelled(root, operation_id, request["deadline"]):
            raise InterruptedError("Model preparation cancelled/expired")

    check()
    if not metadata.exists() and not allow_download:
        raise AssetUnavailable("No verified source index on node; register an existing model path or approve download")
    cache.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Two execution roots can share the same owned asset root.
    with path_in(cache, "cache.lock").open("a") as lock:
        if fcntl is not None:
            while True:
                check()
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    time.sleep(0.2)
        if metadata.is_file():
            record = json.loads(metadata.read_text())
            manifest = record["manifest"]
            if record.get("source") != origin or record.get("digest") != digest(manifest):
                raise AssetIntegrityError("Cached model source index changed")
        else:
            if not allow_download:
                raise AssetUnavailable("Pinned model source index absent")
            manifest = resolve_model(origin["endpoint"], origin["location"], origin["revision"])
            record = {"source": origin, "manifest": manifest, "digest": digest(manifest)}
        files = manifest["files"]
        if (manifest["revision"] != origin["revision"] or not files
                or manifest["bytes"] != sum(f["bytes"] for f in files)
                or manifest["bytes"] > max_bytes
                or len({f["path"] for f in files}) != len(files)):
            raise ValueError("Model identity/size exceeds the reviewed scope")
        if not metadata.exists():
            atomic(metadata, record)
        legacy_id = record.get("legacy_asset_id", request["asset_id"])
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", legacy_id):
            raise AssetIntegrityError("Invalid legacy cache identity")
        legacy = path_in(asset_root, "models/" + legacy_id + "/" + origin["revision"])
        base = path_in(cache, "files")
        if not base.exists() and legacy.is_dir():
            layout = model_tree_snapshot(legacy)
            names = {name for name, info in layout.items() if stat.S_ISREG(info[2])}
            if names == {f["path"] for f in files}:
                base = legacy
        if "legacy_asset_id" in record and base != legacy:
            raise AssetIntegrityError("Previously verified legacy model changed")
        def inspect_model():
            return model_manifest(base, max_bytes=max_bytes,
                                  check_cancelled=lambda: cancelled(root, operation_id, request["deadline"]))

        def result(local, downloaded, acquisition):
            return {"path": str(base), "manifest": local, "owned": True, "source_revision": origin["revision"],
                    "acquisition": acquisition, "downloaded_bytes": downloaded}

        # The first successful preparation bound the upstream blobs to the complete
        # SHA-256 manifest. A local hit needs one fresh pass over the weights.
        if record.get("verified_digest") and all(path_in(base, f["path"]).is_file() for f in files):
            local = inspect_model()
            if local["digest"] != record["verified_digest"]:
                raise AssetIntegrityError("Cached model manifest changed")
            return result(local, 0, "reused")
        expected = {}
        missing = []
        for file in files:
            check()
            path = path_in(base, file["path"])
            if not path.exists():
                missing.append(file)
                continue
            hashed = cached_file_hash(path, file, check)
            if hashed is None:
                raise AssetIntegrityError("Cached model file hash mismatch")
            expected[file["path"]] = hashed
        required = sum(f["bytes"] for f in missing)
        partials = {f["path"]: path_in(cache, digest(f) + ".part") for f in missing}
        if missing:
            if not allow_download:
                raise AssetUnavailable("Pinned model files absent; downloading requires node approval")
            staged = sum(part.stat().st_size for part in partials.values() if part.is_file())
            remaining = required - staged
            if shutil.disk_usage(cache).free < remaining + 512 * 1024**2:
                raise ValueError("Node disk insufficient for missing model files")
            base.mkdir(parents=True, exist_ok=True, mode=0o755)
        downloaded = completed = resumed = 0
        def report_transfer(received):
            row = json.loads(journal(root, operation_id).read_text())
            row["progress"] = {"received_bytes": received, "downloaded_bytes": downloaded, "expected_bytes": required}
            atomic(journal(root, operation_id), row)

        last_report = time.monotonic()
        def progress(count):
            nonlocal last_report
            observed = time.monotonic()
            if observed - last_report >= 2:
                report_transfer(completed + count)
                last_report = observed

        if missing:
            report_transfer(0)
        for file in missing:
            check()
            path = path_in(base, file["path"])
            path.parent.mkdir(parents=True, exist_ok=True)
            url = (origin["endpoint"] + "/" + origin["location"] + "/resolve/" + origin["revision"]
                   + "/" + urllib.parse.quote(file["path"], safe="/"))
            hashed, received, offset = transfer_model_file(cache, file, url, path, partials[file["path"]], check, progress)
            expected[file["path"]] = hashed
            downloaded += received
            resumed += offset
            completed += file["bytes"]
            report_transfer(completed)
            last_report = time.monotonic()
        local = inspect_model()
        if {f["path"]: f["sha256"] for f in local["files"]} != expected:
            raise AssetIntegrityError("Model tree differs from fixed source manifest")
        if base == legacy:
            record["legacy_asset_id"] = legacy_id
        atomic(metadata, {**record, "verified_digest": local["digest"]})
        return {**result(local, downloaded, "downloaded" if missing else "reused"), "resumed_bytes": resumed}


def validate_image_python_path(path):
    """Allow an ordered set of fixed image directories, never task mounts."""
    if path is None:
        return None
    reserved = {"dev", "jit", "model", "pilot-driver", "pilot-packages", "proc", "runtime", "sys", "tmp"}
    if not isinstance(path, str) or len(path) > 240:
        raise ValueError("Python paths must be fixed image directories")
    paths = path.split(":")
    if (len(paths) > 4 or len(set(paths)) != len(paths)
            or any(not re.fullmatch(r"/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*", item)
                   or any(part in {".", ".."} for part in item.split("/"))
                   or item.split("/")[1] in reserved for item in paths)):
        raise ValueError("Python paths must be fixed image directories")
    return path


def require_extended_image_probe_resources(deadline, minimum_remaining=155):
    """Reserve headroom before the bounded CPU-only import/JIT check."""
    import math

    if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline - time.time() < minimum_remaining:
        raise ValueError(f"Extended image probe needs at least {minimum_remaining} seconds remaining")
    try:
        text = Path("/proc/meminfo").read_text()
        match = re.search(r"^MemAvailable:\s+(\d+)\s+kB\s*$", text, re.M)
        available = int(match.group(1)) * 1024 if match else 0
        cpus = len(os.sched_getaffinity(0))
    except (OSError, ValueError, AttributeError):
        raise ValueError("Extended image probe host capacity is unknown") from None
    if available < 6 * 1024**3 or cpus < 2:
        raise ValueError("Extended image probe needs 2 available CPU cores and 6 GiB host memory")


def package_bounds(material):
    limits = (material["max_bytes"], material.get("max_files", DEFAULT_PACKAGE_FILES),
              material.get("max_file_bytes", DEFAULT_PACKAGE_FILE_BYTES))
    caps = (MAX_PACKAGE_BYTES, MAX_PACKAGE_FILES, MAX_PACKAGE_FILE_BYTES)
    if any(type(value) is not int or not 0 < value <= caps[index] for index, value in enumerate(limits)):
        raise ValueError("Invalid runtime package budgets")
    return limits


def package_entries(material):
    names = material.get("entries")
    if (not isinstance(names, list) or not 1 <= len(names) <= MAX_PACKAGE_ENTRIES or
            any(not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.+-]{0,149}", name) for name in names)
            or len(set(names)) != len(names)):
        raise ValueError("Invalid runtime package allowlist")
    return names


def package_preview_seconds(material):
    cap, files, file_bytes = package_bounds(material)
    return 600 if (cap > 512 * 1024**2 or files > DEFAULT_PACKAGE_FILES
                   or file_bytes > DEFAULT_PACKAGE_FILE_BYTES or len(material["entries"]) > 256) else 180


def package_manifest(directory, *, max_bytes=MAX_PACKAGE_BYTES, max_files=MAX_PACKAGE_FILES,
                     max_file_bytes=MAX_PACKAGE_FILE_BYTES, allowed_entries=None, check_cancelled=None):
    tree_limit = max(30_000, 2 * max_files)
    snapshot = model_tree_snapshot(directory, max_entries=tree_limit)
    if allowed_entries is not None:
        selected = set(allowed_entries)
        if any(name != "." and name.split("/", 1)[0] not in selected for name in snapshot):
            raise AssetIntegrityError("Runtime package cache contains an unselected entry")
    files = {name: sig for name, sig in snapshot.items() if stat.S_ISREG(sig[2])}
    if (not files or len(files) > max_files or sum(value[3] for value in files.values()) > max_bytes
            or any(value[3] > max_file_bytes for value in files.values())):
        raise AssetIntegrityError("Runtime package tree exceeds its reviewed budget or is empty")
    rows = []
    for name, signature in sorted(files.items()):
        hashed = sha(directory / name, check_cancelled, max_bytes=signature[3])
        rows.append({"path": name, "bytes": signature[3], "sha256": hashed})
    if model_tree_snapshot(directory, max_entries=tree_limit) != snapshot:
        raise AssetIntegrityError("Runtime package tree is empty or changed")
    encoded = json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest(), sum(row["bytes"] for row in rows)


def copy_package_archive(container, location, output, limit, timeout):
    """Read a Docker archive without running a process in the source container."""
    prefix, password = docker_access()
    with subprocess.Popen([*prefix, "cp", container + ":" + location, "-"], stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, stdin=subprocess.PIPE if password else subprocess.DEVNULL,
                          env=docker_environment()) as process:
        timer = threading.Timer(timeout, process.kill)
        timer.start()
        try:
            if password:
                process.stdin.write((password + "\n").encode())
                process.stdin.close()
            for block in iter(lambda: process.stdout.read(1024**2), b""):
                if output.tell() + len(block) > limit:
                    raise ValueError("Runtime package archive exceeds the reviewed budget")
                output.write(block)
            if process.wait() != 0:
                raise ValueError("Runtime package archive unavailable")
        finally:
            if process.poll() is None:
                process.kill()
            timer.cancel()
            timer.join()
    output.seek(0)


def unpack_package(archive, entry, directory, budget, records=None, check_cancelled=None):
    metadata = {"METADATA", "WHEEL", "entry_points.txt", "top_level.txt"}
    with tarfile.open(fileobj=archive, mode="r:") as bundle:
        for member in bundle:
            if check_cancelled and check_cancelled():
                raise InterruptedError("Runtime package preparation expired")
            if budget["members"] <= 0:
                raise AssetIntegrityError("Runtime package archive exceeds the member budget")
            budget["members"] -= 1
            relative = Path(member.name)
            if (not relative.parts or relative.parts[0] != entry or ".." in relative.parts
                    or "\\" in member.name or relative.is_absolute()):
                raise AssetIntegrityError("Unexpected runtime package archive path")
            if member.isdir() or "__pycache__" in relative.parts:
                continue
            if records is not None and entry.endswith(".dist-info") and relative.as_posix() == entry + "/RECORD":
                if not member.isfile() or not 0 <= member.size <= min(budget["record_input"], 4 * 1024**2):
                    raise AssetIntegrityError("Invalid wheel file list or size")
                with bundle.extractfile(member) as source, (records / entry).open("xb") as target:
                    shutil.copyfileobj(source, target)
                budget["record_input"] -= member.size
                continue
            if entry.endswith(".dist-info") and relative.as_posix() not in {entry + "/" + m for m in metadata}:
                continue
            if (not member.isfile() or member.size > min(budget["bytes"], budget["file_bytes"])
                    or member.size < 0 or budget["files"] <= 0):
                raise AssetIntegrityError("Invalid runtime package entry or size")
            path = directory / relative
            path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
            with bundle.extractfile(member) as source, path.open("xb") as target:
                shutil.copyfileobj(source, target)
            path.chmod(0o444)
            budget["bytes"] -= member.size
            budget["files"] -= 1


def write_wheel_records(staged, records, budget):
    # Installed distributions may omit per-file hashes. The reviewed Pilot
    # manifest hashes the final bytes of every file, including these indexes.
    files = {name: info[3] for name, info in model_tree_snapshot(staged).items() if stat.S_ISREG(info[2])}
    for raw in records.iterdir():
        names = set()
        with raw.open(encoding="utf-8", newline="") as stream:
            for row in csv.reader(stream, strict=True):
                if len(row) != 3:
                    raise AssetIntegrityError("Invalid installed wheel file list")
                if row[0] in files and row[0].isprintable():
                    names.add(row[0])
        relative = raw.name + "/RECORD"
        out = io.StringIO(newline="")
        writer = csv.writer(out, lineterminator="\n")
        writer.writerows((name, "", files[name]) for name in sorted(names))
        writer.writerow((relative, "", ""))
        data = out.getvalue().encode("utf-8")
        if len(data) > min(budget["bytes"], budget["file_bytes"]) or budget["files"] <= 0:
            raise AssetIntegrityError("Generated wheel file list exceeds the reviewed budget")
        path = staged / relative
        path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
        with path.open("xb") as target:
            target.write(data)
        path.chmod(0o444)
        budget["bytes"] -= len(data)
        budget["files"] -= 1


def prepare_packages(root, material, image_id, deadline, *, preview=False, stop=None):
    signature = None if preview else material["manifest_sha256"]
    entries = package_entries(material)
    cap, file_limit, member_bytes = package_bounds(material)
    bounds = {"max_bytes": cap, "max_files": file_limit, "max_file_bytes": member_bytes, "allowed_entries":entries}
    next_stop_check = 0
    def expired():
        nonlocal next_stop_check
        if time.time() >= deadline:
            return True
        now = time.monotonic()
        if stop and now >= next_stop_check:
            next_stop_check = now + 0.25
            return stop()
        return False
    include_records = material.get("include_wheel_records", False)
    if ((not preview and not re.fullmatch(r"[a-f0-9]{64}", signature)) or material["image_id"] != image_id
            or not re.fullmatch(r"[a-f0-9]{64}", material["container_id"])
            or not re.fullmatch(r"/(?:\.?[A-Za-z0-9_-][A-Za-z0-9_.-]*/)+(?:site|dist)-packages", material["site_packages"])
            or type(include_records) is not bool):
        raise ValueError("Invalid reviewed runtime package source")
    target = None if preview else path_in(root, "runtime-packages/" + signature)
    if preview or not target.exists():
        origin = inspect(material["container_id"])
        if not origin or origin["Id"] != material["container_id"] or origin["Image"] != image_id:
            raise AssetIntegrityError("Runtime package source container or base image changed")
        site = Path(material["site_packages"])
        for m in origin.get("Mounts") or []:
            mount = Path(m["Destination"])
            if any((site / entry).is_relative_to(mount) or mount.is_relative_to(site / entry) for entry in entries):
                raise ValueError("Runtime packages must belong to the container filesystem")
        if shutil.disk_usage(root).free < 3 * cap + 128 * 1024**2:
            raise ValueError("Insufficient disk space for runtime package staging")
        if target:
            target.parent.mkdir(mode=0o700, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=target.parent if target else root) as temporary:
            staged = Path(temporary) / "files"
            staged.mkdir(mode=0o755)
            budget = {"bytes": cap, "files": file_limit, "file_bytes": member_bytes,
                      "members": max(30_000, 4 * file_limit)}
            archive_bytes = 2 * cap + 32 * 1024**2
            records = None
            if include_records:
                records = Path(temporary) / "records"
                records.mkdir(mode=0o700)
                budget["record_input"] = 32 * 1024**2
            for entry in entries:
                remaining = deadline - time.time()
                if remaining <= 0 or (stop and stop()):
                    raise InterruptedError("Runtime package preparation expired")
                with tempfile.TemporaryFile(dir=temporary) as archive:
                    copy_package_archive(origin["Id"], str(site / entry), archive,
                                         archive_bytes, min(120 if cap > 512 * 1024**2 else 30, remaining))
                    archive.seek(0, os.SEEK_END)
                    archive_bytes -= archive.tell()
                    archive.seek(0)
                    unpack_package(archive, entry, staged, budget, records, expired)
            if records is not None:
                write_wheel_records(staged, records, budget)
            calculated, size = package_manifest(staged, **bounds, check_cancelled=expired)
            if time.time() >= deadline or (stop and stop()):
                raise InterruptedError("Runtime package preparation expired")
            if preview:
                return {"manifest_sha256": calculated, "bytes": size, "files": file_limit - budget["files"]}
            if calculated != signature:
                raise AssetIntegrityError("Runtime package manifest differs from approval")
            staged.replace(target)
    calculated, size = package_manifest(target, **bounds, check_cancelled=expired)
    if calculated != signature or size > cap:
        raise AssetIntegrityError("Cached runtime packages differ from approval")
    return target


def local_image(reference):
    lookup = docker(["image", "inspect", reference], check=False)
    if lookup.returncode == 0:
        return json.loads(lookup.stdout)[0]
    missing = r"(?:error(?: response from daemon)?:\s*)?no such (?:image|object):\s*"
    if re.fullmatch(missing + re.escape(reference), lookup.stderr.strip(), re.I):
        return None
    raise AssetInventoryUnavailable("Local Docker image inventory unavailable")


def release_owned_images(rows):
    if not _IMAGE_STORE:
        return []
    plans = {}
    for row in rows:
        plan = row.get("owned_image_plan")
        if not plan:
            if row.get("pull_started"):
                raise ValueError("Image pull lacks original storage ownership")
            continue
        if (row.get("pull_completed") is not True or plan.get("store_sha256") != _IMAGE_STORE["sha256"]
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", str(plan.get("digest")))
                or (row.get("request", {}).get("source") or {}).get("location") != plan.get("source")
                or not re.fullmatch(r"[A-Za-z0-9./:_-]+@sha256:[a-f0-9]{64}", str(plan.get("source")))):
            raise ValueError("Image pull lacks a settled fixed-digest receipt")
        plans[plan["digest"]] = plan["source"]
    targets = []
    for image_id, source in plans.items():
        image = local_image(image_id)
        if image is None:
            if local_image(source) is not None:
                raise ValueError("Dedicated registry reference now selects another image")
            continue
        refs = {normalized_reference(v) for v in image.get("RepoDigests") or []}
        if (image.get("Id") != image_id or refs != {normalized_reference(source)} or image.get("RepoTags")
                or docker(["ps", "-aq", "--no-trunc", "--filter", "ancestor=" + image_id]).stdout.strip()):
            raise ValueError("Dedicated image still has other container or registry references")
        targets.append(image_id)
    for image_id in targets:
        docker(["image", "rm", "--no-prune", image_id])
        if local_image(image_id) is not None:
            raise ValueError("Dedicated image removal was not confirmed")
    return targets


def normalized_reference(value):
    value = value.removeprefix("docker.io/").removeprefix("registry-1.docker.io/")
    return value if "/" in value else "library/" + value


def image_asset(root, request, operation_id):
    source = request["source"]
    store_digest = (_IMAGE_STORE or {}).get("sha256")
    if request.get("image_store_sha256") != store_digest:
        raise ValueError("Image preparation requires the original dedicated storage")
    python_path = validate_image_python_path(request.get("probe_python_path"))
    probe_profile = request.get("probe_profile", "standard")
    if probe_profile not in {"standard", "sglang_pd", "sglang_ngram", "vllm_parallel"}:
        raise ValueError("Unsupported image probe profile")
    model_target = request.get("probe_model")
    if model_target is not None:
        arches = model_target.get("architectures") if isinstance(model_target, dict) else None
        if (probe_profile != "sglang_pd" or not isinstance(arches, list) or not 1 <= len(arches) <= 8
                or any(not isinstance(name, str) or not re.fullmatch("[A-Za-z][A-Za-z0-9_]{0,119}", name)
                       for name in arches) or len(set(arches)) != len(arches)
                or not re.fullmatch("[a-f0-9]{64}", str(model_target.get("manifest_digest")))):
            raise ValueError("Invalid image probe model")
    gpu = request.get("probe_gpu")
    if gpu is not None and (not isinstance(gpu, dict) or type(gpu.get("id")) is not int
                            or not 0 <= gpu["id"] <= 127 or probe_profile != "sglang_pd"
                            or request.get("allow_download") is not False):
        raise ValueError("Device probe needs a local-only PD image and one reviewed GPU")
    if probe_profile in {"sglang_pd", "sglang_ngram", "vllm_parallel"}:
        require_extended_image_probe_resources(request.get("deadline"))
    existing = source["kind"] == "existing"
    image = local_image(source["location"])
    pulled = image is None
    if pulled:
        if existing:
            raise AssetUnavailable("Registered image ID absent on this node")
        if request.get("allow_download") is not True:
            raise AssetUnavailable("Pinned image absent; downloading requires node approval")
        manifest = json.loads(
            docker(["manifest", "inspect", source["location"]], timeout=45).stdout
        )
        if manifest.get("manifests"):
            import platform

            architecture = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine())
            descriptor = next(
                (
                    d
                    for d in manifest["manifests"]
                    if d.get("platform", {}).get("architecture") == architecture
                    and d.get("platform", {}).get("os") == "linux"
                ),
                None,
            )
            if not descriptor:
                raise ValueError("OCI image has no matching Linux architecture")
            manifest = json.loads(
                docker(
                    [
                        "manifest",
                        "inspect",
                        source["location"].split("@")[0] + "@" + descriptor["digest"],
                    ],
                    timeout=45,
                ).stdout
            )
        layers = manifest.get("layers", [])
        if (not isinstance(layers, list) or not layers
                or any(not isinstance(layer, dict) or type(layer.get("size")) is not int
                       or layer["size"] < 0 for layer in layers)
                or sum(layer["size"] for layer in layers) > request["max_bytes"]):
            raise ValueError("OCI transfer size unknown or exceeds reviewed budget")
        storage = Path(docker(["info", "--format", "{{.DockerRootDir}}"]).stdout.strip())
        available = shutil.disk_usage(storage).free
        if available < request["max_bytes"] + 1024**3:
            raise ValueError("Docker storage lacks reviewed image budget plus reserve")
        log = path_in(root, "operations/" + operation_id + ".pull.log")
        row = json.loads(journal(root, operation_id).read_text())
        if store_digest:
            config_id = (manifest.get("config") or {}).get("digest")
            if not re.fullmatch(r"sha256:[0-9a-f]{64}", str(config_id)) or local_image(config_id) is not None:
                raise ValueError("Dedicated pull requires an absent image configuration with a fixed digest")
            row["owned_image_plan"] = {"store_sha256": store_digest, "digest": config_id, "source": source["location"]}
        row["pull_started"] = True
        atomic(journal(root, operation_id), row)
        with log.open("wb") as stream:
            prefix, password = docker_access()
            process = subprocess.Popen(
                [*prefix, "pull", source["location"]],
                stdout=stream,
                stderr=stream,
                stdin=subprocess.PIPE if password else subprocess.DEVNULL,
                env=docker_environment(),
            )
            if password:
                process.stdin.write((password + "\n").encode())
                process.stdin.close()
            while process.poll() is None:
                free = shutil.disk_usage(storage).free
                if (
                    cancelled(root, operation_id, request["deadline"])
                    or free < 1024**3
                    or available - free > request["max_bytes"]
                ):
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=10)
                    raise ValueError(
                        "Pull interrupted; reconcile Docker daemon effects before another download"
                    )
                time.sleep(0.2)
            if process.returncode:
                raise ValueError("Fixed OCI pull failed")
        row = json.loads(journal(root, operation_id).read_text())
        row["pull_completed"] = True
        atomic(journal(root, operation_id), row)
        image = local_image(source["location"])
        if image is None:
            raise AssetUnavailable("Pulled image absent from node inventory")
        if store_digest and image["Id"] != row["owned_image_plan"]["digest"]:
            raise AssetIntegrityError("Dedicated pull differs from reviewed image config")
    if image["Size"] > request["max_bytes"]:
        raise ValueError(
            "Image exceeds reviewed storage limit; inspect retained pull before cleanup"
        )
    if existing and image["Id"] != source["location"]:
        raise ValueError("Existing image ID changed")

    if not existing and normalized_reference(source["location"]) not in [
        normalized_reference(v) for v in image.get("RepoDigests") or []
    ]:
        raise AssetIntegrityError("OCI manifest not confirmed on node")
    material = request.get("runtime_packages")
    package_args = []
    runtime_path = python_path
    if material:
        folder = prepare_packages(root, material, image["Id"], request["deadline"],
                                  stop=lambda: cancelled(root, operation_id, request["deadline"]))
        package_args = ["--mount", "type=bind,src=" + str(folder) + ",dst=/pilot-packages,readonly"]
        runtime_path = "/pilot-packages" + (":" + python_path if python_path else "")
    probe_name = "pilot-image-check-" + operation_id[:16]
    row = json.loads(journal(root, operation_id).read_text())
    row["probe_name"] = probe_name
    atomic(journal(root, operation_id), row)
    code = IMAGE_PROBE
    if python_path:
        # Probe each immutable, non-symlink directory in the runtime order.
        code = ("import pathlib\nfor item in " + repr(python_path.split(":")) + ":\n"
                " p=pathlib.Path(item)\n"
                " assert p.is_dir() and p.resolve()==p, 'Image Python path unavailable or symbolic'\n" + code)
    extended = probe_profile in {"sglang_pd", "sglang_ngram", "vllm_parallel"}
    if extended:
        # Pulling may have consumed part of the approved deadline.
        if material:
            require_extended_image_probe_resources(request.get("deadline"), 425)
        else:
            require_extended_image_probe_resources(request.get("deadline"))
    device_args = ["-e", "MUSA_VISIBLE_DEVICES=-1"]
    probe_command = ["-c", code]
    if gpu is not None:
        index = gpu["id"]
        free, busy = musa_capacity()
        if index in busy or free.get(index, 0) < 512 or path_in(root, f"locks/musa-{index}.json").exists():
            raise ValueError("Reviewed GPU is occupied, reserved or unavailable")
        bindings = musa_device_bindings([index], gpu["device_templates"], gpu["shared_devices"])
        device_args = ["-e", "MUSA_VISIBLE_DEVICES=" + ",".join(bindings["visible_ids"])]
        for group in bindings["groups"]:
            device_args += ["--group-add", str(group)]
        for device in bindings["devices"]:
            device_args += ["--device", device + ":" + device + ":rw"]
        # Device initialization and a tiny computation must succeed inside the
        # same sandbox and visibility scope as the subsequent CLI checks.
        code = ("import torch,torch_musa\n"
                "assert torch.musa.device_count()==1, 'Expected one visible MUSA device'\n"
                "assert torch.ones(1, device='musa:0').cpu().item()==1\n" + code)
        probe_deadline = min(request["deadline"], time.time() + (420 if material else 150))
        probe_command = ["-c", LEASE_SUPERVISOR, str(probe_deadline), "python3", "-B", "-c", code]
    environment = docker(
        [
            "run",
            "--pull",
            "never",
            "--rm",
            "--name",
            probe_name,
            "--label",
            "pilot.asset.operation=" + operation_id,
            "--runtime",
            "runc",
            "--network",
            "none",
            "--read-only",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "--user",
            "65534:65534",
            "--memory",
            "4g" if extended else "512m",
            "--memory-swap",
            "4g" if extended else "512m",
            "--cpus",
            "2" if extended else "1",
            "--pids-limit",
            "128" if extended else "32",
            "--tmpfs",
            "/tmp:rw,nosuid,nodev,size=64m" if extended else "/tmp:rw,nosuid,nodev,size=16m",
            *(["--tmpfs", "/jit:rw,nosuid,nodev,exec,size=" + ("2g" if material else "1g") + ",mode=1777"] if extended else []),
            "-e",
            "HOME=/jit" if extended else "HOME=/tmp",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-e",
            "OMP_NUM_THREADS=1",
            "-e",
            "OPENBLAS_NUM_THREADS=1",
            "-e",
            "MKL_NUM_THREADS=1",
            "-e",
            "CUDA_VISIBLE_DEVICES=",
            *device_args,
            "-e",
            "PILOT_IMAGE_PROBE_PROFILE=" + probe_profile,
            "-e", "PILOT_PD_MODEL_ARCHITECTURES=" + json.dumps(arches if model_target else [], separators=(",", ":")),
            "-e", "PILOT_PROBE_IMAGE_ROOTS=" + json.dumps(python_path.split(":") if python_path else []),
            "-e", "PILOT_PROBE_PACKAGE_MOUNT=" + ("1" if material else "0"),
            *(["-e", "PILOT_PD_COLD_IMPORT=1"] if material and extended else []),
            *package_args,
            *(["-e", "MAX_JOBS=2",
               "-e", "TMPDIR=/jit", "-e", "XDG_CACHE_HOME=/jit/cache",
               "-e", "TORCH_EXTENSIONS_DIR=/jit/torch_extensions",
               "-e", "TORCHINDUCTOR_CACHE_DIR=/jit/inductor", "-e", "TRITON_CACHE_DIR=/jit/triton"]
              if extended else []),
            *(["-e", "PYTHONPATH=" + runtime_path] if runtime_path else []),
            "--entrypoint",
            "python3",
            image["Id"],
            *probe_command,
        ],
        timeout=(420 if material else 150) if extended else 45,
    )
    facts = json.loads(environment.stdout)
    diagnostic = (facts.get("cli_diagnostics") or {}).get("sglang_model_class_import", {})
    if isinstance(diagnostic, dict) and "loaded_kernel" in diagnostic and not checked_loaded_kernel(
            diagnostic["loaded_kernel"], package_mount=bool(material)):
        del diagnostic["loaded_kernel"]
    facts["python_path"] = python_path
    facts["probe_profile"] = probe_profile
    if model_target:
        facts["probe_model"] = {"manifest_digest": model_target["manifest_digest"], "architectures": arches}
    if gpu is not None:
        if inspect(probe_name):
            raise ValueError("Device probe container still present")
        facts["probe_accelerator"] = "musa"
    if material:
        facts["runtime_packages_sha256"] = material["manifest_sha256"]
    return {
        "digest": image["Id"],
        "repository_digests": image.get("RepoDigests", []),
        "architecture": image["Architecture"],
        "bytes": image["Size"],
        "owned": pulled,
        **({"image_store_sha256": store_digest} if store_digest else {}),
        "acquisition": "downloaded" if pulled else "reused",
        "runtime_fingerprint": image_runtime_fingerprint(image),
        "environment": facts,
        **({"probe_gpu_id": gpu["id"]} if gpu is not None else {}),
    }


def state_path(root, task_id):
    if not re.fullmatch(r"[a-f0-9]{32}", task_id):
        raise ValueError("Invalid task")
    return path_in(root, "services/" + task_id + ".json")


def launch_labels(root, task_id, candidate_digest, operation_id):
    return {
        "pilot.node.root": digest(str(root)),
        "pilot.infra.task": task_id,
        "pilot.infra.candidate": candidate_digest,
        "pilot.infra.launch": operation_id,
    }


def cpu_ids(value):
    result = set()
    if not isinstance(value, str) or len(value) > 65536 or not value:
        raise ValueError("Unknown Linux CPU list")
    for part in value.strip().split(","):
        match = re.fullmatch(r"([0-9]{1,4})(?:-([0-9]{1,4}))?", part)
        if not match:
            raise ValueError("Invalid Linux CPU list")
        start, end = int(match[1]), int(match[2] or match[1])
        if not 0 <= start <= end < 8192:
            raise ValueError("Unsupported Linux CPU range")
        result.update(range(start, end + 1))
    return sorted(result)


def cpu_ranges(values):
    parts = []
    for number in sorted(set(values)):
        if parts and number == parts[-1][1] + 1:
            parts[-1][1] = number
        else:
            parts.append([number, number])
    return ",".join(str(a) if a == b else f"{a}-{b}" for a, b in parts)


def startup_text(path):
    try:
        if path.is_symlink():
            return None
        with path.open("rb") as stream:
            raw = stream.read(4097)
        if len(raw) <= 4096:
            return raw.decode("ascii", errors="replace").strip()
    except OSError:
        pass
    return None


def init_cgroup(proc, cgroups, pid, container_id):
    process = proc / str(pid)
    status = startup_text(process / "stat") or ""
    fields = status.rpartition(")")[2].split()
    if (not status.startswith(f"{pid} (") or len(fields) < 20 or fields[0] in {"Z", "X", "x"}
            or not re.fullmatch(r"[0-9]{1,20}", fields[19])):
        return None
    rows = (startup_text(process / "cgroup") or "").splitlines()
    paths = [row[3:] for row in rows if row.startswith("0::")]
    if len(paths) != 1 or not paths[0].startswith("/") or "\\" in paths[0]:
        return None
    parts = paths[0][1:].split("/")
    if any(part in {"", ".", ".."} for part in parts) or parts[-1] not in {container_id, f"docker-{container_id}.scope"}:
        return None
    leaf = cgroups.joinpath(*parts)
    try:
        base = cgroups.resolve(strict=True)
        resolved = leaf.resolve(strict=True)
        if not (base / "cgroup.controllers").is_file() or not resolved.is_relative_to(base) or resolved != base.joinpath(*parts):
            return None
        info = leaf.stat()
        if stat.S_ISDIR(info.st_mode) and info.st_ino:
            return leaf, {"path": paths[0], "device": info.st_dev, "inode": info.st_ino, "init_start_ticks": int(fields[19])}
    except (OSError, RuntimeError):
        pass
    return None


def cgroup_counter(path):
    text = startup_text(path)
    if not text:
        return None
    if ".events" in path.name:
        counts = {}
        for line in text.splitlines():
            fields = line.split()
            if (len(fields) != 2 or not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", fields[0])
                    or not re.fullmatch(r"[0-9]{1,20}", fields[1]) or fields[0] in counts or len(counts) >= 24):
                return None
            counts[fields[0]] = int(fields[1])
        return counts
    if path.name == "pids.max" and text == "max":
        return text
    return int(text) if re.fullmatch(r"[0-9]{1,20}", text) else None


def cpu_set_args(limits):
    selected = limits.get("cpu_ids")
    if selected is None:
        return []
    if (not isinstance(selected, list) or not 1 <= len(selected) <= min(256, limits["cpu_cores"])
            or any(type(cpu) is not int or not 0 <= cpu < 8192 for cpu in selected)
            or selected != sorted(set(selected))):
        raise ValueError("Invalid reviewed CPU set")
    if not hasattr(os, "sched_getaffinity") or not set(selected) <= os.sched_getaffinity(0):
        raise ValueError("Reviewed CPU set is unavailable on this node")
    return ["--cpuset-cpus", cpu_ranges(selected)]


def docker_parent_path(parent):
    import re

    if not isinstance(parent, str) or not 1 <= len(parent) <= 1024:
        raise ValueError("invalid_docker_cgroup_parent")
    if parent.startswith("/"):
        parts = parent[1:].split("/") if parent != "/" else []
        if len(parts) <= 32 and all(re.fullmatch(r"[a-zA-Z0-9_@:+.-]{1,255}", p) and p not in {".", ".."} for p in parts):
            return parent
    elif parent == "-.slice":
        return "/"
    elif len(parent) <= 255 and re.fullmatch(r"[A-Za-z0-9_@.:]+(?:-[A-Za-z0-9_@.:]+)*\.slice", parent):
        parts = parent[:-6].split("-")
        if len(parts) <= 32:
            return "/" + "/".join("-".join(parts[:i]) + ".slice" for i in range(1, len(parts) + 1))
    raise ValueError("invalid_docker_cgroup_parent")


def deployment_pid_parent(target):
    if "docker_parent" in target:
        parent = target["docker_parent"]
        docker_parent_path(parent)
        return parent
    path = pid_ancestor_paths(target)[0]
    if target["cgroup_path"].endswith(".scope"):
        parent = path.rsplit("/", 1)[-1] or "-.slice"
        if docker_parent_path(parent) != path:
            raise ValueError("unverified_docker_cgroup_parent")
        return parent
    return path


def pid_ancestor_paths(target):
    import re

    if isinstance(target, dict) and set(target) == {"docker_parent", "machine_identity", "boot_id", "cgroup_device"}:
        path = docker_parent_path(target["docker_parent"])
        if (not isinstance(target["machine_identity"], str) or not re.fullmatch(r"[0-9a-f]{64}", target["machine_identity"])
                or not isinstance(target["boot_id"], str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", target["boot_id"])
                or type(target["cgroup_device"]) is not int or not 0 < target["cgroup_device"] < 2**64):
            raise ValueError("invalid_pid_target")
        parts = path[1:].split("/") if path != "/" else []
        return ["/" + "/".join(parts[:i]) for i in reversed(range(len(parts) + 1))]
    fields = {"task_id", "job_id", "failure_log_sha256", "container_id", "cgroup_path",
              "cgroup_device", "machine_identity", "boot_id"}
    if not isinstance(target, dict) or set(target) != fields:
        raise ValueError("invalid_pid_target")
    for key, length in (("task_id", 32), ("job_id", 32), ("failure_log_sha256", 64),
                        ("container_id", 64), ("machine_identity", 64)):
        if not isinstance(target[key], str) or not re.fullmatch(f"[0-9a-f]{{{length}}}", target[key]):
            raise ValueError("invalid_pid_target")
    device, boot, path = (target[key] for key in ("cgroup_device", "boot_id", "cgroup_path"))
    if (type(device) is not int or not 0 < device < 2**64 or not isinstance(boot, str)
            or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", boot)
            or not isinstance(path, str) or len(path) > 4096 or not path.startswith("/")):
        raise ValueError("invalid_pid_target")
    parts = path[1:].split("/")
    container = target["container_id"]
    if (len(parts) > 64 or parts[-1] not in (container, f"docker-{container}.scope")
            or any(part in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9_@.:+=-]{1,255}", part) for part in parts)):
        raise ValueError("invalid_pid_target")
    return ["/" + "/".join(parts[:index]) for index in reversed(range(len(parts)))]


def available_pid_slots(snapshot, target):
    def count(value, minimum=0):
        return type(value) is int and minimum <= value < 2**64

    paths = pid_ancestor_paths(target)
    if (snapshot["status"] != "observed" or type(snapshot["schema_version"]) is not int or snapshot["schema_version"] != 1
            or pid_ancestor_paths(snapshot["target"]) != paths or snapshot["target"] != target
            or snapshot["pids_enabled_for_children"] is not True):
        raise ValueError("invalid_pid_observation")
    host, mount, ancestors = (snapshot[key] for key in ("host", "cgroup_mount", "ancestors"))
    if (host["machine_identity"] != target["machine_identity"] or host["boot_id"] != target["boot_id"]
            or host["pid_namespace"] != "pid:[4026531836]" or host["cgroup_namespace"] != "cgroup:[4026531835]"
            or mount != {"root": "/", "mountpoint": "/sys/fs/cgroup", "filesystem": "cgroup2", "device": target["cgroup_device"]}
            or not count(mount["device"], 1) or not isinstance(ancestors, list) or len(ancestors) != len(paths)):
        raise ValueError("invalid_pid_observation")
    tasks, threads_max, pid_max = (host[key] for key in ("tasks", "threads_max", "pid_max"))
    if not all(count(value, 1) for value in (tasks, threads_max, pid_max)) or pid_max <= 1:
        raise ValueError("invalid_kernel_limits")
    margins = [threads_max - tasks, pid_max - 1 - tasks]
    inodes = set()
    child_current = 0
    for index, path in enumerate(paths):
        row = ancestors[index]
        inode, device, current, maximum = (row[key] for key in ("inode", "device", "current", "maximum"))
        if (row["path"] != path or not count(device, 1) or device != target["cgroup_device"]
                or not count(inode, 1) or inode in inodes):
            raise ValueError("invalid_cgroup_ancestor")
        inodes.add(inode)
        if path == "/":
            if maximum is not None or current is not None and (not count(current) or current > tasks):
                raise ValueError("unverified_cgroup_root")
        else:
            if not count(current) or not child_current <= current <= tasks or maximum != "max" and not count(maximum):
                raise ValueError("invalid_cgroup_counters")
            child_current = current
            if maximum != "max":
                margins.append(maximum - current)
    return max(0, min(margins))


def sample_pid_headroom(target, *, proc="/proc", cgroups="/sys/fs/cgroup", machine_id_file="/etc/machine-id"):
    import hashlib
    import os
    import re
    import stat
    from pathlib import Path

    proc, cgroups = Path(proc), Path(cgroups)

    def read(path, budget=4096):
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("nonregular_kernel_file")
        with path.open("rb") as stream:
            if not os.path.samestat(info, os.fstat(stream.fileno())):
                raise ValueError("kernel_file_replaced")
            data = stream.read(budget + 1)
        if len(data) > budget:
            raise ValueError("oversized_kernel_file")
        return data.decode("ascii").strip()

    def number(value):
        if not re.fullmatch(r"[0-9]{1,20}", value) or int(value) >= 2**64:
            raise ValueError("invalid_kernel_counter")
        return int(value)

    def mounted_tree(paths):
        members = ("pids.current", "pids.max", "cgroup.subtree_control")
        protected = {"/sys/fs/cgroup" + path.rstrip("/") + "/" + member for path in paths for member in members}
        proc_members = ("sys/kernel/threads-max", "sys/kernel/pid_max", "sys/kernel/random/boot_id", "loadavg")
        protected.update("/proc/" + member for member in proc_members)
        protected.update(f"/proc/{pid}/{member}" for pid in ("self", str(os.getpid()))
                         for member in ("mountinfo", "ns/pid", "ns/cgroup"))
        found = {}
        for line in read(proc / "self/mountinfo", 2**20).splitlines():
            before, separator, after = line.partition(" - ")
            fields, fs = before.split(), after.split()
            if not separator or len(fields) < 6 or len(fs) < 3:
                raise ValueError("invalid_mountinfo")
            mountpoint = fields[4]
            if mountpoint in {"/sys/fs/cgroup", "/proc"}:
                expected = "proc" if mountpoint == "/proc" else "cgroup2"
                if mountpoint in found or fs[0] != expected or fields[3] != "/":
                    raise ValueError("incomplete_kernel_mount")
                found[mountpoint] = (fields[0], fields[2])
            elif mountpoint.startswith(("/sys/fs/cgroup/", "/proc/")) and any(
                    name == mountpoint or name.startswith(mountpoint + "/") for name in protected):
                raise ValueError("overmounted_kernel_file")
        if set(found) != {"/sys/fs/cgroup", "/proc"}:
            raise ValueError("missing_kernel_mount")
        for name, path in (("/sys/fs/cgroup", cgroups), ("/proc", proc)):
            major, colon, minor = found[name][1].partition(":")
            if not colon or os.makedev(number(major), number(minor)) != path.stat().st_dev:
                raise ValueError("kernel_mount_device_mismatch")
        return found

    def host_state():
        machine_id = read(Path(machine_id_file).resolve(strict=True))
        if not machine_id or machine_id in {"uninitialized", "0" * 32}:
            raise ValueError("unknown_machine_identity")
        identity = hashlib.sha256(machine_id.encode()).hexdigest()
        boot = read(proc / "sys/kernel/random/boot_id")
        pid_ns = os.readlink(proc / "self/ns/pid")
        cgroup_ns = os.readlink(proc / "self/ns/cgroup")
        if identity != target["machine_identity"] or boot != target["boot_id"]:
            raise ValueError("archive_machine_or_boot_changed")
        if pid_ns != "pid:[4026531836]" or cgroup_ns != "cgroup:[4026531835]":
            raise ValueError("non_host_kernel_namespace")
        fields = read(proc / "loadavg").split()
        if len(fields) != 5 or not re.fullmatch(r"[0-9]{1,20}/[0-9]{1,20}", fields[3]):
            raise ValueError("invalid_host_task_count")
        runnable, tasks = map(number, fields[3].split("/"))
        if not tasks or runnable > tasks:
            raise ValueError("invalid_host_task_count")
        return {"machine_identity": identity, "boot_id": boot, "pid_namespace": pid_ns, "cgroup_namespace": cgroup_ns,
                "tasks": tasks, "threads_max": number(read(proc / "sys/kernel/threads-max")),
                "pid_max": number(read(proc / "sys/kernel/pid_max"))}

    def ancestry(paths):
        rows = []
        for path in reversed(paths):
            directory = cgroups.joinpath(*path[1:].split("/"))
            info = directory.lstat()
            if not stat.S_ISDIR(info.st_mode) or info.st_dev != target["cgroup_device"]:
                raise ValueError("archive_cgroup_device_or_path_changed")
            if path == "/":
                try:
                    (directory / "pids.max").lstat()
                except FileNotFoundError:
                    pass
                else:
                    raise ValueError("hidden_cgroup_ancestors")
                maximum = None
                try:
                    current = number(read(directory / "pids.current"))
                except FileNotFoundError:
                    current = None
            else:
                current = number(read(directory / "pids.current"))
                value = read(directory / "pids.max")
                maximum = value if value == "max" else number(value)
            if path == paths[0] and "pids" not in read(directory / "cgroup.subtree_control").split():
                raise ValueError("parent_pid_controller_disabled")
            rows.append({"path": path, "device": info.st_dev, "inode": info.st_ino, "current": current, "maximum": maximum})
        return rows[::-1]

    try:
        if isinstance(target, dict) and set(target) == {"docker_parent"}:
            docker_parent_path(target["docker_parent"])
            mid = read(Path(machine_id_file).resolve(strict=True))
            target = {**target, "machine_identity": hashlib.sha256(mid.encode()).hexdigest(),
                      "boot_id": read(proc / "sys/kernel/random/boot_id"), "cgroup_device": cgroups.stat().st_dev}
        paths = pid_ancestor_paths(target)
        mounts = mounted_tree(paths)
        before_host = host_state()
        before = ancestry(paths)
        ancestors = ancestry(paths)
        host = host_state()
        if mounted_tree(paths) != mounts:
            raise ValueError("kernel_mount_changed")
        tasks = max(before_host.pop("tasks"), host["tasks"])
        if any(host[key] != value for key, value in before_host.items()):
            raise ValueError("host_limits_changed")
        host["tasks"] = tasks
        for index, first in enumerate(before):
            last = ancestors[index]
            initial = first.pop("current")
            if any(last[key] != value for key, value in first.items()) or (initial is None) != (last["current"] is None):
                raise ValueError("cgroup_generation_or_limit_changed")
            if initial is not None:
                last["current"] = max(initial, last["current"])
        snapshot = {"schema_version": 1, "status": "observed", "target": dict(target), "host": host,
                    "cgroup_mount": {"root": "/", "mountpoint": "/sys/fs/cgroup", "filesystem": "cgroup2",
                                     "device": target["cgroup_device"]},
                    "pids_enabled_for_children": True, "ancestors": ancestors}
        snapshot["available"] = available_pid_slots(snapshot, target)
        return snapshot
    except OSError as error:
        result = {"status": "unavailable", "reason": "kernel_read_unavailable", "error": type(error).__name__}
        if error.filename:
            result["file"] = Path(error.filename).name[:255]
        return result
    except (AttributeError, OverflowError, UnicodeError) as error:
        return {"status": "unavailable", "reason": "kernel_read_unavailable", "error": type(error).__name__}
    except ValueError as error:
        return {"status": "unavailable", "reason": str(error)}


def deployment_pid_binding(snapshot, limit, machine):
    try:
        target = snapshot["target"]
        available = available_pid_slots(snapshot, target)
        if (target["machine_identity"] != machine or type(limit) is not int or not 64 <= limit <= 1024
                or type(snapshot["available"]) is not int or snapshot["available"] != available or available < limit):
            return None
        return {"docker_parent": deployment_pid_parent(target), "machine_identity": machine, "boot_id": target["boot_id"],
                "cgroup_device": target["cgroup_device"], "ancestor_inodes": [row["inode"] for row in snapshot["ancestors"]]}
    except (KeyError, ValueError, TypeError, AttributeError):
        return None


def check_launch_pid_parent(request, obj):
    if "deployment_pid_binding" not in request:
        return
    binding = request["deployment_pid_binding"]
    selected = request["limits"].get("pid_limit")
    parent = binding["docker_parent"]
    driver = docker(["info", "--format", "{{.CgroupDriver}}"]).stdout.strip()
    if (request.get("boot_id") != binding["boot_id"] or not request.get("pid_limit_grant_id")
            or driver != ("cgroupfs" if parent.startswith("/") else "systemd")
            or obj.get("HostConfig", {}).get("CgroupParent") != parent or obj["HostConfig"].get("PidsLimit") != selected
            or obj.get("State", {}).get("Status") != "created"):
        raise ValueError("Created container does not match the approved PID parent")
    snapshot = sample_pid_headroom({"docker_parent": parent})
    if deployment_pid_binding(snapshot, selected, request["machine_identity"]) != binding:
        raise ValueError("PID headroom or cgroup parent identity changed before container start")


def pid_budget(value):
    if value is None:
        return 512
    if type(value) is not int or not 64 <= value <= 1024:
        raise ValueError("pid_limit must be an integer between 64 and 1024")
    return value


def pid_limit_matches(identity, expected):
    if not isinstance(identity, dict):
        return False
    checks = identity.get("checks", {})
    if not isinstance(checks, dict):
        return False
    if expected is None:
        return "effective_pid_limit" not in identity and "pid_limit" not in checks
    effective = identity.get("effective_pid_limit")
    return type(effective) is int and effective == pid_budget(expected) and checks.get("pid_limit") is True


def live_container_cgroup(obj, proc, cgroups):
    cid = obj.get("Id")
    state = obj.get("State") or {}
    pid = state.get("Pid")
    if (not isinstance(cid, str) or not re.fullmatch(r"[0-9a-f]{64}", cid)
            or state.get("Running") is not True or type(pid) is not int or pid <= 1):
        return None
    return init_cgroup(proc, cgroups, pid, cid)


def container_cpu_ids(obj, *, proc=Path("/proc"), cgroups=Path("/sys/fs/cgroup")):
    identity = live_container_cgroup(obj, proc, cgroups)
    if identity is None:
        return None
    try:
        configured = cpu_ids((obj.get("HostConfig") or {}).get("CpusetCpus"))
        effective = cpu_ids(startup_text(identity[0] / "cpuset.cpus.effective"))
    except ValueError:
        return None
    if configured == effective and identity == live_container_cgroup(obj, proc, cgroups):
        return effective


def container_pid_limit(obj, inspect_current, *, binding=None, proc=Path("/proc"), cgroups=Path("/sys/fs/cgroup")):
    identity = live_container_cgroup(obj, proc, cgroups)
    configured = (obj.get("HostConfig") or {}).get("PidsLimit")
    state = obj.get("State") or {}
    cid, pid, started = obj.get("Id"), state.get("Pid"), state.get("StartedAt")
    if identity is None or type(configured) is not int or not isinstance(started, str) or not started:
        return None
    if binding is not None:
        parent = binding["docker_parent"]
        if (obj["HostConfig"].get("CgroupParent") != parent or identity[1]["device"] != binding["cgroup_device"]
                or identity[1]["path"].rsplit("/", 1)[0] != docker_parent_path(parent).rstrip("/")):
            return None
        try:
            relative = identity[0].relative_to(cgroups)
            if [cgroups.joinpath(p).stat().st_ino for p in relative.parents] != binding["ancestor_inodes"]:
                return None
        except (OSError, ValueError):
            return None
    effective = cgroup_counter(identity[0] / "pids.max")
    if type(effective) is not int or effective != configured:
        return None
    current = inspect_current() or {}
    live = current.get("State") or {}
    pids = (current.get("HostConfig") or {}).get("PidsLimit")
    if (current.get("Id") == cid and live.get("StartedAt") == started and live.get("Pid") == pid
            and type(pids) is int and pids == configured
            and (binding is None or current["HostConfig"].get("CgroupParent") == binding["docker_parent"])
            and identity == live_container_cgroup(current, proc, cgroups)):
        return effective


def reviewed_pid_limit(obj, receipt):
    options = {"binding": receipt["deployment_pid_binding"]} if "deployment_pid_binding" in receipt else {}
    return container_pid_limit(obj, lambda: inspect(receipt["name"]), **options)


def startup_cgroup_sample(obj, receipt, *, proc=Path("/proc"), cgroups=Path("/sys/fs/cgroup")):
    cid = receipt.get("container_id")
    state = obj.get("State") or {}
    pid = state.get("Pid")
    if (not isinstance(cid, str) or not re.fullmatch(r"[a-f0-9]{64}", cid) or not owned_container(obj, receipt)
            or state.get("Running") is not True or type(pid) is not int or pid < 1
            or not isinstance(state.get("StartedAt"), str) or not state["StartedAt"]):
        return None
    original = init_cgroup(proc, cgroups, pid, cid)
    if original is None:
        return None
    leaf, binding = original
    counters = {key: cgroup_counter(leaf / key) for key in (
        "pids.current", "pids.max", "pids.peak", "pids.events", "pids.events.local", "memory.events", "memory.events.local"
    )}
    if all(value is None for value in counters.values()) or original != init_cgroup(proc, cgroups, pid, cid):
        return None
    return {"container_id": cid, "started_at": state["StartedAt"], "init_pid": pid, **binding}, {
        "observed_at": time.time(), "counters": counters,
    }


def archive_startup_cgroup(root, obj, receipt):
    try:
        labels = receipt["labels"]
        operation = labels["pilot.infra.launch"]
        path = journal(root, operation)
        action = "calibrate" if receipt.get("kind") == "capacity_calibration" else "launch"
        sample = startup_cgroup_sample(obj, receipt)
        if sample is None:
            return
        binding, observed = sample
        guard = mutation_lock(root) if action == "calibrate" else nullcontext()
        with guard:
            row = json.loads(path.read_text())
            request = row["request"]
            expected = launch_labels(root, request["task_id"], request["candidate"]["digest"], operation)
            if (labels != expected or row.get("operation_id") != operation or request["action"] != action
                    or row.get("status") != "running" or row.get("failure_log") or row.get("request_digest") != digest(request)
                    or request["boot_id"] != receipt["boot_id"] or request["machine_identity"] != receipt["machine_identity"]):
                return
            previous = row.get("startup_cgroup_v2")
            if previous and (previous["binding"] != binding or previous["labels"] != expected or previous["boot_id"] != request["boot_id"]):
                return
            row["startup_cgroup_v2"] = {
                "binding": binding, "labels": expected, "boot_id": request["boot_id"],
                "first": previous["first"] if previous else observed, "latest": observed,
                "sample_count": previous["sample_count"] + 1 if previous else 1,
            }
            atomic(path, row)
    except (OSError, ValueError, KeyError, TypeError):
        return


LAYOUT_WORKER_SHA256 = "6b08e4645cb7a6401337a994d1f50f60a28fa05d90fa9dff3cf0b4cb1bd8101f"
PREFILL_WORKER_SHA256 = "77b7f3ec1bf01198eae8a8cb5d006996d368f9cf7aab83c4d5115363cab07725"
PCP_WORKER_SHA256 = "be2491817cccd7a236f5a4324df1d5fbaf863df0e3777fded57cb7d0cf3d8679"
LAYOUT_BOOT = """import os,runpy,sys,tempfile
from pathlib import Path
path=Path(tempfile.mkdtemp(prefix="pilot-layout-"))
(path/"pilot_layout_worker.py").write_text(sys.argv[1])
os.environ["PILOT_LAYOUT_CANDIDATE"]=sys.argv[2]
os.environ["VLLM_USE_V1"]="1"
os.environ["PYTHONPATH"]=str(path)+os.pathsep+os.environ.get("PYTHONPATH","")
sys.path.insert(0,str(path))
sys.argv=["vllm",*sys.argv[3:],"--worker-cls","pilot_layout_worker.PilotWorker"]
runpy.run_module("vllm.entrypoints.openai.api_server",run_name="__main__")"""
LAYOUT_READ = """import json,re,sys
from pathlib import Path
rid=sys.argv[1];assert re.fullmatch(r'pilot-[a-f0-9]{16}-[a-f0-9]{32}',rid)
files=list(Path('/tmp').glob('pilot-layout-rank-*.json')); assert len(files)<=8
rows=[]
for p in files:
 assert not p.is_symlink() and p.is_file() and p.stat().st_size<=262144
 value=json.loads(p.read_text())
 if value.get('request_id')==rid:rows.append(value)
print(json.dumps(rows,separators=(',',':')))"""


PCP_MAX_SEQS = 16
PCP_FLAGS = {"--attention-backend", "--kv-cache-dtype", "--block-size", "--max-num-seqs", "--enforce-eager",
             "--worker-cls", "--tensor-parallel-size", "--prefill-context-parallel-size"}


def pcp_cuda_device(gpu):
    sm = gpu.get("compute_capability")
    return (gpu.get("platform") == "cuda" and isinstance(sm, list) and len(sm) == 2
            and all(type(v) is int for v in sm) and sm[0] == 9 and 0 <= sm[1] <= 9
            and re.fullmatch(r"GPU-[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", str(gpu.get("uuid"))) is not None)


def uses_mla_pcp(image, serving):
    return (image.get("engine") == "vllm" and image.get("platform") == "cuda"
            and ((image.get("environment") or {}).get("packages") or {}).get("vllm") == "0.35.0"
            and (serving.get("parallel") or {}).get("prefill_context_parallel_size", 1) > 1)


def mla_pcp_placement(machine_fingerprint, gpu_ids, gpus):
    selected = [gpu for gpu in gpus if gpu.get("index") in gpu_ids]
    cards = {gpu["index"]: gpu for gpu in selected}
    if (not re.fullmatch(r"[0-9a-f]{64}", str(machine_fingerprint)) or len(gpu_ids) != 2
            or len(selected) != len(cards) or set(cards) != set(gpu_ids) or len(cards) != 2
            or any(type(card["index"]) is not int or not pcp_cuda_device(card) for card in selected)):
        raise ValueError("MLA PCP requires two observed Hopper GPU identities on the reviewed machine")
    selected_uuids = {card["uuid"].lower() for card in selected}
    if len(selected_uuids) != 2 or sum(str(card.get("uuid")).lower() in selected_uuids for card in gpus) != 2:
        raise ValueError("MLA PCP physical GPU identities are ambiguous")
    return {"machine_fingerprint": machine_fingerprint, "devices": [
        {"gpu_id": index, "uuid": cards[index]["uuid"], "compute_capability": cards[index]["compute_capability"]} for index in gpu_ids]}


def check_pcp_instance_budget(minimum, fraction, total, free):
    if (not all(type(n) in (int, float) and math.isfinite(n) for n in (minimum, fraction, total, free))
            or not 0 < fraction < 1 or not 0 < minimum <= fraction * total <= free <= total):
        raise ValueError("MLA PCP instance memory budget is insufficient or unknown")


def check_node_pcp_placement(request, visible_ids):
    reviewed = request.get("reviewed_mla_pcp_placement")
    if not isinstance(reviewed, dict) or not re.fullmatch(r"[a-f0-9]{32}", str(request.get("mla_pcp_grant_id"))):
        raise ValueError("MLA PCP requires a reviewed physical GPU placement")
    rows = command(["nvidia-smi", "--query-gpu=index,uuid,compute_cap,memory.total,memory.free", "--format=csv,noheader,nounits"], timeout=8).stdout.splitlines()
    gpus = []
    for row in rows:
        fields = [field.strip() for field in row.split(",")]
        if len(fields) != 5 or not re.fullmatch(r"[0-9]{1,5}", fields[0]):
            raise ValueError("Cannot verify MLA PCP device identity")
        sm = [int(v) for v in fields[2].split(".")] if re.fullmatch(r"[1-9][0-9]?\.[0-9]", fields[2]) else None
        gpus.append({"index": int(fields[0]), "uuid": fields[1], "platform": "cuda", "compute_capability": sm})
        if int(fields[0]) in request["gpu_ids"]:
            total, free = (int(v) if re.fullmatch(r"[0-9]{1,10}", v) else None for v in fields[3:])
            check_pcp_instance_budget(request.get("mla_pcp_min_instance_mib"), request["candidate"]["serving"]["mem_fraction_static"], total, free)
    binding = mla_pcp_placement(identity(), request["gpu_ids"], gpus)
    if digest(binding) != digest(reviewed) or [card["uuid"] for card in binding["devices"]] != visible_ids:
        raise ValueError("MLA PCP device identity or compute capability differs from approval")


def layout_observer_available(image, serving):
    environment = image.get("environment") or {}
    layout = serving.get("parallel")
    if layout and layout.get("prefill_context_parallel_size", 1) > 1:
        details = (environment.get("cli_diagnostics") or {}).get("vllm_server_help") or {}
        return (image.get("platform") == "cuda" and image.get("engine") == "vllm"
                and (environment.get("packages") or {}).get("vllm") == "0.35.0"
                and serving.get("disable_cuda_graph") is True and serving.get("attention_backend") == "flashmla"
                and "flashmla" in (image.get("stack_recipe") or {}).get("attention_backends", [])
                and (layout.get("tensor_parallel_size"), layout["prefill_context_parallel_size"]) == (1, 2)
                and layout.get("pipeline_parallel_size", 1) == layout.get("decode_context_parallel_size", 1) == 1
                and not layout.get("enable_expert_parallel") and not layout.get("pipeline_layers")
                and serving.get("prefill_token_budget") is None and not serving.get("speculative_algorithm")
                and (environment.get("cli_checks") or {}).get("vllm_server_help") is True and details.get("status") == "ok"
                and PCP_FLAGS.issubset(details.get("available_flags") or ()))
    return bool(layout and layout.get("prefill_context_parallel_size", 1) == 1
                and serving.get("disable_cuda_graph") is True and image.get("engine") == "vllm"
                and image.get("platform") == "cuda" and (environment.get("packages") or {}).get("vllm") == "0.10.2"
                and "--worker-cls" in (environment.get("cli_diagnostics", {}).get("vllm_server_help", {}).get("available_flags") or []))


VLLM_UUID_COMPAT_SHA256 = "bbd7848acaf5c3586af05b05c299f535d475723155b00e8ffccd822647ccd8aa"


def vllm_uuid_command(command, source):
    if not isinstance(source, str) or hashlib.sha256(source.encode()).hexdigest() != VLLM_UUID_COMPAT_SHA256:
        raise ValueError("CUDA vLLM needs the reviewed UUID compatibility adapter")
    return ["python3", "-B", "-c", source, *command]


def observed_layout_command(command, candidate, image, source):
    if not layout_observer_available(image, candidate["serving"]):
        if source is not None:
            raise ValueError("Layout observer differs from the image or reviewed recipe")
        return command
    expected = PREFILL_WORKER_SHA256 if candidate["serving"].get("prefill_token_budget") is not None else LAYOUT_WORKER_SHA256
    if candidate["serving"]["parallel"].get("prefill_context_parallel_size", 1) > 1:
        expected = PCP_WORKER_SHA256
    if (not isinstance(source, str) or hashlib.sha256(source.encode()).hexdigest() != expected
            or not re.fullmatch("[0-9a-f]{64}", str(candidate.get("digest")))
            or command[:3] != ["python3", "-m", "vllm.entrypoints.openai.api_server"]):
        raise ValueError("Invalid fixed vLLM layout observer")
    return ["python3", "-B", "-c", LAYOUT_BOOT, source, candidate["digest"], *command[3:]]


def parallel_args(layout, count, engine, image=None):
    if layout is None:
        return ["--tp-size" if engine == "sglang" else "--tensor-parallel-size", str(count)]
    degrees = ("tensor_parallel_size", "pipeline_parallel_size", "prefill_context_parallel_size", "decode_context_parallel_size")
    if engine != "vllm" or not isinstance(layout, dict) or set(layout).difference((*degrees, "enable_expert_parallel", "pipeline_layers")):
        raise ValueError("Explicit parallel layout requires vLLM and registered dimensions")
    tp, pp, pcp, dcp = values = [layout.get(key, 1 if key != "tensor_parallel_size" else None) for key in degrees]
    if any(type(value) is not int or not 1 <= value <= 16 for value in values) or pp * pcp * tp != count:
        raise ValueError("TP × PP × prefill CP must match the number of reserved devices")
    if (pcp > 1 and (image or {}).get("platform") == "cuda"
            and (((image or {}).get("environment") or {}).get("packages") or {}).get("vllm") == "0.10.2"):
        raise ValueError("CUDA vLLM 0.10.2 不支持 Prefill 上下文并行")
    if (pcp == 1 and tp % dcp) or (pcp > 1 and dcp not in (1, pcp, tp * pcp)):
        raise ValueError("Decode context group does not fit the TP and prefill context dimensions")
    stages = layout.get("pipeline_layers", [])
    if (not isinstance(stages, list) or len(stages) != (pp if pp > 1 else 0)
            or any(type(size) is not int or not 1 <= size <= 4096 for size in stages)):
        raise ValueError("PP requires a positive layer count for each pipeline stage")
    expert = layout.get("enable_expert_parallel", False)
    if type(expert) is not bool or (expert and tp * pcp < 2):
        raise ValueError("Expert parallelism needs multiple ranks within each pipeline stage")
    args = ["--tensor-parallel-size", str(tp)]
    for key, value in zip(degrees[1:], values[1:], strict=True):
        if value > 1:
            args.extend(["--" + key.replace("_", "-"), str(value)])
    if expert:
        args.append("--enable-expert-parallel")
    return args


def parallel_environment(layout):
    stages = (layout or {}).get("pipeline_layers")
    return {"VLLM_PP_LAYER_PARTITION": ",".join(map(str, stages))} if stages else {}


def sglang_page_size(value, engine):
    if value is not None and (type(value) is not int or value != 1 or engine != "sglang"):
        raise ValueError("Explicit page_size requires SGLang and the integer 1")
    return value


def checked_page_size(serving, planned, engine):
    requested = sglang_page_size(serving.get("page_size"), engine)
    if requested != sglang_page_size(planned, engine):
        raise ValueError("Candidate page_size differs from the reviewed task")
    return requested


def sglang_server_page_size(address, port):
    for route in ("/server_info", "/get_server_info"):
        connection = http.client.HTTPConnection(address, port, timeout=3)
        try:
            connection.request("GET", route)
            response = connection.getresponse()
            if response.status == 404:
                continue
            if response.status != 200:
                return None
            raw = response.read(262145)
            if len(raw) > 262144:
                return None
            info = json.loads(raw)
            size = info.get("page_size") if isinstance(info, dict) else None
            return size if type(size) is int and size >= 1 else None
        except (OSError, ValueError, http.client.HTTPException, RecursionError):
            return None
        finally:
            connection.close()


def read_effective_page_size(address, port, container, inspect_current):
    started = container["State"].get("StartedAt")
    if not container.get("Id") or not started or container["State"].get("Running") is not True:
        raise RuntimeError("Missing container identity during page_size verification")
    size = sglang_server_page_size(address, port)
    current = inspect_current()
    if (not current or current.get("Id") != container["Id"] or current.get("State", {}).get("Running") is not True
            or current["State"].get("StartedAt") != started):
        raise RuntimeError("Container changed during page_size verification")
    return size


def waiting_for_page_size(identity):
    checks = identity.get("checks") or {}
    return (checks.get("page_size") is False and identity.get("effective_page_size") is None
            and all(value is True for name, value in checks.items() if name != "page_size"))


def container_contract(obj, receipt):
    expected = receipt["labels"]
    cfg = obj["Config"]
    host = obj["HostConfig"]
    checks = {
        "labels": all(cfg.get("Labels", {}).get(k) == v for k, v in expected.items()),
        "image": obj["Image"] == receipt["image"],
        "node": receipt["machine_identity"] == identity() and receipt["boot_id"] == boot(),
        "container": not receipt.get("container_id") or obj["Id"] == receipt["container_id"],
        "isolation": host["ReadonlyRootfs"]
        and not host["Privileged"]
        and not host.get("CapAdd")
        and set(host.get("CapDrop") or []) == {"ALL"}
        and set(host.get("SecurityOpt") or [])
        in ({"no-new-privileges"}, {"no-new-privileges:true"})
        and host.get("PidMode", "") != "host"
        and host.get("IpcMode", "") != "host"
        and type(host.get("PidsLimit")) is int and host["PidsLimit"] == pid_budget(receipt.get("pid_limit")),
        "user": cfg["User"] == "65534:65534",
        "device_groups": sorted(host.get("GroupAdd") or []) == sorted(str(g) for g in receipt.get("device_groups", [])),
        "command": cfg.get("Entrypoint") == ["python3"]
        and cfg.get("Cmd") == receipt["command"][1:],
        "memory": host["Memory"] == receipt["memory_bytes"]
        and host["MemorySwap"] == host["Memory"],
        "cpu": host["NanoCpus"] == receipt["cpu_nanos"],
        "lease": time.time() < receipt["deadline"] and alive(receipt.get("watchdog", {})),
        "weights": {
            m["Destination"]: (m["Source"], m["RW"])
            for m in obj.get("Mounts", [])
            if m.get("Type") == "bind"
        }
        == {
            "/model": (receipt["model_path"], False),
            **({"/pilot-packages": (receipt["runtime_packages_path"], False)} if receipt.get("runtime_packages_path") else {}),
            **({"/pilot-packages/" + receipt["operator_mount"]["module"]: (receipt["operator_path"], False)} if receipt.get("operator_mount") else {}),
            **{m["target"]: (m["source"], False) for m in receipt.get("driver_mounts", [])},
        },
        "environment": all(
            dict(e.split("=", 1) for e in cfg.get("Env", []) if "=" in e).get(k) == v
            for k, v in receipt["environment"].items()
        ),
    }
    if receipt["platform"] == "cuda" and receipt.get("cuda_mode", "nvidia") == "nvidia":
        requests = host.get("DeviceRequests") or []
        checks["devices"] = (
            len(requests) == 1
            and not host.get("Devices")
            and requests[0].get("Count") != -1
            and sorted(requests[0].get("DeviceIDs") or []) == sorted(receipt["devices"])
        )
    else:
        checks["devices"] = (
            sorted(d["PathOnHost"] for d in host.get("Devices") or []) == sorted(receipt["devices"])
            and all(
                d.get("PathInContainer") == d["PathOnHost"] and d.get("CgroupPermissions") == "rw"
                for d in host.get("Devices") or []
            )
            and not host.get("DeviceRequests")
        )
    return checks


def cuda_driver_binding(mode, mounts):
    return digest([mode, sorted((m["target"], m["sha256"]) for m in mounts if m["target"] != "/pilot-driver/libcuda.so")])


def service_identity(root, task_id, *, startup_receipt=None, initializing=False):
    p = state_path(root, task_id)
    if not p.is_file():
        return {"passed": False, "error": "No node launch intent"}
    receipt = json.loads(p.read_text())
    if receipt.get("image_store_sha256") != (_IMAGE_STORE or {}).get("sha256"):
        return {"passed": False, "error": "Launch belongs to a different image store"}
    if receipt.get("kind") == "capacity_calibration":
        return {"passed": False, "error": "Calibration has no service endpoint"}
    obj = inspect(receipt["name"])
    if not obj:
        return {"passed": False, "error": "Node container absent",
                "receipt": {k: v for k, v in receipt.items() if k not in {"service_exit", "service_started_at"}}}
    if startup_receipt is not None:
        archive_startup_cgroup(root, obj, startup_receipt)
    expected, host = receipt["labels"], obj["HostConfig"]
    checks = container_contract(obj, receipt)
    operator = receipt.get("operator_mount")
    if operator:
        path = operator_path(root, operator)
        checks["operator_mount"] = (operator["launch_operation"] == expected["pilot.infra.launch"] and str(path) == receipt["operator_path"]
                                    and checks["weights"] and operator_file_verified(path, operator, receipt.get("operator_inode")))
    checks["running"] = obj["State"]["Running"]
    effective_cpus = None
    if receipt.get("cpu_ids") is not None:
        effective_cpus = container_cpu_ids(obj)
        checks["cpu_set"] = effective_cpus == receipt["cpu_ids"]
    network = network_info(receipt["network"])
    checks["network"] = bool(
        network
        and network["Id"] == receipt.get("network_id")
        and network.get("Internal")
        and host.get("NetworkMode") == receipt["network"]
        and all(network.get("Labels", {}).get(k) == v for k, v in expected.items())
        and set(network.get("Containers") or {}).issubset({obj["Id"]})
        and set(obj.get("NetworkSettings", {}).get("Networks") or {}) == {receipt["network"]}
    )
    ports = obj.get("NetworkSettings", {}).get("Ports", {}).get("30000/tcp") or []
    binding = obj.get("NetworkSettings", {}).get("Networks", {}).get(receipt["network"], {})
    try:
        address = ipaddress.ip_address(binding.get("IPAddress", ""))
        bridge_endpoint = (
            address.version == 4
            and address.is_private
            and binding.get("NetworkID") == receipt.get("network_id")
        )
    except ValueError:
        bridge_endpoint = False
    checks["private_endpoint"] = (len(ports) == 1 and ports[0]["HostIp"] == "127.0.0.1") or (
        not ports and bridge_endpoint
    )
    pid_receipt = {}
    if receipt.get("pid_limit") is not None:
        effective = None
        if all(checks.values()) and receipt.get("container_id") == obj["Id"]:
            effective = reviewed_pid_limit(obj, receipt)
        pid_receipt["effective_pid_limit"] = effective
        if effective is not None and "deployment_pid_binding" in receipt:
            pid_receipt["pid_parent_sha256"] = digest(receipt["deployment_pid_binding"])
        checks["pid_limit"] = type(effective) is int and effective == pid_budget(receipt["pid_limit"])
    port = int(ports[0]["HostPort"]) if ports else 30000
    address = "127.0.0.1" if ports else binding.get("IPAddress")
    page = {}
    if receipt.get("page_size") is not None and not initializing:
        observed = None
        if all(checks.values()) and receipt.get("container_id") == obj["Id"]:
            observed = read_effective_page_size(address, port, obj, lambda: inspect(receipt["name"]))
        page["effective_page_size"] = observed
        checks["page_size"] = observed == sglang_page_size(receipt["page_size"], receipt["engine"])
    placement = {}
    if receipt["platform"] == "cuda" and checks["environment"] and checks["devices"]:
        entries = [v.removeprefix("CUDA_VISIBLE_DEVICES=") for v in obj["Config"]["Env"] if v.startswith("CUDA_VISIBLE_DEVICES=")]
        devices = entries[0].split(",") if len(entries) == 1 else []
        if (len(devices) == len(receipt["gpu_ids"]) == len(set(devices)) and all(v.startswith("GPU-") for v in devices)):
            placement = {"cuda_visible_devices_sha256": digest(devices),
                         "cuda_driver_binding_sha256": cuda_driver_binding(receipt.get("cuda_mode", "nvidia"), receipt.get("driver_mounts", []))}
    return {
        "passed": all(checks.values()),
        "checks": checks,
        "container_id": obj["Id"],
        "started_at": obj["State"]["StartedAt"],
        "machine_identity": identity(),
        "boot_id": boot(),
        "config_digest": receipt["candidate_digest"],
        "image": obj["Image"],
        "model_manifest": receipt["model_manifest"],
        "runtime": "remote-docker",
        **({"image_store_sha256": _IMAGE_STORE["sha256"]} if _IMAGE_STORE else {}),
        "engine": receipt["engine"],
        **({"operator_mount": operator} if operator else {}),
        "gpu_ids": receipt["gpu_ids"],
        "port": port,
        "address": address,
        "deadline": receipt["deadline"],
        "launch_operation": receipt["labels"]["pilot.infra.launch"],
        **page,
        **pid_receipt,
        **placement,
        **({"jit_compile_jobs": receipt["jit_compile_jobs"]} if "jit_compile_jobs" in receipt else {}),
        **({"effective_cpu_ids": effective_cpus} if receipt.get("cpu_ids") is not None else {}),
    }


def docker_state_time(value):
    if not isinstance(value, str):
        return None
    match = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)", value)
    if not match:
        return None
    try:
        stamp = datetime.datetime.fromisoformat(match[1] + ("+00:00" if match[3] == "Z" else match[3]))
        if stamp.year >= 1970:
            return stamp, int((match[2] or "").ljust(9, "0"))
    except ValueError:
        pass
    return None


def checked_exit_state(state):
    if not isinstance(state, dict) or set(state) != {"started_at", "finished_at", "exit_code", "oom_killed"}:
        return False
    start, end = (docker_state_time(state[key]) for key in ("started_at", "finished_at"))
    return bool(start and end and start <= end and type(state["exit_code"]) is int and 0 <= state["exit_code"] <= 255
                and type(state["oom_killed"]) is bool)


def service_exit_receipt(root, task_id, record, obj):
    labels = record.get("labels") or {}
    launch, candidate = labels.get("pilot.infra.launch"), record.get("candidate_digest")
    if (record.get("kind") == "capacity_calibration" or not re.fullmatch("[a-f0-9]{32}", launch or "")
            or not re.fullmatch("[a-f0-9]{64}", candidate or "") or labels != launch_labels(root, task_id, candidate, launch)
            or not re.fullmatch("[a-f0-9]{64}", record.get("container_id") or "") or not record.get("service_started_at")
            or not record.get("machine_identity") or not record.get("boot_id")
            or not obj or not owned_container(obj, record) or not record.get("image") or obj.get("Image") != record["image"]):
        return None
    state = obj.get("State") or {}
    if (state.get("Status") not in {"exited", "dead"} or any(state.get(k) is not False for k in ("Running", "Paused", "Restarting"))
            or state.get("StartedAt") != record["service_started_at"]):
        return None
    exit_state = {"started_at": state.get("StartedAt"), "finished_at": state.get("FinishedAt"),
                  "exit_code": state.get("ExitCode"), "oom_killed": state.get("OOMKilled")}
    if checked_exit_state(exit_state):
        return {"task_id": task_id, "candidate_digest": candidate, "launch_operation": launch, "container_id": obj["Id"],
                "machine_identity": record["machine_identity"], "boot_id": record["boot_id"], "state": exit_state}
    return None


def read_service_exit(root, request):
    task_id = request["task_id"]
    path = state_path(root, task_id)
    if not path.is_file():
        return None
    record = json.loads(path.read_text())
    labels = record.get("labels") or {}
    if (record.get("kind") == "capacity_calibration" or labels != launch_labels(root, task_id, request["candidate_digest"], request["launch_operation"])
            or record.get("image_store_sha256") != (_IMAGE_STORE or {}).get("sha256")
            or record.get("boot_id") != boot() or record.get("machine_identity") != identity()):
        return None
    obj = inspect(record["name"])
    if obj:
        return service_exit_receipt(root, task_id, record, obj)
    saved = record.get("service_exit")
    if (isinstance(saved, dict) and checked_exit_state(saved.get("state")) and saved["state"]["started_at"] == record.get("service_started_at")
            and all(saved.get(k) == record.get(k) for k in ("container_id", "machine_identity", "boot_id", "candidate_digest"))
            and saved.get("task_id") == task_id and saved.get("launch_operation") == request["launch_operation"]):
        return saved
    return None


def stop_service(root, task_id, expected_launch=None):
    p = state_path(root, task_id)
    if not p.is_file():
        return {"passed": True, "absent": True}
    record = json.loads(p.read_text())
    if record.get("image_store_sha256") != (_IMAGE_STORE or {}).get("sha256"):
        raise ValueError("Stop requires the original image store")
    if expected_launch is not None and record.get("labels", {}).get("pilot.infra.launch") != expected_launch:
        raise ValueError("Service launch changed; stop denied")
    obj = inspect(record["name"])
    calibration = record.get("kind") == "capacity_calibration"
    if calibration and record.get("create_attempted") and not record.get("container_id") and not obj and record["boot_id"] == boot():
        raise ValueError("Container creation has no acknowledgement or observable identity")
    if obj:
        if not owned_container(obj, record):
            raise ValueError("Foreign/replaced container; stop denied")
        if not calibration:
            captured = service_exit_receipt(root, task_id, record, obj)
            if captured is not None or "service_exit" in record:
                record["service_exit"] = captured
                atomic(p, record)
        if calibration and not record.get("container_id"):
            if (not re.fullmatch(r"[0-9a-f]{64}", str(obj["Id"])) or obj["Image"] != record["image"]
                    or obj["Config"].get("Cmd") != record["command"][1:]):
                raise ValueError("Unacknowledged calibration container does not match the original command")
            record["container_id"] = obj["Id"]
            atomic(p, record)
        if not calibration or obj["State"]["Running"]:
            docker(["stop", "--time", "10", obj["Id"]], timeout=25)
        docker(["rm", obj["Id"]])
    if inspect(record["name"]):
        raise ValueError("Owned container still present")
    if record.get("network"):
        network = network_info(record["network"])
        if network:
            if (record.get("network_id") and network["Id"] != record["network_id"]) or not all(
                network.get("Labels", {}).get(k) == v for k, v in record["labels"].items()
            ):
                raise ValueError("Foreign/replaced network; removal denied")
            if network.get("Containers"):
                raise ValueError("Network contains another container; removal denied")
            docker(["network", "rm", network["Id"]])
    if record.get("operator_mount"):
        scope = record["operator_mount"]
        path = operator_path(root, scope)
        if scope["launch_operation"] != record["labels"]["pilot.infra.launch"] or str(path) != record["operator_path"]:
            raise ValueError("Original operator workspace no longer matches the launch")
        if path.exists():
            info = path.lstat()
            partial = (not record.get("operator_ready") and stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.getuid()
                       and [info.st_dev, info.st_ino] == record.get("operator_inode"))
            if not partial and not operator_file_verified(path, scope, record.get("operator_inode")):
                raise ValueError("Original operator workspace changed")
            path.unlink()
    for resource in record["resources"]:
        lock = path_in(root, "locks/" + resource + ".json")
        if lock.is_file():
            claim = json.loads(lock.read_text())
            if calibration and claim.get("task_id") == task_id and claim.get("operation_id") != expected_launch:
                raise ValueError("Calibration device ownership changed")
            if claim.get("task_id") == task_id:
                lock.unlink()
    record.update(stopped=True)
    atomic(p, record)
    return {"passed": True, "stopped": True, "task_id": task_id}


def jit_compile_jobs(serving, cpu_cores):
    jobs = serving.get("jit_compile_jobs")
    if jobs is not None and (type(jobs) is not int or not 1 <= jobs <= min(4, cpu_cores)):
        raise ValueError("JIT compile jobs exceed the admitted CPU limit")
    return jobs


def weight_loader_config(mode, engine):
    if mode is None:
        return None
    if engine != "sglang" or mode != "sequential":
        raise ValueError("Sequential weight loading requires SGLang")
    return '{"enable_multithread_load":false}'


def ngram_supported(image):
    if not isinstance(image, dict) or image.get("engine") != "sglang" or image.get("platform") != "cuda":
        return False
    env = image.get("environment")
    if not isinstance(env, dict) or not all(isinstance(env.get(key), dict) for key in ("packages", "cli_checks", "cli_diagnostics")):
        return False
    checks = env["cli_checks"]
    help_row = env["cli_diagnostics"].get("sglang_server_help")
    if not isinstance(help_row, dict):
        return False
    flags = help_row.get("available_flags")
    return (env["packages"].get("sglang") == "0.5.17" and checks.get("sglang_ngram") is True
            and checks.get("sglang_server_help") is True and help_row.get("status") == "ok"
            and isinstance(flags, list) and all(name in flags for name in ("--speculative-algorithm", "--speculative-num-draft-tokens")))


def scheduler_args(serving, engine, image=None):
    args = []
    if (serving.get("parallel") or {}).get("prefill_context_parallel_size", 1) > 1 and (
            ((image or {}).get("environment") or {}).get("packages") or {}).get("vllm") == "0.35.0":
        if engine != "vllm" or not layout_observer_available(image, serving):
            raise ValueError("PCP requires the reviewed two-rank FlashMLA recipe")
        args.extend(["--block-size", "64", "--kv-cache-dtype", "auto", "--attention-backend", "FLASHMLA",
                     "--max-num-seqs", str(PCP_MAX_SEQS)])
    budget = serving.get("prefill_token_budget")
    if budget is not None:
        layout = serving.get("parallel") or {}
        env = (image or {}).get("environment") or {}
        details = (env.get("cli_diagnostics") or {}).get("vllm_server_help") or {}
        required = {"--enable-chunked-prefill", "--max-num-batched-tokens", "--max-num-seqs"}
        if (engine != "vllm" or type(budget) is not int or not 256 <= budget <= 16384
                or not layout_observer_available(image or {}, serving)
                or (env.get("cli_checks") or {}).get("vllm_server_help") is not True or details.get("status") != "ok"
                or not required.issubset(details.get("available_flags") or [])
                or any(layout.get(key, 1) != 1 for key in ("pipeline_parallel_size", "prefill_context_parallel_size", "decode_context_parallel_size"))
                or layout.get("enable_expert_parallel")):
            raise ValueError("Prefill token budget requires a verified CUDA vLLM 0.10.2 eager TP recipe")
        args.extend(["--enable-chunked-prefill", "--max-num-batched-tokens", str(budget), "--max-num-seqs", "16"])
    loader = weight_loader_config(serving.get("weight_load_mode"), engine)
    if loader:
        args.extend(["--model-loader-extra-config", loader])
    for key, ceiling in (("max_running_requests", 256), ("chunked_prefill_size", 16384)):
        value = serving.get(key)
        if value is not None:
            if engine != "sglang" or type(value) is not int or not (16 if key == "chunked_prefill_size" else 1) <= value <= ceiling:
                raise ValueError("Unsupported inference scheduler setting: " + key)
            args.extend(["--" + key.replace("_", "-"), str(value)])
    disabled = serving.get("disable_radix_cache")
    if disabled is not None:
        if type(disabled) is not bool or engine != "sglang":
            raise ValueError("Explicit radix cache settings require SGLang")
        if disabled:
            args.append("--disable-radix-cache")
    algorithm = serving.get("speculative_algorithm")
    if algorithm is not None:
        if algorithm != "NGRAM" or engine != "sglang" or not ngram_supported(image):
            raise ValueError("NGRAM requires a probed CUDA SGLang 0.5.17 image")
        if serving.get("max_running_requests") is None:
            raise ValueError("NGRAM requires an explicit running request limit")
        args.extend(["--speculative-algorithm", "NGRAM", "--speculative-num-draft-tokens", "16"])
    return args


def node_engine_command(request, operation_id, page_size):
    recipe, s, gpu_ids = request["recipe"], request["candidate"]["serving"], request["gpu_ids"]
    if request.get("action") == "calibrate":
        settings = {k: s[k] for k in ("context_length", "mem_fraction_static", "attention_backend", "disable_cuda_graph")}
        settings["tp_size"] = len(gpu_ids)
        loader = weight_loader_config(s.get("weight_load_mode"), recipe["engine"])
        if loader:
            settings["model_loader_extra_config"] = loader
        if page_size is not None:
            settings["page_size"] = page_size
        args = [settings, request["workload"], operation_id]
        if request.get("calibration_schema") in {4, 6} and recipe["platform"] == "cuda":
            args.append("cuda_native_allocator")
        if request.get("calibration_schema") == 5:
            profile = request.get("allocator_profile")
            if recipe["platform"] != "musa" or not profile or profile != musa_allocator_profile(profile):
                raise ValueError("MUSA allocator differs from the reviewed image profile")
            args.append(profile)
        return ["python3", "-c", CALIBRATION_BOOT, CALIBRATION_RUNNER, json.dumps(args)]
    module = (
        "sglang.launch_server"
        if recipe["engine"] == "sglang"
        else "vllm.entrypoints.openai.api_server"
    )
    cmd = [
        "python3",
        "-m",
        module,
        "--model-path" if recipe["engine"] == "sglang" else "--model",
        "/model",
        "--host",
        "0.0.0.0",
        "--port",
        "30000",
        "--dtype",
        "bfloat16",
        "--served-model-name",
        request["model"]["id"],
    ]
    if recipe["engine"] == "sglang":
        cmd += [
            *parallel_args(s.get("parallel"), len(gpu_ids), "sglang"),
            "--context-length",
            str(s["context_length"]),
            "--mem-fraction-static",
            str(s["mem_fraction_static"]),
            "--attention-backend",
            s["attention_backend"],
        ]
        if page_size is not None:
            cmd.extend(["--page-size", str(page_size)])
        if s["disable_cuda_graph"]:
            cmd += ["--disable-cuda-graph"]
    else:
        cmd += [
            *parallel_args(s.get("parallel"), len(gpu_ids), "vllm", request.get("image")),
            "--max-model-len",
            str(s["context_length"]),
            "--gpu-memory-utilization",
            str(s["mem_fraction_static"]),
        ]
    if recipe["engine"] == "vllm" and s["disable_cuda_graph"]:
        cmd.append("--enforce-eager")
    return cmd + scheduler_args(s, recipe["engine"], request.get("image"))


def launch(root, request, operation_id):
    if request.get("action") == "calibrate":
        return run_calibration(root, request, operation_id)
    return create_service(root, request, operation_id)


class ServiceAlreadyOwned(ValueError):
    pass


def create_service(root, request, operation_id):
    task_id = request["task_id"]
    calibration = request.get("action") == "calibrate"
    cpu_args = cpu_set_args(request.get("limits", {}))
    selected_pid_limit = request.get("limits", {}).get("pid_limit")
    pids = pid_budget(selected_pid_limit)
    if selected_pid_limit is not None or "pid_limit_grant_id" in request:
        if (selected_pid_limit is None or request.get("distributed_run") is not None
                or request.get("recipe", {}).get("engine") not in {"sglang", "vllm"}
                or not re.fullmatch(r"[a-f0-9]{32}", str(request.get("pid_limit_grant_id")))):
            raise ValueError("Explicit pid_limit requires an ordinary deployment grant")
    if "deployment_pid_binding" in request:
        binding = request["deployment_pid_binding"]
        if (selected_pid_limit is None or not isinstance(binding, dict) or set(binding) != {
                "docker_parent", "boot_id", "machine_identity", "cgroup_device", "ancestor_inodes"}
                or binding["machine_identity"] != request["machine_identity"] or binding["boot_id"] != request["boot_id"]):
            raise ValueError("Explicit PID scope differs from the approved request")
        target = {k: v for k, v in binding.items() if k != "ancestor_inodes"}
        inodes = binding["ancestor_inodes"]
        if (not isinstance(inodes, list) or len(inodes) != len(pid_ancestor_paths(target))
                or any(type(n) is not int or not 0 < n < 2**64 for n in inodes) or len(set(inodes)) != len(inodes)):
            raise ValueError("Invalid reviewed PID parent generations")
    if request["image"].get("image_store_sha256") != (_IMAGE_STORE or {}).get("sha256"):
        raise ValueError("Serving requires the storage used to verify the image")
    recipe = request["recipe"]
    candidate = request["candidate"]
    if "profile_grant_id" in request and (calibration or recipe.get("engine") != "sglang" or request.get("distributed_run") is not None
            or not re.fullmatch(r"[a-f0-9]{32}", str(request["profile_grant_id"])) or request.get("limits", {}).get("disk_gib", 0) < 24 / 1024):
        raise ValueError("Service profiling requires its reviewed SGLang deployment and bounded workspace")
    python_path = validate_image_python_path(recipe.get("python_path"))
    if request["image"].get("environment", {}).get("python_path") != python_path:
        raise ValueError("Image Python path differs from its non-root probe")
    s = candidate["serving"]
    if weight_loader_config(s.get("weight_load_mode"), recipe["engine"]) != weight_loader_config(
            request.get("reviewed_weight_load_mode"), recipe["engine"]):
        raise ValueError("Weight loading mode differs from the reviewed task")
    if s.get("parallel") != request.get("reviewed_parallel"):
        raise ValueError("Candidate parallel layout differs from reviewed deployment")
    mla_pcp = uses_mla_pcp({**request["image"], "engine": recipe.get("engine"), "platform": recipe.get("platform")}, s)
    if s.get("prefill_token_budget") != request.get("reviewed_prefill_token_budget"):
        raise ValueError("Prefill token budget differs from reviewed deployment")
    if calibration != (candidate.get("kind") == "capacity_calibration"):
        raise ValueError("Action differs from the frozen calibration scope")
    if calibration:
        if (recipe["engine"] != "sglang" or recipe["platform"] not in {"cuda", "musa"}
                or request["image"].get("backend") != "docker" or request.get("distributed_run") is not None
                or candidate.get("id") != "c1" or not re.fullmatch(r"[0-9a-f]{64}", str(candidate.get("digest")))):
            raise ValueError("Calibration needs the reviewed node Docker/SGLang candidate")
        calibration_workload(request.get("workload"), s)
        space = calibration_space(request["limits"])
    page_size = checked_page_size(s, request.get("reviewed_page_size"), recipe.get("engine"))
    state = state_path(root, task_id)
    if state.is_file():
        prior = json.loads(state.read_bytes())
        if (calibration or prior.get("kind") == "capacity_calibration") and not prior.get("stopped"):
            raise ServiceAlreadyOwned("Original task still owns its service receipt")
        if prior.get("kind") == "capacity_calibration":
            original = journal(root, prior["labels"]["pilot.infra.launch"])
            saved = json.loads(original.read_bytes()) if original.is_file() else {}
            if not (saved.get("status") == "completed" or saved.get("status") in {"failed", "cancelled"} and saved.get("cleanup_confirmed") is True):
                raise ServiceAlreadyOwned("Original calibration receipt is awaiting settlement")
    operator, operator_source = operator_material(root, request, operation_id)
    image = json.loads(docker(["image", "inspect", request["image"]["digest"]]).stdout)[0]
    if (calibration or operator) and image["Config"].get("Volumes"):
        raise ValueError("This deployment forbids image-declared writable volumes")
    if image["Id"] != candidate["image_digest"]:
        raise ValueError("Frozen node image changed")
    signature = request["image"].get("environment", {}).get("runtime_packages_sha256")
    if signature != candidate.get("runtime_packages_sha256"):
        raise AssetIntegrityError("Frozen runtime packages changed")
    packages = None
    if signature is not None:
        if not re.fullmatch(r"[a-f0-9]{64}", signature):
            raise AssetIntegrityError("Invalid runtime package digest")
        packages = path_in(root, "runtime-packages/" + signature)
        if package_manifest(packages)[0] != signature:
            raise AssetIntegrityError("Runtime package manifest changed before launch")
        python_path = "/pilot-packages" + (":" + python_path if python_path else "")
    manifest = model_manifest(request["model"]["path"],
                              check_cancelled=lambda: cancelled(root, operation_id, request["deadline"]))
    if manifest["digest"] != candidate["model_manifest_digest"]:
        raise ValueError("Frozen node model changed")
    if s["attention_backend"] not in recipe["attention_backends"]:
        raise ValueError("Backend outside stack recipe")
    # Re-observe before allocation. Initially remote jobs use empty devices
    # only, preserving all existing shared services.
    if recipe["platform"] == "cuda":
        gpu_rows = command(
            ["nvidia-smi", "--query-gpu=index,uuid,memory.free", "--format=csv,noheader,nounits"]
        ).stdout.splitlines()
        free = {int(r.split(",")[0]): float(r.split(",")[2]) for r in gpu_rows}
        gpu_map = {r.split(",")[1].strip(): int(r.split(",")[0]) for r in gpu_rows}
        processes = command(
            ["nvidia-smi", "--query-compute-apps=gpu_uuid,pid", "--format=csv,noheader,nounits"]
        ).stdout.splitlines()
        busy = cuda_busy_devices("\n".join(processes), gpu_map)
    elif recipe["platform"] == "musa":
        free, busy = musa_capacity()
    else:
        raise ValueError("This platform still requires a verified capacity/occupancy adapter")
    needed = manifest["bytes"] / 1024**2 / len(request["gpu_ids"]) + 2048
    if any(g in busy or free.get(g, 0) < needed for g in request["gpu_ids"]):
        raise ValueError(
            "Authorized device is occupied or lacks memory; never stop the existing service"
        )
    labels = launch_labels(root, task_id, candidate["digest"], operation_id)
    name = "pilot-node-" + task_id[:16] + "-" + candidate["id"]
    network_name = None if calibration else name + "-net"
    if inspect(name):
        raise ValueError("Existing launch must be reconciled, never adopted/replayed")
    if network_name and network_info(network_name):
        raise ValueError("Existing network must be reconciled, never adopted/replayed")
    devices = []
    args = []
    device_groups = []
    platform = recipe["platform"]
    gpu_ids = request["gpu_ids"]
    driver_mounts = []
    cuda_mode = (request.get("cuda_runtime") or {}).get("mode", "nvidia")
    if platform == "cuda":
        rows = command(
            ["nvidia-smi", "--query-gpu=index,uuid", "--format=csv,noheader,nounits"]
        ).stdout.splitlines()
        mapped = {int(r.split(",")[0]): r.split(",")[1].strip() for r in rows}
        devices = [mapped[g] for g in gpu_ids]
        args = ["--gpus", '"device=' + ",".join(devices) + '"']
        visible = "CUDA_VISIBLE_DEVICES"
        visible_ids = devices
        if mla_pcp:
            check_node_pcp_placement(request, visible_ids)
        if cuda_mode == "device-bind":
            mapping = {}
            for info in Path("/proc/driver/nvidia/gpus").glob("*/information"):
                values = dict(
                    line.split(":", 1) for line in info.read_text().splitlines() if ":" in line
                )
                gpu_identity, minor = (
                    values.get("GPU UUID", "").strip(),
                    values.get("Device Minor", "").strip(),
                )
                if gpu_identity and minor.isdecimal():
                    mapping[gpu_identity] = int(minor)
            if any(u not in mapping for u in visible_ids):
                raise ValueError("Cannot prove CUDA UUID/device-minor binding")
            devices = [
                "/dev/nvidiactl",
                "/dev/nvidia-uvm",
                *["/dev/nvidia" + str(mapping[u]) for u in visible_ids],
            ]
            args = []
            for device in devices:
                if not Path(device).exists():
                    raise ValueError("Authorized CUDA device missing")
                args += ["--device", device + ":" + device + ":rw"]
            for mount in request["cuda_runtime"]["driver_mounts"]:
                library = Path(mount["source"])
                if (
                    library.is_symlink()
                    or not library.is_file()
                    or library.stat().st_uid != 0
                    or not library.resolve().is_relative_to(Path("/usr/lib"))
                    or sha(library) != mount["sha256"]
                    or not re.fullmatch(
                        r"/pilot-driver/lib(?:cuda|nvidia-[a-z0-9-]+)\.so(?:\.[0-9]+)*",
                        mount["target"],
                    )
                ):
                    raise ValueError("Frozen CUDA driver library changed")
                driver_mounts.append(mount)
                if mount["target"] == "/pilot-driver/libcuda.so.1":
                    driver_mounts.append({**mount, "target": "/pilot-driver/libcuda.so"})
            if not any(m["target"] == "/pilot-driver/libcuda.so.1" for m in driver_mounts):
                raise ValueError("No frozen CUDA driver; configure GPU container prerequisites")
            for mount in driver_mounts:
                args += [
                    "--mount",
                    "type=bind,src=" + mount["source"] + ",dst=" + mount["target"] + ",readonly",
                ]
        elif cuda_mode != "nvidia":
            raise ValueError("Unsupported CUDA container binding")
    elif platform == "musa":
        bindings = musa_device_bindings(gpu_ids, recipe["device_templates"], recipe["shared_devices"])
        devices, device_groups = bindings["devices"], bindings["groups"]
        for group in device_groups:
            args += ["--group-add", str(group)]
        for device in devices:
            args += ["--device", device + ":" + device + ":rw"]
        visible, visible_ids = "MUSA_VISIBLE_DEVICES", bindings["visible_ids"]
    else:
        devices = [t.format(index=g) for g in gpu_ids for t in recipe["device_templates"]] + recipe[
            "shared_devices"
        ]
        for d in devices:
            if not Path(d).exists():
                raise ValueError("Declared accelerator device missing")
            args += ["--device", d + ":" + d + ":rw"]
        visible = "ASCEND_RT_VISIBLE_DEVICES"
        visible_ids = [str(g) for g in gpu_ids]
    resources = [platform + "-" + str(g) for g in gpu_ids]
    for resource in resources:
        lock = path_in(root, "locks/" + resource + ".json")
        lock.parent.mkdir(exist_ok=True)
        if lock.exists():
            raise ValueError("Node device reserved; reconcile original task")
    cmd = node_engine_command(request, operation_id, page_size)
    cmd = observed_layout_command(cmd, candidate, request["image"], request.get("layout_observer"))
    if recipe["engine"] == "vllm" and platform == "cuda":
        cmd = vllm_uuid_command(cmd, request.get("vllm_uuid_compat"))
    limits = request["limits"]
    memory = int(limits["memory_gib"] * 1024**3)
    cpu = int(limits["cpu_cores"] * 1e9)
    # Each tensor-parallel rank may initialize its own BLAS/OpenMP pool.  Keep
    # the default per-rank pool inside the admitted container CPU budget.
    cpu_threads = str(max(1, min(4, int(limits["cpu_cores"]) // len(gpu_ids))))
    environment = {
        visible: ",".join(visible_ids),
        "HF_HUB_OFFLINE": "1",
        "TRANSFORMERS_OFFLINE": "1",
        "OMP_NUM_THREADS": cpu_threads,
        "OPENBLAS_NUM_THREADS": cpu_threads,
        "MKL_NUM_THREADS": cpu_threads,
        "MAX_JOBS": str(jit_compile_jobs(s, limits["cpu_cores"]) or min(4, int(limits["cpu_cores"]))),
        "HOME": "/jit",
        "XDG_CACHE_HOME": "/jit/cache",
        "USER": "pilot",
        "LOGNAME": "pilot",
        "TORCHINDUCTOR_CACHE_DIR": "/jit/inductor",
        "TRITON_CACHE_DIR": "/jit/triton",
        "TORCH_EXTENSIONS_DIR": "/jit/torch_extensions",
        "TMPDIR": "/jit",
    }
    if python_path:
        environment["PYTHONPATH"] = python_path
    if operator:
        environment.update(PYTHONDONTWRITEBYTECODE="1", PYTHONPYCACHEPREFIX="/jit/pilot-bytecode")
    if platform == "cuda" and cuda_mode == "device-bind":
        environment.update(
            LD_LIBRARY_PATH="/pilot-driver:/usr/local/cuda/lib64",
            TRITON_LIBCUDA_PATH="/pilot-driver",
        )
    environment.update(parallel_environment(s.get("parallel")))
    if recipe["engine"] == "vllm" and s["attention_backend"] in {"torch_native", "flash_attn"}:
        environment["VLLM_ATTENTION_BACKEND"] = (
            "TORCH_SDPA" if s["attention_backend"] == "torch_native" else "FLASH_ATTN"
        )
    cmd = ["python3", "-c", LEASE_SUPERVISOR, str(request["deadline"]), *cmd]
    record = {
        "name": name,
        "labels": labels,
        "resources": resources,
        "image": image["Id"],
        "model_path": request["model"]["path"],
        "runtime_packages_path": str(packages) if packages else None,
        "model_manifest": manifest["digest"],
        "candidate_digest": candidate["digest"],
        **({"image_store_sha256": _IMAGE_STORE["sha256"]} if _IMAGE_STORE else {}),
        "machine_identity": identity(),
        "boot_id": boot(),
        "platform": platform,
        "engine": recipe["engine"],
        "devices": devices,
        "device_groups": device_groups,
        "cuda_mode": cuda_mode,
        "driver_mounts": driver_mounts,
        "gpu_ids": gpu_ids,
        "command": cmd,
        "memory_bytes": memory,
        "cpu_nanos": cpu,
        **({"cpu_ids": limits["cpu_ids"]} if cpu_args else {}),
        **({"pid_limit": pids} if selected_pid_limit is not None else {}),
        **({"deployment_pid_binding": request["deployment_pid_binding"]} if "deployment_pid_binding" in request else {}),
        "deadline": request["deadline"],
        "environment": environment,
        **({"jit_compile_jobs": s["jit_compile_jobs"]} if s.get("jit_compile_jobs") is not None else {}),
        **({"page_size": page_size} if page_size is not None else {}),
        "network": network_name,
    }
    if calibration:
        record.update(kind="capacity_calibration", space=space)
    if "profile_grant_id" in request:
        record["profile_grant_id"] = request["profile_grant_id"]
    if operator:
        operator_file = operator_path(root, operator)
        if operator_file.exists():
            raise ValueError("Original operator module workspace already exists")
        record.update(operator_mount=operator, operator_path=str(operator_file))
    atomic(state_path(root, task_id), record)
    if calibration:
        record["watchdog"] = start_service_watchdog(root, task_id, operation_id)
        atomic(state_path(root, task_id), record)
        if cancelled(root, operation_id, request["deadline"]):
            raise InterruptedError("Calibration cancelled before device reservation")
    if operator:
        with os.fdopen(os.open(operator_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o444), "wb") as stream:
            info = os.fstat(stream.fileno())
            record["operator_inode"] = [info.st_dev, info.st_ino]
            atomic(state_path(root, task_id), record)
            stream.write(operator_source)
            stream.flush()
            os.fsync(stream.fileno())
        if not operator_file_verified(operator_file, operator, record["operator_inode"]):
            raise ValueError("Staged operator module differs from the frozen candidate")
        record["operator_ready"] = True
        atomic(state_path(root, task_id), record)
    for resource in resources:
        atomic(
            path_in(root, "locks/" + resource + ".json"),
            {"task_id": task_id, "operation_id": operation_id},
        )
    if network_name:
        network_args = ["network", "create", "--internal"]
        for k, v in labels.items():
            network_args += ["--label", k + "=" + v]
        record["network_id"] = docker([*network_args, network_name]).stdout.strip()
        atomic(state_path(root, task_id), record)
    if not calibration:
        record["watchdog"] = start_service_watchdog(root, task_id, operation_id)
        atomic(state_path(root, task_id), record)
    docker_args = [
        "create",
        "--name",
        name,
        "--user",
        "65534:65534",
        "--read-only",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--pids-limit",
        str(pids),
        *(["--cgroup-parent", request["deployment_pid_binding"]["docker_parent"]] if "deployment_pid_binding" in request else []),
        "--memory",
        str(memory),
        "--memory-swap",
        str(memory),
        "--cpus",
        str(limits["cpu_cores"]),
        *cpu_args,
        "--shm-size",
        str(space["shm"]) if calibration else "2g",
        "--network",
        network_name or "none",
        "--runtime",
        "runc",
        *(["--no-healthcheck", "--log-driver", "local", "--log-opt", "max-size=512k", "--log-opt", "max-file=1"] if operator else []),
        *(["--log-driver", "local", "--log-opt", "max-size=512k", "--log-opt", "max-file=1", "--log-opt", "compress=false",
           "--ipc", "private", "--no-healthcheck"] if calibration else ["-p", "127.0.0.1::30000"]),
        "--tmpfs",
        "/tmp:" + space["tmpfs"]["/tmp"] if calibration else "/tmp:rw,nosuid,nodev,size=1g",
        "--tmpfs",
        "/jit:" + space["tmpfs"]["/jit"] if calibration else "/jit:rw,exec,nosuid,nodev,size=1g,mode=1777",
        *(["--tmpfs", "/pilot-profile:" + PROFILE_MOUNT] if "profile_grant_id" in request else []),
        "--mount",
        "type=bind,src=" + record["model_path"] + ",dst=/model,readonly",
        *(["--mount", "type=bind,src=" + str(packages) + ",dst=/pilot-packages,readonly"] if packages else []),
        *(["--mount", "type=bind,src=" + str(operator_file) + ",dst=/pilot-packages/" + operator["module"] + ",readonly"] if operator else []),
        "--entrypoint",
        "python3",
        *args,
    ]
    for k, v in labels.items():
        docker_args += ["--label", k + "=" + v]
    for k, v in environment.items():
        docker_args += ["-e", k + "=" + v]
    if calibration:
        if cancelled(root, operation_id, request["deadline"]):
            raise InterruptedError("Calibration cancelled before container creation")
        record["create_attempted"] = True
        atomic(state_path(root, task_id), record)
    container_id = docker([*docker_args, image["Id"], *cmd[1:]]).stdout.strip()
    if calibration and not re.fullmatch(r"[0-9a-f]{64}", container_id):
        raise ValueError("Calibration container creation was not acknowledged")
    record["container_id"] = container_id
    atomic(state_path(root, task_id), record)
    if calibration:
        return record
    if operator:
        check_operator_container(inspect(container_id), record)
        if cancelled(root, operation_id, request["deadline"]):
            raise InterruptedError("Operator permission expired before container start")
    if "trial_devices" in request:
        reviewed = request["trial_devices"]
        if (not isinstance(reviewed, dict) or set(reviewed) != {"boot_id", "gpu_uuids", "min_free_mib"}
                or reviewed["boot_id"] != boot() or platform == "cuda" and visible_ids != reviewed["gpu_uuids"]
                or cancelled(root, operation_id, request["deadline"])):
            raise ValueError("Calibrated trial changed or expired before launch")
        calibration_idle(record, reviewed, per_rank=True)
        if cancelled(root, operation_id, request["deadline"]):
            raise InterruptedError("Calibrated trial expired during device verification")
    if mla_pcp:
        check_node_pcp_placement(request, visible_ids)
        if cancelled(root, operation_id, request["deadline"]):
            raise InterruptedError("MLA PCP permission expired before launch")
    if "deployment_pid_binding" in request:
        check_launch_pid_parent(request, inspect(record["container_id"]))
    docker(["start", record["container_id"]])
    return wait_for_model(root, request, operation_id, record)


PROFILE_MOUNT = "rw,nosuid,nodev,noexec,size=24m,uid=65534,gid=65534,mode=0700"
PROFILE_FILES = r"""import base64,hashlib,itertools,json,os,re,stat,sys
op,job,generation,slot,offset=sys.argv[1:]
def run():
    with_mount=os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW
    root=os.open('/pilot-profile',with_mount)
    if op=='prepare':
        os.mkdir(job,0o700,dir_fd=root)
    try:
        folder=os.open(job,with_mount,dir_fd=root)
    except FileNotFoundError:
        if op=='cleanup':return True
        raise
    info=os.fstat(folder)
    anchor=[info.st_dev,info.st_ino]
    if op=='prepare':return anchor
    if anchor!=json.loads(generation):raise ValueError('Profile directory changed')
    with os.scandir(folder) as entries:
        names=sorted(e.name for e in itertools.islice(entries,513))
    if len(names)>512:raise ValueError('Too many profile entries')
    if op=='cleanup':
        for name in names:os.unlink(name,dir_fd=folder)
        if not os.path.samestat(os.stat(job,dir_fd=root,follow_symlinks=False),info):raise ValueError('Profile directory changed')
        os.rmdir(job,dir_fd=root)
        return True
    if not 1<=len(names)<=8:raise ValueError('Invalid profile file count')
    files=[]
    for index,name in enumerate(names):
        if not re.fullmatch(r'[\w.-]{1,180}\.json(?:\.gz)?',name):raise ValueError('Unexpected profile file')
        st=os.stat(name,dir_fd=folder,follow_symlinks=False)
        if not stat.S_ISREG(st.st_mode) or st.st_nlink!=1 or not 0<st.st_size<=16<<20:raise ValueError('Invalid profile file')
        files.append(st)
    if sum(st.st_size for st in files)>16<<20:raise ValueError('Profile exceeds transfer budget')
    outputs=[]
    for index,(name,st) in enumerate(zip(names,files)):
        if op=='read' and index!=int(slot):continue
        fd=os.open(name,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=folder)
        with os.fdopen(fd,'rb') as stream:
            before=os.fstat(fd)
            if not os.path.samestat(st,before) or st.st_size!=before.st_size:raise ValueError('Profile changed')
            if op=='read':
                pos=int(offset)
                if not 0<=pos<st.st_size or pos%(512<<10):raise ValueError('Invalid profile offset')
                stream.seek(pos)
                data=stream.read(min(512<<10,st.st_size-pos))
                item=base64.b64encode(data).decode('ascii')
            else:
                content=stream.read(st.st_size+1)
                if len(content)!=st.st_size:raise ValueError('Profile changed')
                item={'file':'rank-%02d.json'%index+('.gz' if name.endswith('.gz') else ''),
                      'bytes':len(content),'sha256':hashlib.sha256(content).hexdigest()}
            after=os.fstat(fd)
            if (after.st_nlink,after.st_mtime_ns,after.st_size)!=(1,st.st_mtime_ns,st.st_size):raise ValueError('Profile changed')
            outputs.append(item)
    return outputs[0] if op=='read' else outputs
print(json.dumps(run()))"""


def profile_files(root, request):
    op, scope = request["op"], request["scope"]
    fields = {"task_id", "job_id", "candidate_digest", "container_id", "started_at", "launch_operation", "machine_identity", "boot_id", "grant_id",
              "worker_sha256", "executor_epoch"}
    if (op not in {"prepare", "manifest", "read", "cleanup"} or not isinstance(scope, dict) or set(scope) != fields
            or set(request) != ({"op", "scope", "index", "offset"} if op == "read" else {"op", "scope"})
            or any(not isinstance(scope[k], str) or not re.fullmatch(r"[a-f0-9]{32}", scope[k])
                   for k in ("task_id", "job_id", "grant_id", "launch_operation", "executor_epoch"))
            or any(not isinstance(scope[k], str) or not re.fullmatch(r"[a-f0-9]{64}", scope[k])
                   for k in ("container_id", "candidate_digest", "worker_sha256"))
            or not isinstance(scope["started_at"], str) or not 0 < len(scope["started_at"]) <= 128
            or op == "read" and (type(request["index"]) is not int or not 0 <= request["index"] < 8 or type(request["offset"]) is not int
                                or not 0 <= request["offset"] < 16 << 20 or request["offset"] % (512 << 10))):
        raise ValueError("Invalid service profile operation")
    def generation():
        if scope["worker_sha256"] != sha(Path(__file__)) or scope["executor_epoch"] != json.loads(path_in(root, "pilot-executor.json").read_bytes())["executor_epoch"]:
            raise ValueError("Service profile executor changed")
        record = json.loads(state_path(root, scope["task_id"]).read_bytes())
        obj = inspect(record["name"])
        if (not owned_container(obj, record) or not obj["State"]["Running"] or record.get("stopped") or record.get("engine") != "sglang"
                or record.get("profile_grant_id") != scope["grant_id"] or record["labels"] != launch_labels(root, scope["task_id"], scope["candidate_digest"], scope["launch_operation"])
                or not record["container_id"] == scope["container_id"] == obj["Id"] or obj["State"]["StartedAt"] != scope["started_at"]
                or record["candidate_digest"] != scope["candidate_digest"] or not scope["machine_identity"] == record["machine_identity"] == identity()
                or not scope["boot_id"] == record["boot_id"] == boot() or record.get("image_store_sha256") != (_IMAGE_STORE or {}).get("sha256")
                or obj["HostConfig"].get("Tmpfs", {}).get("/pilot-profile") != PROFILE_MOUNT
                or any(not ok for key, ok in container_contract(obj, record).items() if key != "lease" or op != "cleanup")):
            raise ValueError("Service profile scope or sandbox changed")
    path = path_in(root, "profiles/" + scope["job_id"] + ".json")
    with path_in(root, "node-mutation.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        generation()
        row = json.loads(path.read_bytes()) if path.is_file() else {}
        if op == "prepare":
            if row:
                raise ValueError("Original profile preparation already exists")
            atomic(path, {"scope": scope, "status": "preparing"}, private=True)
        elif row.get("scope") != scope or row.get("status") != "prepared":
            if op == "cleanup" and row == {"scope": scope, "status": "cleaned"}:
                return {"op": op, "scope": scope, "value": True}
            raise ValueError("Original profile preparation is unconfirmed")
        try:
            result = docker(["exec", scope["container_id"], "python3", "-I", "-B", "-c", PROFILE_FILES, op, scope["job_id"],
                            json.dumps(row.get("directory")), str(request.get("index", 0)), str(request.get("offset", 0))], check=False, timeout=20)
        except subprocess.TimeoutExpired:
            raise ValueError("Original profile file operation timed out") from None
        if result.returncode or len(result.stdout) > 750000:
            raise ValueError("Original profile file operation failed")
        value = json.loads(result.stdout)
        generation()
        if op == "prepare":
            if not isinstance(value, list) or len(value) != 2 or any(type(n) is not int or n < 0 for n in value):
                raise ValueError("Profile directory identity unavailable")
            atomic(path, {"scope": scope, "status": "prepared", "directory": value}, private=True)
            value = True
        if op == "cleanup" and value is True:
            atomic(path, {"scope": scope, "status": "cleaned"}, private=True)
        return {"op": op, "scope": scope, "value": value}


def calibration_container(obj, record, *, after_execution=False):
    if not obj or not re.fullmatch(r"[a-f0-9]{64}", str(record.get("container_id"))):
        return False
    host = obj["HostConfig"]
    checks = container_contract(obj, record)
    if after_execution:
        checks.pop("lease")
    return (all(checks.values()) and host.get("NetworkMode") == "none"
            and not host.get("PortBindings") and not host.get("PublishAllPorts") and not host.get("DeviceCgroupRules")
            and not any((obj.get("NetworkSettings", {}).get("Ports") or {}).values())
            and set(obj.get("NetworkSettings", {}).get("Networks") or {}).issubset({"none"})
            and host.get("IpcMode") == "private" and host.get("PidMode", "") == ""
            and not host.get("VolumesFrom") and not obj["Config"].get("Volumes")
            and (obj["Config"].get("Healthcheck") or {}).get("Test") in (None, ["NONE"])
            and (host.get("RestartPolicy") or {}).get("Name") in (None, "", "no")
            and all(m["Type"] == "bind" or m["Type"] == "tmpfs" and m["Destination"] in record["space"]["tmpfs"]
                    for m in obj.get("Mounts", []))
            and host.get("Tmpfs") == record["space"]["tmpfs"] and host.get("ShmSize") == record["space"]["shm"]
            and host.get("LogConfig") == {"Type": "local", "Config": {"max-size": "512k", "max-file": "1", "compress": "false"}}
            and host.get("Runtime") == "runc"
            and (not record.get("cpu_ids") or cpu_ids(host.get("CpusetCpus", "")) == record["cpu_ids"]))


def run_calibration(root, request, operation_id, record=None):
    with ExitStack() as stack:
        with mutation_lock(root):
            if cancelled(root, operation_id, request["deadline"]):
                raise InterruptedError("Calibration cancelled before start")
            if record is None:
                record = create_service(root, request, operation_id)
            obj = inspect(record["name"])
            if not calibration_container(obj, record) or obj["State"].get("Status") != "created":
                raise ValueError("Calibration container differs from the reviewed sandbox")
            samples = {"before_start": calibration_idle(record, request)}
            memory = stack.enter_context(CalibrationMemorySampler(record, request, operation_id))
            accounting = (request.get("calibration_schema"), record["platform"]) == (6, "cuda")
            before_start = calibration_accounting_mode(request["gpu_uuids"], memory.origin) if accounting else None
            if cancelled(root, operation_id, request["deadline"]):
                raise InterruptedError("Calibration cancelled before start")
            check_launch_pid_parent(request, obj)
            docker(["start", record["container_id"]])
        return observe_calibration(root, request, operation_id, record, samples, memory, before_start)


def observe_calibration(root, request, operation_id, record, samples, memory, before_start):
    container = record["container_id"]
    gpu_ids, workload = record["gpu_ids"], request["workload"]
    accounting = (request.get("calibration_schema"), record["platform"]) == (6, "cuda")
    phases = []
    rank_samples = {}
    rank_diagnostics = {}
    pool_samples = {}
    allocator = accounting or (request.get("calibration_schema"), record["platform"]) in {(4, "cuda"), (5, "musa")}
    accounting_samples = {}
    allocator_samples, generated_residency = {}, None
    request_deadline = None
    next_cgroup_sample = 0
    while not cancelled(root, operation_id, request["deadline"]):
        obj = inspect(record["name"])
        if not obj or not owned_container(obj, record):
            raise ValueError("Calibration container identity changed")
        state = obj["State"]
        if not state["Running"]:
            if state["Status"] == "exited" and state["ExitCode"] == 0 and phases == list(CALIBRATION_PHASES):
                break
            raise ValueError("Calibration container exited without the completed request")
        if time.monotonic() >= next_cgroup_sample:
            archive_startup_cgroup(root, obj, record)
            next_cgroup_sample = time.monotonic() + 1
        if request_deadline and time.monotonic() >= request_deadline:
            raise ValueError("Fixed calibration request exceeded its reviewed timeout")
        if len(phases) == len(CALIBRATION_PHASES):
            time.sleep(1)
            continue
        probe = docker(["exec", container, "python3", "-I", "-c",
                        "from pathlib import Path;p=Path('/tmp/pilot-phase');print(p.read_text() if p.is_file() else '')"],
                       timeout=8, check=False)
        phase = probe.stdout.strip() if probe.returncode == 0 else ""
        if phase and phase not in phases:
            if len(phases) >= len(CALIBRATION_PHASES) or phase != CALIBRATION_PHASES[len(phases)]:
                raise ValueError("Unexpected calibration phase")
            if phase == "loaded":
                if (record.get("cpu_ids") and container_cpu_ids(obj) != record["cpu_ids"]
                        or record.get("pid_limit") and reviewed_pid_limit(obj, record) != record["pid_limit"]):
                    raise ValueError("Calibration runtime quota changed")
            reading = calibration_memory(record["platform"], gpu_ids, request["gpu_uuids"])
            samples[phase] = reading[0] if reading else None
            if phase in {"loaded", "warmed"} or allocator:
                diagnostic = {}
                residency = calibration_rank_sample(obj, record, request["gpu_uuids"], operation_id, diagnostic)
                if phase in {"loaded", "warmed"}:
                    rank_samples[phase] = residency
                    if diagnostic:
                        rank_diagnostics[phase] = diagnostic
                    pool_samples[phase] = calibration_pool_sample(residency, operation_id)
                else:
                    generated_residency = residency
                if before_start:
                    accounting_samples[phase] = calibration_accounting_sample(residency, request['gpu_uuids'], memory.origin)
                if allocator:
                    observed = calibration_memfd_sample(residency, "pilot-allocator-" + operation_id + "-" + phase)
                    if residency and not observed and not cancelled(root, operation_id, request["deadline"]):
                        time.sleep(0.15)
                        observed = calibration_memfd_sample(residency, "pilot-allocator-" + operation_id + "-" + phase)
                    if observed:
                        allocator_samples[phase] = [{"reading": sample, "file": file} for sample, file in observed.values()]
            if cancelled(root, operation_id, request["deadline"]):
                raise InterruptedError("Calibration lease expired or was cancelled before the next phase")
            if request_deadline and time.monotonic() >= request_deadline:
                raise ValueError("Fixed calibration request exceeded its reviewed timeout")
            if phase in {"warmed", "generated"}:
                request_deadline = time.monotonic() + 100 if phase == "warmed" else None
            docker(["exec", container, "python3", "-I", "-c",
                    "import sys;from pathlib import Path;Path('/tmp/pilot-ack-'+sys.argv[1]).touch()", phase], timeout=8)
            phases.append(phase)
        time.sleep(1)
    else:
        raise InterruptedError("Calibration lease expired or was cancelled")
    memory.stop()
    log = docker(["logs", container], merge_streams=True, encoding="utf-8", errors="replace").stdout
    marker = "PILOT_CALIBRATION_" + operation_id + " "
    receipts = [line.removeprefix(marker) for line in log.splitlines() if line.startswith(marker)]
    if len(receipts) != 1 or len(receipts[0]) > 1200:
        raise ValueError("Calibration result marker absent or ambiguous")
    outputs = json.loads(receipts[0])
    if (not isinstance(outputs, list) or len(outputs) != workload["concurrency"]
            or not all(isinstance(h, str) and re.fullmatch(r"[a-f0-9]{64}", h) for h in outputs)):
        raise ValueError("Calibration result does not cover the reviewed batch")
    lines = [line for line in log.splitlines() if "Mamba Cache is allocated" in line]
    selected = "\n".join(lines) + "\n" if 0 < len(lines) <= len(gpu_ids) and all(len(line) <= 512 for line in lines) else None
    ranks = calibration_rank_receipt(log, rank_samples, record, request["gpu_uuids"], operation_id)
    with mutation_lock(root):
        if cancelled(root, operation_id, request["deadline"]):
            raise InterruptedError("Calibration cancelled before settlement")
        if not stop_service(root, request["task_id"], expected_launch=operation_id).get("stopped"):
            raise ValueError("Original calibration service receipt missing during settlement")
    trace = memory.trace(log)
    allocator_evidence = {}
    if allocator:
        raw = {"clock_origin_ns": memory.origin, "generated_residency": generated_residency, "checkpoints": allocator_samples}
        try:
            rank_allocator_high_water(raw, ranks, gpu_ids, request["gpu_uuids"], request.get("gpu_total_mib"), trace, request.get("allocator_profile"))
        except (ValueError, TypeError, KeyError):
            raw = None
        allocator_evidence["allocator_evidence"] = raw
    if accounting:
        raw = {'source': 'nvidia_smi_accounting', 'container_id': container, 'operation_id': operation_id, 'before_start': before_start,
               'checkpoints': accounting_samples}
        try:
            rank_driver_high_water(raw, ranks, gpu_ids, request['gpu_uuids'], request['gpu_total_mib'], trace)
        except (ValueError, KeyError, TypeError):
            raw = None
        allocator_evidence['accounting_evidence'] = raw
    rank_diagnostic = {}
    if ranks is None and set(rank_diagnostics) == {"loaded", "warmed"}:
        rank_diagnostic["rank_diagnostic"] = {"checkpoints": rank_diagnostics, "expected_ranks": len(gpu_ids),
            "marker_count": sum(line.startswith("PILOT_TP_RANK ") for line in log.splitlines()),
            "markers_match": bool(calibration_rank_markers(log, len(gpu_ids), operation_id))}
    return {"passed": True, "cleanup_confirmed": True, "capacity_verified": False, **rank_diagnostic,
            "node_operation_id": operation_id, "node_request_sha256": digest(request),
            "task_id": request["task_id"], "candidate_digest": record["candidate_digest"],
            "image_digest": record["image"], "model_manifest_sha256": record["model_manifest"],
            "gpu_ids": gpu_ids, "container_id": container, "machine_identity": record["machine_identity"], "boot_id": record["boot_id"],
            "workload": workload, "observations": {"output_token_sha256": outputs, "device_free_mib": samples},
            "pool_log_lines": selected, "memory_trace": trace, **allocator_evidence,
            "rank_evidence": ranks, "pool_evidence": calibration_pool_receipt(pool_samples, ranks, gpu_ids, request["gpu_uuids"], request.get("gpu_total_mib"))}


def wait_for_model(root, request, operation_id, record):
    next_sample = 0
    while not cancelled(root, operation_id, request["deadline"]):
        now = time.monotonic()
        sample_due = now >= next_sample
        result = service_identity(root, request["task_id"], startup_receipt=record if sample_due else None, initializing=True)
        if sample_due:
            next_sample = now + 2
        if (not result["passed"] or result["launch_operation"] != operation_id
                or result["container_id"] != record["container_id"] or result["config_digest"] != record["candidate_digest"]):
            raise ValueError("Node launch contract failed")
        started = result.get("started_at")
        if docker_state_time(started) and "service_started_at" not in record:
            record["service_started_at"] = started
            atomic(state_path(root, request["task_id"]), record)
        if "service_started_at" in record and record["service_started_at"] != started:
            raise ValueError("Container generation changed during launch")
        expected_pids = request.get("limits", {}).get("pid_limit")
        if not pid_limit_matches(result, expected_pids):
            raise ValueError("Node pid_limit receipt differs from the requested limit")
        try:
            conn = http.client.HTTPConnection(result["address"], result["port"], timeout=3)
            conn.request("GET", "/v1/models")
            response = conn.getresponse()
            data = json.loads(response.read())
            conn.close()
            if response.status == 200 and any(
                m.get("id") == request["model"]["id"] for m in data.get("data", [])
            ):
                if record.get("page_size") is not None:
                    verified = service_identity(root, request["task_id"])
                    if (verified.get("launch_operation") != operation_id
                            or verified.get("container_id") != result["container_id"] or verified.get("started_at") != result["started_at"]):
                        raise RuntimeError("Container changed during SGLang page_size verification")
                    if waiting_for_page_size(verified):
                        time.sleep(0.5)
                        continue
                    if not verified["passed"]:
                        raise RuntimeError("SGLang effective page_size does not match the reviewed configuration")
                    if not pid_limit_matches(verified, expected_pids):
                        raise RuntimeError("Node pid_limit receipt differs from the requested limit")
                    result = verified
                return {"passed": True, "identity": result}
        except (OSError, ValueError):
            pass
        time.sleep(0.5)
    raise InterruptedError("Launch lease expired/cancelled")


def perform(root, request, operation_id):
    action = request["action"]
    if action == "asset_prepare":
        return (
            download_model(root, request, operation_id)
            if request["kind"] == "model"
            else image_asset(root, request, operation_id)
        )
    if action in {"launch", "calibrate"}:
        return launch(root, request, operation_id)
    if action == "stop":
        expected = request.get("expected_launch")
        if not isinstance(expected, str) or (expected and not re.fullmatch(r"[a-f0-9]{32}", expected)):
            raise ValueError("Stop must identify the original launch")
        return stop_service(root, request["task_id"], expected_launch=expected)
    if action == "adapter_check":
        return check_adapter(root, request, operation_id)
    raise ValueError("Unsupported persistent node action")


def calibration_failure_log(root, request, operation_id, record):
    expected = launch_labels(root, request["task_id"], request["candidate"]["digest"], operation_id)
    if (record.get("kind") != "capacity_calibration" or record.get("labels") != expected or record.get("boot_id") != request["boot_id"]
            or record.get("machine_identity") != request["machine_identity"] or request["boot_id"] != boot()
            or request["machine_identity"] != identity() or record.get("candidate_digest") != request["candidate"]["digest"]
            or record.get("image_store_sha256") != (_IMAGE_STORE or {}).get("sha256")):
        raise ValueError("Calibration diagnostic ownership changed")
    def generation():
        obj = inspect(record["name"])
        if not calibration_container(obj, record, after_execution=True):
            raise ValueError("Calibration diagnostic container changed")
        state = obj["State"]
        status, started, oom = state.get("Status"), state.get("StartedAt"), state.get("OOMKilled")
        code = None if status == "running" else state.get("ExitCode")
        if (status not in {"running", "exited", "dead"} or state.get("Running") is not (status == "running")
                or type(oom) is not bool or not isinstance(started, str) or not 0 < len(started) <= 128
                or (status != "running" and (type(code) is not int or not 0 <= code <= 255))):
            raise ValueError("Calibration diagnostic exit state unavailable")
        return {"container_id": obj["Id"], "started_at": started, "container_state": status, "exit_code": code, "oom_killed": oom}
    original = generation()
    captured = docker(["logs", original["container_id"]], check=False, encoding="utf-8", errors="replace", timeout=8)
    if captured.returncode or generation() != original or json.loads(state_path(root, request["task_id"]).read_bytes()) != record:
        raise ValueError("Calibration diagnostic source unavailable or changed")
    archive = {**original, "node_operation_id": operation_id, "node_request_sha256": digest(request), "task_id": request["task_id"],
               "candidate_digest": request["candidate"]["digest"], "machine_identity": request["machine_identity"], "boot_id": request["boot_id"]}
    row = json.loads(journal(root, operation_id).read_bytes())
    window = row.get("startup_cgroup_v2")
    if (isinstance(window, dict) and window.get("labels") == expected and window.get("boot_id") == request["boot_id"]
            and row.get("operation_id") == operation_id and row.get("request_digest") == digest(request)
            and isinstance(window.get("binding"), dict)
            and all(window["binding"].get(key) == original[key] for key in ("container_id", "started_at"))):
        archive["cgroup_window"] = window
    for channel in ("stdout", "stderr"):
        data = getattr(captured, channel).encode("utf-8")
        tail = data[-16384:]
        archive[channel] = {"tail_b64": base64.b64encode(tail).decode("ascii"), "tail_bytes": len(tail), "limited": len(data) > len(tail)}
    path = path_in(root, "operations/" + operation_id + ".failure")
    atomic(path, archive, private=True)
    return {"status": "captured", "sha256": digest(archive)}


def calibration_recovery_receipt(root, row, include_log):
    descriptor = row.get("failure_log") or {}
    if include_log is not True or row["status"] not in {"failed", "cancelled"} or descriptor.get("status") != "captured":
        return row
    try:
        path = path_in(root, "operations/" + row["operation_id"] + ".failure")
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not 0 < info.st_size <= 65536:
            return {**row, "failure_log": {"status": "unavailable"}}
        with os.fdopen(os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)), "rb") as stream:
            if not os.path.samestat(info, os.fstat(stream.fileno())):
                return {**row, "failure_log": {"status": "unavailable"}}
            data = stream.read(65537)
        if len(data) <= 65536:
            archive = json.loads(data)
            if (archive["node_operation_id"] == row["operation_id"] and archive["node_request_sha256"] == row["request_digest"]
                    and digest(archive) == descriptor["sha256"]):
                return {**row, "failure_archive": archive}
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        pass
    return {**row, "failure_log": {"status": "unavailable"}}


def record_calibration_failure(root, task_id, operation_id, record):
    try:
        path = journal(root, operation_id)
        saved = json.loads(path.read_bytes())
        request = saved["request"]
        if (saved["operation_id"] != operation_id or request.get("action") != "calibrate" or request.get("task_id") != task_id
                or digest(request) != saved["request_digest"]):
            raise ValueError("Original calibration journal changed")
        previous = saved.get("failure_log") or {}
        if previous.get("status") == "captured":
            return previous
        if not record.get("stopped"):
            descriptor = calibration_failure_log(root, request, operation_id, record)
            atomic(path, {**saved, "failure_log": descriptor})
            return descriptor
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError):
        pass
    return {"status": "unavailable"}


def cleanup_calibration(root, request, operation_id, row):
    task_id = request["task_id"]
    row.setdefault("failure_log", {"status": "unavailable"})
    with mutation_lock(root):
        state = state_path(root, task_id)
        if state.is_file():
            record = json.loads(state.read_text())
            if (record.get("kind") != "capacity_calibration"
                    or record.get("labels") != launch_labels(root, task_id, request["candidate"]["digest"], operation_id)):
                raise ValueError("Original calibration ownership changed")
            row["failure_log"] = record_calibration_failure(root, task_id, operation_id, record)
            stop_service(root, task_id, expected_launch=operation_id)
        elif inspect("pilot-node-" + task_id[:16] + "-" + request["candidate"]["id"]):
            raise ValueError("Calibration intent missing for existing container")
        for gpu in request["gpu_ids"]:
            claim = path_in(root, "locks/" + request["recipe"]["platform"] + "-" + str(gpu) + ".json")
            if claim.is_file() and json.loads(claim.read_text()).get("operation_id") == operation_id:
                raise ValueError("Original calibration still owns a device")


def run_operation(root, operation_id):
    p = journal(root, operation_id)
    row = json.loads(p.read_text())
    request = row["request"]
    try:
        scope = request.get("distributed_run")
        if scope is not None:
            scope = distributed_scope(root, scope)
            if request.get("action") != "launch" or request.get("task_id") != scope["task_id"]:
                raise ValueError("Distributed run scope does not match launch")
            _ACTIVE_DISTRIBUTED[operation_id] = scope
        while "pid" not in row:
            if row["status"] != "submitted":
                raise ValueError("Operation claim unavailable")
            if cancelled(root, operation_id, request["deadline"]):
                raise InterruptedError("Operation cancelled/expired before claim")
            time.sleep(0.02)
            row = json.loads(p.read_text())
        if row["status"] != "submitted" or not alive(row):
            raise ValueError("Operation claim unavailable")
        row.update(status="running")
        if request["action"] == "launch":
            row.setdefault("startup_cgroup_v2", None)
        atomic(p, row)
        if request["machine_identity"] != identity() or request["boot_id"] != boot():
            raise ValueError("Node identity/boot changed")
        mutex = "node-mutation.lock"
        # Transfers have their own mutex so simultaneous downloads cannot
        # consume the same space estimate or block a GPU service cancellation.
        if request["action"] == "asset_prepare":
            mutex = "asset-preparation.lock"
        elif request["action"] == "adapter_check":
            mutex = "adapter-check.lock"
        guard = nullcontext() if request["action"] == "calibrate" else mutation_lock(root, mutex)
        with guard:
            if cancelled(root, operation_id, request["deadline"]):
                raise InterruptedError("Operation cancelled/expired")
            result = perform(root, request, operation_id)
        row = json.loads(p.read_text())
        row.update(status="completed", result=result)
    except Exception as exc:
        row = json.loads(p.read_text())
        error = str(exc)[:800]
        if request["action"] == "calibrate":
            docker_error = re.match(r"Node Docker operation failed \(exit -?\d+\)", error)
            if docker_error:
                error = docker_error[0]
            elif isinstance(exc, subprocess.TimeoutExpired):
                error = "Calibration command timed out"
        row.update(
            status="cancelled" if isinstance(exc, InterruptedError) else "failed",
            error_type=type(exc).__name__,
            error=error,
        )
        if request["action"] == "asset_prepare" and request.get("kind") == "model" and request.get("source", {}).get("kind") == "huggingface":
            if retry := model_source_retry(exc, time.time()):
                row["source_retry"] = retry
        if isinstance(exc, ServiceAlreadyOwned):
            if request["action"] == "calibrate":
                row.update(cleanup_confirmed=True, failure_log={"status": "unavailable"})
        elif request["action"] == "launch":
            try:
                intent = state_path(root, request["task_id"])
                if intent.is_file():
                    with path_in(root, "node-mutation.lock").open("a") as lock:
                        fcntl.flock(lock, fcntl.LOCK_EX)
                        if intent.is_file():
                            receipt = json.loads(intent.read_text())
                            expected = launch_labels(root, request["task_id"], request["candidate"]["digest"], operation_id)
                            if receipt.get("labels") != expected:
                                raise ValueError("Original launch has different ownership")
                            try:
                                obj = inspect(receipt["name"])
                                if obj:
                                    if (not re.fullmatch(r"[a-f0-9]{64}", receipt.get("container_id") or "")
                                            or not owned_container(obj, receipt)):
                                        raise ValueError("Original launch log identity unavailable")
                                    row["engine_log"] = docker(
                                        ["logs", "--tail", "200", obj["Id"]], merge_streams=True, encoding="utf-8", errors="replace"
                                    ).stdout[-20000:]
                            except Exception as log_error:
                                row["engine_log_error"] = type(log_error).__name__
                            stop_service(root, request["task_id"], expected_launch=operation_id)
            except Exception as cleanup:
                row.update(status="unknown", cleanup_error=type(cleanup).__name__)
        elif request["action"] == "calibrate":
            try:
                cleanup_calibration(root, request, operation_id, row)
                row["cleanup_confirmed"] = True
            except Exception as cleanup:
                row.update(status="unknown", cleanup_error=type(cleanup).__name__)
        elif request["action"] == "adapter_check":
            try:
                cleanup_adapter(root, operation_id)
            except Exception as cleanup:
                row.update(status="unknown", cleanup_error=type(cleanup).__name__)
        elif request["action"] == "asset_prepare" and request["kind"] == "image":
            if row.get("pull_started") and not row.get("pull_completed"):
                row["status"] = "unknown"
            if row.get("probe_name"):
                try:
                    obj = inspect(row["probe_name"])
                    if obj:
                        if (
                            obj["Config"].get("Labels", {}).get("pilot.asset.operation")
                            != operation_id
                        ):
                            raise ValueError("Image check ownership differs")
                        docker(["stop", "--time", "5", obj["Id"]], timeout=15)
                        docker(["rm", obj["Id"]], check=False)
                        if inspect(row["probe_name"]):
                            raise ValueError("Original image probe cleanup is unconfirmed")
                except Exception:
                    row["status"] = "unknown"
    row.update(ended_at=time.time())
    settle_operator_material(row)
    atomic(p, row)
    _ACTIVE_DISTRIBUTED.pop(operation_id, None)


def dispatch(root, action, request):
    if action == "recover_calibration":
        op, expected = request["operation_id"], request["request_sha256"]
        if not isinstance(expected, str) or not re.fullmatch(r"[a-f0-9]{64}", expected):
            raise ValueError("Invalid calibration recovery receipt")
        p = journal(root, op)
        with path_in(root, "submission.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            row = json.loads(p.read_text()) if p.is_file() else None
            if row and (row.get("operation_id") != op or row.get("request_digest") != expected
                        or row["request"].get("action") != "calibrate" or digest(row["request"]) != expected):
                raise ValueError("Calibration recovery cannot act on a different operation")
            marker = path_in(root, "operations/" + op + ".cancel")
            marker.parent.mkdir(exist_ok=True)
            marker.touch()
            if not row:
                return {"operation_id": op, "request_digest": expected, "status": "absent", "cleanup_confirmed": True}
            if row["status"] == "completed" or row["status"] in {"failed", "cancelled"} and row.get("cleanup_confirmed") is True:
                return calibration_recovery_receipt(root, row, request.get("include_failure_log"))
            if alive(row):
                raise ValueError("Original calibration is stopping; verify its receipt again")
            cleanup_calibration(root, row["request"], op, row)
            row.update(status="cancelled", cleanup_confirmed=True, reconciled_at=time.time(), error="Original calibration reclaimed")
            atomic(p, row)
            return calibration_recovery_receipt(root, row, request.get("include_failure_log"))
    if action in {"fence_distributed", "fenced_empty", "fenced_settle"}:
        with path_in(root, "submission.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if action == "fence_distributed":
                return fence_distributed(root, request["scope"])
            if action == "fenced_settle":
                return fenced_settle(root, request["scope"])
            return fenced_empty(root, request["scope"])
    if action == "lookup":
        p = journal(root, request["operation_id"])
        return json.loads(p.read_text()) if p.is_file() else None
    if action == "reconcile":
        p = journal(root, request["operation_id"])
        row = json.loads(p.read_text())
        if alive(row):
            raise ValueError("Original worker is still alive; cancel and wait")
        payload = row["request"]
        if payload["action"] == "adapter_check":
            cleanup_adapter(root, request["operation_id"])
            row.update(
                status="failed",
                reconciled_at=time.time(),
                error="Original CPU adapter worker exited; owned sandbox reclaimed",
            )
            atomic(p, row)
            return row
        if payload["action"] != "asset_prepare" or payload["kind"] != "model":
            raise ValueError(
                "Image daemon effects need separate evidence; automatic reconciliation denied"
            )
        row.update(
            status="failed",
            reconciled_at=time.time(),
            error="Owner confirmed original model worker exited; partial cache retained, never published as ready",
        )
        atomic(p, row)
        return row
    if action == "submit":
        op = request["operation_id"]
        p = journal(root, op)
        payload = request["request"]
        with path_in(root, "submission.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not p.exists() and payload.get("action") == "calibrate" and path_in(root, "operations/" + op + ".cancel").exists():
                raise ValueError("Original calibration was fenced before submission")
            scope = payload.get("distributed_run")
            if scope is not None:
                scope = distributed_scope(root, scope)
                if payload.get("action") != "launch" or payload.get("task_id") != scope["task_id"]:
                    raise ValueError("Distributed run scope does not match launch")
                if distributed_fenced(root, scope):
                    raise ValueError("Original distributed run is fenced")
                for previous_path in (root / "operations").glob("*.json") if (root / "operations").exists() else []:
                    previous = json.loads(previous_path.read_text())
                    previous_scope = previous.get("request", {}).get("distributed_run")
                    if previous_scope and previous_scope.get("run_id") == scope["run_id"]:
                        if previous_scope != scope or previous.get("operation_id") != op:
                            raise ValueError("Distributed run already owns a different operation")
            if p.exists():
                previous = json.loads(p.read_text())
                if previous.get("original_request_sha256", previous["request_digest"]) != digest(payload):
                    raise ValueError("Operation ID reused for different effects")
                return previous
            atomic(
                p,
                {
                    "operation_id": op,
                    "request": payload,
                    "request_digest": digest(payload),
                    "status": "submitted",
                    "boot_id": boot(),
                    "created_at": time.time(),
                },
            )
            process = subprocess.Popen(
                [sys.executable, __file__, "run", str(root), op, (_IMAGE_STORE or {}).get("sha256", "")],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
            row = json.loads(p.read_text())
            row.update(
                pid=process.pid,
                start_ticks=Path("/proc/" + str(process.pid) + "/stat")
                .read_text()
                .rsplit(")", 1)[1]
                .split()[19],
            )
            atomic(p, row)
            return row
    if action in {"status", "cancel"}:
        p = journal(root, request["operation_id"])
        row = json.loads(p.read_text())
        if action == "cancel":
            path_in(root, "operations/" + request["operation_id"] + ".cancel").touch()
        if row["status"] in {"running", "submitted"} and not alive(row):
            with ExitStack() as locks:
                if row["request"].get("action") == "calibrate":
                    locks.enter_context(mutation_lock(root, "submission.lock"))
                    locks.enter_context(mutation_lock(root))
                    row = json.loads(p.read_bytes())
                    if row["status"] not in {"running", "submitted"} or alive(row):
                        return row
                row.update(status="unknown", error="Original node worker absent; effects require reconciliation")
                settle_operator_material(row)
                atomic(p, row)
        return row
    if action == "service_exit":
        return {"receipt": read_service_exit(root, request)}
    if action == "identity":
        return service_identity(root, request["task_id"])
    if action == "manifest":
        return model_manifest(request["path"])
    if action == "service_profile":
        return profile_files(root, request)
    if action == "read_operator_module":
        source = read_operator_module(root, request["runtime_packages_sha256"], request["module"])
        return {"sha256": hashlib.sha256(source).hexdigest(), "source": base64.b64encode(source).decode("ascii")}
    if action == "layout_trace":
        record = json.loads(state_path(root, request["task_id"]).read_text())
        obj = inspect(record["name"])
        if (not owned_container(obj, record) or obj["Id"] != request["container_id"] or not obj["State"]["Running"]
                or record["candidate_digest"] != request["candidate_digest"]
                or not re.fullmatch("pilot-[0-9a-f]{16}-[0-9a-f]{32}", str(request["request_id"]))):
            raise ValueError("Parallel trace belongs to a different running candidate")
        rows = json.loads(docker(["exec", obj["Id"], "python3", "-I", "-B", "-c", LAYOUT_READ, request["request_id"]]).stdout)
        return {"workers": rows, "gpu_uuids": record["environment"]["CUDA_VISIBLE_DEVICES"].split(",")}
    if action == "logs":
        p = state_path(root, request["task_id"])
        if not p.exists():
            return {"text": ""}
        r = json.loads(p.read_text())
        if r.get("kind") == "capacity_calibration":
            return {"text": ""}
        obj = inspect(r["name"])
        if not obj:
            return {"text": "Container absent"}
        if not all(obj["Config"].get("Labels", {}).get(k) == v for k, v in r["labels"].items()):
            raise ValueError("Foreign container log denied")
        result = docker(["logs", "--tail", "500", obj["Id"]], check=False)
        return {"text": (result.stdout + result.stderr)[-100000:]}
    if action == "probe":
        verify_storage(root)
        executor_epoch = json.loads((root / "pilot-executor.json").read_text()).get("executor_epoch")
        if not isinstance(executor_epoch, str) or not re.fullmatch(r"[a-f0-9]{32}", executor_epoch):
            raise ValueError("Executor epoch unavailable")
        return {
            "machine_identity": identity(),
            "node_identity": node_identity(),
            "boot_id": boot(),
            "docker": docker(["version", "--format", "{{.Server.Version}}"]).stdout.strip(),
            "root": str(root),
            "asset_root": str(checked_asset_root(root, {})),
            "disk_free": shutil.disk_usage(root).free,
            "worker_sha256": sha(Path(__file__)),
            "local_asset_reuse": 1,
            "fixed_runtime_packages": 1,
            "sglang_scheduler": 1,
            "vllm_prefill_budget": 1,
            "sglang_ngram": 1,
            "sglang_sequential_weight_load": 1,
            "sglang_service_profile": 1,
            "sglang_operator_module": 1,
            "filtered_wheel_records": 1,
            "runtime_package_limits": {"bytes": MAX_PACKAGE_BYTES, "entries": MAX_PACKAGE_ENTRIES,
                                       "files": MAX_PACKAGE_FILES, "file_bytes": MAX_PACKAGE_FILE_BYTES},
            "musa_pd_device_probe": 1,
            "sglang_model_import_probe": 1,
            "executor_epoch": executor_epoch,
            **({"image_store_sha256": _IMAGE_STORE["sha256"]} if _IMAGE_STORE else {}),
        }
    if action == "export":
        return {
            "operations": [
                json.loads(p.read_text()) for p in sorted((root / "operations").glob("*.json"))
            ]
            if (root / "operations").exists()
            else [],
            "services": [
                json.loads(p.read_text()) for p in sorted((root / "services").glob("*.json"))
            ]
            if (root / "services").exists()
            else [],
            "lease": json.loads((root / "pilot-executor.json").read_text()),
        }
    if action == "cleanup_executor":
        # A package manifest preview has no job journal but holds this lock.
        # Keep the staging directory alive until the reader has released it.
        with path_in(root, "asset-preparation.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            marker = json.loads((root / "pilot-executor.json").read_text())
            if request["owner_namespace"] != marker["owner_namespace"] or not root.name.startswith(
                "pilot-"
            ):
                raise ValueError("Executor cleanup namespace mismatch")
            for p in (root / "operations").glob("*.json") if (root / "operations").exists() else []:
                row = json.loads(p.read_text())
                if row["status"] in {"submitted", "running", "unknown"} or alive(row):
                    raise ValueError("Original node operation still unsettled")
                if inspect("pilot-image-check-" + row["operation_id"][:16]):
                    raise ValueError("Original CPU check container still present")
            for p in (root / "services").glob("*.json") if (root / "services").exists() else []:
                row = json.loads(p.read_text())
                if not row.get("stopped") or inspect(row["name"]):
                    raise ValueError("Node service still present")
            target = root.resolve()
            if target != root or not target.name.startswith("pilot-") or len(target.parts) < 3:
                raise ValueError("Unsafe executor cleanup target")
            removed = release_owned_images([json.loads(p.read_text()) for p in (root / "operations").glob("*.json")])
            shutil.rmtree(target)
            return {
                "restored": True,
                "root_removed": True,
                "shared_images_preserved": True,
                "external_asset_roots_preserved": True,
                **({"image_store_sha256": _IMAGE_STORE["sha256"], "removed_image_ids": removed} if _IMAGE_STORE else {}),
            }
    if action == "resolve_image":
        reference = request["reference"]
        if not re.fullmatch(r"[A-Za-z0-9./:_@-]{3,400}", reference) or reference.startswith("-"):
            raise ValueError("Invalid registry reference")
        image = local_image(reference)
        if image is not None:
            repository = reference.split("@")[0]
            if ":" in repository.rsplit("/", 1)[-1]:
                repository = repository.rsplit(":", 1)[0]
            candidates = []
            for pinned in (image.get("RepoDigests") or []):
                repo, sep, sha256 = pinned.partition("@")
                if (sep and normalized_reference(repo) == normalized_reference(repository)
                        and re.fullmatch(r"sha256:[a-f0-9]{64}", sha256)
                        and ("@" not in reference or reference.split("@")[1] == sha256)):
                    candidates.append({"location": pinned, "architecture": image["Architecture"],
                                       "digest": sha256})
            return {"candidates": candidates, "image_id": image["Id"], "source": "local"}
        value = json.loads(
            docker(["manifest", "inspect", "--verbose", reference], timeout=45).stdout
        )
        values = value if isinstance(value, list) else [value]
        import platform

        arch = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine())
        candidates = []
        for image in values:
            d = image.get("Descriptor", {})
            if (
                re.fullmatch(r"sha256:[a-f0-9]{64}", d.get("digest", ""))
                and d.get("platform", {}).get("architecture", arch) == arch
            ):
                repository = reference.split("@")[0]
                if ":" in repository.rsplit("/", 1)[-1]:
                    repository = repository.rsplit(":", 1)[0]
                candidates.append(
                    {
                        "location": repository + "@" + d["digest"],
                        "architecture": arch,
                        "digest": d["digest"],
                    }
                )
        if not candidates:
            raise ValueError("Registry did not provide a verifiable matching image digest")
        return {"candidates": candidates}
    if action == "preview_packages":
        verify_storage(root)
        with path_in(root, "asset-preparation.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            material = request["selection"]
            return prepare_packages(root, material, material["image_id"],
                                    min(request["deadline"], time.time() + package_preview_seconds(material)), preview=True)
    raise ValueError("Unsupported node request")


def verify_storage(root):
    config = json.loads((root / "pilot-executor.json").read_text())
    if config.get("storage_devices"):
        for name, path in [("root", root), ("asset_root", checked_asset_root(root, {}))]:
            if path.stat().st_dev != config["storage_devices"][name]:
                raise ValueError("Node data mount changed; reconfigure executor")


def main():
    global _IMAGE_STORE
    action = sys.argv[1]
    root = Path(sys.argv[2])
    if (
        root != root.resolve()
        or any(p.is_symlink() for p in [root, *root.parents])
        or not (root / "pilot-executor.json").is_file()
    ):
        raise ValueError("Unregistered executor root")
    lease = json.loads((root / "pilot-executor.json").read_text())
    _IMAGE_STORE = lease.get("image_store")
    if _IMAGE_STORE and (_IMAGE_STORE.get("owner_namespace") != lease["owner_namespace"]
                         or not re.fullmatch(r"[0-9a-f]{64}", str(_IMAGE_STORE.get("sha256")))):
        raise ValueError("Malformed dedicated image store binding")
    if action in {"run", "watch"}:
        position = 4 if action == "run" else 5
        expected = sys.argv[position] if len(sys.argv) > position else ""
        if expected != (_IMAGE_STORE or {}).get("sha256", ""):
            raise ValueError("Child process cannot use a different image store")
    if lease["machine_identity"] != identity():
        raise ValueError("Executor node identity changed")
    if lease.get("node_identity") and lease["node_identity"] != node_identity():
        raise ValueError("Executor node hardware identity changed")
    verify_storage(root)
    if action == "run":
        run_operation(root, sys.argv[3])
        return
    if action == "watch":
        watch_service(root, sys.argv[3], sys.argv[4])
        return
    request = json.load(sys.stdin)
    try:
        result = {"ok": True, "value": dispatch(root, action, request)}
    except Exception as exc:
        result = {"ok": False, "error_type": type(exc).__name__, "error": str(exc)[:800]}
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
