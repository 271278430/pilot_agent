"""Reviewed seed and independent checks, separate from candidate source."""

from pathlib import Path

GPU_PROFILE_TEMPLATES = {"gpu_profile_cuda": "cuda", "gpu_profile_musa": "musa"}
RMS_TEMPLATES = {"rmsnorm_cuda", "rmsnorm_torch", "rmsnorm_musa", "rmsnorm_bf16_cuda"}

GPU_PROFILE_SEED = """def run(x):
    return x.square().mean(dim=-1)
"""

HTTP_SEED = """def summarize(rows):
    raise NotImplementedError("Implement request counts, failures, p95 and token throughput")
"""
HTTP_CHECK = """import json,sys,importlib.util
sys.path.insert(0,'/workspace')
import client
cases=[[],[{'ok':True,'latency_ms':10,'output_tokens':4},{'ok':False,'latency_ms':30,'output_tokens':0}],
       [{'ok':True,'latency_ms':x,'output_tokens':8} for x in range(1,21)]]
for rows in cases:
 result=client.summarize(rows,elapsed_seconds=2.0)
 assert result['attempted']==len(rows)
 assert result['successful']==sum(r['ok'] for r in rows)
 assert result['failed']==sum(not r['ok'] for r in rows)
 assert result['output_tokens']==sum(r['output_tokens'] for r in rows if r['ok'])
 assert result['request_throughput_rps']==sum(r['ok'] for r in rows)/2.0
 assert result['output_throughput_tps']==sum(r['output_tokens'] for r in rows if r['ok'])/2.0
 assert result['failure_rate']==(sum(not r['ok'] for r in rows)/len(rows) if rows else None)
 assert result['latency_p95_ms']==(sorted(r['latency_ms'] for r in rows if r['ok'])[max(0,__import__('math').ceil(.95*sum(r['ok'] for r in rows))-1)] if any(r['ok'] for r in rows) else None)
print(json.dumps({'protocol':'pilot-http-metrics-contract-v1','cases':len(cases),'passed':True}))
"""
RMS_SEED = """import torch
def run(x,eps=1e-6):
    values=x.float()
    return (values*torch.rsqrt(values.square().mean(dim=-1,keepdim=True)+eps)).to(x.dtype)
"""
RMS_NATIVE_SEED = """import torch.nn.functional as F
def run(x,eps=1e-6):
    return F.rms_norm(x,(x.shape[-1],),eps=eps)
"""
RMS_CHECK = """import json,statistics,sys,torch
sys.path.insert(0,'/workspace')
import kernel
torch.manual_seed(42);torch.set_num_threads(1)
assert torch.cuda.is_available()
cases=[]
def check(x,eps=1e-6):
 before=x.clone()
 ref=(x.double()*torch.rsqrt(x.double().square().mean(-1,keepdim=True)+eps)).to(x.dtype)
 out=kernel.run(x,eps=eps);torch.cuda.synchronize()
 assert out.shape==x.shape and out.dtype==x.dtype and torch.isfinite(out).all() and torch.equal(x,before)
 error=(out-ref).abs().max().item()
 tolerance=.003 if x.dtype==torch.float16 else .00003
 assert error<=tolerance,(tuple(x.shape),x.dtype,error,tolerance)
 return error,tolerance
for dtype in [torch.float16,torch.float32]:
 for rows,width in [(1,32),(17,137),(256,1024),(2048,4096)]:
  x=torch.randn(rows,width,device='cuda',dtype=dtype)
  error,tolerance=check(x)
  cases.append({'shape':[rows,width],'dtype':str(dtype),'max_abs_error':error,'tolerance':tolerance})
check(torch.randn(137,17,device='cuda').t())
check(torch.randn(17,137,device='cuda'),eps=.125)
x=torch.randn(2048,4096,device='cuda',dtype=torch.float16)
def reference(x):
 v=x.float();return (v*torch.rsqrt(v.square().mean(-1,keepdim=True)+1e-6)).to(x.dtype)
for _ in range(10):reference(x);kernel.run(x)
torch.cuda.synchronize()
def measure(fn):
 start,end=torch.cuda.Event(enable_timing=True),torch.cuda.Event(enable_timing=True)
 start.record();fn(x);end.record();end.synchronize()
 return start.elapsed_time(end)
pairs=[]
for i in range(20):
 if i%2==0:b,c=measure(reference),measure(kernel.run)
 else:c,b=measure(kernel.run),measure(reference)
 pairs.append([b,c])
baseline=statistics.median(p[0] for p in pairs);candidate=statistics.median(p[1] for p in pairs)
print(json.dumps({'protocol':'pilot-rmsnorm-cuda-v2','correctness_passed':True,'cases':cases,
                 'extra_cases':['noncontiguous','custom_eps'],'timing_method':'cuda_events_alternating_20',
                 'benchmark_shape':[2048,4096],'benchmark_dtype':'torch.float16','timings_ms':pairs,
                 'baseline_ms':baseline,'candidate_ms':candidate,'speedup':baseline/candidate,
                 'device':torch.cuda.get_device_name(0)}))
"""
# MUSA does not generally support float64 on device. Compute the oracle on
# CPU and copy it back; the measured candidate still runs only on the GPU.
RMS_MUSA_CHECK = (RMS_CHECK
                  .replace("import json,statistics,sys,torch", "import json,statistics,sys,torch,torch_musa")
                  .replace("torch.cuda", "torch.musa")
                  .replace("device='cuda'", "device='musa'")
                  .replace("ref=(x.double()*torch.rsqrt(x.double().square().mean(-1,keepdim=True)+eps)).to(x.dtype)",
                           "cpu=x.cpu().double()\n ref=(cpu*torch.rsqrt(cpu.square().mean(-1,keepdim=True)+eps)).to(x.dtype).to(x.device)")
                  .replace("pilot-rmsnorm-cuda-v2", "pilot-rmsnorm-musa-v1")
                  .replace("cuda_events_alternating_20", "musa_events_alternating_20"))
PROFILE_SEED = """def work():
    return sum(x*x for x in range(100000))
"""
PROFILE_CHECK = """import cProfile,io,json,pstats,sys
sys.path.insert(0,'/workspace');import target
profiler=cProfile.Profile();result=profiler.runcall(target.work)
assert result==sum(x*x for x in range(100000))
stream=io.StringIO();pstats.Stats(profiler,stream=stream).sort_stats('cumulative').print_stats(10)
print(json.dumps({'protocol':'pilot-cpu-profile-v1','passed':True,'profile':stream.getvalue()}))
"""


def valid_bf16_shape(shape):
    return (isinstance(shape, list) and len(shape) == 2 and all(type(n) is int for n in shape)
            and 1 <= shape[0] <= 8192 and 1 <= shape[1] <= 16384 and shape[0] * shape[1] <= 8388608)


def material(template, python, benchmark_shape=None):
    from .pd_template import CHECK, SEED
    if template == "rmsnorm_bf16_cuda":
        if not valid_bf16_shape(benchmark_shape):
            raise ValueError("BF16 基准形状须为两维，最多 8192 行、16384 列和 8388608 个元素")
        check = Path(__file__).with_name("rmsnorm_bf16_check.py").read_text(encoding="utf-8")
        return {"kind": "operator", "platform": "cuda", "files": {"kernel.py": RMS_NATIVE_SEED},
                "checks": {"verify.py": check}, "steps": [{"stage": "operator_validation",
                    "argv": [python, "-B", "/checks/verify.py", *map(str, benchmark_shape)], "timeout": 60}]}
    if template in GPU_PROFILE_TEMPLATES:
        platform = GPU_PROFILE_TEMPLATES[template]
        checks = {name: Path(__file__).with_name(source).read_text(encoding="utf-8")
                  for name, source in (("verify.py", "gpu_profile_check.py"), ("operator_trace.py", "operator_trace.py"))}
        return {"kind": "profile", "platform": platform, "files": {"target.py": GPU_PROFILE_SEED},
                "checks": checks, "steps": [{"stage": "profile_validation",
                    "argv": [python, "-B", "/checks/verify.py", platform], "timeout": 60}]}
    specs = {
        "http_metrics": ("script", "cpu", {"client.py": HTTP_SEED}, {"verify.py": HTTP_CHECK}),
        "rmsnorm_cuda": ("operator", "cuda", {"kernel.py": RMS_SEED}, {"verify.py": RMS_CHECK}),
        "rmsnorm_torch": ("operator", "cuda", {"kernel.py": RMS_NATIVE_SEED}, {"verify.py": RMS_CHECK}),
        "rmsnorm_musa": ("operator", "musa", {"kernel.py": RMS_NATIVE_SEED}, {"verify.py": RMS_MUSA_CHECK}),
        "cpu_profile": (
            "profile",
            "cpu",
            {"target.py": PROFILE_SEED},
            {"verify.py": PROFILE_CHECK},
        ),
        "pd_vllm_shared": ("pd", "cuda", {"scope.py": SEED}, {"verify.py": CHECK}),
    }
    kind, platform, files, checks = specs[template]
    return {
        "kind": kind,
        "platform": platform,
        "files": files,
        "checks": checks,
        "steps": [
            {
                "stage": kind + "_validation",
                "argv": [python, "-B", "/checks/verify.py"],
                "timeout": 500 if kind == "pd" else 60,
            }
        ],
    }
