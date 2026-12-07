"""Fixed PyTorch profiler workload, shipped into the read-only checks directory."""

import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory


def operator_events(torch, device, target, x):
    from torch.utils._python_dispatch import TorchDispatchMode
    from torch.utils._pytree import tree_leaves

    events = []

    class Timer(TorchDispatchMode):
        def __torch_dispatch__(self, func, types, args=(), kwargs=None):
            kwargs = kwargs or {}
            inputs = tree_leaves((args, kwargs))
            if not any(isinstance(v, torch.Tensor) and v.device == x.device for v in inputs):
                return func(*args, **kwargs)
            if len(events) >= 128:
                raise ValueError("GPU operator profile exceeded 128 measurements")
            start, end = device.Event(enable_timing=True), device.Event(enable_timing=True)
            start.record()
            output = func(*args, **kwargs)
            end.record()
            events.append((str(func), start, end))
            return output

    with Timer():
        for _ in range(4):
            output = target.run(x)
            if not isinstance(output, torch.Tensor) or output.device != x.device:
                raise ValueError("Profile target must return a tensor on the reviewed device")
    device.synchronize()
    groups = {}
    for name, start, end in events:
        duration = 1000 * start.elapsed_time(end)
        if not 0 <= duration <= 1e15:
            raise ValueError("Invalid device event time")
        if duration > 0:
            row = groups.setdefault(name, {"category": "operator", "name": name, "count": 0, "total_us": 0.0})
            row["count"] += 1
            row["total_us"] += duration
    if not groups:
        raise ValueError("No positive device event times were recorded")
    return {"protocol": "pilot-gpu-operator-events-v1", "distinct_groups": len(groups),
            "operator_calls": sum(r["count"] for r in groups.values()),
            "event_duration_us": sum(r["total_us"] for r in groups.values()),
            "top": sorted(groups.values(), key=lambda r: (-r["total_us"], r["name"]))[:6]}


def main(platform):
    import torch
    if __package__:
        from .operator_trace import summarize_trace
    else:
        from operator_trace import summarize_trace

    if platform == "musa":
        import torch_musa  # noqa: F401  (registers the device and profiler)

    device = getattr(torch, platform)
    if not device.is_available() or device.device_count() != 1:
        raise RuntimeError("GPU profiling requires exactly one visible device")
    supported = torch.profiler.supported_activities()
    names = ("MUSA", "PrivateUse1") if platform == "musa" else ("CUDA",)
    activity = next((a for a in supported if a.name in names), None)
    sys.path.insert(0, "/workspace")
    import target

    torch.manual_seed(42)
    shape = [256, 1024]
    x = torch.randn(shape, device=platform, dtype=torch.float32)
    with torch.inference_mode(), TemporaryDirectory() as tmp:
        for _ in range(2):
            target.run(x)
        device.synchronize()
        summary, fallback = None, "no_device_activity"
        if activity is not None:
            with torch.profiler.profile(activities=[torch.profiler.ProfilerActivity.CPU, activity]) as prof:
                for _ in range(4):
                    output = target.run(x)
                    if not isinstance(output, torch.Tensor) or output.device != x.device:
                        raise ValueError("Profile target must return a tensor on the reviewed device")
                device.synchronize()
            trace = Path(tmp) / "events.json"
            prof.export_chrome_trace(str(trace))
            try:
                summary = summarize_trace(trace, top=6)
            except ValueError as exc:
                if str(exc) != "No valid GPU duration events in trace":
                    raise
            fallback = "no_kernel_events"
        if not summary or not summary["kernel_events"]:
            summary = operator_events(torch, device, target, x)
        else:
            fallback = None
    print(json.dumps({"protocol": "pilot-gpu-profile-v1", "passed": True, "platform": platform,
                      "shape": shape, "iterations": 4, "dtype": "torch.float32", "summary": summary,
                      "fallback_reason": fallback}))


if __name__ == "__main__":
    main(sys.argv[1])
