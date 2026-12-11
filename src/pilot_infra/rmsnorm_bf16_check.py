import json
import statistics
import sys


def verify(rows, width):
    import torch

    if not (1 <= rows <= 8192 and 1 <= width <= 16384 and rows * width <= 8388608):
        raise ValueError("Invalid BF16 benchmark shape")
    if not torch.version.cuda or not torch.cuda.is_available():
        raise RuntimeError("CUDA is required for this BF16 benchmark")
    capability = torch.cuda.get_device_capability()
    if capability[0] < 8:
        raise RuntimeError("Native CUDA BF16 support is required")
    try:
        native = torch.cuda.is_bf16_supported(including_emulated=False)
    except (AttributeError, TypeError) as exc:
        raise RuntimeError("Installed PyTorch cannot attest native CUDA BF16 support") from exc
    if not native:
        raise RuntimeError("Native CUDA BF16 support is required")
    sys.path.insert(0, "/workspace")
    import kernel

    torch.manual_seed(42)
    torch.set_num_threads(1)

    def check(x, layout, eps=1e-6):
        original = x.clone()
        values = x.double()
        reference = values * torch.rsqrt(values.square().mean(dim=-1, keepdim=True) + eps)
        output = kernel.run(x, eps=eps)
        if output.shape != x.shape or output.dtype != x.dtype or output.device != x.device or not torch.equal(original, x):
            raise ValueError("Candidate changed the input or output contract")
        scaled_error = ((output.double() - reference).abs() / reference.abs().clamp_min(1)).max().item()
        if not 0 <= scaled_error <= 1 / 128:
            raise ValueError(f"BF16 scaled error {scaled_error} exceeds 1/128")
        return {"shape": list(x.shape), "dtype": str(x.dtype), "layout": layout, "eps": eps,
                "max_scaled_error": scaled_error, "tolerance": 1 / 128}

    def values(shape):
        return torch.randn(*shape, device="cuda", dtype=torch.bfloat16)

    cases = [check(values(shape), "contiguous") for shape in dict.fromkeys(((1, 32), (17, 137), (256, 1024), (rows, width)))]
    cases.append(check(values((137, 17)).t(), "noncontiguous"))
    cases.append(check(values((17, 137)), "custom_eps", eps=.125))
    x = values((rows, width))

    def baseline(x):
        value = x.float()
        return (value * torch.rsqrt(value.square().mean(dim=-1, keepdim=True) + 1e-6)).to(x.dtype)

    for _ in range(10):
        baseline(x)
        kernel.run(x)
    torch.cuda.synchronize()

    def measure(fn):
        start, end = torch.cuda.Event(enable_timing=True), torch.cuda.Event(enable_timing=True)
        start.record()
        fn(x)
        end.record()
        end.synchronize()
        return start.elapsed_time(end)

    pairs = []
    for i in range(20):
        if i % 2 == 0:
            original, candidate = measure(baseline), measure(kernel.run)
        else:
            candidate, original = measure(kernel.run), measure(baseline)
        pairs.append([original, candidate])
    original, candidate = (statistics.median(pair[i] for pair in pairs) for i in (0, 1))
    return {"protocol": "pilot-rmsnorm-cuda-bf16-v1", "correctness_passed": True, "cases": cases,
            "native_bf16": True, "compute_capability": list(capability), "reference_dtype": "torch.float64",
            "timing_method": "cuda_events_alternating_20", "benchmark_shape": [rows, width], "benchmark_dtype": str(x.dtype),
            "timings_ms": pairs, "baseline_ms": original, "candidate_ms": candidate, "speedup": original / candidate,
            "device": torch.cuda.get_device_name()}


if __name__ == "__main__":
    print(json.dumps(verify(int(sys.argv[1]), int(sys.argv[2])), allow_nan=False))
