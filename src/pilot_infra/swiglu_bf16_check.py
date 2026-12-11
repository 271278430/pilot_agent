import json
import statistics
import sys
from importlib.metadata import version


def verify(rows, packed):
    import torch

    if not (1 <= rows <= 8192 and 16 <= packed <= 16384 and packed % 16 == 0 and rows * packed <= 8388608):
        raise ValueError("Unsupported packed SwiGLU input")
    if version("sglang") != "0.5.17" or not torch.version.cuda or torch.version.hip or torch.cuda.device_count() != 1:
        raise RuntimeError("The benchmark requires SGLang 0.5.17 and one CUDA GPU")
    capability = torch.cuda.get_device_capability()
    if capability[0] < 8 or not torch.cuda.is_bf16_supported(including_emulated=False):
        raise RuntimeError("Native CUDA BF16 is required")
    __import__("sgl_kernel")
    native = torch.ops.sgl_kernel.silu_and_mul.default
    schema = native._schema
    if (schema.name != "sgl_kernel::silu_and_mul" or len(schema.arguments) != 2 or schema.returns
            or any(str(arg.type) != "Tensor" for arg in schema.arguments)):
        raise RuntimeError("Unsupported fused SiLU operator schema")
    writers = [i for i, arg in enumerate(schema.arguments) if arg.alias_info and arg.alias_info.is_write]
    if len(writers) != 1:
        raise RuntimeError("Cannot identify the native output argument")
    out_index = writers[0]

    def baseline(x):
        out = torch.empty((x.shape[0], x.shape[1] // 2), device=x.device, dtype=x.dtype)
        args = (out, x) if out_index == 0 else (x, out)
        native(*args)
        return out

    sys.path.insert(0, "/workspace")
    import kernel

    torch.manual_seed(42)
    torch.set_num_threads(1)
    cases = []
    inputs = [(shape, "random") for shape in dict.fromkeys(((1, 16), (17, 272), (256, 1024), (rows, packed)))]
    inputs.append(((1, 16), "signed_extremes"))
    for shape, kind in inputs:
        if kind == "signed_extremes":
            x = torch.tensor([[-80, -20, -3, -1, 0, 1, 3, 80, 7, -6, 4, -2, -7, 3, -5, -9]],
                             device="cuda", dtype=torch.bfloat16)
        else:
            x = torch.randn(shape, device="cuda", dtype=torch.bfloat16)
        original = x.clone()
        gate, up = original.double().chunk(2, dim=-1)
        oracle = gate * torch.sigmoid(gate) * up
        errors = []
        for operation in (baseline, kernel.run):
            out = operation(x)
            if (out.shape != oracle.shape or out.dtype != x.dtype or out.device != x.device
                    or not torch.equal(x, original)):
                raise ValueError("The fused gate changed its input or returned an incompatible output")
            error = ((out.double() - oracle).abs() / oracle.abs().clamp_min(1)).max().item()
            if not 0 <= error <= 1 / 128:
                raise ValueError("SwiGLU output differs from the independent FP64 reference")
            errors.append(error)
        cases.append({"shape": list(shape), "output_shape": list(oracle.shape), "case": kind, "dtype": str(x.dtype),
                      "reference_error": errors[0], "max_scaled_error": errors[1], "tolerance": 1 / 128})
    x = torch.randn((rows, packed), device="cuda", dtype=torch.bfloat16)
    for _ in range(10):
        baseline(x)
        kernel.run(x)
    torch.cuda.synchronize()

    def measure(operation):
        start, end = torch.cuda.Event(enable_timing=True), torch.cuda.Event(enable_timing=True)
        start.record()
        operation(x)
        end.record()
        end.synchronize()
        return start.elapsed_time(end)

    pairs = []
    for index in range(20):
        if index % 2:
            candidate, original = measure(kernel.run), measure(baseline)
        else:
            original, candidate = measure(baseline), measure(kernel.run)
        pairs.append([original, candidate])
    original, candidate = (statistics.median(pair[i] for pair in pairs) for i in (0, 1))
    return {"protocol": "pilot-swiglu-cuda-bf16-v1", "correctness_passed": True, "cases": cases,
            "sglang_version": version("sglang"), "native_operator": schema.name, "native_output_index": out_index,
            "native_bf16": True, "compute_capability": list(capability), "reference_dtype": "torch.float64",
            "timing_method": "cuda_events_alternating_20", "benchmark_shape": [rows, packed], "benchmark_dtype": str(x.dtype),
            "timings_ms": pairs, "baseline_ms": original, "candidate_ms": candidate, "speedup": original / candidate,
            "device": torch.cuda.get_device_name()}


if __name__ == "__main__":
    print(json.dumps(verify(int(sys.argv[1]), int(sys.argv[2])), allow_nan=False))
