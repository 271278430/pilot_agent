"""Fixed upstream command vectors for reviewed two-node recipes; never execute shell."""

import json

from .distributed_contracts import DistributedPlan
from .fleet_worker import parallel_args, parallel_environment
from .pd_site_protocol import AUX_TCP_ENV, head_slice_fanout, ranked_aux_contraction

PD_SITE_CHECKS = {
    "review_musa_tcp_site": "核验两端 MUSA SSH/TCP 站点、独立观察服务和本次授权。",
    "verify_rdma_site_backend": "核对两端已登记的 VF、受管模型运行库和逐请求采集能力。",
    "verify_pd_platform_backend": "为这组设备核验支持所选传输的 PD 站点后端。",
    "select_pd_transport": "选择与两端设备及接入方式匹配的 PD 传输。",
}


def pd_site_check(transport, platforms):
    if transport == "rdma":
        return "verify_rdma_site_backend"
    if transport == "ssh_tcp":
        return "review_musa_tcp_site" if list(platforms) == ["musa", "musa"] else "verify_pd_platform_backend"
    return "select_pd_transport"


def rdma_argument(node, runtime):
    devices = node.rdma_devices or ([node.rdma_device] if node.rdma_device else [])
    if runtime and runtime.environment and runtime.environment.disaggregation_gpu_mapping:
        # The isolated runtime must prove that its logical GPU ordering matches
        # this reviewed physical order before it can execute the command.
        return json.dumps({str(index): device for index, device in enumerate(devices)}, separators=(",", ":"))
    return ",".join(devices)


def render_commands(raw):
    plan = DistributedPlan.model_validate(raw)
    if plan.pd_parallel is not None and not (plan.pd_runtime or plan.pd_dp_protocol):
        raise ValueError("PD并行配置仅记录需求，尚无经核验的执行配方")
    if plan.pd_runtime is not None:
        return render_parallel_commands(plan)
    nodes = {node.role: node for node in plan.nodes}
    model = plan.served_model_name
    if plan.mode == "sglang_pd":
        prefill, decode = nodes["prefill"], nodes["decode"]
        addresses = ({"prefill": "127.0.0.2", "decode": "127.0.0.3"}
                     if plan.pd_transport == "ssh_tcp" else
                     {"prefill": prefill.address, "decode": decode.address})
        commands = {}
        for node in (prefill, decode):
            fraction, requests = plan.pd_memory_fraction or 0.18, plan.max_concurrency
            if plan.pd_dp_protocol:
                parallel = plan.pd_parallel
                fraction = parallel.prefill_memory_fraction if node.role == "prefill" else parallel.decode_memory_fraction
                requests = parallel.prefill_max_running_requests if node.role == "prefill" else parallel.decode_max_running_requests
            commands[node.role] = [
                "python3", "-m", "sglang.launch_server", "--model-path", "/model",
                "--served-model-name", model, "--host", addresses[node.role], "--port", str(node.ports["api"]),
                "--disaggregation-mode", node.role, "--disaggregation-transfer-backend", "mooncake",
                "--disaggregation-bootstrap-port", str(prefill.ports["bootstrap"]),
                "--tp-size", str(len(node.gpu_ids)), "--context-length", str(plan.context_length),
                # Match the fraction admitted by the legacy static preflight;
                # leaving it to the engine default could exceed that review.
                "--mem-fraction-static", str(fraction),
                "--max-running-requests", str(requests), "--load-balance-method", "round_robin",
            ]
            if plan.pd_dp_protocol:
                commands[node.role] += ["--dp-size", "2", "--ep-size", "1", "--pp-size", "1", "--enable-dp-attention",
                                        "--dist-init-addr", "127.0.0.1:" + str(node.ports["dist_init"]),
                                        "--page-size", "1", "--dtype", "bfloat16", "--disable-radix-cache"]
            if plan.pd_transport == "rdma":
                commands[node.role] += ["--disaggregation-ib-device", ",".join(node.rdma_devices) if node.rdma_devices else node.rdma_device]
            if node.role == "decode" and plan.pd_decode_radix_cache:
                commands[node.role].append("--disaggregation-decode-enable-radix-cache")
        commands["router"] = [
            "python3", "-m", "sglang_router.launch_router", "--pd-disaggregation",
            "--prefill", f"http://{addresses['prefill']}:{prefill.ports['api']}", str(prefill.ports["bootstrap"]),
            "--decode", f"http://{addresses['decode']}:{decode.ports['api']}",
            "--host", "127.0.0.1", "--port", str(prefill.ports["router"]),
        ]
        return commands

    head, worker = nodes["head"], nodes["worker"]
    ray_addresses = {node.role: plan.ray_site[node.role + "_address"] if plan.ray_site else node.address for node in plan.nodes}

    def ray(node):
        ports = node.ports
        return [
            "python3", "-m", "ray.scripts.scripts", "start", "--block",
            "--node-ip-address", ray_addresses[node.role], "--num-cpus", str(node.limits.cpu_cores),
            "--num-gpus", str(len(node.gpu_ids)), "--temp-dir", "/runtime/ray",
            "--node-manager-port", str(ports["node_manager"]),
            "--object-manager-port", str(ports["object_manager"]),
            "--dashboard-agent-listen-port", str(ports["agent_http"]),
            "--dashboard-agent-grpc-port", str(ports["agent_grpc"]),
            "--runtime-env-agent-port", str(ports["runtime_env"]),
            "--metrics-export-port", str(ports["metrics"]),
            "--worker-port-list", ",".join(str(ports[f"worker_{i}"]) for i in range(1, 1 + sum(k.startswith("worker_") for k in ports))),
        ]

    head_command = ray(head) + ["--head", "--port", str(head.ports["gcs"]),
                                "--include-dashboard", "false", "--dashboard-host", "127.0.0.1",
                                "--dashboard-port", str(head.ports["dashboard"]),
                                "--ray-client-server-port", str(head.ports["ray_client"])]
    worker_command = ray(worker) + ["--address", f"{ray_addresses['head']}:{head.ports['gcs']}"]
    if plan.ray_site:
        for command in (head_command, worker_command):
            command += ["--object-store-memory", str(128 * 1024**2)]
    count = sum(len(node.gpu_ids) for node in plan.nodes)
    if plan.mode == "sglang_ray":
        serve = ["python3", "-m", "sglang.launch_server", "--model-path", "/model",
                 "--served-model-name", model, "--host", "127.0.0.1", "--port", str(head.ports["api"]),
                 "--use-ray", "--nnodes", "2", "--tp-size", str(count), "--nccl-port", str(head.ports["nccl"]),
                 "--context-length", str(plan.context_length), "--mem-fraction-static", str(plan.ray_memory_fraction),
                 "--max-running-requests", str(plan.max_concurrency)]
    else:
        serve = ["python3", "-m", "vllm.entrypoints.openai.api_server", "--model", "/model",
                 "--served-model-name", model, "--host", "127.0.0.1", "--port", str(head.ports["api"]),
                 "--distributed-executor-backend", "ray",
                 *parallel_args(plan.ray_parallel.model_dump() if plan.ray_parallel else None, count, "vllm"),
                 "--max-model-len", str(plan.context_length), "--gpu-memory-utilization", str(plan.ray_memory_fraction),
                 "--max-num-seqs", str(plan.max_concurrency)]
        if plan.ray_site:
            serve += ["--worker-cls", "pilot_ray_worker.PilotWorker", "--enable-request-id-headers",
                      "--load-format", "safetensors", "--enforce-eager"]
    return {"head": head_command, "worker": worker_command, "serve": serve}


def render_parallel_commands(plan):
    """Render structured multi-DP arguments; this is not an execution grant."""
    runtime, parallel = plan.pd_runtime, plan.pd_parallel
    nodes = {node.role: node for node in plan.nodes}
    prefill, decode = nodes["prefill"], nodes["decode"]
    addresses = ({"prefill": "127.0.0.2", "decode": "127.0.0.3"}
                 if plan.pd_transport == "ssh_tcp" else
                 {"prefill": prefill.address, "decode": decode.address})
    commands = {}
    for node in (prefill, decode):
        is_prefill = node.role == "prefill"
        command = ["python3", "-m", "sglang.launch_server", "--model-path", "/model",
                   "--served-model-name", plan.served_model_name, "--host", addresses[node.role],
                   "--port", str(node.ports["api"]), "--disaggregation-mode", node.role,
                   "--disaggregation-transfer-backend", "mooncake", "--disaggregation-bootstrap-port",
                   str(prefill.ports["bootstrap"]), "--tp-size", str(len(node.gpu_ids)),
                   "--dp-size", str(parallel.dp_size), "--ep-size", str(parallel.ep_size),
                   "--pp-size", "1", "--moe-dense-tp-size", str(runtime.moe_dense_tp_size),
                   "--nnodes", "1", "--node-rank", "0", "--dist-init-addr",
                   "127.0.0.1:" + str(node.ports["dist_init"]), "--context-length", str(plan.context_length),
                   "--mem-fraction-static", str(parallel.prefill_memory_fraction if is_prefill else parallel.decode_memory_fraction),
                   "--max-running-requests", str(parallel.prefill_max_running_requests if is_prefill else parallel.decode_max_running_requests),
                   "--attention-backend", runtime.attention_backend,
                   "--linear-attn-backend", runtime.linear_attention_backend,
                   "--mm-attention-backend", runtime.mm_attention_backend,
                   "--moe-runner-backend", runtime.moe_runner_backend,
                   "--sampling-backend", runtime.sampling_backend, "--tokenizer-backend", runtime.tokenizer_backend,
                   "--mamba-ssm-dtype", runtime.mamba_ssm_dtype,
                   "--chunked-prefill-size", str(runtime.prefill_chunked_size if is_prefill else runtime.decode_chunked_size)]
        for enabled, flag in ((parallel.dp_attention, "--enable-dp-attention"),
                              (parallel.dp_lm_head, "--enable-dp-lm-head"),
                              (runtime.trust_remote_code, "--trust-remote-code"),
                              (runtime.disable_overlap_schedule, "--disable-overlap-schedule"),
                              (runtime.disable_piecewise_cuda_graph, "--disable-piecewise-cuda-graph"),
                              (runtime.prefill_disable_cuda_graph if is_prefill else runtime.decode_disable_cuda_graph,
                               "--disable-cuda-graph")):
            if enabled:
                command.append(flag)
        if parallel.moe_a2a_backend == "deepep":
            command += ["--moe-a2a-backend", "deepep", "--deepep-mode",
                        runtime.prefill_deepep_mode if is_prefill else runtime.decode_deepep_mode]
        if plan.pd_transport == "rdma":
            command += ["--disaggregation-ib-device", rdma_argument(node, runtime)]
        if is_prefill:
            command += ["--load-balance-method", "round_robin", "--schedule-conservativeness",
                        str(runtime.prefill_schedule_conservativeness)]
            if runtime.prefill_mamba_scheduler is not None:
                command += ["--mamba-scheduler-strategy", runtime.prefill_mamba_scheduler]
            if runtime.prefill_cache_report:
                command.append("--enable-cache-report")
            if runtime.prefill_deepep_config is not None:
                command += ["--deepep-config", "/config/deepep.json"]
        else:
            command += ["--decode-log-interval", str(runtime.decode_log_interval)]
            if runtime.decode_round_robin_balance:
                command.append("--prefill-round-robin-balance")
            if runtime.decode_cuda_graph_batch_sizes:
                command += ["--cuda-graph-bs", *map(str, runtime.decode_cuda_graph_batch_sizes)]
            if runtime.nextn is not None:
                command += ["--speculative-algorithm", "NEXTN", "--speculative-num-steps", str(runtime.nextn.steps),
                            "--speculative-eagle-topk", str(runtime.nextn.eagle_topk),
                            "--speculative-num-draft-tokens", str(runtime.nextn.draft_tokens)]
        commands[node.role] = command
    commands["router"] = ["python3", "-m", "sglang_router.launch_router", "--pd-disaggregation",
                          "--prefill", f"http://{addresses['prefill']}:{prefill.ports['api']}", str(prefill.ports["bootstrap"]),
                          "--decode", f"http://{addresses['decode']}:{decode.ports['api']}",
                          "--host", "127.0.0.1", "--port", str(prefill.ports["router"]),
                          "--request-timeout-secs", str(runtime.router_request_timeout_seconds),
                          "--worker-startup-timeout-secs", str(runtime.router_startup_timeout_seconds)]
    if runtime.router_mini_lb:
        commands["router"].append("--mini-lb")
    return commands


def render_materials(raw):
    """Render bounded task-owned configuration from the reviewed structured plan."""
    plan = DistributedPlan.model_validate(raw)
    runtime = plan.pd_runtime
    if runtime is None or runtime.prefill_deepep_config is None:
        return {}
    data = json.dumps(runtime.prefill_deepep_config.model_dump(), sort_keys=True, separators=(",", ":"))
    return {"prefill": {"/config/deepep.json": data}}


def review_material(raw, *, commands=None, environment=None, site=False):
    material = {"commands": render_commands(raw) if commands is None else commands,
                "environment": render_environment(raw) if environment is None else environment}
    if site and raw["mode"] == "sglang_pd":
        base = material["environment"]
        material["environment"] = {**base, **{role: {**base.get(role, {}), AUX_TCP_ENV: "1"} for role in ("prefill", "decode")}}
        if head_slice_fanout(raw) or ranked_aux_contraction(raw):
            commands = material["commands"]
            material["commands"] = {**commands, **{role: [*commands[role], "--page-size", str(raw.get("pd_page_size", 1)), "--dtype", "bfloat16"]
                                                   for role in ("prefill", "decode")}}
    if raw.get("ray_site"):
        from .ray_site import source_digests

        material["runtime_sources"] = source_digests(online=bool(raw.get("ray_online_serving")))
    generated = render_materials(raw)
    if generated:
        material["files"] = generated
    return material


def render_environment(raw):
    """Return fixed PD transport settings bound to the same review as argv."""
    plan = DistributedPlan.model_validate(raw)
    if plan.ray_parallel:
        shared = parallel_environment(plan.ray_parallel.model_dump())
        return {role: dict(shared) for role in ("head", "worker", "serve")} if shared else {}
    environment = {}
    if plan.mode == "sglang_pd" and plan.pd_transport == "ssh_tcp":
        no_proxy = "127.0.0.1,127.0.0.2,127.0.0.3,localhost"
        environment = {
        role: {"MC_FORCE_TCP": "1", "MOONCAKE_PROTOCOL": "tcp", "SGLANG_HOST_IP": address,
               "NO_PROXY": no_proxy, "no_proxy": no_proxy}
        for role, address in (("prefill", "127.0.0.2"), ("decode", "127.0.0.3"))
        } | {"router": {"NO_PROXY": no_proxy, "no_proxy": no_proxy}}
    runtime = plan.pd_runtime
    if runtime is not None and runtime.environment is not None:
        options = runtime.environment
        for node in plan.nodes:
            value = environment.setdefault(node.role, {})
            # An explicit JSON map does not depend on the legacy round-robin
            # environment switch, whose semantics differ across versions.
            value.update({"SGLANG_DISAGGREGATION_MAPPING_IB_DEVICE_TO_GPU": "0",
                          "SGLANG_DISAGGREGATION_QUEUE_SIZE": str(options.disaggregation_queue_size),
                          "SGLANG_DISAGGREGATION_THREAD_POOL_SIZE": str(options.disaggregation_thread_pool_size),
                          "SGLANG_DEEPEP_BF16_DISPATCH": str(int(options.deepep_bf16_dispatch)),
                          "MUSA_ENABLE_LLC_OPT": str(int(options.musa_enable_llc_opt)),
                          "MUSA_LAUNCH_BLOCKING": str(int(options.musa_launch_blocking))})
            if plan.pd_transport == "rdma":
                value["SGLANG_DISAGGREGATION_IB_DEVICES"] = ",".join(node.rdma_devices) if node.rdma_devices else node.rdma_device
    return environment
