"""Owner CLI for reviewed software, network and distributed tasks in the same registries."""

import argparse
import json
from pathlib import Path

from pydantic import ValidationError

from pilot_infra.localization import public_error


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    try:
        return run(parser, argv)
    except ValidationError as error:
        parser.error(public_error(error))


def run(parser, argv):
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("category", choices=["software", "network", "distributed", "deployment", "optimization", "serving"])
    parser.add_argument("action")
    parser.add_argument("--file", type=Path)
    parser.add_argument("--task-id")
    parser.add_argument("--server-id", action="append", help="Registered node ID; repeat to filter deployment advice")
    parser.add_argument("--model-asset", help="Registered model asset ID for deployment advice")
    parser.add_argument("--context-length", type=int, help="Target context length in tokens")
    parser.add_argument("--input-tokens", type=int, help="Prompt length for each measured request")
    parser.add_argument("--output-tokens", type=int, help="Generated token limit for each measured request")
    parser.add_argument("--concurrency", type=int, help="Target concurrent request count")
    parser.add_argument("--objective", choices=["resource_efficiency", "latency", "throughput"])
    parser.add_argument("--comparison-engine", choices=["sglang", "vllm"], help="Compare measured placements using this engine")
    parser.add_argument("--single-node-gpu-count", type=int, choices=range(1, 9), help="Compare single-node layouts with exactly this many GPUs")
    parser.add_argument("--single-node-pid-limit", type=int, help="Container process and thread limit for one independently reviewed run (64–1024)")
    parser.add_argument("--host-cpu-cores", type=int)
    parser.add_argument("--host-memory-gib", type=float)
    parser.add_argument("--host-disk-gib", type=float)
    parser.add_argument("--host-duration-seconds", type=int)
    parser.add_argument("--calibration-pid-limit", type=int, choices=[640], help="Review a one-task PID comparison after a verified MUSA linker failure")
    parser.add_argument("--ttft-slo-ms", type=float, help="First-token latency target for measuring SLO-qualified requests per second")
    parser.add_argument("--pd-transport", choices=["rdma", "ssh_tcp"], help="Filter the PD candidates by transport")
    parser.add_argument("--review-digest", help="Reviewed digest for a distributed start or a saved layout comparison")
    parser.add_argument("--run-id")
    parser.add_argument("--role", choices=("prefill", "decode"), help="Measured engine role for a source reference")
    parser.add_argument("--source-view", choices=("staged_engine", "image_inputs"), help="Source identity to verify on the enrolled holder")
    parser.add_argument("--phase", choices=["warm", "cold"])
    parser.add_argument("--baseline-id")
    parser.add_argument("--baseline-job", help="Completed baseline test Job for a TP comparison")
    parser.add_argument("--candidate-job", help="Completed candidate test Job for a TP comparison")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--source-root", type=Path, help="Installed SGLang package directory for candidate export")
    parser.add_argument("--aux-protocol", choices=["source_rank_v1"], help="Versioned auxiliary frames for TP4 to TP2")
    parser.add_argument("--dp-protocol", choices=["attention_dp2_tcp_v1", "attention_dp2_gateway_v1"],
                        help="Review the two-group, one-request MUSA TCP recipe")
    args = parser.parse_args(argv)
    if args.dp_protocol and (args.category != "distributed" or args.aux_protocol or
            not (args.action in {"create", "preflight"} and args.file or args.action == "export-site-candidates")):
        parser.error("--dp-protocol applies to distributed create/preflight --file PLAN or export-site-candidates")
    if (args.category, args.action) == ("distributed", "export-source-reference"):
        options = {key for key, value in vars(args).items() if value is not None} - {"root", "category", "action"}
        if options - {"source_view"} != {"task_id", "run_id", "role", "output"}:
            parser.error("export-source-reference requires --task-id ID --run-id ID --role ROLE --output DIRECTORY")
        from pilot_infra.pd_source_reference import export_reference

        try:
            receipt = export_reference(args.root, args.task_id, args.run_id, args.role, args.output, source_view=args.source_view or "staged_engine")
        except (OSError, ValueError) as exc:
            parser.error(public_error(exc))
        print(json.dumps(receipt, ensure_ascii=False, indent=2))
        return
    if args.role is not None or args.source_view is not None:
        parser.error("--role and --source-view apply to distributed export-source-reference")
    if args.aux_protocol is not None and (args.category, args.action) != ("distributed", "export-site-candidates"):
        parser.error("--aux-protocol applies to distributed export-site-candidates")
    if args.category == "distributed" and args.action in {"site-registration", "site-save"}:
        from pilot_infra.service import InfraService

        options = {key for key, value in vars(args).items() if value is not None} - {"root", "category", "action"}
        if args.action == "site-registration" and options == {"server_id"} and len(args.server_id) == 1:
            payload = {"server_id": args.server_id[0]}
        elif args.action == "site-save" and options == {"file"}:
            payload = json.loads(args.file.read_text(encoding="utf-8-sig"))
        else:
            parser.error("Use site-registration --server-id ID or site-save --file CHANGE")
        result = InfraService(args.root, spawn_jobs=False).dispatch("distributed-" + args.action, "", "owner", payload)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return
    if args.category in {"optimization", "serving"}:
        from pilot_host.owner_rpc import owner_request

        actions = ({"inspect", "prepare", "advance"} if args.category == "optimization" else
                   {"list", "view", "create", "scale", "release", "rollback", "retire", "reconcile", "generate", "cancel",
                    "compare", "compare-step", "compare-get", "compare-list"})
        options = {key for key, value in vars(args).items() if value is not None} - {"root", "category", "action"}
        if args.action not in actions or options - {"file", "task_id"}:
            parser.error(f"Choose a supported {args.category} action with --file or --task-id")
        if args.category == "serving" and args.action.startswith("compare") and (
                args.task_id or args.action != "compare-list" and not args.file):
            parser.error("Use serving compare, compare-step or compare-get with --file, or serving compare-list")
        payload = json.loads(args.file.read_text(encoding="utf-8-sig")) if args.file else {}
        if not isinstance(payload, dict) or args.task_id and payload.get("task_id", args.task_id) != args.task_id:
            parser.error("Supply one JSON object for the selected task")
        if args.task_id:
            payload["task_id"] = args.task_id
        result = owner_request(args.root, "pilot-infra-api", f"{args.category}-{args.action}", payload, timeout=360)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return
    if args.category == "deployment":
        from pilot_infra.service import InfraService

        options = {key for key, value in vars(args).items() if value is not None} - {"root", "category", "action"}
        if args.action == "launch-baseline" and options == {"file"}:
            from pilot_host.owner_rpc import owner_request

            payload = json.loads(args.file.read_text(encoding="utf-8-sig"))
            result = owner_request(args.root, "pilot-infra-api", "launch-reviewed-baseline", payload, timeout=180)
        elif args.action == "register-operator" and options == {"file"}:
            from pilot_infra.remote_operator import register

            result = register(InfraService(args.root, spawn_jobs=False), json.loads(args.file.read_text(encoding="utf-8-sig")))
        elif args.action == "calibration-status" and options == {"task_id"}:
            result = InfraService(args.root).calibration_status(args.task_id)
        elif args.action == "compare" and options == {"baseline_job", "candidate_job"}:
            result = InfraService(args.root).dispatch("compare-deployments", "", "owner", {
                "baseline_job_id": args.baseline_job, "candidate_job_id": args.candidate_job,
            })
        elif args.action == "save-comparison" and options == {"file", "review_digest"}:
            result = InfraService(args.root).dispatch("layout-decision-save", "", "owner", {
                "query": json.loads(args.file.read_text(encoding="utf-8-sig")), "expected_sha256": args.review_digest})
        elif args.action == "saved-comparisons" and not options:
            result = InfraService(args.root).dispatch("layout-decision-list", "", "owner", {})
        elif args.action == "show-comparison" and options == {"review_digest"}:
            result = InfraService(args.root).dispatch("layout-decision-get", "", "owner", {"id": args.review_digest})
        else:
            parser.error("Use deployment launch-baseline --file REQUEST, compare --baseline-job ID --candidate-job ID, calibration-status --task-id ID, "
                         "save-comparison --file QUERY --review-digest SHA, saved-comparisons or show-comparison --review-digest SHA")
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return
    if args.baseline_job or args.candidate_job:
        parser.error("--baseline-job and --candidate-job apply only to deployment compare")
    advice = args.category == "distributed" and args.action in ("recommend", "readiness")
    filters = {key: value for key, value in (
        ("model_asset", args.model_asset), ("context_length", args.context_length), ("concurrency", args.concurrency),
        ("input_tokens", args.input_tokens), ("output_tokens", args.output_tokens),
        ("objective", args.objective), ("comparison_engine", args.comparison_engine), ("single_node_gpu_count", args.single_node_gpu_count),
        ("single_node_pid_limit", args.single_node_pid_limit), ("calibration_pid_limit", args.calibration_pid_limit), ("pd_transport", args.pd_transport), ("ttft_slo_ms", args.ttft_slo_ms)) if value is not None}
    host_limits = {key: getattr(args, "host_" + key) for key in ("cpu_cores", "memory_gib", "disk_gib", "duration_seconds")}
    if any(value is not None for value in host_limits.values()):
        if any(value is None for value in host_limits.values()) or args.single_node_gpu_count is None:
            parser.error("Select a single-node GPU count and provide all four host limits")
        filters["single_node_host_limits"] = host_limits
    if filters and not advice:
        parser.error("Deployment advice filters apply to distributed recommend or readiness")
    if advice:
        if args.server_id is not None:
            filters["server_ids"] = args.server_id
        if args.file and filters:
            parser.error("Supply deployment filters with --file or as command-line options")
        if any((args.task_id, args.run_id, args.phase, args.baseline_id)):
            parser.error("distributed recommend and readiness accept a model, node and workload selection")
    if (args.category, args.action) == ("distributed", "inspect-rdma-elf"):
        from pilot_infra.pd_rdma_candidate import inspect_elf

        options = {key for key, value in vars(args).items() if value is not None} - {"root", "category", "action"}
        if options != {"file", "review_digest"}:
            parser.error("distributed inspect-rdma-elf requires --file ENGINE.so --review-digest APPROVED_SHA256")
        try:
            receipt = inspect_elf(args.file, args.review_digest)
        except (ValueError, OSError) as exc:
            parser.error(public_error(exc))
        print(json.dumps(receipt, ensure_ascii=False, indent=2))
        return
    if (args.category, args.action) == ("distributed", "export-rdma-candidate"):
        from pilot_infra.pd_rdma_candidate import export_candidate

        options = {key for key, value in vars(args).items() if value is not None} - {"root", "category", "action"}
        if options != {"file", "source_root", "output"}:
            parser.error("distributed export-rdma-candidate requires --file MOONCAKE.tar.gz --source-root SGLANG_DIR --output NEW.zip")
        try:
            receipt = export_candidate(args.file, args.source_root, args.output)
        except (ValueError, OSError) as exc:
            parser.error(public_error(exc))
        print(json.dumps(receipt, ensure_ascii=False, indent=2))
        return
    if (args.category, args.action) == ("distributed", "export-site-runtime"):
        if args.output is None or any(v is not None for v in (args.task_id, args.file, args.server_id,
                args.review_digest, args.run_id, args.phase, args.baseline_id, args.source_root)):
            parser.error("distributed export-site-runtime requires only --output NEW.pyz")
        from pilot_infra.pd_site_candidates import export_site_runtime

        try:
            receipt = export_site_runtime(args.output)
        except (ValueError, OSError) as exc:
            parser.error(public_error(exc))
        print(json.dumps(receipt, ensure_ascii=False, indent=2))
        return
    if (args.category, args.action) == ("distributed", "export-hicache-diagnostic"):
        options = {key for key, value in vars(args).items() if value is not None} - {"root", "category", "action"}
        if options != {"source_root", "output"}:
            parser.error("distributed export-hicache-diagnostic requires --source-root SGLANG_DIR --output NEW.zip")
        from pilot_infra.pd_hicache_export import export_diagnostic

        try:
            receipt = export_diagnostic(args.source_root, args.output)
        except (ValueError, OSError) as exc:
            parser.error(public_error(exc))
        print(json.dumps(receipt, ensure_ascii=False, indent=2))
        return
    if (args.category, args.action) == ("distributed", "export-site-candidates"):
        if args.source_root is None or args.output is None or any(v is not None for v in (
                args.file, args.task_id, args.server_id, args.review_digest, args.run_id, args.phase, args.baseline_id)):
            parser.error("distributed export-site-candidates requires only --source-root SGLANG_DIR --output NEW.zip")
        from pilot_infra.pd_site_candidates import export_site_candidates

        try:
            receipt = export_site_candidates(args.source_root, args.output, aux_protocol=args.aux_protocol, dp_protocol=args.dp_protocol)
        except (ValueError, OSError) as exc:
            parser.error(public_error(exc))
        print(json.dumps(receipt, ensure_ascii=False, indent=2))
        return
    if args.source_root is not None:
        parser.error("--source-root applies to distributed export-site-candidates or export-hicache-diagnostic")
    if args.server_id is not None and not advice and (args.category, args.action) != ("distributed", "site-check"):
        parser.error("--server-id applies to distributed site-check, recommend or readiness")
    if (args.category, args.action) == ("distributed", "site-check"):
        if len(args.server_id or []) != 1 or any((args.file, args.task_id, args.review_digest, args.run_id,
                                     args.phase, args.baseline_id, args.output)):
            parser.error("distributed site-check requires only --server-id ID")
    if args.category == "distributed" and args.action in {"probe-site-lane", "online-target"}:
        if not args.task_id or any((args.file, args.server_id, args.review_digest, args.run_id,
                                    args.phase, args.baseline_id, args.output)):
            parser.error(f"distributed {args.action} requires only --task-id ID")
    if args.review_digest is not None and (args.category, args.action) != ("distributed", "start"):
        parser.error("--review-digest applies to distributed start")
    if args.output is not None and (args.category, args.action) != ("distributed", "export-state-batch"):
        parser.error("--output applies to distributed export-state-batch")
    if (args.category, args.action) == ("distributed", "verify-batch-material"):
        if not args.task_id or not args.run_id or any((args.file, args.phase, args.baseline_id)):
            parser.error("verify-batch-material requires --task-id and --run-id")
    elif (args.category, args.action) == ("distributed", "inspect") and args.run_id:
        if not args.task_id or any((args.file, args.phase, args.baseline_id)):
            parser.error("A historical inspection requires --task-id and --run-id")
    elif any((args.run_id, args.phase, args.baseline_id)) and (args.category, args.action) != ("distributed", "attach-workload"):
        parser.error("--run-id, --phase and --baseline-id apply to distributed attach-workload")
    if args.file and args.category == "distributed":
        limit_mib = 24 if args.action == "attach-batch-material" else 4
        if args.file.stat().st_size > limit_mib * 1024**2:
            parser.error(f"Distributed receipt exceeds the {limit_mib} MiB limit")
    payload = json.loads(args.file.read_text(encoding="utf-8-sig")) if args.file else {}
    if args.dp_protocol:
        if not isinstance(payload, dict) or payload.get("pd_dp_protocol", args.dp_protocol) != args.dp_protocol:
            parser.error("--dp-protocol conflicts with the plan")
        payload["pd_dp_protocol"] = args.dp_protocol
    if args.category == "software":
        from pilot_infra.build_service import BuildService

        service = BuildService(args.root)
        structured = {
            "recommend": service.recommend,
            "source-export": service.export_source,
            "source-download": lambda value: service.export_source(value, downloading=True),
            "save-profile": service.save_profile,
            "retire-profile": service.retire_profile,
            "create": service.create,
            "read": service.read,
            "write": service.edit,
            "patch": service.patch,
            "run": service.run,
        }
        target = {
            "view": service.task,
            "prepare": service.prepare,
            "freeze": service.freeze,
            "recover": service.recover,
            "cleanup": service.cleanup,
        }
        if args.action == "catalog":
            value = service.catalog()
        elif args.action in structured:
            value = structured[args.action](payload)
        elif args.action in target and args.task_id:
            value = target[args.action](args.task_id)
        else:
            parser.error("Unknown software action or missing --task-id")
    elif args.category == "distributed":
        from pilot_infra.service import InfraService

        if args.action == "export-state-batch":
            if args.output is None or args.file or args.task_id:
                parser.error("distributed export-state-batch requires --output FILE.zip")
            from pilot_infra.pd_state_batch_material import export_state_batch

            value = export_state_batch(args.output)
        elif args.action == "site-check":
            value = InfraService(args.root).dispatch("infra-distributed-site-check", "", "owner", {"server_id": args.server_id[0]})
        elif args.action in {"probe-site-lane", "online-target"}:
            from pilot_infra.distributed_contracts import DistributedInspect

            from .owner_rpc import owner_request

            target = DistributedInspect(task_id=args.task_id)
            value = owner_request(args.root, "pilot-infra-api", "distributed-" + args.action,
                                  target.model_dump(), timeout=180)
        elif advice:
            try:
                query = payload if args.file else filters
                if query.get("single_node_pid_limit") is not None and len(query.get("server_ids", [])) == 1:
                    from pilot_infra.distributed_contracts import DistributedReadiness

                    from .owner_rpc import owner_request

                    DistributedReadiness.model_validate(query)
                    value = owner_request(args.root, "pilot-infra-api", "distributed-readiness", query, timeout=180)
                    if "observe_deployment_pid_parent" in (value.get("deployment_advice") or {}).get("blocking_checks", []):
                        owner_request(args.root, "pilot-infra-api", "resource-observe",
                                      {"server_id": query["server_ids"][0], "deployment_pid_headroom": True}, timeout=180)
                        value = owner_request(args.root, "pilot-infra-api", "distributed-readiness", query, timeout=180)
                elif query.get("calibration_pid_limit") is not None:
                    from .owner_rpc import owner_request

                    previous = owner_request(args.root, "pilot-infra-api", "distributed-readiness",
                                             {k: v for k, v in query.items() if k != "calibration_pid_limit"}, timeout=180)
                    targets = (previous.get("deployment_advice", {}).get("calibration") or {}).get("targets", [])
                    sources = {(t["server_id"], t["pid_limit_failure"]["task_id"]) for t in targets if t.get("pid_limit_review_available")}
                    for server_id, task_id in sorted(sources):
                        observed = owner_request(args.root, "pilot-infra-api", "resource-observe",
                                                 {"server_id": server_id, "pid_limit_failure_task_id": task_id}, timeout=180)
                        if observed.get("ready") is not True:
                            raise ValueError("核验宿主机和原容器各父级的 PID 余量")
                    value = owner_request(args.root, "pilot-infra-api", "distributed-readiness", query, timeout=180)
                else:
                    value = InfraService(args.root).dispatch("infra-distributed-readiness", "", "owner", query)
            except ValueError as exc:
                parser.error(public_error(exc))
        elif args.action in {"create", "preflight", "adopt"} and args.file and not args.task_id:
            value = InfraService(args.root).dispatch("infra-distributed-" + args.action, "", "owner", payload)
        elif args.action in {"review", "view", "stop", "recover"} and args.task_id and not args.file:
            value = InfraService(args.root).dispatch("infra-distributed-" + args.action, "", "owner",
                                                     {"task_id": args.task_id})
        elif args.action == "start":
            from pilot_infra.distributed_contracts import DistributedTarget

            from .owner_rpc import owner_request

            if not args.task_id or not args.review_digest or args.file:
                parser.error("distributed start requires --task-id ID --review-digest DIGEST")
            target = DistributedTarget(task_id=args.task_id, expected_digest=args.review_digest)
            # The live Host also enforces the bound session policy and settings-sync exclusion.
            value = owner_request(args.root, "pilot-infra-api", "distributed-start", target.model_dump(),
                                  timeout=4 * 60 * 60 + 60)
        elif args.action == "attach-transfer-material" and args.task_id and args.file:
            from pilot_infra.distributed_service import DistributedService
            from pilot_infra.pd_transfer_material import attach_transfer_material

            value = attach_transfer_material(DistributedService(InfraService(args.root)), args.task_id, payload)
        elif args.action == "attach-batch-material" and args.task_id and args.file:
            from pilot_infra.distributed_service import DistributedService
            from pilot_infra.pd_batch_comparison import attach_batch_material

            value = attach_batch_material(DistributedService(InfraService(args.root)), args.task_id, payload)
        elif args.action == "verify-batch-material":
            from pilot_infra.distributed_service import DistributedService
            from pilot_infra.pd_batch_comparison import verify_batch_material

            value = verify_batch_material(DistributedService(InfraService(args.root)), args.task_id, args.run_id)
        elif args.action == "attach-workload-timing" and args.task_id and args.file:
            from pilot_infra.distributed_service import DistributedService
            from pilot_infra.pd_workload_timing import attach_timing

            value = attach_timing(DistributedService(InfraService(args.root)), args.task_id, payload)
        elif args.action in {"record-trial", "record-workload"} and args.file and not args.task_id:
            value = InfraService(args.root).dispatch("infra-distributed-" + args.action, "", "owner", payload)
        elif args.action == "attach-workload" and args.file and args.task_id and args.run_id and args.phase:
            from pilot_infra.distributed_service import DistributedService
            from pilot_infra.pd_workload import attach_batch

            value = attach_batch(DistributedService(InfraService(args.root)), args.task_id, args.run_id, payload,
                                 phase=args.phase, baseline_id=args.baseline_id)
        elif args.action == "verify-transfer-fixture" and args.file and not args.task_id and set(payload) == {
            "source", "destination", "ack", "expected_protocol"
        }:
            from pilot_infra.pd_transfer_probe import verify_case

            value = verify_case(**payload)
        elif (args.action == "baseline-settings" and args.file and args.task_id
              and set(payload) in ({"run_id", "duration_seconds"}, {"run_id", "duration_seconds", "retest_sampler_sha256"})):
            from pilot_infra.distributed_service import DistributedService
            from pilot_infra.pd_baseline_report import baseline_settings

            value = baseline_settings(DistributedService(InfraService(args.root)), args.task_id, **payload)
        elif args.action == "paired-settings" and args.file and args.task_id and set(payload) == {"run_id", "duration_seconds"}:
            from pilot_infra.distributed_service import DistributedService
            from pilot_infra.pd_pair_retest import paired_settings

            value = paired_settings(DistributedService(InfraService(args.root)), args.task_id, **payload)
        elif args.action == "attach-baseline-weights" and args.file and args.task_id:
            from pilot_infra.distributed_service import DistributedService
            from pilot_infra.pd_baseline_report import attach_baseline_weights

            value = attach_baseline_weights(DistributedService(InfraService(args.root)), args.task_id, payload)
        elif args.action == "verify-baseline-weights" and args.file and args.task_id and set(payload) == {"run_ids"}:
            from pilot_infra.distributed_service import DistributedService
            from pilot_infra.pd_model_verification import verify_baseline_weights

            value = verify_baseline_weights(DistributedService(InfraService(args.root)), args.task_id, payload["run_ids"])
        elif (args.action == "workload-result" and args.task_id and args.file and isinstance(payload, dict)
              and (set(payload) == {"observation_id"} or "run_id" in payload
                   and set(payload) <= {"run_id", "baseline_run_id", "objective", "retest_duration_seconds", "retest_sampler_sha256"})):
            value = InfraService(args.root).dispatch("infra-distributed-workload-result", "", "owner",
                                                    {**payload, "task_id": args.task_id})
        elif args.action == "rehearsal-material" and args.file and args.task_id:
            from pilot_infra.distributed_service import DistributedService
            from pilot_infra.pd_rehearsal import freeze_container_recipe, selected_roles

            task = DistributedService(InfraService(args.root)).get(args.task_id)
            value = {role: freeze_container_recipe(task, role, **payload)
                     for role in selected_roles(payload.get("baseline_role"))}
        elif args.action == "rehearsal-status" and args.task_id and not args.file:
            from pilot_infra.distributed_service import DistributedService

            service = DistributedService(InfraService(args.root))
            service.get(args.task_id)
            value = service.rehearsal_runs(args.task_id)
        elif (args.action == "rehearsal-layout" and args.task_id and args.file and "run_id" in payload
              and set(payload) <= {"run_id", "cpu_affinity", "baseline_role"}):
            from pilot_infra.distributed_service import DistributedService
            from pilot_infra.pd_owned_run import sandbox_layout

            value = sandbox_layout(DistributedService(InfraService(args.root)), args.task_id, **payload)
        elif (args.action in {"rehearsal-settle", "rehearsal-cleanup", "rehearsal-cleanup-plan"}
              and args.task_id and args.file and set(payload) == {"run_id"}):
            from pilot_infra import pd_owned_run
            from pilot_infra.distributed_service import DistributedService

            action = {"rehearsal-settle": pd_owned_run.settle_prepared,
                      "rehearsal-cleanup": pd_owned_run.cleanup_prepared,
                      "rehearsal-cleanup-plan": pd_owned_run.cleanup_plan_prepared}[args.action]
            value = action(DistributedService(InfraService(args.root)), args.task_id, payload["run_id"])
        elif args.action in {"probe-rdma-site", "rdma-record"} and args.task_id and not args.file:
            check = "rdma_site" if args.action == "probe-rdma-site" else "rdma_record"
            value = InfraService(args.root).dispatch("infra-distributed-probe", "", "owner", {"task_id": args.task_id, "check": check})
        elif args.action in {"inspect", "probe"} and args.task_id and not args.file:
            value = InfraService(args.root).dispatch("infra-distributed-" + args.action, "", "owner",
                                                     {"task_id": args.task_id, **({"run_id": args.run_id} if args.run_id else {})})
        else:
            parser.error("Use site-check --server-id ID, recommend|readiness [--model-asset ID] [--server-id ID] [--objective GOAL] or --file FILTERS, create|preflight --file PLAN, review|view|stop|recover --task-id ID, "
                         "probe-site-lane|probe-rdma-site|rdma-record|online-target --task-id ID, "
                         "start --task-id ID --review-digest DIGEST, inspect --task-id ID [--run-id ID], probe|rehearsal-status --task-id ID, record-trial|record-workload --file RECEIPT, "
                         "workload-result|rehearsal-material|rehearsal-layout|rehearsal-settle|rehearsal-cleanup|rehearsal-cleanup-plan --task-id ID --file JSON, "
                         "verify-transfer-fixture --file RECEIPT, export-state-batch --output FILE.zip, export-site-runtime --output NEW.pyz, "
                         "export-site-candidates or export-hicache-diagnostic --source-root SGLANG_DIR --output NEW.zip, verify-batch-material --task-id ID --run-id ID, "
                         "export-source-reference --task-id ID --run-id ID --role ROLE --output DIRECTORY [--source-view staged_engine|image_inputs], "
                         "baseline-settings|paired-settings|attach-transfer-material|attach-batch-material|attach-workload-timing|attach-baseline-weights|verify-baseline-weights --task-id ID --file JSON, "
                         "or attach-workload --task-id ID --run-id RUN --phase warm|cold --file BATCH [--baseline-id ID]")
    else:
        from pilot_infra.network_service import NetworkService

        service = NetworkService(args.root)
        if args.action == "catalog":
            value = service.list()
        elif args.action == "recommend":
            value = service.recommend(payload["server_ids"])
        elif args.action == "create":
            value = service.create(payload)
        elif args.action in {"view", "run", "cleanup"} and args.task_id:
            value = {"view": service.get, "run": service.run, "cleanup": service.cleanup}[
                args.action
            ](args.task_id)
        else:
            parser.error("Unknown network action or missing --task-id")
    print(json.dumps(value, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
