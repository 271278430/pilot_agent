"""Owner CLI for reviewed software, network and distributed tasks in the same registries."""

import argparse
import json
from pathlib import Path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("category", choices=["software", "network", "distributed"])
    parser.add_argument("action")
    parser.add_argument("--file", type=Path)
    parser.add_argument("--task-id")
    parser.add_argument("--run-id")
    parser.add_argument("--phase", choices=["warm", "cold"])
    parser.add_argument("--baseline-id")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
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
    payload = json.loads(args.file.read_text(encoding="utf-8")) if args.file else {}
    if args.category == "software":
        from pilot_infra.build_service import BuildService

        service = BuildService(args.root)
        structured = {
            "recommend": service.recommend,
            "source-export": service.export_source,
            "source-download": lambda value: service.export_source(value, downloading=True),
            "save-profile": service.save_profile,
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
        elif args.action == "readiness" and not args.task_id:
            value = InfraService(args.root).dispatch("infra-distributed-readiness", "", "owner", payload)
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
        elif args.action in {"inspect", "probe"} and args.task_id and not args.file:
            value = InfraService(args.root).dispatch("infra-distributed-" + args.action, "", "owner",
                                                     {"task_id": args.task_id, **({"run_id": args.run_id} if args.run_id else {})})
        else:
            parser.error("Use readiness [--file FILTERS], inspect --task-id ID [--run-id ID], probe|rehearsal-status --task-id ID, record-trial|record-workload --file RECEIPT, "
                         "workload-result|rehearsal-material|rehearsal-layout|rehearsal-settle|rehearsal-cleanup|rehearsal-cleanup-plan --task-id ID --file JSON, "
                         "verify-transfer-fixture --file RECEIPT, export-state-batch --output FILE.zip, verify-batch-material --task-id ID --run-id ID, "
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
