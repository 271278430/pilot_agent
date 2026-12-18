"""Human Owner CLI for the same node registry used by Pilot Web."""

import argparse
import json
from pathlib import Path

from pilot_infra.asset_service import AssetService
from pilot_infra.fleet_worker import resolve_model


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list")
    p = sub.add_parser("docker")
    p.add_argument("server_id")
    p = sub.add_parser("propose-registration", help="Submit a registration draft for Owner review in its original session")
    p.add_argument("--file", type=Path, required=True)
    file_commands = {
        "save": "save", "stack": "save_stack", "executor": "configure_executor", "check-executor": "inspect_executor",
        "prepare": "prepare", "register-proposal": "register_proposal", "retire-registration": "retire_registration",
        "review-retirement": "review_retirement", "preview-packages": "preview_packages",
    }
    for name in file_commands:
        p = sub.add_parser(name)
        p.add_argument("--file", type=Path, required=True)
    for name in ["status", "cancel", "reconcile"]:
        p = sub.add_parser(name)
        p.add_argument("operation_id")
    p = sub.add_parser("match")
    p.add_argument("server_id")
    p.add_argument("asset_id")
    p = sub.add_parser("resolve-image")
    p.add_argument("server_id")
    p.add_argument("reference")
    p = sub.add_parser("resolve-model")
    p.add_argument("repository")
    p.add_argument("--revision", default="main")
    p.add_argument(
        "--endpoint",
        choices=["https://huggingface.co", "https://hf-mirror.com"],
        default="https://huggingface.co",
    )
    p = sub.add_parser("cleanup-executor")
    p.add_argument("server_id")
    p.add_argument("--confirm-root-removal", action="store_true", required=True)
    p = sub.add_parser("fetch-wheel", help="Acquire one verified PyPI wheel in the Owner's private cache")
    p.add_argument("package")
    p.add_argument("version")
    p.add_argument("--python-tag", required=True)
    p.add_argument("--abi-tag", required=True)
    p.add_argument("--platform-tag", required=True)
    p.add_argument("--sha256", help="Additionally require this exact PyPI artifact digest")
    p.add_argument("--wheel-file", type=Path, help="Import a local wheel with --release-metadata and --sha256")
    p.add_argument("--release-metadata", type=Path, help="Local Owner-supplied copy of the PyPI release JSON")
    p = sub.add_parser("inspect-wheel", help="Compare a cached ELF member with an observed image library inventory")
    p.add_argument("filename")
    p.add_argument("--sha256", required=True)
    p.add_argument("--member", required=True)
    p.add_argument("--inventory", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.command == "propose-registration":
        from .owner_rpc import owner_request

        payload = json.loads(args.file.read_text(encoding="utf-8-sig"))
        value = owner_request(args.root, "pilot-infra-api", "asset-propose-registration", payload)
        print(json.dumps(value, ensure_ascii=False, indent=2))
        return
    if args.command == "inspect-wheel":
        from pilot_infra.wheel_abi import inspect_wheel, load_inventory

        if args.inventory.stat().st_size > 128 * 1024:
            raise ValueError("Image library inventory exceeds 128 KiB")
        value = inspect_wheel(args.root, args.filename, args.sha256, args.member,
                              load_inventory(args.inventory))
        print(json.dumps(value, ensure_ascii=False, indent=2))
        return
    if args.command == "fetch-wheel":
        from pilot_infra.wheel_cache import fetch_wheel

        value = fetch_wheel(args.root, args.package, args.version, args.python_tag, args.abi_tag,
                            args.platform_tag, sha256=args.sha256, wheel_file=args.wheel_file,
                            release_metadata=args.release_metadata)
        print(json.dumps(value, ensure_ascii=False, indent=2))
        return
    service = AssetService(args.root)
    if args.command == "list":
        value = service.catalog()
    elif args.command == "docker":
        value = service.docker_inventory({"server_id": args.server_id})
    elif args.command in file_commands:
        payload = json.loads(args.file.read_text(encoding="utf-8-sig"))
        value = getattr(service, file_commands[args.command])(payload)
    elif args.command in {"status", "cancel", "reconcile"}:
        value = service.refresh(
            args.operation_id,
            cancel=args.command == "cancel",
            reconcile=args.command == "reconcile",
        )
    elif args.command == "resolve-image":
        value = service.resolve_image({"server_id": args.server_id, "reference": args.reference})
    elif args.command == "match":
        value = service.match(args.server_id, args.asset_id)
    elif args.command == "resolve-model":
        value = resolve_model(args.endpoint, args.repository, args.revision)
    else:
        value = service.cleanup_executor({"server_id": args.server_id})
    print(json.dumps(value, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
