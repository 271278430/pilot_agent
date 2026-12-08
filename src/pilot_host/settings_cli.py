"""Owner CLI for the same settings coordinator as the Web."""

import argparse
import json
from pathlib import Path

from .owner_rpc import owner_request


def main(argv=None):
    parser = argparse.ArgumentParser(prog="pilot-harness settings")
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, help="Verify the port of this project's running Host")
    parser.add_argument(
        "operation",
        choices=[
            "view",
            "save",
            "sync",
            "test-model",
            "discover-models",
            "check-directory",
            "check-resource-directory",
        ],
    )
    parser.add_argument("--file", type=Path, help="JSON settings payload; never printed")
    parser.add_argument("--revision", type=int)
    args = parser.parse_args(argv)
    if args.operation in {"save", "sync"} and args.revision is None:
        parser.error("Use --revision from settings view")
    if (
        args.operation in {"save", "test-model", "discover-models", "check-directory", "check-resource-directory"}
        and not args.file
    ):
        parser.error("This operation requires --file")
    if args.port is not None and not 1 <= args.port <= 65535:
        parser.error("Invalid port")
    payload = json.loads(args.file.read_text(encoding="utf-8")) if args.file else {}
    if args.revision is not None:
        payload["expected_revision"] = args.revision
    value = owner_request(args.root, "pilot-host-settings-api", args.operation, payload, port=args.port)
    print(json.dumps(value, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
