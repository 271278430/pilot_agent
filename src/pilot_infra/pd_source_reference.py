"""Export one role's verified engine inventory from the original Owner database."""

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import closing, nullcontext
from pathlib import Path
from types import SimpleNamespace

from .pd_batch_comparison import _content, _frozen, verify_batch_material
from .pd_site_candidates import _checked_directory, _local_path


def export_reference(root, task_id, run_id, role, output_dir, *, source_view="staged_engine"):
    if role not in {"prefill", "decode"}:
        raise ValueError("Choose the measured engine role")
    if source_view not in {"staged_engine", "image_inputs"}:
        raise ValueError("Choose the staged engine or its verified source inputs")
    root = Path(root).resolve(strict=True)
    database = root / "runs" / "pilot-infra" / "infra.sqlite3"
    if database.resolve(strict=True) != database:
        raise ValueError("Original Owner database location differs")
    target = _local_path(output_dir)
    _checked_directory(target)
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        service = SimpleNamespace(root=root, store=SimpleNamespace(db=lambda: nullcontext(db)))
        report = verify_batch_material(service, task_id, run_id, include_image_inputs=source_view == "image_inputs")
        _, _, nodes, proofs = _frozen(db, task_id, run_id)
        engine = report["engines"][role]
        binding = proofs[role]["binding"]
        material = {"schema": 1, "source": "pd_batch_proof", "role": role, "image_digest": binding["image_id"],
                    "task_id": task_id, "run_id": run_id, "server_id": nodes[role], "container_id": binding["container_id"],
                    "evidence_sha256": report["evidence_sha256"], "tree_sha256": engine["tree_sha256"],
                    "snapshot_sha256": engine["snapshot_sha256"], "count": engine["files"],
                    "files": _content(db, engine["tree_sha256"])}
        if source_view == "image_inputs":
            material.update(schema=2, image_inputs=report["image_inputs"])
    data = json.dumps(material, ensure_ascii=True, separators=(",", ":")).encode("ascii")
    sha = hashlib.sha256(data).hexdigest()
    output = target / (sha + ".json")
    fd, temporary = tempfile.mkstemp(prefix=".source-inventory-", dir=target)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if os.name == "nt":
            os.rename(temporary, output)
        else:
            os.link(temporary, output)
    finally:
        Path(temporary).unlink(missing_ok=True)
    return {"reference_sha256": sha, "tree_sha256": engine["tree_sha256"], "files": engine["files"],
            "output": str(output), **({"source_view": source_view} if source_view == "image_inputs" else {}), "formal_acceptance": False}
