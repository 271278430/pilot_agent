import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from pilot_infra import pd_batch_comparison as comparison
from pilot_infra import pd_source_reference as reference
from pilot_infra.pd_source_reference import export_reference
from tests.test_pd_batch_comparison import owner as owner
from tests.test_pd_batch_comparison import seed
from tests.test_pd_batch_comparison import transforms as transforms


def test_reference_replays_the_original_role_image_and_complete_node_snapshot(owner, transforms, tmp_path, capsys):
    from pilot_host.business_cli import main

    service, task = owner
    payload, observation = seed(service, task, 12)
    proof = comparison.attach_batch_material(service, task["id"], payload)
    main(["--root", str(service.root), "distributed", "export-source-reference", "--task-id", task["id"],
          "--run-id", observation.run_id, "--role", "decode", "--output", str(tmp_path)])
    result = json.loads(capsys.readouterr().out)
    data = Path(result["output"]).read_bytes()
    value = json.loads(data)
    assert result["reference_sha256"] == hashlib.sha256(data).hexdigest() and result["formal_acceptance"] is False
    assert value["role"] == "decode" and value["image_digest"] == "sha256:" + hashlib.sha256(b"image").hexdigest()
    assert value["evidence_sha256"] == proof["evidence_sha256"] and value["count"] == len(payload["roles"]["decode"]["files"])
    assert value["tree_sha256"] == comparison.digest(value["files"])
    assert value["snapshot_sha256"] == payload["roles"]["decode"]["witness"]["encoded_sha"]
    with service.store.db() as db:
        db.execute("UPDATE pd_batch_contents SET raw='[]' WHERE sha256=?", (value["tree_sha256"],))
    with pytest.raises(ValueError):
        export_reference(service.root, task["id"], observation.run_id, "decode", tmp_path)
    assert len(list(tmp_path.glob("*.json"))) == 1


def test_owner_exports_image_input_hashes_bound_to_the_replayed_staged_tree(owner, transforms, tmp_path, capsys):
    from pilot_host.business_cli import main

    service, task = owner
    payload, observation = seed(service, task, 12)
    comparison.attach_batch_material(service, task["id"], payload)
    args = ["--root", str(service.root), "distributed", "export-source-reference", "--task-id", task["id"],
            "--run-id", observation.run_id, "--role", "decode", "--output", str(tmp_path)]
    main(args)
    staged = json.loads(Path(json.loads(capsys.readouterr().out)["output"]).read_bytes())
    main([*args, "--source-view", "image_inputs"])
    image = json.loads(Path(json.loads(capsys.readouterr().out)["output"]).read_bytes())
    assert image["schema"] == 2 and staged["schema"] == 1
    assert image["files"] == staged["files"] and image["snapshot_sha256"] == staged["snapshot_sha256"]
    assert image["image_inputs"].keys() == set(comparison.FILES)
    for name, original in payload["originals"].items():
        entry = next(row for row in staged["files"] if row["path"] == name)
        assert image["image_inputs"][name] == {"bytes": len(original.encode()), "sha256": hashlib.sha256(original.encode()).hexdigest(),
                                                "staged_bytes": entry["bytes"], "staged_sha256": entry["sha256"]}
        assert entry["sha256"] != image["image_inputs"][name]["sha256"]


@pytest.mark.parametrize("source_view", ["staged_engine", "image_inputs"])
def test_concurrent_commit_cannot_substitute_rows_after_the_owner_review(owner, transforms, tmp_path, monkeypatch, source_view):
    service, task = owner
    payload, observation = seed(service, task, 12)
    comparison.attach_batch_material(service, task["id"], payload)
    with service.store.db() as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    reviewed = reference.verify_batch_material
    def overwrite(key):
        with service.store.db() as write:
            write.execute("UPDATE pd_batch_contents SET raw='[]' WHERE sha256=?", (key,))
    def change_live_store(reader, task_id, run_id, **options):
        report = reviewed(reader, task_id, run_id, **options)
        with reader.store.db() as snapshot:
            assert snapshot.in_transaction
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                snapshot.execute("UPDATE pd_batch_contents SET raw=raw")
        with ThreadPoolExecutor(max_workers=1) as other:
            other.submit(overwrite, report["engines"]["decode"]["tree_sha256"]).result(timeout=10)
        return report
    monkeypatch.setattr(reference, "verify_batch_material", change_live_store)
    receipt = export_reference(service.root, task["id"], observation.run_id, "decode", tmp_path, source_view=source_view)
    result = json.loads(Path(receipt["output"]).read_bytes())
    assert result["files"] == sorted(payload["roles"]["decode"]["files"], key=lambda row: row["path"])
    with pytest.raises(ValueError):
        reviewed(service, task["id"], observation.run_id)
