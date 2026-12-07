import hashlib

import pytest

from pilot_infra.pd_staging_recovery import verified_staging_inventory

RUN = "b" * 32
SHA = hashlib.sha256(b"native-library").hexdigest()
FILES = {"code/native/engine.so": SHA, "code/native/loader.py": "a" * 64}


def inventory():
    def file(ino, data):
        return {"ino": ino, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}

    return {
        "guard": file(1, b""),
        "fenced": file(2, RUN.encode()),
        "owner.json": file(3, b"{}"),
        "code": {"ino": 4, "dir": True},
        "code/native": {"ino": 5, "dir": True},
        "code/native/engine.so": file(6, b"native-library"),
    }


def test_partial_upload_is_verified_leaf_first():
    rows = inventory()
    order = verified_staging_inventory(rows, FILES, RUN)
    assert order.index("code/native/engine.so") < order.index("code/native") < order.index("code")
    assert len(order) == len(rows)


@pytest.mark.parametrize(
    "fault", ["unknown", "modified", "fence", "inode", "parent", "type", "traversal", "collision"]
)
def test_changed_or_unreviewed_staging_fails_closed(fault):
    rows, files = inventory(), dict(FILES)
    if fault == "unknown":
        rows["scratch"] = {"ino": 7, "dir": True}
    elif fault == "modified":
        rows["code/native/engine.so"]["sha256"] = "2" * 64
    elif fault == "fence":
        rows["fenced"]["sha256"] = "3" * 64
    elif fault == "inode":
        rows["code/native"]["ino"] = rows["owner.json"]["ino"]
    elif fault == "parent":
        del rows["code/native"]
    elif fault == "type":
        rows["code/native"] = {"ino": 8, "bytes": 0, "sha256": "4" * 64}
    elif fault == "traversal":
        files["code/../private"] = "5" * 64
    elif fault == "collision":
        files["code/native"] = "6" * 64
    with pytest.raises(ValueError):
        verified_staging_inventory(rows, files, RUN)
