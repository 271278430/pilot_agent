"""Check the contents of a fenced PD staging directory before container creation."""

import hashlib
import re
from pathlib import PurePosixPath


def verified_staging_inventory(observed, approved_files, run_id):
    """Validate a complete inventory against already approved file digests; return leaf-first removal order."""
    if (
        not isinstance(run_id, str)
        or not re.fullmatch(r"[0-9a-f]{32}", run_id)
        or type(approved_files) is not dict
        or not 1 <= len(approved_files) <= 64
        or type(observed) is not dict
        or not 3 <= len(observed) <= 160
    ):
        raise ValueError("Missing run identity or bounded pre-start inventory")
    metadata = {"owner.json", "guard", "fenced"}
    folders = set()
    for name, checksum in approved_files.items():
        if (
            not isinstance(name, str)
            or not re.fullmatch(r"code(?:/[A-Za-z0-9_.-]{1,180}){1,8}", name)
            or set(name.split("/")) & {".", ".."}
            or not isinstance(checksum, str)
            or not re.fullmatch(r"[0-9a-f]{64}", checksum)
        ):
            raise ValueError("Invalid approved staging material")
        folders.update(p.as_posix() for p in PurePosixPath(name).parents if p != PurePosixPath("."))
    if (
        folders & approved_files.keys()
        or not metadata <= observed.keys()
        or not observed.keys() <= metadata | folders | approved_files.keys()
    ):
        raise ValueError("Staging contains objects outside the approved manifest")
    expected_digests = {
        **approved_files,
        "guard": hashlib.sha256(b"").hexdigest(),
        "fenced": hashlib.sha256(run_id.encode("ascii")).hexdigest(),
    }
    inodes = set()
    for name, row in observed.items():
        if (
            type(row) is not dict
            or type(row.get("ino")) is not int
            or row["ino"] <= 0
            or row["ino"] in inodes
        ):
            raise ValueError("Staging object has no unique identity")
        inodes.add(row["ino"])
        parent = PurePosixPath(name).parent.as_posix()
        if parent != "." and parent not in observed:
            raise ValueError("Staging object has no verified parent")
        if name in folders:
            if set(row) != {"ino", "dir"} or row["dir"] is not True:
                raise ValueError("Staging parent is not the observed directory")
        elif (
            set(row) != {"ino", "bytes", "sha256"}
            or type(row["bytes"]) is not int
            or not 0 <= row["bytes"] <= 96 * 1024**2
            or not isinstance(row["sha256"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", row["sha256"])
            or name in expected_digests
            and row["sha256"] != expected_digests[name]
        ):
            raise ValueError("Pre-start file differs from the reviewed material")
    material = sorted(
        observed.keys() - metadata, key=lambda name: (-len(PurePosixPath(name).parts), name)
    )
    return [*material, "owner.json", "guard", "fenced"]
