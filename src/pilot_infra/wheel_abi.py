"""Compare a cached Linux wheel's ELF requirements with a named image inventory."""

import hashlib
import io
import json
import re
import zipfile
from pathlib import PurePosixPath

from elftools.elf.elffile import ELFFile
from packaging.utils import parse_wheel_filename

from pilot_core.storage import StorageLayout
from repopilot.storage import atomic_json

from .store import digest
from .wheel_cache import BASE


def inspect_wheel(root, filename, checksum, member, inventory):
    """Static inspection of one selected binary. The inventory is supplied by the Owner."""
    if (not re.fullmatch(r"[a-f0-9]{64}", checksum)
            or not re.fullmatch(r"[a-zA-Z0-9_+.-]{1,230}\.whl", filename)):
        raise ValueError("Expected a cached wheel filename and SHA-256")
    parse_wheel_filename(filename)
    if (not isinstance(member, str) or len(member) > 512 or "\\" in member
            or any(part in ("", ".", "..") for part in member.split("/"))
            or not re.fullmatch(r"[\w.+-]+\.so(?:\.[\w.-]+)?", PurePosixPath(member).name, re.ASCII)):
        raise ValueError("Select one shared object in the wheel")
    if (not isinstance(inventory, dict) or set(inventory) != {"image_id", "library_families"}
            or not isinstance(inventory["image_id"], str) or not re.fullmatch(r"sha256:[a-f0-9]{64}", inventory["image_id"])):
        raise ValueError("Expected the inspected image ID and observed library families")
    families = inventory["library_families"]
    if not isinstance(families, dict) or not 1 <= len(families) <= 32:
        raise ValueError("Select one to 32 library families")
    for family, names in families.items():
        if (not re.fullmatch(r"lib[a-zA-Z0-9_+.-]{1,90}\.so", family) or not isinstance(names, list)
                or len(names) > 64 or any(not isinstance(n, str) or len(n) > 150 or
                    not re.fullmatch(re.escape(family) + r"(?:\.[a-zA-Z0-9_-]+)*", n) for n in names)):
            raise ValueError("Invalid observed library names")
    layout = StorageLayout(root)
    path = layout.path(BASE / "sha256" / checksum / filename)
    with path.open("rb") as handle:
        if not 0 < path.stat().st_size <= 512 * 1024**2 or hashlib.file_digest(handle, "sha256").hexdigest() != checksum:
            raise ValueError("Cached wheel does not match the selected digest or inspection limit")
        handle.seek(0)
        with zipfile.ZipFile(handle) as archive:
            members = archive.infolist()
            selected = [item for item in members if item.filename == member]
            if (len(members) > 24000 or len(selected) != 1 or not 0 < selected[0].file_size <= 256 * 1024**2
                    or selected[0].compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)):
                raise ValueError("Shared object is absent, ambiguous or exceeds the inspection limit")
            data = archive.read(selected[0])
    elf = ELFFile(io.BytesIO(data))
    if elf.header.e_type != "ET_DYN" or not 0 < elf.num_segments() <= 256:
        raise ValueError("Expected a bounded ELF shared object")
    segments = [s for s in elf.iter_segments() if s["p_type"] == "PT_DYNAMIC"]
    if len(segments) != 1:
        raise ValueError("Expected one ELF dynamic table")
    segment = segments[0]
    width = elf.elfclass // 4
    size = segment["p_filesz"]
    if size % width or not 0 < size // width <= 4096 or segment["p_offset"] + size > len(data):
        raise ValueError("Invalid ELF dynamic table bounds")
    needed = set()
    for i in range(size // width):
        tag = segment.get_tag(i)
        if tag.entry.d_tag == "DT_NULL":
            break
        if tag.entry.d_tag == "DT_NEEDED":
            needed.add(tag.needed)
    else:
        raise ValueError("Unterminated ELF dynamic table")
    checks = []
    for family, observed in sorted(families.items()):
        required = sorted(n for n in needed if n == family or n.startswith(family + "."))
        checks.append({"family": family, "required": required, "observed": sorted(set(observed)),
                       "missing_from_inventory": sorted(set(required) - set(observed))})
    gap = any(item["missing_from_inventory"] for item in checks)
    report = {"schema": 1, "image_id": inventory["image_id"], "inventory_source": "owner_supplied",
              "wheel": filename, "wheel_sha256": checksum, "member": member, "member_sha256": hashlib.sha256(data).hexdigest(),
              "architecture": elf.header.e_machine, "dt_needed": sorted(needed), "checks": checks,
              "status": "soname_missing_from_inventory" if gap else "inspected",
              "next_check": "check_image_libraries_or_build_for_target_sdk" if gap else "verify_loading_in_target_container",
              "runtime_compatibility_verified": False}
    review = digest(report)
    receipt = layout.path(BASE / "inspections" / f"{review}.json")
    if receipt.is_file():
        if json.loads(receipt.read_text(encoding="utf-8")) != report:
            raise ValueError("Stored inspection differs from its reviewed content")
    else:
        atomic_json(receipt, report)
    return {**report, "review_sha256": review, "receipt_path": str(receipt)}
