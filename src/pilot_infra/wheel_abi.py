"""Compare a cached Linux wheel's ELF requirements with a named image inventory."""

import hashlib
import io
import json
import re
import struct
import zipfile
from pathlib import PurePosixPath

from elftools.common.exceptions import ELFError
from elftools.elf.elffile import ELFFile
from packaging.utils import parse_wheel_filename

from pilot_core.storage import StorageLayout
from repopilot.storage import atomic_json

from .store import digest
from .wheel_cache import BASE


def elf_requirements(data):
    try:
        elf = ELFFile(io.BytesIO(data))
    except (ELFError, OSError, ValueError) as error:
        raise ValueError("Invalid ELF shared object") from error
    phdr = elf.structs.Elf_Phdr
    count, start, width = (elf.header[k] for k in ("e_phnum", "e_phoff", "e_phentsize"))
    if (elf.header.e_type != "ET_DYN" or not 1 <= count <= 256 or width != phdr.sizeof()
            or start + count * width > len(data)):
        raise ValueError("Expected a bounded ELF shared object")
    headers = [phdr.parse(data[i:i + width]) for i in range(start, start + count * width, width)]
    dynamic = [p for p in headers if p.p_type == "PT_DYNAMIC"]
    if len(dynamic) != 1:
        raise ValueError("Expected one ELF dynamic table")
    table = dynamic[0]
    form = ("<" if elf.little_endian else ">") + ("qQ" if elf.elfclass == 64 else "iI")
    entry_size = struct.calcsize(form)
    size, offset = table.p_filesz, table.p_offset
    if size % entry_size or not 1 <= size // entry_size <= 4096 or offset + size > len(data):
        raise ValueError("Invalid ELF dynamic table bounds")
    def file_offset(address, length):
        positions = {p.p_offset + address - p.p_vaddr for p in headers if p.p_type == "PT_LOAD"
                     and p.p_filesz <= p.p_memsz and p.p_offset + p.p_filesz <= len(data)
                     and p.p_vaddr <= address and address + length <= p.p_vaddr + p.p_filesz}
        if len(positions) != 1:
            raise ValueError("ELF dynamic data lacks a unique file-backed mapping")
        return positions.pop()
    if file_offset(table.p_vaddr, size) != offset:
        raise ValueError("ELF dynamic table mapping differs")
    strings, names = {}, []
    for tag, val in struct.iter_unpack(form, data[offset:offset + size]):
        if tag == 0:
            break
        if tag == 1:
            names.append(val)
        if tag in (5, 10):
            if tag in strings:
                raise ValueError("Ambiguous ELF dynamic string table")
            strings[tag] = val
    else:
        raise ValueError("Unterminated ELF dynamic table")
    needed = set()
    if strings or names:
        if strings.keys() != {5, 10} or strings[10] < 1:
            raise ValueError("Missing ELF dynamic string table bounds")
        start = file_offset(strings[5], strings[10])
        end = start + strings[10]
        if data[start] != 0 or data[end - 1] != 0:
            raise ValueError("Unterminated ELF dynamic string table")
        for name in set(names):
            if name >= strings[10]:
                raise ValueError("ELF dependency lies outside the dynamic string table")
            stop = data.find(b"\0", start + name, min(end, start + name + 4096))
            if stop <= start + name:
                raise ValueError("Invalid ELF dependency name")
            needed.add(data[start + name:stop].decode("utf-8"))
    return elf.header.e_machine, sorted(needed)


def load_inventory(path):
    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("Duplicate target image inventory field")
        return result

    return json.loads(path.read_text(encoding="utf-8-sig"), object_pairs_hook=unique)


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
    architecture, needed = elf_requirements(data)
    checks = []
    for family, observed in sorted(families.items()):
        required = sorted(n for n in needed if n == family or n.startswith(family + "."))
        checks.append({"family": family, "required": required, "observed": sorted(set(observed)),
                       "missing_from_inventory": sorted(set(required) - set(observed))})
    gap = any(item["missing_from_inventory"] for item in checks)
    report = {"schema": 1, "image_id": inventory["image_id"], "inventory_source": "owner_supplied",
              "wheel": filename, "wheel_sha256": checksum, "member": member, "member_sha256": hashlib.sha256(data).hexdigest(),
              "architecture": architecture, "dt_needed": needed, "checks": checks,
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
