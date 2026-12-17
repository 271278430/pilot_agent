"""Read physical device UUIDs using the MTML 2.4.0 ABI."""

import ctypes
import json
import re
import subprocess
import sys
from pathlib import Path

PCI_SBDF = re.compile(r"[0-9a-f]{8}:[0-9a-f]{2}:[01][0-9a-f]\.[0-7]")
DEVICE_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
MTML_VERSION = "2.4.0"


def musa_pci_sbdf(identity):
    if type(identity) is not str or not identity.startswith("musa-"):
        raise ValueError("Missing MUSA PCI identity")
    segment, sep, bus_device = identity[5:].lower().partition(":")
    address = segment.zfill(8) + sep + bus_device
    if len(segment) not in (4, 8) or not PCI_SBDF.fullmatch(address):
        raise ValueError("Invalid MUSA PCI identity")
    return address


def valid_device_uuid(value):
    return type(value) is str and DEVICE_UUID.fullmatch(value) is not None and value != "00000000-0000-0000-0000-000000000000"


def _read_mtml_uuids(addresses):
    if len(addresses) != 2 or len(set(addresses)) != 2 or not all(PCI_SBDF.fullmatch(pci) for pci in addresses):
        raise ValueError("Two distinct MUSA PCI devices are required")
    api = ctypes.CDLL("libmtml.so")
    handle = ctypes.c_void_p
    out_handle = ctypes.POINTER(handle)
    out_char = ctypes.POINTER(ctypes.c_char)
    signatures = {"mtmlLibraryInit": [out_handle], "mtmlLibraryShutDown": [handle],
                  "mtmlLibraryGetVersion": [handle, out_char, ctypes.c_uint],
                  "mtmlLibraryInitDeviceByPciSbdf": [handle, ctypes.c_char_p, out_handle],
                  "mtmlDeviceGetUUID": [handle, out_char, ctypes.c_uint], "mtmlLibraryFreeDevice": [handle]}
    for name, arguments in signatures.items():
        function = getattr(api, name)
        function.argtypes = arguments
        function.restype = ctypes.c_int

    def check(result):
        if result != 0:
            raise ValueError(f"MTML device query returned {result}")

    def read_string(function, owner, size):
        buffer = ctypes.create_string_buffer(size)
        check(function(owner, buffer, size))
        if b"\0" not in buffer.raw:
            raise ValueError("Incomplete MTML device query")
        return buffer.value.decode("ascii")

    library = handle()
    check(api.mtmlLibraryInit(ctypes.byref(library)))
    if not library.value:
        raise ValueError("Missing MTML library handle")
    uuids = []
    try:
        if read_string(api.mtmlLibraryGetVersion, library, 32) != MTML_VERSION:
            raise ValueError("Unsupported MTML library version")
        for address in addresses:
            device = handle()
            check(api.mtmlLibraryInitDeviceByPciSbdf(library, address.encode("ascii"), ctypes.byref(device)))
            if not device.value:
                raise ValueError("Missing MTML device handle")
            try:
                uid = read_string(api.mtmlDeviceGetUUID, device, 48).lower()
                if not valid_device_uuid(uid) or uid in uuids:
                    raise ValueError("MTML returned a missing or duplicate physical UUID")
                uuids.append(uid)
            finally:
                check(api.mtmlLibraryFreeDevice(device))
    finally:
        check(api.mtmlLibraryShutDown(library))
    return uuids


def physical_device_uuids(addresses):
    package = Path(__file__).absolute().parent.parent
    worker = ("import sys,json;sys.path.insert(0,sys.argv[1]);"
              "from pilot_infra.pd_site_mtml import _read_mtml_uuids;"
              "print(json.dumps(_read_mtml_uuids(sys.argv[2:])))")
    try:
        run = subprocess.run([sys.executable, "-I", "-c", worker, str(package), *addresses], stdin=subprocess.DEVNULL,
                             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=True, timeout=4)
        if len(run.stdout) > 128:
            raise ValueError("Invalid MTML reply size")
        uuids = json.loads(run.stdout)
        if type(uuids) is not list or len(uuids) != 2 or not all(valid_device_uuid(u) for u in uuids) or uuids[0] == uuids[1]:
            raise ValueError("Invalid MTML physical UUIDs")
        return uuids
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        raise ValueError("Physical UUIDs unavailable from MTML 2.4.0 for the reviewed MUSA devices") from error
