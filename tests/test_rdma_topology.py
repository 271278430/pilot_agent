import copy
import json
import os
import subprocess
import sys

import pytest

from pilot_infra.node_storage import parse_musa_topology, source
from pilot_infra.rdma_topology import mapped_paths

TOPOLOGY = """         GPU0 GPU1 NIC0 NIC1 CPU Affinity NUMA Affinity
GPU0     X    MT2  NODE MPB  0-15 0
GPU1     MT2  X    MPB  NODE 0-15 0
NIC0     NODE MPB  X    NODE
NIC1     MPB  NODE NODE X

NIC Legend:
  NIC0: hca_shared
  NIC1: hca_near
"""


def test_local_topology_preserves_requested_mapping_and_reports_closer_active_hca():
    topology = parse_musa_topology(TOPOLOGY)
    result = mapped_paths(topology, [0, 1], ["hca_shared", "hca_near"], {"hca_shared", "hca_near"})
    assert result == [
        {"gpu_id": 0, "logical_gpu": 0, "rdma_device": "hca_shared", "distance": "NODE",
         "closer_active_devices": ["hca_near"]},
        {"gpu_id": 1, "logical_gpu": 1, "rdma_device": "hca_near", "distance": "NODE",
         "closer_active_devices": ["hca_shared"]},
    ]
    assert mapped_paths(topology, [0], ["missing"], {"hca_near"}) is None
    assert mapped_paths(topology, [0], ["hca_shared"], set())[0]["closer_active_devices"] == []


@pytest.mark.parametrize("text", [
    "", TOPOLOGY.replace("  NIC1: hca_near\n", ""),
    TOPOLOGY + "  NIC1: other\n", TOPOLOGY.replace("GPU0     X    MT2  NODE MPB", "GPU0     X    MT2  invalid MPB"),
    TOPOLOGY.replace("GPU1     MT2  X", "GPU0     MT2  X"),
])
def test_incomplete_or_ambiguous_driver_topology_is_not_admitted(text):
    with pytest.raises(ValueError):
        parse_musa_topology(text)


def test_malformed_stored_topology_is_unknown_and_embedded_node_program_has_parser():
    topology = parse_musa_topology(TOPOLOGY)
    altered = copy.deepcopy(topology)
    altered["gpus"][0]["paths"].append(altered["gpus"][0]["paths"][0])
    assert mapped_paths(altered, [0], ["hca_shared"], {"hca_shared"}) is None
    namespace = {}
    exec(source(), namespace)
    assert namespace["parse_musa_topology"](TOPOLOGY) == topology


@pytest.mark.parametrize("supported", [False, True])
def test_image_probe_checks_mapping_behavior_without_requiring_a_gpu(tmp_path, supported):
    from pilot_infra.fleet_worker import IMAGE_PROBE

    package = tmp_path
    for part in ("sglang", "srt", "distributed", "device_communicators"):
        package = package / part
        package.mkdir()
        (package / "__init__.py").write_text("")
    implementation = (
        "def parse_ib_device_config(p): return json.loads(p)\n"
        "def get_ib_devices_for_gpu(p,i):\n"
        " d=parse_ib_device_config(p)\n"
        " if str(i) not in d: raise ValueError('missing')\n"
        " return d[str(i)]\n" if supported else
        "def parse_ib_device_config(p): return p\n"
        "def get_ib_devices_for_gpu(p,i): return p\n"
    )
    (package / "mooncake_transfer_engine.py").write_text(implementation)
    process = subprocess.run([sys.executable, "-B", "-c", IMAGE_PROBE], capture_output=True, text=True,
                             env={**os.environ, "PYTHONPATH": str(tmp_path)}, timeout=30, check=True)
    checks = json.loads(process.stdout)["cli_checks"]
    assert checks["sglang_rdma_map_source"] is supported
