"""MUSA node access must match the selected GPU and its DRM render node."""

import os
import stat
from types import SimpleNamespace

import pytest

from pilot_infra import build_worker, fleet_worker


@pytest.mark.parametrize("worker", [fleet_worker, build_worker])
def test_musa_noncontiguous_devices_get_matching_render_nodes_and_local_ordinals(worker, tmp_path):
    sys_root = tmp_path / "sys"
    dev_root = tmp_path / "dev"
    drm = sys_root / "class/drm"
    for name in ("renderD141", "renderD130", "renderD128"):
        (drm / name).mkdir(parents=True)
    identities = {"mtgpu.1": "gpu-one", "mtgpu.3": "gpu-three", "renderD141": "gpu-one",
                  "renderD130": "gpu-three", "renderD128": "unselected"}

    def pci(path, _):
        return identities[path.parent.name]

    def group(path, sysdev):
        assert sysdev.name == "dev"
        return 109 if path.parent.name == "dri" else None

    bindings = worker.musa_device_bindings(
        [3, 1], ["/dev/mtgpu.{index}"], sys_root=sys_root, dev_root=dev_root,
        pci_resolver=pci, group_resolver=group,
    )
    assert bindings == {
        "devices": [str(dev_root / "mtgpu.1"), str(dev_root / "dri/renderD141"),
                    str(dev_root / "mtgpu.3"), str(dev_root / "dri/renderD130")],
        "groups": [109], "visible_ids": ["0", "1"],
    }


@pytest.mark.parametrize("worker", [fleet_worker, build_worker])
def test_musa_rejects_ambiguous_render_or_duplicate_hardware(worker, tmp_path):
    drm = tmp_path / "sys/class/drm"
    for name in ("renderD128", "renderD129"):
        (drm / name).mkdir(parents=True)

    def same_pci(_path, _root):
        return "same-gpu"

    with pytest.raises(ValueError, match="uniquely match"):
        worker.musa_device_bindings([1], ["/dev/mtgpu.{index}"], sys_root=tmp_path / "sys",
                                    dev_root=tmp_path / "dev", pci_resolver=same_pci,
                                    group_resolver=lambda *_: None)
    (drm / "renderD129").rmdir()
    with pytest.raises(ValueError, match="not distinct"):
        worker.musa_device_bindings([1, 3], ["/dev/mtgpu.{index}"], sys_root=tmp_path / "sys",
                                    dev_root=tmp_path / "dev", pci_resolver=same_pci,
                                    group_resolver=lambda *_: None)


@pytest.mark.parametrize("worker", [fleet_worker, build_worker])
def test_musa_node_permissions_and_kernel_device_identity_are_checked(worker, monkeypatch):
    monkeypatch.setattr(os, "major", lambda number: number // 1000, raising=False)
    monkeypatch.setattr(os, "minor", lambda number: number % 1000, raising=False)
    node = SimpleNamespace(lstat=lambda: SimpleNamespace(st_mode=stat.S_IFCHR | 0o660,
                                                        st_rdev=226129, st_gid=109))
    identity = SimpleNamespace(read_text=lambda: "226:129\n")
    assert worker._musa_group(node, identity) == 109
    with pytest.raises(ValueError, match="differs from sysfs"):
        worker._musa_group(node, SimpleNamespace(read_text=lambda: "226:130"))
    bad = SimpleNamespace(lstat=lambda: SimpleNamespace(st_mode=stat.S_IFREG | 0o666,
                                                       st_rdev=226129, st_gid=109))
    with pytest.raises(ValueError, match="character device"):
        worker._musa_group(bad, identity)
    root_group = SimpleNamespace(lstat=lambda: SimpleNamespace(st_mode=stat.S_IFCHR | 0o660,
                                                              st_rdev=226129, st_gid=0))
    with pytest.raises(ValueError, match="non-root"):
        worker._musa_group(root_group, identity)


def test_workbench_passes_only_resolved_devices_and_container_local_ordinals(tmp_path, monkeypatch):
    devices = ["/dev/mtgpu.1", "/dev/dri/renderD129"]
    monkeypatch.setattr(build_worker, "musa_device_bindings", lambda *args, **kwargs: {
        "devices": devices, "groups": [109], "visible_ids": ["0"],
    })
    profile = {"image_digest": "sha256:" + "b" * 64, "python": "/usr/bin/python3",
               "platform": "musa", "gpu_ids": [1]}
    args = build_worker.container_args(tmp_path, "a" * 32, "b" * 32, profile, tmp_path / "work")
    assert args[args.index("--group-add") + 1] == "109"
    assert {args[i + 1] for i, x in enumerate(args) if x == "--device"} == {d + ":" + d + ":rw" for d in devices}
    assert "MUSA_VISIBLE_DEVICES=0" in args
    assert args[args.index("--network") + 1] == "none"


def test_workbench_compares_the_reviewed_pci_identity_to_the_device_node(tmp_path):
    sys_root = tmp_path / 'sys'
    (sys_root / 'class/drm/renderD129').mkdir(parents=True)

    def bindings(expected):
        return build_worker.musa_device_bindings([1], ['/dev/mtgpu.{index}'], sys_root=sys_root, dev_root=tmp_path / 'dev',
            pci_resolver=lambda *_: sys_root / 'devices/0000:03:00.0', group_resolver=lambda *_: None,
            expected_pci={1: expected})

    assert bindings('musa-00000000:03:00.0')['visible_ids'] == ['0']
    with pytest.raises(ValueError, match='reviewed PCI identity'):
        bindings('musa-00000000:04:00.0')
