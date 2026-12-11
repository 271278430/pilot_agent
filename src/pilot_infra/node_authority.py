"""One operation policy for assets, containers, software and node tests."""

import math


def current_node_check(server, executor, now):
    """Check the exact node, directories and mounts used by an executor."""
    check = server.get("last_node_check")
    if not isinstance(check, dict):
        return False
    received = check.get("received_at")
    if (check.get("ready") is not True or check.get("server_revision") != server.get("revision")
            or type(received) not in (int, float) or not math.isfinite(received)
            or not 0 <= now - received <= 600):
        return False
    if executor is None:
        return True
    if (not isinstance(executor, dict) or not executor.get("node_identity")
            or executor.get("node_identity") != check.get("node_identity")
            or (executor.get("image_store") or {}).get("sha256") != check.get("image_store_sha256")):
        return False
    root = executor.get("root")
    asset_root = executor.get("asset_root") or (root + "/assets" if isinstance(root, str) else None)
    paths, devices = check.get("paths"), executor.get("storage_devices")
    if not isinstance(paths, dict) or not isinstance(devices, dict):
        return False
    for key, expected in (("root", root), ("asset_root", asset_root)):
        value, device = paths.get(key), devices.get(key)
        if (not isinstance(expected, str) or not isinstance(value, dict) or value.get("ready") is not True
                or value.get("path") != expected or type(device) is not int
                or type(value.get("device")) is not int or value.get("device") != device):
            return False
    return True


def allowed_operations(policy):
    if policy.get("operations") is not None:
        return frozenset(policy["operations"])
    # Legacy permissions retain old behavior; new network/profile permissions
    # are never granted just by upgrading code or reading an old record.
    legacy = {"assets", "downloads", "containers", "inference"}
    if policy.get("allow_source_edit", False):
        legacy.add("software")
    return frozenset(legacy)


def require_operation(server, operation, *, source_edit=False):
    if not server.get("enabled") or server["policy"]["mode"] != "review":
        raise ValueError("服务器仅允许观察或已停用")
    if operation not in allowed_operations(server["policy"]):
        raise ValueError("所有者未允许此节点业务：" + operation)
    if source_edit and not server["policy"]["allow_source_edit"]:
        raise ValueError("所有者未允许此节点源码编辑")
