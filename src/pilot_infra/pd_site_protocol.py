"""Wire limits and Linux socket identities shared by the Host and the PD site services."""

PROTOCOL = "pilot-pd-site-v1"
AUX_TCP_ENV = "SGLANG_MOONCAKE_SEND_AUX_TCP"
CONTROL = frozenset({"admit", "lane_probe", "launch", "fence", "settle"})
OBSERVER = frozenset({"inventory", "baseline", "readiness", "probe", "read_probe", "collect", "read_collection",
                      "close_observation", "restoration", "serving_capability", "serving_identity", "serving_begin", "serving_read", "serving_cancel"})
ADMISSION = frozenset({"container_isolation", "device_mapping", "port_isolation", "idle_devices",
                       "asset_digests", "lease_expiry", "durable_fencing"})
ADMISSION_ISSUES = {
    "profile_missing": "本站尚未安装这份任务配方。",
    "gpu_unavailable": "本站获准的 GPU 当前被占用、已预留或缺少可用显存。",
    "model_changed": "本站模型目录与已登记的文件清单不一致。",
    "image_sources": "本站镜像内的 SGLang 源码与观测候选不匹配。",
    "runtime_packages": "本站尚未核验通过本次配方的离线依赖。",
}


class AdmissionIssue(ValueError):
    def __init__(self, code, detail=None):
        if code not in ADMISSION_ISSUES:
            raise ValueError("Unknown site admission issue")
        self.code = code
        super().__init__(detail or ADMISSION_ISSUES[code])


SITE_TIMEOUTS = {"inventory": 30, "admit": 60, "lane_probe": 20, "baseline": 30, "launch": 60,
                 "readiness": 15, "probe": 600, "read_probe": 15, "collect": 60, "read_collection": 15,
                 "fence": 30, "settle": 120,
                 "close_observation": 15, "restoration": 60,
                 "serving_capability": 15, "serving_identity": 15, "serving_begin": 15, "serving_read": 15, "serving_cancel": 15}


def site_socket_path(role):
    if role not in ("control", "observer"):
        raise ValueError("Invalid site endpoint")
    return "/run/pilot-pd/" + role + "/agent.sock"


def checked_socket_directory(role, uid):
    """Validate the fixed, root-provisioned layout even before a listener exists."""
    import os
    import stat

    directory = os.path.dirname(site_socket_path(role))
    for name in ("/run", "/run/pilot-pd", directory):
        entry = os.lstat(name)
        if not stat.S_ISDIR(entry.st_mode) or entry.st_mode & 0o022:
            raise ValueError("Untrusted site directory")
        if name == directory:
            if entry.st_uid <= 0 or (uid is not None and entry.st_uid != uid):
                raise ValueError("Untrusted site directory owner")
        elif entry.st_uid != 0:
            raise ValueError("Untrusted site parent owner")
    return directory, entry.st_uid


def checked_socket_path(role, uid):
    import os
    import stat

    directory, owner = checked_socket_directory(role, uid)
    path = directory + "/agent.sock"
    entry = os.lstat(path)
    if not stat.S_ISSOCK(entry.st_mode) or entry.st_uid != owner or entry.st_mode & 0o002:
        raise ValueError("Untrusted site socket")
    return path


def check_peer_uid(client, uid):
    import socket
    import struct

    _, peer_uid, _ = struct.unpack("iII", client.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    if peer_uid != uid:
        raise ValueError("Wrong site peer identity")
