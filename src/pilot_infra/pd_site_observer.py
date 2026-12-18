"""Serve independent PD observations from the site observer's private state.

Only the observer account and its administrator publish local measurements.
The original Host run can close observation but cannot publish a restoration sample.
"""

import hashlib
import json
import math
import os
import re
import stat
import threading
from pathlib import Path

from .pd_participants import device_partition, prefill_state_requirements
from .pd_rdma_targets import valid_queues, valid_receiver
from .pd_site_aux import received_buffer
from .pd_site_capture import MAX_PACKETS, SiteDecodeCapture
from .pd_site_content import valid_content, valid_received_tokens, valid_reuse
from .pd_site_decode import (
    AUX_PINS,
    AUX_SOURCES,
    CANDIDATE,
    CONTENT_PINS,
    DECODE_PINS,
    PAGED_AUX_SOURCES,
    RANKED_AUX_SOURCES,
    RDMA_PINS,
    RDMA_QUEUE_PINS,
    RDMA_STATE_SOURCES,
    approved_rdma_sources,
    valid_received_head_slices,
)
from .pd_site_model_elf import observe_model_elf
from .pd_site_observer_store import PDObserverStore, _private, _read, _site_scope
from .pd_site_prefill import (
    CONNECTOR,
    FULL_TRANSFER_SOURCES,
    PRE_CONTENT_SOURCES,
    PREFILL_CANDIDATE,
    RANKED_SLICE_SOURCES,
    RDMA_SOURCES,
    SINGLE_CHUNK_SOURCES,
    SLICE_VERSIONS,
)
from .pd_site_prefill_capture import (
    SitePrefillCapture,
    diagnostic_receipt,
    prefill_capture_sources,
)
from .pd_site_probe import CONCURRENT_PROTOCOL, ONLINE_PROTOCOL, _reject_number, _unique
from .pd_site_protocol import rdma_model_material
from .pd_site_runtime import observe_runtime
from .pd_site_serving import PDOnlineRequests
from .rdma_topology import sender_vf_profile

DECODE_RDMA = RDMA_PINS[0]
RDMA_PAIR_SOURCES = RDMA_QUEUE_PINS[0]


def observation_digest(value):
    """Digest the precise JSON inputs of a locally performed inventory inspection."""
    raw = json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()


def _read_json(path):
    return json.loads(_read(path, 128 * 1024), object_pairs_hook=_unique, parse_constant=_reject_number)


def _capture_json(folder, name, *, max_bytes=128 * 1024):
    # The capture publishes these files in an observer-only 0700 directory.
    # The files themselves may be 0644 depending on the service umask.
    path = folder / name
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or path.is_symlink() or info.st_nlink != 1
            or (os.name == "posix" and (info.st_uid != os.geteuid() or info.st_mode & 0o022))):
        raise ValueError("Invalid observer-owned PD archive")
    with path.open("rb") as stream:
        raw = stream.read(max_bytes + 1)
    if not 0 < len(raw) <= max_bytes:
        raise ValueError("Invalid PD archive size")
    return json.loads(raw, object_pairs_hook=_unique, parse_constant=_reject_number)


def _sha(value):
    return isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value) is not None


def _time(value):
    return type(value) in (int, float) and math.isfinite(value)


def _gpu_ids(value):
    return (type(value) is list and 1 <= len(value) <= 8 and all(type(gpu) is int and 0 <= gpu < 128 for gpu in value)
            and len(set(value)) == len(value))


def _inventory_scope(scope):
    if type(scope) is not dict or set(scope) != {
            "plan_digest", "role", "server_id", "model_digest", "image_digest", "node_identity", "executor_epoch"}:
        raise ValueError("Invalid PD inventory scope")
    _site_scope({**scope, "run_id": "0" * 32, "task_id": "0" * 32, "review_digest": "0" * 64})


def _check_inventory(result, scope, body):
    node = body.get("node")
    if type(node) is not dict:
        raise ValueError("Missing PD inventory node")
    gpus, parallel = node.get("gpu_ids"), body.get("pd_parallel")
    fields = {"pd_state_manifest"} if scope["role"] == "prefill" else set()
    if parallel is not None:
        fields.add("pd_device_partition")
    model = type(result) is dict and "rdma_model" in result
    gateway = body.get("pd_dp_protocol") == "attention_dp2_gateway_v1"
    gateway_pin = type(result) is dict and "dp_gateway_profile_sha256" in result
    if (type(result) is not dict or set(result) != fields | ({"rdma_model"} if model else set()) | ({"dp_gateway_profile_sha256"} if gateway_pin else set())
            or gateway and (model or body.get("transport") != "ssh_tcp")
            or gateway_pin and (not gateway or not _sha(result["dp_gateway_profile_sha256"]))
            or node.get("role") != scope["role"]
            or node.get("server_id") != scope["server_id"] or not _gpu_ids(gpus)):
        raise ValueError("Incomplete independent PD inventory")
    if model:
        if body.get("transport") != "rdma":
            raise ValueError("RDMA inventory belongs to a different transport")
        rdma_model_material(result["rdma_model"], scope["role"])
    for field in fields:
        manifest = result[field]
        if (type(manifest) is not dict or type(manifest.get("schema_version")) is not int
                or manifest["schema_version"] != 1 or manifest.get("inspection_complete") is not True
                or any(manifest.get(k) != scope[k] for k in ("image_digest", "model_digest", "node_identity"))):
            raise ValueError("Inventory comes from a different model, image or node")
    if "pd_state_manifest" in fields:
        prefill_state_requirements(result["pd_state_manifest"], scope, gpus)
    if parallel is not None:
        layout = result["pd_device_partition"]
        groups = device_partition(layout.get("groups"))
        if (set(layout) != {"schema_version", "inspection_complete", "image_digest", "model_digest", "node_identity",
                            "executor_epoch", "role", "plan_digest", "physical_gpu_ids", "groups"}
                or any(layout.get(k) != scope[k] for k in ("role", "plan_digest", "executor_epoch"))
                or not _gpu_ids(layout["physical_gpu_ids"]) or layout["physical_gpu_ids"] != gpus
                or type(parallel) is not dict or type(parallel.get("dp_size")) is not int
                or len(groups) != parallel["dp_size"] or set.union(*groups.values()) != set(range(len(gpus)))):
            raise ValueError("Device partition differs from the reviewed plan")


class PDSiteObserver:
    """Expose independent observations and close a window for its original Host run."""

    def __init__(self, state_dir, *, await_baseline=False, readonly=False):
        self.store = PDObserverStore(state_dir, readonly=readonly)
        self.await_baseline = await_baseline
        self.root = self.store.root
        self._captures = {}
        self._lock = threading.RLock()
        self.online = PDOnlineRequests(self)

    def close(self):
        self.online.close()
        with self._lock:
            for capture in self._captures.values():
                capture.close()
            self._captures.clear()

    def _sample(self, path, scope, *, since=0):
        _private(path.parent, directory=True)
        sample = _read_json(path)
        now = self.store.clock()
        if (type(sample) is not dict or sample.get("scope") != scope or sample.get("boot_id") != self.store.boot_id()
                or not _time(sample.get("observed_at")) or not _time(sample.get("valid_until"))
                or not since <= sample["observed_at"] <= now < sample["valid_until"]):
            raise ValueError("PD site measurement is stale or belongs to another scope")
        return sample

    def _inventory_sample(self, scope):
        _inventory_scope(scope)
        name = scope["plan_digest"] + "-" + scope["role"] + ".json"
        return self._sample(self.root / "inventory" / name, scope)

    def _inventory(self, scope, body):
        sample = self._inventory_sample(scope)
        if sample.get("inputs_sha256") != observation_digest(body):
            raise ValueError("PD inventory inputs changed")
        result = sample.get("result")
        _check_inventory(result, scope, body)
        return result

    def _gateway_visibility(self, scope, body):
        from .pd_site_gateway_enrollment import verify_visibility

        if type(scope) is not dict or "run_id" in scope or set(body) != {"dp_gateway_profile_sha256"} or not _sha(body["dp_gateway_profile_sha256"]):
            raise ValueError("Gateway preflight accepts only the reviewed profile digest")
        _site_scope({**scope, "run_id": "0" * 32})
        sample = self._inventory_sample({k: v for k, v in scope.items() if k not in {"review_digest", "task_id"}})
        pin = body["dp_gateway_profile_sha256"]
        if type(sample.get("result")) is not dict or sample["result"].get("dp_gateway_profile_sha256") != pin:
            raise ValueError("The independent inventory does not contain this gateway digest")
        verify_visibility(scope, sample.get("gateway_visibility"), pin)
        if self.store.clock() >= sample["valid_until"]:
            raise ValueError("Local gateway inventory expired during the visibility check")
        return {**body, "visible": True}

    def _record(self, scope):
        record = self.store.record(scope)
        frozen = record["enrollment"]
        if (record["lifecycle"] not in {"baselined", "active"} or not frozen
                or frozen["boot_id"] != self.store.boot_id() or frozen["lease_deadline"] <= self.store.clock()
                or not any(event["kind"] == "baseline_recorded" for event in record["events"])):
            raise ValueError("PD observer needs its active original prelaunch enrollment")
        return record

    def _capture_required(self, role, frozen):
        return role == "decode" or "head_slice_sources" in frozen or "rdma_model" in frozen or "dp_capture_sources" in frozen or (self.root / "prefill-channel.json").exists()

    def _reserve(self, scope, frozen):
        with self._lock:
            for key in list(self._captures):
                if self._captures[key].closed:
                    del self._captures[key]
            key = scope["run_id"]
            if key in self._captures:
                return
            # A fresh service after a crash cannot recreate the same run's
            # capture. SiteDecodeCapture exclusively claims its directory.
            role = scope["role"]
            config = _read_json(self.root / (role + "-channel.json"))
            if type(config) is not dict or set(config) not in ({"writer_gid"}, {"writer_gid", "channel_root"}):
                raise ValueError("Missing observer-owned Decode writer group")
            captures = self.root / "captures"
            _private(captures, directory=True)
            published = config.get("channel_root")
            if "channel_root" in config and (type(published) is not str or not Path(published).is_absolute()
                    or Path(published).is_relative_to(self.root) or self.root.is_relative_to(Path(published))):
                raise ValueError("Published Decode channels must be outside the private observation store")
            capture_type = SiteDecodeCapture if role == "decode" else SitePrefillCapture
            if "dp_capture_sources" in frozen:
                from .pd_attention_dp_runtime import AttentionDPDiagnosticCapture

                capture_type = AttentionDPDiagnosticCapture
            self._captures[key] = capture_type(
                captures, scope, frozen["acceptance_probe_id"], frozen["lease_deadline"],
                writer_gid=config["writer_gid"], channel_root=published,
                **({"protocol": frozen["pd_dp_protocol"]} if "dp_capture_sources" in frozen else {}))

    def _readiness(self, scope, *, arm=True):
        record = self._record(scope)
        frozen = record["enrollment"]
        first = next(e for e in record["events"] if e["kind"] == "baseline_recorded")
        sample = self._sample(self.root / "enrollments" / (scope["run_id"] + ".readiness.json"), scope,
                              since=first["recorded_at"])
        components = sample.get("components")
        fields = {"engine", "router"} if scope["role"] == "prefill" else {"engine"}
        if type(components) is not dict or set(components) != fields:
            raise ValueError("Missing independently measured site components")
        common = {key: scope[key] for key in ("run_id", "review_digest", "role", "server_id", "node_identity")}
        result = {}
        for name, info in components.items():
            if type(info) is not dict or info.get("state") not in ("boot", "loading", "failed", "ready"):
                raise ValueError("Unknown site component status")
            report = {**common, "state": info["state"]}
            managed = name == "engine" and frozen.get("pd_dp_protocol") == "attention_dp2_gateway_v1"
            early = managed and info["state"] == "loading" and type(info.get("capture")) is dict and "rank_native" in info["capture"]
            if info["state"] == "ready" or early:
                identity = info.get("identity")
                if (type(identity) is not dict or set(identity) != {"container_id", "runtime_sha256"}
                        or not all(_sha(v) for v in identity.values()) or info.get("image_digest") != scope["image_digest"]
                        or not early and (type(info.get("health_status")) is not int or info["health_status"] != 200)
                        or observe_runtime(info.get("watch"), info.get("netns")) != identity):
                    raise ValueError("Site health measurement differs from the live container generation")
                report.update(identity, image_digest=scope["image_digest"])
                if name == "router":
                    if (identity != frozen.get("router_identity") or info["watch"] != frozen.get("router_watch")
                            or info["netns"] != frozen.get("router_netns") or type(info.get("port")) is not int
                            or info["port"] != frozen["router_port"]):
                        raise ValueError("Router differs from the original local enrollment")
                    report["port"] = info["port"]
                else:
                    if info.get("model_digest") != scope["model_digest"] or not _gpu_ids(info.get("gpu_ids")):
                        raise ValueError("Missing observed model or physical GPU mapping")
                    report.update(model_digest=scope["model_digest"], gpu_ids=info["gpu_ids"])
                    if "rdma_model" in frozen:
                        pid = info["watch"]["init_pid"]
                        init = observe_runtime({"init_pid": pid, "role_pids": [pid]}, info["netns"])
                        if init["container_id"] != identity["container_id"] or observe_runtime(info["watch"], info["netns"]) != identity:
                            raise ValueError("Managed RDMA model changed during readiness")
                        report["init_runtime_sha256"] = init["runtime_sha256"]
                    if arm and self._capture_required(scope["role"], frozen):
                        self._arm_engine(scope, frozen, info)
                    if managed:
                        from .pd_attention_dp_runtime import observe_attention_dp_processes

                        binding = self._engine_binding(scope, frozen, info)
                        actual = observe_attention_dp_processes(binding, binding["rank_endpoints"])
                        if arm and actual != self._captures[scope["run_id"]].before:
                            raise ValueError("Original DP2 rank generation changed during readiness")
                        report["dp_gateway_ranks"] = actual["ranks"]
            result[name] = report
        return result

    def _engine_binding(self, scope, frozen, info):
        source = info.get("capture")
        fields = {"route_pid", "rank_pids", "engine_uid", "parallel", "loaded_sources"}
        if "dp_capture_sources" in frozen:
            from .fleet_worker import digest
            from .pd_attention_dp_sources import (
                ATTENTION_DP_WHEEL,
                attention_dp_candidate_sources,
                attention_dp_sources,
            )
            from .pd_participants import reviewed_node_partition

            gateway = frozen.get("pd_dp_protocol") == "attention_dp2_gateway_v1"
            pins = {r: attention_dp_candidate_sources(r, gateway=True) if gateway else attention_dp_candidate_sources(r) for r in ("prefill", "decode")}
            if (type(source) is not dict or set(source) - {"rank_native"} != fields | {"rank_endpoints", "review_scope", "dp_review_material"}
                    or frozen.get("pd_dp_protocol") not in ("attention_dp2_tcp_v1", "attention_dp2_gateway_v1")
                    or gateway and ("rank_native" not in source or not _sha(frozen.get("dp_gateway_profile_sha256")))
                    or source["loaded_sources"] != frozen["dp_capture_sources"] or source["loaded_sources"] != pins[scope["role"]]
                    or source["parallel"] != {"tp": 2, "dp": 2, "pp": 1} or any(type(v) is not int for v in source["parallel"].values())
                    or type(source["review_scope"]) is not dict or digest(source["review_scope"]) != scope["review_digest"]
                    or source["review_scope"].get("plan_digest") != scope["plan_digest"]):
                raise ValueError("DP2 role, sources or approved worker generation differ")
            material = source["dp_review_material"]
            if (type(material) is not dict or digest(material) != source["review_scope"].get("dp_material_sha256")
                    or material.get("plan_digest") != scope["plan_digest"] or material.get("protocol") != frozen["pd_dp_protocol"]
                    or material.get("upstream_wheel_sha256") != ATTENTION_DP_WHEEL
                    or material.get("upstream_sources") != {role: attention_dp_sources(role) for role in ("prefill", "decode")}
                    or material.get("candidate_sources") != pins):
                raise ValueError("DP2 diagnostic sources differ from the original Host review")
            rows = [r for r in source["review_scope"]["nodes"] if type(r) is dict and all(r.get(k) == scope[k]
                    for k in ("server_id", "role", "node_identity", "image_digest", "model_digest", "executor_epoch"))]
            node = {"server_id": scope["server_id"], "role": scope["role"], "gpu_ids": info["gpu_ids"]}
            if len(rows) != 1 or reviewed_node_partition(scope["plan_digest"], 2, node, rows[0]) != {0: {0}, 1: {1}}:
                raise ValueError("DP2 rank-to-device review differs from the published topology")
            if gateway and rows[0].get("dp_gateway_profile_sha256") != frozen["dp_gateway_profile_sha256"]:
                raise ValueError("Gateway baseline differs from the original Host review")
            if scope["role"] == "prefill" and any(prefill_state_requirements(rows[0]["pd_state_manifest"], scope, info["gpu_ids"]).values()):
                raise ValueError("DP2 capture requires a pure KV model")
            return {**{k: source[k] for k in fields | {"rank_endpoints"}}, "scope": scope, "gpu_ids": info["gpu_ids"],
                    **({"rank_native": source["rank_native"]} if "rank_native" in source else {}),
                    **({"dp_gateway_profile_sha256": frozen["dp_gateway_profile_sha256"]} if gateway else {}),
                    "pd_dp_protocol": frozen["pd_dp_protocol"], "engine_watch": info["watch"], "engine_netns": info["netns"],
                    "engine_identity": info["identity"], "acceptance_probe_id": frozen["acceptance_probe_id"], "lease_deadline": frozen["lease_deadline"]}
        prefill = scope["role"] == "prefill"
        allowed = (fields, fields | {"review_scope"}) if prefill or "rdma_receiver_vf" in frozen else (fields,)
        pins = prefill_capture_sources(frozen.get("head_slice_sources")) if prefill else DECODE_PINS
        if type(source) is not dict or set(source) not in allowed or source["loaded_sources"] not in pins:
            raise ValueError("Missing observed engine processes and loaded source identities")
        ranked = source["loaded_sources"] == (RANKED_SLICE_SOURCES if prefill else RANKED_AUX_SOURCES)
        if (("head_slice_sources" in frozen or ranked) and source["loaded_sources"] != frozen.get("head_slice_sources")
                or ranked and len(info["gpu_ids"]) != (4 if prefill else 2)):
            raise ValueError("Observed head-slice sources differ from the original enrollment")
        if not prefill and "rdma_model" in frozen and source["loaded_sources"] != approved_rdma_sources(frozen["rdma_model"]):
            raise ValueError("Observed Decode sources differ from the approved RDMA model")
        binding = {**{k: source[k] for k in fields}, "scope": scope, "acceptance_probe_id": frozen["acceptance_probe_id"],
                   "lease_deadline": frozen["lease_deadline"], "gpu_ids": info["gpu_ids"],
                   "engine_watch": info["watch"], "engine_netns": info["netns"], "engine_identity": info["identity"]}
        if "head_slice_sources" in frozen:
            binding["head_slice_sources"] = frozen["head_slice_sources"]
        if prefill:
            binding["loaded_connector_sha256"] = source["loaded_sources"][CONNECTOR]
        reviewed_namespace = None
        if "review_scope" in source:
            review = source["review_scope"]
            encoded = json.dumps(review, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()
            if (type(review) is not dict or hashlib.sha256(encoded).hexdigest() != scope["review_digest"]
                    or review.get("plan_digest") != scope["plan_digest"] or type(review.get("nodes")) is not list):
                raise ValueError("Model producer map differs from the original Host review")
            rows = [r for r in review["nodes"] if type(r) is dict and r.get("role") == scope["role"]
                    and all(r.get(k) == scope[k] for k in ("server_id", "node_identity", "executor_epoch", "model_digest", "image_digest"))]
            if len(rows) != 1:
                raise ValueError("No matching model-state review")
            reviewed_namespace = (rows[0].get("pd_site_binding") or {}).get("rdma_namespace_sha256")
            if "rdma_model" in frozen and ((review.get("rdma_models") or {}).get(scope["role"]) != frozen["rdma_model"]
                                           or rows[0].get("rdma_model") != frozen["rdma_model"]):
                raise ValueError("Managed model capture differs from its original approval")
            if prefill:
                manifest = rows[0].get("pd_state_manifest")
                prefill_state_requirements(manifest, scope, info["gpu_ids"])
                binding["pd_state_manifest"] = manifest
        role_pid, pids = source["route_pid"], source["rank_pids"]
        if (type(role_pid) is not int or type(pids) is not list or len(pids) != len(info["gpu_ids"])
                or any(type(p) is not int for p in pids) or len(set(pids)) != len(pids) or role_pid in pids
                or {role_pid, *pids} != set(info["watch"]["role_pids"])
                or type(source["engine_uid"]) is not int or source["engine_uid"] <= 0
                or type(source["parallel"]) is not dict or any(type(v) is not int for v in source["parallel"].values())
                or source["parallel"] != {"tp": len(pids), "dp": 1, "pp": 1}):
            raise ValueError("Incomplete or unsupported PD producer map")
        if "native_elf_sha256" in frozen:
            if source["loaded_sources"] not in ((RDMA_SOURCES,) if prefill else RDMA_PINS):
                raise ValueError("Native library enrollment requires the RDMA sources")
            binding["native_elf_sha256"] = frozen["native_elf_sha256"]
        vf_key = "rdma_sender_vf" if prefill else "rdma_receiver_vf"
        if vf_key in frozen:
            profile = frozen[vf_key]
            vf = sender_vf_profile(profile)
            if ("native_elf_sha256" not in binding or reviewed_namespace != vf["namespace_sha256"]
                    or not prefill and source["loaded_sources"] not in RDMA_QUEUE_PINS
                    or vf["path"]["netns"] != binding["engine_netns"]):
                raise ValueError("Model VF namespace or Host review differs")
            binding[vf_key] = profile
        return binding

    def _arm_engine(self, scope, frozen, info):
        binding = self._engine_binding(scope, frozen, info)
        with self._lock:
            capture = self._captures.get(scope["run_id"])
            if capture is None or capture.closed or capture.failed:
                raise ValueError("Original live PD capture is unavailable")
            if capture.frozen is None:
                capture.arm(binding)
            elif capture.frozen != binding:
                raise ValueError("PD producer enrollment changed during this run")

    def check_model_elf(self, task_id, run_id):
        directory = self.store._enrollment_dir(task_id, run_id)
        scope = _read_json(directory / (run_id + ".before.json"))["scope"]
        if scope.get("task_id") != task_id or scope.get("run_id") != run_id:
            raise ValueError("Foreign model observation")
        def binding():
            record = self._record(scope)
            first = next(event for event in record["events"] if event["kind"] == "baseline_recorded")
            sample = self._sample(directory / (run_id + ".readiness.json"), scope, since=first["recorded_at"])
            info = sample["components"]["engine"]
            if (info.get("state") != "ready" or info.get("health_status") != 200
                    or info.get("image_digest") != scope["image_digest"] or info.get("model_digest") != scope["model_digest"]
                    or not _gpu_ids(info.get("gpu_ids")) or not isinstance(info.get("identity"), dict)
                    or set(info["identity"]) != {"container_id", "runtime_sha256"} or not all(_sha(v) for v in info["identity"].values())):
                raise ValueError("Original ready model observation is required")
            return self._engine_binding(scope, record["enrollment"], info)
        original = binding()
        digest = observe_model_elf(original)
        if binding() != original:
            raise ValueError("Model enrollment changed during inspection")
        return {"scope": "model_process_snapshot", "run_id": run_id, "review_digest": scope["review_digest"],
                "role": scope["role"], "runtime_sha256": original["engine_identity"]["runtime_sha256"],
                "status": "matched", "elf_sha256": digest, "rank_count": len(original["rank_pids"]),
                "request_transport_verified": False}

    def _original_capture(self, scope, body, frozen, online_key=None):
        marker = online_key[-1] if online_key else frozen["acceptance_probe_id"]
        if set(body) != {"request_id", "engine_identity"} or body["request_id"] != marker:
            raise ValueError("Foreign PD archive request")
        captures = self.root / "captures"
        folder = captures / scope["run_id"]
        _private(captures, directory=True)
        _private(folder, directory=True)
        claim = _capture_json(folder, "claim.json")
        if claim != {"scope": scope, "request_id": frozen["acceptance_probe_id"], "lease_deadline": frozen["lease_deadline"]}:
            raise ValueError("Sealed PD archive differs from the original claim")
        if online_key:
            folder = folder / ("online-" + marker)
            _private(folder, directory=True)
            if _capture_json(folder, "claim.json") != {"scope": scope, "key": list(online_key), "lease_deadline": frozen["lease_deadline"]}:
                raise ValueError("Sealed PD archive differs from the original online attempt")
        ready = self._readiness(scope, arm=False)["engine"]
        if (ready["state"] != "ready" or body["engine_identity"] != {k: ready[k] for k in ("container_id", "runtime_sha256")}):
            raise ValueError("Original PD engine generation cannot be confirmed")
        return folder, ready["gpu_ids"]

    def _sealed_decode(self, scope, body, frozen, online_key=None):
        marker = online_key[-1] if online_key else frozen["acceptance_probe_id"]
        try:
            folder, gpus = self._original_capture(scope, body, frozen, online_key)
            summary = _capture_json(folder, "capture.json")
            result = _capture_json(folder, "result.json")
        except FileNotFoundError:
            raise ValueError("Original Decode capture has no sealed result") from None
        identity = body["engine_identity"]
        if (type(summary) is not dict or type(result) is not dict
                or summary.get("scope") != scope or summary.get("request_id") != marker
                or summary.get("source_sha256") not in DECODE_PINS
                or summary.get("source_sha256") == RANKED_AUX_SOURCES and frozen.get("head_slice_sources") != RANKED_AUX_SOURCES
                or "head_slice_sources" in frozen and summary.get("source_sha256") != frozen["head_slice_sources"]
                or "rdma_model" in frozen and summary.get("source_sha256") != approved_rdma_sources(frozen["rdma_model"])
                or "model_elf_sha256" in result and (summary["source_sha256"] not in RDMA_PINS
                    or not _sha(result["model_elf_sha256"]) or result["model_elf_sha256"] != frozen.get("native_elf_sha256"))
                or "receiver_vf" in result and (summary["source_sha256"] not in RDMA_QUEUE_PINS or "model_elf_sha256" not in result
                    or result["receiver_vf"] != sender_vf_profile(frozen.get("rdma_receiver_vf")))
                or ("aux_tcp_writes" in result) != (summary["source_sha256"] in AUX_PINS)
                or not _sha(summary.get("packets_sha256"))
                or summary.get("result_sha256") != observation_digest(result)
                or summary.get("engine_identity") != identity or result.get("engine_identity") != identity):
            raise ValueError("Sealed Decode archive differs from the original request or commitment")
        ranks = result.get("ranks")
        if summary["source_sha256"] == RANKED_AUX_SOURCES:
            writes = result["aux_tcp_writes"]
            if type(writes) is not list or len(writes) > 512 or any(type(e) is not dict for e in writes):
                raise ValueError("Invalid sealed Decode ranked auxiliary writes")
            for event in writes:
                received_buffer({**event, "kind": "aux_tcp_written"}, event.get("rank"), ranked=True)
        if (type(ranks) is not list or len(ranks) != len(gpus)
                or any(type(row) is not dict or row.get("rank") != i or row.get("gpu_id") != gpu
                       or ("received_content" in row) != ("received_location_sha256" in row)
                       or "received_head_slices" in row and (summary["source_sha256"] != RANKED_AUX_SOURCES
                            or "received_content" not in row or not valid_received_head_slices(row["received_head_slices"], i))
                       or "receiver_mr" in row and (summary["source_sha256"] not in RDMA_PINS
                            or not valid_receiver(row["receiver_mr"], row.get("received_content"))
                            or "state" in row["receiver_mr"] and summary["source_sha256"] != RDMA_STATE_SOURCES)
                       or "receiver_queues" in row and (summary["source_sha256"] not in RDMA_QUEUE_PINS
                            or "receiver_mr" not in row or not valid_queues(row["receiver_queues"]))
                       or "received_tokens" in row and (summary["source_sha256"] != PAGED_AUX_SOURCES or "reused_prefix" in row
                            or not valid_received_tokens(row["received_tokens"], row.get("received_content")))
                       or "reused_prefix" in row and (summary["source_sha256"] not in (CANDIDATE, AUX_SOURCES, PAGED_AUX_SOURCES, *RDMA_PINS)
                            or not valid_reuse(row["reused_prefix"], row.get("received_content")))
                       or "received_content" in row and (summary["source_sha256"] not in CONTENT_PINS
                            or not valid_content(row["received_content"]) or not _sha(row["received_location_sha256"]))
                       for i, (row, gpu) in enumerate(zip(ranks, gpus, strict=True)))):
            raise ValueError("Sealed Decode ranks differ from observed physical devices")
        marks = summary.get("watermarks")
        if (type(marks) is not dict or set(marks) != {"route", *(f"rank-{i}" for i in range(len(ranks)))}
                or any(type(v) is not dict or type(v.get("attempts")) is not int or not 1 <= v["attempts"] <= 512
                       or v.get("lost") is not False or v.get("busy") is not False for v in marks.values())
                or type(summary.get("received_events")) is not int or summary["received_events"] > MAX_PACKETS
                or summary["received_events"] != sum(v["attempts"] for v in marks.values())):
            raise ValueError("Sealed Decode capture lacks its complete sender watermarks")
        return result

    def _sealed_prefill(self, scope, body, frozen, online_key=None):
        try:
            folder, gpus = self._original_capture(scope, body, frozen, online_key)
            seal = _capture_json(folder, "diagnostic-seal.json")
            record = _capture_json(folder, "diagnostic.json", max_bytes=min(MAX_PACKETS, (len(gpus) + 1) * 512) * 4096)
        except FileNotFoundError:
            raise ValueError("Original Prefill capture has no sealed diagnostic") from None
        if (type(record) is not dict or record.get("scope") != scope
                or record.get("request_id") != (online_key[-1] if online_key else frozen["acceptance_probe_id"])
                or record.get("engine_identity") != body["engine_identity"] or record.get("formal_acceptance") is not False
                or record.get("status") not in ("observed", "unconfirmed")
                or "model_elf_sha256" in record and (record.get("source_sha256") != RDMA_SOURCES
                    or not _sha(record["model_elf_sha256"]) or record["model_elf_sha256"] != frozen.get("native_elf_sha256"))
                or "sender_vf" in record and ("rdma_sender_vf" not in frozen or "model_elf_sha256" not in record
                    or record["sender_vf"] != sender_vf_profile(frozen["rdma_sender_vf"]))
                or record.get("source_sha256") not in (PREFILL_CANDIDATE, *SLICE_VERSIONS, RANKED_SLICE_SOURCES, RDMA_SOURCES, FULL_TRANSFER_SOURCES, SINGLE_CHUNK_SOURCES, PRE_CONTENT_SOURCES)
                or record.get("source_sha256") == RANKED_SLICE_SOURCES and frozen.get("head_slice_sources") != RANKED_SLICE_SOURCES
                or "head_slice_sources" in frozen and record.get("source_sha256") != frozen["head_slice_sources"]
                or type(seal) is not dict or not _gpu_ids(seal.get("gpu_ids")) or seal["gpu_ids"] != gpus
                or seal.get("diagnostic_sha256") != observation_digest(record)):
            raise ValueError("Sealed Prefill diagnostic differs from its original capture")
        return diagnostic_receipt(record)

    def _sealed_online_window(self, scope, body, frozen, key, receipt):
        folder, gpus = self._original_capture(scope, body, frozen, key)
        if (folder / "cancelled.json").exists():
            raise ValueError("Online capture was cancelled")
        enrolled = _capture_json(folder, "armed.json")
        window = _capture_json(folder, "window.json")
        prefill = scope["role"] == "prefill"
        record = _capture_json(folder, "diagnostic.json" if prefill else "capture.json",
                               max_bytes=min(MAX_PACKETS, (len(gpus) + 1) * 512) * 4096)
        route = receipt["diagnostic"]["route"] if prefill else receipt["route"]
        slots = ["route", *(f"rank-{i}" for i in range(len(gpus)))]
        if (type(enrolled) is not dict or type(window) is not dict or type(route) is not dict
                or set(enrolled) != {"epoch", "deadline", "starts"} or not _time(enrolled["deadline"])
                or enrolled["deadline"] > frozen["lease_deadline"] or type(enrolled["starts"]) is not dict or set(enrolled["starts"]) != set(slots)
                or type(enrolled["epoch"]) is not str or not re.fullmatch("[a-f0-9]{32}", enrolled["epoch"])
                or not _sha(record.get("packets_sha256")) or type(record.get("watermarks")) is not dict
                or set(record["watermarks"]) != set(slots)
                or any(type(m) is not dict or m.get("lost") is not False or m.get("busy") is not False
                       or type(m.get("attempts")) is not int for m in record["watermarks"].values())):
            raise ValueError("Online capture lacks its original producer interval")
        starts = [enrolled["starts"][s] for s in slots]
        ends = [record["watermarks"][s]["attempts"] for s in slots]
        if (any(type(s) is not int or type(e) is not int or not 0 <= s < e <= 512 for s, e in zip(starts, ends, strict=True))
                or type(route.get("bootstrap_room")) is not int or not 0 < route["bootstrap_room"] < 2**64
                or type(window.get("start")) is not list or type(window.get("end")) is not list
                or any(type(n) is not int for n in [*window["start"], *window["end"]])
                or window != {"version": CONCURRENT_PROTOCOL, "attempt": key[-1], "role": scope["role"], "room": str(route["bootstrap_room"]),
                              "epoch": enrolled["epoch"], "start": starts, "end": ends, "trace_sha256": record["packets_sha256"]}):
            raise ValueError("Online capture differs from its sealed role receipt")
        return window

    def _collect(self, request):
        scope = request["scope"]
        record = self._record(scope)
        prefill = scope["role"] == "prefill"
        if prefill and (record["lifecycle"] != "active" or record["probe_state"] != "completed"):
            raise ValueError("Original Prefill probe has no completed observation")
        with self._lock:
            capture = self._captures.get(scope["run_id"])
        if "dp_capture_sources" in record["enrollment"]:
            from .pd_attention_dp_runtime import _role_events

            if capture is not None and request["action"] == "collect":
                with capture.lock:
                    if not capture.closed and capture.thread is not None:
                        capture.collect(request)
            body = request["body"]
            folder, gpus = self._original_capture(scope, body, record["enrollment"])
            window = _capture_json(folder, "dp2-window.json", max_bytes=4 * 1024**2)
            if (window["scope"] != scope or window["request_id"] != body["request_id"]
                    or window["engine_identity"] != body["engine_identity"] or window["source_sha256"] != record["enrollment"]["dp_capture_sources"]
                    or window["pd_dp_protocol"] != record["enrollment"]["pd_dp_protocol"]
                    or [row["gpu_id"] for row in window["before"]["ranks"]] != gpus):
                raise ValueError("Foreign DP2 diagnostic archive")
            if "gateway_receipt" in window and (window["pd_dp_protocol"] != "attention_dp2_gateway_v1"
                    or window["gateway_receipt"] != _capture_json(folder, "dp-gateway-window.json", max_bytes=2*1024**2)
                    or window["gateway_receipt"]["gateway"]["profile_sha256"] != record["enrollment"]["dp_gateway_profile_sha256"]):
                raise ValueError("Sealed gateway observation differs from the original enrollment")
            _role_events(window, scope["role"])
            self._record(scope)
            return {"engine_identity": window["engine_identity"], "dp2_diagnostic": window}
        if capture is not None and request["action"] == "collect":
            with capture.lock:
                if not capture.closed and capture.thread is not None and capture.online_key is None and not capture.attempts:
                    result = diagnostic_receipt(capture.collect_diagnostic(request)) if prefill else capture.collect(request)
                    self._record(scope)
                    return result
        read_seal = self._sealed_prefill if prefill else self._sealed_decode
        result = read_seal(scope, request["body"], record["enrollment"])
        self._record(scope)
        return result

    def _restoration(self, scope):
        with self._lock:
            record = self.store.record(scope)
            if record["lifecycle"] not in {"fenced", "retired"}:
                raise ValueError("Original observation has not been fenced locally")
            # A legacy Host can have a local fence but no close notification.
            self._release_capture(scope["run_id"])
        end = next(e for e in reversed(record["events"]) if e["kind"] in {"observation_closed", "fenced"})
        directory = self.root / "enrollments"
        run_id = scope["run_id"]
        sample = self._sample(directory / (run_id + ".after.json"), scope, since=end["recorded_at"])
        raw = _read(directory / (run_id + ".after"), 2 * 1024 * 1024)
        after = hashlib.sha256(raw).hexdigest()
        resources = sample.get("owned_resources")
        if (sample.get("state_sha256") != after or type(resources) is not dict
                or set(resources) != {"containers", "processes", "listeners", "workspaces", "leases"}
                or any(type(items) is not list for items in resources.values())):
            raise ValueError("Incomplete independent post-fence resource inventory")
        before = None
        if record["enrollment"]:
            if record["enrollment"]["boot_id"] != sample["boot_id"]:
                raise ValueError("Site rebooted since its original baseline")
            before = hashlib.sha256(self.store.original_baseline(scope)).hexdigest()
        return {"before_sha256": before, "after_sha256": after, "remaining": {k: len(v) for k, v in resources.items()}}

    def _close_observation(self, scope):
        # Persist before releasing the live capture. A lost reply can be retried
        # after restart, and cannot renew a claim or send another HTTP request.
        with self._lock:
            self.store.fence(scope)
            self._release_capture(scope["run_id"])
            self.store.mark_observation_closed(scope)
        return {"closed": True}

    def _release_capture(self, run_id):
        self.online.close_run(run_id)
        capture = self._captures.get(run_id)
        if capture is not None:
            capture.close()
            del self._captures[run_id]

    def handle(self, request):
        if (type(request) is not dict or set(request) != {"protocol", "action", "scope", "nonce", "body", "expires_at"}
                or request["protocol"] != "pilot-pd-site-v1" or type(request["nonce"]) is not str
                or not re.fullmatch("[a-f0-9]{32}", request["nonce"]) or not _time(request["expires_at"])
                or request["expires_at"] <= self.store.clock() or type(request["body"]) is not dict):
            raise ValueError("Invalid or expired PD observer request")
        action, scope, body = request["action"], request["scope"], request["body"]
        if action == "inventory":
            return self._inventory(scope, body)
        if action == "dp_gateway_visibility":
            return self._gateway_visibility(scope, body)
        if action == "serving_capability" and type(scope) is dict and "run_id" not in scope:
            _site_scope({**scope, "run_id": "0" * 32})
            if not body:
                return {"online_protocol": ONLINE_PROTOCOL}
            if body == {"online_protocol": CONCURRENT_PROTOCOL}:
                return {"online_protocol": CONCURRENT_PROTOCOL}
            raise ValueError("Unsupported online observation protocol")
        _site_scope(scope)
        if action.startswith("serving_"):
            return self.online.handle(request)
        if action == "baseline":
            result = self.store.baseline(request, await_sample=self.await_baseline)
            with self._lock:
                frozen = self._record(scope)["enrollment"]
                if self._capture_required(scope["role"], frozen):
                    self._reserve(scope, frozen)
                    plan = body.get("online_capture_plan")
                    if plan is not None:
                        from .pd_site_protocol import online_rank_capture
                        from .pd_site_serving import _digest

                        if _digest(plan) != scope["plan_digest"] or not online_rank_capture(plan):
                            raise ValueError("Online capture requires its original reviewed plan")
                        capture = self._captures[scope["run_id"]]
                        capture.keep_channel = True
                        if plan["pd_online_protocol"] == CONCURRENT_PROTOCOL:
                            capture.concurrent_limit = plan["max_concurrency"]
                return result
        if action == "readiness" and not body:
            return self._readiness(scope)
        if action == "dp_gateway_observe":
            from .pd_site_gateway_observer import GatewayObservation

            self._record(scope)
            with self._lock:
                capture = self._captures.get(scope["run_id"])
            if not capture or capture.closed or getattr(capture, "protocol", None) != "attention_dp2_gateway_v1":
                raise ValueError("No armed model gateway observation")
            with capture.lock:
                if not capture.audit:
                    capture.audit = GatewayObservation(capture, body)
                    capture.resources.callback(capture.audit.close)
                if capture.audit.body != body or capture.audit.finished.is_set():
                    raise ValueError("Gateway observation was interrupted or replaced")
                return {"request_id": capture.marker, "route_sha256": capture.audit.route, "observing": True}
        if action == "probe" and scope["role"] == "prefill":
            self._record(scope)
            return self.store.probe(request)
        if action == "read_probe" and scope["role"] == "prefill":
            record = self._record(scope)
            frozen = record["enrollment"]
            if (record["lifecycle"] != "active" or record["probe_state"] != "completed"
                    or body != {"request_id": frozen["acceptance_probe_id"], "router_identity": frozen["router_identity"]}):
                raise ValueError("Original router probe has no matching completed receipt")
            return record["completion"]
        if action in {"collect", "read_collection"}:
            return self._collect(request)
        if action == "close_observation" and not body:
            return self._close_observation(scope)
        if action == "restoration" and not body:
            return self._restoration(scope)
        raise ValueError("PD observer has no independently verified result for this operation")
