import base64
import hashlib
import re
import time

from .inference_stream import matches_protocol, valid_serving_sample
from .pd_evidence import ready_component_identity
from .pd_site_probe import (
    CONCURRENT_PROTOCOL,
    ONLINE_PROTOCOLS,
    PATH,
    encode_generation,
    generation_body,
    generation_protocol,
)
from .store import digest


class PDOnlineClient:
    def online_identity(self, task, *, sealed=True, deadline=None, capture_roles=None):
        from .distributed_service import DistributedService

        evidence = task.get("evidence")
        if (task.get("status") != "running" or task.get("execution_backend") != "pd_site_v1"
                or task["plan"].get("pd_transport") != "ssh_tcp" or task["plan"].get("pd_online_serving") is not True
                or task["plan"].get("pd_online_protocol") not in ONLINE_PROTOCOLS
                or self.clock() >= task["deadline"] or not isinstance(evidence, dict) or not evidence.get("site_collection_sha256")
                or not DistributedService.verified_evidence(task, evidence)):
            raise ValueError("Online PD requires the original accepted running deployment")
        identities = {}
        for node in task["plan"]["nodes"]:
            names = ("engine", "router") if node["role"] == "prefill" else ("engine",)
            expected = {name: ready_component_identity(task, node, name) for name in names}
            body = {"plan": task["plan"]}
            if sealed:
                body["receipt_sha256"] = digest(task["site_collection"][node["role"]]["receipt"])
            else:
                body["runtime_only"] = True
            result = self._call(task, node, "serving_identity", body, call_deadline=deadline)
            if result == {"components": expected, "rank_capture": True}:
                if capture_roles is not None:
                    capture_roles.add(node["role"])
            elif result != {"components": expected}:
                raise ValueError("Original PD router or engine identity changed")
            identities[node["role"]] = expected
        return identities

    def online_transfer(self, task, service_id, request_id, attempt, *, arm=False, cancel=False, deadline=None):
        from .pd_site_adapter import SiteReceiptUnavailable
        from .pd_site_collection import (
            check_decode_receipt,
            check_prefill_diagnostic,
            valid_online_window,
        )

        collection = {"run_id": task["run_id"], "review_digest": task["review"]["digest"], "request_id": attempt,
                      "service_id": service_id, "serving_request_id": request_id}
        if cancel and (arm or task["plan"].get("pd_online_protocol") != CONCURRENT_PROTOCOL):
            raise ValueError("Only a concurrent capture claim can be cancelled separately")
        arm_deadline = (self.clock() + deadline) / 2 if arm else None
        for node in task["plan"]["nodes"]:
            role = node["role"]
            body = {"plan": task["plan"], "engine_identity": ready_component_identity(task, node, "engine"),
                    "receipt_sha256": digest(task["site_collection"][role]["receipt"]),
                    "service_id": service_id, "request_id": request_id, "attempt": attempt}
            try:
                if cancel:
                    response = self._call(task, node, "serving_cancel_transfer", body, call_deadline=deadline)
                    collection[role] = {"status": "cancelled" if response == {"cancelled": True} else "unconfirmed"}
                elif arm:
                    response = self._call(task, node, "serving_arm_transfer", {**body, "deadline": deadline}, call_deadline=arm_deadline)
                    collection[role] = {"status": "armed" if response == {"armed": True} else "unconfirmed"}
                else:
                    try:
                        response = self._call(task, node, "serving_collect_transfer", body, call_deadline=deadline)
                    except (SiteReceiptUnavailable, TimeoutError):
                        response = self._call(task, node, "serving_collect_transfer", body, call_deadline=deadline)
                    if type(response) is not dict or response.get("engine_identity") != body["engine_identity"]:
                        raise ValueError("Original online capture identity changed")
                    material = {}
                    if task["plan"].get("pd_online_protocol") == CONCURRENT_PROTOCOL:
                        raw = response["diagnostic"] if role == "prefill" else response
                        window = response.get("capture_window")
                        if not valid_online_window(window, role, attempt, raw["route"]["bootstrap_room"], len(node["gpu_ids"])):
                            raise ValueError("The request does not match the observed concurrent capture window")
                        material["capture_window"] = window
                        response = {k: v for k, v in response.items() if k != "capture_window"}
                    if role == "prefill":
                        if set(response) != {"diagnostic", "engine_identity"}:
                            raise ValueError("Invalid original online Prefill receipt")
                        check_prefill_diagnostic({**task, "acceptance_probe_id": attempt}, node, response["diagnostic"])
                    else:
                        check_decode_receipt(response)
                        if (response["route"]["observed_marker"] != attempt or any(row["request_id"] != attempt for row in response["ranks"])
                                or "model_elf_sha256" in response):
                            raise ValueError("Invalid original online Decode receipt")
                    collection[role] = {"status": "collected", "receipt": response, **material}
            except (KeyError, OSError, RuntimeError, TypeError, ValueError):
                collection[role] = {"status": "unconfirmed"}
        if arm or cancel:
            return all(collection[role]["status"] == ("cancelled" if cancel else "armed") for role in ("prefill", "decode"))
        return {"collection": collection, "collection_sha256": digest(collection)}

    def online_attempt(self, task, service_id, request_id, attempt, *, cancel=False, renew=False, deadline=None):
        prefill = next(node for node in task["plan"]["nodes"] if node["role"] == "prefill")
        body = {"service_id": service_id, "request_id": request_id, "attempt": attempt}
        if renew and not cancel:
            body["renew"] = True
        result = self._call(task, prefill, "serving_cancel" if cancel else "serving_read", body, call_deadline=deadline)
        if (type(result) is not dict or set(result) - {"status", "sample", "text"} or result.get("status") not in
                {"running", "succeeded", "failed", "unknown", "cancelled"}):
            raise ValueError("Invalid original online PD attempt receipt")
        plan, sample = task["plan"], result.get("sample")
        if sample is not None and (not valid_serving_sample(sample, result.get("text"), plan["max_new_tokens"])
                                   or "generation_protocol" in sample and not _online_protocol(sample["generation_protocol"], plan)):
            raise ValueError("Invalid original online PD measurement")
        if result["status"] == "succeeded" and (not valid_serving_sample(sample, result.get("text"), plan["max_new_tokens"], complete=True)
                or plan.get("pd_online_protocol") in ONLINE_PROTOCOLS and "generation_protocol" not in sample):
            raise ValueError("No complete original online PD attempt measurement")
        return result

    def online_generate(self, task, request, attempt, deadline, cancelled, progress, received):
        from .pd_site_adapter import SiteReceiptUnavailable

        end = min(deadline, task["deadline"])
        key = (task, request.service_id, request.request_id, attempt)
        if (not re.fullmatch("[a-f0-9]{32}", attempt) or not 0 < end - self.clock() <= 300 or cancelled()
                or not 0 < len(request.prompt.encode()) <= 65536 or not 1 <= request.max_tokens <= task["plan"]["max_new_tokens"]):
            raise ValueError("Online PD attempt expired before dispatch")
        capture_roles = set()
        identities = self.online_identity(task, deadline=end, capture_roles=capture_roles)
        payload = generation_body(task["plan"]["served_model_name"], attempt, request.prompt, request.max_tokens, stream=True)
        protocol = task["plan"]["pd_online_protocol"]
        expected = generation_protocol(payload, encode_generation(payload), version=protocol)
        prefill = next(node for node in task["plan"]["nodes"] if node["role"] == "prefill")
        body = {"plan": task["plan"], "components": identities["prefill"], "deadline": end, "attempt": attempt,
                "receipt_sha256": digest(task["site_collection"]["prefill"]["receipt"]), "prompt_b64": base64.b64encode(request.prompt.encode()).decode("ascii"),
                "service_id": request.service_id, "request_id": request.request_id, "max_tokens": request.max_tokens}
        if self.clock() >= end or cancelled():
            raise InterruptedError("Online PD authorization changed before dispatch")
        first = None
        previous = ""
        success = False
        refresh = time.monotonic() + 3
        pause = .15
        retry_read = True
        capture = capture_roles == {"prefill", "decode"}
        concurrent_claim = capture and protocol == CONCURRENT_PROTOCOL
        submitted = False
        try:
            if capture:
                armed = self.online_transfer(*key, arm=True, deadline=end)
                if concurrent_claim and not armed:
                    self.online_transfer(*key, cancel=True, deadline=end)
                    concurrent_claim = False
            if capture or protocol == CONCURRENT_PROTOCOL:
                progress({"pd_transfer": {"decision": {"status": "unconfirmed", "reason": "observation_missing"}}})
                if self.clock() >= end or cancelled():
                    raise InterruptedError("Online PD attempt expired before generation")
            progress({"identity_before_send": True, "pd_dispatch_intent": True, "pd_expected_protocol_sha256": digest(expected)})
            submitted = True
            try:
                self._call(task, prefill, "serving_begin", body)
            except (SiteReceiptUnavailable, TimeoutError):
                pass
            while self.clock() < end and not cancelled():
                if time.monotonic() >= refresh:
                    if self.online_identity(task, sealed=False, deadline=end) != identities:
                        raise ValueError("Original PD service changed during the request")
                    refresh = time.monotonic() + 3
                if cancelled() or self.clock() >= end:
                    break
                try:
                    result = self.online_attempt(*key, renew=True, deadline=end)
                    retry_read = True
                except (SiteReceiptUnavailable, TimeoutError):
                    if not retry_read:
                        raise
                    retry_read = False
                    continue
                status = result["status"]
                sample, text = result.get("sample"), result.get("text")
                if type(text) is not str or not text.startswith(previous) or len(text) > 65536:
                    raise ValueError("Online PD stream prefix is unavailable")
                if (not valid_serving_sample(sample, text, request.max_tokens) or ("generation_protocol" in sample or text)
                        and not matches_protocol(sample.get("generation_protocol"), expected)):
                    raise ValueError("Invalid online PD measurement")
                if text and first is None:
                    first = time.perf_counter()
                sample = {**sample, "router_ttft_ms": (first - received) * 1000 if first is not None else None}
                progress(sample)
                previous = text
                if status not in {"running", "succeeded"}:
                    raise ValueError("Original online PD request did not complete")
                if status == "succeeded":
                    if (not text or sample["ttft_ms"] is None or not sample["prompt_tokens"] or not sample["completion_tokens"]
                            or self.online_identity(task, deadline=end) != identities or self.clock() >= end or cancelled()):
                        raise ValueError("Online PD completion is no longer attributable")
                    success = True
                    return text, sample
                self.sleep(min(pause, max(0, end - self.clock())))
                pause = min(1, pause * 1.5)
            raise InterruptedError("Online PD request cancelled or expired")
        finally:
            if concurrent_claim and not success:
                self.online_transfer(*key, cancel=True, deadline=self.clock() + 5)
            if submitted and not success:
                try:
                    receipt = self.online_attempt(*key, cancel=True)
                    measured = receipt.get("sample")
                    if (valid_serving_sample(measured, None, request.max_tokens) and measured["output_chars"] >= len(previous)
                            and (not measured["output_chars"] and "generation_protocol" not in measured
                                 or matches_protocol(measured.get("generation_protocol"), expected))
                            and (measured["output_chars"] != len(previous) or measured["output_sha256"] == hashlib.sha256(previous.encode()).hexdigest())):
                        progress(measured)
                except (ValueError, OSError, RuntimeError):
                    pass


def _online_protocol(value, plan):
    if type(value) is not dict:
        return False
    limit = value.get("max_tokens")
    if (type(limit) is not int or not 1 <= limit <= plan["max_new_tokens"]
            or not all(type(value.get(k)) is str and re.fullmatch("[a-f0-9]{64}", value[k]) for k in ("request_sha256", "wire_sha256"))):
        return False
    protocol = plan.get("pd_online_protocol")
    return protocol in ONLINE_PROTOCOLS and matches_protocol(value, {"version": protocol, "method": "POST", "path": PATH, "model": plan["served_model_name"],
                                    "stream": True, "temperature": 0, "enable_thinking": False, "max_tokens": limit,
                                    "request_sha256": value["request_sha256"], "wire_sha256": value["wire_sha256"]})
