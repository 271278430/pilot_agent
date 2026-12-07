"""Correlate exploratory multi-DP observations without treating them as acceptance."""

import re

from .pd_participants import device_partition
from .pd_trace_sglang import parse_events, unique_probe_room


def correlate_parallel_observation(probe, prefill_lines, decode_lines, *, prefill_groups, decode_groups,
                                   required_extra_state=False):
    """Inspect one request against supplied DP groups; records remain in-process observations.

    A caller must obtain the partitions independently from the actual engine
    and bind logical devices to physical devices. This function cannot prove
    provenance, complete state inventory, or independently observed transfer.
    """
    if (not isinstance(probe, dict) or not isinstance(probe.get("probe_id"), str)
            or not re.fullmatch(r"[a-f0-9]{32}", probe["probe_id"])
            or type(required_extra_state) is not bool):
        raise ValueError("Invalid parallel PD probe")
    groups = {"prefill": device_partition(prefill_groups), "decode": device_partition(decode_groups)}
    events = {"prefill": parse_events(prefill_lines), "decode": parse_events(decode_lines)}
    result = {"status": "incomplete", "http_ok": type(probe.get("status")) is int
              and probe["status"] == 200 and isinstance(probe.get("output"), str) and bool(probe["output"].strip()),
              "route_correlated": False, "participants": {}, "kv_correlated": False,
              "extra_state_returns": "unobserved", "aux_returns": "unobserved",
              "provenance": "in_process_exploratory_logs",
              "production_acceptance": False}
    room = unique_probe_room(events, probe["probe_id"])
    if room is None:
        return result
    result["route_correlated"] = True
    relevant = {role: [event for event in rows if type(event.get("room")) is int and event["room"] == room]
                for role, rows in events.items()}
    bindings = [event for event in relevant["prefill"] if event["event"] == "prefill_binding"]
    commits = [event for event in relevant["decode"] if event["event"] == "decode_commit"]

    def participants(role, rows):
        if not rows:
            return None
        dp = rows[0].get("attention_dp_rank")
        if type(dp) is not int or dp not in groups[role]:
            return None
        devices, ids = set(), set()
        for event in rows:
            gpu, rid = event.get("logical_gpu"), event.get("rid")
            if (type(gpu) is not int or gpu in devices or gpu not in groups[role][dp]
                    or type(event.get("attention_dp_rank")) is not int or event["attention_dp_rank"] != dp
                    or not isinstance(rid, str) or not rid.strip() or len(rid) > 128
                    or event.get("fake") is not False
                    or (role == "decode" and event.get("metadata_valid") is not True)):
                return None
            devices.add(gpu)
            ids.add(rid)
        if devices != groups[role][dp] or len(ids) != 1:
            return None
        return dp, devices

    prefill = participants("prefill", bindings)
    decode = participants("decode", commits)
    if prefill is None or decode is None:
        return result
    result["participants"] = {"prefill": {"attention_dp_rank": prefill[0], "logical_gpus": sorted(prefill[1])},
                              "decode": {"attention_dp_rank": decode[0], "logical_gpus": sorted(decode[1])}}
    transfers = [event for event in relevant["prefill"] if event["event"] == "kv_result"]
    if any(type(event.get("logical_gpu")) is not int or event["logical_gpu"] not in prefill[1]
           or type(event.get("attention_dp_rank")) is not int or event["attention_dp_rank"] != prefill[0]
           for event in transfers):
        return result
    kv_bytes = {}
    for gpu in prefill[1]:
        sent = [event for event in transfers if event["logical_gpu"] == gpu]
        if not sent or any(type(event.get("bytes")) is not int or event["bytes"] <= 0
                           or type(event.get("return_code")) is not int or event["return_code"] != 0
                           or type(event.get("final")) is not bool or event["final"] is not (index == len(sent) - 1)
                           for index, event in enumerate(sent)):
            return result
        kv_bytes[str(gpu)] = sum(event["bytes"] for event in sent)
    result["kv_bytes_by_gpu"] = kv_bytes
    def returns(prefix, required):
        rows = [event for event in relevant["prefill"] if event["event"] in {prefix + "_started", prefix + "_result"}]
        if not rows:
            return "unobserved"
        pending = {gpu: 0 for gpu in prefill[1]}
        returned = set()
        for event in rows:
            gpu = event.get("logical_gpu")
            if (type(gpu) is not int or gpu not in pending or type(event.get("attention_dp_rank")) is not int
                    or event["attention_dp_rank"] != prefill[0]):
                return "incomplete"
            if event["event"] == prefix + "_started":
                pending[gpu] += 1
            elif pending[gpu] == 0:
                return "incomplete"
            else:
                pending[gpu] -= 1
                if type(event.get("return_code")) is not int:
                    return "incomplete"
                if event["return_code"] != 0:
                    return "failed"
                returned.add(gpu)
        if any(pending.values()) or (required and returned != prefill[1]):
            return "incomplete"
        return "observed_success"

    result["extra_state_returns"] = returns("extra", required_extra_state)
    result["aux_returns"] = returns("aux", True)
    if (result["extra_state_returns"] in {"failed", "incomplete"}
            or (required_extra_state and result["extra_state_returns"] != "observed_success")
            or result["aux_returns"] != "observed_success"):
        return result
    result["kv_correlated"] = result["http_ok"]
    if result["kv_correlated"]:
        result["status"] = "correlated_observation"
    return result
