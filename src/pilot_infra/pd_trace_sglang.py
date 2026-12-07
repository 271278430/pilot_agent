"""Experimental request/KV instrumentation for an explicitly copied SGLang source tree.

This only transforms supplied source text. It does not authenticate records,
modify an installation, launch a service, or constitute production acceptance.
"""

import hashlib
import json
import re

FILES = (
    "srt/entrypoints/openai/serving_chat.py",
    "srt/disaggregation/prefill.py",
    "srt/disaggregation/mooncake/conn.py",
    "srt/disaggregation/decode.py",
)

IDENTITY_SOURCE = """import threading
_pilot_pd_tls = threading.local()

def _pilot_pd_identity(manager):
    # Attention TP rank repeats across DP groups. Keep the actual engine and
    # device identities separate instead of treating that rank as a GPU index.
    args = manager.kv_args
    return {"logical_gpu": getattr(args, "gpu_id", None),
            "engine_rank": getattr(args, "engine_rank", None),
            "system_dp_rank": getattr(args, "system_dp_rank", None),
            "attention_dp_rank": getattr(manager, "attn_dp_rank", None)}
"""


def _replace_once(source, old, new):
    if source.count(old) != 1:
        raise ValueError("SGLang source differs from the supported instrumentation layout")
    return source.replace(old, new, 1)


def instrument_sources(sources):
    """Add bounded, non-content trace points to four matching source files."""
    if not isinstance(sources, dict) or set(sources) != set(FILES) or any(
        not isinstance(value, str) or len(value.encode("utf-8")) > 2_000_000 for value in sources.values()
    ):
        raise ValueError("Expected the four bounded SGLang source files")
    result = dict(sources)
    chat, prefill, conn, decode = FILES
    result[chat] = _replace_once(result[chat], "        adapted_request = GenerateReqInput(\n", """        try:
            _pilot_pd_marker = getattr(request, "user", None)
            if not isinstance(_pilot_pd_marker, str) or not __import__("re").fullmatch(r"[a-f0-9]{32}", _pilot_pd_marker):
                _pilot_pd_marker = None
            print("PILOT_PD_EVENT=" + __import__("json").dumps({"event": "route", "marker": _pilot_pd_marker,
                  "room": request.bootstrap_room}, separators=(",", ":")), flush=True)
        except Exception:
            pass
        adapted_request = GenerateReqInput(
""")
    result[prefill] = _replace_once(result[prefill], "        req.disagg_kv_sender = kv_sender_class(\n", """        try:
            print("PILOT_PD_EVENT=" + __import__("json").dumps({"event": "prefill_binding", "rid": req.rid,
                  "room": req.bootstrap_room, "rank": self.tp_rank,
                  "logical_gpu": self.scheduler.ps.gpu_id, "attention_dp_rank": self.scheduler.ps.attn_dp_rank,
                  "fake": req.bootstrap_host == FAKE_BOOTSTRAP_HOST}, separators=(",", ":")), flush=True)
        except Exception:
            pass
        req.disagg_kv_sender = kv_sender_class(
""")
    result[conn] = _replace_once(result[conn], "import threading\n", IDENTITY_SOURCE)
    result[conn] = _replace_once(result[conn], "                        if len(kv_chunk.prefill_kv_indices) == 0 or skip_kv:\n", """                        _pilot_pd_tls.room = kv_chunk.room
                        _pilot_pd_tls.final = kv_chunk.is_last_chunk
                        if len(kv_chunk.prefill_kv_indices) == 0 or skip_kv:
""")
    result[conn] = _replace_once(result[conn], "                        if ret != 0:\n                            with self.session_lock:\n", """                        _pilot_pd_tls.room = None
                        if ret != 0:
                            with self.session_lock:
""")
    result[conn] = _replace_once(result[conn], "        total_length = sum(lengths)\n        logger.info(\n", """        total_length = sum(lengths)
        try:
            if getattr(_pilot_pd_tls, "room", None) is not None:
                print("PILOT_PD_EVENT=" + __import__("json").dumps({"event": "kv_result",
                      "room": int(_pilot_pd_tls.room), "rank": int(self.attn_tp_rank),
                      **_pilot_pd_identity(self), "bytes": int(total_length),
                      "return_code": int(ret), "final": bool(_pilot_pd_tls.final)},
                      separators=(",", ":")), flush=True)
        except Exception:
            pass
        logger.info(
""")
    guarded_call = "                                _pilot_extra_state_result = self.maybe_send_extra(\n"
    guarded = guarded_call in result[conn]
    call_prefix = "_pilot_extra_state_result = " if guarded else ""
    state_anchor = ("                            if kv_chunk.state_indices and not skip_state:\n"
                    f"                                {call_prefix}self.maybe_send_extra(\n")
    result[conn] = _replace_once(result[conn], state_anchor, """                            if kv_chunk.state_indices and not skip_state:
                                try:
                                    print("PILOT_PD_EVENT=" + __import__("json").dumps({"event": "extra_started",
                                          "room": int(kv_chunk.room), "rank": int(self.attn_tp_rank),
                                          **_pilot_pd_identity(self),
                                          "time": __import__("time").time()}, separators=(",", ":")), flush=True)
                                except Exception:
                                    pass
""" + f"                                {call_prefix}self.maybe_send_extra(\n")
    extra = f"""                                {call_prefix}self.maybe_send_extra(
                                    req,
                                    kv_chunk.state_indices,
                                    executor,
                                    target_rank_registration_info,
                                )
"""
    result_name = "_pilot_extra_state_result" if guarded else "_pilot_extra_result"
    traced_extra = (extra if guarded else extra.replace("self.maybe_send_extra(", "_pilot_extra_result = self.maybe_send_extra(", 1))
    traced_extra += f"""                                try:
                                    print("PILOT_PD_EVENT=" + __import__("json").dumps({{"event": "extra_result",
                                          "room": int(kv_chunk.room), "rank": int(self.attn_tp_rank),
                                          **_pilot_pd_identity(self),
                                          "return_code": {result_name} if type({result_name}) is int else None,
                                          "return_type": type({result_name}).__name__, "time": __import__("time").time()}},
                                          separators=(",", ":")), flush=True)
                                except Exception:
                                    pass
"""
    result[conn] = _replace_once(result[conn], extra, traced_extra)
    result[conn] = _replace_once(result[conn], "                            ret = self.send_aux(\n", """                            try:
                                print("PILOT_PD_EVENT=" + __import__("json").dumps({"event": "aux_started",
                                      "room": int(kv_chunk.room), "rank": int(self.attn_tp_rank),
                                      **_pilot_pd_identity(self),
                                      "time": __import__("time").time()}, separators=(",", ":")), flush=True)
                            except Exception:
                                pass
                            ret = self.send_aux(
""")
    vote = ("                            polls.append(ret == 0 and type(_pilot_extra_state_result) is int "
            "and _pilot_extra_state_result == 0)\n" if guarded else
            "                            polls.append(True if ret == 0 else False)\n")
    result[conn] = _replace_once(result[conn], vote, """                            try:
                                print("PILOT_PD_EVENT=" + __import__("json").dumps({"event": "aux_result",
                                      "room": int(kv_chunk.room), "rank": int(self.attn_tp_rank),
                                      **_pilot_pd_identity(self),
                                      "return_code": int(ret), "time": __import__("time").time()},
                                      separators=(",", ":")), flush=True)
                            except Exception:
                                pass
""" + vote)
    old_status = """        self._connect(na.to_tcp(), is_ipv6=na.is_ipv6).send_multipart(
            [
                str(room).encode("ascii"),
                str(status).encode("ascii"),
                str(prefill_rank).encode("ascii"),
            ]
        )
"""
    start_status = """        try:
            print("PILOT_PD_EVENT=" + __import__("json").dumps({"event": "status_send_started",
                  "room": int(room), "rank": int(prefill_rank), "status": int(status),
                  **_pilot_pd_identity(self),
                  "time": __import__("time").time()}, separators=(",", ":")), flush=True)
        except Exception:
            pass
"""
    new_status = start_status + old_status + """        try:
            print("PILOT_PD_EVENT=" + __import__("json").dumps({"event": "status_queued",
                  "room": int(room), "rank": int(prefill_rank), "status": int(status),
                  **_pilot_pd_identity(self),
                  "time": __import__("time").time()}, separators=(",", ":")), flush=True)
        except Exception:
            pass
"""
    result[conn] = _replace_once(result[conn], old_status, new_status)
    result[conn] = _replace_once(result[conn], "                            # Only sync status when all the dst ranks have received the kvcache\n", """                            try:
                                print("PILOT_PD_EVENT=" + __import__("json").dumps({"event": "status_quorum",
                                      "room": int(kv_chunk.room), "rank": int(self.attn_tp_rank),
                                      **_pilot_pd_identity(self),
                                      "responses": len(polls), "required": int(req.required_dst_info_num),
                                      "all_success": all(polls), "time": __import__("time").time()},
                                      separators=(",", ":")), flush=True)
                            except Exception:
                                pass
                            # Only sync status when all the dst ranks have received the kvcache
""")
    result[conn] = _replace_once(result[conn], "                prefill_rank = int(prefill_rank.decode(\"ascii\"))\n", """                prefill_rank = int(prefill_rank.decode("ascii"))
                try:
                    print("PILOT_PD_EVENT=" + __import__("json").dumps({"event": "status_received",
                          "room": int(bootstrap_room), "rank": int(self.attn_tp_rank),
                          **_pilot_pd_identity(self),
                          "prefill_rank": int(prefill_rank), "status": int(status),
                          "time": __import__("time").time()}, separators=(",", ":")), flush=True)
                except Exception:
                    pass
""")
    old = "        decode_req.kv_receiver.clear()\n        decode_req.kv_receiver = None\n        decode_req.req.time_stats.set_wait_queue_entry_time()\n"
    new = """        try:
            print("PILOT_PD_EVENT=" + __import__("json").dumps({"event": "decode_commit",
                  "rid": decode_req.req.rid, "room": int(expected_room), "rank": self.tp_rank,
                  "logical_gpu": self.scheduler.ps.gpu_id, "attention_dp_rank": self.scheduler.ps.attn_dp_rank,
                  "metadata_valid": actual_room == expected_room,
                  "fake": _is_fake_transfer(decode_req.req, self.scheduler.server_args)},
                  separators=(",", ":")), flush=True)
        except Exception:
            pass
""" + old
    result[decode] = _replace_once(result[decode], old, new)
    for name, text in result.items():
        compile(text, name, "exec")
    return result


def source_hashes(sources):
    return {name: hashlib.sha256(value.encode("utf-8")).hexdigest() for name, value in sources.items()}


def parse_events(lines):
    """Extract only bounded structured trace lines; never persist prompt contents."""
    if not isinstance(lines, list) or len(lines) > 512:
        raise ValueError("Invalid trace line count")
    events = []
    for line in lines:
        if not isinstance(line, str) or len(line) > 8192:
            raise ValueError("Invalid trace line")
        marker = "PILOT_PD_EVENT="
        if marker not in line:
            continue
        try:
            value = json.loads(line.split(marker, 1)[1])
        except (ValueError, RecursionError) as exc:
            raise ValueError("Invalid structured PD observation") from exc
        if not isinstance(value, dict) or not isinstance(value.get("event"), str) or value.get("event") not in {
            "route", "prefill_binding", "kv_result", "extra_started", "extra_result", "aux_started", "aux_result",
            "status_quorum", "status_send_started", "status_queued", "status_received", "decode_commit"
        }:
            raise ValueError("Unexpected structured PD observation")
        events.append(value)
    return events


def unique_probe_room(by_role, marker):
    """Require a one-to-one marker/room binding within both observed route streams."""
    rooms = []
    for role in ("prefill", "decode"):
        routes = [event for event in by_role[role] if event["event"] == "route"]
        matches = [event.get("room") for event in routes if event.get("marker") == marker]
        if len(matches) != 1 or type(matches[0]) is not int or matches[0] <= 0:
            return None
        room = matches[0]
        if any(event.get("room") == room and event.get("marker") != marker for event in routes):
            return None
        rooms.append(room)
    return rooms[0] if rooms[0] == rooms[1] else None


def correlate_observation(probe, prefill_lines, decode_lines, ranks):
    """Check one probe against observed route, transfer and commit events.

    Output is explicitly exploratory: the engine and its logs share a process
    and are not a trusted, independently authenticated evidence source.
    """
    if (not isinstance(probe, dict) or not isinstance(probe.get("probe_id"), str)
            or not re.fullmatch(r"[a-f0-9]{32}", probe["probe_id"])
            or type(ranks) is not int or not 1 <= ranks <= 8):
        raise ValueError("Invalid exploratory PD probe")
    by_role = {"prefill": parse_events(prefill_lines), "decode": parse_events(decode_lines)}
    result = {"http_ok": type(probe.get("status")) is int and probe["status"] == 200
              and bool(isinstance(probe.get("output"), str) and probe["output"].strip()),
              "route_correlated": False, "prefill_ranks": [], "decode_ranks": [],
              "kv_correlated": False, "extra_state_returns": "unobserved", "aux_returns": "unobserved",
              "status": "incomplete", "provenance": "in_process_exploratory_logs"}
    room = unique_probe_room(by_role, probe["probe_id"])
    if room is None:
        return result
    result["route_correlated"] = True
    # These are still in-process observations. In particular, an absent
    # extra-state event cannot prove that a model did not require state.
    related = [e for e in by_role["prefill"] if type(e.get("room")) is int and e["room"] == room]
    extra = [e for e in related if e["event"] in {"extra_started", "extra_result"}]
    aux = [e for e in related if e["event"] == "aux_result"]
    if any(type(e.get("rank")) is not int or not 0 <= e["rank"] < ranks for e in extra + aux):
        return result
    if extra:
        returned = [e for e in extra if e["event"] == "extra_result"]
        pending = [0] * ranks
        unordered = False
        for event in extra:
            rank = event["rank"]
            if event["event"] == "extra_started":
                pending[rank] += 1
            elif pending[rank]:
                pending[rank] -= 1
            else:
                unordered = True
        if any(type(e.get("return_code")) is int and e["return_code"] != 0 for e in returned):
            result["extra_state_returns"] = "failed"
        elif (any(type(e.get("return_code")) is not int for e in returned)
              or unordered or any(pending)):
            result["extra_state_returns"] = "incomplete"
        else:
            result["extra_state_returns"] = "observed_success"
    if aux:
        if any(type(e.get("return_code")) is int and e["return_code"] != 0 for e in aux):
            result["aux_returns"] = "failed"
        elif any(type(e.get("return_code")) is not int for e in aux):
            result["aux_returns"] = "incomplete"
        else:
            result["aux_returns"] = "observed_success"
    bindings = [e for e in by_role["prefill"] if e["event"] == "prefill_binding" and type(e.get("room")) is int and e["room"] == room]
    transfers = [e for e in by_role["prefill"] if e["event"] == "kv_result" and type(e.get("room")) is int and e["room"] == room]
    commits = [e for e in by_role["decode"] if e["event"] == "decode_commit" and type(e.get("room")) is int and e["room"] == room]
    prefill_ids, decode_ids = set(), set()
    for rank in range(ranks):
        bound = [e for e in bindings if type(e.get("rank")) is int and e["rank"] == rank]
        sent = [e for e in transfers if type(e.get("rank")) is int and e["rank"] == rank]
        received = [e for e in commits if type(e.get("rank")) is int and e["rank"] == rank]
        if (len(bound) == 1 and bound[0].get("fake") is False
                and isinstance(bound[0].get("rid"), str) and bound[0]["rid"].strip() and sent
                and all(type(e.get("bytes")) is int and e["bytes"] > 0
                        and type(e.get("return_code")) is int and e["return_code"] == 0
                        and type(e.get("logical_gpu")) is int and e["logical_gpu"] == rank
                        and type(e.get("final")) is bool and e["final"] is (index == len(sent) - 1)
                        for index, e in enumerate(sent))):
            result["prefill_ranks"].append({"rank": rank, "transfers": len(sent),
                                            "bytes": sum(e["bytes"] for e in sent)})
            prefill_ids.add(bound[0]["rid"])
        if (len(received) == 1 and received[0].get("metadata_valid") is True and received[0].get("fake") is False
                and isinstance(received[0].get("rid"), str) and received[0]["rid"].strip()):
            result["decode_ranks"].append(rank)
            decode_ids.add(received[0]["rid"])
    result["kv_correlated"] = (result["http_ok"]
                               and len(result["prefill_ranks"]) == len(result["decode_ranks"]) == ranks
                               and len(prefill_ids) == len(decode_ids) == 1)
    if (result["kv_correlated"] and result["extra_state_returns"] not in {"failed", "incomplete"}
            and result["aux_returns"] not in {"failed", "incomplete"}):
        result["status"] = "correlated_observation"
    return result
