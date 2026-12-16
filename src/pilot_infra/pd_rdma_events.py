from collections import defaultdict

from .pd_rdma_targets import _pilot_rdma_coverage

EVENTS = {
    "begin": ("call", "room", "rank", "component"),
    "end": ("call", "return_code"),
    "batch": ("call", "submission", "entries", "outer_retry"),
    "entry": ("call", "submission", "index", "bytes", "write"),
    "work": ("call", "submission", "index", "offset", "bytes", "retry", "chain", "position", "signaled", "write"),
    "doorbell": ("chain", "qp", "peer_qp", "generation", "context_fd", "port", "requested", "posted", "errno"),
    "completion": ("call", "chain", "position", "anchor_chain", "anchor_position", "qp", "status", "opcode", "direct"),
    "retry": ("call", "submission", "index", "offset", "count", "maximum"),
}
OPERANDS = {
    "begin": (8, 8, 4, 4),
    "end": (8, -8),
    "batch": (8, 8, 8, -4),
    "entry": (8, 8, 8, 8, 4),
    "work": (8, 8, 8, 8, 4, 4, 8, -4, 4, 4),
    "doorbell": (8, 4, 4, 8, -4, 1, -4, 8, -4),
    "completion": (8, 8, 8, 8, 8, 4, -4, -4, 4),
    "retry": (8, 8, 8, 8, 4, 4),
}


def _event(raw):
    if type(raw) is list and raw and raw[0] == "peer_route":
        if (len(raw) != 6 or any(type(n) is not int or not 0 < n < 2**64 for n in (raw[1], raw[2], raw[5]))
                or raw[3] == raw[4] or any(type(tag) is not str or len(tag) != 64 or any(c not in "0123456789abcdef" for c in tag) for tag in raw[3:5])):
            raise ValueError("Invalid native peer route")
        return "peer_route", dict(zip(("call", "chain", "local", "peer", "generation"), raw[1:], strict=True))
    if type(raw) is list and raw and raw[0] == "queue_path":
        fields = ("call", "chain", "qp", "peer_qp", "context_fd", "port", "major", "minor", "ns_dev", "ns_ino")
        widths = (64, 64, 24, 24, 31, 8, 32, 32, 64, 64)
        if (len(raw) != 11 or any(type(n) is not int or not 0 <= n < 1 << bits for n, bits in zip(raw[1:], widths, strict=True))
                or any(not raw[i] for i in (1, 2, 3, 4, 6, 7, 9, 10))):
            raise ValueError("Invalid sampled native queue path")
        return "queue_path", dict(zip(fields, raw[1:], strict=True))
    if type(raw) is list and raw and raw[0] == "target":
        if (len(raw) != 6 or any(type(n) is not int or not 0 < n < 2**64 for n in raw[1:3])
                or type(raw[3]) is not int or not 0 <= raw[3] < 1024 or type(raw[4]) is not str
                or len(raw[4]) != 64 or any(c not in "0123456789abcdef" for c in raw[4])
                or type(raw[5]) is not int or not 0 <= raw[5] < 1 << 24):
            raise ValueError("Invalid request-scoped wire target")
        return "target", dict(zip(("call", "chain", "position", "tag", "start"), raw[1:], strict=True))
    if type(raw) is not list or not raw or type(raw[0]) is not str or raw[0] not in EVENTS:
        raise ValueError("Unknown Mooncake event")
    name = raw[0]
    args = raw[1:]
    if len(args) != len(EVENTS[name]):
        raise ValueError("Incomplete Mooncake event")
    for value, width in zip(args, OPERANDS[name], strict=True):
        bits = 8 * abs(width) - int(width < 0)
        if type(value) is not int or not (-(1 << bits) if width < 0 else 0) <= value < 1 << bits:
            raise ValueError("Invalid Mooncake event operand")
    return name, dict(zip(EVENTS[name], args, strict=True))


def _call(records, room, rank, calls, chains, queues):
    if type(records) is not list or not 7 <= len(records) <= 1024:
        raise ValueError("Incomplete native transfer call")
    start, begin = _event(records[0])
    finish, end = _event(records[-1])
    if (start != "begin" or finish != "end" or not begin["call"] or begin["call"] in calls
            or end != {"call": begin["call"], "return_code": 0} or begin["room"] != room or begin["rank"] != rank
            or begin["component"] not in (0, 1, 2)):
        raise ValueError("Foreign, repeated or unsuccessful native transfer call")
    calls.add(begin["call"])
    by_kind = defaultdict(list)
    for seq, raw in enumerate(records[1:-1]):
        kind, row = _event(raw)
        if kind not in {"batch", "entry", "work", "target", "queue_path", "peer_route", "doorbell", "completion"} or row.get("call", begin["call"]) != begin["call"]:
            raise ValueError("Retried or ambiguous native transfer call")
        by_kind[kind].append(row)
        row["seq"] = seq
    batch, = by_kind["batch"]
    size = batch["entries"]
    if not 0 < size <= len(records) or batch["outer_retry"] or batch["submission"] != 1:
        raise ValueError("Unsupported native batch")
    entries = {}
    for row in by_kind["entry"]:
        index = row["index"]
        if row["submission"] != 1 or not row["bytes"] or row["write"] != 1 or index >= size or index in entries:
            raise ValueError("Invalid native entry")
        if batch["seq"] >= row["seq"]:
            raise ValueError("Entry precedes its batch")
        entries[index] = row
    if len(entries) != size:
        raise ValueError("Missing native entries")
    work, spans, positions = {}, defaultdict(list), defaultdict(set)
    for row in by_kind["work"]:
        chain, pos, index = row["chain"], row["position"], row["index"]
        if (row["submission"] != 1 or index not in entries or row["write"] != 1 or row["retry"] or not row["bytes"]
                or entries[index]["seq"] >= row["seq"] or not chain or chain in chains or pos < 0
                or row["signaled"] not in (0, 1) or (chain, pos) in work):
            raise ValueError("Missing, repeated or unsupported native write")
        work[chain, pos] = row
        positions[chain].add(pos)
        spans[index].append((row["offset"], row["bytes"]))
    for index, entry in entries.items():
        cursor = 0
        for offset, count in sorted(spans[index]):
            if offset != cursor:
                raise ValueError("Gap or overlap in native entry slices")
            cursor += count
        if cursor != entry["bytes"]:
            raise ValueError("Incomplete native entry coverage")
    posts = {}
    for row in by_kind["doorbell"]:
        chain, requested, qp = row["chain"], row["requested"], row["qp"]
        if (chain not in positions or chain in posts or not 0 < requested <= len(work) or row["errno"] or row["posted"] != requested
                or positions[chain] != set(range(requested)) or not 0 < qp < 2**24 or not 0 < row["peer_qp"] < 2**24
                or row["context_fd"] < 0 or not row["port"]
                or any(work[chain, i]["seq"] >= row["seq"] for i in positions[chain])):
            raise ValueError("Queue post did not cover the entire observed chain")
        identity = (row["context_fd"], row["port"], row["peer_qp"], row["generation"])
        if queues.setdefault(qp, identity) != identity:
            raise ValueError("Ambiguous or reused queue generation")
        posts[chain] = row
    if posts.keys() != positions.keys():
        raise ValueError("Missing native queue post")
    completions = {}
    for row in by_kind["completion"]:
        key = row["chain"], row["position"]
        anchor = row["anchor_chain"], row["anchor_position"]
        if (key not in work or key in completions or row["qp"] != posts[key[0]]["qp"] or row["status"] or row["opcode"] != 1
                or posts[key[0]]["seq"] >= row["seq"]
                or key[0] != anchor[0] or anchor[1] < key[1] or anchor not in work or work[anchor]["signaled"] != 1
                or row["direct"] != int(key == anchor) or work[key]["signaled"] != row["direct"]):
            raise ValueError("Unsuccessful, ambiguous or foreign RDMA WRITE completion")
        completions[key] = anchor
    if (completions.keys() != work.keys() or any(completions.get(anchor) != anchor for anchor in completions.values())):
        raise ValueError("Completion has no direct hardware anchor")
    for chain, posted in positions.items():
        next_signal = None
        for pos in reversed(range(len(posted))):
            if work[chain, pos]["signaled"]:
                next_signal = pos
            if completions[chain, pos] != (chain, next_signal):
                raise ValueError("Indirect completion skipped a signaled WR")
    chains.update(posts)
    targets = {}
    for row in by_kind["target"]:
        key = row["chain"], row["position"]
        if (key in targets or key not in work or not work[key]["seq"] < row["seq"] < posts[key[0]]["seq"]
                or row["start"] + work[key]["bytes"] > 1 << 24):
            raise ValueError("Wire target differs from its posted and completed WR")
        targets[key] = (row["tag"], row["start"], work[key]["bytes"])
    paths = {}
    for row in by_kind["queue_path"]:
        chain = row["chain"]
        if (chain in paths or chain not in posts or not max(work[chain, i]["seq"] for i in positions[chain]) < row["seq"] < posts[chain]["seq"]
                or any(row[k] != posts[chain][k] for k in ("qp", "peer_qp", "port", "context_fd"))):
            raise ValueError("Observed queue path differs from its original post")
        paths[chain] = (row["major"], row["minor"], row["port"], row["ns_dev"], row["ns_ino"])
    routes = {}
    path_order = {row["chain"]: row["seq"] for row in by_kind["queue_path"]}
    for row in by_kind["peer_route"]:
        chain = row["chain"]
        if chain not in paths or chain in routes or not path_order[chain] < row["seq"] < posts[chain]["seq"]:
            raise ValueError("Peer route does not identify an original observed queue")
        routes[chain] = row["local"], row["peer"], row["generation"]
    return (begin["component"], sum(r["bytes"] for r in entries.values()), len(work),
            list(targets.values()) if targets.keys() == work.keys() else [], set(paths.values()) if paths.keys() == posts.keys() else set(),
            set(routes.values()) if routes.keys() == posts.keys() else set())


def sender_writes(records, room, rank):
    if (type(records) is not list or not 1 <= len(records) <= 64
            or any(type(call) is not list for call in records) or sum(map(len, records)) > 2048):
        raise ValueError("Native request exceeds its capture budget")
    calls, chains, queues = set(), set(), {}
    result = {"kv_bytes": 0, "state_bytes": 0, "aux_bytes": 0, "work_requests": 0}
    targets = [[], []]
    complete = [True, True]
    paths, all_paths, routes, all_routes = set(), True, set(), True
    for call in records:
        component, size, work, intervals, observed_paths, peers = _call(call, room, rank, calls, chains, queues)
        all_routes = all_routes and bool(peers)
        routes.update(peers)
        all_paths = all_paths and bool(observed_paths)
        paths.update(observed_paths)
        if component in (0, 1):
            complete[component] &= bool(intervals)
            targets[component].extend(intervals)
        result[("kv_bytes", "state_bytes", "aux_bytes")[component]] += size
        result["work_requests"] += work
    if not result["kv_bytes"]:
        raise ValueError("No request-scoped native KV writes")
    for component, field in enumerate(("kv_target", "state_target")):
        if complete[component] and targets[component]:
            result[field] = _pilot_rdma_coverage(targets[component])
    if "kv_target" in result and "state_target" in result:
        _pilot_rdma_coverage(targets[0] + targets[1])
    if all_paths and len(paths) == 1:
        major, minor, port, dev, ino = paths.pop()
        result["sender_path"] = {"major_minor": f"{major}:{minor}", "port": port, "netns": [dev, ino]}
        if (all_routes and 1 <= len(routes) <= 8
                and len({tag for local, peer, _ in routes for tag in (local, peer)}) == 2 * len(routes)
                and len({generation for _, _, generation in routes}) == 1):
            result["sender_peers"] = sorted([local, peer] for local, peer, _ in routes)
    return result


def check_records(records):
    if (type(records) is not list or len(records) > 64
            or any(type(call) is not list or len(call) > 1024 for call in records)
            or sum(map(len, records)) > 2048):
        raise ValueError("Unbounded native RDMA records")
    for call in records:
        for row in call:
            _event(row)


def rank_calls(events, room):
    selected = sorted((e for e in events if e["room"] == room), key=lambda e: e["seq"])
    if not any(e["kind"] == "native_writes" for e in selected):
        return []
    batches, intervals, pending = {}, {}, {}
    types = {"batch_return": 0, "state_batch": 1, "aux_batch": 2}
    for event in selected:
        kind = event["kind"]
        if kind != "native_writes" and kind not in types:
            continue
        span = tuple(event.get(key) for key in ("start", "stop", "step", "final"))
        if kind in types:
            call = pending.pop((span, types[kind]), None)
            if call is None:
                raise ValueError("No original native call for the synchronous application batch")
            rows = [r for _, part in batches[call] for r in part]
            submitted = [r for r in rows if r[0] == "entry"]
            if (len(submitted) != event["block_count"] or sum(_event(r)[1]["bytes"] for r in submitted) != event["submitted_bytes"]
                    or rows[-1] != ["end", call, event["return_code"]]):
                raise ValueError("Native calls do not match the original component batch")
            continue
        call, part, parts, rows = (event[key] for key in ("call", "part", "parts", "rows"))
        if (any(type(n) is not int for n in (call, part, parts)) or not 0 < call < 2**64
                or not 0 <= part < parts <= 128 or type(rows) is not list or not 1 <= len(rows) <= 8):
            raise ValueError("Invalid native capture packet")
        for row in rows:
            _event(row)
        group = batches.setdefault(call, [])
        if (len(batches) > 64 or intervals.setdefault(call, span) != span or len(group) != part or group and group[0][0] != parts
                or part < parts - 1 and len(rows) != 8 or not part and rows[0][:2] != ["begin", call]):
            raise ValueError("Repeated, incomplete or foreign native capture packet")
        group.append((parts, rows))
        if part + 1 == parts:
            name, begin = _event(group[0][1][0])
            key = span, begin["component"]
            if name != "begin" or begin["room"] != room or begin["rank"] != event["rank"] or key in pending:
                raise ValueError("Native call has an ambiguous application batch")
            pending[key] = call
    if pending or any(len(group) != group[0][0] for group in batches.values()):
        raise ValueError("Missing native capture tail")
    return [[row for _, part in group for row in part] for group in batches.values()]
