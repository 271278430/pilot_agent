import re


def _pilot_rdma_coverage(spans):
    import hashlib
    import json

    if type(spans) is not list or not 0 < len(spans) <= 2048:
        raise ValueError("Missing or excessive RDMA target ranges")
    merged = []
    for tag, start, size in sorted(spans):
        if (type(tag) is not str or len(tag) != 64 or any(c not in "0123456789abcdef" for c in tag)
                or type(start) is not int or type(size) is not int or not 0 <= start < start + size <= 1 << 24):
            raise ValueError("Invalid RDMA target interval")
        if merged and merged[-1][0] == tag:
            if start < merged[-1][2]:
                raise ValueError("Multiple writes cover one target byte")
            if start == merged[-1][2]:
                merged[-1][2] += size
                continue
        merged.append([tag, start, start + size])
    raw = json.dumps(merged, separators=(",", ":")).encode()
    return {"coverage_sha256": hashlib.sha256(raw).hexdigest(), "bytes": sum(end - start for _, start, end in merged)}


def _pilot_decode_mrs(queue, pages, prefix_len, slot, event):
    import hashlib
    import json

    try:
        from mooncake.engine import TransferEngine

        args = queue.kv_manager.kv_args
        selected = pages[prefix_len // event["page_size"]:]
        items = list(zip(args.kv_data_ptrs, args.kv_item_lens, strict=True))
        if not selected or not 0 < len(items) * len(selected) <= 256:
            return {}
        ranges = [(base + page * size, size) for base, size in items for page in selected]
        kv_count = len(ranges)
        if slot is not None:
            if (type(slot) is not int or slot < 0 or prefix_len or
                    [getattr(t, "name", t).lower() for t in args.state_types] != ["mamba"]):
                return {}
            ptrs, = args.state_data_ptrs
            sizes, = args.state_item_lens
            lengths, = args.state_data_lens
            if not 0 < len(ptrs) <= 256 - kv_count:
                return {}
            for base, size, length in zip(ptrs, sizes, lengths, strict=True):
                if any(type(n) is not int or n <= 0 for n in (base, size, length)) or (slot + 1) * size > length:
                    return {}
                ranges.append((base + slot * size, size))
        backend = queue.kv_manager.engine
        engine = getattr(backend, "engine", backend)
        if type(engine) is not TransferEngine:
            return {}
        queues = []
        try:
            regions = engine.pilot_receiver_regions(event["room"], event["rank"], ranges, queues)
        except TypeError:
            queues = []
            regions = engine.pilot_receiver_regions(event["room"], event["rank"], ranges)
        if type(regions) is not list or len(regions) != len(ranges):
            return {}
        def registered(rows):
            target, generations = [], []
            for (tag, offset, size, generation), (_, expected) in rows:
                if type(generation) is not int or not 0 < generation < 2**64 or size != expected:
                    raise ValueError("Invalid receiver registration")
                target.append((tag, offset, size))
                generations.append([tag, offset, size, generation])
            raw = json.dumps(sorted(generations), separators=(",", ":")).encode()
            return {**_pilot_rdma_coverage(target), "generation_sha256": hashlib.sha256(raw).hexdigest()}

        rows = list(zip(regions, ranges, strict=True))
        receipt = registered(rows[:kv_count])
        if slot is not None:
            _pilot_rdma_coverage([(tag, start, size) for tag, start, size, _ in regions])
            receipt["state"] = registered(rows[kv_count:])
        return {**_pilot_queue_inventory(queues), "receiver_mr": receipt}
    except Exception:
        return {}


def valid_receiver(value, content):
    if type(value) is not dict or type(content) is not dict:
        return False
    fields = {"coverage_sha256", "generation_sha256", "bytes"}
    def registered(row, size):
        return (type(row) is dict and type(row.get("bytes")) is int and 0 < row["bytes"] == size
                and all(type(row.get(k)) is str and re.fullmatch("[a-f0-9]{64}", row[k])
                        for k in ("coverage_sha256", "generation_sha256")))
    if not registered(value, content.get("kv_bytes")):
        return False
    if content.get("state_buffers") == 0:
        return set(value) == fields
    state = value.get("state")
    return (type(content.get("state_buffers")) is int and content["state_buffers"] > 0 and set(value) == fields | {"state"}
            and registered(state, content.get("state_bytes")) and set(state) == fields)


def _pilot_queue_inventory(rows):
    if rows == ["pristine"]:
        return {"receiver_route_pristine": True}
    if type(rows) is not list or not 1 <= len(rows) <= 8:
        return {}
    peers, addresses = [], set()
    path = None
    for row in rows:
        if not isinstance(row, (tuple, list)) or len(row) != 8:
            return {}
        major, minor, port, dev, ino, local, peer, generation = row
        if (any(type(n) is not int or not 0 < n < 2**64 for n in (major, port, dev, ino, generation))
                or type(minor) is not int or not 0 <= minor < 2**32 or major >= 2**32 or port > 255
                or any(type(tag) is not str or len(tag) != 64 or any(c not in "0123456789abcdef" for c in tag) for tag in (local, peer))
                or local == peer or local in addresses or peer in addresses or peers and generation != peers[0][2]):
            return {}
        current = {"netns": [dev, ino], "major_minor": f"{major}:{minor}", "port": port}
        if path is not None and current != path:
            return {}
        path = current
        addresses.update((local, peer))
        peers.append([local, peer, generation])
    return {"receiver_queues": {"path": path, "peers": sorted(peers)}}


def valid_queues(value):
    if (type(value) is not dict or set(value) != {"path", "peers"} or type(value["peers"]) is not list
            or not 1 <= len(value["peers"]) <= 8):
        return False
    try:
        path = value["path"]
        if (type(path) is not dict or type(path.get("netns")) is not list or len(path["netns"]) != 2
                or any(type(peer) is not list or len(peer) != 3 for peer in value["peers"])):
            return False
        major, minor = map(int, path["major_minor"].split(":"))
        rows = [[major, minor, path["port"], *path["netns"], *pair] for pair in value["peers"]]
        return _pilot_queue_inventory(rows).get("receiver_queues") == value
    except (AttributeError, KeyError, TypeError, ValueError):
        return False


def _pilot_pack_queues(queues):
    import base64

    peers = queues["peers"]
    ids = b"".join(bytes.fromhex(local + peer) for local, peer, _ in peers)
    return [queues["path"], peers[0][2], base64.b64encode(ids).decode("ascii")]


def unpack_queues(wire):
    import base64

    if type(wire) is not list or len(wire) != 3 or type(wire[2]) is not str or not 88 <= len(wire[2]) <= 684:
        raise ValueError("Invalid packed RC queue inventory")
    ids = base64.b64decode(wire[2], validate=True)
    if not 64 <= len(ids) <= 512 or len(ids) % 64:
        raise ValueError("Invalid RC queue tag width")
    peers = [[ids[i:i+32].hex(), ids[i+32:i+64].hex(), wire[1]] for i in range(0, len(ids), 64)]
    return {"path": wire[0], "peers": peers}
