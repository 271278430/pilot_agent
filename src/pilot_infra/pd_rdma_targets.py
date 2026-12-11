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
        if slot is not None or not selected or not 0 < len(items) * len(selected) <= 256:
            return {}
        ranges = [(base + page * size, size) for base, size in items for page in selected]
        backend = queue.kv_manager.engine
        engine = getattr(backend, "engine", backend)
        if type(engine) is not TransferEngine:
            return {}
        regions = engine.pilot_receiver_regions(event["room"], event["rank"], ranges)
        if type(regions) is not list or len(regions) != len(ranges):
            return {}
        target = []
        generations = []
        for (tag, offset, size, generation), (_, expected) in zip(regions, ranges, strict=True):
            if type(generation) is not int or not 0 < generation < 2**64 or size != expected:
                return {}
            target.append((tag, offset, size))
            generations.append([tag, offset, size, generation])
        raw = json.dumps(sorted(generations), separators=(",", ":")).encode()
        return {"receiver_mr": {**_pilot_rdma_coverage(target), "generation_sha256": hashlib.sha256(raw).hexdigest()}}
    except Exception:
        return {}


def valid_receiver(value, content):
    return (type(value) is dict and set(value) == {"coverage_sha256", "generation_sha256", "bytes"}
            and type(content) is dict and content.get("state_buffers") == 0 and type(value["bytes"]) is int
            and 0 < value["bytes"] == content.get("kv_bytes") and all(type(value[k]) is str and re.fullmatch("[a-f0-9]{64}", value[k])
                for k in ("coverage_sha256", "generation_sha256")))
