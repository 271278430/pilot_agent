"""Content commitments for bounded request-owned SGLang device buffers."""

import re


def valid_content(value):
    counts = ("pages", "kv_buffers", "kv_bytes", "state_buffers", "state_bytes", "segments")
    digests = ("layout_sha256", "payload_sha256")
    return (type(value) is dict and set(value) == {*counts, *digests}
            and all(type(value[k]) is int and value[k] >= 0 for k in counts)
            and all(isinstance(value[k], str) and re.fullmatch("[0-9a-f]{64}", value[k]) for k in digests)
            and value["pages"] >= 1 and value["kv_buffers"] >= 2 and value["kv_buffers"] % 2 == 0
            and value["segments"] == value["pages"] * value["kv_buffers"] + value["state_buffers"] <= 4096
            and value["kv_bytes"] >= value["pages"] * value["kv_buffers"]
            and value["state_bytes"] >= value["state_buffers"]
            and bool(value["state_buffers"]) == bool(value["state_bytes"])
            and value["kv_bytes"] + value["state_bytes"] <= 64 * 1024**2)


def valid_reuse(value, suffix):
    return (type(value) is dict and set(value) == {"tokens", "page_size", "content", "input_tokens", "input_ids_sha256"}
            and type(value["page_size"]) is int and 1 <= value["page_size"] <= 65536
            and type(value["tokens"]) is int and 0 < value["tokens"] < 65536
            and type(value["input_tokens"]) is int and value["tokens"] < value["input_tokens"] <= 65536
            and type(value["input_ids_sha256"]) is str and re.fullmatch("[a-f0-9]{64}", value["input_ids_sha256"]) is not None
            and valid_content(value["content"]) and valid_content(suffix)
            and not value["content"]["state_buffers"] and not suffix["state_buffers"]
            and value["content"]["pages"] * value["page_size"] == value["tokens"]
            and suffix["pages"] == (value["input_tokens"] - value["tokens"] + value["page_size"] - 1) // value["page_size"]
            and value["content"]["kv_buffers"] == suffix["kv_buffers"]
            and value["content"]["kv_bytes"] * suffix["pages"] == suffix["kv_bytes"] * value["content"]["pages"]
            and value["content"]["pages"] + suffix["pages"] <= 2048
            and value["content"]["segments"] + suffix["segments"] <= 4096
            and value["content"]["kv_bytes"] + suffix["kv_bytes"] <= 64 * 1024**2)


def valid_received_tokens(value, content):
    if (type(value) is not dict or set(value) != {"input_tokens", "page_size", "request_payload_sha256"}
            or not valid_content(content) or content["state_buffers"]):
        return False
    page, tokens, payload = value["page_size"], value["input_tokens"], value["request_payload_sha256"]
    return (type(page) is int and page in (2, 4) and type(tokens) is int and (content["pages"] - 1) * page < tokens <= content["pages"] * page
            and type(payload) is str and re.fullmatch("[0-9a-f]{64}", payload) is not None
            and (tokens % page != 0 or payload == content["payload_sha256"]))


def _pilot_pd_ranges(pool, args, pages, slot, layers, prefix_tokens, input_ids):
    import hashlib
    import json

    if type(prefix_tokens) is not int or prefix_tokens < 0 or prefix_tokens % args.page_size:
        raise ValueError("Unsupported Decode prefix length")
    count = prefix_tokens // args.page_size
    if not count:
        return _pilot_pd_content(pool, args, pages, slot, layers), None, None
    sizes = args.kv_item_lens
    if (slot is not None or args.state_types or not prefix_tokens < len(input_ids) <= 65536
            or len(pages) != (len(input_ids) + args.page_size - 1) // args.page_size
            or any(type(token) is not int or not 0 <= token < 2**31 for token in input_ids)
            or not count < len(pages) <= 2048 or len(set(pages)) != len(pages)
            or not 2 <= len(sizes) <= 4096 // len(pages) or any(type(s) is not int or s <= 0 for s in sizes)
            or sum(sizes) * len(pages) > 64 * 1024**2):
        raise ValueError("Unsupported cached KV page range")
    prefix, prefix_location, _ = _pilot_pd_content(pool, args, pages[:count], None, layers)
    suffix = _pilot_pd_content(pool, args, pages[count:], None, layers)
    return suffix, {"tokens": prefix_tokens, "page_size": args.page_size, "content": prefix, "input_tokens": len(input_ids),
                    "input_ids_sha256": hashlib.sha256(json.dumps(input_ids, separators=(",", ":")).encode()).hexdigest()}, prefix_location


def _pilot_pd_content(pool, kv_args, pages, state_slot, num_layers):
    import hashlib
    import json

    import torch

    def require(ok):
        if not ok:
            raise ValueError("Unsupported request buffer layout or observation budget")

    def encoded(value):
        return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()

    page_size = kv_args.page_size
    require(type(page_size) is int and 1 <= page_size <= 65536
            and type(num_layers) is int and 1 <= num_layers <= 2048
            and type(pages) is list and 0 < len(pages) <= 2048
            and all(type(i) is int and i >= 0 for i in pages) and len(set(pages)) == len(pages)
            and kv_args.num_draft_entries == 0 and kv_args.pp_rank == 0
            and type(kv_args.gpu_id) is int and kv_args.gpu_id >= 0)
    attn = getattr(pool, "full_kv_pool", pool)
    require(not getattr(attn, "use_hnd", False) and page_size == pool.page_size)
    keys, values = attn.k_buffer, attn.v_buffer
    count = len(keys)
    require(0 < count == len(values) <= num_layers and len(pages) * 2 * count <= 4096
            and len(kv_args.kv_data_ptrs) == len(kv_args.kv_data_lens) == len(kv_args.kv_item_lens) == 2 * count
            and len(kv_args.kv_layer_ids) in (0, 2 * count))
    if attn is pool:
        layers = list(range(num_layers))
    else:
        mapping = pool.full_attention_layer_id_mapping
        require(len(mapping) == count and set(mapping.values()) == set(range(count)))
        layers = sorted(mapping, key=mapping.__getitem__)
    require(len(layers) == count)
    ids = layers * 2
    transfer_ids = list(kv_args.kv_layer_ids)
    require(not transfer_ids or len(transfer_ids) == 2 * count and all(type(i) is int and i >= 0 for i in transfer_ids))
    transfer_ids = transfer_ids or [None] * (2 * count)
    state_types = [getattr(kind, "name", kind).lower() for kind in kv_args.state_types]
    require(state_types in ([], ["mamba"]) and len(kv_args.state_data_ptrs) == len(state_types)
            and len(kv_args.state_item_lens) == len(state_types) and len(kv_args.state_data_lens) == len(state_types)
            and len(kv_args.state_layer_ids) == len(state_types))
    buffers = [("k" if i < count else "v", ids[i], t) for i, t in enumerate([*keys, *values])]
    ptrs, lengths, items = (list(v) for v in (kv_args.kv_data_ptrs, kv_args.kv_data_lens, kv_args.kv_item_lens))
    kv_count = len(buffers)
    all_layers = set(ids)
    if state_types:
        require(type(state_slot) is int and state_slot >= 0)
        mamba = pool.mamba_pool
        layers = list(mamba.mamba_layer_ids)
        require(0 < len(layers) <= num_layers and len(set(layers)) == len(layers)
                and not all_layers.intersection(layers))
        all_layers.update(layers)
        tensors = mamba.mamba_cache
        require(isinstance(tensors.conv, (list, tuple)) and 1 <= len(tensors.conv) <= 16)
        fields = [(f"conv-{i}", v) for i, v in enumerate(tensors.conv)] + [("temporal", tensors.temporal)]
        entries = len(fields) * len(layers)
        require(len(pages) * kv_count + entries <= 4096 and len(kv_args.state_layer_ids[0]) in (0, entries)
                and len(kv_args.state_data_ptrs[0]) == len(kv_args.state_data_lens[0]) == len(kv_args.state_item_lens[0]) == entries)
        for name, tensor in fields:
            require(torch.is_tensor(tensor) and tensor.shape[0] == len(layers))
            buffers.extend((name, layer, tensor[i]) for i, layer in enumerate(layers))
        state_ids = list(kv_args.state_layer_ids[0])
        require(all(type(i) is int and i >= 0 for i in state_ids))
        transfer_ids.extend(state_ids or [None] * entries)
        ptrs.extend(kv_args.state_data_ptrs[0])
        lengths.extend(kv_args.state_data_lens[0])
        items.extend(kv_args.state_item_lens[0])
    else:
        require(state_slot is None)
    require(all(type(i) is int for i in all_layers) and all_layers == set(range(num_layers))
            and len(ptrs) == len(lengths) == len(items) == len(buffers)
            and all(type(n) is int and n > 0 for seq in (ptrs, lengths, items) for n in seq))
    state_count = len(buffers) - kv_count
    segments = len(pages) * kv_count + state_count
    kv_bytes, state_bytes = sum(items[:kv_count]) * len(pages), sum(items[kv_count:])
    require(segments <= 4096 and kv_bytes + state_bytes <= 64 * 1024**2)
    ranges = sorted(zip(ptrs, lengths, strict=True))
    require(all(a + size <= b for (a, size), (b, _) in zip(ranges, ranges[1:], strict=False)))
    layout, leaves = [], []
    for i, (name, layer, tensor) in enumerate(buffers):
        kv = i < kv_count
        width, selected = (page_size, pages) if kv else (1, [state_slot])
        require(torch.is_tensor(tensor) and tensor.layout == torch.strided and tensor.is_contiguous()
                and tensor.device.type in ("cuda", "musa", "privateuseone") and tensor.device.index == kv_args.gpu_id
                and 2 <= tensor.ndim <= 8 and tensor.data_ptr() == ptrs[i] and tensor.nbytes >= lengths[i]
                and tensor[0].nbytes * width == items[i] and (max(selected) + 1) * items[i] <= lengths[i])
        layout.append([name, layer, transfer_ids[i], str(tensor.dtype), list(tensor.shape[1:]), width, len(selected), items[i]])
        for index in selected:
            block = tensor[index * width:(index + 1) * width].detach().view(torch.uint8).cpu().numpy()
            require(block.nbytes == items[i])
            leaves.append(hashlib.sha256(memoryview(block).cast("B")).digest())
    summary = {"pages": len(pages), "kv_buffers": kv_count, "state_buffers": state_count, "segments": segments,
               "kv_bytes": kv_bytes, "state_bytes": state_bytes,
               "layout_sha256": hashlib.sha256(encoded(layout)).hexdigest(),
               "payload_sha256": hashlib.sha256(b"".join(leaves)).hexdigest()}
    location = [pages, state_slot, kv_args.kv_data_ptrs, kv_args.kv_item_lens,
                kv_args.state_data_ptrs, kv_args.state_item_lens]
    return summary, hashlib.sha256(encoded(location)).hexdigest(), leaves
