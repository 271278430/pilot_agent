"""Build a reviewable SGLang source candidate; never edit or launch an engine.

This narrow compatibility patch handles one inspected Mooncake source layout.
It does not establish whether every model state was required or transferred.
"""

import ast
import hashlib
import re

_BEFORE = """                        if kv_chunk.is_last_chunk:
                            if kv_chunk.state_indices and not skip_state:
                                self.maybe_send_extra(
                                    req,
                                    kv_chunk.state_indices,
                                    executor,
                                    target_rank_registration_info,
                                )
"""
_AFTER = """                        if kv_chunk.is_last_chunk:
                            _pilot_extra_state_result = 0
                            if kv_chunk.state_indices and not skip_state:
                                _pilot_extra_state_result = self.maybe_send_extra(
                                    req,
                                    kv_chunk.state_indices,
                                    executor,
                                    target_rank_registration_info,
                                )
"""
_OLD_VOTE = "                            polls.append(True if ret == 0 else False)\n"
_NEW_VOTE = ("                            polls.append(ret == 0 and type(_pilot_extra_state_result) is int "
             "and _pilot_extra_state_result == 0)\n")

_TRANSFER_METHOD_SHA256 = "c097f3ebb4962cbcae85a4c18a7eab64103f972884e52fd0184b01f6ccfdfa1d"
_TRANSFER_CALL = """        ret = self.engine.batch_transfer_sync(
            mooncake_session_id, list(src_addrs), list(dst_addrs), list(lengths)
        )"""


def guard_extra_state(source, expected_sha256):
    """Return a pinned candidate and digests; reject unsupported source layouts.

    The original function may legitimately skip state on some ranks. This
    patch only propagates an actual nonzero or unknown return into the
    existing destination quorum; it does not validate skips or state coverage.
    """
    if (not isinstance(source, str) or len(source.encode("utf-8")) > 2_000_000
            or not isinstance(expected_sha256, str) or not re.fullmatch(r"[a-f0-9]{64}", expected_sha256)):
        raise ValueError("Expected a bounded source and its SHA-256")
    original = hashlib.sha256(source.encode("utf-8")).hexdigest()
    if original != expected_sha256:
        raise ValueError("SGLang source does not match the reviewed digest")
    if (source.count(_BEFORE) != 1 or source.count(_OLD_VOTE) != 1
            or "_pilot_extra_state_result" in source):
        raise ValueError("SGLang source layout is not supported")
    tree = ast.parse(source)
    branch_line = source[:source.index(_BEFORE)].count("\n") + 1
    vote_line = source[:source.index(_OLD_VOTE)].count("\n") + 1
    branches = [branch for function in ast.walk(tree)
                if isinstance(function, ast.FunctionDef) and function.name == "transfer_worker"
                for branch in ast.walk(function)
                if isinstance(branch, ast.If) and branch.lineno == branch_line
                and branch.end_lineno is not None and branch_line < vote_line <= branch.end_lineno]
    if len(branches) != 1 or ast.unparse(branches[0].test) != "kv_chunk.is_last_chunk":
        raise ValueError("SGLang state and vote do not share the expected transfer branch")
    patched = source.replace(_BEFORE, _AFTER, 1).replace(_OLD_VOTE, _NEW_VOTE, 1)
    compile(patched, "<reviewed-sglang-candidate>", "exec")
    return {"source": patched, "original_sha256": original,
            "candidate_sha256": hashlib.sha256(patched.encode("utf-8")).hexdigest()}


def bound_transfer_batches(source, expected_sha256, transfer_batch_blocks, *, observe_bytes=False):
    """Generate an opt-in candidate for the reviewed high-level synchronous Mooncake call."""
    if (not isinstance(source, str) or len(source.encode("utf-8")) > 2_000_000
            or type(observe_bytes) is not bool
            or type(transfer_batch_blocks) is not int or not 1 <= transfer_batch_blocks <= 32):
        raise ValueError("Expected reviewed source and 1 to 32 transfer blocks per batch")
    original = hashlib.sha256(source.encode("utf-8")).hexdigest()
    if original != expected_sha256:
        raise ValueError("Mooncake source does not match the reviewed digest")
    tree = ast.parse(source)
    methods = [method for cls in tree.body if isinstance(cls, ast.ClassDef) and cls.name == "MooncakeKVManager"
               for method in cls.body if isinstance(method, ast.FunctionDef) and method.name == "_transfer_data"]
    fragment = ast.get_source_segment(source, methods[0]) if len(methods) == 1 else None
    if (not fragment or hashlib.sha256(fragment.encode("utf-8")).hexdigest() != _TRANSFER_METHOD_SHA256
            or fragment.count(_TRANSFER_CALL) != 1 or source.count(_TRANSFER_CALL) != 1):
        raise ValueError("Unsupported Mooncake synchronous transfer layout")
    # Slice the existing descriptor columns at identical boundaries. Only the original engine interprets their values.
    call = f'''        if __import__("os").environ.get("PILOT_PD_TRANSFER_BATCH_BLOCKS") != "{transfer_batch_blocks}":
            raise RuntimeError("PD transfer batch limit differs from the frozen recipe")
        _pilot_completed = 0
        for _pilot_offset in range(0, len(lengths), {transfer_batch_blocks}):
            _pilot_batch = slice(_pilot_offset, _pilot_offset + {transfer_batch_blocks})
            ret = self.engine.batch_transfer_sync(
                mooncake_session_id, list(src_addrs[_pilot_batch]), list(dst_addrs[_pilot_batch]), list(lengths[_pilot_batch])
            )
            if type(ret) is not int:
                raise RuntimeError("Mooncake returned an unverified synchronous batch status")
            if ret != 0:
                break
            _pilot_completed += len(lengths[_pilot_batch])
        if len(lengths) > {transfer_batch_blocks}:
            logger.info("PD transfer batches: limit=%d blocks=%d completed=%d",
                        {transfer_batch_blocks}, len(lengths), _pilot_completed)'''
    if observe_bytes:
        # This optional candidate reports lengths and elapsed time without exposing either endpoint's addresses.
        call = call.replace("        _pilot_completed = 0", "        _pilot_slowest = (0.0, 0, 0)\n        _pilot_completed = 0")
        start = "            ret = self.engine.batch_transfer_sync("
        call = call.replace(start, "            _pilot_started = time.perf_counter()\n" + start)
        check = "            if type(ret) is not int:"
        call = call.replace(check, """            _pilot_elapsed = (time.perf_counter() - _pilot_started) * 1000
            _pilot_size = sum(lengths[_pilot_batch])
            _pilot_slowest = max(_pilot_slowest, (_pilot_elapsed, _pilot_size, _pilot_offset))
""" + check)
        call += """
        logger.info("PD transfer bytes: blocks=%d completed=%d total_bytes=%d completed_bytes=%d "
                    "min_block_bytes=%d max_block_bytes=%d last_offset=%d last_bytes=%d last_ms=%.3f "
                    "slowest_offset=%d slowest_bytes=%d slowest_ms=%.3f status=%d",
                    len(lengths), _pilot_completed, sum(lengths), sum(lengths[:_pilot_completed]),
                    min(lengths), max(lengths), _pilot_offset, _pilot_size, _pilot_elapsed,
                    _pilot_slowest[2], _pilot_slowest[1], _pilot_slowest[0], ret)"""
    patched = source.replace(_TRANSFER_CALL, call, 1)
    compile(patched, "<reviewed-pd-transfer-batches>", "exec")
    return {"source": patched, "original_sha256": original, "matched_method_sha256": _TRANSFER_METHOD_SHA256,
            "matched_call_sha256": hashlib.sha256(_TRANSFER_CALL.encode("utf-8")).hexdigest(),
            "candidate_sha256": hashlib.sha256(patched.encode("utf-8")).hexdigest(),
            "transfer_batch_blocks": transfer_batch_blocks}
