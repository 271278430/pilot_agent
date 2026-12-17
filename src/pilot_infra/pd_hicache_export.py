"""Export a source-pinned Decode host-cache measurement overlay."""

import ast
import hashlib
import json
import os
from pathlib import Path

from . import pd_hicache_capture
from .pd_site_candidates import _checked_directory, _local_path, _original, _publish_archive

MIXIN = "srt/disaggregation/decode_hicache_mixin.py"
POLICY = "srt/managers/schedule_policy.py"
CONTROLLER = "srt/managers/cache_controller.py"
TREE = "srt/mem_cache/hiradix_cache.py"
POOL = "srt/mem_cache/pool_host/mha.py"
HELPER = "srt/disaggregation/pilot_hicache_capture.py"
PINS = {
    MIXIN: "ffc6195b82ff00f9b7a524b42ded565592d6895d000aaddf22825c99ad9c7512",
    POLICY: "847c370313699efe899acd02603f21b3ee44cee95d91a5094fef6a790034eb46",
    CONTROLLER: "e8d0755d9c2cbc97a5d78a300a6abbe537664c9a6b91366efc903de20c5b5919",
    TREE: "46abc413f85292a91f44c0306a25569d68fb0fd1eeb3b65efac28d1e7c96b672",
    POOL: "49bb23e90a2ee6fe241f5f8a1ac861f9a7dce987ef2ea9bab236979d28041693",
}
IMPORT = "from sglang.srt.disaggregation import pilot_hicache_capture as _pilot_hicache"
PUBLIC_POLICY = "d8a5cc9435ef5e946ef6f050d75bb01e2dd50e05a912ac6366bb4134bf66e9ab"


def _replace(source, anchor, text):
    if source.count(anchor) != 1:
        raise ValueError("The source does not contain one matching HiCache measurement point")
    return source.replace(anchor, text)


def instrument(name, source):
    if name in (POLICY, TREE):
        return source
    module = ast.parse(source)
    before = module.body[0].lineno - 1
    for index, node in enumerate(module.body):
        if ((index == 0 and isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str))
                or isinstance(node, ast.ImportFrom) and node.module == "__future__"):
            before = node.end_lineno
        else:
            break
    lines = source.splitlines(keepends=True)
    lines.insert(before, IMPORT + "\n")
    source = "".join(lines)
    if name == MIXIN:
        for method, wrapper in (("_process_hicache_local_restores", "process"), ("_commit_hicache_local_restore_to_req", "commit")):
            signature = "    def " + method + "("
            source = _replace(source, signature, "    @_pilot_hicache." + wrapper + "\n" + signature)
        anchor = "        if len(rematch.device_indices) + len(new_indices) < pm.decode_prefix_len:"
        source = _replace(source, anchor, "        _pilot_hicache.rematched(self, dr, rematch, new_indices, restored_node)\n" + anchor)
    elif name == CONTROLLER:
        signature = "    def start_loading(self) -> int:"
        source = _replace(source, signature, "    @_pilot_hicache.start_loading\n" + signature)
    elif name == POOL:
        anchor = "                transfer_kv_direct(\n                    src_layers=[self.k_buffer[layer_id], self.v_buffer[layer_id]],"
        source = _replace(source, anchor, anchor.replace("transfer_kv_direct(", "_pilot_hicache.transfer(transfer_kv_direct, self, device_pool, layer_id,"))
    ast.parse(source)
    return source


def export_diagnostic(source_root, output):
    root, target = _local_path(source_root), _local_path(output)
    _checked_directory(target.parent)
    if target.suffix.lower() != ".zip" or os.path.lexists(target):
        raise ValueError("Select a new .zip output for the Decode host-cache diagnostic")
    pins = dict(PINS)
    recipe = "reviewed_decode_release"
    try:
        policy = _original(root, POLICY, pins[POLICY])
    except ValueError:
        policy = _original(root, POLICY, PUBLIC_POLICY)
        pins[POLICY] = PUBLIC_POLICY
        recipe = "pypi_sglang_0_5_16"
    entries = {}
    expected = {}
    for name, pin in pins.items():
        original = policy if name == POLICY else _original(root, name, pin)
        source = instrument(name, original).encode("utf-8")
        expected[name] = hashlib.sha256(source).hexdigest()
        if expected[name] != pin:
            entries["sglang/" + name] = source
    helper = Path(pd_hicache_capture.__file__).read_text(encoding="utf-8")
    entries["sglang/" + HELPER] = (helper + "\nINSTALLED_SHA256 = " + repr(expected) + "\nSOURCE_RECIPE = " + repr(recipe) + "\n").encode("utf-8")
    manifest = {"artifact": "sglang_decode_hicache_diagnostic", "schema": 1, "formal_acceptance": False,
                "source_recipe": recipe, "original_sha256": pins, "installed_sha256": expected, "overlay_sha256": {
                    name: hashlib.sha256(data).hexdigest() for name, data in entries.items()}}
    entries["manifest.json"] = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    return {"archive_sha256": _publish_archive(target, entries, compressed=True), **manifest}
