"""Check process argument sizes without emitting arguments or environment values."""

import os
import subprocess


class NodeArgumentLimit(ValueError):
    """The command cannot reach the child's entry point on this target."""


def validate_argv(command, target):
    if not isinstance(command, (tuple, list)) or not command:
        raise ValueError("Expected a process argument vector")
    try:
        args = [os.fsdecode(arg) for arg in command]
    except TypeError as exc:
        raise ValueError("Invalid process argument") from exc
    if any("\x00" in arg for arg in args):
        raise ValueError("Process arguments cannot contain NUL")
    if target == "windows":
        size = len(subprocess.list2cmdline(args).encode("utf-16-le", "surrogatepass")) // 2 + 1
        if size > 32767:
            raise NodeArgumentLimit(
                f"Windows process command needs {size} UTF-16 units; limit 32767"
            )
        return {"target": target, "utf16_units": size}
    if target != "linux":
        raise ValueError("Unknown registered process target")
    sizes = [len(arg.encode("utf-8", "surrogateescape")) + 1 for arg in args]
    # The remote kernel page size is not part of SSH registration. Stay compatible
    # with Linux's 32-page per-string bound on supported 4 KiB page-size nodes.
    if max(sizes) > 131072:
        raise NodeArgumentLimit(
            f"Linux process argument {sizes.index(max(sizes))} needs {max(sizes)} bytes including NUL; limit 131072"
        )
    return {
        "target": target,
        "max_argument_bytes_with_nul": max(sizes),
        "total_argument_bytes_with_nul": sum(sizes),
    }
