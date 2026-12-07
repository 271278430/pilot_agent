"""Allocate one isolated scratch directory for each pytest invocation."""

import os
import shutil
import stat
import tempfile
import warnings
from contextlib import ExitStack
from pathlib import Path

import pytest

_RUN = pytest.StashKey[Path]()
_SUITES = {"tests": "tests", "agent_checks": "agent-checks", "model_tests": "model-tests"}


def _remove_windows_run(root: Path, original: os.stat_result) -> None:
    import _winapi
    import ctypes
    from ctypes import wintypes

    # Node and Git may create paths that exceed MAX_PATH, or literal names
    # such as NUL. Use the verbatim namespace for both listing and opening.
    name = str(root)
    if not name.startswith("\\\\?\\"):
        root = Path("\\\\?\\UNC\\" + name[2:] if name.startswith("\\\\") else "\\\\?\\" + name)

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    get_info = kernel.GetFileInformationByHandleEx
    set_info = kernel.SetFileInformationByHandle
    for call in (get_info, set_info):
        call.argtypes = [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD]
        call.restype = wintypes.BOOL

    # Open the reparse point itself. Omitting FILE_SHARE_DELETE pins the name
    # while children are enumerated, including every ancestor back to the volume.
    open_flags = 0x00200000 | 0x02000000  # OPEN_REPARSE_POINT | BACKUP_SEMANTICS
    file_read_attributes, delete_access, share_read_write = 0x80, 0x10000, 3
    file_attribute_tag_info, file_disposition_info_ex = 9, 21

    def open_entry(path, handles, access):
        handle = _winapi.CreateFile(str(path), access, share_read_write, 0, _winapi.OPEN_EXISTING, open_flags, 0)
        handles.callback(_winapi.CloseHandle, handle)
        attributes = (wintypes.DWORD * 2)()
        if not get_info(handle, file_attribute_tag_info, attributes, ctypes.sizeof(attributes)):
            raise ctypes.WinError(ctypes.get_last_error())
        return handle, attributes[0]

    def remove(path):
        with ExitStack() as handles:
            handle, attributes = open_entry(path, handles, file_read_attributes | delete_access)
            linked = attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT
            if path == root and (linked or not os.path.samestat(root.lstat(), original)):
                raise OSError("The session directory was replaced")
            if attributes & stat.FILE_ATTRIBUTE_DIRECTORY and not linked:
                for child in path.iterdir():
                    remove(child)
            # Unlink this entry even for read-only Git objects. Changing the
            # read-only attribute would also change any external hard links.
            disposition = wintypes.DWORD(0x01 | 0x02 | 0x10)  # DELETE | POSIX | IGNORE_READONLY
            if not set_info(handle, file_disposition_info_ex, ctypes.byref(disposition), ctypes.sizeof(disposition)):
                raise ctypes.WinError(ctypes.get_last_error())

    with ExitStack() as parents:
        for path in reversed(root.parents):
            _, attributes = open_entry(path, parents, file_read_attributes)
            if attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
                raise OSError("The session directory has a redirected parent")
        remove(root)


def _remove_run(root: Path, original: os.stat_result) -> None:
    if os.name == "nt":
        _remove_windows_run(root, original)
        return
    if not shutil.rmtree.avoids_symlink_attacks:
        raise OSError("This filesystem does not support safe scratch cleanup")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with ExitStack() as parents:
        parent = None
        for component in root.parent.parts:
            parent = os.open(component, flags, dir_fd=parent)
            parents.callback(os.close, parent)
        if not os.path.samestat(os.stat(root.name, dir_fd=parent, follow_symlinks=False), original):
            raise OSError("The session directory was replaced")
        shutil.rmtree(root.name, dir_fd=parent)


class _SessionScratch:
    def __init__(self, root: Path):
        self.root = root
        self.original = root.lstat()

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_sessionfinish(self, session, exitstatus):
        result = yield
        if session.exitstatus == exitstatus == pytest.ExitCode.OK:
            try:
                _remove_run(self.root, self.original)
            except OSError as exc:
                warnings.warn(pytest.PytestWarning(f"Scratch cleanup incomplete at {self.root}: {exc}"), stacklevel=1)
        return result


def allocate_pytest_scratch(project: Path, suite: str, requested: str | None) -> Path:
    """Give pytest a new suite-owned directory that it may safely recreate."""
    if suite not in {*_SUITES.values(), "combined-tests"}:
        raise ValueError("Unknown test scratch suite")
    scratch = project.resolve() / ".local" / "tmp" / suite
    if scratch.resolve() != scratch:
        raise ValueError("Test scratch cannot be redirected through a link")
    scratch.mkdir(parents=True, exist_ok=True)
    if requested is None:
        return Path(tempfile.mkdtemp(prefix="t-", dir=scratch))
    target = Path(requested).absolute()
    if target.parent != scratch or target.resolve() != target:
        raise ValueError(f"--basetemp must name a new directory directly under {scratch}")
    try:
        target.mkdir(mode=0o700)
    except FileExistsError as exc:
        raise ValueError("--basetemp already exists; choose a fresh directory for this run") from exc
    return target


def configure_scratch(config, project: Path, suite: str) -> None:
    # A single pytest command can discover more than one project's conftest.
    if _RUN in config.stash:
        if config.option.basetemp != str(config.stash[_RUN]):
            raise pytest.UsageError("This pytest invocation's scratch directory was replaced")
        return
    selected = set()
    for arg in config.args:
        path = (config.invocation_params.dir / arg.split("::", 1)[0]).resolve()
        for directory, area in _SUITES.items():
            root = project / directory
            if path.is_relative_to(root) or root.is_relative_to(path):
                selected.add(area)
    requested = config.option.basetemp
    try:
        target = allocate_pytest_scratch(project, "combined-tests" if len(selected) > 1 else suite, requested)
    except ValueError as exc:
        raise pytest.UsageError(str(exc)) from exc
    if requested is None:
        # pytest recreates its given basetemp on first use. Keep the original
        # allocated directory as our stable ownership boundary.
        config.pluginmanager.register(_SessionScratch(target))
        target = target / "tmp"
    config.option.basetemp = str(target)
    config.stash[_RUN] = target
