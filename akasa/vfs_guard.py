"""
Guards for the VFS: the host's protected targets, the handler that decides on a mutation touching one, the
configuration gate every save, move and delete passes, and the read gate every read passes (#145). Split from akasa.vfs, which re-exports these names;
execute_confirmed_protected_write stays there because it writes through execute_vfs_save.
"""
import contextvars
from pathlib import PurePosixPath
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union

from akasa.context import get_current_origin


_PROTECTED_VFS_TARGETS: Set[Tuple[str, str]] = set()


def register_protected_vfs_targets(*targets: Union[str, Tuple[str, str]]) -> None:
    """DI Interface: Host OS registers protected (namespace, basename) pairs that VFS mutations must refuse."""
    for item in targets:
        if isinstance(item, tuple) and len(item) == 2:
            ns, base = str(item[0]).strip().lower(), str(item[1]).strip().lower()
            if base:
                _PROTECTED_VFS_TARGETS.add((ns, base))
        elif isinstance(item, str) and item.strip():
            norm = item.replace("\\", "/").strip().strip("/").lower()
            if "/" in norm:
                ns, _, base = norm.rpartition("/")
                _PROTECTED_VFS_TARGETS.add((ns, base))
            else:
                _PROTECTED_VFS_TARGETS.add(("", norm))


_WRITE_AUTHORIZER: Optional[Callable[..., None]] = None


def set_vfs_write_authorizer(authorizer_fn: Optional[Callable[..., None]]) -> None:
    """DI Interface: Ring 2 state binds the configuration gate (Layers 2 and 3). It is called with every physical
    path a save, move or delete touches, and raises PermissionError when the active origin may not write one."""
    global _WRITE_AUTHORIZER
    _WRITE_AUTHORIZER = authorizer_fn


def _authorize_write(*physical_paths) -> None:
    if _WRITE_AUTHORIZER is not None:
        _WRITE_AUTHORIZER(*[p for p in physical_paths if p])


def authorize_vfs_write(*physical_paths) -> None:
    """The configuration and secret gate every VFS save, move, delete and bulk write passes, for a host that writes a
    file outside the VFS (a multipart upload): raises PermissionError when the active origin may not write one of
    these paths (#142). It is only that gate: the VFS's refusal of writes under the `public` origin and its
    protected-file handling (is_protected_vfs_target) stay the host's to apply."""
    _authorize_write(*physical_paths)


_READ_AUTHORIZER: Optional[Callable[..., None]] = None


def set_vfs_read_authorizer(authorizer_fn: Optional[Callable[..., None]]) -> None:
    """DI Interface: Ring 2 state binds the read gate. It is called with the physical path every VFS read resolves to,
    and raises PermissionError when the active origin may not read it (#145: git's files)."""
    global _READ_AUTHORIZER
    _READ_AUTHORIZER = authorizer_fn


def _authorize_read(physical_path: Optional[str]) -> Optional[str]:
    """Passes physical_path through the read gate and returns it, so a reader resolves and checks in one step."""
    if _READ_AUTHORIZER is not None and physical_path:
        _READ_AUTHORIZER(physical_path)
    return physical_path


def authorize_vfs_read(*physical_paths) -> None:
    """The read gate every VFS read passes, for a host that reads a file outside the VFS (a binary download): raises
    PermissionError when the active origin may not read one of these paths (#145)."""
    for physical_path in physical_paths:
        _authorize_read(physical_path)


_PROTECTED_WRITE_MESSAGE = "Refusing to modify a host-protected file (registered with register_protected_vfs_targets)."


def _protected_segment_match(segments: List[str], ns_segments: List[str], protected_base: str) -> bool:
    """True when `segments` names `protected_base` or an import-shadowing variant within `ns_segments`."""
    stem = protected_base.rsplit(".", 1)[0] if "." in protected_base else protected_base
    for idx, seg in enumerate(segments):
        is_file = idx == len(segments) - 1
        hit = seg == protected_base or (seg == stem and not is_file) or seg.startswith(stem + ".")
        if not hit:
            continue
        parents = segments[:idx]
        if parents and parents[-1] == "__pycache__":
            parents = parents[:-1]
        if not ns_segments or parents[-len(ns_segments):] == ns_segments:
            return True
    return False


def _is_s8_protected_target(filepath: Optional[str], resolved_path: Optional[str] = None) -> bool:
    """Refuses writes, moves, or deletions that would replace or shadow a host-registered protected file."""
    if not _PROTECTED_VFS_TARGETS:
        return False
    for candidate in (filepath, resolved_path):
        if not candidate:
            continue
        norm = str(candidate).replace("\\", "/").lower()
        if "://" in norm:
            norm = norm.partition("://")[2]
        segments = [seg for seg in PurePosixPath(norm).parts if seg not in ("/", ".")]
        for ns_token, protected_base in _PROTECTED_VFS_TARGETS:
            ns_segments = [seg for seg in PurePosixPath(ns_token).parts if seg not in ("/", ".")]
            if _protected_segment_match(segments, ns_segments, protected_base):
                return True
    return False


# Host policy for mutations that touch a protected target (S8). Without a handler they are refused.
_PROTECTED_WRITE_HANDLER: Optional[Callable[[Dict[str, Any]], Any]] = None


# Set only inside execute_confirmed_protected_write, for the duration of that one call.
_CONFIRMED_PROTECTED_WRITE: contextvars.ContextVar[bool] = contextvars.ContextVar("akasa_confirmed_protected_write", default=False)


def set_protected_write_handler(handler: Optional[Callable[[Dict[str, Any]], Any]]) -> None:
    """DI Interface: registers the host policy callback invoked when a VFS mutation touches a protected target."""
    global _PROTECTED_WRITE_HANDLER
    _PROTECTED_WRITE_HANDLER = handler


def _protected_hit(*paths: Optional[str]) -> bool:
    """True when any path touches a protected target, unless a confirmed protected write is in progress."""
    if _CONFIRMED_PROTECTED_WRITE.get():
        return False
    return any(_is_s8_protected_target(p) for p in paths if p)


def _route_protected_mutation(
    action: str, workspace_id: str, filepath: str, dest_path: Optional[str] = None,
    content: Optional[str] = None, data: Optional[Dict[str, Any]] = None,
) -> Tuple[Dict[str, Any], int]:
    """Hands a protected mutation to the host handler, or refuses it when none is registered."""
    if _PROTECTED_WRITE_HANDLER is None:
        print(f"🛑 [VFS Guarded Write] Refused {action} of protected file '{filepath}'.")
        return {"status": "error", "message": _PROTECTED_WRITE_MESSAGE}, 403
    request = {
        "action": action, "workspace_id": workspace_id, "filepath": filepath, "dest_path": dest_path,
        "content": content, "data": dict(data or {}), "origin": get_current_origin(),
    }
    try:
        result = _PROTECTED_WRITE_HANDLER(request)
    except Exception as exc:
        print(f"❌ [VFS Guarded Write] Protected write handler failed for '{filepath}': {exc}")
        return {"status": "error", "message": _PROTECTED_WRITE_MESSAGE}, 403
    if isinstance(result, tuple) and len(result) == 2 and isinstance(result[1], int):
        result, code = result
        if not isinstance(code, bool):  # a bool is not a code (the body's own, else 202); an IntEnum such as HTTPStatus is
            return result, int(code)
    own = result.get("status_code") if isinstance(result, dict) else None  # a body alone gives its own code, else 202
    return result, int(own) if isinstance(own, int) and not isinstance(own, bool) else 202
