"""
Guards for the VFS: the host's protected targets, the handler that decides on a mutation touching one, the
configuration gate every save, move and delete passes, and the read gate every read passes (#145). Split from akasa.vfs, which re-exports these names;
execute_confirmed_protected_write stays there because it writes through execute_vfs_save.
"""
import contextvars
import os
import shutil
import time
from pathlib import PurePosixPath
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple, Union

from akasa.context import get_current_frame, get_current_origin, origin_class
from akasa.vfs_identity import FileIdentity, UnresolvablePath, _identity_of_physical
from akasa.vfs_router import path_identity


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


_PROTECTED_VOLUMES: Set[str] = set()


def register_protected_volumes(*volumes: str) -> None:
    """DI Interface: Host OS registers volumes (such as 'ctx://prompts') whose files only a person writes directly. A
    save, move or delete that writes a file in one, from any origin but a person's, goes to the protected-write handler
    like a protected target; a person's own writes there are ordinary writes. Matched by the file's identity (the
    volume it lives in), so every spelling of a path into the volume counts."""
    for volume in volumes:
        norm = str(volume or "").strip().rstrip("/").lower()
        if norm:
            _PROTECTED_VOLUMES.add(norm)


_PROTECTED_FOLDER_SOURCES: List[Callable[[str], Iterable[str]]] = []
_FOLDER_IDENTITIES: Dict[str, Tuple[float, List[str]]] = {}  # workspace -> (when, the folders' identities)
_FOLDER_IDENTITY_SECONDS = 1.0  # the hosts' folder lists are read again at most once a second


def register_protected_folders(source: Callable[[str], Iterable[str]]) -> None:
    """DI Interface: like register_protected_volumes, for real folders that aren't volumes of their own (the places a
    host's loaders read the same configuration from: templates, legacy folders). `source(workspace_id)` names them,
    whether or not they exist yet; it is read again at most once a second, and at a VFS reset. A write whose identity
    lies in one, or a delete or move of a folder holding one, from any origin but a person's, goes to the
    protected-write handler."""
    if source not in _PROTECTED_FOLDER_SOURCES:
        _PROTECTED_FOLDER_SOURCES.append(source)
    forget_protected_folders()


def forget_protected_folders() -> None:
    """Drops the folder lists kept for the folder check (a VFS reset, a new source)."""
    _FOLDER_IDENTITIES.clear()


def _protected_folder_identities(workspace_id: str) -> List[str]:
    """The registered folders' identities for `workspace_id`, kept for up to a second: a write is checked against
    about a hundred folders, and resolving them every time cost more than the write."""
    now = time.monotonic()
    cached = _FOLDER_IDENTITIES.get(workspace_id)
    if cached is None or now - cached[0] >= _FOLDER_IDENTITY_SECONDS:
        found = []
        for source in list(_PROTECTED_FOLDER_SOURCES):
            for folder in source(workspace_id) or ():
                try:
                    found.append(str(path_identity(str(folder), workspace_id)).rstrip("/"))
                except UnresolvablePath:
                    continue
        cached = _FOLDER_IDENTITIES[workspace_id] = (now, found)
    return cached[1]


def _in_protected_folder(ident: FileIdentity, workspace_id: Optional[str] = None, holds: bool = True) -> bool:
    """True when `ident` lies in a registered folder or, with `holds`, holds one (a delete or move of its parent), by
    the folders of the write's workspace and of the frame's (a host rule may exempt by the frame's, so both count).
    Compared as identities (whole path segments), like FileIdentity.contains, without building a path per folder."""
    frame_wid = getattr(get_current_frame(), "workspace_id", None) or "default"
    inner = str(ident).rstrip("/")
    return any(inner == folder or inner.startswith(folder + "/") or (holds and folder.startswith(inner + "/"))
               for wid in dict.fromkeys([workspace_id or frame_wid, frame_wid]) for folder in _protected_folder_identities(wid))


def _in_protected_volume(ident: Optional[FileIdentity], workspace_id: Optional[str] = None, holds: bool = True) -> bool:
    """True when `ident` lies in a protected volume or folder (or, with `holds`, holds a protected folder: only what an
    operation removes counts that way) and the active origin is not a person's, unless a confirmed protected write is
    in progress."""
    if ident is None or not (_PROTECTED_VOLUMES or _PROTECTED_FOLDER_SOURCES) or _CONFIRMED_PROTECTED_WRITE.get():
        return False
    if origin_class(get_current_origin()) == "human":
        return False
    return (str(getattr(ident, "volume", None) or "").rstrip("/").lower() in _PROTECTED_VOLUMES
            or _in_protected_folder(ident, workspace_id, holds))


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
    these paths (#142). Like every write, it hands the authorizer identities: each real absolute path becomes its
    identity (path_identity, in the active frame's workspace); a path with none (relative, a URI) is refused. It is
    only that gate: the VFS's refusal of writes under the `public` origin and its protected-file handling
    (is_protected_vfs_target) stay the host's to apply."""
    workspace_id = getattr(get_current_frame(), "workspace_id", None) or "default"
    identities = []
    for path in (p for p in physical_paths if p):
        try:
            identities.append(path if isinstance(path, FileIdentity) else path_identity(path, workspace_id))
        except UnresolvablePath as exc:
            raise PermissionError(f"Write refused: {exc}") from None
    _authorize_write(*identities)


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
    # A dot-led name (".flag_file") has no stem of its own: its stem would be "", and every dot file would match.
    stem = protected_base.rsplit(".", 1)[0] if "." in protected_base.lstrip(".") else protected_base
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


class VFSBatchRefused(PermissionError):
    """A write refused whole: nothing of it was staged or written. `refused` lists each refused path as the caller named
    it, with why: {filepath, kind, reason}; kind is invalid, read_only, unresolvable, outside_volume, volume_root,
    overlap, refused (the write gate) or protected. Reasons name the caller's paths only, never a real path or a
    protected file's name."""

    def __init__(self, refused: List[Dict[str, str]]):
        self.refused = [dict(item) for item in refused]
        super().__init__("Write refused, nothing written: " + "; ".join(f"{r['filepath']}: {r['reason']}" for r in self.refused))

    def __reduce__(self):
        return (self.__class__, (self.refused,))


_WRITE_ACTIONS = ("save", "delete", "move")


def caller_data(data: Optional[Dict[str, Any]], check: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """A caller's data as queued for the commit worker: without private ('_') keys, so only akasa sets its own
    (_identities, _batch, _pending_seq: a caller can't turn the recheck off), and without a `delete_source` whose
    identity is the saved file's (another spelling of one file: nothing to remove). The protected-write handler still
    gets the caller's data as given."""
    queued = {k: v for k, v in dict(data or {}).items() if not str(k).startswith("_")}
    identities = (check or {}).get("identities", {})
    if "delete_source" in identities and identities.get("delete_source") == identities.get("filepath"):
        queued.pop("delete_source", None)
    return queued


def _blank(path: Any) -> bool:
    return not str(path or "").strip()


def _op_paths(op: Dict[str, Any]) -> List[Tuple[str, str]]:
    """(role, path) for every path an operation writes: its file, a move's destination, a save's old file."""
    act, fp = op.get("action", "save"), op.get("filepath")
    if _blank(fp):
        return []
    paths = [("filepath", fp)]
    if act == "move" and not _blank(op.get("dest_path")):
        paths.append(("dest_path", op["dest_path"]))
    if act == "save" and not _blank(op.get("delete_source")) and op["delete_source"] != fp:
        paths.append(("delete_source", op["delete_source"]))
    return paths


_LOCATE_TRIES = 3


def check_write_batch(workspace_id: str, operations: List[Dict[str, Any]], locate: Callable[[str, bool], Any],
                      is_read_only: Callable[[Any], bool], gate: bool = True, roots: Iterable[Any] = (),
                      changes: Callable[[], Any] = lambda: None) -> List[Dict[str, Any]]:
    """The one write door's check, for a whole batch of plain operations ({action: save|delete|move, filepath,
    content, dest_path, delete_source, is_absolute_artifact}) before anything is staged. In order: an operation's
    shape; each path it writes, read-only (ws://) or resolved to its identity by `locate(path, is_absolute_artifact)`
    (akasa.vfs passes the volume router; it raises UnresolvablePath); a delete or move (a save's delete_source
    included) of a volume root in `roots` (a callable, read once every path is located: a lazy mount counts), or of a
    folder holding one; a folder delete or move that covers another
    operation's identity (an overlap); then the write gate (the host's authorizer, of which akasa's configuration gate
    is part), called once over every identity; then the protected targets, matched by each path, its identity, and
    for a folder or a move, what it holds and where that lands. Returns one result per operation: {op, identities:
    {role: FileIdentity}, refused: [...], protected: [paths], gate_error}. Callers decide what a refusal means.
    Every identity of a pass is located under one state of the workspace's own mounts (`changes`, a callable giving
    the mount table's count of their real changes): when a lookup changed them (the vfs_mount_missing hook mounted a
    volume), even to change them back, the whole pass is located again, at most _LOCATE_TRIES times; a pass whose
    volumes still keep changing is refused whole (unresolvable), never judged on old labels. Another workspace's
    mounts never relocate it: akasa never resolves, locates or labels a path through another workspace's volumes (a
    host driver that does is caught by the commit recheck)."""
    for _attempt in range(_LOCATE_TRIES):
        seen = changes()
        checks = [_located_check(op, locate, is_read_only) for op in operations]
        if changes() == seen:
            break
    else:
        checks = [_unsettled(op) for op in operations]
    roots_now = list(roots() if callable(roots) else roots)  # read after every path is located: a lazy mount is in
    for check in checks:
        why = _removes_a_root(check["op"], check["identities"], roots_now)
        if why:
            _refuse(check, why[0], "volume_root", why[1])
        check["landing"] = _landing(check, checks)
    _refuse_overlaps(checks)
    if gate:
        _gate_batch(checks)
    for check in checks:
        dest = check["identities"].get("dest_path")  # decided once, here; carried to the commit as decided
        check[_DEST_WAS_FOLDER] = check["op"].get("action") == "move" and dest is not None and os.path.isdir(dest.real)
        check["protected"] = _protected_paths(check["op"], check["identities"], check["landing"], workspace_id, check[_DEST_WAS_FOLDER])
    return checks


def _located_check(op: Dict[str, Any], locate: Callable[[str, bool], Any], is_read_only: Callable[[Any], bool]) -> Dict[str, Any]:
    """One operation's shape and each path it writes, read-only or located to its identity (check_write_batch)."""
    check = {"op": op, "identities": {}, "refused": [], "protected": [], "gate_error": None}
    act, paths = op.get("action", "save"), _op_paths(op)
    if act not in _WRITE_ACTIONS or not paths or (act == "move" and len(paths) < 2):
        _refuse(check, str(op.get("filepath") or ""), "invalid", "a write needs a path, a move a destination, and an action of save, delete or move")
        paths = []
    for role, path in paths:
        if is_read_only(path):
            _refuse(check, path, "read_only", "Cross-workspace virtual mounts ('ws://') are strictly read-only.")
            continue
        try:
            check["identities"][role] = locate(path, bool(op.get("is_absolute_artifact")))
        except UnresolvablePath as exc:
            _refuse(check, path, exc.kind, str(exc))
    old = check["identities"].get("delete_source")
    if old is not None and os.path.isdir(old.real):  # a save removes one old file; the worker can't remove a folder
        _refuse(check, op["delete_source"], "overlap", f"'{op['delete_source']}' is a folder: a save removes one old file")
    return check


def _unsettled(op: Dict[str, Any]) -> Dict[str, Any]:
    """An operation of a pass whose mounted volumes kept changing while it was located: refused, nothing located."""
    check = {"op": op, "identities": {}, "refused": [], "protected": [], "gate_error": None}
    path = str(op.get("filepath") or "")
    _refuse(check, path, "unresolvable", f"'{path}': the mounted volumes kept changing while it was located; try again")
    return check


def _removes_a_root(op: Dict[str, Any], identities: Dict[str, Any], roots: Iterable[Any]) -> Optional[Tuple[str, str]]:
    """(path, reason) when an operation deletes or moves (or a save removes as its old file) a volume's root, or a
    folder holding one, among `roots` (the mount table's current generation); else None."""
    named = dict(_op_paths(op))
    for role in _removed_roles(op):
        ident = identities.get(role)
        if ident is not None and any(ident.contains(root) for root in roots):
            return named[role], f"'{named[role]}' is or holds a volume's root folder"
    return None


def _landing(check: Dict[str, Any], checks: List[Dict[str, Any]]) -> Optional[FileIdentity]:
    """Where a move's file lands: inside its destination when that is a folder on disk, or one another operation of
    the batch writes into (it will be a folder by then); else on the destination itself. None for anything else."""
    src, dest = check["identities"].get("filepath"), check["identities"].get("dest_path")
    if check["op"].get("action") != "move" or src is None or dest is None:
        return None
    others = [i for other in checks if other is not check for i in other["identities"].values()]
    folder = os.path.isdir(dest.real) or any(dest != i and dest.contains(i) for i in others)
    try:
        return _identity_of_physical(os.path.join(dest.real, os.path.basename(src.real)) if folder else dest.real)
    except UnresolvablePath:
        return dest


_ROLE_NAMES = {"filepath": "file", "dest_path": "destination", "delete_source": "old file"}


def carried(check: Dict[str, Any]) -> Dict[str, str]:
    """The identities a check saw, by role, for the commit to compare against (recheck_write), and whether a move's
    destination was a folder on disk (its file was judged by where it lands inside it)."""
    found = {role: str(ident) for role, ident in check["identities"].items()}
    if check.get(_DEST_WAS_FOLDER):  # as the check decided it, not as the disk is now
        found[_DEST_WAS_FOLDER] = "1"
    return found


_DEST_WAS_FOLDER = "dest_was_folder"
LANDS_INSIDE_AS = "_lands_inside_as"  # set on a queued move by its recheck: its name inside a destination folder, or None


def move_as_checked(src: str, dest: str, name_inside: Optional[str], named: str) -> str:
    """Carries out a queued move and returns where it landed: exactly where the recheck decided (`name_inside` is its
    LANDS_INSIDE_AS), whatever folder has come or gone at the destination since. `named` is the destination as the
    caller named it. Unlike shutil.move alone, nothing is ever carried into a folder that has come to stand there: that
    is an error (a folder moved onto an empty one may replace it). On one disk the move is one step (a rename); to
    another disk the file or folder is copied, then removed, after one more look for such a folder."""
    landing = os.path.join(dest, name_inside) if name_inside else dest
    if name_inside and os.path.exists(landing):
        raise FileExistsError(f"Move aborted: '{named}' already holds '{name_inside}'")
    os.makedirs(os.path.dirname(landing), exist_ok=True)
    try:
        os.rename(src, landing)
    except OSError as exc:
        if os.path.isdir(landing):
            raise FileExistsError(f"Move aborted: a folder now stands where '{named}' was to land") from exc
        shutil.move(src, landing)
    return landing


def recheck_write(op: Dict[str, Any], locate: Callable[[str, bool], Any], roots: Callable[[], Iterable[Any]] = list) -> Optional[str]:
    """At commit: why an operation's paths no longer name the files its check saw (the identities it carries as
    `_identities`), or None when each still does. A link swapped, or a folder replaced, after the check is caught here;
    so is a delete or move of what is now a volume's root (`roots`, read now: a volume mounted since the check counts)
    and a move that would now land on a protected target. Where a move lands is decided by an op's first
    recheck and left on `op` (LANDS_INSIDE_AS) for the move itself to follow; a later recheck that finds another place
    refuses it."""
    checked, checked_now = op.get("_identities") or {}, {}
    for role, path in _op_paths(op):
        if role not in checked:
            continue
        try:
            now = locate(path, bool(op.get("is_absolute_artifact")))
        except UnresolvablePath as exc:
            return f"the {_ROLE_NAMES[role]} {exc}"
        if str(now) != checked[role]:
            return f"the {_ROLE_NAMES[role]} '{path}' names another file than when it was checked"
        checked_now[role] = now
    root = _removes_a_root(op, checked_now, list(roots()))  # the roots now, a volume mounted since the check included
    if root:
        return root[1]
    src, dest = checked_now.get("filepath"), checked_now.get("dest_path")
    into_folder = dest is not None and os.path.isdir(dest.real)
    if checked.get(_DEST_WAS_FOLDER) and dest is not None and not into_folder:  # it would land elsewhere
        return f"the destination '{op.get('dest_path')}' is no longer a folder"
    if op.get("action") == "move" and src is not None and dest is not None:  # the landing, worked out again on today's disk
        name_inside = os.path.basename(src.real) if into_folder and src != dest else None  # onto itself: a rename in place
        if op.setdefault(LANDS_INSIDE_AS, name_inside) != name_inside:  # decided by an earlier recheck of this op
            return f"the move of '{op.get('filepath')}' would now land in another place than when it was checked"
        landing = os.path.join(dest.real, name_inside) if name_inside else dest.real
        if _lands_protected(src.real, landing):
            return f"the move of '{op.get('filepath')}' now lands on a protected target"
    return None


def for_one_call(check: Dict[str, Any]) -> Dict[str, Any]:
    """A per-call write's check, in the rules' order: a path refused for what it names (shape, read-only, no identity,
    a volume root) stays in `refused` and goes to no handler; else the write gate's own refusal is raised as it was (a
    host's PermissionError passes through); else a protected path is left for the host's handler."""
    named = [r for r in check["refused"] if r["kind"] != "refused"]
    if not named and check["gate_error"] is not None:
        raise check["gate_error"]
    if named:
        check["refused"], check["protected"] = named, []
    return check


def refusal_answer(check: Dict[str, Any]) -> Tuple[Dict[str, Any], int]:
    """The answer to a write the door refused: 400 when its paths name no file (invalid, unresolvable), 403 otherwise
    (read-only, outside every volume, a volume root, an overlap, the gate). Nothing was queued."""
    refused = check["refused"]
    code = 400 if all(r["kind"] in ("invalid", "unresolvable") for r in refused) else 403
    print(f"🛑 [VFS] Write refused: {'; '.join(r['reason'] for r in refused)}")
    return {"status": "error", "message": "; ".join(r["reason"] for r in refused), "refused": refused}, code


def _refuse(check: Dict[str, Any], path: str, kind: str, reason: str) -> None:
    check["refused"].append({"filepath": path, "kind": kind, "reason": reason})


def _removed_roles(op: Dict[str, Any]) -> List[str]:
    """The roles whose file an operation removes from where it is: a delete's or move's file, a save's old file."""
    return {"delete": ["filepath"], "move": ["filepath"]}.get(op.get("action", "save"), ["delete_source"])


def _refuse_overlaps(checks: List[Dict[str, Any]]) -> None:
    """An operation that removes or lands a folder over another operation's file in the same batch is refused: a delete
    or move of a folder, where a move's folder lands, a save's old file (the same file named twice is not an overlap:
    those run in order)."""
    for check in checks:
        covering = [check["identities"].get(role) for role in _removed_roles(check["op"])] + [check.get("landing")]
        others = [i for other in checks if other is not check for i in [*other["identities"].values(), other.get("landing")] if i is not None]
        if any(c is not None and c != i and c.contains(i) for c in covering for i in others):
            _refuse(check, check["op"]["filepath"], "overlap", f"'{check['op']['filepath']}' covers another operation's file in this batch")


def _protected_paths(op: Dict[str, Any], identities: Dict[str, Any], landing: Optional[FileIdentity] = None,
                     workspace_id: Optional[str] = None, dest_is_folder: bool = False) -> List[str]:
    """The paths of an operation that touch a protected target: by the path, its identity, what a removed folder holds,
    and where a move's file or folder contents land; and, for any origin but a person's, the paths whose identity lies
    in a protected volume."""
    named, hits = dict(_op_paths(op)), []
    for role, path in named.items():
        ident = identities.get(role)
        lands_inside = role == "dest_path" and dest_is_folder  # a folder on disk: judged by its landing
        hit = _protected_hit(path, ident) or _in_protected_volume(ident, workspace_id, holds=not lands_inside)
        if not hit and ident is not None and role in _removed_roles(op) and os.path.isdir(ident.real):
            hit = any(_protected_hit(inner) for inner, _rel in _beneath(ident.real))
        if hit:
            hits.append(path)
    src = identities.get("filepath")
    if landing is not None and src is not None and named["dest_path"] not in hits and (
            _lands_protected(src.real, landing.real) or _in_protected_volume(landing, workspace_id)):  # a landed folder may hold one
        hits.append(named["dest_path"])
    return hits


def _lands_protected(src_real: str, landing_real: str) -> bool:
    """True when a move of `src_real` to `landing_real` puts it, or anything a folder holds, on a protected target."""
    return _protected_hit(landing_real) or any(_protected_hit(os.path.join(landing_real, rel)) for _inner, rel in _beneath(src_real))


def _beneath(folder: str) -> Iterable[Tuple[str, str]]:
    """(path, path relative to `folder`) for everything under a folder on disk, links not followed."""
    if not os.path.isdir(folder):
        return
    for top, dirs, files in os.walk(folder):
        for name in dirs + files:
            inner = os.path.join(top, name)
            yield inner, os.path.relpath(inner, folder)


def _gate_batch(checks: List[Dict[str, Any]]) -> None:
    """Calls the write gate once over every identity in the batch, a move's landing included (where it lands, not only
    the folder it lands in); only when it refuses, asks again path by path to name what it refused (a refusal no
    single path explains is laid on every path; a landing's refusal is named on the move's destination)."""
    everything = [ident for check in checks for _role, ident in _gated(check)]
    if not everything:
        return
    try:
        _authorize_write(*everything)
        return
    except PermissionError as whole:
        refusal = whole
    named = False
    for check in checks:
        for role, ident in _gated(check):
            try:
                _authorize_write(ident)
            except PermissionError as exc:
                named = True
                _gate_refused(check, role, exc)
    if not named:
        for check in checks:
            for role in check["identities"]:
                _gate_refused(check, role, refusal)


def _gated(check: Dict[str, Any]) -> List[Tuple[str, Any]]:
    """(role, identity) the gate judges for an operation: each path's identity, and where a move lands."""
    landing, dest = check.get("landing"), check["identities"].get("dest_path")
    return [*check["identities"].items(), *([("dest_path", landing)] if landing is not None and landing != dest else [])]


def _gate_refused(check: Dict[str, Any], role: str, exc: PermissionError) -> None:
    check["gate_error"] = check["gate_error"] or exc
    path = dict(_op_paths(check["op"]))[role]
    if any(r["filepath"] == path and r["kind"] == "refused" for r in check["refused"]):
        return
    check["refused"].append({"filepath": path, "kind": "refused", "reason": str(exc) or "refused by the write gate"})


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
