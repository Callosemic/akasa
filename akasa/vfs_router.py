"""
The volume router (Ring 2): maps a URI to the host path it names through the mount table and the registered drivers,
and to its identity (file_identity). Split from akasa.vfs, which re-exports these names and registers the ws:// driver.
"""
import contextlib
import contextvars
import os
import threading
from pathlib import Path, PurePosixPath
from typing import Any, Callable, Dict, List, Optional, Tuple

from akasa.context import parse_uri
from akasa.hooks import hooks
from akasa.uri import AkasaURI
import akasa.vfs_identity as _identity
from akasa.vfs_identity import FileIdentity, UnresolvablePath, _fold, _identity_of_physical

_ARTIFACT_PATH_RESOLVER: Optional[Callable[[str, Optional[str]], str]] = None


def set_vfs_artifact_path_resolver(resolver_fn: Callable[[str, Optional[str]], str]) -> None:
    """DI Interface: Ring 2 state module binds resolve_system_artifact_path so vfs.py has zero upward dependencies."""
    global _ARTIFACT_PATH_RESOLVER
    _ARTIFACT_PATH_RESOLVER = resolver_fn


class DefaultVFSDriver:
    def resolve(self, uri_obj, workspace_id, physical_target):
        """The host path a URI names in its volume. A link is its target: one into another volume of the workspace
        served by this default driver resolves there. A path judged by the deepest volume it lands in: '..' above the
        volume, a link out of every volume, and a path that lands in a volume with its own driver (nested in this one,
        or reached through a link; that driver is not asked, so it fails closed) name nothing (None), never the volume."""
        target = Path(physical_target).resolve()
        if not uri_obj.path:
            return target.as_posix()
        if uri_obj.parts[:1] == ("..",):
            return None
        resolved = target.joinpath(uri_obj.path).resolve()
        if _lands_in_default(resolved, workspace_id, (uri_obj.scheme or "vfs", uri_obj.volume or "")):
            return resolved.as_posix()
        noted = _LEFT_ITS_VOLUME.get()  # the write door asks why (outside_volume): the driver's own answer, not a guess,
        if noted is not None:  # noted with the URI it is about, so it is read for that URI only
            noted.append((_uri_key(uri_obj), resolved.as_posix()))
        return None


_ABSENT = object()


class _MountTable(dict):
    """The mount table, the one owner of which volumes exist: {(workspace_id, scheme, volume): folder}. Every change
    to it (mount_volume, the vfs_mount_missing hook's mounts, a host or test popping, clearing or updating it) moves
    `generation` and the changed workspaces' counters (changes_of), after the change (a snapshot taken during it is of
    the old table, under the old generation). The roots cache and a pass's snapshot are keyed on `generation`; the
    write door's relocate retry reads the workspace's own counter, so a change undone within a pass (A to B to A) is
    still two changes. A mount that changes nothing (set, update, |= or setdefault of a key already holding an equal
    folder value, compared with ==) moves neither: a folder re-pointed behind an unchanged value is still seen by the
    roots cache's key (real path and stat). Changes are decided and made under one lock, so none goes uncounted."""
    generation = 0

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._lock, self._changes_by_workspace = threading.RLock(), {}

    def _moved(self, keys=()):
        self.generation += 1
        for key in keys:
            workspace = key[0] if isinstance(key, tuple) and key else None
            self._changes_by_workspace[workspace] = self._changes_by_workspace.get(workspace, 0) + 1

    def _changed(self, items) -> List[Any]:
        return [key for key, value in items if dict.get(self, key, _ABSENT) is _ABSENT or dict.get(self, key) != value]

    def changes_of(self, workspace_id) -> int:
        """How many real changes the workspace's own mounts have had (the write door compares it around a pass)."""
        return self._changes_by_workspace.get(workspace_id, 0)

    def __setitem__(self, key, value):
        with self._lock:
            changed = self._changed([(key, value)])
            super().__setitem__(key, value)
            if changed:
                self._moved(changed)

    def __delitem__(self, key):
        with self._lock:
            super().__delitem__(key)
            self._moved([key])

    def pop(self, key, *default):
        with self._lock:
            present = key in self
            try:
                return super().pop(key, *default)
            finally:
                if present:
                    self._moved([key])

    def popitem(self):
        with self._lock:
            removed = []
            try:
                removed.append(super().popitem())
                return removed[0]
            finally:
                if removed:
                    self._moved([removed[0][0]])

    def clear(self):
        with self._lock:
            keys = list(self)
            super().clear()
            if keys:
                self._moved(keys)

    def update(self, *args, **kwargs):
        with self._lock:
            items = dict(*args, **kwargs)
            changed = self._changed(items.items())
            super().update(items)
            if changed:
                self._moved(changed)

    def setdefault(self, key, default=None):
        with self._lock:
            if key in self:
                return self[key]
            try:
                return super().setdefault(key, default)
            finally:
                self._moved([key])

    def __ior__(self, other):
        self.update(other)
        return self


_DRIVERS: Dict[Any, Any] = {'vfs': DefaultVFSDriver()}  # akasa.vfs adds the ws:// driver
_MOUNT_TABLE = _MountTable()
_LEFT_ITS_VOLUME: contextvars.ContextVar[Optional[List[Tuple[Any, str]]]] = contextvars.ContextVar("akasa_left_its_volume", default=None)


def _uri_key(uri_obj) -> Tuple[str, str, str]:
    """(scheme, volume, path) of a URI, what a note of the default driver's refusal is matched on."""
    return (uri_obj.scheme or "vfs", uri_obj.volume or "", uri_obj.path or "")


def register_driver(scheme, driver_instance, volume=None):
    if volume:
        _DRIVERS[(scheme, volume)] = driver_instance
    else:
        _DRIVERS[scheme] = driver_instance

def mount_volume(workspace_id, scheme, volume, physical_target):
    if not volume:
        volume = ""
    _MOUNT_TABLE[(workspace_id, scheme, volume)] = physical_target

def _mounts(workspace_id):
    """(scheme, volume, folder) for every volume mounted in the workspace (the read-only ws:// mount has none)."""
    return [(s, v, t) for (w, s, v), t in list(_MOUNT_TABLE.items()) if w == workspace_id and s != "ws" and t]


def _default_driven(scheme, volume) -> bool:
    driver = _DRIVERS.get((scheme, volume)) or _DRIVERS.get(scheme)
    return driver is not None and type(driver).resolve is DefaultVFSDriver.resolve


def _holds(entry, parts, folded_parts) -> bool:
    """True when the volume root of a _roots entry holds the real path `parts` (`folded_parts`: the same parts folded,
    worked out once by the caller; a folding root compares folded)."""
    _s, _v, root, real_parts, _value_parts, root_folded = entry
    return parts[:len(real_parts)] == real_parts or (root.folded and folded_parts[:len(root_folded)] == root_folded)


def _lands_in_default(resolved: Path, workspace_id, own=None, roots=None) -> bool:
    """True when every volume at the deepest level holding `resolved` (a real path) is `own` (the (scheme, volume) its
    URI names: a volume's own driver, whatever its class, serves its own folder) or served by the default driver; False
    outside every volume. So a path is refused only when it lands in a different volume with its own driver (nested,
    through a link, or sharing a folder with it: the tie rule)."""
    parts, holders = PurePosixPath(resolved).parts, []
    folded = tuple(map(_fold, parts))
    for entry in (roots if roots is not None else _roots(workspace_id)):
        if _holds(entry, parts, folded):
            holders.append((len(entry[3]), entry[:2] == own or _default_driven(*entry[:2])))
    deepest = max((depth for depth, _ok in holders), default=None)
    return deepest is not None and all(ok for depth, ok in holders if depth == deepest)


def _resolve_physical_path(filepath, workspace_id, is_absolute_artifact=False):
    """Centralized SSOT for VFS path resolution via the Volume Router. A path the host can't name (a NUL byte, a link
    loop) resolves to None, like any other path that names nothing."""
    try:
        return _route(filepath, workspace_id, is_absolute_artifact)
    except (ValueError, OSError, RuntimeError):
        return None


def _route(filepath, workspace_id, is_absolute_artifact=False):
    if not filepath: return None
    if is_absolute_artifact and Path(filepath).is_absolute():
        if _ARTIFACT_PATH_RESOLVER is not None:
            return _ARTIFACT_PATH_RESOLVER(filepath, workspace_id)
        return Path(filepath).resolve().as_posix()

    vol, rel = parse_uri(filepath)
    if vol and "://" not in str(filepath):
        uri = AkasaURI(f"vfs://{vol}/{rel}")
    else:
        uri = AkasaURI(filepath)
    scheme = uri.scheme or 'vfs'
    volume = uri.volume or ""

    if scheme == 'ws':
        ws_driver = _DRIVERS.get('ws')
        return ws_driver.resolve(uri, workspace_id, None) if ws_driver else None

    mount_key = (workspace_id, scheme, volume)
    physical_target = _MOUNT_TABLE.get(mount_key)
    if not physical_target:
        token = _LEFT_ITS_VOLUME.set(None)  # the hook's own lookups are not this path's
        try:
            hooks.emit('vfs_mount_missing', workspace_id=workspace_id, scheme=scheme, volume=volume)
        finally:
            _LEFT_ITS_VOLUME.reset(token)
        physical_target = _MOUNT_TABLE.get(mount_key)
    if not physical_target:
        return None

    driver = _DRIVERS.get((scheme, volume)) or _DRIVERS.get(scheme)
    if not driver:
        return None

    return driver.resolve(uri, workspace_id, physical_target)


def resolve_physical_path(filepath, workspace_id="default", is_absolute_artifact=False):
    """Public SSOT gateway for resolving a canonical URI to its physical host path. Nothing is guessed: a bare path
    (no scheme, or an empty one) names nothing (None), as at the write door (_named)."""
    try:
        _named(filepath, is_absolute_artifact)
    except UnresolvablePath:
        return None
    return _resolve_physical_path(filepath, workspace_id, is_absolute_artifact=is_absolute_artifact)


def _resolve_noting(resolve, filepath, workspace_id, is_absolute_artifact):
    """(the path a URI resolves to, or None; where the default driver, however it was reached (itself, a subclass, a
    wrapper passing the URI on), refused this URI because it lands out of its volume, or None). A driver with its own
    rules says nothing; a lookup of another URI made meanwhile (by a wrapper, or by the vfs_mount_missing hook, whose
    lookups _route keeps apart) is not read for this one. The driver's last word on the URI is its answer."""
    noted: List[Tuple[Any, str]] = []
    token = _LEFT_ITS_VOLUME.set(noted)
    try:
        resolved = resolve(filepath, workspace_id, is_absolute_artifact)
    finally:
        _LEFT_ITS_VOLUME.reset(token)
    if resolved or not noted or (is_absolute_artifact and "://" not in str(filepath)):
        return resolved, None
    key = _uri_key(AkasaURI(str(filepath)))
    return resolved, next((path for about, path in reversed(noted) if about == key), None)


_ROOTS_CACHE: Dict[Any, List[Any]] = {}
_FROZEN_ROOTS: contextvars.ContextVar[Optional[List[Any]]] = contextvars.ContextVar("akasa_frozen_roots", default=None)


@contextlib.contextmanager
def frozen_roots(workspace_id):
    """For one pass of the write door, or one queued write at commit: the workspace's volume roots are worked out once
    per mount-table generation, and every resolution inside reuses them while the generation stands (a mount made
    meanwhile, the vfs_mount_missing hook's included, moves it and is seen at once)."""
    token = _FROZEN_ROOTS.set([workspace_id or "default", None, None])
    try:
        _roots(workspace_id)
        yield
    finally:
        _FROZEN_ROOTS.reset(token)


def _roots(workspace_id) -> List[Any]:
    """(scheme, volume, root identity, its real path's parts, its value's parts, its real path's parts folded) for every mounted volume of the
    workspace, worked out once per mount table: the cache key is the workspace's mounts, each folder's real path and
    the stat of what it resolves to (a mount folder, or a folder above it, that is a link re-pointed is seen), and the
    case probe's generation (set_case_probe and reset start a new one), with the mount table's generation, which is
    what a mount or unmount moves. Inside frozen_roots the stamps are taken once per generation."""
    frozen, generation = _FROZEN_ROOTS.get(), (_MOUNT_TABLE.generation, _identity._GENERATION[0])
    if frozen is not None and frozen[0] == (workspace_id or "default") and frozen[1] == generation:
        return frozen[2]
    mounts = _mounts(workspace_id or "default")
    stamps = []
    for _s, _v, folder in mounts:
        try:
            real = os.path.realpath(os.path.abspath(folder))
            st = os.stat(real)
            stamps.append((real, st.st_dev, st.st_ino))
        except (OSError, ValueError):
            stamps.append(None)
    key = (workspace_id or "default", generation, tuple(mounts), tuple(stamps))
    roots = _ROOTS_CACHE.get(key)  # read once: another thread may clear the cache at any moment
    if roots is None:
        roots = []
        for scheme, volume, folder in mounts:
            try:
                ident = _identity_of_physical(os.path.abspath(folder))  # a mount's folder, as the driver reads it
            except UnresolvablePath:
                continue
            uri = f"{scheme}://{volume}"
            root = FileIdentity(str(ident), ident.real, ident.folded, uri, uri)
            real_parts = PurePosixPath(root.real).parts
            roots.append((scheme, volume, root, real_parts, PurePosixPath(str(root)).parts, tuple(map(_fold, real_parts))))
        if len(_ROOTS_CACHE) >= 64:
            _ROOTS_CACHE.clear()
        _ROOTS_CACHE[key] = roots
    if frozen is not None and frozen[0] == (workspace_id or "default"):
        frozen[1:] = [generation, roots]
    return roots


def volume_roots(workspace_id) -> List[FileIdentity]:
    """The identity of every mounted volume's root folder in the workspace, located (cached per mount table)."""
    return [entry[2] for entry in _roots(workspace_id)]


def located(ident: FileIdentity, workspace_id, own=None) -> FileIdentity:
    """`ident` with where it lives: the deepest mounted volume holding it and its canonical URI there, or None and
    None outside every volume. Where volumes share that folder (a tie), the URI's own volume `own` ((scheme, volume))
    names it, never the first in mount order."""
    parts = PurePosixPath(str(ident)).parts
    holders = [e for e in _roots(workspace_id) if parts[:len(e[4])] == e[4]]  # root.contains(ident), parts cached
    if not holders:
        return FileIdentity(str(ident), ident.real, ident.folded)
    deepest = max(len(e[4]) for e in holders)
    _s, _v, root, real_parts, _value_parts, _folded = next((e for e in holders if len(e[4]) == deepest and (e[0], e[1]) == own),
                                                 next(e for e in holders if len(e[4]) == deepest))
    below = PurePosixPath(ident.real).parts[len(real_parts):]
    return FileIdentity(str(ident), ident.real, ident.folded, root.volume, "/".join((root.volume, *below)))


def _named(filepath, is_absolute_artifact=False) -> str:
    """The rule that nothing guesses what a string is: a URI ('scheme://volume/path'), or with is_absolute_artifact a
    real absolute host path. A bare path ('alpha/x', '/alpha/x') is neither: hosts turn it into a URI at their own
    boundary. Raises UnresolvablePath (kind 'invalid')."""
    text = str(filepath or "")
    if ("://" in text and AkasaURI(text).scheme.strip()) or (is_absolute_artifact and os.path.isabs(text)):
        return text  # an empty scheme ('://alpha/x') is not read as vfs://
    raise UnresolvablePath(f"'{text}' is not a URI (scheme://volume/path){' or an absolute path' if is_absolute_artifact else ''}", kind="invalid")


def file_identity(filepath, workspace_id="default", is_absolute_artifact=False) -> FileIdentity:
    """The identity of the file a URI names (akasa.vfs_identity), located: the router's path with every link followed,
    case folded on a case-insensitive volume; a link out of every volume is the file it points at, located outside.
    Takes a URI only ('scheme://volume/path'; a real absolute host path with is_absolute_artifact): a bare string is
    never guessed at. Raises UnresolvablePath. An identity is not permission to write the file."""
    workspace_id = workspace_id or "default"
    _named(filepath, is_absolute_artifact)
    resolved, left = _resolve_noting(_resolve_physical_path, filepath, workspace_id, is_absolute_artifact)
    if not (resolved or left):
        raise UnresolvablePath(f"'{filepath}' does not resolve to a path in a mounted volume")
    return located(_identity_of_physical(resolved or left, given=str(filepath)), workspace_id, _own(filepath, is_absolute_artifact))


def _own(filepath, is_absolute_artifact=False):
    """The (scheme, volume) a URI names, for a tie's label (None for a host artifact path)."""
    if is_absolute_artifact and "://" not in str(filepath):
        return None
    uri = AkasaURI(str(filepath))
    return (uri.scheme or "vfs", uri.volume or "")


def write_identity(filepath, workspace_id, is_absolute_artifact=False, resolve=None) -> FileIdentity:
    """The identity a write acts on: file_identity, except that a path the router won't resolve is refused (a link out
    of every volume, or into a volume with its own driver, as 'outside_volume'). `resolve` replaces the router's
    resolution (akasa.vfs passes its own name for it, which tests patch)."""
    _named(filepath, is_absolute_artifact)
    resolved, left = _resolve_noting(resolve or _resolve_physical_path, filepath, workspace_id, is_absolute_artifact)
    if resolved:
        return located(_identity_of_physical(resolved, given=str(filepath)), workspace_id, _own(filepath, is_absolute_artifact))
    if left:
        raise UnresolvablePath(f"'{filepath}' leads out of its volume", kind="outside_volume")
    raise UnresolvablePath(f"'{filepath}' does not resolve to a path in a mounted volume")


def names_a_file(filepath, is_absolute_artifact=False) -> bool:
    """True when `filepath` is a URI with a scheme, or with is_absolute_artifact a real absolute path (_named)."""
    try:
        _named(filepath, is_absolute_artifact)
        return True
    except UnresolvablePath:
        return False


def walk_uris(directory_path, workspace_id, exts=None):
    """The file URIs under a folder URI, for VFSTransaction.walk: a bare path or an empty scheme names nothing (no
    guessing); a folder that lands in a different volume with its own driver is not listed, and a file link is
    listed only when the router serves its URI (one out of every volume, or into such a volume, is not)."""
    if not names_a_file(directory_path):
        return
    resolved_dir = _resolve_physical_path(directory_path, workspace_id)
    if not resolved_dir or not os.path.exists(resolved_dir):
        return
    uri, roots = AkasaURI(str(directory_path)), _roots(workspace_id)

    def inside(path):  # skipped only when a different volume with its own driver holds it; outside every volume, listed
        real = Path(os.path.realpath(path))
        folded = tuple(map(_fold, real.parts))
        held = any(_holds(entry, real.parts, folded) for entry in roots)
        return not held or _lands_in_default(real, workspace_id, (uri.scheme, uri.volume or ""), roots)
    for root, dirs, files in os.walk(resolved_dir):
        ignored_dirs = hooks.emit_first('request_vfs_ignore_dirs', workspace_id=workspace_id, default=[])
        dirs[:] = [d for d in dirs if d not in ignored_dirs and inside(os.path.join(root, d))]
        for file in files:
            if exts and not any(file.endswith(ext) for ext in exts):
                continue
            rel = os.path.relpath(Path(root).joinpath(file).as_posix(), resolved_dir).replace('\\', '/')
            child = directory_path if rel == '.' else (rel if not directory_path else f"{directory_path.rstrip('/')}/{rel}")
            if os.path.islink(os.path.join(root, file)) and not _resolve_physical_path(child, workspace_id):
                continue  # the router's answer for the link's own URI: read would name nothing
            yield child


def path_identity(path, workspace_id="default") -> FileIdentity:
    """The identity of a real absolute filesystem path (a URI or a relative path raises UnresolvablePath), located in
    the workspace's volumes: the same identity file_identity gives for a URI naming the same file."""
    return located(_identity_of_physical(str(path or "")), workspace_id or "default")
