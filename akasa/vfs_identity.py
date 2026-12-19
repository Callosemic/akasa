"""
File identity (Ring 0, standard library only): what file a path names, so that two spellings of one file compare equal.

An identity is the real file on disk: every link followed (a link is its target, wherever that is), case folded below
the mount point of a case-insensitive volume, and for a file that doesn't exist yet its folder's real path plus its
name. A path with no identity (empty, a link loop, a file used as a folder, a folder that can't be read) raises
UnresolvablePath: callers refuse it, never skip it. akasa.vfs.file_identity turns a URI into one through the volume
router, akasa.vfs.path_identity for a real absolute path; _identity_of_physical is their private primitive, and
it takes a real absolute path only (never a URI or a relative path: akasa doesn't guess what a string is).
"""
import os
import unicodedata
from pathlib import Path, PurePosixPath
from typing import Callable, Dict, Optional


class UnresolvablePath(ValueError):
    """A path that names no file akasa can identify. Its message names the path as the caller gave it; `kind` is
    'unresolvable', 'outside_volume' for a path the volume router refuses because it leads out of its volume, or
    'invalid' for a string that is not the kind of path asked for (a bare path where a URI is needed, or the reverse)."""

    def __init__(self, message: str = "", kind: str = "unresolvable"):
        super().__init__(message)
        self.kind = kind

    def __reduce__(self):
        return (self.__class__, (str(self), self.kind))


class FileIdentity(str):
    """The identity of a file: a string (the real path, folded below the mount point of a case-insensitive volume),
    so it compares, hashes and pickles by value. Compare identities only with == and contains(), never with a path a
    host resolved itself: the value may be folded. `real` is the real path as spelled on disk; `folded` says whether
    its case was folded; `volume` and `uri` say where it lives (the mounted volume, such as 'vfs://alpha', and its
    canonical URI there), both None outside every volume. akasa.vfs sets them; an identity is not permission."""

    def __new__(cls, value: str, real: Optional[str] = None, folded: bool = False,
                volume: Optional[str] = None, uri: Optional[str] = None):
        made = super().__new__(cls, value)
        made.real = real if real is not None else value
        made.folded = bool(folded)
        made.volume, made.uri = volume, uri
        return made

    def __reduce__(self):
        return (self.__class__, (str(self), self.real, self.folded, self.volume, self.uri))

    def __repr__(self) -> str:
        return f"FileIdentity({str(self)!r})"

    def contains(self, other: "FileIdentity") -> bool:
        """True when `other` is this file or lies under this folder (whole path segments, never a name prefix)."""
        outer, inner = PurePosixPath(str(self)).parts, PurePosixPath(str(other)).parts
        return inner[: len(outer)] == outer


def _probe_case_insensitive(existing: str) -> Optional[bool]:
    """Whether the volume holding `existing` (an existing real path) ignores case. Only folders are probed (a file's
    swapped-case name can be a hard link), and only inside the volume: True when a folder's name, at or above it on
    the same volume, with its case swapped, opens the same folder and is not listed as an entry of its own (a link or
    a second folder); False when that name is absent or another entry; None when no such folder has a name with case
    to swap. The volume's own root is named in its parent's filesystem (another device), so there it probes a folder
    the root holds instead."""
    current = Path(existing)
    if not current.is_dir():
        current = current.parent
    device = os.stat(current).st_dev
    while current.name:
        if os.stat(current.parent).st_dev != device:  # current is the volume's root
            return _probe_inside(current)
        if current.name.swapcase() != current.name:
            return _probe_swapped(current)
        current = current.parent
    return None


def _probe_swapped(folder: Path) -> bool:
    """`folder`'s name with its case swapped, looked up beside it (in its own volume)."""
    swapped, mine = folder.name.swapcase(), os.stat(folder)
    try:
        other = os.stat(folder.parent / swapped)
    except OSError:
        return False
    if swapped in os.listdir(folder.parent):
        return False
    return (other.st_dev, other.st_ino) == (mine.st_dev, mine.st_ino)


def _probe_inside(root: Path) -> Optional[bool]:
    """A volume judged from inside its root: the first folder it holds whose name has case to swap, or None."""
    try:
        names = sorted(os.listdir(root))
    except OSError:
        return None
    for name in names:
        child = root / name
        if name.swapcase() != name and child.is_dir() and not child.is_symlink():
            return _probe_swapped(child)
    return None


_CASE_PROBE: Callable[[str], Optional[bool]] = _probe_case_insensitive
_FOLDS_BY_DEVICE: Dict[int, bool] = {}
_GENERATION = [0]  # bumped whenever what was learned about volumes is forgotten (callers cache by it)
_MOUNT_BY_DEVICE: Dict[int, str] = {}


def set_case_probe(probe: Optional[Callable[[str], Optional[bool]]]) -> None:
    """DI Interface: replaces how a volume's case sensitivity is detected (None puts back the default probe). The probe
    gets an existing real folder and answers True (ignores case), False, or None (unknown, which counts as True)."""
    global _CASE_PROBE
    _CASE_PROBE = probe or _probe_case_insensitive
    _FOLDS_BY_DEVICE.clear()
    _GENERATION[0] += 1


def reset() -> None:
    """Forgets what was learned about volumes (case sensitivity, mount points); the probe stays as set."""
    _FOLDS_BY_DEVICE.clear()
    _MOUNT_BY_DEVICE.clear()
    _GENERATION[0] += 1


def _mount_point(existing: str) -> str:
    """The highest folder above `existing` (an existing real path) on the same volume."""
    device = os.stat(existing).st_dev
    known = _MOUNT_BY_DEVICE.get(device)
    if known is not None and Path(existing).is_relative_to(known):
        return known
    current = Path(existing)
    while current.parent != current and os.stat(current.parent).st_dev == device:
        current = current.parent
    _MOUNT_BY_DEVICE[device] = current.as_posix()
    return current.as_posix()


def _fold(text: str) -> str:
    """Composes the text (NFC: a volume that ignores case, such as macOS's, also takes composed and decomposed names as
    one), then lower-cases it one character at a time, keeping any character whose lower case is not one character."""
    return "".join(ch if len(ch.lower()) != 1 else ch.lower() for ch in unicodedata.normalize("NFC", text))


def _nearest_existing(real: str, given: str) -> str:
    """The nearest existing folder or file at or above `real`; raises UnresolvablePath for a loop, a file used as a
    folder, or a folder that can't be read."""
    current = Path(real)
    while True:
        try:
            os.stat(current)
            return current.as_posix()
        except FileNotFoundError:
            if current.parent == current:
                raise UnresolvablePath(f"'{given}' names nothing on any volume")
            current = current.parent
        except (OSError, ValueError) as exc:
            raise UnresolvablePath(f"'{given}' does not resolve: {type(exc).__name__}") from None


def _spelled_on_disk(real: str, mount: str) -> str:
    """`real` with each existing name below `mount` spelled as the folder lists it (on a folding volume a path opens
    the file whatever its case, so the caller's spelling is not the file's); a name no entry matches is kept."""
    current = Path(mount)
    parts = PurePosixPath(real).relative_to(mount).parts if real != mount else ()
    for index, part in enumerate(parts):
        try:
            names = os.listdir(current)
        except OSError:
            return current.joinpath(*parts[index:]).as_posix()
        if part not in names:
            matches = [name for name in names if _fold(name) == _fold(part)]
            part = matches[0] if len(matches) == 1 else part
        current = current / part
    return current.as_posix()


def _identity_of_physical(physical, given: Optional[str] = None) -> FileIdentity:
    """The identity of a real absolute path (a URI or a relative path raises UnresolvablePath: nothing here guesses
    what a string is). `given` is how the caller named it, for the error message (default: the path). On a folding
    volume `.real` is spelled as on disk, so equal identities carry one real path."""
    text = os.fspath(physical) if physical is not None else ""
    shown = text if given is None else given
    if not str(text).strip():
        raise UnresolvablePath(f"'{shown}' names no file")
    if "://" in str(text) or not os.path.isabs(text):
        raise UnresolvablePath(f"'{shown}' is not a real absolute path", kind="invalid")
    for _attempt in range(40):  # a name spelled as on disk can be a link: follow it, and spell again
        try:
            real = Path(os.path.realpath(text)).as_posix()  # every link followed; a missing tail kept as named
        except (OSError, ValueError) as exc:
            raise UnresolvablePath(f"'{shown}' does not resolve: {type(exc).__name__}") from None
        existing = _nearest_existing(real, shown)
        device = os.stat(existing).st_dev
        folds = _FOLDS_BY_DEVICE.get(device)
        if folds is None:
            folds = _FOLDS_BY_DEVICE[device] = _CASE_PROBE(existing) is not False  # unknown folds: it refuses more, never less
        if not folds:
            return FileIdentity(real, real, False)
        mount = _mount_point(existing)
        text = _spelled_on_disk(real, mount)
        if text == real:
            below = PurePosixPath(real).relative_to(mount).as_posix() if real != mount else ""
            value = mount if not below else f"{mount.rstrip('/')}/{_fold(below)}"
            return FileIdentity(value, real, True)
    raise UnresolvablePath(f"'{shown}' does not resolve: too many links")
