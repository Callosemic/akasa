"""
Merge bases: the recent versions of each file, kept in memory by physical path and content hash, so a three-way merge
can find the version an edit started from. Up to MAX_PER_FILE versions per file and MAX_FILES files; versions over
MAX_FILE_BYTES are not kept. This module knows only physical paths; akasa.vfs resolves URIs before calling it.
"""
import hashlib
import re
import threading
from collections import OrderedDict
from pathlib import PurePath
from typing import Dict, Optional, Union

MAX_PER_FILE = 12
MAX_FILES = 512
MAX_FILE_BYTES = 1 * 1024 * 1024
_CACHE: Dict[str, "OrderedDict[str, str]"] = OrderedDict()
_LOCK = threading.Lock()
_DRIVE_ROOT = re.compile(r"[A-Za-z]:")
Resolved = Union[str, PurePath, None]


def _key(resolved: Resolved) -> str:
    """A path as the store keys it: POSIX form, no trailing slash ('' for no path, '.', the root or a drive root)."""
    if not resolved:
        return ""
    text = resolved.as_posix() if isinstance(resolved, PurePath) else str(resolved).replace("\\", "/")
    text = text.rstrip("/")
    return "" if text == "." or _DRIVE_ROOT.fullmatch(text) else text


def content_sha256(text: str) -> str:
    return hashlib.sha256(text.encode('utf-8')).hexdigest()


def record(resolved: Resolved, text: str, text_hash: Optional[str] = None) -> str:
    """Keeps `text` as a version of the file at `resolved`; returns its hash."""
    h = text_hash or content_sha256(text)
    resolved = _key(resolved)
    if not resolved or len(text.encode('utf-8')) > MAX_FILE_BYTES:
        return h
    with _LOCK:
        ring = _CACHE.get(resolved)
        if ring is None:
            ring = OrderedDict()
            _CACHE[resolved] = ring
        ring[h] = text
        ring.move_to_end(h)
        _CACHE.move_to_end(resolved)
        while len(ring) > MAX_PER_FILE:
            ring.popitem(last=False)
        while len(_CACHE) > MAX_FILES:
            _CACHE.popitem(last=False)
    return h


def lookup(resolved: Resolved, base_hash: str) -> Optional[str]:
    """The version of the file at `resolved` whose hash is `base_hash`, or None."""
    with _LOCK:
        ring = _CACHE.get(_key(resolved))
        return ring[base_hash] if ring and base_hash in ring else None


def relocate(resolved_src: Resolved, resolved_dest: Resolved) -> None:
    """Moves a file's versions with the file, and a directory's files' versions with the directory; the versions of
    what it replaces are dropped."""
    resolved_src, resolved_dest = _key(resolved_src), _key(resolved_dest)
    if not resolved_src or not resolved_dest or resolved_src == resolved_dest:
        return
    with _LOCK:
        for key in [k for k in _CACHE if k == resolved_dest or k.startswith(resolved_dest + "/")]:
            _CACHE.pop(key, None)
        for key in [k for k in _CACHE if k == resolved_src or k.startswith(resolved_src + "/")]:
            _CACHE[resolved_dest + key[len(resolved_src):]] = _CACHE.pop(key)


def forget(resolved: Resolved) -> None:
    """Drops the versions of `resolved` and of everything under it. An empty path or the root names no file."""
    resolved = _key(resolved)
    if not resolved:
        return
    prefix = resolved + '/'
    with _LOCK:
        for key in [k for k in _CACHE if k == resolved or k.startswith(prefix)]:
            _CACHE.pop(key, None)


def reset() -> None:
    with _LOCK:
        _CACHE.clear()
