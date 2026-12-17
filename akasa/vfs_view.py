"""
The VFS's in-memory view of file contents: the pending-write overlay (writes staged under a ticket before the commit
worker lands them, deletes as tombstones) and the size-capped read cache, both under one lock. A reader sees its own
writes because the overlay answers before the cache and the cache before the disk (read_cached_physical_text).
Split from akasa.vfs, which re-exports the functions it and its hosts call, the overlay dict and the tombstone; the
cache's own state and the ticket counter live only here (patch akasa.vfs_view, not akasa.vfs, to reach them). The commit
pipeline, drivers and transactions stay in akasa.vfs, which registers how a cached read keeps its merge base.
"""
import os
import stat
import threading
from collections import OrderedDict
from pathlib import Path
from typing import Any, Callable, Dict, Optional, Tuple

import akasa.vfs_ancestors as _ancestors

_VFS_READ_CACHE = OrderedDict()
_VFS_READ_CACHE_BYTES = 0
_VFS_READ_CACHE_MAX_BYTES = 8 * 1024 * 1024  # 8 MB RAM cache
_VFS_READ_CACHE_MAX_FILE_BYTES = 1 * 1024 * 1024  # Only cache individual files <= 1 MB
_VFS_CACHE_LOCK = threading.Lock()

_VFS_TOMBSTONE = object()
_VFS_PENDING_WRITES: Dict[str, Tuple[int, Any]] = {}
_VFS_PENDING_SEQ = 0
_ANCESTOR_RECORDER: Optional[Callable[[str, str], Any]] = None


def set_ancestor_recorder(recorder: Optional[Callable[[str, str], Any]]) -> None:
    """Sets how a cached read keeps its text as a merge base; akasa.vfs registers record_vfs_ancestor("default", ...)."""
    global _ANCESTOR_RECORDER
    _ANCESTOR_RECORDER = recorder


def _stage_pending_write(resolved_path: Optional[str], content_or_tombstone: Any) -> int:
    """Synchronously stages a pending write or tombstone in RAM before queuing disk I/O."""
    return _stage_pending_writes((resolved_path, content_or_tombstone))


def _stage_pending_writes(*staged: Tuple[Optional[str], Any]) -> int:
    """Stages every (path, content or tombstone) of one write under one sequence number, in one lock, and returns it:
    the write's ticket, even when no path resolves (the worker then fails it). A move and a save that removes its old
    file stage both paths here, so a write queued in between can't be cleared by theirs."""
    global _VFS_PENDING_SEQ
    with _VFS_CACHE_LOCK:
        _VFS_PENDING_SEQ += 1
        seq = _VFS_PENDING_SEQ
        for resolved_path, content_or_tombstone in staged:
            if not resolved_path:
                continue
            norm_res = Path(resolved_path).as_posix()
            _VFS_PENDING_WRITES[norm_res] = (seq, content_or_tombstone)
            if content_or_tombstone is _VFS_TOMBSTONE:
                dir_prefix = norm_res.rstrip('/') + '/'
                for k in list(_VFS_PENDING_WRITES.keys()):
                    if k.startswith(dir_prefix):
                        _VFS_PENDING_WRITES[k] = (seq, _VFS_TOMBSTONE)
        return seq


def _clear_pending_ticket(seq: Optional[int]) -> None:
    """Stops serving everything staged under ticket `seq` (a write that failed or never ran). Matches by ticket, not by
    path, so it works when a path no longer resolves, and leaves later writes to the same paths alone."""
    if not seq:
        return
    with _VFS_CACHE_LOCK:
        for k in [k for k, (s, _val) in _VFS_PENDING_WRITES.items() if s == seq]:
            _VFS_PENDING_WRITES.pop(k, None)


def _clear_pending_write(resolved_path: Optional[str], seq: Optional[int] = None) -> None:
    """Clears a staged pending write once physical disk commit completes, unless superseded by a newer write."""
    if not resolved_path:
        return
    norm_res = Path(resolved_path).as_posix()
    with _VFS_CACHE_LOCK:
        cur = _VFS_PENDING_WRITES.get(norm_res)
        if cur is not None and (seq is None or cur[0] <= seq):
            _VFS_PENDING_WRITES.pop(norm_res, None)
        if seq is not None:
            dir_prefix = norm_res.rstrip('/') + '/'
            for k, val in list(_VFS_PENDING_WRITES.items()):
                if k.startswith(dir_prefix) and val[0] <= seq:
                    _VFS_PENDING_WRITES.pop(k, None)


def _pending_for(resolved_path: Optional[str]) -> bool:
    """True when a write is pending for `resolved_path` itself, or a delete is pending for a folder above it."""
    if not resolved_path:
        return False
    norm_res = Path(resolved_path).as_posix()
    with _VFS_CACHE_LOCK:
        if norm_res in _VFS_PENDING_WRITES:
            return True
        return any(_VFS_PENDING_WRITES.get(parent.as_posix(), (0, None))[1] is _VFS_TOMBSTONE for parent in Path(norm_res).parents)


def has_pending_vfs_write(resolved_path: Optional[str]) -> bool:
    """Returns True if resolved_path currently has an un-flushed write in _VFS_PENDING_WRITES."""
    if not resolved_path:
        return False
    norm_res = Path(resolved_path).as_posix()
    with _VFS_CACHE_LOCK:
        return norm_res in _VFS_PENDING_WRITES


def read_cached_physical_text(resolved_path: str, bypass_read_cache: bool = False) -> Tuple[Optional[int], Optional[str]]:
    """
    Unified Ring 2 Read-Your-Writes primitive:
    Inspects _VFS_PENDING_WRITES first (returning (-seq, content)), then _VFS_READ_CACHE
    (verifying st_mtime_ns and st_size), and finally falls back to reading physical disk.
    Returns (revision_token, text) or (None, None) if missing/deleted.
    """
    if not resolved_path:
        return None, None
    norm_res = Path(resolved_path).as_posix()
    with _VFS_CACHE_LOCK:
        pending = _VFS_PENDING_WRITES.get(norm_res)
        if pending is not None:
            if pending[1] is _VFS_TOMBSTONE:
                return None, None
            return -int(pending[0]), str(pending[1])

    try:
        st = os.stat(norm_res)
    except OSError:
        with _VFS_CACHE_LOCK:
            if norm_res in _VFS_PENDING_WRITES:
                p_retry = _VFS_PENDING_WRITES[norm_res]
                if p_retry[1] is not _VFS_TOMBSTONE:
                    return -int(p_retry[0]), str(p_retry[1])
        return None, None

    if stat.S_ISDIR(st.st_mode):
        return None, None

    if not bypass_read_cache:
        cached = _cache_get(norm_res, st=st)
        if cached is not None:
            return int(st.st_mtime_ns), cached

    try:
        with open(norm_res, 'r', encoding='utf-8') as f:
            text = f.read()
        _cache_put(norm_res, text, st=st)
        return int(st.st_mtime_ns), text
    except (UnicodeDecodeError, OSError):
        return None, None


def _cache_get(resolved_path: str, st=None):
    """Returns cached file text if physical (mtime_ns, size) matches; otherwise None."""
    global _VFS_READ_CACHE_BYTES
    if st is None:
        try:
            st = os.stat(resolved_path)
        except OSError:
            with _VFS_CACHE_LOCK:
                entry = _VFS_READ_CACHE.pop(resolved_path, None)
                if entry:
                    _VFS_READ_CACHE_BYTES -= entry[2]
            return None

    with _VFS_CACHE_LOCK:
        entry = _VFS_READ_CACHE.get(resolved_path)
        if entry and entry[0] == st.st_mtime_ns and entry[1] == st.st_size:
            _VFS_READ_CACHE.move_to_end(resolved_path)
            return entry[3]
    return None


def _cache_put(resolved_path: str, content: str, st=None):
    """Updates the write-through LRU cache with the current physical stat signature."""
    global _VFS_READ_CACHE_BYTES
    if st is None:
        try:
            st = os.stat(resolved_path)
        except OSError:
            return

    content_bytes = st.st_size
    if content_bytes > _VFS_READ_CACHE_MAX_FILE_BYTES:
        _cache_evict(resolved_path)
        return
    with _VFS_CACHE_LOCK:
        old = _VFS_READ_CACHE.pop(resolved_path, None)
        if old:
            _VFS_READ_CACHE_BYTES -= old[2]
        while _VFS_READ_CACHE and (_VFS_READ_CACHE_BYTES + content_bytes > _VFS_READ_CACHE_MAX_BYTES):
            _, evicted = _VFS_READ_CACHE.popitem(last=False)
            _VFS_READ_CACHE_BYTES -= evicted[2]
        _VFS_READ_CACHE[resolved_path] = (st.st_mtime_ns, st.st_size, content_bytes, content)
        _VFS_READ_CACHE_BYTES += content_bytes
    if _ANCESTOR_RECORDER is not None:
        _ANCESTOR_RECORDER(resolved_path, content)  # the version read is a merge base


def evict_vfs_cache(resolved_path: str, preserve_ancestors: bool = False):
    global _VFS_READ_CACHE_BYTES
    if not resolved_path:
        return
    dir_prefix = resolved_path.rstrip('/') + '/'
    with _VFS_CACHE_LOCK:
        old = _VFS_READ_CACHE.pop(resolved_path, None)
        if old:
            _VFS_READ_CACHE_BYTES -= old[2]
        child_keys = [k for k in _VFS_READ_CACHE.keys() if k.startswith(dir_prefix)]
        for k in child_keys:
            entry = _VFS_READ_CACHE.pop(k, None)
            if entry:
                _VFS_READ_CACHE_BYTES -= entry[2]
    if not preserve_ancestors:
        _ancestors.forget(resolved_path)


_cache_evict = evict_vfs_cache


def _is_file_identical(resolved_path: str, content: str, ignore_pending: bool = False) -> bool:
    """Fast-path idempotency check: pending overlay + single stat + RAM cache check before touching disk."""
    if not resolved_path:
        return False
    norm_res = Path(resolved_path).as_posix()
    if not ignore_pending:
        with _VFS_CACHE_LOCK:
            pending = _VFS_PENDING_WRITES.get(norm_res)
            if pending is not None:
                if pending[1] is _VFS_TOMBSTONE:
                    return False
                return pending[1] == content
    try:
        st = os.stat(resolved_path)
    except OSError:
        return False
    if stat.S_ISDIR(st.st_mode):
        return False

    with _VFS_CACHE_LOCK:
        entry = _VFS_READ_CACHE.get(resolved_path)
        if entry and entry[0] == st.st_mtime_ns and entry[1] == st.st_size:
            _VFS_READ_CACHE.move_to_end(resolved_path)
            return entry[3] == content

    char_len = len(content)
    if st.st_size < char_len or st.st_size > char_len * 4:
        return False

    content_bytes = len(content.encode('utf-8'))
    if st.st_size != content_bytes:
        return False

    try:
        with open(resolved_path, 'r', encoding='utf-8') as f:
            disk_text = f.read()
        _cache_put(resolved_path, disk_text, st=st)
        return disk_text == content
    except Exception:
        return False


def last_ticket() -> int:
    """The newest ticket issued so far (a barrier waits for writes up to it)."""
    with _VFS_CACHE_LOCK:
        return _VFS_PENDING_SEQ


def view_counts() -> Tuple[int, float, int]:
    """(files in the read cache, its size in MB, files with a pending write), for telemetry."""
    with _VFS_CACHE_LOCK:
        return len(_VFS_READ_CACHE), round(_VFS_READ_CACHE_BYTES / (1024 * 1024), 2), len(_VFS_PENDING_WRITES)


def reset_view() -> int:
    """Purges the read cache and the pending overlay; returns the last ticket issued before the purge."""
    global _VFS_READ_CACHE_BYTES
    with _VFS_CACHE_LOCK:
        _VFS_READ_CACHE.clear()
        _VFS_READ_CACHE_BYTES = 0
        _VFS_PENDING_WRITES.clear()
        return _VFS_PENDING_SEQ
