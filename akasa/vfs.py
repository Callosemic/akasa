import os
import stat
import time
import json
import shutil
import queue
import traceback
import threading
from collections import OrderedDict
from pathlib import Path
from typing import Optional, Dict, Iterable, List, Tuple, Any, Callable
from akasa.context import parse_uri, is_subpath, atomic_write_text, get_current_origin, get_current_baggage, execution_frame
from akasa.hooks import hooks
from akasa.db import get_connection, _get_tenant_control_dir as get_tenant_control_dir, _get_all_workspace_ids as get_all_workspace_ids
from akasa.uri import AkasaURI
from akasa.merge import three_way_merge_text
import akasa.vfs_ancestors as _ancestors
import akasa.vfs_tickets as _tickets
from akasa.vfs_tickets import VFSWriteError
from akasa.vfs_guard import (  # re-exported: hosts and tests use these names from akasa.vfs
    authorize_vfs_write,
    _CONFIRMED_PROTECTED_WRITE,
    _PROTECTED_VFS_TARGETS,
    _authorize_write,
    _is_s8_protected_target,
    _protected_hit,
    _route_protected_mutation,
    register_protected_vfs_targets,
    set_protected_write_handler,
    set_vfs_write_authorizer,
)

_ARTIFACT_PATH_RESOLVER: Optional[Callable[[str, Optional[str]], str]] = None


def set_vfs_artifact_path_resolver(resolver_fn: Callable[[str, Optional[str]], str]) -> None:
    """DI Interface: Ring 2 state module binds resolve_system_artifact_path so vfs.py has zero upward dependencies."""
    global _ARTIFACT_PATH_RESOLVER
    _ARTIFACT_PATH_RESOLVER = resolver_fn


_VFS_READ_CACHE = OrderedDict()
_VFS_READ_CACHE_BYTES = 0
_VFS_READ_CACHE_MAX_BYTES = 8 * 1024 * 1024  # 8 MB RAM cache
_VFS_READ_CACHE_MAX_FILE_BYTES = 1 * 1024 * 1024  # Only cache individual files <= 1 MB
_VFS_CACHE_LOCK = threading.Lock()

_VFS_TOMBSTONE = object()
_VFS_PENDING_WRITES: Dict[str, Tuple[int, Any]] = {}
_VFS_PENDING_SEQ = 0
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
def _is_ws(path: Any) -> bool:
    """True when `path` names the read-only ws:// mount, however it is spelled (the URI parser lower-cases the
    scheme and strips spaces, so a raw 'ws://' prefix check is not enough)."""
    return bool(path) and AkasaURI(str(path)).scheme == "ws"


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


def drain_write_queue(timeout: float = 5.0) -> None:
    """Blocks until every queued VFS write has reached disk; on failure, logs and returns (test-harness use)."""
    try:
        sync_vfs_barrier("default", timeout=timeout)
    except (RuntimeError, TimeoutError) as e:
        print(f"⚠️ [VFS] Could not drain the write queue: {e}")


def reset() -> None:
    """Drains the async write queue, then purges the VFS read cache, pending write overlay, and ancestor ring buffer."""
    global _VFS_READ_CACHE_BYTES
    drain_write_queue()
    with _VFS_CACHE_LOCK:
        _VFS_READ_CACHE.clear()
        _VFS_READ_CACHE_BYTES = 0
        _VFS_PENDING_WRITES.clear()
        issued = _VFS_PENDING_SEQ
    _tickets.reset(dropped_upto=issued)  # tickets issued before the reset now read as of unknown outcome
    _ancestors.reset()


def compute_vfs_sha256(text: str) -> str:
    return _ancestors.content_sha256(text)


def _ancestor_key(workspace_id: str, filepath_or_resolved: str) -> str:
    if os.path.isabs(str(filepath_or_resolved)):
        return Path(filepath_or_resolved).as_posix()
    return _resolve_physical_path(filepath_or_resolved, workspace_id or "default") or ""  # no physical path: no merge base


def record_vfs_ancestor(workspace_id: str, filepath_or_resolved: str, text: str, text_hash: Optional[str] = None) -> str:
    """Keeps `text` as a merge base for the file (akasa.vfs_ancestors); returns its hash."""
    if text is None:
        return ""
    return _ancestors.record(_ancestor_key(workspace_id, filepath_or_resolved), text, text_hash)


def lookup_vfs_ancestor(workspace_id: str, filepath_or_resolved: str, base_hash: Optional[str], fallback_base_content: Optional[str] = None) -> Optional[str]:
    if not base_hash:
        return fallback_base_content
    found = _ancestors.lookup(_ancestor_key(workspace_id, filepath_or_resolved), base_hash)
    if found is not None:
        return found
    return fallback_base_content if isinstance(fallback_base_content, str) else None


def get_vfs_cache_stats() -> dict:
    """Returns public telemetry statistics for the VFS read cache and write queue."""
    with _VFS_CACHE_LOCK:
        files_count = len(_VFS_READ_CACHE)
        mb_used = round(_VFS_READ_CACHE_BYTES / (1024 * 1024), 2)
        pending_count = len(_VFS_PENDING_WRITES)
    return {
        "vfs_read_cache_files": files_count,
        "vfs_read_cache_mb": mb_used,
        "vfs_pending_overlay_files": pending_count,
        "vfs_write_queue_depth": _VFS_WRITE_QUEUE.qsize()
    }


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
    record_vfs_ancestor("default", resolved_path, content)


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
class DefaultVFSDriver:
    def resolve(self, uri_obj, workspace_id, physical_target):
        target = Path(physical_target).resolve()
        if uri_obj.path:
            resolved = target.joinpath(uri_obj.path).resolve()
            if not is_subpath(resolved, target):
                return target.as_posix()
            return resolved.as_posix()
        return target.as_posix()
_MOUNT_AUTHORIZER = None

def set_mount_authorizer(authorizer_fn):
    """DI Interface: Host OS registers its peer-to-peer mount authorization policy."""
    global _MOUNT_AUTHORIZER
    _MOUNT_AUTHORIZER = authorizer_fn


class InterWorkspaceVFSDriver:
    """
    Zero-copy Inter-Workspace VFS Driver (ws://<source_workspace_id>/<domain>/<relative_path>).
    Delegates authorization to the host-injected _MOUNT_AUTHORIZER policy.
    """
    def resolve(self, uri_obj, workspace_id, physical_target=None):
        target_ws = uri_obj.volume or "default"
        if target_ws != "default" and target_ws not in get_all_workspace_ids():
            return None
        rel_path = (uri_obj.path or "").lstrip('/')
        uri_parts = uri_obj.parts
        domain = uri_parts[0] if uri_parts else ""

        if target_ws != workspace_id and _MOUNT_AUTHORIZER is not None:
            if not _MOUNT_AUTHORIZER(target_ws, workspace_id, domain, rel_path):
                return None

        try:
            control_dir = Path(get_tenant_control_dir(target_ws)).resolve()
            data_root = control_dir.joinpath("data").resolve()
        except Exception:
            return None
        if not rel_path:
            return data_root.as_posix()

        resolved = data_root.joinpath(rel_path).resolve()
        return resolved.as_posix() if is_subpath(resolved, data_root) else None


_DRIVERS = {
    'vfs': DefaultVFSDriver(),
    'ws': InterWorkspaceVFSDriver()
}
_MOUNT_TABLE = {}

def register_driver(scheme, driver_instance, volume=None):
    if volume:
        _DRIVERS[(scheme, volume)] = driver_instance
    else:
        _DRIVERS[scheme] = driver_instance

def mount_volume(workspace_id, scheme, volume, physical_target):
    if not volume:
        volume = ""
    _MOUNT_TABLE[(workspace_id, scheme, volume)] = physical_target

def _resolve_physical_path(filepath, workspace_id, is_absolute_artifact=False):
    """Centralized SSOT for VFS path resolution via the Volume Router."""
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
        hooks.emit('vfs_mount_missing', workspace_id=workspace_id, scheme=scheme, volume=volume)
        physical_target = _MOUNT_TABLE.get(mount_key)
    if not physical_target:
        return None

    driver = _DRIVERS.get((scheme, volume)) or _DRIVERS.get(scheme)
    if not driver:
        return None

    return driver.resolve(uri, workspace_id, physical_target)


def resolve_physical_path(filepath, workspace_id="default", is_absolute_artifact=False):
    """Public SSOT gateway for resolving a canonical URI to its physical host path."""
    return _resolve_physical_path(filepath, workspace_id, is_absolute_artifact=is_absolute_artifact)


_VFS_WRITE_QUEUE = queue.Queue()
_VFS_WORKER_THREAD = None
_VFS_SHUTDOWN_SIGNAL = threading.Event()
def _enqueue_vfs_write(workspace_id, filepath, content, data) -> None:
    """Queues a write for the commit thread with the writer's origin and baggage, so the hooks reacting to it run under them."""
    data = dict(data or {})
    data["_origin"] = get_current_origin()
    data["_baggage"] = get_current_baggage()
    _ensure_vfs_worker_alive()
    _VFS_WRITE_QUEUE.put((workspace_id, filepath, content, data))


def _ensure_vfs_worker_alive():
    """Guarantees the background VFS commit thread is running before queuing tasks or barriers."""
    if _VFS_WORKER_THREAD is None or not _VFS_WORKER_THREAD.is_alive():
        if not _VFS_SHUTDOWN_SIGNAL.is_set():
            start_vfs_pipeline()

def sync_vfs_barrier(workspace_id: str = "default", timeout: float = 5.0, seqs: Optional[Iterable[Optional[int]]] = None) -> None:
    """
    Halts the calling thread until all VFS writes queued prior to this call are physically flushed. With `seqs`
    (tickets from the 202 bodies of save, delete, move and bulk), raises VFSWriteError when any of those writes failed;
    without them it only waits, as before. A None ticket (a write that queued nothing) is ignored.
    """
    tickets = _tickets.ticket_list(seqs)
    workspace_id = workspace_id or "default"
    _ensure_vfs_worker_alive()
    with _VFS_CACHE_LOCK:
        issued = _VFS_PENDING_SEQ  # before the sentinel: a ticket issued during the wait is queued behind it, not run
    barrier_event = threading.Event()
    _VFS_WRITE_QUEUE.put((workspace_id, "", "", {"action": "barrier", "barrier_event": barrier_event}))

    settled = barrier_event.wait(timeout=timeout)
    if _VFS_SHUTDOWN_SIGNAL.is_set():
        raise RuntimeError("Transaction aborted mid-flight due to system shutdown or workspace context swap.")
    if not settled:
        raise TimeoutError(f"VFS Barrier Timeout: The async write queue failed to reach the sync watermark within {timeout} seconds.")
    failures = _tickets.failed_writes(tickets, workspace_id, issued_upto=issued)
    if failures:  # reported before the event bus wait, so a slow hook can't turn a failed write into a timeout
        raise VFSWriteError(failures)
    hooks.sync_event_bus_barrier(timeout=timeout)


def _execute_single_vfs_op(workspace_id: str, op_type: str, filepath: str, content: str, op_data: dict, ledger_rows: list, emitted_mutations: list) -> None:
    """Executes a single physical VFS operation ('save', 'delete', or 'move') and appends ledger/mutation records."""
    now_ts = time.time()
    p_seq = op_data.get("_pending_seq")
    ignore_ledger = bool(op_data.get("is_absolute_artifact") or op_data.get("ignore_ledger"))

    if op_type == "delete" and filepath:
        resolved_path = _resolve_physical_path(filepath, workspace_id, op_data.get("is_absolute_artifact"))
        if not resolved_path:
            raise _SkippedWrite(f"Delete aborted: unable to resolve the physical path for '{filepath}' on workspace '{workspace_id}'")
        try:
            hooks.emit('pre_file_save', workspace_id=workspace_id, filepath=filepath, resolved_path=resolved_path, content="", data=op_data)
        except Exception:
            pass
        try:
            if os.path.exists(resolved_path):
                _cache_evict(resolved_path, preserve_ancestors=True)
                if os.path.isdir(resolved_path):
                    shutil.rmtree(resolved_path)
                else:
                    os.remove(resolved_path)
                _ancestors.forget(resolved_path)  # only once the file is gone
        finally:
            _clear_pending_write(resolved_path, p_seq)  # after a failure, readers see the disk again
        if not ignore_ledger:
            ledger_rows.append((filepath, 'deleted', now_ts))
        emitted_mutations.append({"filepath": filepath, "operation": "delete", "ignore_ledger": ignore_ledger})

    elif op_type == "move" and filepath:
        dest_path = op_data.get("dest_path", "")
        resolved_src = _resolve_physical_path(filepath, workspace_id, op_data.get("is_absolute_artifact"))
        resolved_dest = _resolve_physical_path(dest_path, workspace_id, op_data.get("is_absolute_artifact"))
        try:
            hooks.emit('pre_file_save', workspace_id=workspace_id, filepath=filepath, resolved_path=resolved_src, content="", data=op_data)
            hooks.emit('pre_file_save', workspace_id=workspace_id, filepath=dest_path, resolved_path=resolved_dest, content="", data=op_data)
        except Exception:
            pass
        try:
            if not resolved_dest:
                raise _SkippedWrite(f"Move aborted: the destination '{dest_path}' does not resolve to a physical path")
            if not (resolved_src and os.path.exists(resolved_src)):
                raise _SkippedWrite(f"Move aborted: source file missing on disk ({filepath})")
            _cache_evict(resolved_src, preserve_ancestors=True)
            _cache_evict(resolved_dest, preserve_ancestors=True)
            os.makedirs(Path(resolved_dest).parent, exist_ok=True)
            into_folder = os.path.isdir(resolved_dest) and not os.path.samefile(resolved_src, resolved_dest)  # onto itself: a rename in place
            landing = os.path.join(resolved_dest, os.path.basename(os.path.normpath(resolved_src))) if into_folder else resolved_dest
            shutil.move(resolved_src, resolved_dest)
            _ancestors.relocate(resolved_src, landing)  # only once it has moved, to where it landed (inside a folder)
        finally:
            _clear_pending_write(resolved_src, p_seq)  # after a failure, both paths are served from disk again
            _clear_pending_write(resolved_dest, p_seq)
        if not ignore_ledger:
            ledger_rows.append((filepath, 'deleted', now_ts))
            ledger_rows.append((dest_path, 'added', now_ts))
        emitted_mutations.append({"filepath": filepath, "operation": "delete", "relocated_to": dest_path, "ignore_ledger": ignore_ledger})
        emitted_mutations.append({"filepath": dest_path, "operation": "save", "relocated_from": filepath, "ignore_ledger": ignore_ledger})

    elif filepath:
        save_res = _commit_save(workspace_id, filepath, content, op_data, defer_events=True)
        if save_res:
            s_rows, s_muts = save_res
            ledger_rows.extend(s_rows)
            emitted_mutations.extend(s_muts)


class _SkippedWrite(FileNotFoundError):
    """A queued write with nothing to act on (a missing move source, a path that doesn't resolve). It is recorded as
    failed under its ticket and printed, as before tickets; it is not a system error and does not stop a bulk."""


def _run_queued_op(workspace_id: str, op_type: str, filepath: str, content: str, op: Dict[str, Any], ledger_rows: list, emitted_mutations: list) -> None:
    """Runs one queued op; a skipped write is recorded under its ticket instead of raising."""
    try:
        _execute_single_vfs_op(workspace_id, op_type, filepath, content, op, ledger_rows, emitted_mutations)
    except _SkippedWrite as skipped:
        print(f"❌ [VFS Pipeline] {skipped}")
        _abandon_queued_op(workspace_id, {**op, "filepath": filepath}, f"{type(skipped).__name__}: {skipped}")


def _abandon_queued_op(workspace_id: str, op: Dict[str, Any], error: str) -> None:
    """Records a queued op as failed under its ticket and stops serving everything it staged."""
    seq = op.get("_pending_seq")
    _clear_pending_ticket(seq)
    _tickets.record_failed_write(seq, workspace_id, op.get("filepath") or "", error)


def _vfs_commit_worker():
    """Consumes write payloads in micro-batches off-thread to eliminate SQLite commit thrashing."""
    while True:
        if _VFS_SHUTDOWN_SIGNAL.is_set() and _VFS_WRITE_QUEUE.empty():
            break
        try:
            first_task = _VFS_WRITE_QUEUE.get(timeout=1.0)
            if first_task is None:
                _VFS_WRITE_QUEUE.task_done()
                continue

            # Brief 5ms coalescing window for non-barrier writes so tight producer loops
            # accumulate in _VFS_WRITE_QUEUE before we drain the slice.
            first_data = first_task[3] if isinstance(first_task[3], dict) else {}
            if first_data.get("action") != "barrier" and _VFS_WRITE_QUEUE.empty():
                time.sleep(0.005)

            batch = [first_task]
            while len(batch) < 64:
                if batch[-1] is not None and isinstance(batch[-1][3], dict) and batch[-1][3].get("action") == "barrier":
                    break
                try:
                    nxt = _VFS_WRITE_QUEUE.get_nowait()
                    if nxt is None:
                        _VFS_WRITE_QUEUE.task_done()
                        break
                    batch.append(nxt)
                except queue.Empty:
                    break

            ws_ledger_rows: Dict[str, List[Tuple[str, str, float]]] = {}
            # Mutations are emitted per workspace as runs of one writer (origin and baggage), in the order they were
            # made: the hooks reacting to a write run under its writer, and listeners see save, delete, save in order.
            ws_runs: Dict[str, List[Tuple[Optional[str], Dict[str, Any], List[Dict[str, Any]]]]] = {}
            barriers_to_release = []

            for task in batch:
                workspace_id, filepath, content, data = task
                if not isinstance(data, dict):
                    data = {}
                action = data.get("action", "save")
                if action == "barrier":
                    if "barrier_event" in data:
                        barriers_to_release.append(data["barrier_event"])
                    continue
                task_origin = data.pop("_origin", None)
                task_baggage = data.pop("_baggage", None) or {}
                ledger_rows = ws_ledger_rows.setdefault(workspace_id, [])
                runs = ws_runs.setdefault(workspace_id, [])
                if not runs or runs[-1][0] != task_origin or runs[-1][1] != task_baggage:
                    runs.append((task_origin, task_baggage, []))
                emitted_mutations = runs[-1][2]
                bulk_ops = data.get("operations", []) if action == "bulk" else []
                bulk_done = 0
                try:
                    # The write runs under its writer's origin, so pre_file_save hooks and audits see who asked for it.
                    with execution_frame(workspace_id=workspace_id, transport="WORKER", origin=task_origin, baggage=task_baggage):
                        if action == "bulk":
                            for op_item in bulk_ops:
                                _run_queued_op(
                                    workspace_id,
                                    op_item.get("action", "save"),
                                    op_item.get("filepath", ""),
                                    op_item.get("content", ""),
                                    op_item,
                                    ledger_rows,
                                    emitted_mutations,
                                )
                                bulk_done += 1
                        else:
                            _run_queued_op(
                                workspace_id,
                                action,
                                filepath,
                                content,
                                data,
                                ledger_rows,
                                emitted_mutations,
                            )
                except Exception as e:
                    failed_path = bulk_ops[bulk_done].get("filepath", "") if action == "bulk" and bulk_done < len(bulk_ops) else filepath
                    print(f"❌ [VFS Pipeline] Background operation failed for {failed_path}: {e}")
                    if action == "bulk":
                        # A bulk stops at its first failure: that op failed, and every op after it was never run.
                        for i, op_item in enumerate(bulk_ops[bulk_done:]):
                            error = f"{type(e).__name__}: {e}" if i == 0 else f"not run: an earlier operation in this bulk failed ({failed_path}: {e})"
                            _abandon_queued_op(workspace_id, op_item, error)
                    else:
                        _abandon_queued_op(workspace_id, {**data, "filepath": filepath}, f"{type(e).__name__}: {e}")
                    try:
                        hooks.emit_system_error(source="VFS Pipeline", error_type=type(e).__name__, message=str(e), traceback=traceback.format_exc(), payload=json.dumps(data, default=str), workspace_id=workspace_id)
                    except Exception: pass

            for ws_id, rows in ws_ledger_rows.items():
                if rows:
                    try:
                        db_conn = get_connection("workers", workspace_id=ws_id)
                        db_conn.executemany(
                            "INSERT OR REPLACE INTO vfs_event_log (filepath, mutation_type, timestamp) VALUES (?, ?, ?)",
                            rows
                        )
                        db_conn.commit()
                    except Exception as db_err:
                        print(f"❌ [VFS Pipeline] Ledger batch commit failed for workspace {ws_id}: {db_err}")
            for ws_id, runs in ws_runs.items():
                emissions = [({"workspace_id": ws_id, "mutations": muts}, origin, baggage) for origin, baggage, muts in runs if muts]
                if emissions:
                    try:
                        hooks.emit_background_in_order('vfs_mutated', emissions)
                    except Exception as emit_err:
                        print(f"❌ [VFS Pipeline] vfs_mutated emission failed for workspace {ws_id}: {emit_err}")

            for b_ev in barriers_to_release:
                b_ev.set()

            for _ in batch:
                _VFS_WRITE_QUEUE.task_done()
        except queue.Empty:
            continue

@hooks.on('system_boot')
def start_vfs_pipeline(**kwargs):
    global _VFS_WORKER_THREAD
    if _VFS_WORKER_THREAD is not None and _VFS_WORKER_THREAD.is_alive():
        return
    _VFS_SHUTDOWN_SIGNAL.clear()
    _VFS_WORKER_THREAD = threading.Thread(target=_vfs_commit_worker, name="VFS-Commit-Pipeline", daemon=True)
    _VFS_WORKER_THREAD.start()
    print("🚀 Asynchronous VFS Commit Pipeline Online.")

@hooks.on('system_shutdown')
def stop_vfs_pipeline(**kwargs):
    print("🛑 Draining VFS Commit Pipeline...")
    _VFS_SHUTDOWN_SIGNAL.set()
    _VFS_WRITE_QUEUE.put(None)
    if _VFS_WORKER_THREAD:
        _VFS_WORKER_THREAD.join(timeout=5.0)


def is_protected_vfs_target(filepath: Optional[str], workspace_id: Optional[str] = None, is_absolute_artifact: bool = False) -> bool:
    """True when `filepath` (or its resolved physical path) is a host-protected target or would shadow one."""
    if not filepath:
        return False
    resolved = _resolve_physical_path(filepath, workspace_id, is_absolute_artifact) if workspace_id else None
    return _is_s8_protected_target(filepath, resolved)


def execute_confirmed_protected_write(
    workspace_id: str, filepath: str, content: Optional[str] = None, data: Optional[Dict[str, Any]] = None,
) -> Tuple[Dict[str, Any], int]:
    """Writes or deletes a protected target after human confirmation, bypassing only the protected-target check for this call."""
    token = _CONFIRMED_PROTECTED_WRITE.set(True)
    try:
        if content is None:
            # The save path deletes too, and unlike execute_vfs_delete it honours is_absolute_artifact.
            body = execute_vfs_save(workspace_id, filepath, "", dict(data or {}, action="delete"))
        else:
            body = execute_vfs_save(workspace_id, filepath, content, data)
        return body, (202 if isinstance(body, dict) and body.get("status") == "accepted" else 400)
    finally:
        _CONFIRMED_PROTECTED_WRITE.reset(token)


def execute_vfs_move(workspace_id, filepath, dest_path):
    if get_current_origin() == "public":
        return {"status": "error", "message": "Public routes are strictly read-only."}, 403
    if not str(filepath or "").strip() or not str(dest_path or "").strip():
        return {"status": "error", "message": "A move needs a source and a destination."}, 400
    if _is_ws(filepath) or _is_ws(dest_path):
        return {"status": "error", "message": "Cross-workspace virtual mounts ('ws://') are strictly read-only."}, 403
    resolved_src = _resolve_physical_path(filepath, workspace_id)
    resolved_dest = _resolve_physical_path(dest_path, workspace_id)
    _authorize_write(resolved_src, resolved_dest)
    if _protected_hit(filepath, dest_path, resolved_src, resolved_dest):
        return _route_protected_mutation("move", workspace_id, filepath, dest_path=dest_path)
    src_text = None
    if resolved_src:
        with VFSTransaction(workspace_id) as vfs:
            src_text = vfs.read(filepath)
    seq = _stage_pending_writes((resolved_src, _VFS_TOMBSTONE), (resolved_dest if src_text is not None else None, src_text))
    _enqueue_vfs_write(workspace_id, filepath, "", {"action": "move", "dest_path": dest_path, "_pending_seq": seq})
    return {"status": "accepted", "message": f"File move queued.", "ticket": seq}, 202
def execute_vfs_delete(workspace_id, filepath):
    if get_current_origin() == "public":
        return {"status": "error", "message": "Public routes are strictly read-only."}, 403
    if not str(filepath or "").strip():
        return {"status": "error", "message": "A delete needs a path."}, 400
    if _is_ws(filepath):
        return {"status": "error", "message": "Cross-workspace virtual mounts ('ws://') are strictly read-only."}, 403
    resolved_path = _resolve_physical_path(filepath, workspace_id)
    _authorize_write(resolved_path)
    if _protected_hit(filepath, resolved_path):
        return _route_protected_mutation("delete", workspace_id, filepath)
    seq = _stage_pending_write(resolved_path, _VFS_TOMBSTONE)
    _enqueue_vfs_write(workspace_id, filepath, "", {"action": "delete", "_pending_seq": seq})
    return {"status": "accepted", "message": f"File deletion queued.", "ticket": seq}, 202

def execute_vfs_bulk(workspace_id, operations):
    if get_current_origin() == "public":
        return {"status": "error", "message": "Public routes are strictly read-only."}, 403
    operations = list(operations or [])  # walked twice below: a generator would be used up by the first pass
    sanitized = []
    tickets: List[Optional[int]] = []  # one per item given, None for an item not queued (read-only or protected)
    protected_results = []
    def _paths(op):  # the paths an item writes: its file, a move's destination, a save's old file ('' for only spaces)
        fp = op.get("filepath", "") if str(op.get("filepath") or "").strip() else ""
        dest = op.get("dest_path", "") if str(op.get("dest_path") or "").strip() else ""
        old = op.get("delete_source") if op.get("action", "save") == "save" and op.get("delete_source") != fp else None
        return fp, dest, old
    for op in operations:  # every item is checked before any is staged: a refused bulk write leaves nothing behind
        if not any(_is_ws(p) for p in _paths(op)):
            is_abs = op.get("is_absolute_artifact")
            _authorize_write(*(_resolve_physical_path(p, workspace_id, is_abs) for p in _paths(op) if p))
    for op in operations:
        fp, dest, old = _paths(op)
        tickets.append(None)
        if any(_is_ws(p) for p in (fp, dest, old)):
            continue
        if _protected_hit(fp, dest, old, *(_resolve_physical_path(p, workspace_id, op.get("is_absolute_artifact")) for p in (fp, dest, old) if p)):
            body, status = _route_protected_mutation(
                op.get("action", "save"), workspace_id, fp, dest_path=dest or None, content=op.get("content"), data=op,
            )
            protected_results.append({**(body if isinstance(body, dict) else {"result": body}), "filepath": fp, "status_code": status})  # the handler's code wins
            continue
        op_copy = dict(op)
        act = op_copy.get("action", "save")
        is_abs = op_copy.get("is_absolute_artifact")
        if act == "delete" and fp:
            res_p = _resolve_physical_path(fp, workspace_id, is_abs)
            op_copy["_pending_seq"] = _stage_pending_write(res_p, _VFS_TOMBSTONE)
        elif act == "move" and fp and dest:
            res_s = _resolve_physical_path(fp, workspace_id, is_abs)
            res_d = _resolve_physical_path(dest, workspace_id, is_abs)
            src_text = None
            if res_s:
                with VFSTransaction(workspace_id) as vfs:
                    src_text = vfs.read(fp, is_absolute_artifact=bool(is_abs))
            op_copy["_pending_seq"] = _stage_pending_writes((res_s, _VFS_TOMBSTONE), (res_d if src_text is not None else None, src_text))
        elif act == "save" and fp:
            res_p = _resolve_physical_path(fp, workspace_id, is_abs)
            res_old = _resolve_physical_path(old, workspace_id, is_abs) if old else None
            op_copy["_pending_seq"] = _stage_pending_writes((res_old, _VFS_TOMBSTONE), (res_p, op_copy.get("content", "")))
        else:
            continue  # nothing to stage (no path, a move with no destination, an unknown action): not queued
        tickets[-1] = op_copy.get("_pending_seq")
        sanitized.append(op_copy)
    if sanitized:
        _enqueue_vfs_write(workspace_id, "", "", {"action": "bulk", "operations": sanitized})
    result = {
        "status": "accepted", "message": f"Bulk operation ({len(sanitized)} item(s)) queued.", "operations": sanitized,
        "tickets": tickets,
    }
    if protected_results:
        result["protected"] = protected_results
    return result, 202
def execute_vfs_save(workspace_id, filepath, content, data=None):
    if get_current_origin() == "public":
        return {"status": "error", "message": "Public routes are strictly read-only."}
    data = dict(data or {})
    if not str(filepath or "").strip() or data.get("action", "save") not in ("save", "delete"):
        return {"status": "error", "message": "A save needs a path, and an action of 'save' or 'delete'."}
    if _is_ws(filepath) or _is_ws(data.get("delete_source")):
        print(f"🛑 [VFS Security] Write dropped: Virtual mount '{filepath if _is_ws(filepath) else data.get('delete_source')}' is strictly read-only.")
        return {"status": "error", "message": "Cross-workspace virtual mounts ('ws://') are strictly read-only."}
    resolved_path = _resolve_physical_path(filepath, workspace_id, data.get("is_absolute_artifact"))
    _authorize_write(resolved_path, _resolve_physical_path(data["delete_source"], workspace_id, data.get("is_absolute_artifact"))
                     if data.get("delete_source") else None)
    if _protected_hit(filepath, resolved_path, data.get("delete_source")):
        body, _status = _route_protected_mutation(
            "delete" if data.get("action") == "delete" else "save", workspace_id, filepath, content=content, data=data,
        )
        if isinstance(_status, int):  # save returns the body alone, so the handler's code decides what it says:
            if _status >= 400:  # a refusal keeps that code in the body, over any of its own
                body = {**body, "status_code": _status} if isinstance(body, dict) else {"status": "error", "result": body, "status_code": _status}
            elif isinstance(body, dict) and "status_code" in body:  # under 400, a code of the body's own can't turn it into a refusal
                body = {k: v for k, v in body.items() if k != "status_code"}
        return body
    # Pre-flight Volume Validation
    if not data.get("is_absolute_artifact"):
        if not resolved_path:
            print(f"⚠️ [VFS] Save dropped: Volume for '{filepath}' is not mounted.")
            return {"status": "error", "message": f"Volume for '{filepath}' is not mounted."}
    action = data.get("action", "save")
    if action == "delete":
        data["_pending_seq"] = _stage_pending_write(resolved_path, _VFS_TOMBSTONE)
    elif action == "save":
        # Skipped only when the disk holds this content and nothing is pending for the path or a folder above it; otherwise it is queued
        # with its own ticket (a queued write's ticket can't answer for this one: it may not be enqueued yet).
        if not data.get("delete_source") and resolved_path and not _pending_for(resolved_path) \
                and _is_file_identical(resolved_path, content, ignore_pending=True):
            return {"status": "accepted", "message": f"File {filepath} unchanged (idempotent)."}
        old_res = None
        if data.get("delete_source") and data["delete_source"] != filepath:
            old_res = _resolve_physical_path(data["delete_source"], workspace_id, data.get("is_absolute_artifact"))
        data["_pending_seq"] = _stage_pending_writes((old_res, _VFS_TOMBSTONE), (resolved_path, content))
        record_vfs_ancestor(workspace_id, resolved_path or filepath, content)

    _enqueue_vfs_write(workspace_id, filepath, content, data)
    return {"status": "accepted", "message": f"File {filepath} queued for atomic background commit.", "ticket": data.get("_pending_seq")}
def _commit_save(workspace_id, filepath, content, data, defer_events=False):
    """The commit worker's step that puts one queued save on disk (its only caller). Raises _SkippedWrite when the path
    no longer resolves; the worker records that under the save's ticket."""
    data = data if isinstance(data, dict) else {}
    resolved_path = _resolve_physical_path(filepath, workspace_id, data.get("is_absolute_artifact"))
    p_seq = data.get("_pending_seq")

    try:
        hooks.emit('pre_file_save', workspace_id=workspace_id, filepath=filepath, resolved_path=resolved_path, content=content, data=data)
    except Exception:
        pass

    if not resolved_path:
        raise _SkippedWrite(f"Save aborted: unable to resolve the physical path for '{filepath}' on workspace '{workspace_id}'")
    old_source = data.get("delete_source")
    if old_source and old_source != filepath and not _resolve_physical_path(old_source, workspace_id, data.get("is_absolute_artifact")):
        raise _SkippedWrite(f"Save aborted: the old file '{old_source}' does not resolve to a physical path")
    is_new = not os.path.exists(resolved_path)
    # Idempotency Gatekeeper: Fast-path size + RAM cache check before touching disk
    if not is_new and not data.get("delete_source"):
        if _is_file_identical(resolved_path, content, ignore_pending=True):
            _clear_pending_write(resolved_path, p_seq)
            if os.environ.get("AKASA_DEBUG") == "1":
                print(f"💽 [VFS TELEMETRY] Silent drop (idempotent): {filepath}")
            return None

    if os.environ.get("AKASA_DEBUG") == "1":
        print(f"💽 [VFS TELEMETRY] Writing to disk: {filepath}")
    try:
        atomic_write_text(resolved_path, content, encoding='utf-8')
        _cache_put(resolved_path, content)
    finally:
        _clear_pending_write(resolved_path, p_seq)

    saved_hash = compute_vfs_sha256(content)
    now_ts = time.time()
    ignore_ledger = bool(data.get("is_absolute_artifact") or data.get("ignore_ledger"))
    ledger_rows = []
    emitted_mutations = []

    if not ignore_ledger:
        ledger_rows.append((filepath, 'modified' if not is_new else 'added', now_ts))
    delete_source = data.get("delete_source")
    relocated_from = None
    if delete_source and delete_source != filepath:
        old_abs_path = _resolve_physical_path(delete_source, workspace_id, data.get("is_absolute_artifact"))
        _clear_pending_write(old_abs_path, p_seq)
        if old_abs_path and os.path.exists(old_abs_path) and os.path.abspath(old_abs_path) != os.path.abspath(resolved_path):
            _cache_evict(old_abs_path, preserve_ancestors=True)
            os.remove(old_abs_path)
            _ancestors.relocate(old_abs_path, resolved_path)  # only once the old file is gone
            _ancestors.record(resolved_path, content)  # relocating replaced the bases recorded for the new content
            relocated_from = delete_source
            emitted_mutations.append({
                "filepath": delete_source,
                "operation": "delete",
                "relocated_to": filepath,
                "ignore_ledger": ignore_ledger
            })
            if not ignore_ledger:
                ledger_rows.append((delete_source, 'deleted', now_ts))

    save_mut = {"filepath": filepath, "operation": "save", "base_hash": saved_hash, "ignore_ledger": ignore_ledger}
    if relocated_from:
        save_mut["relocated_from"] = relocated_from
    emitted_mutations.append(save_mut)

    if defer_events:
        return ledger_rows, emitted_mutations

    if ledger_rows:
        db_conn = get_connection("workers", workspace_id=workspace_id)
        db_conn.executemany(
            "INSERT OR REPLACE INTO vfs_event_log (filepath, mutation_type, timestamp) VALUES (?, ?, ?)",
            ledger_rows
        )
        db_conn.commit()
    if os.environ.get("AKASA_DEBUG") == "1":
        print(f"💽 [VFS TELEMETRY] Emitting vfs_mutated for {filepath} (ignore_ledger={ignore_ledger})")
    hooks.emit_background('vfs_mutated', workspace_id=workspace_id, mutations=emitted_mutations)
    return None
class VFSTransaction:
    """
    Provides dual-mode immediate queue dispatch and atomic buffered context-manager transactions for VFS mutations.

    A mutation of a protected target is never buffered: it goes to the host's protected-write handler at once and the
    caller gets the handler's answer. It writes nothing, so it does not weaken the transaction's atomicity, and it is
    not withdrawn if the transaction later fails (the host keeps it, for example as a pending change).
    """
    def __init__(self, workspace_id):
        self.workspace_id = workspace_id
        self._buffer = []
        self._in_transaction = False

    def save(self, filepath, content, data=None):
        data = dict(data or {})
        if not data.get("is_absolute_artifact") and filepath and "://" not in str(filepath):
            raise ValueError(f"Non-canonical URI rejected by VFS save (missing scheme:// prefix): '{filepath}'")
        if _is_ws(filepath) or _is_ws(data.get("delete_source")):  # refused before buffering or the unchanged check
            return {"status": "error", "message": "Cross-workspace virtual mounts ('ws://') are strictly read-only."}
        resolved = _resolve_physical_path(filepath, self.workspace_id, data.get("is_absolute_artifact"))
        if not data.get("is_absolute_artifact") and not resolved:
            print(f"⚠️ [VFS] Transaction dropped: Volume for '{filepath}' is not mounted.")
            return {"status": "error", "message": f"Volume for '{filepath}' is not mounted."}
        if self._in_transaction and not _protected_hit(filepath, resolved, data.get("delete_source")):
            self._buffer.append((filepath, content, data))
            return {"status": "buffered", "message": f"File {filepath} buffered in transaction."}
        # A protected save is handed to the host at once, so the caller sees its answer (see _route_protected_mutation).
        if get_current_origin() == "public":  # checked before the unchanged answer, which would tell what a file holds
            return {"status": "error", "message": "Public routes are strictly read-only."}
        _authorize_write(resolved, _resolve_physical_path(data["delete_source"], self.workspace_id, data.get("is_absolute_artifact"))
                         if data.get("delete_source") else None)
        # Pre-flight Idempotency Gatekeeper: fast-path size + RAM cache check (execute_vfs_save authorizes again; harmless)
        if data.get("action", "save") == "save" and not data.get("delete_source") and resolved and not _pending_for(resolved) \
                and not _protected_hit(filepath, resolved) \
                and _is_file_identical(resolved, content, ignore_pending=True):  # execute_vfs_save's rule; a protected file goes to the handler
            return {"status": "accepted", "message": f"File {filepath} unchanged (idempotent)."}
        return execute_vfs_save(self.workspace_id, filepath, content, data)

    def delete(self, filepath, data=None):
        """Ergonomic wrapper for queuing an atomic VFS deletion."""
        data = dict(data or {})
        if not data.get("is_absolute_artifact") and filepath and "://" not in str(filepath):
            raise ValueError(f"Non-canonical URI rejected by VFS delete (missing scheme:// prefix): '{filepath}'")
        if _is_ws(filepath):  # refused at once, not buffered
            return {"status": "error", "message": "Cross-workspace virtual mounts ('ws://') are strictly read-only."}, 403
        data["action"] = "delete"
        resolved = _resolve_physical_path(filepath, self.workspace_id, data.get("is_absolute_artifact"))
        if self._in_transaction and _protected_hit(filepath, resolved):
            return _route_protected_mutation("delete", self.workspace_id, filepath, data=data)
        if self._in_transaction:
            self._buffer.append((filepath, "", data))
            return {"status": "buffered", "message": "File deletion buffered."}, 202
        if data.get("ignore_ledger") or data.get("is_absolute_artifact"):
            res = execute_vfs_save(self.workspace_id, filepath, "", data)
            return res, 202
        return execute_vfs_delete(self.workspace_id, filepath)

    def move(self, filepath, dest_path, data=None):
        """Ergonomic wrapper for queuing an atomic VFS move."""
        data = dict(data or {})
        if not data.get("is_absolute_artifact") and (
            (filepath and "://" not in str(filepath)) or (dest_path and "://" not in str(dest_path))
        ):
            raise ValueError(f"Non-canonical URI rejected by VFS move (missing scheme:// prefix): '{filepath}' -> '{dest_path}'")
        if _is_ws(filepath) or _is_ws(dest_path):  # refused at once, not buffered
            return {"status": "error", "message": "Cross-workspace virtual mounts ('ws://') are strictly read-only."}, 403
        data["action"] = "move"
        data["dest_path"] = dest_path
        if self._in_transaction and _protected_hit(filepath, dest_path):
            return _route_protected_mutation("move", self.workspace_id, filepath, dest_path=dest_path, data=data)
        if self._in_transaction:
            self._buffer.append((filepath, "", data))
            return {"status": "buffered", "message": "File move buffered."}, 202
        return execute_vfs_move(self.workspace_id, filepath, dest_path)

    def bulk(self, operations: List[Dict[str, Any]]):
        """Queues a batch of VFS operations (move, delete, save) in a single atomic commit."""
        if self._in_transaction:
            protected_results = []
            buffered = []
            for op in (operations or []):
                fp = op.get("filepath", "")
                dest = op.get("dest_path", "")
                content = op.get("content", "")
                if _protected_hit(fp, dest):
                    body, status = _route_protected_mutation(
                        op.get("action", "save"), self.workspace_id, fp, dest_path=dest or None, content=content, data=op,
                    )
                    protected_results.append({**(body if isinstance(body, dict) else {"result": body}), "filepath": fp, "status_code": status})  # the handler's code wins
                    continue
                op_copy = dict(op)
                self._buffer.append((fp, content, op_copy))
                buffered.append(op)
            result = {"status": "buffered", "operations": buffered}
            if protected_results:
                result["protected"] = protected_results
            return result, 202
        return execute_vfs_bulk(self.workspace_id, operations)

    def evict_cache(self, resolved_path: str, preserve_ancestors: bool = False) -> None:
        evict_vfs_cache(resolved_path, preserve_ancestors=preserve_ancestors)

    def compute_sha256(self, text: str) -> str:
        return compute_vfs_sha256(text)

    def record_ancestor(self, filepath: str, text: str, text_hash: Optional[str] = None) -> str:
        return record_vfs_ancestor(self.workspace_id, filepath, text, text_hash=text_hash)

    def lookup_ancestor(self, filepath: str, base_hash: Optional[str], fallback_base_content: Optional[str] = None) -> Optional[str]:
        return lookup_vfs_ancestor(self.workspace_id, filepath, base_hash, fallback_base_content=fallback_base_content)

    def three_way_merge(self, base_text: str, disk_text: str, incoming_text: str) -> Tuple[bool, str]:
        return three_way_merge_text(base_text, disk_text, incoming_text)
    def read_with_revision(self, filepath, is_absolute_artifact=False) -> Tuple[Optional[int], Optional[str]]:
        """Safely resolves and reads `(revision_token, content)` with Read-Your-Writes consistency."""
        if not is_absolute_artifact and filepath and "://" not in str(filepath):
            raise ValueError(f"Non-canonical URI rejected by VFS read (missing scheme:// prefix): '{filepath}'")
        if self._in_transaction and self._buffer:
            for idx, (buf_fp, buf_content, buf_data) in enumerate(reversed(self._buffer), start=1):
                if buf_fp == filepath:
                    return (None, None) if buf_data.get("action") == "delete" else (-(1_000_000 + idx), buf_content)
        resolved = _resolve_physical_path(filepath, self.workspace_id, is_absolute_artifact)
        return read_cached_physical_text(resolved) if resolved else (None, None)

    def read(self, filepath, is_absolute_artifact=False):
        """Safely resolves and reads a file's contents with a single stat syscall."""
        return self.read_with_revision(filepath, is_absolute_artifact=is_absolute_artifact)[1]

    def __enter__(self):
        self._in_transaction, self._buffer = True, []
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._in_transaction = False
        if exc_type is None and self._buffer:
            if len(self._buffer) == 1:
                filepath, content, data = self._buffer[0]
                execute_vfs_save(self.workspace_id, filepath, content, data)
            else:
                execute_vfs_bulk(self.workspace_id, [
                    {**dict(data or {}), "action": (data or {}).get("action", "save"), "filepath": fp, "content": content}
                    for fp, content, data in self._buffer
                ])
        self._buffer = []

    def walk(self, directory_path, exts=None):
        """Safely sweeps a directory within the workspace bounds, yielding strict workspace-relative file paths."""
        resolved_dir = _resolve_physical_path(directory_path, self.workspace_id)
        if not resolved_dir or not os.path.exists(resolved_dir):
            return
        for root, dirs, files in os.walk(resolved_dir):
            ignored_dirs = hooks.emit_first('request_vfs_ignore_dirs', workspace_id=self.workspace_id, default=[])
            dirs[:] = [d for d in dirs if d not in ignored_dirs]
            for file in files:
                if exts and not any(file.endswith(ext) for ext in exts):
                    continue
                rel = os.path.relpath(Path(root).joinpath(file).as_posix(), resolved_dir).replace('\\', '/')
                yield directory_path if rel == '.' else (rel if not directory_path else f"{directory_path.rstrip('/')}/{rel}")


class MemoryVFSTransaction(VFSTransaction):
    """Canonical in-memory VFSTransaction backed by a dict (`files`), implementing the full VFS contract without disk I/O."""
    def __init__(self, files: Optional[Dict[str, str]] = None, workspace_id: str = "default"):
        super().__init__(workspace_id)
        self.files: Dict[str, str] = dict(files or {})

    def read_with_revision(self, filepath, is_absolute_artifact=False) -> Tuple[Optional[int], Optional[str]]:
        if not is_absolute_artifact and filepath and "://" not in str(filepath):
            raise ValueError(f"Non-canonical URI rejected by VFS read (missing scheme:// prefix): '{filepath}'")
        val = self.files.get(str(filepath))
        return (hash(val), val) if val is not None else (None, None)

    def save(self, filepath, content, data=None):
        if isinstance(data, dict) and data.get("action") == "delete":
            self.files.pop(str(filepath), None)
        else:
            if isinstance(data, dict) and data.get("delete_source"):
                self.files.pop(str(data["delete_source"]), None)
            self.files[str(filepath)] = str(content)
        return {"status": "accepted"}

    def delete(self, filepath, data=None):
        self.files.pop(str(filepath), None)
        return {"status": "accepted"}, 202

    def move(self, filepath, dest_path, data=None):
        if str(filepath) in self.files:
            self.files[str(dest_path)] = self.files.pop(str(filepath))
        return {"status": "accepted"}, 202

    def bulk(self, operations: List[Dict[str, Any]]):
        for op in operations or []:
            act, fp, dest = op.get("action", "save"), str(op.get("filepath") or ""), str(op.get("dest_path") or "")
            if act == "delete" and fp: self.files.pop(fp, None)
            elif act == "move" and fp and dest and fp in self.files: self.files[dest] = self.files.pop(fp)
            elif act == "save" and fp: self.files[fp] = str(op.get("content") or "")
        return {"status": "accepted", "operations": list(operations or [])}, 202

    def __enter__(self): return self
    def __exit__(self, exc_type, exc_val, exc_tb): return False

    def walk(self, directory_path, exts=None):
        prefix = str(directory_path).rstrip("/") + "/"
        for k in sorted(self.files.keys()):
            if k.startswith(prefix) and (not exts or any(k.endswith(e) for e in exts)):
                yield k