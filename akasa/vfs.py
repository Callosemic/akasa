import contextlib
import os
import time
import json
import shutil
import queue
import traceback
import threading
from pathlib import Path
from typing import Optional, Dict, Iterable, List, Tuple, Any
from akasa.context import is_subpath, atomic_write_text, get_current_origin, get_current_baggage, execution_frame
from akasa.hooks import hooks
from akasa.leases import end_holds_in, hold_for_work
from akasa.db import get_connection, _get_tenant_control_dir as get_tenant_control_dir, _get_all_workspace_ids as get_all_workspace_ids
from akasa.uri import AkasaURI
from akasa.merge import three_way_merge_text
import akasa.vfs_ancestors as _ancestors
import akasa.vfs_tickets as _tickets
from akasa.vfs_tickets import VFSWriteError
import akasa.vfs_view as _view
import akasa.vfs_guard as _guard
import akasa.vfs_identity as _identity
from akasa.vfs_identity import FileIdentity, UnresolvablePath
from akasa.vfs_router import (  # re-exported: hosts and tests use these names from akasa.vfs
    _DRIVERS, _MOUNT_TABLE, DefaultVFSDriver, _resolve_physical_path, file_identity, located, mount_volume, path_identity,
    frozen_roots, names_a_file, register_driver, resolve_physical_path, set_vfs_artifact_path_resolver, volume_roots, walk_uris,
    write_identity,
)
from akasa.vfs_view import (  # re-exported: hosts and tests use these names from akasa.vfs
    _VFS_PENDING_WRITES,
    _VFS_TOMBSTONE,
    _cache_evict,
    _cache_put,
    _clear_pending_ticket,
    _clear_pending_write,
    _is_file_identical,
    _pending_for,
    _stage_pending_write,
    _stage_pending_writes,
    evict_vfs_cache,
    has_pending_vfs_write,
    read_cached_physical_text,
)
from akasa.vfs_guard import (  # re-exported: hosts and tests use these names from akasa.vfs
    authorize_vfs_read, authorize_vfs_write,
    _CONFIRMED_PROTECTED_WRITE, _in_protected_volume,
    _PROTECTED_VFS_TARGETS, _PROTECTED_WRITE_MESSAGE,
    VFSBatchRefused,
    _authorize_read, _authorize_write,
    _is_s8_protected_target,
    _protected_hit,
    _route_protected_mutation,
    register_protected_folders, register_protected_volumes, register_protected_vfs_targets,
    set_protected_write_handler,
    set_vfs_write_authorizer,
)

def _is_ws(path: Any) -> bool:
    """True when `path` names the read-only ws:// mount, however it is spelled (the URI parser lower-cases the
    scheme and strips spaces, so a raw 'ws://' prefix check is not enough)."""
    return bool(path) and AkasaURI(str(path)).scheme == "ws"


def drain_write_queue(timeout: float = 5.0) -> None:
    """Blocks until every queued VFS write has reached disk; on failure, logs and returns (test-harness use)."""
    try:
        sync_vfs_barrier("default", timeout=timeout)
    except (RuntimeError, TimeoutError) as e:
        print(f"⚠️ [VFS] Could not drain the write queue: {e}")


def reset() -> None:
    """Drains the async write queue, then purges the VFS read cache, pending write overlay, and ancestor ring buffer."""
    drain_write_queue()
    issued = _view.reset_view()
    _tickets.reset(dropped_upto=issued)  # tickets issued before the reset now read as of unknown outcome
    _ancestors.reset()
    _identity.reset()
    _guard.forget_protected_folders()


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


_view.set_ancestor_recorder(lambda path, text: record_vfs_ancestor("default", path, text))  # a cached read is a merge base


def lookup_vfs_ancestor(workspace_id: str, filepath_or_resolved: str, base_hash: Optional[str], fallback_base_content: Optional[str] = None) -> Optional[str]:
    if not base_hash:
        return fallback_base_content
    found = _ancestors.lookup(_ancestor_key(workspace_id, filepath_or_resolved), base_hash)
    if found is not None:
        return found
    return fallback_base_content if isinstance(fallback_base_content, str) else None


def get_vfs_cache_stats() -> dict:
    """Returns public telemetry statistics for the VFS read cache and write queue."""
    files_count, mb_used, pending_count = _view.view_counts()
    return {
        "vfs_read_cache_files": files_count,
        "vfs_read_cache_mb": mb_used,
        "vfs_pending_overlay_files": pending_count,
        "vfs_write_queue_depth": _VFS_WRITE_QUEUE.qsize()
    }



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


_DRIVERS['ws'] = InterWorkspaceVFSDriver()  # the read-only ws:// mount (here: it reads the tenant registry)


def _check(workspace_id, operations, gate=True) -> List[Dict[str, Any]]:
    """The one write door's check (akasa.vfs_guard.check_write_batch) over this workspace's volumes."""
    workspace_id = workspace_id or "default"
    locate = lambda p, a: write_identity(p, workspace_id, a, lambda *x: _resolve_physical_path(*x))  # noqa: E731 (patchable)
    with frozen_roots(workspace_id):  # one snapshot of the volume roots for the whole pass
        return _guard.check_write_batch(workspace_id, operations, locate, _is_ws, gate=gate, roots=lambda: volume_roots(workspace_id),
                                         changes=lambda: _MOUNT_TABLE.changes_of(workspace_id))


def _door(workspace_id, op) -> Dict[str, Any]:
    """The door for one per-call write, in the rules' order (akasa.vfs_guard.for_one_call)."""
    return _guard.for_one_call(_check(workspace_id, [op])[0])


_VFS_WRITE_QUEUE = queue.Queue()
_VFS_WORKER_THREAD = None
_VFS_SHUTDOWN_SIGNAL = threading.Event()
def _enqueue_vfs_write(workspace_id, filepath, content, data) -> None:
    """Queues a write for the commit thread with the writer's origin and baggage, so the hooks reacting to it run under them."""
    data = {**(data or {}), "_origin": get_current_origin(), "_baggage": get_current_baggage()}
    data["_lease_hold"] = hold_for_work(data["_baggage"], "write", f"queued write of {filepath}")  # ADR 0020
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
    issued = _view.last_ticket()  # before the sentinel: a ticket issued during the wait is queued behind it, not run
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
        _run_hooks_and_recheck(workspace_id, op_data, (filepath, resolved_path, ""))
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
        name_inside = _run_hooks_and_recheck(workspace_id, op_data, (filepath, resolved_src, ""), (dest_path, resolved_dest, ""))
        try:
            if not resolved_dest:
                raise _SkippedWrite(f"Move aborted: the destination '{dest_path}' does not resolve to a physical path")
            if not (resolved_src and os.path.exists(resolved_src)):
                raise _SkippedWrite(f"Move aborted: source file missing on disk ({filepath})")
            _cache_evict(resolved_src, preserve_ancestors=True)
            _cache_evict(resolved_dest, preserve_ancestors=True)
            landing = _guard.move_as_checked(resolved_src, resolved_dest, name_inside, dest_path)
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


def _recheck(workspace_id: str, op: Dict[str, Any]) -> Optional[str]:
    """Why a queued op's paths no longer name the files its check saw, or None (akasa.vfs_guard.recheck_write)."""
    return _guard.recheck_write(op, lambda p, a: write_identity(p, workspace_id, a, lambda *x: _resolve_physical_path(*x)),
                                lambda: volume_roots(workspace_id))


def _refuse_if_changed(workspace_id: str, op: Dict[str, Any]) -> None:
    """Raises when a recheck refuses the op: in a batch (execute_vfs_batch) that stops the batch, else only this write is skipped."""
    why = _recheck(workspace_id, op)
    if why:
        raise (PermissionError if op.get("_batch") else _SkippedWrite)(f"Write refused at commit: {why}")


def _run_hooks_and_recheck(workspace_id: str, op: Dict[str, Any], *writes: Tuple[str, Optional[str], str]) -> Optional[str]:
    """Runs the pre_file_save hooks for each (filepath, resolved path, content) an op is about to write, on a copy of its data, then
    rechecks the op. Returns the name its move takes inside the destination folder (None: it lands on the destination itself)."""
    handed = {**op, "_identities": {**(op.get("_identities") or {})}}
    name_inside = handed.pop(_guard.LANDS_INSIDE_AS, None)
    for filepath, resolved_path, content in writes:
        with contextlib.suppress(Exception):
            hooks.emit('pre_file_save', workspace_id=workspace_id, filepath=filepath, resolved_path=resolved_path, content=content, data=handed)
    _refuse_if_changed(workspace_id, op)
    return name_inside


def _stale_batch(workspace_id: str, ops: List[Dict[str, Any]]) -> bool:
    """A batch (execute_vfs_batch) is checked again whole before any of it runs; if any op's paths changed, every op is
    recorded as failed and none runs."""
    stale = next(((op, why) for op in ops for why in [_recheck(workspace_id, {**op})] if why), None)
    for op in ops if stale else []:
        why = f"Write refused at commit: {stale[1]}"
        _abandon_queued_op(workspace_id, op, why if op is stale[0] else f"not run: {why}")
    return stale is not None


def _run_queued_op(workspace_id: str, op_type: str, filepath: str, content: str, op: Dict[str, Any], ledger_rows: list, emitted_mutations: list) -> None:
    """Runs one queued op, after checking its paths still name the files its check saw, just before it runs; a skipped
    write is recorded under its ticket instead of raising, and a batch's (execute_vfs_batch) refusal stops the batch."""
    try:
        op = {**op, "filepath": filepath}
        with frozen_roots(workspace_id):  # the write resolves against the roots it was rechecked with
            _refuse_if_changed(workspace_id, op)
            _execute_single_vfs_op(workspace_id, op_type, filepath, content, op, ledger_rows, emitted_mutations)
    except _SkippedWrite as skipped:
        print(f"❌ [VFS Pipeline] {skipped}")
        _abandon_queued_op(workspace_id, op, f"{type(skipped).__name__}: {skipped}")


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
            batch = []  # each pass's own: its writes hold their writers' leases (ADR 0020) until it is done with them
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
                        if action == "bulk" and data.get("batch") and _stale_batch(workspace_id, bulk_ops):
                            bulk_done = len(bulk_ops)
                        elif action == "bulk":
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

            end_holds_in(task[3] for task in batch)  # after vfs_mutated is queued (it holds too), before barriers
            for b_ev in barriers_to_release:
                b_ev.set()

            for _ in batch:
                _VFS_WRITE_QUEUE.task_done()
        except queue.Empty:
            continue
        finally:
            end_holds_in(task[3] for task in batch)  # a batch that died part-way still lets go of its writers' leases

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
    """True when `filepath` or its identity (the file a URI names in `workspace_id`, or a host path with its links
    followed) is a host-protected target or would shadow one, or, for any origin but a person's, is in a protected volume."""
    if not filepath:
        return False
    try:
        ident = file_identity(filepath, workspace_id, is_absolute_artifact) if workspace_id else path_identity(filepath)
    except UnresolvablePath:
        ident = None
    return _is_s8_protected_target(filepath, ident) or _in_protected_volume(ident, workspace_id)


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
    check = _door(workspace_id, {"action": "move", "filepath": filepath, "dest_path": dest_path})
    if check["refused"]:
        return _guard.refusal_answer(check)
    if check["protected"]:
        return _route_protected_mutation("move", workspace_id, filepath, dest_path=dest_path)
    resolved_src = _resolve_physical_path(filepath, workspace_id)
    resolved_dest = _resolve_physical_path(dest_path, workspace_id)
    src_text = None
    if resolved_src:
        with VFSTransaction(workspace_id) as vfs:
            src_text = vfs.read(filepath)
    seq = _stage_pending_writes((resolved_src, _VFS_TOMBSTONE), (resolved_dest if src_text is not None else None, src_text))
    _enqueue_vfs_write(workspace_id, filepath, "", {"action": "move", "dest_path": dest_path, "_pending_seq": seq, "_identities": _guard.carried(check)})
    return {"status": "accepted", "message": f"File move queued.", "ticket": seq}, 202
def execute_vfs_delete(workspace_id, filepath):
    if get_current_origin() == "public":
        return {"status": "error", "message": "Public routes are strictly read-only."}, 403
    check = _door(workspace_id, {"action": "delete", "filepath": filepath})
    if check["refused"]:
        return _guard.refusal_answer(check)
    if check["protected"]:
        return _route_protected_mutation("delete", workspace_id, filepath)
    resolved_path = _resolve_physical_path(filepath, workspace_id)
    seq = _stage_pending_write(resolved_path, _VFS_TOMBSTONE)
    _enqueue_vfs_write(workspace_id, filepath, "", {"action": "delete", "_pending_seq": seq, "_identities": _guard.carried(check)})
    return {"status": "accepted", "message": f"File deletion queued.", "ticket": seq}, 202

def execute_vfs_bulk(workspace_id, operations):
    """Queues a list of operations item by item: the door checks them all first (a write-gate refusal raises for the
    whole list), then a read-only or otherwise refused item is skipped and listed under `refused`, a protected item
    goes to the host's handler (`protected`), and the rest are queued as one bulk write."""
    if get_current_origin() == "public":
        return {"status": "error", "message": "Public routes are strictly read-only."}, 403
    checks = _check(workspace_id, list(operations or []))  # every item is checked before any is staged
    for check in checks:
        if check["gate_error"] is not None:
            raise check["gate_error"]
    return _queue_checked(workspace_id, checks)


def execute_vfs_batch(workspace_id, operations):
    """The write transaction: a whole list of plain operations (save, delete, move, a save with delete_source) is
    resolved to identities and checked once by the door, and queued as one bulk write only if every operation passes;
    otherwise nothing is staged and VFSBatchRefused names each refused path (a protected one included: a batch is not
    split for the host's handler). Returns execute_vfs_bulk's answer, with a ticket per operation."""
    if get_current_origin() == "public":
        raise VFSBatchRefused([{"filepath": "", "kind": "refused", "reason": "Public routes are strictly read-only."}])
    checks = _check(workspace_id, list(operations or []))
    refused = [item for check in checks for item in check["refused"] + [
        {"filepath": path, "kind": "protected", "reason": _PROTECTED_WRITE_MESSAGE} for path in check["protected"]]]
    if refused:
        raise VFSBatchRefused(refused)
    return _queue_checked(workspace_id, checks, batch=True)


def _queue_checked(workspace_id, checks, batch=False):
    """Stages and queues the operations the door passed, in one bulk write; the answer lists one ticket per operation
    (None for one not queued), the refused paths, and the handler's answers for protected ones."""
    sanitized, refused, protected_results = [], [], []
    tickets: List[Optional[int]] = []
    for check in checks:
        op, named = check["op"], dict(_guard._op_paths(check["op"]))  # its file, a move's destination, a save's old file
        fp, dest, old = named.get("filepath", ""), named.get("dest_path", ""), named.get("delete_source")
        tickets.append(None)
        if check["refused"]:  # refused for what it names, before any handler
            refused.extend(check["refused"])
            continue
        if check["protected"]:
            body, status = _route_protected_mutation(
                op.get("action", "save"), workspace_id, fp, dest_path=dest or None, content=op.get("content"), data=op,
            )
            protected_results.append({**(body if isinstance(body, dict) else {"result": body}), "filepath": fp, "status_code": status})  # the handler's code wins
            continue
        op_copy = {**_guard.caller_data(op, check), "_identities": _guard.carried(check), "_batch": batch}
        act, old = op_copy.get("action", "save"), op_copy.get("delete_source")
        is_abs = op_copy.get("is_absolute_artifact")
        if act == "delete":
            res_p = _resolve_physical_path(fp, workspace_id, is_abs)
            op_copy["_pending_seq"] = _stage_pending_write(res_p, _VFS_TOMBSTONE)
        elif act == "move":
            res_s = _resolve_physical_path(fp, workspace_id, is_abs)
            res_d = _resolve_physical_path(dest, workspace_id, is_abs)
            src_text = None
            if res_s:
                with VFSTransaction(workspace_id) as vfs:
                    src_text = vfs.read(fp, is_absolute_artifact=bool(is_abs))
            op_copy["_pending_seq"] = _stage_pending_writes((res_s, _VFS_TOMBSTONE), (res_d if src_text is not None else None, src_text))
        else:
            res_p = _resolve_physical_path(fp, workspace_id, is_abs)
            res_old = _resolve_physical_path(old, workspace_id, is_abs) if old else None
            op_copy["_pending_seq"] = _stage_pending_writes((res_old, _VFS_TOMBSTONE), (res_p, op_copy.get("content", "")))
            record_vfs_ancestor(workspace_id, res_p or fp, op_copy.get("content", ""))
        tickets[-1] = op_copy.get("_pending_seq")
        sanitized.append(op_copy)
    if sanitized:
        _enqueue_vfs_write(workspace_id, "", "", {"action": "bulk", "operations": sanitized, "batch": batch})
    result = {
        "status": "accepted", "message": f"Bulk operation ({len(sanitized)} item(s)) queued.", "tickets": tickets,
        "operations": [{k: v for k, v in op.items() if k not in ("_identities", "_batch")} for op in sanitized],  # no real path
    }
    if refused:
        result["refused"] = refused
    if protected_results:
        result["protected"] = protected_results
    return result, 202
def execute_vfs_save(workspace_id, filepath, content, data=None):
    if get_current_origin() == "public":
        return {"status": "error", "message": "Public routes are strictly read-only."}
    data = dict(data or {})
    if not str(filepath or "").strip() or data.get("action", "save") not in ("save", "delete"):
        return {"status": "error", "message": "A save needs a path, and an action of 'save' or 'delete'."}
    check = _door(workspace_id, {**data, "action": data.get("action", "save"), "filepath": filepath})
    if check["refused"]:  # save answers with its body alone
        return _guard.refusal_answer(check)[0]
    if check["protected"]:
        body, _status = _route_protected_mutation(
            "delete" if data.get("action") == "delete" else "save", workspace_id, filepath, content=content, data=data,
        )
        if isinstance(_status, int):  # save returns the body alone, so the handler's code decides what it says:
            if _status >= 400:  # a refusal keeps that code in the body, over any of its own
                body = {**body, "status_code": _status} if isinstance(body, dict) else {"status": "error", "result": body, "status_code": _status}
            elif isinstance(body, dict) and "status_code" in body:  # under 400, a code of the body's own can't turn it into a refusal
                body = {k: v for k, v in body.items() if k != "status_code"}
        return body
    resolved_path = _resolve_physical_path(filepath, workspace_id, data.get("is_absolute_artifact"))
    action, data = data.get("action", "save"), {**_guard.caller_data(data, check), "_identities": _guard.carried(check)}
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
    no longer resolves, or the refusal of the check after the hooks; the worker records either under the save's ticket."""
    data = data if isinstance(data, dict) else {}
    p_seq, old_source, is_abs = data.get("_pending_seq"), data.get("delete_source"), data.get("is_absolute_artifact")
    ignore_ledger = bool(is_abs or data.get("ignore_ledger"))
    resolved_path = _resolve_physical_path(filepath, workspace_id, is_abs)
    _run_hooks_and_recheck(workspace_id, data, (filepath, resolved_path, content))
    if not resolved_path:
        raise _SkippedWrite(f"Save aborted: unable to resolve the physical path for '{filepath}' on workspace '{workspace_id}'")
    if old_source and old_source != filepath and not _resolve_physical_path(old_source, workspace_id, is_abs):
        raise _SkippedWrite(f"Save aborted: the old file '{old_source}' does not resolve to a physical path")
    is_new = not os.path.exists(resolved_path)
    # Idempotency Gatekeeper: Fast-path size + RAM cache check before touching disk
    if not is_new and not old_source:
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
    ledger_rows, emitted_mutations, relocated_from = [], [], None

    if not ignore_ledger:
        ledger_rows.append((filepath, 'modified' if not is_new else 'added', now_ts))
    if old_source and old_source != filepath:
        old_abs_path = _resolve_physical_path(old_source, workspace_id, is_abs)
        _clear_pending_write(old_abs_path, p_seq)
        if old_abs_path and os.path.exists(old_abs_path) and os.path.abspath(old_abs_path) != os.path.abspath(resolved_path):
            _cache_evict(old_abs_path, preserve_ancestors=True)
            os.remove(old_abs_path)
            _ancestors.relocate(old_abs_path, resolved_path)  # only once the old file is gone
            _ancestors.record(resolved_path, content)  # relocating replaced the bases recorded for the new content
            relocated_from = old_source
            emitted_mutations.append({
                "filepath": old_source,
                "operation": "delete",
                "relocated_to": filepath,
                "ignore_ledger": ignore_ledger
            })
            if not ignore_ledger:
                ledger_rows.append((old_source, 'deleted', now_ts))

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

    Inside a transaction a mutation of a protected target is held, not buffered (the caller gets 'buffered'): it goes
    to the host's protected-write handler only once the transaction commits, after its writes pass, and the handler's
    answers are then in `protected`. A refused transaction proposes nothing. Outside one it goes to the handler at once.
    """
    def __init__(self, workspace_id):
        self.workspace_id = workspace_id
        self._buffer, self._proposals, self.protected, self._in_transaction = [], [], [], False

    def _propose(self, op):
        """Holds a protected change for the commit; with no handler registered nothing could take it: the transaction is
        refused whole, like any other refusal."""
        if _guard._PROTECTED_WRITE_HANDLER is None:
            raise VFSBatchRefused([{"filepath": op["filepath"], "kind": "protected", "reason": _PROTECTED_WRITE_MESSAGE}])
        self._proposals.append(op)
        return {"status": "buffered", "message": f"Change to protected {op['filepath']} held until the transaction commits."}, 202

    def save(self, filepath, content, data=None):
        data = dict(data or {})
        if not data.get("is_absolute_artifact") and filepath and "://" not in str(filepath):
            raise ValueError(f"Non-canonical URI rejected by VFS save (missing scheme:// prefix): '{filepath}'")
        if get_current_origin() == "public":  # before buffering or the unchanged answer, which would tell what a file holds
            return {"status": "error", "message": "Public routes are strictly read-only."}
        check = _door(self.workspace_id, {**data, "action": data.get("action", "save"), "filepath": filepath})
        if check["refused"] and self._in_transaction:  # a transaction is written whole or not at all
            raise VFSBatchRefused(check["refused"])
        if check["refused"]:
            return _guard.refusal_answer(check)[0]
        if self._in_transaction and check["protected"]:
            return self._propose({**data, "action": data.get("action", "save"), "filepath": filepath, "content": content})[0]
        if self._in_transaction:
            self._buffer.append((filepath, content, data))
            return {"status": "buffered", "message": f"File {filepath} buffered in transaction."}
        resolved = _resolve_physical_path(filepath, self.workspace_id, data.get("is_absolute_artifact"))
        if data.get("action", "save") == "save" and not data.get("delete_source") and resolved and not _pending_for(resolved) \
                and not check["protected"] and _is_file_identical(resolved, content, ignore_pending=True):
            return {"status": "accepted", "message": f"File {filepath} unchanged (idempotent)."}  # execute_vfs_save's rule
        return execute_vfs_save(self.workspace_id, filepath, content, data)  # a protected save goes to the handler there

    def _admit(self, op):
        """Inside a transaction, a delete or move passes the door as it is buffered, in the rules' order: a refusal
        raises VFSBatchRefused (the transaction is written whole or not at all), a protected one is handed to the host's
        handler at once (after the gate), else it is buffered (None)."""
        if get_current_origin() == "public":
            return {"status": "error", "message": "Public routes are strictly read-only."}, 403
        check = _door(self.workspace_id, op)
        if check["refused"]:
            raise VFSBatchRefused(check["refused"])
        if check["protected"]:
            return self._propose(op)
        self._buffer.append((op["filepath"], "", {k: v for k, v in op.items() if k != "filepath"}))
        return None

    def delete(self, filepath, data=None):
        """Ergonomic wrapper for queuing an atomic VFS deletion."""
        data = dict(data or {})
        if not data.get("is_absolute_artifact") and filepath and "://" not in str(filepath):
            raise ValueError(f"Non-canonical URI rejected by VFS delete (missing scheme:// prefix): '{filepath}'")
        data["action"] = "delete"
        if self._in_transaction:
            return self._admit({**data, "filepath": filepath}) or ({"status": "buffered", "message": "File deletion buffered."}, 202)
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
        data["action"] = "move"
        data["dest_path"] = dest_path
        if self._in_transaction:
            return self._admit({**data, "filepath": filepath}) or ({"status": "buffered", "message": "File move buffered."}, 202)
        return execute_vfs_move(self.workspace_id, filepath, dest_path)

    def bulk(self, operations: List[Dict[str, Any]]):
        """Queues a batch of VFS operations (move, delete, save) in a single atomic commit. Inside a transaction the
        operations pass the door as they are buffered: a gate refusal or any other refusal raises (nothing buffered), a
        protected one goes to the host's handler at once."""
        if not self._in_transaction:
            return execute_vfs_bulk(self.workspace_id, operations)
        if get_current_origin() == "public":
            return {"status": "error", "message": "Public routes are strictly read-only."}, 403
        operations, protected_results, buffered = list(operations or []), [], []
        checks = _check(self.workspace_id, operations)
        for check in checks:
            if check["gate_error"] is not None and all(r["kind"] == "refused" for r in check["refused"]):
                raise check["gate_error"]
        refused = [r for check in checks for r in check["refused"]]
        if refused:  # a transaction is written whole or not at all
            raise VFSBatchRefused(refused)
        for op, check in zip(operations, checks):
            fp, dest, content = op.get("filepath", ""), op.get("dest_path", ""), op.get("content", "")
            if check["protected"]:
                body, status = self._propose(dict(op))
                protected_results.append({**body, "filepath": fp, "status_code": status})
            else:
                self._buffer.append((fp, content, dict(op)))
                buffered.append(op)
        result = {"status": "buffered", "operations": buffered}
        if protected_results:
            result["protected"] = protected_results
        return result, 202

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
        """Resolves and reads `(revision_token, content)`, Read-Your-Writes, after the read gate (#145), cached or not."""
        if filepath and not names_a_file(filepath, is_absolute_artifact):  # a bare path or an empty scheme: no guessing
            raise ValueError(f"Non-canonical URI rejected by VFS read (missing scheme:// prefix): '{filepath}'")
        resolved = _authorize_read(_resolve_physical_path(filepath, self.workspace_id, is_absolute_artifact))
        if self._in_transaction and self._buffer:
            for idx, (buf_fp, buf_content, buf_data) in enumerate(reversed(self._buffer), start=1):
                if buf_fp == filepath:
                    return (None, None) if buf_data.get("action") == "delete" else (-(1_000_000 + idx), buf_content)
        return read_cached_physical_text(resolved) if resolved else (None, None)

    def read(self, filepath, is_absolute_artifact=False):
        """Safely resolves and reads a file's contents with a single stat syscall."""
        return self.read_with_revision(filepath, is_absolute_artifact=is_absolute_artifact)[1]

    def __enter__(self):
        self._in_transaction, self._buffer, self._proposals, self.protected = True, [], [], []
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Commits the buffer as one transaction (execute_vfs_batch), one write or several: checked again whole, it
        raises VFSBatchRefused and stages nothing when any of them, or a held protected change, is refused. Only then
        are the held protected changes handed to the host's handler, in order (answers in `protected`)."""
        self._in_transaction, buffer, proposals, self._buffer, self._proposals = False, self._buffer, self._proposals, [], []
        refused = [r for check in _check(self.workspace_id, proposals) for r in check["refused"]] if exc_type is None and proposals else []
        if refused:  # the held proposals pass the door again, then the writes; only then do the proposals go out
            raise VFSBatchRefused(refused)
        if exc_type is None and buffer:
            execute_vfs_batch(self.workspace_id, [{**dict(data or {}), "action": (data or {}).get("action", "save"), "filepath": fp,
                                                   "content": content} for fp, content, data in buffer])
        for op in proposals if exc_type is None else []:
            body, code = _route_protected_mutation(op["action"], self.workspace_id, op["filepath"], dest_path=op.get("dest_path"),
                                                   content=op.get("content"), data={k: v for k, v in op.items() if k not in ("filepath", "content")})
            self.protected.append({**(body if isinstance(body, dict) else {"result": body}), "filepath": op["filepath"], "status_code": code})

    def walk(self, directory_path, exts=None):
        """Safely sweeps a directory within the workspace bounds, yielding strict workspace-relative file paths
        (akasa.vfs_router.walk_uris: nothing for a bare path, nothing in a different volume with its own driver)."""
        yield from walk_uris(directory_path, self.workspace_id, exts)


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