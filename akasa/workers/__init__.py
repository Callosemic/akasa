from pathlib import Path
import os
import time
import json
import uuid
import random
import contextvars
import inspect
import traceback
import threading
import typing
from typing import TypedDict, List, Dict, Any, Optional, Literal, Union
from concurrent.futures import ThreadPoolExecutor
from akasa.context import (
    execution_frame,
    get_current_origin,
    origin_class,
    require_origin,
    sniff_tenant_id,
    reclaim_process_memory,
    resolve_dag_wavefronts,
    CycleError,
)
from akasa.events import sse_bus
from akasa.hooks import hooks
from akasa.db import get_connection, apply_declarative_schema, evict_cached_connection, close_thread_connections, _REGISTERED_SCHEMAS
from akasa.process import (
    JobCancelledError,
    clear_job_cancelled,
    is_job_cancelled,
    mark_job_cancelled,
    reset as _reset_process_state,
    set_job_output_opener,
)
from akasa.state import get_all_workspace_ids, is_extension_enabled
from akasa.workers.job_leases import (drop_scheduled_row, finish_job_run, finish_scheduled_row, hold_job_run,
                                      end_job_run, job_baggage, join_job_run, pause_scheduled_row, requeue_started_rows,
                                      resume_scheduled_row, run_deadline_seconds, run_ends_if_not_written,
                                      start_scheduled_row, unstart_scheduled_row, write_scheduled_row, RUN_KEY)
from akasa.workers.job_tracking import reset as _reset_job_tracking, track_job, untrack_job, wait_for_jobs
from akasa.workers.scratch import (
    open_job_output,
    register_ephemeral_artifact,
    sweep_ephemeral_artifacts as _sweep_ephemeral_artifacts_impl,
)

set_job_output_opener(open_job_output)

class ChainStepSchema(TypedDict, total=False):
    id: str
    ext_name: str
    worker_name: str
    anchor: Literal["source", "body", "sink"]
    order: int
    depends_on: List[str]
class ChainStepArtifact(TypedDict, total=False):
    step_id: str
    ext_name: str
    state_deltas: Optional[Dict[str, Any]]
    next_job_id: Optional[str]
    next_kwargs: Optional[Dict[str, Any]]
def _prepare_anchored_dag_steps(steps: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Normalizes source/body/sink boundary anchors and prunes unknown dependency references."""
    if not steps:
        return []
    prepared = [dict(s) for s in steps if isinstance(s, dict) and s.get("id")]
    all_ids = {s["id"] for s in prepared}
    source_ids = {s["id"] for s in prepared if s.get("anchor") == "source"}
    non_sink_ids = {s["id"] for s in prepared if s.get("anchor") != "sink" and not s.get("terminal")}

    for s in prepared:
        sid = s["id"]
        is_sink = s.get("anchor") == "sink" or s.get("terminal")
        is_source = s.get("anchor") == "source"
        existing_deps = {d for d in (s.get("depends_on") or []) if d in all_ids and d != sid}
        if is_sink:
            existing_deps |= (non_sink_ids - {sid})
        elif not is_source and source_ids:
            existing_deps |= (source_ids - {sid})
        s["depends_on"] = sorted(existing_deps)

    return prepared


def resolve_dag_chain(ctx, hook_name: str) -> List[Dict[str, Any]]:
    """
    Generic Akasa DAG Orchestrator.
    Collects step definitions from a registration hook, resolves boundary anchors
    ("source", "body", "sink"), and delegates topological wavefront sorting to
    Ring 0 resolve_dag_wavefronts (graphlib.TopologicalSorter).
    """
    raw_steps = []
    for res in ctx.emit(hook_name):
        if res:
            raw_steps.extend(res)

    steps = _prepare_anchored_dag_steps(raw_steps)
    if not steps:
        return []

    try:
        wavefronts = resolve_dag_wavefronts(steps, id_key="id", parents_key="depends_on", order_key="order")
        return [step for wave in wavefronts for step in wave]
    except (CycleError, ValueError) as e:
        print(f"⚠️ Circular or invalid dependency detected in DAG [{hook_name}]: {e}. Falling back to priority order.")
        steps.sort(key=lambda x: (x.get("order", 50), x["id"]))
        return steps


_executor = None
_interactive_executor = None
_io_executor = None
_io_pool_local = threading.local()
_metronome_thread = None
_shutdown_event = threading.Event()
_metronome_wakeup = threading.Condition()
_dag_coordinators: Dict[str, Dict[str, Any]] = {}
_dag_lock = threading.Lock()
_callbacks = {}
_callback_specs: Dict[str, Dict[str, Any]] = {}
_ENVELOPE_KEYS = frozenset({
    "_workspace_id",
    "_origin",
    "_baggage",
    "_chain",
    "_dag_root_id",
    "_dag_step_id",
    "root_job_id",
    "chain_history",
    "chain_state",
})


def _check_type_match(val: Any, expected_type: Any) -> bool:
    """Recursively validates a runtime value against a Python type annotation, guarding bool vs int."""
    if expected_type is Any or expected_type is inspect.Parameter.empty:
        return True
    if expected_type is None or expected_type is type(None):
        return val is None

    origin = typing.get_origin(expected_type)
    args = typing.get_args(expected_type)

    if origin is Union:
        return any(_check_type_match(val, arg) for arg in args)

    if origin is Literal:
        return any(val == arg and type(val) is type(arg) for arg in args)

    if expected_type is bool:
        return isinstance(val, bool)

    if expected_type is int:
        return isinstance(val, int) and not isinstance(val, bool)

    if expected_type is float:
        return isinstance(val, (int, float)) and not isinstance(val, bool)

    if expected_type in (str, bytes):
        return isinstance(val, expected_type)

    if origin in (list, List) or expected_type in (list, List):
        if not isinstance(val, list):
            return False
        if args:
            return all(_check_type_match(item, args[0]) for item in val)
        return True
    if origin in (set, tuple) or expected_type in (set, tuple):
        if not isinstance(val, (list, tuple, set)):
            return False
        if args:
            if len(args) == 2 and args[1] is Ellipsis:
                return all(_check_type_match(item, args[0]) for item in val)
            if origin is tuple and Ellipsis not in args:
                val_seq = list(val)
                if len(val_seq) != len(args):
                    return False
                return all(_check_type_match(item, arg_t) for item, arg_t in zip(val_seq, args))
            if len(args) == 1:
                return all(_check_type_match(item, args[0]) for item in val)
        return True

    if origin in (dict, Dict) or expected_type in (dict, Dict):
        if not isinstance(val, dict):
            return False
        if len(args) == 2:
            k_type, v_type = args
            return all(_check_type_match(k, k_type) and _check_type_match(v, v_type) for k, v in val.items())
        return True

    if isinstance(expected_type, type):
        if hasattr(expected_type, "__annotations__") and issubclass(expected_type, dict):
            return isinstance(val, dict)
        return isinstance(val, expected_type)

    return True


def _format_type_name(tp: Any) -> str:
    origin = typing.get_origin(tp)
    if origin is not None:
        return str(tp).replace("typing.", "")
    return getattr(tp, "__name__", str(tp))


def validate_worker_kwargs(ext_name: str, callback_name: str, kwargs: Dict[str, Any], allow_extra: bool = False) -> None:
    """
    Synchronously validates worker keyword arguments against the registered function signature
    and type annotations, and verifies strict JSON serializability.
    """
    clean_kwargs = {k: v for k, v in (kwargs or {}).items() if k not in _ENVELOPE_KEYS}
    try:
        json.dumps(clean_kwargs)
    except TypeError as e:
        raise TypeError(
            f"Worker '{ext_name}:{callback_name}' arguments must be strictly JSON-serializable: {e}"
        ) from e

    key = f"{ext_name}:{callback_name}"
    spec = _callback_specs.get(key)
    if not spec:
        return

    params = spec["params"]
    hints = spec["hints"]
    has_var_kw = spec["has_var_kw"]

    if not allow_extra and not has_var_kw:
        unknown = [k for k in clean_kwargs if k not in params]
        if unknown:
            raise TypeError(
                f"Worker '{key}' got unexpected keyword argument(s): {', '.join( sorted(unknown) )}"
            )

    for arg_name, arg_val in clean_kwargs.items():
        if arg_name in hints:
            expected = hints[arg_name]
            if not _check_type_match(arg_val, expected):
                raise TypeError(
                    f"Worker '{key}' parameter '{arg_name}' expected {_format_type_name(expected)}, "
                    f"got {type(arg_val).__name__}"
                )


def validate_dag_chain_kwargs(steps: List[Dict[str, Any]], kwargs: Dict[str, Any]) -> None:
    """Validates shared pipeline kwargs across all steps in a DAG chain."""
    clean_kwargs = {k: v for k, v in (kwargs or {}).items() if k not in _ENVELOPE_KEYS}
    try:
        json.dumps(clean_kwargs)
    except TypeError as e:
        raise TypeError(f"DAG chain arguments must be strictly JSON-serializable: {e}") from e

    if not steps:
        return

    accepted_union = set()
    any_has_var_kw = False
    has_registered_specs = False

    for s in steps:
        ext_name = s.get("ext_name", "")
        worker_name = s.get("worker_name", "")
        validate_worker_kwargs(ext_name, worker_name, clean_kwargs, allow_extra=True)
        spec = _callback_specs.get(f"{ext_name}:{worker_name}")
        if spec:
            has_registered_specs = True
            accepted_union.update(spec["params"].keys())
            if spec["has_var_kw"]:
                any_has_var_kw = True
        else:
            any_has_var_kw = True

    if has_registered_specs and not any_has_var_kw:
        unknown = [k for k in clean_kwargs if k not in accepted_union]
        if unknown:
            raise TypeError(
                f"DAG chain got unexpected keyword argument(s) not accepted by any step: {', '.join(sorted(unknown))}"
            )


def start_dag_chain(steps: List[Dict[str, Any]], workspace_id: str, on_complete_hook: Optional[str] = None, job_category: str = "system_background", **kwargs) -> Optional[str]:
    """
    Parallel-capable DAG Chain Coordinator.
    Dispatches all root steps concurrently and fans out/in automatically as prerequisites complete.
    """
    if not steps:
        return None

    validate_dag_chain_kwargs(steps, kwargs)

    step_map = {}
    for idx, s in enumerate(steps):
        sid = s.get("id") or f"{s['ext_name']}:{s['worker_name']}:{idx}"
        step_copy = dict(s)
        step_copy["id"] = sid
        step_map[sid] = step_copy

    all_ids = set(step_map.keys())
    deps_map = {}
    for sid, s in step_map.items():
        raw_deps = s.get("depends_on") or []
        valid_deps = {d for d in raw_deps if d in all_ids}
        deps_map[sid] = valid_deps

    # If no explicit depends_on metadata is provided, fall back to sequential order
    if all(len(d) == 0 for d in deps_map.values()) and len(steps) > 1:
        ordered_ids = [s.get("id") or f"{s['ext_name']}:{s['worker_name']}:{i}" for i, s in enumerate(steps)]
        for i in range(1, len(ordered_ids)):
            deps_map[ordered_ids[i]] = {ordered_ids[i - 1]}

    root_job_id = f"chn_{uuid.uuid4().hex[:8]}"
    ready_ids = [sid for sid, d in deps_map.items() if not d]
    if not ready_ids:
        ready_ids = [next(iter(step_map.keys()))]
    pending_ids = set(all_ids) - set(ready_ids)

    ready_job_ids = {
        sid: (root_job_id if idx == 0 else f"{step_map[sid]['ext_name'][:3].lower()}_{uuid.uuid4().hex[:8]}")
        for idx, sid in enumerate(ready_ids)
    }

    base_kwargs = {k: v for k, v in kwargs.items() if k not in ('_chain', '_dag_root_id', '_dag_step_id')}
    with _dag_lock:
        _dag_coordinators[root_job_id] = {
            "workspace_id": workspace_id,
            "created_at": time.time(),
            "step_map": step_map,
            "deps_map": deps_map,
            "pending": pending_ids,
            "in_flight": set(ready_ids),
            "in_flight_jobs": dict(ready_job_ids),
            "completed": set(),
            "failed": False,
            "on_complete_hook": on_complete_hook,
            "job_category": job_category,
            "kwargs": base_kwargs,
            "history": [],
            "chain_state": dict(kwargs.get("chain_state", {}))
        }
    first_dispatched_id = None
    for sid in ready_ids:
        step = step_map[sid]
        jid = ready_job_ids[sid]
        if first_dispatched_id is None:
            first_dispatched_id = jid
        step_kwargs = dict(base_kwargs)
        step_kwargs["_dag_root_id"] = root_job_id
        step_kwargs["_dag_step_id"] = sid
        step_kwargs["root_job_id"] = root_job_id
        step_kwargs["chain_history"] = []
        step_kwargs["chain_state"] = dict(kwargs.get("chain_state", {}))
        args_json = json.dumps(step_kwargs)
        submit_immediate_job(jid, step["ext_name"], step["worker_name"], args_json, workspace_id=workspace_id, coalesce=False, job_category=job_category)

    return first_dispatched_id
def run_parallel(fn, items, max_workers: int = 4) -> list:
    """
    Executes `fn(item)` across `items` using the shared bounded Akasa I/O ThreadPoolExecutor
    and deterministically closes thread-local SQLite connections on each worker thread.
    Automatically executes inline if invoked reentrantly from within an active Akasa-IO worker
    to prevent thread pool starvation and deadlocks.
    """
    global _io_executor
    items_list = list(items or [])
    if not items_list:
        return []
    if (
        len(items_list) == 1
        or getattr(_io_pool_local, "in_pool", False)
        or threading.current_thread().name.startswith("Akasa-IO")
    ):
        return [fn(item) for item in items_list]
    if _io_executor is None:
        _io_executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="Akasa-IO")

    def _safe_worker(item):
        _io_pool_local.in_pool = True
        try:
            return fn(item)
        finally:
            _io_pool_local.in_pool = False
            close_thread_connections()

    futures = [
        _io_executor.submit(contextvars.copy_context().run, _safe_worker, item)
        for item in items_list
    ]
    return [f.result() for f in futures]


def _merge_state_deltas(target_state: Dict[str, Any], deltas: Dict[str, Any]) -> None:
    """Merges step state_deltas into the shared pipeline chain_state dictionary."""
    if not deltas or not isinstance(deltas, dict):
        return
    for k, v in deltas.items():
        if isinstance(v, list):
            existing = target_state.get(k, [])
            target_state[k] = list(dict.fromkeys(existing + v)) if isinstance(existing, list) else v
        elif isinstance(v, dict):
            existing = target_state.get(k, {})
            if isinstance(existing, dict):
                existing.update(v)
                target_state[k] = existing
            else:
                target_state[k] = v
        else:
            target_state[k] = v
def register_callback(ext_name, callback_name, func, raw_func=None):
    """Extensions register their background functions here to be triggered by the Metronome."""
    key = f"{ext_name}:{callback_name}"
    _callbacks[key] = func
    target = raw_func or inspect.unwrap(func)
    try:
        sig = inspect.signature(target)
        params = {}
        has_var_kw = False
        for idx, (p_name, p_obj) in enumerate(sig.parameters.items()):
            if idx == 0 and p_name == "ctx":
                continue
            if p_obj.kind == inspect.Parameter.VAR_KEYWORD:
                has_var_kw = True
            elif p_obj.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY):
                params[p_name] = p_obj
        try:
            hints = typing.get_type_hints(target)
        except Exception:
            hints = getattr(target, "__annotations__", {}) or {}
        _callback_specs[key] = {
            "params": params,
            "hints": {k: v for k, v in hints.items() if k != "return" and k != "ctx"},
            "has_var_kw": has_var_kw,
            "raw_func": target,
        }
    except Exception:
        pass


# Deferred work (recurring, delayed, or resumed after a restart) holds no one's authority: it runs as 'scheduled'.
SCHEDULED_ORIGIN = "scheduled"


def _prepare_job_payload(args_json, workspace_id, deferred=False):
    if not workspace_id:
        workspace_id = sniff_tenant_id()
    workspace_id = workspace_id or "default"
    _init_worker_schema(workspace_id)
    conn = get_connection("workers", workspace_id=workspace_id)
    now = time.time()
    if args_json is None or (isinstance(args_json, str) and not args_json.strip()):
        args_payload = {}
    else:
        args_payload = dict(args_json) if isinstance(args_json, dict) else json.loads(args_json) if isinstance(args_json, str) else args_json
    if not isinstance(args_payload, dict):
        raise ValueError(f"A job's arguments must be a JSON object, not {type(args_payload).__name__}.")
    args_payload.setdefault("_workspace_id", workspace_id)
    # An immediate job keeps the origin and baggage of whoever submitted it; a caller's own are always discarded.
    args_payload = {k: v for k, v in args_payload.items() if k not in ("_origin", "_baggage", RUN_KEY)}
    job_origin = SCHEDULED_ORIGIN if deferred else require_origin("submit a job")
    if job_origin:
        args_payload["_origin"] = job_origin
    submitter_baggage = job_baggage(deferred)
    if submitter_baggage:
        args_payload["_baggage"] = submitter_baggage
    serialized_json = json.dumps(args_payload)
    return workspace_id, conn, now, serialized_json
def submit_job(job_id, ext_name, callback_name, interval_ms, args_json="{}", jitter_ms=0, workspace_id=None, run_deadline=None):
    """
    Schedules a recurring background task in the SQLite Ledger.

    Note: `interval_ms` must be > 0 for recurring tasks. If `interval_ms == 0`, 
    the job is treated as a one-shot task and will be deleted after its first execution.
    For clarity, prefer `submit_one_shot_job()` when scheduling one-time delayed tasks.
    """
    if _shutdown_event.is_set():
        return False
    deferred = True if interval_ms and interval_ms > 0 else "once"  # a one-shot holds its submitter's leases (ADR 0020)
    deadline = run_deadline_seconds(run_deadline)
    workspace_id, conn, now, args_json = _prepare_job_payload(args_json, workspace_id, deferred=deferred)
    write_scheduled_row(conn, workspace_id, job_id, ext_name, callback_name, interval_ms=interval_ms, jitter_ms=jitter_ms,
                        next_run_at=now, args_json=args_json, deadline=deadline, one_shot=deferred == "once")
    with _metronome_wakeup:
        _metronome_wakeup.notify_all()


def submit_one_shot_job(job_id, ext_name, callback_name, delay_ms, args_json="{}", workspace_id=None, run_deadline=None):
    """
    Schedules a one-time delayed task.
    The task will execute once when `delay_ms` elapses and will be automatically deleted from the ledger.
    """
    if _shutdown_event.is_set():
        return False

    deadline = run_deadline_seconds(run_deadline)
    next_run = time.time() + (delay_ms / 1000.0)
    workspace_id, conn, _, args_json = _prepare_job_payload(args_json, workspace_id, deferred="once")
    write_scheduled_row(conn, workspace_id, job_id, ext_name, callback_name, interval_ms=0, jitter_ms=0, next_run_at=next_run,
                        args_json=args_json, deadline=deadline, one_shot=True, delay=delay_ms / 1000.0)
    with _metronome_wakeup:
        _metronome_wakeup.notify_all()
def cancel_job(job_id, workspace_id=None):
    """Cancels and removes a scheduled background job from the Metronome ledger."""
    if not workspace_id:
        workspace_id = sniff_tenant_id()
    workspace_id = workspace_id or "default"
    conn = get_connection("workers", workspace_id=workspace_id)
    drop_scheduled_row(conn, job_id)  # with the run waiting in it, as the row names it (ADR 0020)

def cancel_immediate_job(job_id, workspace_id=None) -> bool:
    """Cancels a pending or processing immediate job; kills process tree only for processing jobs."""
    if not job_id:
        return False
    wid = workspace_id or sniff_tenant_id() or "default"
    conn = get_connection("workers", workspace_id=wid)
    row = conn.execute("SELECT status FROM immediate_jobs WHERE id=?", (job_id,)).fetchone()
    if not row or row["status"] not in ("pending", "processing"):
        return False
    prev_status = row["status"]
    cur = conn.execute(
        "UPDATE immediate_jobs SET status='cancelled', status_message='Cancelled.', updated_at=? WHERE id=? AND status IN ('pending', 'processing')",
        (time.time(), job_id),
    )
    conn.commit()
    if cur.rowcount == 0:
        return False
    if prev_status == "processing":
        mark_job_cancelled(job_id)
    return True

def pause_job(job_id, workspace_id=None):
    """Freezes a scheduled job in the Metronome ledger without deleting its record."""
    if not workspace_id:
        workspace_id = sniff_tenant_id()
    workspace_id = workspace_id or "default"

    conn = get_connection("workers", workspace_id=workspace_id)
    return pause_scheduled_row(conn, job_id)  # a paused one-shot may never run, so it holds nothing (ADR 0020)

def resume_job(job_id, workspace_id=None, reset_timer=True):
    """Restores a paused job to pending status, optionally recalculating next_run_at."""
    if not workspace_id:
        workspace_id = sniff_tenant_id()
    workspace_id = workspace_id or "default"

    return resume_scheduled_row(get_connection("workers", workspace_id=workspace_id), job_id, time.time(), reset_timer)
def _coalescing_class(origin):
    """The origins whose jobs may join each other: an origin class, with 'public' kept apart from other machines."""
    return "public" if origin == "public" else origin_class(origin)


def submit_immediate_job(job_id, ext_name, callback_name, args_json="{}", workspace_id=None, coalesce=False, job_category="system_background", run_deadline=None):
    """Drops a task directly into the active ThreadPoolExecutor and logs its lifecycle for UI polling."""
    if _shutdown_event.is_set():
        return False
    if _executor is None or _interactive_executor is None:
        start_workers()
    deadline = run_deadline_seconds(run_deadline)
    workspace_id, conn, now, args_json = _prepare_job_payload(args_json, workspace_id)
    if coalesce == "args":
        existing = conn.execute(
            "SELECT id FROM immediate_jobs WHERE ext_name=? AND callback_name=? AND status IN ('pending', 'processing') AND args_json=?",
            (ext_name, callback_name, args_json)
        ).fetchone()
        if existing:
            return existing['id']
    elif coalesce:
        # Coalescing by name joins only a job started by the same class of origin: a machine never joins a person's
        # job, and a read-only 'public' request never joins a machine that writes.
        submitter_class = _coalescing_class(json.loads(args_json).get("_origin"))
        for existing in conn.execute(
            "SELECT id, args_json, created_at FROM immediate_jobs WHERE ext_name=? AND callback_name=? AND status IN ('pending', 'processing')",
            (ext_name, callback_name)
        ).fetchall():
            try:
                existing_origin = json.loads(existing["args_json"] or "{}").get("_origin")
            except Exception:
                existing_origin = None
            if _coalescing_class(existing_origin) == submitter_class:
                join_job_run(existing['id'], existing['created_at'])  # its leases hold that job's run
                return existing['id']
    # Seed the initial artifact with chain context so the UI knows its place in the pipeline
    initial_artifact = {}
    is_dag_or_chain = False
    try:
        parsed_args = json.loads(args_json)
        if isinstance(parsed_args, dict):
            if '_dag_root_id' in parsed_args or '_chain' in parsed_args:
                is_dag_or_chain = True
            if 'chain_history' in parsed_args:
                initial_artifact['chain_history'] = parsed_args['chain_history']
            if 'root_job_id' in parsed_args:
                initial_artifact['root_job_id'] = parsed_args['root_job_id']
    except Exception:
        pass
    run = hold_job_run(workspace_id, job_id, deadline, created_at=now)  # before its row: a join finds it (ADR 0020)
    with run_ends_if_not_written(run):
        conn.execute("""
            INSERT OR REPLACE INTO immediate_jobs (id, ext_name, callback_name, status, status_message, artifact_json, created_at, updated_at, args_json, job_category)
            VALUES (?, ?, ?, 'processing', 'Initializing...', ?, ?, ?, ?, ?)
        """, (job_id, ext_name, callback_name, json.dumps(initial_artifact), now, now, args_json, job_category))
        conn.commit()
    track_job(workspace_id, job_id)
    if not _shutdown_event.is_set():
        target_pool = _interactive_executor if (not is_dag_or_chain and job_category == "ui_blocking") else _executor
        try:
            target_pool.submit(_execute_immediate_job, job_id, ext_name, callback_name, args_json, workspace_id
                               ).add_done_callback(lambda _done: finish_job_run(workspace_id, job_id, run))  # however it ends
        except RuntimeError as e:
            finish_job_run(workspace_id, job_id, run)
            if "shutdown" not in str(e).lower():
                raise
    else:
        finish_job_run(workspace_id, job_id, run)
    return job_id
def update_immediate_job_meta(job_id, meta_dict, workspace_id="default"):
    """Helper for workers to safely update discrete metrics without altering stream status."""
    conn = get_connection("workers", workspace_id=workspace_id)
    conn.execute("UPDATE immediate_jobs SET meta_json=? WHERE id=?", (json.dumps(meta_dict), job_id))
    conn.commit()

def update_immediate_job_status(job_id, status, message=None, artifact=None, workspace_id="default"):
    """Helper for workers to update their streaming status."""
    conn = get_connection("workers", workspace_id=workspace_id)
    now = time.time()

    updates = ["updated_at=?"]
    params = [now]

    if status is not None:
        updates.append("status=?")
        params.append(status)
    if message is not None:
        updates.append("status_message=?")
        params.append(message)
    if artifact is not None:
        updates.append("artifact_json=?")
        params.append(json.dumps(artifact))

    params.append(job_id)
    query = f"UPDATE immediate_jobs SET {', '.join(updates)} WHERE id=?"
    conn.execute(query, tuple(params))
    try:
        if artifact is not None:
            job_row = conn.execute("SELECT ext_name, job_category FROM immediate_jobs WHERE id=?", (job_id,)).fetchone()
        else:
            job_row = conn.execute("SELECT ext_name, artifact_json, job_category FROM immediate_jobs WHERE id=?", (job_id,)).fetchone()
            if job_row and job_row['artifact_json']:
                try:
                    artifact = json.loads(job_row['artifact_json'])
                except Exception:
                    artifact = {}
        ext_name = job_row['ext_name'] if job_row else ''
        job_category = job_row['job_category'] if job_row and 'job_category' in job_row.keys() else 'system_background'
    except Exception:
        ext_name = ''
        job_category = 'system_background'

    conn.commit()
    try:
        pipeline_state = get_active_pipeline_modules(workspace_id=workspace_id)

        sse_bus.emit_sse('job_progress', {
            "id": job_id,
            "job_id": job_id,
            "ext_name": ext_name,
            "job_category": job_category,
            "status": status,
            "message": message,
            "artifact": artifact or {},
            "workspace_id": workspace_id,
            "active_modules": pipeline_state.get("active_modules", []),
            "pending_modules": pipeline_state.get("pending_modules", [])
        })
    except Exception:
        pass

def _execute_immediate_job(job_id, ext_name, callback_name, args_json, target_ws):
    """Executes an immediate job and manages its lifecycle in the ledger."""
    func = _callbacks.get(f"{ext_name}:{callback_name}")
    kwargs = {}
    job_origin = SCHEDULED_ORIGIN  # a row stored before jobs carried an origin: a machine, never a person
    job_baggage = None
    if args_json:
        try:
            parsed = args_json if isinstance(args_json, dict) else json.loads(args_json)
            if isinstance(parsed, dict):
                kwargs = parsed
                if "_workspace_id" in kwargs:
                    target_ws = kwargs.pop("_workspace_id")
                job_origin = str(kwargs.pop("_origin", None) or "").strip() or SCHEDULED_ORIGIN
                job_baggage = kwargs.pop("_baggage", None)
        except Exception as e:
            print(f"⚠️ [Worker] Failed to parse args_json for {job_id}: {e}")
    root_job_id = kwargs.get('root_job_id') or job_id
    history = list(kwargs.get('chain_history', []))
    chain_data = kwargs.pop('_chain', None)
    dag_root_id = kwargs.pop('_dag_root_id', None)
    dag_step_id = kwargs.pop('_dag_step_id', None)
    chain_state = dict(kwargs.get('chain_state', {}))
    step_error = None
    step_msg = None
    step_artifact = {}

    pre_row = get_connection("workers", workspace_id=target_ws).execute(
        "SELECT status FROM immediate_jobs WHERE id=?", (job_id,)
    ).fetchone()
    was_cancelled = bool(is_job_cancelled(job_id) or (pre_row and pre_row["status"] == "cancelled"))
    if was_cancelled:
        step_msg = "Cancelled."
    elif not is_extension_enabled(ext_name, target_ws):
        step_error = f"Extension '{ext_name}' is disabled in workspace '{target_ws}'."
        print(f"⚠️ [Worker] {step_error}")
    elif func:
        try:
            sig = inspect.signature(func)
            if 'workspace_id' in sig.parameters:
                kwargs['workspace_id'] = target_ws
            if 'job_id' in sig.parameters:
                kwargs['job_id'] = job_id

            with execution_frame(workspace_id=target_ws, transport="WORKER", job_id=job_id, origin=job_origin, baggage=job_baggage):
                result = func(**kwargs)
            if isinstance(result, str):
                step_msg = result
            elif isinstance(result, dict):
                step_msg = result.get('message')
                step_artifact = result.get('artifact', {})
                if 'next_kwargs' in result:
                    kwargs.update(result['next_kwargs'])
        except JobCancelledError:
            was_cancelled = True
            step_msg = "Cancelled."
        except Exception as e:
            err_trace = traceback.format_exc()
            print(f"❌ [Worker] Immediate Job {job_id} failed on workspace [{target_ws}]:\n{err_trace}")
            step_error = str(e)
            try:
                # args_json might not be valid JSON if it failed parsing
                safe_payload = args_json if (args_json and args_json.strip().startswith('{')) else json.dumps({"raw_args": str(args_json)})
                hooks.emit_system_error(source=f"Worker:{ext_name}:{callback_name}", error_type=type(e).__name__, message=str(e), traceback=err_trace, payload=safe_payload, workspace_id=target_ws)
            except Exception: pass
    else:
        step_error = f"Callback {ext_name}:{callback_name} not found."
        print(f"❌ [Worker] {step_error}")

    history.append({
        "ext_name": ext_name,
        "job_id": job_id,
        "status": "failed" if step_error else "completed",
        "message": step_error or step_msg or "Step complete."
    })
    # The next steps and the completion hook run for whoever started the chain: they keep the job's origin.
    with execution_frame(workspace_id=target_ws, transport="WORKER", job_id=job_id, origin=job_origin, baggage=job_baggage):
        # --- STEP CHAINING LOGIC (ADR 0037 & Parallel DAG Fan-Out/Fan-In) ---
        next_job_id = None
        if dag_root_id and dag_step_id:
            to_dispatch = []
            should_fire_complete = False
            complete_hook = None
            job_cat = 'system_background'
            with _dag_lock:
                coord = _dag_coordinators.get(dag_root_id)
                if coord:
                    coord["in_flight"].discard(dag_step_id)
                    coord.get("in_flight_jobs", {}).pop(dag_step_id, None)
                    coord["history"].append({
                        "ext_name": ext_name,
                        "job_id": job_id,
                        "status": "failed" if step_error else "completed",
                        "message": step_error or step_msg or "Step complete."
                    })
                    history = list(coord["history"])
                    job_cat = coord.get("job_category", "system_background")
                    if step_error:
                        coord["failed"] = True
                        coord["error_message"] = step_error
                        coord["pending"].clear()
                    elif coord.get("failed"):
                        coord["pending"].clear()
                    else:
                        coord["completed"].add(dag_step_id)
                        if step_artifact and 'state_deltas' in step_artifact:
                            _merge_state_deltas(coord["chain_state"], step_artifact['state_deltas'])

                        for k, v in kwargs.items():
                            if k not in ('job_id', 'workspace_id', 'root_job_id', 'chain_history', 'chain_state'):
                                coord["kwargs"][k] = v

                        newly_ready = [
                            pid for pid in list(coord["pending"])
                            if coord["deps_map"].get(pid, set()).issubset(coord["completed"])
                        ]
                        for pid in newly_ready:
                            coord["pending"].remove(pid)
                            coord["in_flight"].add(pid)
                            step_def = coord["step_map"][pid]
                            jid = f"{step_def['ext_name'][:3].lower()}_{uuid.uuid4().hex[:8]}"
                            coord.setdefault("in_flight_jobs", {})[pid] = jid
                            step_kw = dict(coord["kwargs"])
                            step_kw["_dag_root_id"] = dag_root_id
                            step_kw["_dag_step_id"] = pid
                            step_kw["root_job_id"] = dag_root_id
                            step_kw["chain_history"] = list(coord["history"])
                            step_kw["chain_state"] = dict(coord["chain_state"])
                            to_dispatch.append((jid, step_def, step_kw))
                    if to_dispatch:
                        next_job_id = to_dispatch[0][0]
                    elif coord["in_flight"]:
                        # Sibling branch is still running; hand baton to the active sibling job ID
                        active_sibling_ids = list(coord.get("in_flight_jobs", {}).values())
                        next_job_id = active_sibling_ids[0] if active_sibling_ids else dag_root_id
                    else:
                        if not coord["failed"] and coord.get("on_complete_hook"):
                            should_fire_complete = True
                            complete_hook = coord["on_complete_hook"]
                        _dag_coordinators.pop(dag_root_id, None)

            for jid, step_def, step_kw in to_dispatch:
                validate_worker_kwargs(step_def['ext_name'], step_def['worker_name'], step_kw, allow_extra=True)
                next_args_json = json.dumps(step_kw)
                submit_immediate_job(jid, step_def['ext_name'], step_def['worker_name'], next_args_json, workspace_id=target_ws, job_category=job_cat)
                hooks.emit_background('job_baton_passed', workspace_id=target_ws, root_job_id=dag_root_id, previous_job_id=job_id, next_job_id=jid, ext_name=step_def['ext_name'])
            if should_fire_complete and complete_hook:
                hooks.emit_background(complete_hook, workspace_id=target_ws)
                reclaim_process_memory()

        elif chain_data and chain_data.get('steps') and not step_error:
            next_step = chain_data['steps'][0]
            remaining_steps = chain_data['steps'][1:]

            next_chain = {
                "steps": remaining_steps,
                "on_complete_hook": chain_data.get('on_complete_hook')
            }
            # Generic State Reducer: Accumulates and merges pipeline states automatically
            if step_artifact and 'state_deltas' in step_artifact:
                _merge_state_deltas(chain_state, step_artifact['state_deltas'])

            next_kwargs = {k: v for k, v in kwargs.items() if k not in ('job_id', 'workspace_id', 'root_job_id', 'chain_history', 'chain_state')}
            next_kwargs['_chain'] = next_chain
            next_kwargs['root_job_id'] = root_job_id
            next_kwargs['chain_history'] = history
            next_kwargs['chain_state'] = chain_state
            validate_worker_kwargs(next_step['ext_name'], next_step['worker_name'], next_kwargs, allow_extra=True)
            next_args_json = json.dumps(next_kwargs)
            prefix = next_step['ext_name'][:3].lower()
            next_job_id = f"{prefix}_{uuid.uuid4().hex[:8]}"

            # Inherit job category from parent
            try:
                curr_row = get_connection("workers", workspace_id=target_ws).execute("SELECT job_category FROM immediate_jobs WHERE id=?", (job_id,)).fetchone()
                job_cat = curr_row['job_category'] if curr_row and 'job_category' in curr_row.keys() else 'system_background'
            except Exception:
                job_cat = 'system_background'

            submit_immediate_job(next_job_id, next_step['ext_name'], next_step['worker_name'], next_args_json, workspace_id=target_ws, job_category=job_cat)

            hooks.emit_background('job_baton_passed', workspace_id=target_ws, root_job_id=root_job_id, previous_job_id=job_id, next_job_id=next_job_id, ext_name=next_step['ext_name'])
        elif chain_data and chain_data.get('on_complete_hook') and not step_error:
            hooks.emit_background(chain_data['on_complete_hook'], workspace_id=target_ws)
            reclaim_process_memory()
    # Final completion/failure evaluation for current step
    conn = get_connection("workers", workspace_id=target_ws)
    current = conn.execute("SELECT status, artifact_json, status_message FROM immediate_jobs WHERE id=?", (job_id,)).fetchone()
    if current:
        artifact = json.loads(current['artifact_json']) if current['artifact_json'] else {}
        # Mandatory Envelope Normalization: ChainStepArtifact Contract
        normalized_artifact = {
            "step_id": callback_name,
            "ext_name": ext_name,
            "state_deltas": step_artifact.get("state_deltas", {}) if step_artifact else {}
        }

        artifact.update(normalized_artifact)
        if step_artifact:
            for k, v in step_artifact.items():
                if k not in normalized_artifact:
                    artifact[k] = v
        artifact['root_job_id'] = root_job_id
        artifact['chain_history'] = history
        if next_job_id:
            artifact['next_job_id'] = next_job_id
        msg = step_msg or current['status_message']
        if was_cancelled or is_job_cancelled(job_id) or current['status'] == 'cancelled':
            update_immediate_job_status(job_id, 'cancelled', msg or 'Cancelled.', artifact, target_ws)
        elif step_error:
            update_immediate_job_status(job_id, 'failed', f"Error: {step_error}", artifact, target_ws)
        else:
            update_immediate_job_status(job_id, 'completed', msg, artifact, target_ws)
    clear_job_cancelled(job_id)
    untrack_job(target_ws, job_id)
    close_thread_connections()
def sweep_ephemeral_artifacts(workspace_id="default"):
    """Sweeps and deletes expired temporary files/directories and old immediate jobs."""
    _sweep_ephemeral_artifacts_impl(workspace_id=workspace_id, dag_coordinators=_dag_coordinators, dag_lock=_dag_lock)

register_callback("workers", "sweep_ephemeral_artifacts", sweep_ephemeral_artifacts)

def _started_row(next_run_at, args_json):
    """The row a run started, as the metronome read it (None when not known: every running row of its id matches)."""
    return (next_run_at, args_json) if next_run_at is not None and (args_json is None or isinstance(args_json, str)) else None
def _settle_started_row(job_id, source, outcome, ledger_ws, run_id, started, token, interval_ms=0, jitter_ms=0):
    """Settles the row a run started, in the ledger it was started from: it waits for its next run, or is deleted with no
    interval. Only the row this run started: one re-submitted, paused or started anew meanwhile is left to its own run.
    Even while the workers stop: a stop leaves the row to this run (ADR 0020). A settle that fails leaves the row marked
    running until a restart, so it is reported, saying whether the row was tried (Decisions 12-20 21:11)."""
    failed_how = "it failed before its row was tried"
    try:
        actual_interval = interval_ms
        if jitter_ms and jitter_ms > 0:
            actual_interval += random.randint(-jitter_ms, jitter_ms)
        conn = get_connection("workers", workspace_id=ledger_ws)
        failed_how = "tried twice"
        finish_scheduled_row(conn, job_id, run_id, next_run_at=time.time() + actual_interval / 1000.0 if interval_ms > 0 else None,
                             started=started, token=token)
    except Exception as e:
        try:
            hooks.emit_system_error(source=source, error_type="ScheduleNotSettled", message=f"Job '{job_id}' {outcome}, but its row couldn't be settled ({failed_how}): {e}. It stays marked running until a restart.", traceback=traceback.format_exc(), payload=json.dumps({"job_id": job_id}), workspace_id=ledger_ws)
        except Exception: pass
    close_thread_connections()
def _execute_job(job_id, ext_name, callback_name, interval_ms, jitter_ms, args_json, fallback_ws="default", run_id=None,
                 next_run_at=None, start=None):
    """Executes the mapped Python callback inside the ThreadPool ensuring contextual tenant forwarding."""
    func = _callbacks.get(f"{ext_name}:{callback_name}")
    target_ws = fallback_ws
    try:
        kwargs = args_json if isinstance(args_json, dict) else json.loads(args_json)
        if "_workspace_id" in kwargs:
            target_ws = kwargs.pop("_workspace_id")
    except Exception:
        kwargs = {}
    if isinstance(kwargs, dict):
        kwargs = {k: v for k, v in kwargs.items() if k not in ("_origin", RUN_KEY)}
    job_origin = SCHEDULED_ORIGIN  # whoever scheduled it, and whatever an older row stored
    job_baggage = kwargs.pop("_baggage", None) if isinstance(kwargs, dict) else None
    if not is_extension_enabled(ext_name, target_ws):
        print(f"⚠️ [Worker] Extension '{ext_name}' is disabled in workspace '{target_ws}'. Dropping recurring job '{job_id}'.")
        _settle_started_row(job_id, f"Cron:{ext_name}:{callback_name}", "was dropped (its extension is disabled)", fallback_ws,
                            run_id, _started_row(next_run_at, args_json), start)
        return
    outcome = "ran" if func else "was dropped (its callback isn't registered)"
    if func:
        try:
            sig = inspect.signature(func)
            if 'workspace_id' in sig.parameters:
                kwargs['workspace_id'] = target_ws
            if 'job_id' in sig.parameters and 'job_id' not in kwargs:
                kwargs['job_id'] = job_id
            with execution_frame(workspace_id=target_ws, transport="WORKER", job_id=job_id, origin=job_origin, baggage=job_baggage):
                func(**kwargs)
        except Exception as e:
            print(f"❌ [Worker] Job {job_id} failed on workspace context [{target_ws}]: {e}")
            try:
                safe_payload = args_json if (args_json and args_json.strip().startswith('{')) else json.dumps({"raw_args": str(args_json)})
                hooks.emit_system_error(source=f"Cron:{ext_name}:{callback_name}", error_type=type(e).__name__, message=str(e), traceback=traceback.format_exc(), payload=safe_payload, workspace_id=target_ws)
            except Exception: pass
    else:
        print(f"⚠️ [Worker] Callback '{ext_name}:{callback_name}' not found for job {job_id}. Suspending job.")
        interval_ms = 0 # Force job deletion

    _settle_started_row(job_id, f"Cron:{ext_name}:{callback_name}", outcome, fallback_ws, run_id, _started_row(next_run_at, args_json),
                        start, interval_ms, jitter_ms)
def _metronome_loop():
    """The unified Event Loop dispatcher supporting dynamic multi-tenancy with condition-variable sleep."""
    while not _shutdown_event.is_set():
        next_wake_delay = 5.0
        try:
            workspace_ids = get_all_workspace_ids()
            now = time.time()
            for ws_id in workspace_ids:
                if _shutdown_event.is_set():
                    break
                try:
                    # JIT initialization: instantly prep schemas for newly mounted workspaces
                    _init_worker_schema(ws_id)
                    conn = get_connection("workers", workspace_id=ws_id)
                    cursor = conn.execute("SELECT * FROM jobs WHERE status='pending' AND next_run_at <= ?", (now,))
                    ready_jobs = cursor.fetchall()
                    for row in ready_jobs:
                        executor = _executor
                        if _shutdown_event.is_set() or executor is None:
                            break
                        start, run = start_scheduled_row(conn, ws_id, row)  # only as read, with its run
                        if not start:
                            continue
                        jitter = row['jitter_ms'] if 'jitter_ms' in row.keys() else 0
                        try:
                            executor.submit(_execute_job, row['id'], row['ext_name'], row['callback_name'], row['interval_ms'], jitter, row['args_json'], ws_id,
                                            run, row['next_run_at'], start).add_done_callback(lambda _done, run=run: end_job_run(run))
                        except RuntimeError as sub_err:
                            shutdown = "shutdown" in str(sub_err).lower()
                            unstart_scheduled_row(conn, row['id'], run, requeue=shutdown, token=start)
                            if shutdown:
                                break
                            raise

                    next_row = conn.execute("SELECT MIN(next_run_at) as min_ts FROM jobs WHERE status='pending'").fetchone()
                    if next_row and next_row['min_ts'] is not None:
                        wait_sec = max(0.05, next_row['min_ts'] - time.time())
                        next_wake_delay = min(next_wake_delay, wait_sec)
                except Exception as e:
                    if _shutdown_event.is_set() or "cannot schedule new futures after shutdown" in str(e).lower():
                        break
                    try:
                        if "malformed" in str(e).lower() or "corrupt" in str(e).lower():
                            evict_cached_connection(ws_id, "workers")
                        hooks.emit_system_error(source="Metronome:InnerLoop", error_type=type(e).__name__, message=str(e), traceback=traceback.format_exc(), payload=json.dumps({"workspace": ws_id}), workspace_id=ws_id)
                    except Exception: pass
        except Exception as e:
            try:
                hooks.emit_system_error(source="Metronome:OuterLoop", error_type=type(e).__name__, message=str(e), traceback=traceback.format_exc(), payload=json.dumps({}), workspace_id="default")
            except Exception: pass

        with _metronome_wakeup:
            if not _shutdown_event.is_set():
                _metronome_wakeup.wait(timeout=next_wake_delay)

_INITIALIZED_WORKSPACES = set()
_SCHEMA_INIT_LOCK = threading.Lock()
def get_active_pipeline_modules(workspace_id=None) -> Dict[str, Any]:
    """
    Fast, single-query helper returning active_modules, pending_modules, and is_pipeline_active
    without scanning vfs_event_log or firing manifest signature hooks.
    """
    wid = workspace_id or sniff_tenant_id() or "default"
    now = time.time()
    conn = get_connection("workers", workspace_id=wid)
    cutoff_ts = now - 300.0
    active_job_rows = conn.execute(
        "SELECT ext_name, callback_name, args_json FROM immediate_jobs WHERE status IN ('pending', 'processing') AND job_category = 'ui_blocking' AND updated_at > ?",
        (cutoff_ts,)
    ).fetchall()

    active_modules_set = set()
    pending_modules_set = set()
    is_pipeline_active = False
    for r in active_job_rows:
        ext_name = r['ext_name']
        if ext_name:
            active_modules_set.add(ext_name)
        try:
            args = json.loads(r['args_json'] or "{}")
            if '_chain' in args or 'chain_history' in args or args.get('is_pipeline'):
                is_pipeline_active = True
            for step in args.get('_chain', {}).get('steps', []):
                if step.get('ext_name'):
                    pending_modules_set.add(step['ext_name'])
            dag_root = args.get('_dag_root_id')
            if dag_root:
                is_pipeline_active = True
                with _dag_lock:
                    coord = _dag_coordinators.get(dag_root)
                    if coord:
                        for pid in coord.get("pending", set()):
                            p_ext = coord["step_map"].get(pid, {}).get("ext_name")
                            if p_ext:
                                pending_modules_set.add(p_ext)
        except Exception:
            pass

    active_modules = list(active_modules_set)
    pending_modules = [m for m in pending_modules_set if m not in active_modules_set]
    return {
        "is_pipeline_active": is_pipeline_active,
        "active_modules": active_modules,
        "pending_modules": pending_modules
    }


def _quiesce_background_workers(join_timeout: float = 5.0) -> None:
    """
    Stops the metronome and both job pools, waiting for in-flight jobs, then re-arms lazy startup
    (the next submit_immediate_job() or system_boot restarts them). Without this, a metronome started
    in one sandbox keeps ticking after the daemon cwd changes and opens databases at the new location.
    """
    global _executor, _interactive_executor, _metronome_thread
    _shutdown_event.set()
    with _metronome_wakeup:
        _metronome_wakeup.notify_all()
    thread = _metronome_thread
    if thread is not None and thread.is_alive() and thread is not threading.current_thread():
        thread.join(timeout=join_timeout)
    for pool in (_executor, _interactive_executor):
        if pool is not None:
            pool.shutdown(wait=True, cancel_futures=True)
    _executor = None
    _interactive_executor = None
    _metronome_thread = None
    _shutdown_event.clear()


def reset() -> None:
    """Quiesces background workers, resets process cancellation state, and clears workspace schema watermarks."""
    _quiesce_background_workers()
    _reset_job_tracking()  # after the pools: a job they dropped untracks itself, and nothing waits on one that won't run
    _reset_process_state()
    with _SCHEMA_INIT_LOCK:
        _INITIALIZED_WORKSPACES.clear()
    with _dag_lock:
        _dag_coordinators.clear()


@hooks.on('workspace_shutdown')
def _evict_initialized_workspace(workspace_id=None, **kwargs):
    if workspace_id:
        with _SCHEMA_INIT_LOCK:
            _INITIALIZED_WORKSPACES.discard(workspace_id)
def _init_worker_schema(workspace_id="default"):
    global _INITIALIZED_WORKSPACES
    with _SCHEMA_INIT_LOCK:
        if workspace_id in _INITIALIZED_WORKSPACES:
            return

        if 'workers' in _REGISTERED_SCHEMAS:
            apply_declarative_schema('workers', _REGISTERED_SCHEMAS['workers'], workspace_id)

        conn = get_connection("workers", workspace_id=workspace_id)
        try:
            conn.execute("CREATE INDEX IF NOT EXISTS idx_vfs_event_log_ts ON vfs_event_log(timestamp)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_immediate_jobs_status ON immediate_jobs(status)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status)")
            conn.commit()
        except Exception:
            pass

        # SQLite Boot Concurrency Guardrail
        for _ in range(5):
            try:
                requeue_started_rows(conn)
                write_scheduled_row(conn, workspace_id, "sys_garbage_collector", "workers", "sweep_ephemeral_artifacts",
                                    interval_ms=300000, jitter_ms=10000, next_run_at=0, args_json="{}")
                break
            except Exception as e:
                if "locked" in str(e).lower():
                    time.sleep(0.2)
                else:
                    break

        _INITIALIZED_WORKSPACES.add(workspace_id)
@hooks.on('system_boot', priority=10)
def start_workers(**kwargs):
    global _executor, _interactive_executor, _metronome_thread
    if _executor is not None and _interactive_executor is not None and _metronome_thread is not None and _metronome_thread.is_alive():
        return
    if _executor is None:
        _executor = ThreadPoolExecutor(max_workers=8, thread_name_prefix="Akasa-Worker")
    if _interactive_executor is None:
        _interactive_executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="Akasa-Interactive")
    for ws_id in get_all_workspace_ids():
        _init_worker_schema(ws_id)
        # Clean up ghost jobs strictly once during the OS boot sequence
        conn = get_connection("workers", workspace_id=ws_id)
        for _ in range(5):
            try:
                conn.execute("UPDATE immediate_jobs SET status='failed', status_message='Interrupted by system reboot.' WHERE status IN ('pending', 'processing')")
                conn.commit()
                break
            except Exception as e:
                if "locked" in str(e).lower():
                    time.sleep(0.2)
                else:
                    break
    _shutdown_event.clear()
    _metronome_thread = threading.Thread(target=_metronome_loop, daemon=True)
    _metronome_thread.start()
    print("⚙️  Stateless Worker Metronome Online.")
@hooks.on('system_shutdown')
def stop_workers(**kwargs):
    global _executor, _interactive_executor, _io_executor
    print("🛑 Suspending Worker Metronome...")
    _shutdown_event.set()
    with _metronome_wakeup:
        _metronome_wakeup.notify_all()
    if _executor:
        _executor.shutdown(wait=False)
        _executor = None
    if _interactive_executor:
        _interactive_executor.shutdown(wait=False)
        _interactive_executor = None
    if _io_executor:
        _io_executor.shutdown(wait=False)
        _io_executor = None

    try:
        requeue_started_rows(get_connection("workers"))
    except Exception:
        pass