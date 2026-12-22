import os
import time
import json
import inspect
import traceback
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import TypedDict, Optional, List, Dict, Any, Union, Callable
from akasa.context import resolve_active_tenant, execution_frame, get_current_origin, get_current_baggage, set_missing_origin_reporter
from akasa.leases import end_hold, hold_for_work, set_lease_announcer, set_overrun_reporter, LEASES_KEY
from akasa.events import sse_bus

# --- EVENT BUS PAYLOAD CONTRACTS ---
# These TypedDicts serve as machine-readable documentation for extension authors (and LLMs)
# to guarantee exact kwarg keys when hooking into OS lifecycle events.

class HookPayload_MutateWorkspaceConfig(TypedDict, total=False):
    cfg: Dict[str, Any]
    workspace_id: Optional[str]
class HookPayload_VFSMutated(TypedDict, total=False):
    mutations: List[Dict[str, Any]]
    workspace_id: Optional[str]
class HookPayload_WorkspaceScoped(TypedDict, total=False):
    workspace_id: Optional[str]
class HookPayload_WorkspaceShutdown(TypedDict, total=False):
    workspace_id: Optional[str]
class HookPayload_RegisterManifestSignatures(TypedDict, total=False):
    workspace_id: Optional[str]
    since_ts: Optional[float]

class HookPayload_ExecuteIdentityHandshake(TypedDict, total=False):
    request: Any
    client_ip: str
    config: Dict[str, Any]
    workspace_id: Optional[str]

class HookPayload_IsTrustedOrigin(TypedDict, total=False):
    url: str
    hostname: str
    workspace_id: Optional[str]

class HookPayload_VFSMountMissing(TypedDict, total=False):
    workspace_id: Optional[str]
    scheme: str
    volume: str

class HookPayload_PreFileSave(TypedDict, total=False):
    workspace_id: Optional[str]
    filepath: str
    resolved_path: Optional[str]
    content: str
    data: Dict[str, Any]

class HookPayload_JobBatonPassed(TypedDict, total=False):
    workspace_id: Optional[str]
    root_job_id: str
    previous_job_id: str
    next_job_id: str
    ext_name: str

class HookPayload_SystemError(TypedDict, total=False):
    workspace_id: Optional[str]
    source: str
    error_type: str
    message: str
    traceback: str
    payload: str
class HookPayload_LeaseEnded(TypedDict, total=False):  # ADR 0020: once per ended instance, as system, carrying no lease
    workspace_id: Optional[str]
    lease_id: str
    name: str
    reason: str  # 'lapsed' or 'released'
    ended_at: float  # wall-clock seconds: when the end happened, which can be before it was found

_event_thread_local = threading.local()
class HookRegistry:
    """The central Event Bus for the Akasa Micro-Kernel."""
    def __init__(self):
        self._hooks = {}
        self._lock = threading.Lock()
        self._bg_executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="Akasa-EventBus")
        self._workspace_router = None
        self._authorizer_fn: Optional[Callable[[Any, str, Optional[str], set], bool]] = None
        self._thread_cleanup_fn: Optional[Callable[[], None]] = None
        self._trusted_namespaces = set()
        self._extension_namespaces = set()
        self._sse_passthrough_events = set()
        self._auth_cache = {}

    def set_hook_authorizer(self, authorizer_fn: Callable[[Any, str, Optional[str], set], bool]) -> None:
        """DI Interface: Ring 2 state subsystem registers the tenant extension enablement evaluator."""
        with self._lock:
            self._authorizer_fn = authorizer_fn
            self._auth_cache.clear()

    def set_thread_cleanup(self, cleanup_fn: Callable[[], None]) -> None:
        """DI Interface: Ring 2 database subsystem registers thread-local connection teardown for background hook workers."""
        self._thread_cleanup_fn = cleanup_fn

    def reset(self) -> None:
        """Clears memoized hook authorization state for isolated test harnesses."""
        self.clear_auth_cache()

    def clear_auth_cache(self, workspace_id=None):
        """Purges memoized hook authorization decisions when workspace configuration mutates."""
        with self._lock:
            if workspace_id:
                self._auth_cache = {k: v for k, v in self._auth_cache.items() if k[2] != workspace_id}
            else:
                self._auth_cache.clear()

    def register_sse_passthrough(self, *event_names):
        """DI Interface: Host OS registers high-priority event names to auto-forward to the SSE stream."""
        self._sse_passthrough_events.update(event_names)

    def register_trusted_namespace(self, namespace):
        """DI Interface: Host OS registers its Tier 2 core namespace for event bypass privileges."""
        with self._lock:
            self._trusted_namespaces.add(namespace)
            self._auth_cache.clear()

    def register_extension_namespace(self, namespace):
        """DI Interface: Host OS registers its Tier 3 extension namespace."""
        with self._lock:
            self._extension_namespaces.add(namespace)
            self._auth_cache.clear()
    def set_workspace_router(self, router_func):
        """Dependency Injection: Allows the host OS to define spatial routing."""
        self._workspace_router = router_func
    def _resolve_target_workspaces(self, event_name: str, kwargs: Dict[str, Any]) -> set:
        """Resolves the target tenant workspace IDs for an event emission without coupling to Flask."""
        workspace_ids = set()
        origin_ws = kwargs.get('workspace_id')
        if origin_ws:
            workspace_ids.add(origin_ws)

        if self._workspace_router:
            mapped_res = self._workspace_router(event_name, **kwargs)
            if mapped_res:
                workspace_ids.update(mapped_res)

        if not workspace_ids:
            workspace_ids.add(resolve_active_tenant("default"))

        return workspace_ids

    def on(self, event_name, priority=50):
        """Decorator for extensions to subscribe to OS lifecycle events."""
        def decorator(func):
            with self._lock:
                if event_name not in self._hooks:
                    self._hooks[event_name] = []
                # Guardrail: Unwrap decorated callbacks and compare extension identity before dropping duplicates
                target_func = inspect.unwrap(func)
                func_ext = getattr(func, '_akasa_ext_name', None) or getattr(target_func, '_akasa_ext_name', None)
                func_file = getattr(target_func, '__code__', None)
                func_path = func_file.co_filename if func_file else ''
                for _, existing_func in self._hooks[event_name]:
                    existing_target = inspect.unwrap(existing_func)
                    existing_ext = getattr(existing_func, '_akasa_ext_name', None) or getattr(existing_target, '_akasa_ext_name', None)
                    existing_file = getattr(existing_target, '__code__', None)
                    existing_path = existing_file.co_filename if existing_file else ''
                    if existing_path == func_path and existing_target.__name__ == target_func.__name__ and existing_ext == func_ext:
                        return func

                self._hooks[event_name].append((priority, func))
                self._hooks[event_name].sort(key=lambda item: item[0])
            return func
        return decorator
    def _is_authorized(self, cb, event_name, workspace_id):
        """Boundary filter: delegates to the registered Ring 2 state authorizer while enforcing Ring 1 namespace rules."""
        if event_name in ('system_shutdown', 'mutate_workspace_config', 'register_core_modules'):
            return True
        if self._authorizer_fn is not None:
            return self._authorizer_fn(cb, event_name, workspace_id, self._trusted_namespaces)
        return True
    def _is_authorized_cached(self, cb, event_name, workspace_id):
        if event_name in ('config_mutated', 'system_shutdown', 'mutate_workspace_config', 'register_core_modules'):
            return True
        cache_key = (cb, event_name, workspace_id)
        cached = self._auth_cache.get(cache_key)
        if cached is not None:
            return cached
        decision = self._is_authorized(cb, event_name, workspace_id)
        with self._lock:
            self._auth_cache[cache_key] = decision
        return decision
    def emit(self, event_name, *args, **kwargs):
        """Core OS trigger to broadcast payloads to all subscribed extensions."""
        if event_name == 'config_mutated':
            self.clear_auth_cache(kwargs.get('workspace_id'))
        # Auto-forward registered high-priority UI signals to the SSE stream
        if event_name in self._sse_passthrough_events:
            safe_payload = {k: v for k, v in kwargs.items() if isinstance(v, (str, int, float, bool, list, dict))}
            sse_bus.emit_sse(event_name, safe_payload)

        # Re-entrancy Guard: Prevent infinite recursion loops on the same thread
        if not hasattr(_event_thread_local, 'active_events'):
            _event_thread_local.active_events = set()
        if event_name in _event_thread_local.active_events:
            print(f"🛡️ [Event Bus Guardrail] Blocked recursive loop on event: '{event_name}'")
            return []
        _event_thread_local.active_events.add(event_name)
        try:
            workspace_ids = self._resolve_target_workspaces(event_name, kwargs)

            results = []
            for wid in workspace_ids:
                kwargs['workspace_id'] = wid
                with self._lock:
                    callbacks = [cb for _, cb in self._hooks.get(event_name, [])]
                for cb in callbacks:
                    if not self._is_authorized_cached(cb, event_name, wid):
                        continue
                    try:
                        t0 = time.time()
                        results.append(cb(*args, **kwargs))
                        t1 = time.time()
                        if t1 - t0 > 5.0:
                            print(f"🐌 [Event Bus Telemetry] Hook '{event_name}' -> {cb.__module__}.{cb.__name__} took {t1 - t0:.2f}s")
                    except Exception as e:
                        print(f"⚠️ [Event Bus] Error in '{event_name}' callback {cb.__name__}: {e}")
                        try:
                            # Prevent infinite recursion if the system_error hook itself fails
                            if event_name != 'system_error':
                                safe_payload = {k: str(v) if not isinstance(v, (str, int, float, bool, type(None))) else v for k, v in kwargs.items()}
                                self.emit_system_error(source=f"Hook:{event_name}:{cb.__name__}", error_type=type(e).__name__, message=str(e), traceback=traceback.format_exc(), payload=json.dumps(safe_payload), workspace_id=wid)
                        except Exception: pass
            return results
        finally:
            _event_thread_local.active_events.remove(event_name)
    def emit_first(self, event_name, *args, default=None, predicate: Optional[Callable[[Any], bool]] = None, **kwargs) -> Any:
        """Evaluates authorized callbacks in priority order and short-circuits on the first matching non-None result."""
        if event_name in self._sse_passthrough_events:
            safe_payload = {k: v for k, v in kwargs.items() if isinstance(v, (str, int, float, bool, list, dict))}
            sse_bus.emit_sse(event_name, safe_payload)

        if not hasattr(_event_thread_local, 'active_events'):
            _event_thread_local.active_events = set()
        if event_name in _event_thread_local.active_events:
            return default
        _event_thread_local.active_events.add(event_name)
        try:
            workspace_ids = self._resolve_target_workspaces(event_name, kwargs)

            check_fn = predicate if callable(predicate) else (lambda r: r is not None and r != [] and r != {})
            for wid in workspace_ids:
                kwargs['workspace_id'] = wid
                with self._lock:
                    callbacks = [cb for _, cb in self._hooks.get(event_name, [])]
                for cb in callbacks:
                    if not self._is_authorized_cached(cb, event_name, wid):
                        continue
                    try:
                        res = cb(*args, **kwargs)
                        if check_fn(res):
                            return res
                    except Exception as e:
                        print(f"⚠️ [Event Bus] Error in '{event_name}' callback {cb.__name__}: {e}")
            return default
        finally:
            _event_thread_local.active_events.remove(event_name)

    def emit_merge_dict(self, event_name, *args, **kwargs) -> Dict[str, Any]:
        """Executes authorized callbacks and merges returned dictionaries (preserving nested None tombstones)."""
        merged: Dict[str, Any] = {}
        for res in self.emit(event_name, *args, **kwargs):
            if isinstance(res, dict):
                for k, v in res.items():
                    if isinstance(v, dict) and isinstance(merged.get(k), dict):
                        merged[k].update(v)
                    else:
                        merged[k] = v
        return merged

    def emit_merge_list(self, event_name, *args, **kwargs) -> List[Any]:
        """Executes authorized callbacks and flattens returned lists into a single list."""
        merged: List[Any] = []
        for res in self.emit(event_name, *args, **kwargs):
            if isinstance(res, list):
                merged.extend(res)
        return merged
    def sync_event_bus_barrier(self, timeout: float = 5.0) -> bool:
        """Waits for all currently queued Akasa-EventBus background hook tasks to complete."""
        # Each sentinel holds its worker until every worker holds one. The queue is first in, first out,
        # so once all workers hold a sentinel at once, every task queued before them has finished. (A
        # sentinel that only set an event could run on a free worker while another still ran a hook.)
        workers = self._bg_executor._max_workers
        if threading.current_thread().name.startswith("Akasa-EventBus"):
            workers -= 1  # called from a hook: its own worker is busy running the caller, not an earlier task
        arrived = threading.Semaphore(0)
        release = threading.Event()

        def _hold():
            arrived.release()
            release.wait()  # set in the finally below, whatever happens

        try:
            for _ in range(workers):
                self._bg_executor.submit(_hold)
        except RuntimeError:
            return True
        deadline = time.time() + timeout
        try:
            for _ in range(workers):
                if not arrived.acquire(timeout=max(0.01, deadline - time.time())):
                    return False
            return True
        finally:
            release.set()
    def emit_system_error(self, **kwargs):
        """Reports an error as the host's own upkeep ('system'), whatever frame the failure happened in (or none)."""
        with execution_frame(workspace_id=kwargs.get("workspace_id"), origin="system", baggage={LEASES_KEY: []}):
            self.emit_background('system_error', **kwargs)  # no lease waits on an error report

    def emit_background(self, event_name, *args, **kwargs):
        """Dispatches long-running hooks to a background thread to prevent blocking."""
        self._submit_background(event_name, [(args, kwargs, get_current_origin(), get_current_baggage())])

    def emit_background_in_order(self, event_name, emissions):
        """Dispatches several emissions of one event to one background thread, in order, so listeners see them in
        that order. Each emission is (kwargs, origin, baggage): its hooks run under that origin and baggage."""
        self._submit_background(event_name, [((), kwargs, origin, baggage) for kwargs, origin, baggage in emissions])

    def _emit_kernel_notice(self, event_name, kwargs):
        """Dispatches one emission as the host's upkeep ('system', carrying no lease) to the workspace it names, without
        asking the host's workspace router: for the kernel's own notices, which must not wait on host code."""
        self._submit_background(event_name, [((), kwargs, "system", {LEASES_KEY: []}, False)])

    def _submit_background(self, event_name, emissions):
        runners = []
        try:
            for emission in emissions:
                run = self._background_runner(event_name, *emission)
                if run is not None:
                    runners.append(run)
        except BaseException:
            for run in runners:  # the lease holds already taken end with the emissions that won't run
                end_hold(run.lease_hold)
            raise
        if not runners:
            return

        def _run_all():
            try:
                for run in runners:
                    run()
            finally:
                for run in runners:  # every emission's lease hold ends, whether or not its hooks ran
                    end_hold(run.lease_hold)
                if self._thread_cleanup_fn is not None:
                    self._thread_cleanup_fn()

        try:
            self._bg_executor.submit(_run_all)
        except RuntimeError:
            threading.Thread(target=_run_all, daemon=True).start()

    def _background_runner(self, event_name, args, kwargs, emitter_origin, emitter_baggage, routed=True):
        """Prepares one background emission; None when no hook listens. Hooks keep the emitter's origin and baggage."""
        if event_name == 'config_mutated':
            self.clear_auth_cache(kwargs.get('workspace_id'))
        if event_name in self._sse_passthrough_events:
            safe_payload = {k: v for k, v in kwargs.items() if isinstance(v, (str, int, float, bool, list, dict))}
            sse_bus.emit_sse(event_name, safe_payload)
        with self._lock:
            if not self._hooks.get(event_name, []):
                return None
        workspace_ids = (self._resolve_target_workspaces(event_name, kwargs) if routed
                         else {kwargs.get("workspace_id") or resolve_active_tenant("default")})

        def _run_hooks():
            for wid in workspace_ids:
                with execution_frame(workspace_id=wid, transport="WORKER", origin=emitter_origin, baggage=emitter_baggage):
                    kwargs['workspace_id'] = wid
                    with self._lock:
                        callbacks = [cb for _, cb in self._hooks.get(event_name, [])]
                    for cb in callbacks:
                        if not self._is_authorized_cached(cb, event_name, wid):
                            continue
                        try:
                            cb(*args, **kwargs)
                        except Exception as e:
                            print(f"⚠️ [Event Bus] Error in async '{event_name}' callback {cb.__name__}: {e}")
                            try:
                                if event_name != 'system_error':
                                    safe_payload = {k: str(v) if not isinstance(v, (str, int, float, bool, type(None))) else v for k, v in kwargs.items()}
                                    self.emit_system_error(source=f"AsyncHook:{event_name}:{cb.__name__}", error_type=type(e).__name__, message=str(e), traceback=traceback.format_exc(), payload=json.dumps(safe_payload), workspace_id=wid)
                            except Exception:
                                pass

        _run_hooks.lease_hold = hold_for_work(  # the leases it carries can't lapse until it ends (ADR 0020)
            emitter_baggage, "hook", f"background hook '{event_name}'")
        return _run_hooks

# The Singleton Event Bus
hooks = HookRegistry()


def _announce_lease_end(**ended):
    """Announces an ended lease (ADR 0020) as the host's upkeep, whichever execution context found the end. An announcement that
    can't be queued is reported, never raised into the call that ended the lease."""
    try:
        hooks._emit_kernel_notice("lease_ended", ended)
    except Exception as e:
        try:
            hooks.emit_system_error(source="Leases", error_type=type(e).__name__, message=(
                f"The end of lease '{ended.get('lease_id')}' ({ended.get('reason')}) couldn't be announced: {e}"),
                traceback=traceback.format_exc(), payload=json.dumps(ended, default=str),
                workspace_id=ended.get("workspace_id"))
        except Exception:
            pass  # nowhere left to report it; the lease has ended all the same


set_lease_announcer(_announce_lease_end)


def _report_overrun(what, kind, deadline, lease_ids, workspace_id, outcome):
    """Reports a run that held a lease past its deadline (ADR 0020), as the host's upkeep: queued, never routed on
    the caller's thread, never raised into the lease call."""
    try:
        hooks._emit_kernel_notice("system_error", {
            "source": "Leases", "error_type": "RunPastDeadline", "workspace_id": workspace_id, "traceback": "",
            "message": (f"The {what} ran past its {deadline:g} s deadline, so it counts as failed and no longer "
                        f"holds lease(s) {', '.join(lease_ids)}: {outcome}"),
            "payload": json.dumps({"lease_ids": lease_ids, "kind": kind})})
    except Exception:
        pass  # nowhere left to report it; the hold has ended all the same


set_overrun_reporter(_report_overrun)


def _report_missing_origin(call_site: str, message: str) -> None:
    """Reports a call without an origin to the system-error stream (once per call site; see akasa.context)."""
    hooks.emit_system_error(source="Origins", error_type="MissingOriginError", message=message,
                          traceback="", payload=json.dumps({"call_site": call_site}))


set_missing_origin_reporter(_report_missing_origin)