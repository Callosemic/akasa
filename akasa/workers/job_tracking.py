"""Which immediate jobs' threads are still running, by (workspace, job id): tracked when a job is queued, untracked
when its thread is done with it. `wait_for_jobs` waits on these."""
import threading
import time
from typing import Dict, List, Optional, Tuple

_ACTIVE: Dict[Tuple[str, str], threading.Event] = {}
_LOCK = threading.Lock()


def track_job(workspace_id: str, job_id: str) -> None:
    """The job is queued for a thread."""
    with _LOCK:
        _ACTIVE[(workspace_id, job_id)] = threading.Event()


def untrack_job(workspace_id: str, job_id: str) -> None:
    """The job's thread is done with it (or it never got one); whoever waits on it is woken."""
    with _LOCK:
        event = _ACTIVE.pop((workspace_id, job_id), None)
    if event is not None:
        event.set()


def job_thread_runs(workspace_id: str, job_id: str) -> bool:
    """Whether the job is queued for or held by a thread in that workspace."""
    with _LOCK:
        return (workspace_id, job_id) in _ACTIVE


def tracked_job_events(workspace_id: str, job_id: Optional[str] = None,
                       prefix: Optional[str] = None) -> List[threading.Event]:
    """The events of the workspace's tracked jobs with that id or id prefix (set when each is untracked)."""
    with _LOCK:
        return [event for (ws, jid), event in _ACTIVE.items()
                if ws == workspace_id and ((job_id and jid == job_id) or (prefix and jid.startswith(prefix)))]


def reset() -> None:
    """Forgets every tracked job (part of workers.reset(), after the pools are quiesced) and wakes whoever waits on one."""
    with _LOCK:
        events = list(_ACTIVE.values())
        _ACTIVE.clear()
    for event in events:
        event.set()


def wait_for_jobs(workspace_id: str, prefix: str = None, job_id: str = None, timeout: float = 10.0) -> bool:
    """Blocks the calling thread until all matching in-flight immediate jobs complete or timeout elapses."""
    deadline = time.time() + timeout
    while True:
        remaining = deadline - time.time()
        if remaining <= 0:
            return False
        matching_events = tracked_job_events(workspace_id, job_id, prefix)
        if not matching_events:
            return True
        if not matching_events[0].wait(timeout=min(remaining, 0.5)):
            if time.time() >= deadline:
                return False
