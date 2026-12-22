"""How jobs hold leases (ADR 0020): each run holds the lease instances its submitter carried, from when it is queued
until its thread is done with it, under a deadline. No lease decision reads the job ledger: a hold belongs to a run,
and a run is known by its own random id, never by its job's id or workspace (workspaces can share one ledger).

An immediate job's run is held from its submit to its thread's end; a submission coalesced into it holds its own
leases on that same run (the row is named by its id and creation time), under the same deadline, and nothing once that
deadline has passed. A delayed one-shot's run is held from its submit, while it waits in its row, and while it runs:
the row carries the run's id (`_lease_run`), and the metronome hands the run to the thread that starts that very row.
Cancelling, pausing or replacing the row before it runs ends that hold (the row's own run id says which run that is).
A recurring schedule carries no lease, and a one-shot that holds nothing is not kept.

A run past its deadline is reported once, to each workspace whose lease held it. Only its own submitter's hold gets it
cancelled (`mark_job_cancelled`: its child processes are killed and an immediate job stops at its next check), and only
once it has started; a join lets go of its lease and never cancels a job it didn't start, and a run that never started
just lets go. A run that ended after its deadline is reported as ended.

This module is the one owner of a scheduled row (the `jobs` table): every change to one (written or replaced, marked
running, cancelled, paused, resumed, settled when its run ends) goes through it, under that row's one lock, together
with its run's own change. The metronome marks a row running only as it read it, and a run settles only the row it
started, so a row replaced meanwhile is left to its own run."""
import contextlib
import json
import math
import os
import secrets
import threading
import time
from typing import Any, Dict, Iterator, List, Optional, Tuple, Union

from akasa.context import get_current_baggage
from akasa.leases import (RUN_DEADLINES, LeaseError, end_hold, held_by, hold_for_work, lease_clock, report_overrun,
                          without_leases)
from akasa.process import clear_job_cancelled, mark_job_cancelled
from akasa.workers.job_tracking import untrack_job

RUN_KEY = "_lease_run"  # in a scheduled row's arguments: the id of the run that waits in it

_LOCK = threading.Lock()
_RUNS: Dict[str, Dict[str, Any]] = {}  # run id -> its holds, leases, deadline, state (waiting, running, ended), marks
_IMMEDIATE: Dict[Tuple[str, float], str] = {}  # (job id, row created_at) -> that immediate job's run, for joins
_ROW_LOCKS: Dict[Tuple[str, str], List[Any]] = {}  # (ledger, job id) -> [its lock, how many hold or wait for it]
_ROW_LOCKS_GUARD = threading.Lock()
_STARTED: Dict[Tuple[str, str], str] = {}  # (ledger, job id) -> the start of that row this process runs, until settled


def job_baggage(deferred: Union[bool, str]) -> Dict[str, Any]:
    """The baggage a job records from its submitter's execution context. `deferred` is False for an immediate job,
    "once" for a delayed one-shot (it carries the lease, and holds it while it waits and runs) and True for a recurring
    schedule, which carries no lease: it outlives the work that made it, and its runs can't keep that lease alive."""
    baggage = get_current_baggage()
    return without_leases(baggage) if deferred is True else baggage


def run_deadline_seconds(run_deadline: Any) -> float:
    """A job's run deadline in seconds: the default when None, else a positive, finite number (LeaseError if not)."""
    if run_deadline is None:
        return RUN_DEADLINES["job"]
    if isinstance(run_deadline, bool) or not isinstance(run_deadline, (int, float)) or not 0 < run_deadline < 1e12:
        raise LeaseError(f"A job's run deadline must be a positive, finite number of seconds, not {run_deadline!r}.")
    return float(run_deadline)


def hold_job_run(workspace_id: str, job_id: str, deadline: float, *, created_at: Optional[float] = None,
                 delay: float = 0.0, one_shot: bool = False) -> Optional[str]:
    """A run is queued: it holds the leases its submitter carries until `end_job_run`, or until `delay + deadline`
    seconds from now. An immediate job's run (named by its row's `created_at`) is kept even when it holds nothing, so a
    submission can join it; a one-shot's run is kept only while it holds something. Returns the run's id, or None."""
    run_id = secrets.token_hex(8)
    what = f"{'delayed ' if one_shot else ''}job '{job_id}' in workspace '{workspace_id}'"
    token = _hold(run_id, what, delay + deadline, own=True)  # raises before anything is kept, for a bad delay
    if one_shot and not token:
        return None
    with _LOCK:
        _RUNS[run_id] = {"tokens": [token] if token else [], "leases": set(held_by(token)), "own_hold": token,
                         "deadline_at": lease_clock() + delay + deadline, "deadline": delay + deadline,
                         "job_id": job_id, "what": what, "state": "waiting" if one_shot else "running"}
        if not one_shot:
            _IMMEDIATE[(job_id, float(created_at or 0.0))] = run_id
    return run_id


def _ledger_key(conn: Any) -> str:
    """Which ledger file a connection opens, by the file itself (its device and inode), so two names for one file (a
    link, or a filesystem that ignores case) share its rows' locks; by its full path if it can't be read."""
    try:
        path = str(conn.execute("PRAGMA database_list").fetchone()[2] or "")
    except Exception:
        return ""
    if not path:
        return ""
    try:
        found = os.stat(path)
        return f"{found.st_dev}:{found.st_ino}"
    except OSError:
        return os.path.normcase(os.path.realpath(path))


@contextlib.contextmanager
def _row_lock(conn: Any, job_id: str) -> Iterator[None]:
    """Every change to one scheduled row, with its run's, as one step for this process: the lock of that job id in that
    ledger file, so other rows, and the same id in other ledgers, never wait on it. Kept only while in use."""
    key = (_ledger_key(conn), job_id)
    with _ROW_LOCKS_GUARD:
        entry = _ROW_LOCKS.setdefault(key, [threading.RLock(), 0])
        entry[1] += 1
    try:
        with entry[0]:
            yield
    finally:
        with _ROW_LOCKS_GUARD:
            entry[1] -= 1
            if not entry[1] and _ROW_LOCKS.get(key) is entry:
                del _ROW_LOCKS[key]


@contextlib.contextmanager
def scheduled_row(conn: Any, workspace_id: str, job_id: str, deadline: float, args_json: str, *, one_shot: bool,
                  delay: float = 0.0) -> Iterator[Tuple[Optional[str], str]]:
    """Around a scheduled row's write, under that row's lock (`write_scheduled_row` is its one caller): a one-shot's
    new run is taken first (a bad delay raises with nothing changed), and yielded with the row's arguments carrying it,
    for the write that follows before the metronome can see the row. Once the write has succeeded, the run that waited
    in the row it replaced (as that row named it) lets go, if it hasn't started; if the write fails, the new run ends
    instead and the old row keeps its hold."""
    if isinstance(delay, bool) or not isinstance(delay, (int, float)) or not math.isfinite(delay):
        raise LeaseError(f"A one-shot's delay must be a finite number of seconds, not {delay!r}.")
    with _row_lock(conn, job_id):
        replaced = _row_run(conn, job_id)
        run_id = hold_job_run(workspace_id, job_id, deadline, delay=max(0.0, delay), one_shot=True) if one_shot else None
        try:
            yield run_id, (json.dumps(dict(json.loads(args_json), **{RUN_KEY: run_id})) if run_id else args_json)
        except BaseException:
            end_job_run(run_id)
            raise
        end_job_run(replaced, only_waiting=True)


@contextlib.contextmanager
def run_ends_if_not_written(run_id: Optional[str]) -> Iterator[None]:
    """Around a row's write for a run taken before it (an immediate job's row): if the write fails, the run ends."""
    try:
        yield
    except BaseException:
        end_job_run(run_id)
        raise


def join_job_run(job_id: str, created_at: float) -> None:
    """A submission coalesced into an immediate job (the row with that id and creation time, whichever workspace
    queued it) holds its own leases on that job's run, under the run's deadline; nothing once that run has ended or
    its deadline has passed."""
    with _LOCK:
        run_id = _IMMEDIATE.get((job_id, float(created_at or 0.0)))
        run = _RUNS.get(run_id) if run_id else None
        remaining = run["deadline_at"] - lease_clock() if run else 0.0
        what = run["what"] if run else ""
    if run is None or remaining <= 0:
        return
    token = _hold(run_id, what, remaining, own=False)
    if not token:
        return
    with _LOCK:
        if run_id in _RUNS and _RUNS[run_id]["state"] != "ended":
            _RUNS[run_id]["tokens"].append(token)
            _RUNS[run_id]["leases"] |= held_by(token)
            return
    end_hold(token)  # the run has ended, or is ending: a join holds nothing on it


def _hold(run_id: str, what: str, deadline: float, *, own: bool) -> Optional[str]:
    return hold_for_work(get_current_baggage(), "job", what, deadline=deadline,
                         on_overrun=lambda running, lease_ids: _overrun(run_id, own, running, lease_ids))


def _row_run(conn: Any, job_id: str) -> Optional[str]:
    """The run id a scheduled row carries (None when the row is gone or carries none)."""
    row = conn.execute("SELECT args_json FROM jobs WHERE id=?", (job_id,)).fetchone()
    try:
        run_id = json.loads(row["args_json"]).get(RUN_KEY) if row else None
    except (ValueError, AttributeError, TypeError):
        return None
    return run_id if isinstance(run_id, str) else None


def claim_waiting_run(workspace_id: str, job_id: str, args_json: Any = None) -> Optional[str]:
    """A scheduled row is being marked running (`start_scheduled_row`): the run whose id the row carries is now
    running (None when no run of this process waits in it, as after a restart, or when that run has already ended)."""
    try:
        run_id = json.loads(args_json).get(RUN_KEY) if isinstance(args_json, str) else None
    except (ValueError, AttributeError):
        run_id = None
    with _LOCK:
        run = _RUNS.get(run_id) if isinstance(run_id, str) else None
        if run is None or run["state"] != "waiting":
            return None
        run["state"] = "running"
        return run_id


@contextlib.contextmanager
def _dropping_waiting_run(conn: Any, job_id: str) -> Iterator[None]:
    """Around a scheduled row's cancel or pause, under that row's lock: once the change has succeeded, the run waiting
    in the row (the row says which, in whatever workspace shares its ledger), if it hasn't started, holds nothing."""
    with _row_lock(conn, job_id):
        waiting = _row_run(conn, job_id)
        yield
        end_job_run(waiting, only_waiting=True)


_ROW_COLUMNS = "id, ext_name, callback_name, interval_ms, jitter_ms, next_run_at, status, args_json"


def write_scheduled_row(conn: Any, workspace_id: str, job_id: str, ext_name: str, callback_name: str, *,
                        interval_ms: int, jitter_ms: int, next_run_at: float, args_json: str,
                        deadline: Optional[float] = None, one_shot: bool = False, delay: float = 0.0) -> None:
    """Writes a scheduled row, or replaces the one with its id, waiting to run at `next_run_at`; a one-shot's row
    carries a new run that holds its submitter's leases (see `scheduled_row`)."""
    with scheduled_row(conn, workspace_id, job_id, deadline or RUN_DEADLINES["job"], args_json, one_shot=one_shot,
                       delay=delay) as (_run, args_json):
        conn.execute(f"INSERT OR REPLACE INTO jobs ({_ROW_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, 'pending', ?)",
                     (job_id, ext_name, callback_name, interval_ms, jitter_ms, next_run_at, args_json))
        conn.commit()


def drop_scheduled_row(conn: Any, job_id: str) -> None:
    """Cancels a scheduled row: it is deleted, and the run waiting in it, if it hasn't started, holds nothing."""
    with _dropping_waiting_run(conn, job_id):
        conn.execute("DELETE FROM jobs WHERE id=?", (job_id,))
        conn.commit()


def pause_scheduled_row(conn: Any, job_id: str) -> bool:
    """Pauses a scheduled row (a paused one-shot may never run, so its waiting run holds nothing). True if found."""
    with _dropping_waiting_run(conn, job_id):
        cursor = conn.execute("UPDATE jobs SET status='paused' WHERE id=?", (job_id,))
        conn.commit()
    return cursor.rowcount > 0


def resume_scheduled_row(conn: Any, job_id: str, now: float, reset_timer: bool = True) -> bool:
    """Puts a paused scheduled row back to waiting, from `now` plus its interval if `reset_timer`. True if it was
    paused; a row that is waiting or running is left as it is. Its run ended when it was paused, so it holds nothing."""
    with _row_lock(conn, job_id):
        if reset_timer:
            row = conn.execute("SELECT interval_ms FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                return False
            cursor = conn.execute("UPDATE jobs SET status='pending', next_run_at=? WHERE id=? AND status='paused'",
                                  (now + (row["interval_ms"] or 0) / 1000.0, job_id))
        else:
            cursor = conn.execute("UPDATE jobs SET status='pending' WHERE id=? AND status='paused'", (job_id,))
        conn.commit()
    return cursor.rowcount > 0


def start_scheduled_row(conn: Any, workspace_id: str, row: Any) -> Tuple[Optional[str], Optional[str]]:
    """The metronome starts a row it read as waiting: marked running only if it is still that row, waiting (not
    replaced, paused, cancelled or started since), and its run claimed with it, under the row's lock. Returns this
    start's token (None if it wasn't started) and its run's id. If the mark fails, nothing changed: the row and its
    run still wait. Until this start settles it, the row is this process's own, and nothing sets it back to waiting."""
    key, token = (_ledger_key(conn), row["id"]), secrets.token_hex(8)
    with _row_lock(conn, row["id"]):
        run_id = None
        try:
            cursor = conn.execute("UPDATE jobs SET status='running' WHERE id=? AND status='pending' AND next_run_at IS ? "
                                  "AND args_json IS ?", (row["id"], row["next_run_at"], row["args_json"]))
            if cursor.rowcount != 1:
                conn.rollback()
                return None, None
            run_id = claim_waiting_run(workspace_id, row["id"], row["args_json"])
            with _LOCK:
                _STARTED[key] = token
            conn.commit()
        except BaseException:
            with contextlib.suppress(Exception):
                conn.rollback()
            with _LOCK:  # the row still waits, so its run does too
                _give_up(key, token)
                run = _RUNS.get(run_id) if run_id else None
                if run is not None and run["state"] == "running":
                    run["state"] = "waiting"
            raise
        return token, run_id


def _give_up(key: Tuple[str, str], token: Optional[str]) -> None:
    """The start `token` no longer holds its row (call with _LOCK held): only its own mark goes, never a later start's."""
    if token is not None and _STARTED.get(key) == token:
        del _STARTED[key]


def unstart_scheduled_row(conn: Any, job_id: str, run_id: Optional[str], *, requeue: bool,
                          token: Optional[str] = None) -> None:
    """A started row's run never got a thread: it ends, and with `requeue` the row waits again (for a later boot)."""
    try:
        with _row_lock(conn, job_id):
            with _LOCK:
                _give_up((_ledger_key(conn), job_id), token)
            if requeue:
                conn.execute("UPDATE jobs SET status='pending' WHERE id=? AND status='running'", (job_id,))
                conn.commit()
    finally:
        end_job_run(run_id)


def finish_scheduled_row(conn: Any, job_id: str, run_id: Optional[str], *, next_run_at: Optional[float],
                         started: Optional[Tuple[float, str]] = None, token: Optional[str] = None) -> None:
    """A started row's run is done: the row it started (`started` is that row's next_run_at and arguments) waits for
    `next_run_at`, or is deleted when that is None, and its run ends. Only the start that owns the row (`token`)
    settles it, so a row replaced, paused, cancelled or started anew meanwhile is left to its own run. A settle that
    fails is tried once more, as a step of its own: the row's lock is free during the wait between the two, and the
    second try asks again whether this start still owns the row. If that fails too it raises, and the row stays this
    process's, marked running, until a restart (Decisions 12-20 21:11: the caller reports it)."""
    match, params = ("", ()) if started is None else (" AND next_run_at IS ? AND args_json IS ?", tuple(started))
    key = (_ledger_key(conn), job_id)
    try:
        for attempt in (1, 2):
            with _row_lock(conn, job_id):
                with _LOCK:
                    if token is not None and _STARTED.get(key) != token:
                        return  # a newer start owns the row now
                try:
                    if next_run_at is None:
                        conn.execute(f"DELETE FROM jobs WHERE id=? AND status='running'{match}", (job_id, *params))
                    else:
                        conn.execute(f"UPDATE jobs SET status='pending', next_run_at=? WHERE id=? AND status='running'"
                                     f"{match}", (next_run_at, job_id, *params))
                    conn.commit()
                    with _LOCK:  # only once it is settled: a re-queue meanwhile leaves it to this run
                        _give_up(key, token)
                    return
                except Exception:
                    with contextlib.suppress(Exception):
                        conn.rollback()
                    if attempt == 2:
                        raise
            time.sleep(0.2)
    finally:
        end_job_run(run_id)


def requeue_started_rows(conn: Any) -> None:
    """Rows marked running that this process didn't start wait again: a previous process's, at boot or when a
    workspace's schema is set up again. A row this process started is that start's to settle (even after a stop: its
    thread settles it when it ends), so a stop, a restart of the workers or a workspace set up again never starts it a
    second time; one whose thread died before settling it stays marked running until a restart. Decided with the
    ledger's write lock held, so no row is started in between."""
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
    try:
        ledger = _ledger_key(conn)
        with _LOCK:
            ours = sorted(job_id for key, job_id in [*_STARTED] if key == ledger)
        conn.execute(f"UPDATE jobs SET status='pending' WHERE status='running' AND id NOT IN ({', '.join('?' * len(ours))})",
                     ours)
        conn.commit()
    except BaseException:
        with contextlib.suppress(Exception):
            conn.rollback()
        raise


def end_job_run(run_id: Optional[str], *, only_waiting: bool = False) -> None:
    """The run is over, however it ended (its thread is done with it, or it will never run); with `only_waiting`, only
    if it hasn't started (checked and marked in one step, so a run the metronome just started is left alone). Its holds
    end before it is forgotten, so a run that ended after its deadline is still known when that is reported."""
    with _LOCK:
        run = _RUNS.get(run_id) if run_id else None
        if run is None or run["state"] == "ended" or (only_waiting and run["state"] != "waiting"):
            return
        run["state"] = "ended"
    for token in list(run["tokens"]):
        end_hold(token)
    with _LOCK:
        _RUNS.pop(run_id, None)
        for key in [key for key, value in _IMMEDIATE.items() if value == run_id]:
            _IMMEDIATE.pop(key)
        cancelled = run.get("cancelled")
    if cancelled:
        clear_job_cancelled(run["job_id"])  # cancelled for overrunning: the run is over now


def finish_job_run(workspace_id: str, job_id: str, run_id: Optional[str]) -> None:
    """An immediate job's thread is done with it (or it never got one): whoever waits on it is woken, and its run's
    holds end."""
    untrack_job(workspace_id, job_id)
    end_job_run(run_id)


def _overrun(run_id: str, own: bool, still_running: bool, lease_ids: List[str]) -> None:
    """A hold on the run is past the run's deadline. Reported once per run, to each workspace whose lease held it. A
    started run is cancelled only by its own submitter's hold: when that hold is the one past its deadline, or still
    holds when a join's is found past the same deadline; a join never gets a job cancelled that it didn't start, nor
    one whose submitter's lease was ended by force. Never blocks: a flag, a kill of its child processes and a queued
    report."""
    with _LOCK:
        run = _RUNS.get(run_id)
        if run is None:
            return
        first = not run.get("reported")
        run["reported"] = True
        by_submitter = own or bool(held_by(run.get("own_hold")))
        cancel = by_submitter and still_running and run["state"] == "running" and not run.get("cancelled")
        if cancel:
            run["cancelled"] = True
        never_started, ended = run["state"] == "waiting", run["state"] == "ended"
        leases = sorted(run["leases"] | set(lease_ids))
    if cancel:
        mark_job_cancelled(run["job_id"])
        with _LOCK:
            over = run_id not in _RUNS
        if over:  # it ended while it was being marked: the mark goes with it
            clear_job_cancelled(run["job_id"])
    if first:
        report_overrun(run["what"], "job", run["deadline"], leases,
                       "it never started, and lets go." if never_started else "it is cancelled." if cancel
                       else "it runs on." if still_running and not ended else "it has ended.")
    if never_started:
        end_job_run(run_id, only_waiting=True)


def reset() -> None:
    """Forgets every run (test isolation and a reset of the host's state)."""
    with _LOCK:
        _RUNS.clear()
        _IMMEDIATE.clear()
        _STARTED.clear()


__all__ = ["drop_scheduled_row", "end_job_run", "finish_job_run", "finish_scheduled_row", "hold_job_run", "job_baggage",
           "join_job_run", "pause_scheduled_row", "requeue_started_rows", "resume_scheduled_row", "run_deadline_seconds",
           "run_ends_if_not_written", "start_scheduled_row", "unstart_scheduled_row", "write_scheduled_row", "RUN_KEY"]
