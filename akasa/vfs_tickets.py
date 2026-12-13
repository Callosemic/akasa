"""
Write tickets and write outcomes: the record of queued VFS writes that failed, and the exceptions that say a write did
not land (VFSWriteNotLanded and its three kinds: failed, refused, held).

Each queued write's sequence number is its ticket (returned in the 202 body of save, delete, move and bulk). When the
commit worker fails a write it records the ticket here; sync_vfs_barrier(seqs=[...]) raises VFSWriteError for any of
them. Only the most recent MAX_FAILED failures are kept; a ticket at or below the newest one dropped, and not in the
record, is reported as of unknown outcome, so a barrier never passes a failure it has forgotten.
"""
import threading
from collections import OrderedDict
from collections.abc import Mapping
from typing import Iterable, List, Optional

from akasa.types import VFSWriteFailure

MAX_FAILED = 1024
_FAILED: "OrderedDict[int, VFSWriteFailure]" = OrderedDict()
_DROPPED_UPTO = 0  # the highest ticket evicted from _FAILED; older tickets not in the record have no known outcome
_LOCK = threading.Lock()


class VFSWriteNotLanded(Exception):
    """A write that is not on disk. Catch this to handle every kind: VFSWriteError, VFSWriteRefused, VFSWriteHeld."""


class VFSWriteError(VFSWriteNotLanded, OSError):
    """A queued VFS write whose ticket was passed to sync_vfs_barrier failed. `failures` lists each one
    (akasa.types.VFSWriteFailure)."""

    def __init__(self, failures: List[VFSWriteFailure]):
        self.failures = failures
        names = ", ".join(f"ticket {f.get('ticket')}: {f.get('filepath') or 'path withheld'} ({f.get('error')})" for f in failures)
        super().__init__(f"{len(failures)} queued write(s) failed: {names}")

    def __reduce__(self):  # with __dict__, like the other write outcomes
        return (type(self), (self.failures,), self.__dict__)


class VFSWriteRefused(VFSWriteNotLanded, PermissionError):
    """A write the VFS (or the host's protected-write handler) refused before queuing it: nothing was written.
    `body` is the refusal as the VFS returned it; `status_code` the refuser's status code, if it gave one."""

    def __init__(self, body: dict, status_code: Optional[int] = None):
        self.body = dict(body)
        self.status_code = status_code
        super().__init__(self.body.get("message") or self.body.get("error") or "write refused")

    def __reduce__(self):  # with __dict__, so marks set by the raiser (earlier_writes) survive pickling
        return (type(self), (self.body, self.status_code), self.__dict__)


class VFSWriteHeld(VFSWriteNotLanded):
    """A write the host's protected-write handler held (for a person to confirm, say): nothing is written yet.
    `body` is the handler's answer (its status, and any id to confirm by)."""

    def __init__(self, body: dict):
        self.body = dict(body)
        super().__init__(self.body.get("message") or f"write held ({self.body.get('status')})")

    def __reduce__(self):  # with __dict__, so marks set by the raiser (earlier_writes) survive pickling
        return (type(self), (self.body,), self.__dict__)


def record_failed_write(ticket: Optional[int], workspace_id: str, filepath: str, error: str) -> None:
    """Remembers that the write holding `ticket` failed. A missing ticket (nothing was queued) is ignored."""
    global _DROPPED_UPTO
    if not ticket:
        return
    with _LOCK:
        _FAILED[ticket] = {"ticket": ticket, "workspace_id": workspace_id or "default", "filepath": filepath, "error": error}
        _FAILED.move_to_end(ticket)
        while len(_FAILED) > MAX_FAILED:
            dropped, _ = _FAILED.popitem(last=False)
            _DROPPED_UPTO = max(_DROPPED_UPTO, dropped)


def ticket_list(tickets: Optional[Iterable[Optional[int]]]) -> List[Optional[int]]:
    """`tickets` as a list of tickets: ints of 1 or more (None allowed: a write that queued nothing). Refuses a bare
    ticket, a 202 body, and anything else that isn't a list of tickets, before the barrier waits."""
    if tickets is None:
        return []
    if isinstance(tickets, (int, str, bytes, bytearray, memoryview, Mapping)):
        raise TypeError(f"tickets must be a list of tickets (the 202 bodies' 'ticket' values), not {type(tickets).__name__}")
    found = list(tickets)
    for t in found:
        if t is not None and (isinstance(t, bool) or not isinstance(t, int) or t < 1):
            raise TypeError(f"a ticket is an int of 1 or more (or None), not {t!r}")
    return found


def failed_writes(tickets: Iterable[Optional[int]], workspace_id: Optional[str] = "default",
                  issued_upto: Optional[int] = None) -> List[VFSWriteFailure]:
    """The recorded failures among `tickets`, each once, in the order given. A failure recorded under a workspace other
    than `workspace_id` (None or "" meaning "default") is reported by its ticket alone: tickets are sequential across
    workspaces, so its path and error text stay with the workspace that wrote it. With `issued_upto` (the highest
    ticket issued), a ticket above it was never issued and is reported as such."""
    tickets = ticket_list(tickets)
    workspace_id = workspace_id or "default"
    found: List[VFSWriteFailure] = []
    seen = set()
    with _LOCK:
        for t in tickets:
            if not t or t in seen:
                continue
            if t not in _FAILED:
                if issued_upto is not None and t > issued_upto:
                    seen.add(t)
                    found.append({"ticket": t, "workspace_id": None, "filepath": None,
                                  "error": "outcome unknown: this ticket was never issued (in this process)"})
                elif t <= _DROPPED_UPTO:
                    seen.add(t)
                    found.append({"ticket": t, "workspace_id": None, "filepath": None,
                                  "error": "outcome unknown: the failure record no longer reaches this ticket"})
                continue
            seen.add(t)
            failure = dict(_FAILED[t])
            if failure["workspace_id"] != workspace_id:
                failure = {"ticket": t, "workspace_id": None, "filepath": None, "error": "failed (recorded under another workspace)"}
            found.append(failure)
    return found


def reset(dropped_upto: int) -> None:  # no default: a reset must say which tickets it leaves of unknown outcome
    """Forgets every recorded failure (kernel reset). Tickets up to `dropped_upto` (those issued before the reset) then
    read as of unknown outcome, never as succeeded."""
    global _DROPPED_UPTO
    with _LOCK:
        _FAILED.clear()
        _DROPPED_UPTO = dropped_upto
