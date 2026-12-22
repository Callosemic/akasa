"""Leases: a host's claim on something, kept alive by activity and by the runs it started (ADR 0020).

A lease is held by host code under a name it chooses, in one workspace, one instance at a time. The instance stays live
while the host renews it (any activity counts) and lapses on its own after an idle timeout, so a claim nobody releases
never outlives the work it was for; nothing has to clean it up. The host can also release it: at once, or once the
work it started has finished. Each time a name is taken anew it is a new instance with a new id; an ended id never
comes back.

Work a lease covers carries it in the execution context (`carry_lease`), and the lease travels with that context's work
the way origin and baggage already do. Anything akasa queues on that work's behalf holds the instance for one run: a
hold is a token taken when the work is queued and ended when that run ends, however it ends (`hold_for_work`,
`end_hold`). A hold only delays a lapse, and only until its run's deadline: past it, the run counts as failed, lets go
of the lease, is reported, and its owner is asked to cancel it.

A lapse is a fact of time: an instance ends at the later of its last renewal plus its idle timeout and the end of its
last hold, and nothing after that moment revives it. Every call settles an instance before it renews it or holds it.
The end is found lazily (when someone asks, or sweeps with `sweep_leases`) and announced with the time it happened
(`lease_ended`, a background hook, as 'system'). Finding it reads nothing but memory and never waits on a listener.

akasa knows nothing about what a lease is for. A host keys its own state on the instance id and asks `lease_is_live`.
Leases live in memory: a restart ends them all.
"""
import math
import secrets
import threading
import time
import typing
import uuid

from akasa.context import execution_frame, get_current_baggage, resolve_active_tenant

DEFAULT_IDLE_SECONDS = 1800.0
LEASES_KEY = "_leases"  # in an execution context's baggage: the ids of the lease instances the work there runs under
# How long a run may hold a lease before it counts as failed. Placeholders until measured (the owner's call, 12-20).
RUN_DEADLINES = {"job": 3600.0, "hook": 600.0, "write": 300.0}

_LOCK = threading.RLock()
_LEASES: typing.Dict[str, typing.Dict[str, typing.Any]] = {}  # live instances by id
_CURRENT: typing.Dict[typing.Tuple[str, str], str] = {}  # (workspace, name) -> its live instance's id
_HOLDS: typing.Dict[str, typing.Dict[str, typing.Any]] = {}  # open holds by token
_CLOCK: typing.Callable[[], float] = time.monotonic
_WALL: typing.Callable[[], float] = time.time
_ANNOUNCER: typing.Optional[typing.Callable[..., None]] = None
_OVERRUN_REPORTER: typing.Optional[typing.Callable[..., None]] = None


class LeaseError(ValueError):
    """A lease call with a name, workspace, timeout, deadline or id akasa can't use."""


def _plain(part: typing.Any) -> bool:
    return isinstance(part, str) and bool(part.strip()) and "/" not in part and "#" not in part


def is_lease_id(value: typing.Any) -> bool:
    """Whether `value` is shaped like a lease instance's id: '<workspace>/<name>#<instance>'."""
    if not isinstance(value, str):
        return False
    workspace_id, slash, rest = value.partition("/")
    name, hash_, instance = rest.rpartition("#")
    return bool(slash and hash_ and _plain(workspace_id) and _plain(name) and instance.isalnum())


def _seconds(value: typing.Any, what: str, allow_zero: bool = False) -> float:
    number = None
    if not isinstance(value, bool) and isinstance(value, (int, float)):
        try:
            number = float(value)
        except OverflowError:
            number = None
    if number is None or not math.isfinite(number) or number < 0 or (number == 0 and not allow_zero):
        raise LeaseError(f"{what} must be a positive, finite number of seconds, not {value!r}.")
    return number


def acquire_lease(name: str, *, workspace_id: typing.Optional[str] = None,
                  idle_timeout: float = DEFAULT_IDLE_SECONDS) -> str:
    """Returns the id of the name's live instance in the workspace, renewed with the new timeout (and taken back, if it
    was released); when the name has none, starts a new instance with a new id. Neither the name nor the workspace may
    hold a '/' or a '#', so an id names one instance."""
    if not _plain(name):
        raise LeaseError(f"A lease needs a name without '/' or '#', not {name!r}.")
    timeout = _seconds(idle_timeout, "A lease's idle timeout")
    wid = workspace_id or resolve_active_tenant("default")
    if not _plain(wid):
        raise LeaseError(f"A lease needs a workspace without '/' or '#', not {wid!r}.")
    with _LOCK:
        lease_id = _CURRENT.get((wid, name))
        ended, overruns = _settle([lease_id] if lease_id else [])
        if lease_id not in _LEASES:
            lease_id = f"{wid}/{name}#{secrets.token_hex(8)}"
            _LEASES[lease_id] = {"workspace_id": wid, "name": name, "held_until": 0.0}
            _CURRENT[(wid, name)] = lease_id
        _LEASES[lease_id].update(idle_timeout=timeout, last_activity=_CLOCK(), released=False)
    _announce(ended, overruns)
    return lease_id


def renew_lease(lease_id: str) -> bool:
    """Records activity on a live instance (its idle clock starts again). False when it isn't live: an instance that
    has lapsed or been released stays ended, and the host takes the name anew with `acquire_lease`."""
    if not is_lease_id(lease_id):
        return False
    with _LOCK:
        ended, overruns = _settle([lease_id])
        lease = _LEASES.get(lease_id)
        renewed = lease is not None and not lease["released"]
        if renewed:
            lease["last_activity"] = _CLOCK()
    _announce(ended, overruns)
    return renewed


def release_lease(lease_id: str, *, wait_for_work: bool = True) -> None:
    """The host is done with the instance. With `wait_for_work` (the default) it ends once no run holds it (at once
    when none does); without, it ends now, whatever still runs under it."""
    if not is_lease_id(lease_id):
        return
    with _LOCK:
        ended, overruns = _settle([lease_id])
        lease = _LEASES.get(lease_id)
        if lease is not None:
            lease.update(released=True, released_at=_CLOCK())
            if not wait_for_work:
                lease["force_end"] = True
            more_ended, more_overruns = _settle([lease_id])
            ended, overruns = ended + more_ended, overruns + more_overruns
    _announce(ended, overruns)


def lease_is_live(lease_id: str) -> bool:
    """Whether the instance is live: renewed within its idle timeout, or held by a run within its deadline, and not
    ended."""
    if not is_lease_id(lease_id):
        return False
    with _LOCK:
        ended, overruns = _settle([lease_id])
        live = lease_id in _LEASES
    _announce(ended, overruns)
    return live


def lease_info(lease_id: str) -> typing.Optional[typing.Dict[str, typing.Any]]:
    """A live instance's workspace, name, idle timeout, seconds idle, whether it was released, and how many runs hold
    it by kind ('job', 'hook', 'write'); None when it isn't live."""
    if not is_lease_id(lease_id):
        return None
    with _LOCK:
        ended, overruns = _settle([lease_id])
        lease = _LEASES.get(lease_id)
        info = None
        if lease is not None:
            holds = {kind: 0 for kind in RUN_DEADLINES}
            for token in lease.get("holds", ()):
                holds[_HOLDS[token]["kind"]] += 1
            info = {"id": lease_id, "workspace_id": lease["workspace_id"], "name": lease["name"],
                    "idle_timeout": lease["idle_timeout"], "idle_seconds": max(0.0, _CLOCK() - lease["last_activity"]),
                    "released": lease["released"], "holds": holds}
    _announce(ended, overruns)
    return info


def sweep_leases(workspace_id: typing.Optional[str] = None) -> typing.List[str]:
    """Ends every instance (of one workspace, or all) whose time is up, ends the holds past their deadlines, announces
    and reports each, and returns the ended instances' ids."""
    with _LOCK:
        ids = [lid for lid, lease in _LEASES.items() if workspace_id is None or lease["workspace_id"] == workspace_id]
        ended, overruns = _settle(ids)
    _announce(ended, overruns)
    return [end[0] for end in ended]


class carry_lease:
    """Runs the block under the instance (added to the execution context's baggage, beside any it already carries), so
    the work started there carries it too. Carrying a lease neither renews nor takes it."""

    def __init__(self, lease_id: str):
        if not is_lease_id(lease_id):
            raise LeaseError(f"Not a lease id: {lease_id!r}.")
        self._frame = execution_frame(baggage={LEASES_KEY: sorted(set(current_leases()) | {lease_id})})

    def __enter__(self):
        return self._frame.__enter__()

    def __exit__(self, *exc):
        return self._frame.__exit__(*exc)


def current_leases() -> typing.Tuple[str, ...]:
    """The ids of the lease instances the active execution context's work runs under."""
    return leases_in(get_current_baggage())


def leases_in(baggage: typing.Any) -> typing.Tuple[str, ...]:
    """The lease ids an execution context's baggage carries (an empty tuple for anything malformed)."""
    carried = baggage.get(LEASES_KEY) if isinstance(baggage, dict) else None
    if not isinstance(carried, (list, tuple)):
        return ()
    return tuple(sorted({lid for lid in carried if is_lease_id(lid)}))


def without_leases(baggage: typing.Any) -> typing.Dict[str, typing.Any]:
    """The baggage with its leases taken out: for work that runs as no one (a recurring job)."""
    return {k: v for k, v in baggage.items() if k != LEASES_KEY} if isinstance(baggage, dict) else {}


def lease_clock() -> float:
    """The clock lease times are kept on (monotonic seconds): for a run's owner that counts down a deadline."""
    return _CLOCK()


def hold_for_work(baggage: typing.Any, kind: str, what: str, *, deadline: typing.Optional[float] = None,
                  on_overrun: typing.Optional[typing.Callable[[bool, typing.List[str]], None]] = None
                  ) -> typing.Optional[str]:
    """For whoever queues work (the event bus, the VFS write queue, the workers): one run holds the live instances its
    baggage carries until `end_hold`, or until `deadline` seconds from now (the kind's default when None) have passed.
    Each instance is settled first, so one that has already ended is not held. Past the deadline the run counts as
    failed and the hold ends as of the deadline. Once per hold, the overrun goes to `on_overrun(still_running,
    lease_ids)` when given (the run's owner reports it with `report_overrun` and may cancel it; it must not block),
    and is otherwise reported here (`what` names the run). Returns the hold's token, or None when it holds nothing."""
    if kind not in RUN_DEADLINES:
        raise LeaseError(f"A hold's kind is one of {sorted(RUN_DEADLINES)}, not {kind!r}.")
    seconds = RUN_DEADLINES[kind] if deadline is None else _seconds(deadline, "A run's deadline", allow_zero=True)
    carried = leases_in(baggage)
    if not carried:
        return None
    with _LOCK:
        ended, overruns = _settle(carried)
        held = frozenset(lid for lid in carried if lid in _LEASES)
        token = None
        if held:
            token = uuid.uuid4().hex
            _HOLDS[token] = {"leases": held, "kind": kind, "what": what, "deadline": seconds,
                             "deadline_at": _CLOCK() + seconds, "on_overrun": on_overrun}
            for lid in held:
                _LEASES[lid].setdefault("holds", set()).add(token)
    _announce(ended, overruns)
    return token


def held_by(token: typing.Optional[str]) -> typing.FrozenSet[str]:
    """The live instances a hold still holds: none once its run has ended, it was found past its deadline, or all its
    instances were ended by force."""
    with _LOCK:
        hold = _HOLDS.get(token) if token else None
        return hold["leases"] if hold else frozenset()


def end_hold(token: typing.Optional[str]) -> None:
    """The run is over, however it ended. A hold only delays a lapse, so an instance it was the last hold on ends now
    if it is released or idle past its timeout; the end is not activity. A run that ended past its deadline counts as
    ended at its deadline, and is reported."""
    if not token:
        return
    with _LOCK:
        hold = _HOLDS.get(token)
        overruns = []
        if hold is not None:
            late = _CLOCK() > hold["deadline_at"]
            _drop_hold(token, min(_CLOCK(), hold["deadline_at"]))
            if late:
                overruns.append(dict(hold, still_running=False))  # done already: reported, nothing to cancel
        ended, more = _settle(sorted(hold["leases"]) if hold else [])
    _announce(ended, overruns + more)


def end_holds_in(payloads: typing.Iterable[typing.Any]) -> None:
    """For a queue whose payloads each carry their hold under '_lease_hold' (the VFS write queue): ends each payload's
    hold, once, taking it out of the payload."""
    for payload in payloads:
        if isinstance(payload, dict):
            end_hold(payload.pop("_lease_hold", None))


def _drop_hold(token: str, ended_at: float) -> None:
    """Takes a hold off every instance it held, each recording when its last hold ended."""
    hold = _HOLDS.pop(token)
    for lid in hold["leases"]:
        lease = _LEASES.get(lid)
        if lease is not None:
            lease.get("holds", set()).discard(token)
            lease["held_until"] = max(lease["held_until"], ended_at)


def _settle(lease_ids: typing.Iterable[str]) -> typing.Tuple[list, list]:
    """Under the lock: ends the holds on these instances that are past their deadlines, then ends each instance whose
    time is up. Returns (ends, overruns) for `_announce`, which runs outside the lock. Reads nothing but memory."""
    now = _CLOCK()
    ended, overruns = [], []
    for lid in lease_ids:
        lease = _LEASES.get(lid)
        if lease is None:
            continue
        for token in sorted(lease.get("holds", ())):
            hold = _HOLDS[token]
            if now > hold["deadline_at"]:
                _drop_hold(token, hold["deadline_at"])
                overruns.append(dict(hold, still_running=True))
        if lease.get("force_end"):
            ended.append(_end(lid, "released", lease["released_at"]))
        elif not lease.get("holds"):
            due = lease["released_at"] if lease["released"] else lease["last_activity"] + lease["idle_timeout"]
            if now > due or (lease["released"] and now >= due):
                ended.append(_end(lid, "released" if lease["released"] else "lapsed", max(due, lease["held_until"])))
    return ended, overruns


def _end(lease_id: str, reason: str, ended_at: float) -> typing.Tuple[str, str, str, str, float]:
    lease = _LEASES.pop(lease_id)
    key = (lease["workspace_id"], lease["name"])
    if _CURRENT.get(key) == lease_id:
        _CURRENT.pop(key)
    for token in list(lease.get("holds", ())):  # a forced end: the runs go on, holding nothing
        hold = _HOLDS.get(token)
        if hold is not None:
            hold["leases"] = hold["leases"] - {lease_id}
            if not hold["leases"]:
                _HOLDS.pop(token)
    return lease_id, reason, lease["workspace_id"], lease["name"], ended_at


def set_lease_announcer(announcer: typing.Optional[typing.Callable[..., None]]) -> None:
    """DI Interface: the event bus (Ring 1) registers how an ended instance is announced: called with lease_id, name,
    reason, workspace_id and ended_at (wall-clock seconds). It must queue the announcement, never wait on a listener;
    the bus announces it as 'system', carrying no lease, whatever execution context found the end."""
    global _ANNOUNCER
    _ANNOUNCER = announcer


def set_overrun_reporter(reporter: typing.Optional[typing.Callable[..., None]]) -> None:
    """DI Interface: the event bus (Ring 1) registers how a run past its deadline is reported: called with what (the
    run), kind, deadline (seconds), lease_ids, workspace_id and outcome (what became of the run). It must queue the
    report as 'system', never wait (not even on the host's workspace router)."""
    global _OVERRUN_REPORTER
    _OVERRUN_REPORTER = reporter


def report_overrun(what: str, kind: str, deadline: float, lease_ids: typing.Iterable[str], outcome: str) -> None:
    """Reports a run that held leases past its deadline, once to each workspace whose lease it held."""
    reporter = _OVERRUN_REPORTER
    lease_ids = sorted(lease_ids)
    if reporter is None:
        return
    for workspace_id in sorted({lid.partition("/")[0] for lid in lease_ids}):
        reporter(what=what, kind=kind, deadline=deadline, lease_ids=lease_ids, workspace_id=workspace_id,
                 outcome=outcome)


def _announce(ended: list, overruns: list) -> None:
    """Outside the lock: announces each end, and hands each overrun to its run's owner (or reports it)."""
    for hold in overruns:
        lease_ids = sorted(hold["leases"])
        try:
            if hold["on_overrun"] is not None:
                hold["on_overrun"](hold["still_running"], lease_ids)
            else:
                report_overrun(hold["what"], hold["kind"], hold["deadline"], lease_ids,
                               "it can't be stopped, and runs on." if hold["still_running"] else "it has ended.")
        except Exception:  # the run's owner failed; the hold has ended all the same, and the ends below still go out
            pass
    announcer = _ANNOUNCER
    if announcer is None:
        return
    for lid, reason, wid, name, ended_at in ended:
        announcer(lease_id=lid, name=name, reason=reason, workspace_id=wid, ended_at=_WALL() - (_CLOCK() - ended_at))


def reset() -> None:
    """Forgets every instance and hold (test isolation and a reset of the host's state)."""
    with _LOCK:
        _LEASES.clear()
        _CURRENT.clear()
        _HOLDS.clear()


def _set_clock(clock: typing.Optional[typing.Callable[[], float]]) -> None:
    """Tests: replaces the monotonic clock (None puts it back)."""
    global _CLOCK
    _CLOCK = clock or time.monotonic
