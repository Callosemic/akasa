# ADR 0020: Leases

* **Status:** Accepted
* **Date:** 2026-12-19 (revised 2026-12-20: holds belong to runs, leases have instances, a lapse is a fact of time)
* **Scope:** Leases (Ring 1, `akasa/leases.py`), Event Bus (Ring 1), VFS write queue (Ring 2, `akasa/vfs.py`), Workers
  (Ring 3, `akasa/workers/job_leases.py`)

## Context
A host often claims something for a stretch of work: insetu holds a session's read-only files while the session's
agent works on them. Such a claim has to end when the work does, including work that never says it is done (a session
left open, a process that stops), and it has to last as long as the work it started: jobs and background hooks a turn
submitted run after the turn returns. akasa carries a submitter's origin and baggage into those jobs and hooks, but
nothing recorded when they were queued or finished, so a host could not hold a claim for them, and a claim that only
the host could end lasted until the host remembered to end it. Renewal and expiry are a general pattern, not a dev-tool
one, so akasa owns the primitive and the host keeps what the claim is about.

The first build (12-19) read a job's hold from the job ledger. Three seams kept coming back from the checks: a job's
record outlived or fell short of its run (a paused, replaced or restarted row), late work revived a lease that had
already run out, and a lease taken anew was held by work queued for the one before it. The owner settled three
invariants (12-20) that close all three, and this revision builds on them.

## Decision
1. **A lease is held by host code under a name, in a workspace, one instance at a time.**
   `acquire_lease(name, workspace_id=, idle_timeout=)` returns the id of the name's live instance
   (`<workspace>/<name>#<random>`), renewing it with the new timeout (and taking it back, if it was released); when
   the name has no live instance it starts a new one with a new id. A renewal keeps the id; an ended id never comes
   back (invariant 2, 12-20 06:21). Neither the name nor the workspace may hold `/` or `#`, so an id names one
   instance; the timeout must be positive and finite. The other calls answer no for anything that isn't a live
   instance's id. There is no route: a machine reaching akasa over HTTP or MCP can't take one.
2. **Activity keeps it live.** `renew_lease(id)` restarts its idle clock (default 1800 s). Only activity renews; an
   instance that has ended takes no renewal, and the host takes the name anew.
3. **A hold belongs to a run** (invariant 1, 12-20 06:14). `carry_lease(id)` adds the instance to the execution
   context's baggage (`_leases`), so the work started there carries it like the origin. Anything akasa queues on that
   work's behalf takes a hold on the instances it carries when it is queued, and the hold ends when that run ends,
   however it ends. A hold is a token in memory (`hold_for_work`, `end_hold`); nothing about leases is read from the
   job ledger, which is for people and tools. A hold only delays a lapse (12-19 20:10). Every place akasa queues work
   is listed below, holding or excluded on purpose; `tests/unit/test_leases.py` (`QUEUING_POINTS`) fails when a new
   one appears without a choice.

   | Queued work | Lease | The run its hold belongs to |
   | :--- | :--- | :--- |
   | Immediate job (`submit_immediate_job`, chains and DAG steps) | holds | taken at submit, ended when the job's thread is done with it, however it ends; a cancelled job holds until its thread exits (a cancel is cooperative; 12-19 17:38) |
   | Submission coalesced by name into a queued or running job | holds | that job's run (the row named by its id and creation time, whichever workspace queued it): ended with it, under its deadline (nothing once that deadline has passed) |
   | Delayed one-shot (`submit_one_shot_job`, `submit_job` with interval 0) | holds | taken at submit, before the row is written; the row carries the run's id (`_lease_run`) and the metronome hands the run to the thread that starts that row; ended when that thread exits, or when the row is cancelled, replaced or paused before it runs, the row's own run id saying which run that is (12-19 20:10); a one-shot that holds nothing is not kept |
   | Background hook emission | holds | taken when queued, ended in the drainer's `finally` (or at once if a later emission of the batch can't be queued) |
   | Queued VFS write | holds | taken when queued, ended once the commit thread is done with its batch, whatever came of the write, after `vfs_mutated` is queued (no gap); a batch that dies still ends its holds (12-19 17:53) |
   | Recurring schedule (`submit_job`) and its runs | excluded | it outlives the work that made it; its runs are `scheduled` and carry no lease |
   | A scheduled row set back to waiting (`resume_job` on a paused row, the boot and stop re-queues, the re-queue when a workspace's schema is set up again) | excluded | no run was queued on anyone's behalf: a paused one-shot's waiting hold ended when it was paused (a run already going holds until its thread ends), and the re-queues take only rows no run of this process is running (a previous process's); when the row runs again, its run id claims nothing, it carries its instance, and work it starts holds only an instance still live |
   | The kernel's own sweep schedule, the metronome and commit threads | excluded | not a caller's work |
   | `run_parallel`, the event-bus and VFS barriers | excluded | synchronous: the caller waits |
   | `start_thread`, `start_timer`, a child process started with `popen=True` | excluded | a thread, timer or process the host starts is the host's to wait for; a job's own child processes are killed when the job is cancelled |
   | SSE messages, configuration caches | excluded | no work |

   A caller's own `_baggage` and `_lease_run` in a job's arguments are discarded, like its `_origin`, so arguments
   can't pin a lease or claim a run. A run is known by its own random id, never by its job's id or workspace, so a
   replaced row, a caller's `_workspace_id` or workspaces that share a ledger can't hand one run's hold to another.
   Nothing about a lease is decided from the ledger; a cancel, pause or replacement reads the row it changes only to
   learn which run waits in it.

   **A scheduled row has one owner** (12-20 19:34): `akasa/workers/job_leases.py`. Every change to a row of the `jobs`
   table goes through it (written or replaced, marked running, cancelled, paused, resumed, settled when its run ends,
   set back to waiting at boot or stop), and each change is one step with its run's own change, under that row's one
   lock (per job id and ledger file, the file named by its device and inode so two names for one file share it; kept
   while in use; in one process, not across processes). A test fails if any other module writes the table. A new run
   is taken first, so a bad delay (infinite, NaN) or deadline raises with nothing changed; the run waiting in the row
   it replaces, cancels or pauses lets go only once that write has succeeded, and only if it hasn't started; if the
   write fails, the old row keeps its hold. The metronome marks a row running only as it read it (still waiting, the
   same next run time and arguments), and claims its run in the same step: a row replaced, paused or cancelled since
   it was read is left for a later pass, and a change landing during the mark waits for it; if the mark fails,
   nothing changed and the row and its run still wait. Rows are matched by what they hold, NULL included. A run that
   ends settles only the row it started (rescheduled or deleted), in the ledger it was started from, so a replacement
   running by then is left to its own run. A row this process has started belongs to that start (a token per
   start, so an older run of the same id ending never gives up a newer start's row) until its run settles it, even
   while the workers stop: the re-queue at boot, when a workspace's schema is set up again, or at a stop sets back to
   waiting only rows marked running that this process didn't start (decided with the ledger's write lock held), so a
   reopened workspace, a restart of the workers or a re-submission never starts a running row a second time; a row
   whose thread died before settling it stays marked running until a restart; a settle that fails is tried once more,
   and if it fails again it is reported (`system_error`, `ScheduleNotSettled`) and the row stays marked running until
   a restart (12-20 21:11); only the start that owns a row settles it, so after a pause and resume of a running row
   the older run leaves the newer start's row alone; and only a paused row resumes. An
   immediate job's run is taken before its row is written, so a submission coalesced into the row always finds it; a
   join to a run that is ending holds nothing.
   A row that outlives its process (a one-shot waiting across a restart) carries an instance that has ended, so it
   holds nothing and nothing it starts holds anything.
4. **A run has a deadline; past it the run counts as failed** (12-20 06:18). Each hold has the deadline of its run: one
   hour for a job (counted from when it may start, so a delayed one-shot's delay comes first; a job may ask for longer
   with `run_deadline=`), ten minutes for a hook emission, five minutes for a queued write. These figures are
   placeholders until measured. A hold found past its deadline (or ended after it) ends as of the deadline, and the
   run is reported once, as `system` and carrying no lease, to each workspace whose lease held any of its holds (a
   `system_error`, `source="Leases"`, saying what became of the run: cancelled, running on, ended, or never started).
   An owner whose overrun handling fails loses no end notice. A started job is cancelled (`mark_job_cancelled`: its child
   processes are killed, and an immediate job stops at its next check) when its own submitter's leases held it; a
   submission that joined it lets go of its lease and never gets it cancelled, nor does any once the submitter's own
   lease was ended by force (the owner's call, 12-20 17:14); a delayed job that never started just lets go. The cancel
   mark is akasa's, kept by job id: jobs that share an id share it, an older limit outside leases. A hook or a write batch can't be stopped from outside its thread in
   Python, so it is reported and lets go of its lease, but runs on. A job submitted with no live lease has no
   deadline, as before. An error report raised in a `public` execution context stays `public` (the owner's call,
   12-20 17:12); the kernel's own lease notices are `system`. Extensions pass `run_deadline=` through
   `JobManager.submit` and `submit_one_shot`.
5. **A lapse is a fact of time** (invariant 3, 12-20 06:24). An instance ends at the later of its last renewal plus its
   idle timeout and the end of its last hold (a run past its deadline counting as ended at its deadline); a released
   one at the later of its release and the end of its last hold. Nothing after that moment revives it: a renewal
   answers False, and work queued under it holds nothing, because every call settles the instance before it takes a
   hold or a renewal. The host takes the name anew and gets a new instance.
6. **The host can end it.** `release_lease(id)` ends it once no hold remains (at once when none does);
   `release_lease(id, wait_for_work=False)` ends it now.
7. **An end is announced, lazily and without blocking.** `lease_ended` (`lease_id`, `name`, `reason`: `lapsed` or
   `released`, `workspace_id`, `ended_at`: the wall-clock time the end happened) is emitted on the event bus as
   `system`, carrying no lease, once per instance, whichever execution context found the end (a `public` request's
   included). Ends are found when anyone asks (`lease_is_live`, `lease_info`, `renew_lease`, `acquire_lease`, taking a
   hold) or when the host sweeps (`sweep_leases(workspace_id=None)`, on the host's own schedule), so the notice can come
   later than the end, and says when the end was. Finding an end reads nothing but memory and queues the notice; a
   slow or stuck listener delays no lease call. The kernel's own notices (`lease_ended`, the overrun reports) go to
   the workspace they name without asking the host's workspace router (the bus's private `_emit_kernel_notice`), so host code never runs on the lease call's
   thread. An announcement that can't be queued is reported and never raised into the call that found the end.
8. **In memory only.** A restart ends every instance. `reset()` is part of `reset_state()`.

## Consequences
* A host keys its own state on the instance id and asks `lease_is_live`; akasa knows nothing about what a lease is for.
  insetu's session read-only sets are the first user (its write-rules model §3); insetu's write door refuses a session
  write whose instance has ended, and never sooner (12-20 16:14).
* A cancelled job holds until its thread exits, and no longer than its deadline.
* A paused session whose job runs past its idle timeout lapses when that job ends; the host takes a new instance on
  the next activity (insetu re-registers the session and reports what changed).
* A job a lease-carrying hook or job starts carries the instance too, so a chain of work holds it to the chain's end,
  each run under its own deadline.
* An error report (`system_error`) carries no lease. It keeps its execution context's origin, so one raised while a
  `public` request runs is emitted as `public` (a `public` execution context can't be lifted); the lease's own
  announcement is the exception and is always `system`.
* A hung hook or write batch is reported at its deadline and lets go of the lease, but its thread runs on.
* Cost: every lease call is a dictionary lookup and a pass over the open holds, in memory; no lease call reads the
  ledger or waits on a listener.
