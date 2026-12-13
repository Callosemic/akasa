# ADR 0018: Write Tickets and Write Outcomes

* **Status:** Accepted
* **Date:** 2026-12-13
* **Scope:** VFS Pipeline, Configuration Files, Settings, Master Key, Extension Routes

## Context
The VFS commit pipeline (ADR 0004) queues writes and commits them on one background thread; `sync_vfs_barrier` waits for the queue. Before this change a caller could not learn whether its own write landed:
1. **The barrier only waited.** A write that failed on disk passed the barrier like one that landed, so settings, configuration writes and master-key rotation reported success for writes that never reached disk (rotation compensated by reading every vault back).
2. **Failures stayed visible.** A failed delete or move kept being served from the pending overlay, so readers saw a state that was not on disk.
3. **One answer for three outcomes.** `save_json_config` returned `None` whether the file was unchanged, the write was refused, or the host's protected-write handler held it for confirmation (ADR 0012, ADR 0014).

## Decision
1. **Every queued write has a ticket.** The ticket is the write's pending sequence number, returned in the 202 bodies of save, delete and move (`ticket`) and bulk (`tickets`, one per operation, `None` for one not queued). A write with nothing to queue (unchanged on disk with nothing pending above it, or naming no file) has none. `sync_vfs_barrier(workspace_id, timeout, seqs=None)` with tickets raises `VFSWriteError` for any that failed, before the event-bus wait; without them it only waits, as before. Failures are kept in a bounded record (the last 1,024, `akasa/vfs_tickets.py`); a ticket older than the record, never issued, or issued before a kernel reset reads as of unknown outcome, never as succeeded. Another workspace's failure is reported by its ticket alone. Everything a failed write staged is cleared by its ticket, so readers see the disk again.
2. **A write that didn't land is one of three outcomes, all `VFSWriteNotLanded`, exported from `akasa`:** `VFSWriteError` (also an `OSError`: failed at the barrier), `VFSWriteRefused` (also a `PermissionError`, with the refuser's body and status code) and `VFSWriteHeld` (with the holder's answer, such as a change id). The protected-write handler's status code decides between them, over any code in its body.
3. **Writers that promise a result raise.** `save_json_config` returns its ticket, or `None` when nothing needed writing, and raises `VFSWriteRefused` or `VFSWriteHeld`; nothing is cached for a write that didn't land. `SettingsManager.set` and `.update` check their tickets at the barrier, announce `config_mutated` after it, and raise; an update stopped part way still checks and announces the scopes it saved first. `rotate_master_key` checks each vault write by ticket and keeps the previous key when any did not land (the read-back is gone). Extension routes and the settings route answer through one function, `akasa.http_answers.write_failure_answer`: held 202, refused with its code (403 by default), failed 500 without the write's paths.

## Consequences
* Hosts can tell a refused or held configuration change from a saved one, and a settings UI can show a held change as waiting for confirmation (202) rather than saved.
* **Breaking:** `save_json_config` and `SettingsManager` raise where they returned; every host call site must decide what a refusal or a hold means for it. `execute_vfs_save_physical` is now the private `_commit_save`.
* Transactions (`with ctx.vfs:`) do not return tickets or raise yet; that is a later step on the same tickets.
* The guard code moved out of `vfs.py` into `akasa/vfs_guard.py`, and the merge-base store into `akasa/vfs_ancestors.py`, to keep modules under their size ceilings by responsibility.
