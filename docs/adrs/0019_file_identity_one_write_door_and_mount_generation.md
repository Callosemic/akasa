# ADR 0019: File Identity, Mount-Table Generation, and the One Write Door

* **Status:** Accepted
* **Date:** 2026-12-19
* **Scope:** VFS Identity (Ring 0), Volume Router (Ring 2), VFS Guards & Commit Pipeline, State Configuration Gate, Extension SDK

## Context
Prior to `0.16`, VFS resolution and write authorization had five structural gaps:
1. **Path-String Ambiguity:** Entry points guessed whether bare strings (`alpha/x`, `/alpha/x`, `://alpha/x`) were URIs or host paths, and `DefaultVFSDriver` returned the volume's own root directory for links leaving a volume or `..` climbing above it—meaning a delete of such a path could delete the entire volume.
2. **Fragmented Write Checks & Spelling Drift:** `execute_vfs_save`, `execute_vfs_delete`, `execute_vfs_move`, `execute_vfs_bulk`, and `VFSTransaction` each ran separate checks on raw router paths rather than canonical file identities, allowing symlinks, case variants on case-insensitive volumes, folder deletions, or move landings to bypass protected-target or write-gate rules.
3. **Uncontrolled Multi-Operation Transactions:** `VFSTransaction` dispatched single buffered writes to `execute_vfs_save` (dropping refusals and failing on single moves) and multi-write buffers to `execute_vfs_bulk` (partial queuing). Protected mutations inside a transaction were routed to the host handler immediately during buffering, leaking proposals even if the transaction was later refused.
4. **Mount-Table Drift Mid-Pass:** Lazy mounts (`vfs_mount_missing`) or concurrent mount changes during a check pass or between check and commit could leave earlier paths labelled under stale volume roots or let a newly mounted volume root be deleted.
5. **Module Size & Ring Boundaries:** `akasa/vfs.py` combined volume routing, mount state, and the write pipeline, approaching its size ceiling.

## Decision
1. **Ring 0 File Identity (`akasa/vfs_identity.py`):**
   - Added `FileIdentity(str)` (`.real`, `.folded`, `.volume`, `.uri`, `.contains()`) and `UnresolvablePath(ValueError)` (`kind`: `unresolvable`, `outside_volume`, `invalid`).
   - Case sensitivity is probed per volume (by device) using folders inside the volume boundary (`_probe_case_insensitive`, replaceable via `set_case_probe`); unknown defaults to folding (fail closed). Folding composes names (NFC) first and canonicalizes `.real` and `.uri` to on-disk spelling.
   - `_identity_of_physical` is private and accepts only real absolute paths.
2. **Ring 2 Volume Router & Mount-Table Generation (`akasa/vfs_router.py`):**
   - Extracted the mount table, `DefaultVFSDriver`, and resolution functions from `akasa/vfs.py` (re-exported by `akasa.vfs`).
   - `_MountTable` owns all volume mounts under an `RLock`, maintaining a monotonic `generation` and per-workspace real-change counters (`changes_of`). Equal re-mounts leave counters unchanged.
   - `frozen_roots` and `_ROOTS_CACHE` (keyed on generation, probe generation, real path, and `stat`) reuse volume root identities within a pass while reflecting mount or symlink changes immediately.
   - Deepest-volume and tie rules: a path landing in a different volume with its own driver resolves to `None` (and writes fail as `outside_volume`); ties are labelled with the URI's own volume.
   - No entry point guesses what a string is: `file_identity`, `path_identity`, `resolve_physical_path`, `VFSTransaction.read_with_revision`, `walk_uris`, and `ExtensionContext.resolve_path(filepath, *, real_path=False)` reject bare or empty-scheme paths.
3. **The One Write Door & Commit Rechecks (`akasa/vfs_guard.py`, `akasa/vfs.py`):**
   - Every write path passes `check_write_batch`, which locates all paths under one stable state of the workspace's mounts (retrying up to 3 times if `changes_of` moves, otherwise refusing as `unresolvable`), enforces volume-root protection, rejects batch folder overlaps and folder `delete_source` targets, invokes the write gate once over all identities and move landings, and evaluates protected targets across paths, identities, removed folders, and move landings.
   - Added `execute_vfs_batch` (all-or-nothing queuing; raises `VFSBatchRefused` naming each refused path without leaking real paths or protected filenames).
   - `VFSTransaction` commits its buffer (one write or several) through `execute_vfs_batch`, holds protected mutations until commit (amending ADR 0014 Decision 4), re-checks held proposals before committing writes, and exposes handler answers in `vfs.protected`.
   - Queued writes strip caller `_`-prefixed keys (`caller_data`) and carry `_identities`. The commit worker rechecks batches whole (`_stale_batch`) and each operation immediately before execution (`recheck_write`) for identity changes, newly mounted roots, and move landings onto protected targets.
4. **Disk-Path Parity (`akasa/state.py`):**
   - `config_write_permission_for` and `_folded` inspect `.real` via `_on_disk(path)` so folded `FileIdentity` values resolve accurately on case-sensitive disks.

## Consequences
* **Breaking:** The write authorizer (`set_vfs_write_authorizer`) now receives `FileIdentity` instances once per write/batch; hosts must compare via `==` and `.contains()` (both directions for guarded files). Bare paths are refused across VFS read/write entry points and `ctx.resolve_path`; `ctx.resolve_path`'s keyword-only flag is `real_path` (no `is_absolute_artifact` alias). `VFSTransaction` raises `VFSBatchRefused` on refusal and defers protected proposals until commit.
* Links escaping a volume or `..` above a volume can no longer delete the volume root.
* Commit-time rechecks narrow (without eliminating, as `O_NOFOLLOW` is not used) the TOCTOU window between check and physical write.
