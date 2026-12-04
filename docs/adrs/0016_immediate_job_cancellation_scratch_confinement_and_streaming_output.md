# ADR 0016: Immediate-Job Cancellation, Job-Owned Scratch Confinement, Streaming Process Output, and Ring 4 Settings Extraction

* **Status:** Accepted
* **Date:** 2026-12-04
* **Scope:** Akasa Process Runner, Worker Engine, Ephemeral Scratch Confinement, Settings Module, & Fitness Governance

## Context
Host applications running long-lived background tasks (such as builds, test suites, or verification runs) on top of Akasa needed four substrate capabilities without leaking domain logic into Tier 1:
1. **Immediate-Job Cancellation**: `cancel_job()` only removed recurring scheduled jobs from the `jobs` table; `immediate_jobs` had no cancellation lifecycle or mechanism to terminate an active child process tree.
2. **Streaming Process Output**: `execute_binary()` buffered `stdout`/`stderr` in memory via `subprocess.PIPE`, preventing callers from tailing live logs of running jobs.
3. **Job-Owned Scratch Directories & Ranged Reads**: Workers needed isolated scratch directories inside `<tenant_control_dir>/cache/` with automatic TTL cleanup and safe byte-offset UTF-8 file reading, without weakening `ASYNC_VFS_PIPELINE_COMPLIANCE` across the rest of the kernel.
4. **Module Boundaries & Test Kit Isolation**: `akasa/extension.py` combined Flask routing with multi-scoped settings/store persistence, and adopting `kiemma` for test suites required a static guardrail preventing test-kit imports in production code.

## Decision
1. **Immediate-Job Cancellation (`akasa/workers/__init__.py`, `akasa/process.py`, `akasa/extension.py`)**:
   - Added `cancel_immediate_job(job_id, workspace_id=None)` (SDK: `ctx.jobs.cancel_immediate(job_id)`), transitioning `pending` or `processing` rows in `immediate_jobs` to `cancelled` and calling `mark_job_cancelled(job_id)` to kill active child process trees for `processing` jobs.
   - Added `JobCancelledError`, `is_job_cancelled`, `clear_job_cancelled`, and `akasa.process.reset()` (invoked by `workers.reset()`).
2. **DI-Bound Streaming Output (`akasa/process.py`, `akasa/workers/scratch.py`)**:
   - Added `set_job_output_opener(opener_fn)` in `akasa/process.py` (bound to `open_job_output` by `akasa/workers/__init__.py`) so `akasa/process.py` never imports `akasa.workers`.
   - Extended `execute_binary(..., output_path=None)` to stream `stdout` and `stderr` directly to a validated job-owned output file handle, rejecting `popen=True` with `output_path`.
3. **Job-Owned Scratch Confinement & Ranged File Reads (`akasa/workers/scratch.py`)**:
   - Whitelisted `scratch.py` in `VFS_WRITE_WHITELIST` as the single module outside `vfs.py` permitted raw writes strictly inside `<tenant_control_dir>/cache/` and active (unexpired) `ephemeral_artifacts` directories.
   - Added `create_scratch_dir`, `write_scratch_files`, `remove_scratch_dir`, `write_scratch_file`, `open_job_output`, and `read_file_range` (handling split multi-byte UTF-8 sequences and invalid bytes).
   - Extended `sweep_ephemeral_artifacts` to unlink expired symlinks without touching targets, remove expired directories, and prune old `cancelled` immediate jobs.
4. **Ring 4 Settings Extraction & Fitness Guardrail (`akasa/settings.py`, `tests/fitness/rules_python.py`)**:
   - Extracted `SettingsManager`, `StoreManager`, `MASKED_SECRET_SENTINEL`, and `get_registered_settings_schemas` into Ring 4 `akasa/settings.py`, re-exporting them from `akasa/extension.py`.
   - Added `KIEMMA_IMPORT_ISOLATION` to `KernelFitnessVisitor` to ban `kiemma` imports in production code.

## Consequences
* Long-running immediate jobs can be cancelled deterministically without leaving orphaned child processes.
* Callers can stream and tail live process output safely within active job-owned folders.
* Raw filesystem writes for ephemeral scratch remain strictly confined to `akasa/workers/scratch.py` and tenant cache directories.
* Production code is statically guarded against importing the `kiemma` test kit.
