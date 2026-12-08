# ADR 0017: Origins and Authority

* **Status:** Accepted
* **Date:** 2026-12-07
* **Scope:** Execution Context, Capability Registry, Settings and Configuration Files, Master Key, Worker Engine, VFS Pipeline

## Context
Every execution frame already carried an `origin` (ADR 0014), but the kernel used it in only a few places, and it did not always mean who started the call:
1. **Origins were invented.** A frame with no caller took its transport's default (`HTTP` → `ui`, `CLI` → `cli`, `IPC` → `internal`, `WORKER` → `worker`), so code that opened a bare frame in a thread acted as a person.
2. **Origins were dropped.** The VFS commit thread emitted `vfs_mutated` with no origin, so hooks reacting to a machine's file save ran as `worker`. Raw threads lose context variables. A caller-supplied `_origin` survived job submission from no frame. Recurring and delayed jobs kept a person's origin forever. Coalescing by name joined jobs across origins.
3. **No single check.** Whether a machine could call a route was a host-side list (`mcp_expose`) merged across methods, and nothing in `ctx.call` or the HTTP wrapper enforced it.
4. **The master key was a settings default.** The security schema served it as a field's `default`; reading any schema created a key; saving settings could rotate it; rotation left undecryptable values stranded; reading a plaintext secret wrote the file.

## Decision
1. **Every call carries an origin, inherited, never invented** (`akasa.context`). Three classes: human (`ui`, `cli`), system (`system`: the host's own upkeep), machine (`mcp`, `routine`, `agent`, `public`, `external`, `scheduled`). `origin_class()`; one permission table, `ORIGIN_PERMISSIONS`, that every check reads. Entry points name the origin: the token gate `ui` (and `public`), `akasa.boot()` `system`; the HTTP route wrapper invents none. A blank origin is a missing one. A missing origin is a bug: `MissingOriginError` under test mode, reported once per call site otherwise, and treated as machine.
2. **Hand-offs keep it.** Queued VFS writes carry their writer's origin and baggage; the commit thread writes under them and emits `vfs_mutated` as runs of one writer, in order, on one background thread (`emit_background_in_order`). `start_thread` and `start_timer` copy the starter's context for one-off work; a long-lived loop serving many callers starts clean and runs each item under its own origin. Job arguments must be a JSON object; submission always discards `_origin` and stamps the real one; deferred jobs, and rows stored before origins, run as `scheduled`; coalescing compares origin classes, with `public` kept apart.
3. **Per-method audience, one predicate.** `route(..., audience="machine"|"human"|{method: audience})`; `is_machine_callable(cap_id, method=None)`; `ctx.call` and the HTTP wrapper refuse any method not declared `machine` (an unknown method or missing spec included; `HEAD` is checked as `GET`) for a non-human origin before the handler runs, and the handler sees the method that was checked. Settings and schema routes are human-only.
4. **Configuration and secrets.** `SettingsManager.set/update` and writes to configuration files need `write_configuration` (people, `system`); `secrets.json`, secure fields and repeaters with secure item fields need `write_secret` (people). Configuration files are recognised by path (their names directly inside a control directory, case-folded; the home directory's control directory counts), a host names its own secret files with `register_secret_file_name`, and the VFS write entry points apply the same check. Reading never writes.
5. **Master key.** `describe_master_key()` (no creation), `reveal_master_key()` and `rotate_master_key(new_key=None)` (human only; one lock with every secret write; nothing written unless every vault reads and decrypts; each key a vault may still need is kept until every vault is written and read back). The security extension moved to `akasa/security.py` with human-only `security/key/reveal` (`no-store`) and `security/key/rotate`.

## Consequences
* A host's MCP tool list, MCP call path and routine ban can be one answer (`is_machine_callable`).
* Machines can no longer read or write settings through the settings routes, write configuration files or secrets, or reveal or rotate the key.
* Code and tests that write settings or submit jobs with no frame now fail under test mode; they must say who is acting (an explicit `cli`, `ui` or `system` frame).
* `rotate_master_key`'s signature and return value changed (breaking).
* Hosts holding machine-originated configuration changes for review (rather than refusing them) is a later step built on the same classes.
