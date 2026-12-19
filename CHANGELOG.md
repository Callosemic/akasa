# CHANGELOG

<!-- version list -->

## Unreleased

### Features

- **vfs**: File identity, with two entry points that never guess what a string is: `file_identity(uri,
  workspace_id)` takes a URI only (or, with `is_absolute_artifact`, a real absolute host path), and
  `path_identity(path, workspace_id)` takes a real absolute filesystem path only; each raises `UnresolvablePath`
  (`kind: invalid`) for anything else, a relative path included. Both give the same identity for the same file:
  the real file, every link followed, case folded below the mount point of a case-insensitive volume (detected per
  volume; `set_case_probe` replaces the probe), names composed (NFC) when folded, a new file as its folder's real
  path plus its name. Every identity says where it lives: `.volume` (the deepest mounted volume holding it, such as
  `vfs://alpha`) and `.uri` (its canonical URI there), both `None` outside every volume. On a folding volume `.real`
  and `.uri` are spelled as on disk, so equal identities carry one URI. `FileIdentity` is a `str` that compares,
  hashes and pickles by value and has `contains()` for folders. An identity is not permission to write the file.
  The mount table owns which volumes exist and has a generation that every change moves (`mount_volume`, the
  `vfs_mount_missing` hook's lazy mounts, a host popping or clearing it). The volumes' root identities are cached on
  that generation (and each mount folder's real path and the `stat` of what it resolves to, so a re-pointed link is
  seen); a write-door pass, or a queued write at commit, reuses them while the generation stands. A mount that
  changes nothing (an equal folder value) leaves the generation alone. The table also counts each workspace's real
  changes. Every identity of a pass is located under one state of the workspace's own mounts: when a lookup changes
  them (a mount, or a change undone within the pass), the pass is located again (at
  most three times; a pass whose volumes keep changing is refused, `kind: unresolvable`); other workspaces' mounts
  never relocate it. When volumes share a folder, an
  identity is labelled with the URI's own volume (`path_identity`, which has no URI, labels a tie in mount order).
- **vfs**: The one write door. `execute_vfs_batch(workspace_id, operations)` resolves every path of every operation
  to its identity, calls the write gate once over all of them, checks protected targets by identity, and queues the
  batch only if every operation passes; otherwise nothing is staged and `VFSBatchRefused` names each refused path.
  `execute_vfs_save`, `execute_vfs_delete`, `execute_vfs_move`, `execute_vfs_bulk` and `VFSTransaction` (inside a
  transaction too) pass the same check (`akasa.vfs_guard.check_write_batch`). A transaction commits through
  `execute_vfs_batch`, one buffered write or several.
- **vfs**: Rechecked at commit: each queued write carries the identities its check saw, and the commit worker
  resolves its paths again just before running each one, a batch's operations included (a batch is also rechecked
  whole before any of it runs). If a path now names another file (a link swapped after the check), or a move would
  now land on a protected target, the write is not run and its ticket fails ("Write refused at commit"); in a batch
  the rest of it is not run either. Identities only, no `O_NOFOLLOW`: the window between recheck and write is
  narrowed, not closed.
- **vfs**: A volume's root is never deleted or moved (nor removed as a save's `delete_source`), in any spelling
  (`vfs://alpha/`, `vfs://alpha/.`, `vfs://alpha/sub/..`, a link to it, a folder holding it): refused, 403,
  `kind: volume_root`. Every mounted volume of the workspace counts, read after every path is located (a volume
  mounted on first use is a root on its first touch) and again at commit (a volume mounted since the check counts).
- **vfs**: In one batch, an operation that removes or lands a folder over another operation's file is refused (403,
  `kind: overlap`): a delete or move of a folder, where a moved folder lands, a save's `delete_source`. A save's
  `delete_source` that is a folder is refused too (a save removes one old file); one whose identity is the saved
  file's (another spelling on a folding volume) is dropped. Two operations on the same identity run in order.
- **vfs**: The protected check covers folders and landings: deleting or moving a folder that holds a protected file,
  and moving a file or folder so that something lands on a protected name, go to the protected-write handler (or are
  refused without one). A move's destination counts as a folder when it is one on disk, or when another operation
  of the batch writes into it. The write gate gets where a move lands, not only its destination folder.

### Breaking Changes

- **vfs**: The write authorizer (`set_vfs_write_authorizer`) is called with identities (`FileIdentity`), once per
  write or batch, not with the paths the router resolved; `authorize_vfs_write(*paths)` turns each path into its
  identity first and refuses (`PermissionError`) a path with none, such as a relative one. On a case-insensitive
  volume an identity's value is case folded, so it may not equal a path the host resolved itself: hosts must
  compare identities only with akasa's comparison (`==` between identities) and `contains()`, never against paths
  they resolved. The authorizer gets every identity of a batch in one call: a host rule must judge each path, and
  must never let one path (a protected one, say) exempt the whole call. A folder's identity stands for what it holds
  (a folder delete or move is not expanded file by file), so a rule guarding a file must test `contains` both ways.
  A batch it refuses is asked again path by path only to name what it refused.
- **vfs**: Nothing guesses what a string is. The write door refuses a bare, scheme-less path (`alpha/sub/a.txt`,
  `/alpha/x`) or an empty scheme (`://alpha/x`) with 400, `kind: invalid`, instead of reading it as
  `vfs://alpha/...`; the public `resolve_physical_path` answers `None` for one, a transaction's `read` raises
  `ValueError` and its `walk` lists nothing (its `walk` also skips what a different driver volume holds, lists a
  file link only when the router serves it, and lists what no mounted volume holds); hosts turn such a path into a URI at their own boundary. With `is_absolute_artifact`, a path must be absolute (a relative one is no longer read
  as a URI; `save_json_config` with a relative path is refused). `identity_of_physical` is private
  (`akasa.vfs_identity._identity_of_physical`, no longer exported from `akasa.vfs`) and refuses relative paths and
  URIs; use `path_identity`. `ExtensionContext.resolve_path(filepath, *, real_path=False)` guesses no
  more either: it resolves a canonical URI through `resolve_physical_path`, and with `real_path=True` (keyword only)
  also a real absolute path, by the one entry point (`path_identity` gives its canonical URI, which is resolved the
  same way, so a volume's own driver decides; never re-anchored by the artifact rule); it answers `None` for a bare or
  relative path (`alpha/x`, `/alpha/x`), an empty scheme or a real path outside every volume. Its flag is renamed:
  `is_absolute_artifact` is gone from `resolve_path` (no alias; pass `real_path=True`). The write side's
  `is_absolute_artifact` keeps the artifact rule. It used to read `alpha/x` as `vfs://alpha/x`.
- **vfs**: A write whose path doesn't resolve when it is asked for (unmounted volume, `..` above the volume, a NUL
  byte) is refused then with no ticket (400), instead of being queued to fail at commit; `execute_vfs_bulk` lists it
  under `refused`. A write through a link out of every volume is refused (403, `kind: outside_volume`). A link into
  another mounted volume of the workspace is that volume's file, written and checked as such, but only when that
  volume is served by the default driver. A path is judged by the deepest volume it lands in: one that lands in a
  *different* volume with its own driver than the one its URI names (nested in it, through a link, or a new file in
  a linked folder) is refused the same way (that driver is not asked; reads that way name nothing too). A volume's
  own driver always serves its own folder, including drivers that extend or delegate to `DefaultVFSDriver`, and a link
  out of such a volume is `outside_volume` (403) as from a default one. When volumes share a folder, every one of them must be the URI's own or default-served (the tie rule).
- **vfs**: In a `VFSTransaction`, a change to a protected target (save, delete, move, bulk item) is held, not handed
  to the protected-write handler while buffering: the caller gets `buffered`, and the change goes to the handler only
  once the transaction commits, after its writes pass (held changes pass the door again first). A refused
  transaction proposes nothing. The handler's answers are then in the transaction's `protected` list, in order. With
  no handler registered the transaction is refused whole (`VFSBatchRefused`, kind `protected`). A handler gets the
  caller's `data` as given: it must not trust `_` keys or an origin found there. A one-write transaction commits through
  `execute_vfs_batch`, so a refusal at commit raises `VFSBatchRefused` like a transaction of several writes (it used
  to call `execute_vfs_save` and drop its answer, so a refused write went unnoticed); a refusal while buffering
  raises too, and a single buffered move is carried out.
- **vfs**: What is queued for the commit worker carries only akasa's own private keys: a caller's `_`-prefixed keys
  are dropped from a save's data and a bulk item (the protected-write handler still gets the caller's data as given).
  The 202 answers of `execute_vfs_bulk` and `execute_vfs_batch` no longer carry `_identities` (real host paths) or
  `_batch` in `operations`.

### Bug Fixes

- **vfs**: Deleting a path that leads out of its volume (a link to a file outside every volume, or
  `vfs://<volume>/..`) removed the whole volume: the default driver answered the volume's own folder for it. It now
  resolves to `None`, and the write is refused: 403 through a link (`outside_volume`), 400 for `..` above the volume
  (`unresolvable`).
- **vfs**: A save's `delete_source`, a transaction's move and `is_protected_vfs_target` were checked against protected
  targets by URI only, so a link inside a volume pointing at a protected file got around the check.
- **vfs**: The order of the rules: a path refused for what it names (no identity, out of its volume, read-only, a
  volume root) is refused before the protected check, so the handler is never asked about it; inside a transaction,
  delete, move and bulk run the write gate before a protected change is held.
- **vfs**: A move into a folder that an earlier write creates could land on a protected name unchecked: the check
  read the destination as a new file. The landing is worked out with the batch in view, and again at commit.
- **vfs**: A NUL or other byte the host can't put in a path is a refusal (400), not an exception.
- **vfs**: The case probe no longer takes a hard link with the swapped-case name, or a second folder listed under
  that name, for a case-insensitive volume; it probes folders only, and only inside the volume (a volume's root is
  judged by a folder it holds, not by its name in the parent filesystem).
- **state**: The configuration gate reads the disk at an identity's real path (`.real`), not at its folded value,
  which names nothing on a case-sensitive disk (a folder holding a control directory was answered `None`).

### Refactoring

- **vfs**: The volume router (mount table, drivers, `resolve_physical_path`, `file_identity`, `path_identity`,
  `write_identity`) moves to `akasa.vfs_router` (Ring 2), re-exported by `akasa.vfs`; the ws:// driver stays in
  `akasa.vfs`. Keeps `akasa/vfs.py` under its 935-line ceiling.

## v0.15.2 (2026-12-17)

### Bug Fixes

- **vfs**: Machines can't read what git keeps ([#145](https://github.com/Callosemic/akasa/pull/145),
  [`c9873f8`](https://github.com/Callosemic/akasa/commit/c9873f83a9fc56cd58366a805d2252457f86f7dd))

### Documentation

- **akasa_documentation**: Document VFS read gate, read_git permission, and READ_GATE_MANDATE
  ([#145](https://github.com/Callosemic/akasa/pull/145),
  [`1e33a64`](https://github.com/Callosemic/akasa/commit/1e33a64ed6e06cf46d491db12eb42d0e92741daa))

### Refactoring

- **vfs**: Split the in-memory view of file contents into vfs_view
  ([`6d850e8`](https://github.com/Callosemic/akasa/commit/6d850e8af383e41c9a3bd82ef3416de65df8cfd7))

### Testing

- **fitness**: Lower akasa/akasa/vfs.py ceiling to 935
  ([`962207f`](https://github.com/Callosemic/akasa/commit/962207f5cacd746f38ee251f71ff299686c00004))


## v0.15.1 (2026-12-16)

### Bug Fixes

- **vfs**: Machines can't write where git reads commands from
  ([#142](https://github.com/Callosemic/akasa/pull/142),
  [`512fb97`](https://github.com/Callosemic/akasa/commit/512fb9744c5bbb91dcf3a137697063ff93d5c403))


## v0.15.0 (2026-12-13)

### Features

- **vfs**: Write tickets and write outcomes: a write that didn't land says so
  ([#94](https://github.com/Callosemic/akasa/pull/94),
  [`9a25e8a`](https://github.com/Callosemic/akasa/commit/9a25e8aa643e083e876007ffd69970030b9af711))

### Breaking Changes

- **vfs**: Save_json_config returns a ticket and raises VFSWriteRefused or VFSWriteHeld where it
  returned None, and raises ValueError for a path that names no file; SettingsManager.set and
  .update raise VFSWriteNotLanded (VFSWriteError included) when a write didn't land; routes answer a
  held write 202 and a refused one with the refuser's code; execute_vfs_save_physical is now the
  private _commit_save; the 202 bodies of the VFS entry points carry "ticket" or "tickets".


## v0.14.0 (2026-12-08)

### Features

- Origins and authority (what machines may do)
  ([`3345494`](https://github.com/Callosemic/akasa/commit/3345494cf17ae05c5857e99f3096a7c148cb2d7e))

### Breaking Changes

- A frame no longer takes an origin from its transport; machine origins and origin-less calls can no
  longer write settings, configuration files or secrets, or call human-only routes (settings and
  schema routes included); rotate_master_key(new_key=None) is human-only and returns a dict;
  deferred jobs run as 'scheduled'; start_thread takes args/kwargs like threading.Thread; job
  arguments must be a JSON object; an HTTP request with no frame has no origin (it used to be 'ui');
  a host registers its own template words with register_template_vocabulary (akasa no longer
  reserves any).


## v0.13.0 (2026-12-06)

### Bug Fixes

- **workers**: Raise FileNotFoundError from read_file_range on missing files
  ([`99b77c3`](https://github.com/Callosemic/akasa/commit/99b77c349946ad4e0d675ae7f62e70c150166f4d))

### Features

- Job output to file, immediate-job cancel, job scratch folders, akasa.settings (0.13.0)
  ([`652ab92`](https://github.com/Callosemic/akasa/commit/652ab92c5e2c7982d03415b8425abbab5560f2a6))

- **kernel**: Add on_spawn to execute_binary, confine scratch writes and ctx:// ranged reads, adopt
  PYTEST_DISCOVERY_MANDATE
  ([`f45b9fe`](https://github.com/Callosemic/akasa/commit/f45b9feffde93bf86000a461de20114c2b543193))


## v0.12.1 (2026-12-03)

### Bug Fixes

- **hooks**: Make the event-bus barrier wait for running hooks; reset waits for them
  ([`a511029`](https://github.com/Callosemic/akasa/commit/a51102951c61de6326bc6c6197e0971df1766e3a))


## v0.12.0 (2026-12-03)

### Features

- **kernel**: Add is_test_mode() and _schema_migrations column timestamps
  ([`b6f6a10`](https://github.com/Callosemic/akasa/commit/b6f6a108e3d07230680b68cd70868c03710f7ba6))


## v0.11.1 (2026-11-18)

### Bug Fixes

- **db**: Retire pooled connections on other threads after reset
  ([`9f0232e`](https://github.com/Callosemic/akasa/commit/9f0232e6c74ee7cb5ca794a02597ac51a621d5d7))


## v0.11.0 (2026-11-18)

### Bug Fixes

- **db**: Discard id(conn) from applied_schemas on close, so a reused
  ([`30dcadc`](https://github.com/Callosemic/akasa/commit/30dcadcfe8d89124d9ca89a0eacb1f8d4df87184))

### Features

- **kernel**: Read-only public origin, BoundedCache, frame baggage, MemoryVFS
  ([`30dcadc`](https://github.com/Callosemic/akasa/commit/30dcadcfe8d89124d9ca89a0eacb1f8d4df87184))


## v0.10.0 (2026-11-13)

### Features

- **kernel**: Extract patience-diff three-way merge into akasa.merge and add dict-compatible Row
  factory
  ([`e92e6f9`](https://github.com/Callosemic/akasa/commit/e92e6f96169e0934b111b2981a75d57e2dc6e980))


## v0.9.0 (2026-11-10)

### Features

- **db**: Support declarative table constraints and indexes with expanded connection pool
  ([`a94eed7`](https://github.com/Callosemic/akasa/commit/a94eed79a4da6ff57c4ccc121f5ca5cfc87f297d))


## v0.8.0 (2026-11-03)

### Features

- **vfs**: Add protected write policy handler, confirmed writes, and execution origin propagation
  ([`2bf7edc`](https://github.com/Callosemic/akasa/commit/2bf7edced72009546e150141c4857410513a81e0))


## v0.7.0 (2026-11-03)

### Features

- **extension**: Implement recursive dynamic settings schema materialization and align contract
  documentation
  ([`ceec730`](https://github.com/Callosemic/akasa/commit/ceec73066225b5aaaa2ad9b8960c182f211306dd))


## v0.6.1 (2026-10-30)

### Bug Fixes

- **process**: Kill entire process tree on timeout and preserve verbatim shell commands
  ([`62ed29e`](https://github.com/Callosemic/akasa/commit/62ed29ef5408fadb66e23024776b7c0c67249c3e))


## v0.6.0 (2026-10-30)

### Features

- **vfs**: Add host-protected targets, import-shadowing guard, write drainage, and template sys
  namespace
  ([`be6906c`](https://github.com/Callosemic/akasa/commit/be6906caaff3ca9b04f3bd411c1d445db5d185e6))


## v0.5.0 (2026-10-29)

### Features

- **auth**: Add durable stdlib credential store, lazy boot token gate, and guarded worker execution
  settlement
  ([`baf5c0d`](https://github.com/Callosemic/akasa/commit/baf5c0d22b0411fdae78ff2c9adccd2cd9481989))

- **auth**: Durable stdlib credential store, lazy boot token, and guarded worker settlement
  ([`202db33`](https://github.com/Callosemic/akasa/commit/202db33053d3cbb07351bc2ce65128306a1bed80))


## v0.4.0 (2026-10-29)

### Features

- Fail-closed peer classification, dns-rebinding host gate, dag wavefronts, and worker quiesce
  ([`729ce08`](https://github.com/Callosemic/akasa/commit/729ce08f0ca72e3acc3426a13173954706e56eac))

- **auth**: Add peer classification, host validation gate, forwarded header membrane, and test
  sandbox quiescence
  ([`d7ba088`](https://github.com/Callosemic/akasa/commit/d7ba0884ec88b4a6dd4ef5f195650a96825132f6))

- **kernel**: Implement 5-ring acyclic dag, execution-frame contextvars, inter-process file locking,
  and causal parsed-object caching
  ([`7331e32`](https://github.com/Callosemic/akasa/commit/7331e3252ab2043b295d104e54a73b3a043211d1))

- **tests**: Codify 5-ring acyclic dag ast fitness rules and expand kernel verification suite
  ([`b808e94`](https://github.com/Callosemic/akasa/commit/b808e94e5d39e11b569dbc0fba1286a87f5f073d))


## v0.3.0 (2026-10-26)

### Features

- Introduce kernel memory governance, bounded parallel I/O, and secret rotation lifecycle
  ([`2adaf6c`](https://github.com/Callosemic/akasa/commit/2adaf6c9d02e19028fa219eb511e918e720ccfad))

- Introduce kernel memory governance, bounded parallel I/O, and secret rotation lifecycle
  ([`7c82410`](https://github.com/Callosemic/akasa/commit/7c824100d46361d19a92a589dc7b787815f3b991))

- Kernel bootloader lifecycle, vfs 3-way merge, pending write overlay, and substrate purity
  decoupling
  ([`600dc80`](https://github.com/Callosemic/akasa/commit/600dc80eafe7003513cd0d496c2d806cf97cf473))

- **kernel**: Implement vfs micro-batching, dual worker pools, worker signature validation, and
  in-process ipc gateway
  ([`d5cb8db`](https://github.com/Callosemic/akasa/commit/d5cb8db38ac7ca798e88474947c324ee48ccc609))

- **kernel**: Parallel dag orchestration, vfs ram caching, and inter-workspace routing
  ([`64a44bd`](https://github.com/Callosemic/akasa/commit/64a44bd4a0678b92fa46efe47792b1098dfaf1d4))

- **vfs**: Add asynchronous bulk mutation batching and transaction consolidation
  ([`db1cdb8`](https://github.com/Callosemic/akasa/commit/db1cdb87efcb2e7d01a6f1d4209561991c3055d5))


## v0.2.0 (2026-10-15)

### Features

- **workers**: Add pause, resume, and cancellation lifecycle controls to metronome and sdk
  ([`7c6995e`](https://github.com/Callosemic/akasa/commit/7c6995e90448d65862f111179c0f606e6f30e34a))


## v0.1.3 (2026-10-08)

### Performance Improvements

- **db**: Streamline connection pooling and add corrupt DB dump garbage collection
  ([`7b08280`](https://github.com/Callosemic/akasa/commit/7b08280b83303d8bfe6f135a219d62147984d549))


## v0.1.2 (2026-10-06)

### Bug Fixes

- **kernel**: Enforce VFS volume mounting guardrails, auto-purge missing worker callbacks, and
  support gather-only selection expansion
  ([`d6988cf`](https://github.com/Callosemic/akasa/commit/d6988cf957b0f976cc7e4937c8cb81208d228803))


## v0.1.1 (2026-09-24)

### Bug Fixes

- Toml fix
  ([`090d766`](https://github.com/Callosemic/akasa/commit/090d766726ea310641ce494d08b4f0d078b03b8b))


## v0.1.0 (2026-09-24)

- Initial Release
