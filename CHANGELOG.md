# CHANGELOG

<!-- version list -->

## v0.16.0 (2026-12-22)

### Bug Fixes

- **kernel**: Check a write again after its hooks, free a job's row between tries
  ([`93a8f56`](https://github.com/Callosemic/akasa/commit/93a8f56fea855cf23d45436ae95411f6ed2b96c7))

- **vfs**: A move into a folder counts by where it lands
  ([`ab177dc`](https://github.com/Callosemic/akasa/commit/ab177dc2e9d2814f094e06928e976395fbef5407))

### Features

- **kernel**: Add VFS file identity, mount-table generation, and unified write door
  ([`139bab1`](https://github.com/Callosemic/akasa/commit/139bab1ee27b4e512e97dfc11b20416a2ba09380))

- **leases**: Add leases held by queued work, one owner for scheduled job rows
  ([`ddc1326`](https://github.com/Callosemic/akasa/commit/ddc1326e52487456b95e259ebf4681f4fb875d43))

- **vfs**: Protected volumes and folders
  ([`1d9a314`](https://github.com/Callosemic/akasa/commit/1d9a3147c6a4cc134e10dab65cc68b968f75f9aa))

### Breaking Changes

- **leases**: `resume_job` returns False for a row that isn't paused.

- **kernel**: `set_vfs_write_authorizer` receives `FileIdentity` instances once per write or batch;
  bare and empty-scheme paths are refused across VFS entry points and `ctx.resolve_path`, which
  takes keyword-only `real_path`; `VFSTransaction` raises `VFSBatchRefused` on refusal and defers
  protected writes until commit.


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
