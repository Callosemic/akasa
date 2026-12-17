# 02: Akasa Kernel API & Inversion of Control (IoC) Contracts

**Identity**: The Kernel Architect.  
**Mission**: To define the complete, unambiguous external interface contract between the **Akasa** Tier 1 micro-kernel substrate and any host application or extension ecosystem mounted on top of it.

---

## 1. Environment Variables & Boot Configuration

Host applications configure Akasa's spatial physics and runtime diagnostics through four environment variables prior to importing or booting the kernel:

| Environment Variable | Default | Purpose |
| :--- | :--- | :--- |
| `AKASA_CONTROL_DIR` | `".akasa"` | Name of the hidden control plane directory inside the workspace root and user home directory (`~/<control_dir>/master_key.txt`). |
| `AKASA_CONFIG` | *Unset* | Optional absolute path override for the active workspace `config.json`. |
| `AKASA_BOOT_TOKEN` | *Auto-generated* | 32-character hex runtime session token (`BOOT_TOKEN`). When unset, lazily resolves to durable token in `<daemon cwd>/<control dir>/auth/session_token` via `credentials.py`. Anchored in `os.environ` to survive `os.execv()` and reloader restarts. |
| `AKASA_DEBUG` | `"0"` | Set to `"1"` to enable verbose stdout telemetry for VFS physical writes, idempotency drops, and `vfs_mutated` broadcasts. |
| `AKASA_TEST_MODE` | *Unset* | Set to `"1"` by test runners so `is_test_mode()` returns `True` even before `akasa.reset_state()` is called. |

---

## 1.1 Process Governance & Bootloader Lifecycle (`akasa`)

Host applications can wire the full Tier 1 kernel lifecycle via the top-level `akasa` module:

* **`akasa.tune_process_resources()`**: Raises `RLIMIT_NOFILE` to 65,536, bounds glibc arenas (`MALLOC_ARENA_MAX=2`), and sets thread stack size to 1 MB.
* **`akasa.configure(control_dir, proxy_headers=(), allowed_hosts=(), protected_vfs_targets=(), ...)`**: Phase A headless configuration setting control directory, trusted namespaces, extension namespaces, core modules, SSE passthrough events, trusted tunnel suffixes, additional proxy headers, allowed hostnames, and host-protected VFS targets.
* **`akasa.init_app(app: Flask, enforce_host_validation=True, ...)`**: Phase B transport wiring. Attaches `ForceHTTPSProxyFix`, mounts authentication blueprints (`auth_bp`, `security_bp`), enforces DNS-rebinding Host header validation (`421 Misdirected Request`), binds unauthenticated public-allowlist requests (except `/auth/bootstrap`) to `ExecutionFrame(..., origin="public")` (enforcing read-only VFS semantics) and authenticated requests to `origin="ui"` (whoever holds the session token is the person), sets up `@app.teardown_appcontext` SQLite connection purging, injects anti-caching response headers, enforces token gates, and mounts optional SSE streaming routes.
* **Token gate (`init_app`)**: a request carrying the session token runs as `ui`, on a public route too; one without it on a public route runs as `public`; `/auth/bootstrap` opens no frame.
* **`akasa.boot(skip_if_reloader_parent=False)`**: Fires `hooks.emit('system_boot')` under `origin="system"`, gracefully bypassing parent processes during Werkzeug debug reloads.
* **`akasa.reset_state(cwd=None, control_dir=None)`**: Closes pooled database handles, purges JSON/VFS/Ancestor RAM caches, and resets workspace state for isolated test harnesses.

---

## 2. Host Bootstrapping & Dependency Injection (DI)

Because Akasa adheres to the **Blind Substrate Mandate**, the host application injects its domain topology, authorization policies, and volume mounts during startup:

### 2.1 Namespace & Core Module Registration
* **`hooks.register_trusted_namespace(namespace_prefix: str)`**: Registers a Python module prefix (e.g., `'insetu.core.'`) that bypasses per-workspace extension enablement checks on the Event Bus.
* **`hooks.register_extension_namespace(namespace_prefix: str)`**: Registers the host's Tier 3 extension module prefix (e.g., `'insetu.extensions.'`).
* **`hooks.register_sse_passthrough(*event_names: str)`**: Registers high-priority Event Bus hook names (e.g., `'topology_resolved'`) that `hooks.emit()` should automatically serialize and broadcast over `sse_bus`.
* **`hooks.set_workspace_router(router_fn: Callable)`**: Injects a spatial routing function `router_fn(event_name: str, **kwargs) -> Iterable[str]` that maps physical paths or global events to owning `workspace_id`s.
* **`register_core_module(ext_name: str)` (`akasa.utils`)**: Declares a module identifier as a foundational core module so `is_extension_enabled(ext_name)` always returns `True`.
* **`set_tenant_resolver(resolver_fn: Callable[[], Optional[str]])` (`akasa.context`)**: DI Interface registering a transport-agnostic callable to resolve the active tenant ID without Flask request coupling.
* **`hooks.set_hook_authorizer(authorizer_fn: Callable)` (`akasa.hooks`)**: Injects Ring 2 tenant extension enablement evaluation into Ring 1 HookRegistry without upward imports.
* **`hooks.set_thread_cleanup(cleanup_fn: Callable[[], None])` (`akasa.hooks`)**: Injects SQLite connection cleanup into background hook worker threads.
* **`set_db_physics_resolvers(physics_fn, all_workspaces_fn)` (`akasa.db`)**: Injects workspace physics and tenant listing resolvers into Ring 2 database connection pooling.
* **`set_vfs_artifact_path_resolver(resolver_fn: Callable)` (`akasa.vfs`)**: Injects system artifact path resolution into Ring 2 VFS without upward dependencies on state.

### 2.2 VFS Volume & Driver Registration (`akasa.vfs`)
* **`mount_volume(workspace_id: str, scheme: str, volume: str, physical_target: str)`**: Maps a logical `(workspace_id, scheme, volume)` tuple in `_MOUNT_TABLE` to a physical host directory.
* **`register_driver(scheme: str, driver_instance: Any, volume: Optional[str] = None)`**: Registers a custom VFS resolution driver (implementing `.resolve(uri_obj, workspace_id, physical_target) -> Optional[str]`) for an entire URI scheme (e.g., `'ctx'`) or a specific `(scheme, volume)` pair.
* **`set_mount_authorizer(authorizer_fn: Callable)`**: Injects the bilateral peer-to-peer mount policy evaluator `authorizer_fn(target_ws: str, subscriber_ws: str, domain: str, rel_path: str) -> bool` governing read-only `ws://<target_ws>/<domain>/<rel_path>` virtual mounts.
* **`register_protected_vfs_targets(*targets: Union[str, Tuple[str, str]])`**: DI Interface registering host-protected (namespace, basename) targets or paths that VFS mutations (`save`, `delete`, `move`, `bulk`) are prohibited from modifying or shadowing at Python import time.
* **`authorize_vfs_write(*physical_paths)`** / **`authorize_vfs_read(*physical_paths)`** (`akasa.vfs`): The VFS's write gate (configuration and secrets, #142) and read gate (git's files, #145), for a host that writes or reads a file outside the VFS: each raises `PermissionError` when the active origin may not touch one of the paths. `set_vfs_write_authorizer` and `set_vfs_read_authorizer` (`akasa.vfs_guard`) are how Ring 2 state binds them; `config_write_permission_for(path)` and `config_read_permission_for(path)` (`akasa.state`) name the permission a path needs. Git's files are anything under or named `.git` in any spelling, git's credential store (`.git-credentials`) and the user's git config. A git folder with another name (a separate git dir, a bare repository inside a mounted folder) isn't recognised: a folder's contents can't decide it, since a machine could write them. `MemoryVFSTransaction` (in memory), `walk()` (names only) and the host primitive `read_cached_physical_text` don't pass the read gate.
* **`set_protected_write_handler(handler: Optional[Callable[[Dict], Any]])`**: DI Interface for the host's policy on mutations that touch a protected target. The handler receives `{action, workspace_id, filepath, dest_path, content, data, origin}` and returns `(body, status)` or a body alone (whose own int `status_code` is then its code, 202 when it has none; a bool is never a code); the caller gets that answer and nothing is written by the VFS. The body's `status` and the handler's status code tell what happened (the code wins: one of 400 or more is a refusal whatever the body says, and a body's own `status_code` never overrides it: under 400 it is dropped from the answer; bulk lists each answer with the request's `filepath` and the handler's code as `status_code`, over any of the body's own): `error` or such a code means refused; `accepted` with no `ticket` means the handler saw the change through and it is on disk (or the file was unchanged); anything else (such as `pending_confirmation`) means held. `save_json_config` raises `VFSWriteRefused` or `VFSWriteHeld` accordingly. Without a handler, every such mutation is refused (403). Bulk operations hand each protected item to the handler and list the answers under `protected`. Inside a `VFSTransaction`, a protected save, delete, move or bulk item is not buffered: it goes to the handler at once and the caller gets its answer.
* **`is_protected_vfs_target(filepath, workspace_id=None, is_absolute_artifact=False) -> bool`**: The guard's own check, for hosts that tell a person in advance that a change will be held. With a workspace it also checks the path the URI resolves to.
* **`execute_confirmed_protected_write(workspace_id, filepath, content=None, data=None) -> (body, status)`**: Writes (or, with `content=None`, deletes) one protected target, skipping the protected-target check for that call only. Read-only mounts, volume resolution and the write queue still apply. Hosts call it only from their human confirmation path.

### 2.3 Flask Blueprints & WSGI Teardown
* **`auth_bp` (`akasa.auth`)**: Exposes `POST /auth/bootstrap` for localhost, IoC hook (`execute_identity_handshake`), and static token authentication handshakes.
* **`security_bp` (`akasa.auth`, defined in `akasa.security`)**: Core `AkasaExtension` whose settings schema shows where the master key lives and its fingerprint (`describe_master_key()`, which creates nothing) and two human-only action fields: *Copy key* (`reveal: true`, `POST security/key/reveal`, answers `{"value": ...}` with `Cache-Control: no-store`) and *Rotate key* (`intent: "danger"`, `POST security/key/rotate`). The key itself never appears in a schema, a settings reply or `host.json`; saving settings never rotates it.
* **`close_thread_connections()` (`akasa.db`)**: Must be registered on `@app.teardown_appcontext` by the host Flask application to deterministically close thread-local SQLite handles after WSGI request completion.

---

## 3. Inversion of Control (IoC) Event Bus Contracts (`akasa.hooks`)

### 3.1 Query Hooks (Emitted by Akasa; Host Returns Data)

| Hook Name | Kwargs Passed by Akasa | Expected Host Return Value |
| :--- | :--- | :--- |
| `execute_identity_handshake` | `request`, `peer: PeerInfo`, `client_ip: str`, `config: dict`, `workspace_id: str` | `{"status": "authenticated", "method": str, "user": Optional[str]}` or `None`. |
| `is_trusted_origin` | `url: str`, `hostname: str`, `workspace_id: str` | `bool` (`True` if the `Origin`/`Referer` hostname is permitted during localhost bootstrap). |
| `mutate_workspace_config` | `cfg: dict` (positional arg 0), `workspace_id: str` | Mutates `cfg` in-place prior to caching in `load_config()`. |
| `request_paths` | `workspace_id: str` | `Dict[str, str]` of domain directory paths merged into `ctx.paths`. |
| `vfs_mount_missing` | `workspace_id: str`, `scheme: str`, `volume: str` | Side-effect hook: host may call `mount_volume()` JIT before `_resolve_physical_path()` returns `None`. |
| `request_vfs_ignore_dirs` | `workspace_id: str` | `List[str]` of directory names (e.g., `['.git', 'node_modules']`) skipped during `ctx.vfs.walk()`. |
| `expand_selection` | `items: list`, `workspace_id: str`, `gather_only: bool` | `List[str]` of expanded canonical URIs (falls back to native VFS walk if `None`). |
| `find_path_candidates` | `query_path: str`, `workspace_id: str`, `**kwargs` | `List[Dict[str, Any]]` of disambiguated file candidates for `ctx.find_path_candidates()`. |
| `register_manifest_signatures` | `workspace_id: str`, `since_ts: float` | `Dict[str, Dict[str, Any]]` mapping domain keys (e.g., `'vfs'`, `'ctx'`) to signature maps in `get_system_deltas()`. |
| `<ext>_settings_updated` | `workspace_id: str` | Optional `{"requires_refresh": bool, "job_id": str}` returned to the client on `POST /api/<ws>/<ext>/settings`. |

### 3.2 Lifecycle & Telemetry Broadcasts

| Hook Name | Direction | Payload & Contract |
| :--- | :--- | :--- |
| `system_boot` | Host -> Kernel | Ignites declarative schema migrations (priority 90), VFS commit thread, and Metronome worker pools (priority 10). Non-core extensions are banned from subscribing. |
| `workspace_boot` | Kernel -> Host | Emitted per tenant (`workspace_id`) after declarative SQLite schemas are migrated (Phase 1 read-only discovery). |
| `workspace_shutdown` | Host -> Kernel | Evicts thread-local SQLite connections and worker initialization flags for `workspace_id`. |
| `system_shutdown` | Host -> Kernel | Drains `_VFS_WRITE_QUEUE` and gracefully shuts down Metronome and I/O `ThreadPoolExecutor`s. |
| `config_mutated` | Bidirectional | Invalidates `@thread_safe_cache` on `load_config(workspace_id)`. |
| `pre_file_save` | Kernel -> Host | `workspace_id`, `filepath`, `resolved_path`, `content`, `data`. Fired immediately prior to physical VFS disk mutation. |
| `vfs_mutated` | Kernel -> Host | `workspace_id`, `mutations: List[FileMutationPayload]` (`filepath`, `operation`, `ignore_ledger`, optional `relocated_to`/`relocated_from`). |
| `job_baton_passed` | Kernel -> Host | `workspace_id`, `root_job_id`, `previous_job_id`, `next_job_id`, `ext_name`. Emitted during sequential or DAG step transitions. |
| `system_error` | Kernel -> Host | `workspace_id`, `source`, `error_type`, `message`, `traceback`, `payload` (JSON string). Emitted asynchronously via `hooks.emit_system_error` when a hook, worker, or VFS task raises an unhandled exception; it runs as `system` (the host's own upkeep) whatever frame the failure happened in, so listeners always have an origin. |

---

## 4. Extension SDK Contract (`akasa.extension`)

### 4.1 `AkasaExtension`
```python
ext_bp = AkasaExtension(
    name: str,
    module_name: str,
    title: Optional[str] = None,
    description: str = "",
    schema: Optional[Dict[str, Dict[str, Any]]] = None,
    core: bool = False,
    settings_schema: Optional[Union[List[Dict[str, Any]], Callable[[str], List[Dict[str, Any]]]]] = None
)

 * Auto-Mounted Settings Routes:
   * All three settings routes are `audience="human"`: machines may neither read nor change an extension's settings through them.
   * GET /api/<workspace_id>/<name>/settings?repo=<optional_repo> -> Returns all settings with secrets masked (••••••••).
   * POST /api/<workspace_id>/<name>/settings?repo=<optional_repo> -> Updates settings across daemon, workspace, repo, and secure tiers, flushes the VFS barrier, and emits <name>_settings_updated.
   * GET /api/<workspace_id>/<name>/settings/schema -> Returns the evaluated settings_schema (recursively materializing dynamic callables across root schema, options, default, and nested child schemas).
 * Decorators & Factories:
   * @ext_bp.route(rule, request_schema=None, response_schema=None, docstring=None, audience=None, **options): Mounts /api/<workspace_id>/<name>/<rule>, records OpenAPI 3.0 schemas on ext_bp.bp.route_schemas, enforces extension_auth (unless core=True), and injects ctx: ExtensionContext as the first argument. `audience` says, per method, who may call it: `"machine"` (the default), `"human"`, or a dict such as `{"GET": "machine", "POST": "human"}`; `mcp_expose=False` is the older spelling of `"human"`. The registry keeps `audience_by_method`; `mcp_expose` is derived from it (true when any method is machine-callable).
   * is_machine_callable(cap_id, method=None) -> bool (`akasa.extension`): The one answer to "may a machine call this?" (Origins and Authority, Layer 1). With no method, whether any method is machine-callable. Hosts build their MCP tool list, MCP call path and routine ban from it. `ctx.call` and the HTTP route wrapper both refuse every method not declared `"machine"` unless the active origin is human (`require_human_origin`): an unknown method or a missing spec counts as human-only, and `HEAD` is checked as `GET`. Over HTTP the refusal is a 403 and the handler never runs; a missing origin is not turned into a 403 (under test mode it raises). The wrapper invents no origin: the host's entry names it. A dict `audience` naming a method the route doesn't serve, or an unknown audience, raises `ValueError` at registration.
   * @ext_bp.worker(task_name): Registers a background worker callback in the Metronome ledger (<name>:<task_name>) and injects ctx: ExtensionContext bound to the active job_id and workspace_id.
   * @ext_bp.on(event_name, priority=50): Subscribes to OS lifecycle events, automatically injecting ctx: ExtensionContext if the handler's first parameter is named ctx.
   * ext_bp.get_context(workspace_id: str, job_id: Optional[str] = None) -> ExtensionContext: Hydrates a standalone ExtensionContext outside of an HTTP request.
4.2 ExtensionContext (ctx)
 * Identity & Configuration:
   * ctx.ext_name: str, ctx.workspace_id: str, ctx.req: flask.Request
   * ctx.method: str ('GET', 'POST', ...): the request's method over HTTP, the method `ctx.call` chose and checked in-process.
   * ctx.payload: Dict[str, Any] (unified dictionary across query parameters, JSON body, path arguments, and in-process kwargs).
   * ctx.call(capability: str, wait: bool = True, timeout: float = 60.0, **kwargs) -> Any: In-process zero-copy IPC gateway invoking registered capabilities (`<ext>.<action>`) with automatic 202 background job awaiting. `_method` picks the method; one the capability doesn't serve raises `ValueError`. Without it, a payload picks `POST` and none picks `GET` on a capability with both; for a caller that isn't a person, a payload picks `GET` when only `GET` is declared for machines (a read's parameters), and a payload field that only a human-only method's request schema declares raises `PermissionError` rather than being dropped. Each capability spec keeps `path_params_by_method` beside the merged `path_params`, so a listing can give a method only its own path parameters. The handler sees the method that was checked as `ctx.method`, so a dual-method handler branches on `ctx.method`, never on whether a payload is present.
   * ctx.config -> Dict[str, Any]: Cached tenant config.json (hydrated via mutate_workspace_config).
   * ctx.paths -> Dict[str, str]: Contains config_path, control_dir, workspace_root, data_dir, cache_dir, artifacts_base, plus any paths injected via request_paths.
   * ctx.get_repo_data_path(repo: str, subpath: str = "") -> str: Returns vfs://<repo>/<control_dir>-data/<ext_name>[/<subpath>].
   * ctx.get_active_modules() -> List[str]: Returns active core modules and workspace-enabled extensions.
   * ctx.get_shared_mounts(domain: Optional[str] = None) -> List[Dict[str, str]]: Returns active peer mounts [{"workspace_id": ..., "domain": ..., "uri": "ws://..."}].
   * ctx.iter_shared_mount_files(domain: Optional[str] = None, exts: Optional[List[str]] = None) -> Iterator[Tuple[str, str]]: Yields (source_workspace_id, ws_file_uri).
   * ctx.emit_sse(event_type: str, payload: Dict[str, Any]): Dispatches events to the global real-time SSE stream.
 * Database (ctx.db -> DatabaseWrapper):
   * Scoped to <tenant_control_dir>/cache/db/<ext_name>.db.
   * ctx.get_db(db_name: Optional[str] = None) -> DatabaseWrapper: Returns an SQLite wrapper for any registered workspace database.
   * Queries return `akasa.db.Row` instances (`sqlite3.Row` subclass supporting positional/column-name indexing, value unpacking, and `.get(key, default=None)`).
   * Methods: .execute(sql, params), .executemany(sql, seq), .commit(), .get_all(table, order_by=None), .get_by_id(table, id_val, id_col="id"), .insert_or_replace(table, data_dict), .update(table, data_dict, where_col, where_val), .delete(table, where_col, where_val).
 * Virtual File System (ctx.vfs -> VFSTransaction; in-memory alternative: MemoryVFSTransaction):
   * All paths must be canonical scheme:// URIs unless data={"is_absolute_artifact": True} is passed.
   * Methods: .read(filepath, is_absolute_artifact=False) -> Optional[str], .read_with_revision(filepath, is_absolute_artifact=False) -> Tuple[Optional[int], Optional[str]], .save(filepath, content, data=None), .delete(filepath, data=None), .move(filepath, dest_path, data=None), .bulk(operations), .walk(directory_path, exts=None) -> Iterator[str].
   * `MemoryVFSTransaction(files=None, workspace_id="default")`: Canonical dict-backed `VFSTransaction` implementing the full VFS contract in RAM without disk I/O.
   * OCC & Merging: .compute_sha256(text), .record_ancestor(filepath, text), .lookup_ancestor(filepath, base_hash), .three_way_merge(base_text, disk_text, incoming_text), .evict_cache(resolved_path).
   * Supports with ctx.vfs: context manager to batch multiple mutations into a single atomic execute_vfs_bulk commit.
   * ctx.sync_vfs_barrier(timeout=5.0, seqs=None): Blocks until all preceding VFS writes are physically flushed to disk. `seqs` is a list of tickets, each an int of 1 or more, or None (a bare ticket, a 202 body or any other item raises `TypeError`, before waiting); a ticket above the highest issued in this process is reported as never issued, and a ticket issued before a kernel reset as of unknown outcome, so tickets are not to be kept across a restart or a reset; with it, raises `VFSWriteError` (an `OSError`, importable from `akasa` or `akasa.vfs`; `.failures` lists each failed ticket once as `akasa.types.VFSWriteFailure`, `{ticket, workspace_id, filepath, error}`) when any of those writes failed, before waiting on the event bus (so it does not wait for other writes' hooks); without them it only waits. The barrier's workspace (`None` or `""` meaning `"default"`) scopes the report: a failure recorded under another workspace is reported by its ticket alone (workspace, path and error left out). Tickets are numbered across all workspaces, so that a ticket failed is visible, but not what or where. The error text is for logs and the caller: don't return it to clients as is.
   * Write tickets: the 202 bodies of `execute_vfs_save`, `execute_vfs_delete` and `execute_vfs_move` carry `ticket` (the write's sequence number; None or absent when nothing was queued, e.g. an unchanged file), `execute_vfs_bulk` carries `tickets` (one per operation given, in order; None for an operation it didn't queue: a read-only `ws://` or protected target, its `delete_source` included, or one with nothing to stage, such as no path, a move with no destination or an unknown action), and `save_json_config` returns its ticket or None when nothing needed writing. A save, through `execute_vfs_save` or `ctx.vfs.save`, is skipped with no ticket only when the disk holds the content and nothing is pending for the path or for a folder above it; otherwise it is queued with its own ticket. A read-only `ws://` target is refused however it is spelled (case and spaces as the URI parser reads them), a save's `delete_source` included; `ctx.vfs.save` refuses it before buffering or the unchanged check, answers the unchanged check only after the public-origin and configuration checks (so it tells nothing about files the caller may not write) and only for a save, and always hands a protected target to the host's handler; inside a transaction a `ws://` delete or move is refused at once too. A path of only spaces names no file (save, delete, move and bulk items alike). A bulk takes any iterable of operations. A bulk item with a `ws://` path, its `delete_source` included, is skipped with a `None` ticket. A refusal from the protected-write handler keeps its status code in the body (`status_code`). A save, delete or move that names no file (or a save with an action other than `save` or `delete`) is refused (`status: error`), with no ticket. (`execute_vfs_save` returns its body alone; delete, move and bulk return `(body, 202)`.) A queued write always has a ticket, even when its path no longer resolves; a move, and a save that removes its old file, stage both paths under that one ticket. The commit worker records the last 1,024 failed tickets; a ticket at or below the highest one dropped from that record, and not in it, is reported as of unknown outcome (it raises), never as succeeded (failures can be recorded out of order, so this can also catch a lower ticket that succeeded: it fails closed). A write with nothing to act on (a missing move source, a path that doesn't resolve) is recorded as failed and skipped: it is not a system error, and a bulk carries on past it. Any other failure stops a bulk: that operation is reported with its error and every later one as `not run`. A failed write, delete or move is no longer served from the pending overlay: everything staged under its ticket is dropped, so readers see the disk even when a path stopped resolving.
 * Background Jobs (ctx.jobs -> JobManager):
   * .submit(task_name, coalesce=False, job_category="system_background", job_id=None, **kwargs) -> str (coalesce may be False, True, or "args"). An immediate job runs under its submitter's origin (a caller-supplied `_origin` is always discarded; submitting with no origin is a missing origin). `coalesce=True` joins only a running job started by the same origin class. Recurring and delayed jobs (`submit_job`, `submit_one_shot_job`, and rows resumed after a restart) run as `scheduled`, whoever scheduled them.
   * .submit_one_shot(task_name, delay_ms, job_id=None, **kwargs) -> str
   * .schedule(task_name, interval_ms, jitter_ms=0, job_id=None, **kwargs) -> str
   * .submit_chain(steps, on_complete_hook=None, job_category="system_background", **kwargs) -> Optional[str]
   * .map_parallel(fn, items) -> list: Executes fn across items on the bounded 4-worker Akasa-IO pool with automatic SQLite connection cleanup.
   * .wait_for(prefix=None, job_id=None, timeout=10.0) -> bool
   * .is_in_flight(task_name=None, prefix=None, args_like=None, window_sec=None) -> bool
   * .find_active_pipeline_job(worker_names: List[str], predicate: Optional[Callable[[Dict[str, Any]], bool]] = None, window_sec: float = 300.0) -> Optional[str]
   * .get_scheduled_args(job_id) -> Optional[Dict[str, Any]]
   * .get_status(job_id) -> Optional[Dict[str, Any]]
   * .get_recent_logs(limit=20) -> List[Dict[str, Any]]
   * .cancel(job_id), .pause(job_id) -> bool, .resume(job_id, reset_timer=True) -> bool
   * .update_progress(message, artifact=None), .update_meta(meta_dict)
   * .write_scratch(filename: str, content: str, ttl_seconds: int = 3600, owner: Optional[str] = None) -> str: Atomically writes an ephemeral scratch buffer inside the tenant cache directory and registers it for TTL cleanup.
   * .register_ephemeral(filepath, ttl_seconds=3600, owner=None), .get_ephemerals(owner=None) -> List[str], .clear_ephemerals(owner=None)
 * Settings & JSON Store:
   * ctx.settings (SettingsManager): .get(key, default=None, repo=None, mask_secrets=False), .is_set(key, repo=None) -> bool, .set(key, value, repo=None), .get_all(repo=None, mask_secrets=False), .update(payload_dict, repo=None). Reading never writes and never creates a key (a plaintext value found in `secrets.json` is returned as it is). `.set` and `.update` check every field before writing anything: a plain field needs the `write_configuration` permission (people and `system`), a secure field `write_secret` (people only); otherwise `PermissionError`. They raise `VFSWriteNotLanded` when a write didn't land: refused or held (from `save_json_config`), or failed at the barrier (`VFSWriteError`, by ticket). They announce `config_mutated` after the barrier, also when a write failed, so listeners read what is on disk. Each scope is its own file: a scope that is refused, held or raises any other error stops the rest, and the scopes written before it stay written. When a later scope is refused, held or raises any other error, the scopes saved before it (with a ticket or not: no ticket can mean the host's handler saved it) are still checked at the barrier and announced, then the error that stopped it is raised, with a failure of those earlier scopes as its cause (`__cause__`; otherwise it keeps its own), so a held write's answer still reaches the caller. Every extension route, the settings route included, answers a write that didn't land through `akasa.http_answers.write_failure_answer`: held 202 (the holder's answer), refused with the refuser's status code (403 when it gave none; `VFSWriteRefused` or `AuthorityRefusal`; a handler's non-dict answer with a code of 400 or more is a refusal too), failed 500 without the write's paths; a held or refused answer carries an `also` field (no paths) when `SettingsManager.update` marked earlier writes in the request as failed or of unknown outcome (`earlier_writes`, kept when the error is pickled), and the earlier failure goes to the server log. The route wrapper answers only these (`WRITE_FAILURES`); the settings route also answers any other error with a generic 500 (the details go to the server log).
   * ctx.get_registered_capabilities() -> Dict[str, Dict[str, Any]]: Returns a shallow copy of the capability registry.
   * get_registered_settings_schemas(workspace_id: Optional[str] = None) -> Dict[str, List[Dict[str, Any]]]: Returns all registered settings schemas with recursive dynamic node materialization.
   * ctx.store (StoreManager): .get(filename, key, default=None), .set(filename, key, value) (persisted in <tenant_control_dir>/data/<ext_name>/<filename>).
 * Subprocess Execution (ctx.exec -> ProcessManager, `akasa.process`):
   * Resolves binaries via `execute_binary` across system PATH, active virtual environments, and python module CLI fallbacks. Strips `AKASA_BOOT_TOKEN` from child environments.
   * `.run(cmd, volume: Optional[str] = None, output_path: Optional[str] = None, on_spawn: Optional[Callable[[int], None]] = None, **kwargs) -> subprocess.CompletedProcess` (defaults to `capture_output=True`, `text=True`, `timeout=60`; on timeout, job cancellation, or `on_spawn` exception, terminates the entire process tree). When `output_path` is set, child `stdout` and `stderr` stream directly to that file via `open_job_output` (must be inside an active registered job-owned folder), and `res.stdout` / `res.stderr` are `None`. Passing `output_path` or `on_spawn` with `popen=True` raises `ValueError`.
   * `akasa.process.reset()`: clears active job-process tracking and cancelled job IDs (called by `akasa.reset_state()`).
   * `.popen(cmd, volume: Optional[str] = None, **kwargs) -> subprocess.Popen`.
 * Immediate-Job Cancellation & Job-Owned Scratch (`akasa.workers`, `akasa.workers.scratch`, `akasa.settings`):
   * `cancel_immediate_job(job_id, workspace_id=None) -> bool` (SDK: `ctx.jobs.cancel_immediate(job_id)`): cancels a `pending` or `processing` immediate job (killing its process tree if `processing`) and marks it `cancelled`; no-op returning `False` on finished jobs.
   * `create_scratch_dir(scratch_root, sources, exclude_names=(), ttl_seconds=3600, owner="scratch", workspace_id="default", link_siblings_of=None)`: creates a job-owned scratch directory confined to `<tenant_control_dir>/cache/` and registers it in `ephemeral_artifacts`.
   * `write_scratch_files(scratch_root, file_buffers, workspace_id=None)` / `remove_scratch_dir(scratch_root, workspace_id="default")` / `open_job_output(path, workspace_id="default")`: confined strictly to `<tenant_control_dir>/cache/` (defaulting `workspace_id` to active tenant) and active (unexpired) job-owned folders.
   * `read_file_range(filepath, workspace_id="default", offset=0, max_bytes=65536) -> (text, next_offset, total_size)`: byte-offset UTF-8 reader accepting only mounted `vfs://` or `ctx://` URIs (no traversal escape, never the absolute-artifact branch) or paths inside an active job-owned folder. It raises `PermissionError` for a refused path and `FileNotFoundError` when an accepted path holds no file; an empty file returns `("", offset, 0)`.
   * `akasa.settings`: Ring 4 home of `SettingsManager`, `StoreManager`, `MASKED_SECRET_SENTINEL`, and `get_registered_settings_schemas` (re-exported from `akasa.extension` for published-API compatibility).
 * Path, DAG & Event Helpers:
   * ctx.resolve_path(filepath) -> Optional[str]
   * ctx.find_path_candidates(query_path, **kwargs) -> List[Dict]
   * ctx.resolve_dag_chain(hook_name: str) -> List[Dict[str, Any]]
   * ctx.expand_selection(items, gather_only=False) -> List[str]
   * ctx.emit(event_name, *args, **kwargs) -> list
   * ctx.emit_first(event_name, *args, default=None, predicate=None, **kwargs) -> Any
   * ctx.emit_merge_dict(event_name, *args, **kwargs) -> Dict[str, Any]
   * ctx.emit_merge_list(event_name, *args, **kwargs) -> List[Any]
   * ctx.emit_background(event_name, *args, **kwargs): Background hooks run under the emitter's origin and baggage. `hooks.emit_background_in_order(event_name, [(kwargs, origin, baggage), ...])` runs several emissions on one thread, in order.
5. URI, VFS Concurrency & Telemetry Primitives
* Master Key (akasa.auth):
    * get_master_key() -> bytes: The Fernet key, created (`0o600`) only when a secret is encrypted. `encrypt_secret` uses it; `decrypt_secret` and every read never create one.
    * describe_master_key() -> {"exists", "path", "fingerprint"}: Where the key lives and a short SHA-256 fingerprint, without creating or revealing anything.
    * reveal_master_key() -> str: The key, for a person to copy (`require_human_origin`; refused for machines and `system`). Raises `FileNotFoundError` when no key exists and `ValueError` when the key file is not text.
    * rotate_master_key(new_key=None) -> {"rotated", "fingerprint", "workspaces"}: Human origins only; generates a key when none is given, and raises `ValueError` on a blank or malformed one (a given key is stripped). Holds `SECRET_VAULT_LOCK`, which every akasa secret write holds too. Every workspace's `secrets.json` is read from disk and re-encrypted in memory first (trying every known key); if a vault can't be read or a value can't be decrypted it raises `MasterKeyRotationError` and writes nothing. Then each key a vault may still need stays on disk (`master_key.previous.txt`, or `master_key.previous.<fingerprint>.txt` beside a key an unfinished rotation left) until every vault's write is confirmed by its ticket (no ticket: the vault already held the rotated data); if one is refused, held, fails or isn't known to have landed, it raises `MasterKeyRotationError` with those keys kept, so every secret still decrypts and a second rotation finishes the job. `decrypt_secret` tries the kept keys, also when `master_key.txt` is missing.
* Bottom-Layer Credential Store (akasa.auth.credentials):
    * Standard library only; safe to load by file path via `importlib.util.spec_from_file_location` without importing `akasa`.
    * auth_dir(control_dir) -> Path: Returns `<control_dir>/auth`.
    * session_token_path(control_dir) -> Path: Returns the path of the durable session token.
    * read_token(control_dir) -> Optional[str]: Returns stored token, tightening permissions if needed.
    * load_or_create_token(control_dir) -> str: Returns durable session token, creating it race-safely (`O_CREAT | O_EXCL`, `0o600`) on first use.
    * rotate_token(control_dir) -> str: Replaces session token with a new token and returns it.
    * verify_token(presented, expected) -> bool: Constant-time comparison rejecting empty or non-string credentials.
    * permission_problems(control_dir) -> List[str]: Reports paths accessible by group or other users (POSIX only).
* Peer Classification & DNS-Rebinding Guard (akasa.auth.peer):
    * class PeerInfo: Slotted frozen dataclass (`remote_addr`, `client_ip`, `host`, `via_proxy`, `peer_is_loopback`, `host_is_loopback`, `is_direct_loopback`).
    * classify_peer(remote_addr, headers) -> PeerInfo: Single source of truth for request origin and fail-closed proxy classification.
    * is_host_allowed(host, trusted_suffixes, allowed_hosts) -> bool: DNS-rebinding validation against loopback, exact hosts, and trusted suffixes.
    * is_loopback_origin(url_str) -> bool: Verifies whether Origin/Referer URLs resolve to loopback hostnames.
    * register_proxy_header(*names) / get_proxy_headers(): Registers additional proxy header names.
    * register_allowed_host(*hosts) / get_allowed_hosts(): Registers exact-match allowed hostnames.
* ExecutionFrame, DAG Wavefront, BoundedCache & Context Primitives (akasa.context):
    * class BoundedCache(name, max_entries=512, ttl=None, copy_mode="json"): Ring 0 thread-safe bounded LRU cache with optional `revision` token matching, monotonic `ttl`, defensive cloning (`"json"` | `"deepcopy"` | `"none"`), and automatic `reset()` purging on `akasa.reset_state()`.
    * get_registered_cache_stats() -> Dict[str, int]: Returns entry counts for all registered `BoundedCache` instances (merged into `get_kernel_memory_telemetry()`).
    * resolve_dag_wavefronts(items, id_key="id", parents_key="depends_on", order_key="order") -> List[List[Dict]]: Level-order topological wavefront sorting using stdlib `graphlib.TopologicalSorter`.
    * extract_template_variables(text) -> List[Dict]: Extracts template parameters with default/required annotations.
    * register_template_vocabulary(*, reserved_macros=(), reserved_prefixes=(), passthrough_names=(), passthrough_prefixes=()): The host names its own template words; akasa knows none. Reserved macros and prefixes are never user variables (a fallback naming a prefix that ends in `.` is a runtime namespace and resolves to `''`); passthrough tokens are left in the text for the host to expand.
    * interpolate_template_variables(text, values=None, resolver=None) -> str: Resolves inside-out template placeholders with fallbacks.
    * class ExecutionFrame: Slotted immutable execution context bound to contextvars across HTTP, IPC, Worker, and CLI transports (`workspace_id`, `transport`, `method`, `payload`, `job_id`, `origin`, `baggage`).
    * execution_frame(workspace_id=None, transport="CLI", method="CALL", payload=None, job_id=None, origin=None, baggage=None): Context manager binding an active ExecutionFrame. `origin` says who started the call chain: an explicit origin wins, a nested frame keeps its caller's origin, and **a frame is never given an origin by its transport**: entry points name it (the token gate `ui`, a CLI entry `cli`, `akasa.boot()` `system`, a host's dispatchers `mcp`, `routine`, `agent`). Unauthenticated public HTTP routes run under `origin="public"`, which the VFS write entry points refuse; `public` is sticky, so a nested frame under it stays `public` whatever origin it names. `baggage` merges non-empty keys across nested frames and propagates through `run_parallel()` and worker job envelopes.
    * Origins and Authority (`akasa.context`): `HUMAN_ORIGINS` (`ui`, `cli`), `SYSTEM_ORIGINS` (`system`: the host's own upkeep, boot and migrations), `MACHINE_ORIGINS` (`mcp`, `routine`, `agent`, `public`, `external` for changes made outside the host, `scheduled` for deferred work). `origin_class(origin) -> "human" | "system" | "machine"` (a missing or unknown origin is machine). `ORIGIN_PERMISSIONS` is the one table every check reads: human `call_human_only`, `write_configuration`, `write_secret`, `approve`, `read_git`; system `write_configuration`, `read_git`; machine nothing beyond routes declared for machines.
    * origin_may(permission, action) -> bool / require_origin_permission(permission, action) / require_human_origin(action) / require_origin(action) -> Optional[str]: Authority checks against the active origin. A refusal raises `AuthorityRefusal` (a `PermissionError`); the HTTP route wrapper answers it with 403 whether the audience check or the handler raised it, and answers a write that didn't land the same way (`WRITE_FAILURES`: held 202, refused 403, failed 500), while any other `PermissionError` (a disk error) is not mapped. A missing origin is a bug: under test mode it raises `MissingOriginError` (a `PermissionError` naming the call site, the first frame outside akasa and any `register_origin_pass_through` file); in a running host it is reported once per call site through `set_missing_origin_reporter` (akasa.hooks emits `system_error` with source `Origins`) and the call is treated as machine.
    * start_thread(target, args=(), kwargs=None, *, name=None, daemon=True) -> Thread and start_timer(interval, target, args=(), kwargs=None) -> Timer: Start one-off work that carries the starter's context (origin, workspace, baggage); Python does not copy context variables into a new thread. A long-lived loop serving many callers must not copy its starter's context: it starts clean and runs each item under that item's own origin.
    * get_current_frame() -> Optional[ExecutionFrame]: Returns active frame or None.
    * get_current_origin() -> Optional[str]: The active frame's origin, or None outside a frame.
    * get_current_baggage() -> Dict[str, Any]: Returns a shallow copy of the active frame's baggage dictionary.
    * is_test_mode() -> bool: Returns `True` when `AKASA_TEST_MODE=1`, `PYTEST_CURRENT_TEST` is set, or `_in_test_sandbox` is active.
    * resolve_active_tenant(default="default") -> str: Resolves tenant from active frame or injected resolver.
    * sniff_tenant_id() -> str: Returns resolved active tenant workspace_id.
    * atomic_write_bytes(filepath, data, mode=None, lock=False) / atomic_write_text(filepath, content, encoding="utf-8", mode=None, lock=False): Atomic write with optional inter-process locking on .state.lock.
* AkasaURI(raw_path: str) (akasa.uri):
   * Attributes: .scheme, .volume, .path, .is_dir, .basename, .parts: tuple, .parent -> AkasaURI (backed by `__slots__`).
   * Methods: .join(child_path: str) -> AkasaURI, .relative_to(base_uri: AkasaURI) -> str, .match(pattern: str) -> bool.
 * Event Bus Barrier (akasa.hooks):
   * hooks.sync_event_bus_barrier(timeout: float = 5.0) -> bool: Awaits completion of all queued background event bus handlers.
 * VFS OCC & 3-Way Merge (akasa.merge, akasa.vfs, akasa.state):
   * drain_write_queue(timeout: float = 5.0) -> None: Blocks until every queued VFS write has reached physical disk; logs warnings on timeout without raising.
   * read_cached_physical_text(resolved_path: str, bypass_read_cache: bool = False) -> Tuple[Optional[int], Optional[str]]: Unified Read-Your-Writes primitive checking _VFS_PENDING_WRITES, _VFS_READ_CACHE, and physical disk.
   * heal_daemon_config_files(remove_legacy_system_json: bool = False) -> Tuple[str, str]: Splits legacy system.json into workspaces.json and host.json.
   * load_json_config(filepath, default_fallback=None): Loads and caches parsed JSON objects keyed by VFS causal revision tokens.
   * save_json_config(filepath, data, workspace_id=None) -> Optional[int]: Stages a JSON write on the VFS pipeline and returns its ticket, or None when nothing needed writing (the file already holds the data, or the protected-write handler saw it through). It raises when the write did not land: `VFSWriteRefused` (a `PermissionError`; `.body` is the refusal, `.status_code` the refuser's code) or `VFSWriteHeld` (`.body` is the handler's answer, e.g. a change id to confirm), both `VFSWriteNotLanded`, exported from `akasa`; nothing is cached then. Data is cached only when the read that follows returns exactly this content. A path that names no file (empty, `.`, `..`, a root or drive root, or one ending in `..`) raises `ValueError`; `save_json_config` itself never trims a path (spaces are part of a name), though resolving a path outside a control directory may. Writes to configuration files (`host.json`, `config.json`, `workspaces.json`, `workspace.settings.json`, `repo.settings.json`, and names added through `register_configuration_files(*names)`) need `write_configuration`; writes to `secrets.json` need `write_secret` (`require_config_write_permission`). The check is by path, links resolved and case folded: these names directly inside a control directory (the daemon's, a workspace's, or the one in the home directory that holds the global master key) are configuration, and `secrets.json`, `master_key*.txt`, names added through `register_secret_file_name(*names)`, the control directory's `auth/` and everything under it at any depth, and the control directory itself are secrets. An extension's own `data/<ext>/config.json` is not configuration. A repository's git folder and the user's git config are configuration wherever they are (#142): anything under or named `.git` (a folder, or a file pointing git at another folder; also the spellings that open it on Windows and macOS: trailing dots or spaces, NTFS stream names, `GIT~N`, characters HFS+ ignores), `.gitconfig`, and `.config/git/` or `$XDG_CONFIG_HOME/git/` (a relative value counts under any folder, since git resolves it against the folder it runs in), each in any of those spellings. A bare repository's own `config` elsewhere is not; a host that runs git refuses bare repositories it wasn't pointed at (insetu passes `-c safe.bareRepository=explicit`). When the workspaces can't be listed, any directory with the control directory's name counts. The VFS save, move, delete and bulk entry points apply the same check (`set_vfs_write_authorizer`), so a direct write to a control-directory file is gated too; a host that writes a file outside the VFS (a multipart upload) calls `authorize_vfs_write(*physical_paths)` (`akasa.vfs`) first. It applies only this configuration and secret gate, raising `PermissionError` as they do; the refusal of writes under the `public` origin and protected-file handling (`is_protected_vfs_target`) stay the host's to apply. `config_write_permission_for(path)` says which permission a path needs. Queued VFS writes carry their writer's origin and baggage to the commit thread, which writes them under it and emits `vfs_mutated` per workspace as runs of one writer, in the order the writes were made (`hooks.emit_background_in_order`), so hooks run under the writer of the write they react to.
   * compute_vfs_sha256(text: str) -> str
   * record_vfs_ancestor(workspace_id: str, filepath_or_resolved: str, text: str, text_hash: Optional[str] = None) -> str
   * lookup_vfs_ancestor(workspace_id: str, filepath_or_resolved: str, base_hash: Optional[str], fallback_base_content: Optional[str] = None) -> Optional[str]
   * three_way_merge_text(base_text: str, disk_text: str, incoming_text: str) -> Tuple[bool, str] (canonical in `akasa.merge`, re-exported in `akasa.vfs`)
   * get_vfs_cache_stats() -> dict
 * System Heartbeat & SSE Bus (akasa.sync, akasa.events):
   * get_system_deltas(workspace_id=None, since_ts=0.0) -> dict
   * get_active_pipeline_modules(workspace_id=None) -> dict
   * sse_bus.subscribe() -> queue.Queue, sse_bus.unsubscribe(q), sse_bus.emit_sse(event_type: str, payload: dict)