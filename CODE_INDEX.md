# Akasa Kernel Code Index

This index serves as the architectural map. It outlines the core directories and their operational purpose to maintain a clear mental model of the ecosystem, preventing cognitive overload and logic drift.

```text
akasa/
├── .github/                        # GitHub repository configuration and automation workflows.
│   └── workflows/                  # Continuous integration workflow definitions.
│       └── ci.yml                  # Runs the shared Callosemic stack battery (akasa -> sutram -> insetu) on every push to main.
├── .gitignore                      # Git ignore rules.
├── .gitkeep                        # Git preservation marker
├── CHANGELOG.md                    # Auto-generated semantic release changelog
├── CODE_INDEX.md                   # Architectural directory map and module overview
├── LICENSE                         # Apache-2.0 open-source software license.
├── NOTICE                          # Copyright notice and third-party software attributions.
├── README.md                       # Core substrate documentation and usage guide
├── akasa/                          # Central kernel package root
│   ├── __init__.py                 # Ring 4: Two-phase bootloader and WSGI transport adapter
│   │   ├── def tune_process_resources() # Tier 1 OS Resource Governance: Raises file descriptor limits, bounds glibc arenas, and caps thread stack size.
│   │   ├── class ForceHTTPSProxyFix # WSGI Middleware to force HTTPS scheme when behind reverse proxies or trusted tunnel suffixes.
│   │   ├── def configure(control_dir, trusted_namespaces, extension_namespaces, core_modules, ...) # Phase A: Headless-safe process & HookRegistry physics configuration.
│   │   ├── def init_app(app, token_header, public_routes, public_prefixes, ...) # Wires Flask transport, authentication gate, public-origin read-only frame lifecycle, DB teardown, and SSE.
│   │   ├── def boot(skip_if_reloader_parent) # Ignites the kernel, emitting a system_boot hook to perform required upkeep as 'system'.
│   │   └── def reset_state(cwd, control_dir) # Resets all subsystem state, drains VFS writes, and optionally updates the daemon's working directory.
│   ├── auth/                       # Ring 4: Authentication blueprint, token exchange, and Fernet encryption
│   │   ├── __init__.py             # Authentication and Fernet key rotation endpoints
│   │   │   ├── def describe_master_key() # Where the master key lives and its fingerprint, computed without creating or revealing anything.
│   │   │   ├── def reveal_master_key() # Returns the master key for a person to copy, enforcing human-only origin requirements.
│   │   │   ├── def get_master_key() # Manages the global Fernet key lifecycle, including migration from local storage and atomic generation.
│   │   │   ├── def ensure_master_key_on_disk() # Synchronously guarantees the Fernet master key exists on disk.
│   │   │   ├── def encrypt_secret(val) # Encrypts a plaintext string using the active Fernet master key.
│   │   │   ├── def decrypt_secret(val) # Decrypts a v1: Fernet token string, attempting fallback to previous keys if primary decryption fails.
│   │   │   ├── class MasterKeyRotationError(RuntimeError) # Rotation refused before writing anything: some stored secret could not be decrypted with any known key.
│   │   │   ├── def rotate_master_key(new_key) # Replaces the master key and re-encrypts all workspace secrets, keeping old keys until verification.
│   │   │   ├── def get_security_blueprint() # Lazily instantiates and returns the core security AkasaExtension blueprint.
│   │   │   ├── def get_boot_token() # The token the gate accepts: AKASA_BOOT_TOKEN if set, else the durable session token (created lazily).
│   │   │   └── def bootstrap()     # Unauthenticated token exchange gate supporting absolute dynamic fallback routing.
│   │   ├── credentials.py          # Bottom-layer credential store (stdlib only) shared by the token gate and a host's recovery server.
│   │   │   ├── def auth_dir(control_dir) # Returns <control_dir>/auth.
│   │   │   ├── def session_token_path(control_dir) # Returns the path of the durable session token.
│   │   │   ├── def read_token(control_dir) # Returns the stored session token, or None when it is missing, empty or unreadable.
│   │   │   ├── def load_or_create_token(control_dir) # Returns the durable session token, creating it on first use (O_EXCL, owner-only).
│   │   │   ├── def rotate_token(control_dir) # Replaces the session token with a new one and returns it.
│   │   │   ├── def verify_token(presented, expected) # Constant-time comparison that never accepts an empty or missing credential.
│   │   │   └── def permission_problems(control_dir) # Lists credential paths that group or other users can access (POSIX only).
│   │   └── peer.py                 # Ring 4 peer classifier: fail-closed proxy detection, trusted client IP, Host and Origin validation
│   │       ├── def register_proxy_header() # DI Interface: Registers additional headers whose presence marks a request as proxied (case-insensitive).
│   │       ├── def get_proxy_headers() # Returns the lowercase forwarding header names that mark a request as proxied.
│   │       ├── def register_allowed_host() # DI Interface: Registers exact hostnames (no port) accepted by Host validation, e.g.
│   │       ├── def get_allowed_hosts() # Returns the registered exact-match hostnames.
│   │       ├── def reset()         # Resets registered proxy headers and allowed hosts for isolated test harnesses.
│   │       ├── def parse_ip(value) # Parses an IP literal, tolerating IPv6 brackets, an IPv4 ':port' suffix, and IPv4-mapped IPv6.
│   │       ├── def is_loopback_ip(value) # True for 127.0.0.0/8, ::1, and IPv4-mapped loopback addresses.
│   │       ├── def normalize_hostname(value) # Lowercases a Host header value and strips any port, IPv6 brackets, and a trailing root dot.
│   │       ├── def rightmost_forwarded_ip(forwarded_for) # Returns the rightmost valid IP in an X-Forwarded-For value, or '' when absent or malformed.
│   │       ├── class PeerInfo      # Immutable classification of a request's origin.
│   │       ├── def classify_peer(remote_addr, headers) # Classifies a request from its socket peer address and headers.
│   │       ├── def is_host_allowed(host, trusted_suffixes, allowed_hosts) # DNS-rebinding guard: accepts loopback hostnames, exact registered hosts, and hosts under a trusted suffix.
│   │       └── def is_loopback_origin(url_str) # True when an Origin/Referer URL points at a loopback hostname (port ignored).
│   ├── context.py                  # Ring 0: Pure stdlib execution context (ExecutionFrame), atomic file writes, and stateless utilities
│   │   ├── def is_test_mode()      # Returns True when running under a test runner or isolated test sandbox.
│   │   ├── def register_origin_pass_through() # Registers host files that should be ignored when determining the call site of a missing origin.
│   │   ├── def set_missing_origin_reporter(reporter_fn) # DI Interface: Registers the callable (call_site, message) that reports a missing origin in a running host.
│   │   ├── def origin_may(permission, action) # True when the active origin's class grants permission.
│   │   ├── def require_origin_permission(permission, action) # Raises AuthorityRefusal if the current origin class lacks the permission for the requested action.
│   │   ├── def require_human_origin(action) # Raises PermissionError unless a person started the active call ('ui' or 'cli').
│   │   ├── def require_origin(action) # Returns the active origin, handling a missing one as a bug (raised under test mode, reported otherwise).
│   │   ├── def start_thread(target, args, kwargs) # Starts a one-off thread that carries the starter's context (origin, workspace and baggage), which Python does not copy.
│   │   ├── def start_timer(interval, target, args, kwargs) # Starts a daemon timer that runs target under the starter's context (see start_thread).
│   │   ├── class ExecutionFrame    # Slotted execution frame bound to contextvars; carries the call's origin and context-wide metadata.
│   │   ├── def execution_frame(workspace_id, transport, method, payload, ...) # Context manager binding an ExecutionFrame; handles inheritance of origin, workspace, and baggage.
│   │   ├── def get_current_frame() # Returns the currently active ExecutionFrame on this context/thread, or None.
│   │   ├── def get_current_origin() # Who started the active call chain ('ui', 'worker', or a host-set origin such as 'mcp'), or None outside a frame.
│   │   ├── def get_current_baggage() # Returns a shallow copy of the active ExecutionFrame's domain-agnostic baggage dictionary.
│   │   ├── def set_tenant_resolver(resolver_fn) # DI Interface: Registers a transport-agnostic callable returning the active tenant workspace_id.
│   │   ├── def resolve_active_tenant(default) # Resolves the active workspace_id from the active ExecutionFrame or injected tenant_resolver.
│   │   ├── def sniff_tenant_id()   # Returns the active tenant workspace_id (defaults to 'default').
│   │   ├── def get_control_dir_name() # SSOT for resolving the active host control directory name (defaults to '.akasa').
│   │   ├── def get_daemon_cwd()    # Returns the anchored working directory of the Akasa daemon.
│   │   ├── def set_daemon_cwd(new_cwd) # Updates the anchored working directory of the Akasa daemon.
│   │   ├── def register_trusted_host_suffix() # DI Interface: Registers trusted reverse-proxy/tunnel hostname suffixes (e.g., '.internal.net').
│   │   ├── def get_trusted_host_suffixes() # Returns the tuple of registered trusted host suffixes.
│   │   ├── def reclaim_process_memory() # Tier 1 Kernel Memory Governance: Forces Python garbage collection and releases free glibc arenas back to the OS.
│   │   ├── def is_port_listening(port, host) # Checks if a TCP port is actively accepting connections on the given host.
│   │   ├── def can_bind_port(port, host) # Checks if a TCP port is free to bind on the given host interface.
│   │   ├── def allocate_ephemeral_port(host) # Asks the OS kernel for an available ephemeral TCP port.
│   │   ├── def atomic_write_bytes(filepath, data, mode, lock) # Atomically writes bytes to filepath using a dot-prefixed sibling temporary file, os.fsync, permission preservation, and os.replace.
│   │   ├── def atomic_write_text(filepath, content, encoding, mode, ...) # Atomically writes UTF-8 text to filepath via atomic_write_bytes.
│   │   ├── def clone_json_value(val) # Fast recursive container cloner for JSON-compatible structures (dicts/lists/tuples) without copy.deepcopy overhead.
│   │   ├── class BoundedCache      # Ring 0 thread-safe bounded LRU cache with causal revision-token validation, optional monotonic TTL, defensive value cloning ('json' | 'deepc...
│   │   ├── def get_registered_cache_stats() # Returns entry counts for all registered Ring 0 BoundedCache instances.
│   │   ├── def thread_safe_cache(ttl, key_maker) # A non-blocking, single-flight TTL cache with invalidation race protection.
│   │   ├── def typeddict_to_openapi(td_class) # Transforms a Python TypedDict into an OpenAPI 3.0 JSON Schema object natively.
│   │   ├── def generate_idempotency_hash(payload) # Generates a deterministic JSON string hash for a dictionary payload.
│   │   ├── def parse_uri(path_str) # SDK Helper: Parses any scheme:// or relative path into (volume, relative_path).
│   │   ├── def fold_vfs_events(events) # Mathematical state machine for VFS event stream folding.
│   │   ├── def slugify(text)       # Normalizes arbitrary text into a clean lowercase alphanumeric slug.
│   │   ├── def is_subpath(child_path, parent_path) # Returns True if child_path resolves inside or equal to parent_path without prefix collision.
│   │   ├── def build_tree_dict(file_paths) # Builds a nested dictionary representing a directory hierarchy from a list of file paths.
│   │   ├── def generate_ascii_tree(file_paths) # Renders an ASCII directory tree string from a list of file paths.
│   │   ├── def resolve_dag_wavefronts(items, id_key, parents_key, order_key) # Compiles a list of node dictionaries into level-order topological wavefronts (generations) using stdlib graphlib.TopologicalSorter.
│   │   └── def reset()             # Clears context state, file locks, and caches to facilitate isolated test harness execution.
│   ├── db.py                       # Ring 2: Thread-local SQLite connection pool and WAL schema migrations
│   │   ├── class Row(sqlite3.Row)  # A query result row: sqlite3.Row (read by column name or position, unpacks to its values) plus a dict-style get().
│   │   ├── def set_db_physics_resolvers(physics_fn, all_workspaces_fn) # DI Interface: Ring 2 state module binds workspace physics resolvers so db.py has zero upward dependencies.
│   │   ├── def register_schema(ext_name, schema_dict) # Registers a declarative SQLite schema for automatic workspace migration.
│   │   ├── def apply_declarative_schema(db_name, schema_dict, workspace_id) # Generates CREATE TABLE (including '__constraints__' and '__indexes__') and executes ALTER TABLE ADD COLUMN migrations via diffing.
│   │   ├── def provision_workspace_schemas(workspace_id) # Applies all registered declarative SQLite schemas for a specific tenant workspace.
│   │   ├── def recover_corrupt_databases(workspace_id) # Self-healing recovery routine: salvages rows from *.db.corrupt_* dumps inside the workspace's cache/db directory.
│   │   ├── def migrate_legacy_sqlite_paths(workspace_id, db_name, table, column, ...) # Updates legacy substring paths inside a specific workspace SQLite table column if the database exists.
│   │   ├── def init_declarative_schemas(**kwargs) # Automatically provisions schemas and boots workspaces across all tenants.
│   │   ├── def close_workspace_connections(workspace_id, **kwargs) # Evicts and closes thread-local SQLite connections for an unmounting tenant workspace.
│   │   ├── def evict_cached_connection(workspace_id, db_name) # Safely closes and removes a single cached database connection on the current thread.
│   │   ├── def close_thread_connections() # Closes and purges all cached SQLite connections on the calling thread to prevent FD leaks in per-request WSGI threads.
│   │   ├── def reset()             # Closes thread-local SQLite connections and increments generation to retire connections across all threads.
│   │   └── def get_connection(db_name, workspace_id) # Returns a thread-local SQLite connection, using 3-workspace/16-database LRU pooling and auto-schema application.
│   ├── events.py                   # Thread-safe SSE event bus and client queue manager
│   │   └── class EventBus          # Thread-safe Server-Sent Events (SSE) broadcasting bus and subscriber queue manager.
│   ├── extension.py                # Ring 4: Extension SDK context wrappers, SettingsManager, and JobManager
│   │   ├── def extension_auth(ext_name) # HTTP route decorator verifying that ext_name is enabled in the target workspace.
│   │   ├── class SettingsUpdateResponse(TypedDict) # Response schema returned on extension settings mutation.
│   │   ├── class JobManager        # SDK interface for managing background worker jobs, ephemeral artifacts, and execution chains.
│   │   ├── def get_registered_capabilities() # Returns a shallow copy of the global transport-agnostic capability registry.
│   │   ├── def is_machine_callable(cap_id, method) # The one answer to 'may a machine call this?' (Layer 1). With no method: whether any method is machine-callable.
│   │   ├── class DatabaseWrapper   # Lightweight ORM/CRUD wrapper for centralized SQLite access.
│   │   ├── class ExtensionContext  # Pre-scoped context object for SDK routes providing workspace-keyed access to storage, orchestration, and VFS.
│   │   └── class AkasaExtension    # Agnostic Blueprint wrapper enforcing tenant isolation, API routing, authorization, and SQLite schema migrations.
│   ├── hooks.py                    # Priority event bus (HookRegistry) and authorization engine
│   │   ├── class HookPayload_MutateWorkspaceConfig(TypedDict) # Payload for mutate_workspace_config hook.
│   │   ├── class HookPayload_VFSMutated(TypedDict) # Payload for vfs_mutated background telemetry broadcast.
│   │   ├── class HookPayload_WorkspaceScoped(TypedDict) # Base payload containing workspace_id context.
│   │   ├── class HookPayload_WorkspaceShutdown(TypedDict) # Payload emitted on workspace teardown.
│   │   ├── class HookPayload_RegisterManifestSignatures(TypedDict) # Payload for tenant delta manifest signature collection.
│   │   ├── class HookPayload_ExecuteIdentityHandshake(TypedDict) # Payload for peer authentication handshake evaluation.
│   │   ├── class HookPayload_IsTrustedOrigin(TypedDict) # Payload for Origin/Referer hostname verification.
│   │   ├── class HookPayload_VFSMountMissing(TypedDict) # Payload emitted when an unmounted volume target is accessed.
│   │   ├── class HookPayload_PreFileSave(TypedDict) # Payload emitted immediately before physical VFS disk mutation.
│   │   ├── class HookPayload_JobBatonPassed(TypedDict) # Telemetry payload emitted during background worker step transitions.
│   │   ├── class HookPayload_SystemError(TypedDict) # System-wide error telemetry payload for unhandled exceptions.
│   │   ├── class HookPayload_LeaseEnded(TypedDict)
│   │   └── class HookRegistry      # The central Event Bus for the Akasa Micro-Kernel; background hooks run with the emitter's origin.
│   ├── http_answers.py             # New (ring 4): write_failure_answer, the one HTTP answer for a write that didn't land on every route (held 202, refused 403 including an auth...
│   │   └── def write_failure_answer(exc) # Returns the (body, status) for a request write that failed, was held, or was refused.
│   ├── leases.py                   # Generic leases (ADR 0020): taken by name in a workspace, renewed only by activity, lapsing after an idle timeout or released; each taking an...
│   │   ├── class LeaseError(ValueError) # A lease call with a name, workspace, timeout, deadline or id akasa can't use.
│   │   ├── def is_lease_id(value)  # Whether `value` is shaped like a lease instance's id: '<workspace>/<name>#<instance>'.
│   │   ├── def acquire_lease(name) # Returns the id of the name's live instance in the workspace, renewed with the new timeout (and taken back, if it was released); when the nam...
│   │   ├── def renew_lease(lease_id) # Records activity on a live instance (its idle clock starts again).
│   │   ├── def release_lease(lease_id) # The host is done with the instance.
│   │   ├── def lease_is_live(lease_id) # Whether the instance is live: renewed within its idle timeout, or held by a run within its deadline, and not ended.
│   │   ├── def lease_info(lease_id) # A live instance's workspace, name, idle timeout, seconds idle, whether it was released, and how many runs hold it by kind ('job', 'hook', 'w...
│   │   ├── def sweep_leases(workspace_id) # Ends every instance (of one workspace, or all) whose time is up, ends the holds past their deadlines, announces and reports each, and return...
│   │   ├── class carry_lease       # Runs the block under the instance (added to the execution context's baggage, beside any it already carries), so the work started there carri...
│   │   ├── def current_leases()    # The ids of the lease instances the active execution context's work runs under.
│   │   ├── def leases_in(baggage)  # The lease ids an execution context's baggage carries (an empty tuple for anything malformed).
│   │   ├── def without_leases(baggage) # The baggage with its leases taken out: for work that runs as no one (a recurring job).
│   │   ├── def lease_clock()       # The clock lease times are kept on (monotonic seconds): for a run's owner that counts down a deadline.
│   │   ├── def hold_for_work(baggage, kind, what) # For whoever queues work (the event bus, the VFS write queue, the workers): one run holds the live instances its baggage carries until `end_h...
│   │   ├── def held_by(token)      # The live instances a hold still holds: none once its run has ended, it was found past its deadline, or all its instances were ended by force...
│   │   ├── def end_hold(token)     # The run is over, however it ended.
│   │   ├── def end_holds_in(payloads) # For a queue whose payloads each carry their hold under '_lease_hold' (the VFS write queue): ends each payload's hold, once, taking it out of...
│   │   ├── def set_lease_announcer(announcer) # DI Interface: the event bus (Ring 1) registers how an ended instance is announced: called with lease_id, name, reason, workspace_id and ende...
│   │   ├── def set_overrun_reporter(reporter) # DI Interface: the event bus (Ring 1) registers how a run past its deadline is reported: called with what (the run), kind, deadline (seconds)...
│   │   ├── def report_overrun(what, kind, deadline, lease_ids, ...) # Reports a run that held leases past its deadline, once to each workspace whose lease it held.
│   │   └── def reset()             # Forgets every instance and hold (test isolation and a reset of the host's state).
│   ├── merge.py                    # The three-way text merge, rewritten as one algorithm that also exists line for line in sutram's JavaScript (issue #18).
│   │   └── def three_way_merge_text(base_text, disk_text, incoming_text) # Deterministic 3-Way Text Merger (Base -> Disk vs. Base -> Incoming).
│   ├── origins.py                  # New: the origin vocabulary (classes, permission table, MissingOriginError) moved out of context.py, which re-exports it.
│   │   ├── def origin_class(origin) # 'human', 'system' or 'machine'.
│   │   ├── class AuthorityRefusal(PermissionError) # The active origin may not do this (an audience, configuration or secret check said no): a refusal to report, as 403 over HTTP.
│   │   └── class MissingOriginError(PermissionError) # A call reached an authority check with no origin.
│   ├── process.py                  # Volume-sandboxed process manager and execution wrapper
│   │   ├── def set_job_output_opener(opener_fn) # DI Interface: binds the job-owned output file opener without creating a process <-> workers import cycle.
│   │   ├── class JobCancelledError(RuntimeError) # Raised when an immediate job is cancelled before or during child process execution.
│   │   ├── def mark_job_cancelled(job_id) # Marks job_id as cancelled and kills any active child process tree registered under it.
│   │   ├── def is_job_cancelled(job_id) # Returns true if the given job ID is registered as cancelled in the process manager.
│   │   ├── def clear_job_cancelled(job_id) # Removes a job from the cancellation registry and clears its associated active process.
│   │   ├── def reset()             # Clears active job-process tracking and cancelled job IDs for isolated test harnesses.
│   │   ├── def execute_binary(cmd, cwd, env, check, ...) # Universal binary execution wrapper resolving PATH, venv, and module CLI fallbacks with process tree isolation.
│   │   └── class ProcessManager    # Volume-sandboxed subprocess runner enforcing workspace directory boundaries.
│   ├── py.typed                    # PEP 561 marker for static typing compliance
│   ├── security.py                 # The core security extension: the settings hub shows where the master key lives and its fingerprint, with human-only Copy key (security/key/r...
│   ├── settings.py                 # A2.12 Part 1 implementation (Gemini rounds 1 to 3, combined by Claude).
│   │   ├── def get_registered_settings_schemas(workspace_id) # Evaluates and returns all registered declarative settings schemas for the target workspace.
│   │   ├── class SettingsManager   # Multi-scoped settings resolver across daemon, workspace, repo, and secure scopes; set and update raise VFSWriteNotLanded when a write didn't land.
│   │   └── class StoreManager      # Scoped key-value JSON persistence manager for extension data.
│   ├── state.py                    # Ring 2: Workspace physics, extension enablement, and causal parsed-object JSON configuration cache
│   │   ├── def register_secret_file_name() # Names a file the host keeps secrets in, so writing, moving or deleting it in a control directory needs write_secret.
│   │   ├── def register_configuration_files() # DI Interface: Adds JSON file names whose writes are configuration (people and 'system' only).
│   │   ├── def resolve_global_key_path(control_dir_name) # Returns the global master_key.txt path, isolating test sandboxes from mutating Path.home().
│   │   ├── def config_write_permission_for(filepath) # Determines required permissions ('write_secret' or 'write_configuration') based on file location and metadata.
│   │   ├── def require_config_write_permission() # Raises PermissionError when the active origin may not write (save, move or delete) one of these files.
│   │   ├── def config_read_permission_for(filepath) # The permission a read of filepath needs: 'read_git' for a path git keeps its settings, history and hooks in (_is_git_configuration: anything...
│   │   ├── def require_config_read_permission() # Raises PermissionError when the active origin may not read one of these files.
│   │   ├── def heal_daemon_config_files(remove_legacy_system_json) # Kernel-level daemon config healer: Synchronizes any legacy system.json into workspaces.json and host.json.
│   │   ├── def get_system_index_path() # Returns the canonical path to the daemon's workspaces.json routing index.
│   │   ├── def get_daemon_host_config_path() # Returns the canonical path to the daemon's host.json settings file.
│   │   ├── def get_json_cache_stats() # Returns telemetry statistics for the internal BoundedCache-backed JSON configuration cache.
│   │   ├── def get_kernel_memory_telemetry() # Combines VFS read/write cache statistics and JSON config cache statistics with registered BoundedCache stats into a single telemetry dict.
│   │   ├── def load_json_config(filepath, default_fallback) # Reads and parses a JSON configuration file backed by the VFS Read-Your-Writes cache and BoundedCache.
│   │   ├── def save_json_config(filepath, data, workspace_id) # Stages a JSON configuration write, updates the parsed object cache, and returns the write's ticket (None when nothing needed writing); raises VFSWriteRefused or VFSWriteHeld when it didn't land.
│   │   ├── def get_workspace_physics(workspace_id) # Resolves the canonical (config_path, workspace_root) 2-tuple for a tenant workspace.
│   │   ├── def get_physics_for(workspace_id) # Alias for get_workspace_physics(workspace_id).
│   │   ├── def get_tenant_control_dir(workspace_id) # Returns the control directory path for the specified tenant workspace.
│   │   ├── def get_all_workspace_ids() # Returns a list of all registered tenant workspace IDs (always including 'default').
│   │   ├── def load_config(workspace_id) # Loads the active tenant's config.json and applies mutate_workspace_config hook listeners.
│   │   ├── def register_core_module(ext_name) # DI Interface: Host OS declares its foundational modules.
│   │   ├── def get_core_modules()  # Returns a copy of the registered foundational core module names.
│   │   ├── def is_core_module(ext_name) # Returns True if ext_name is registered as a foundational core module.
│   │   ├── def get_active_modules(workspace_id) # Returns a sorted list of all active modules (registered core modules + enabled workspace extensions).
│   │   ├── def is_extension_enabled(ext_name, workspace_id) # Returns True if ext_name is a core module or enabled in the active workspace's extensions list.
│   │   ├── def resolve_sandbox_path(filepath, workspace_id) # Tier 1 Safe Path Resolution: Prevents directory traversal breakouts.
│   │   ├── def resolve_system_artifact_path(filepath, workspace_id) # Safely resolves a system artifact path inside active or registered tenant control directories.
│   │   └── def reset()             # Purges JSON configuration caches and load_config TTL cache for isolated test harnesses.
│   ├── sync.py                     # Ring 3: Kernel state heartbeat and system delta calculator
│   │   └── def get_system_deltas(workspace_id, since_ts) # Calculates lightweight system deltas and collects domain-specific signatures.
│   ├── templates.py                # Template placeholders ({{ var }}, {{ var | fallback | default }}) shared by hosts' prompt and routine templates, moved out of akasa/context....
│   │   ├── def register_template_vocabulary() # A host names its template words: reserved macros and prefixes are never user variables (a fallback naming a prefix that ends in '.' is a run...
│   │   ├── def extract_template_variables(text) # Scans text for {{ var }} or {{ var | default }} placeholders, ignoring host-reserved macros and namespaces.
│   │   └── def interpolate_template_variables(text, values, resolver) # Inside-out template variable interpolator for {{ var }}, {{ var | fallback_var | default }}, and nested placeholders.
│   ├── types.py                    # Tier 1 type definitions, protocols, and event contracts
│   │   ├── class VFSWriteFailure(TypedDict) # One failed queued write, as VFSWriteError.failures lists it.
│   │   ├── class FileMutationPayload(TypedDict) # Payload emitted by VFS mutation events.
│   │   ├── class JobProgressPayload(TypedDict) # Payload tracking background worker progress.
│   │   ├── class JobSchedulePayload(TypedDict) # Payload defining a scheduled background job.
│   │   ├── class JobChainStep(TypedDict) # Defines a single execution step within a background worker chain.
│   │   ├── class JobChainPayload(TypedDict) # Payload formalizing the background worker step-chaining contract (ADR 0037).
│   │   ├── class WorkspacePathsDict(TypedDict) # Spatial path mappings for an active tenant workspace.
│   │   └── class VFSStorageEngine(Protocol) # Structural interface contract for VFS operations.
│   ├── uri.py                      # Ring 0: Universal Resource Identifier parser and normalizer
│   │   └── class AkasaURI          # Zero-knowledge Universal Resource Identifier.
│   ├── utils.py                    # Ring 2: Unified compatibility facade re-exporting Ring 0 (context) and Ring 2 (state)
│   ├── vfs.py                      # Ring 2: Virtual File System, the one write door, and async write queue (re-exports vfs_router's, vfs_guard's and vfs_identity's names)
│   │   ├── def drain_write_queue(timeout) # Blocks until every queued VFS write has reached disk; on failure, logs and returns (test-harness use).
│   │   ├── def reset()             # Resets the VFS state by draining the write queue and purging caches for clean test execution.
│   │   ├── def compute_vfs_sha256(text) # Computes deterministic SHA-256 hash of file content for causal receipts.
│   │   ├── def record_vfs_ancestor(workspace_id, filepath_or_resolved, text, text_hash) # Records file revision in the in-memory ancestor ring buffer.
│   │   ├── def lookup_vfs_ancestor(workspace_id, filepath_or_resolved, base_hash, fallback_base_content) # Retrieves historical file content from ancestor cache by hash.
│   │   ├── def get_vfs_cache_stats() # Returns public telemetry statistics for the VFS read cache and write queue.
│   │   ├── def set_mount_authorizer(authorizer_fn) # DI Interface: Host OS registers its peer-to-peer mount authorization policy.
│   │   ├── class InterWorkspaceVFSDriver # Zero-copy Inter-Workspace VFS Driver (ws://<source_workspace_id>/<domain>/<relative_path>); registered into vfs_router's drivers.
│   │   ├── def sync_vfs_barrier(workspace_id, timeout, seqs) # Waits until VFS writes queued before the call are flushed; with seqs (write tickets), raises VFSWriteError for any that failed.
│   │   ├── def start_vfs_pipeline(**kwargs) # Starts the background worker thread for asynchronous VFS writes.
│   │   ├── def stop_vfs_pipeline(**kwargs) # Drains and terminates the background VFS commit worker thread.
│   │   ├── def is_protected_vfs_target(filepath, workspace_id, is_absolute_artifact) # True when filepath or its identity (the file a URI names in the workspace, or a host path with links followed) is a host-protected target or would shadow one.
│   │   ├── def execute_confirmed_protected_write(workspace_id, filepath, content, data) # Writes or deletes one protected target for the host's human confirmation path; every other guard still applies.
│   │   ├── def execute_vfs_move(workspace_id, filepath, dest_path) # Queues an atomic file move through the one write door; protected targets are routed to the host handler, refused paths answered 400/403.
│   │   ├── def execute_vfs_delete(workspace_id, filepath) # Queues an atomic file deletion through the one write door; protected targets are routed to the host handler, refused paths answered 400/403.
│   │   ├── def execute_vfs_bulk(workspace_id, operations) # Checks every item through the one write door, then queues item by item: refused items listed under `refused`, protected ones routed to the host handler.
│   │   ├── def execute_vfs_batch(workspace_id, operations) # The write transaction: queued only if every operation passes the one write door; otherwise VFSBatchRefused names each refused path and nothing is staged.
│   │   ├── def execute_vfs_save(workspace_id, filepath, content, data) # Stages and queues an atomic file save through the one write door; protected targets are routed to the host handler.
│   │   ├── class VFSTransaction    # Immediate or buffered (context-manager) VFS mutations with read_with_revision() causal tokens; protected mutations (by identity) are held and go to the host handler only once the transaction's writes pass (answers in `protected`); the buffer, one write or several, commits through execute_vfs_batch.
│   │   └── class MemoryVFSTransaction(VFSTransaction) # Canonical in-memory VFSTransaction backed by a dict (`files`), implementing the full VFS contract without disk I/O.
│   ├── vfs_ancestors.py            # Merge bases: the recent versions of each file, by physical path and content hash, for three-way merges (split out of vfs.py).
│   │   ├── def content_sha256(text) # Computes a SHA-256 hash of the provided text string.
│   │   ├── def record(resolved, text, text_hash) # Keeps `text` as a version of the file at `resolved`; returns its hash.
│   │   ├── def lookup(resolved, base_hash) # The version of the file at `resolved` whose hash is `base_hash`, or None.
│   │   ├── def relocate(resolved_src, resolved_dest) # Moves a file's versions with the file.
│   │   ├── def forget(resolved)    # Drops the versions of `resolved` and of everything under it.
│   │   └── def reset()             # Clears all historical file revisions from the ancestor cache.
│   ├── vfs_guard.py                # The write guards (protected targets, the protected-write handler, the configuration gate) move out of vfs.py, as planned in Part 5 of the de...
│   │   ├── def register_protected_vfs_targets() # DI Interface: Host OS registers protected (namespace, basename) pairs that VFS mutations must refuse.
│   │   ├── def register_protected_volumes() # DI Interface: Host OS registers volumes (such as 'ctx://prompts') whose files only a person writes directly.
│   │   ├── def register_protected_folders(source) # DI Interface: like register_protected_volumes, for real folders that aren't volumes of their own (the places a host's loaders read the same...
│   │   ├── def forget_protected_folders() # Drops the folder lists kept for the folder check (a VFS reset, a new source).
│   │   ├── def set_vfs_write_authorizer(authorizer_fn) # DI Interface: Ring 2 state binds the configuration gate (Layers 2 and 3).
│   │   ├── def authorize_vfs_write() # The configuration and secret gate every VFS write passes, for a host that writes a file outside the VFS: hands the authorizer each path's identity, refuses a path with none.
│   │   ├── def set_vfs_read_authorizer(authorizer_fn) # DI Interface: Ring 2 state binds the read gate.
│   │   ├── def authorize_vfs_read() # The read gate every VFS read passes, for a host that reads a file outside the VFS (a binary download): raises PermissionError when the activ...
│   │   ├── def set_protected_write_handler(handler) # DI Interface: the host decides what happens to a mutation that touches a protected target; without a handler it is refused.
│   │   ├── class VFSBatchRefused(PermissionError) # A write refused whole, nothing staged; `refused` lists each refused path as the caller named it, with kind and reason.
│   │   ├── def caller_data(data, check) # A caller's data as queued for the commit worker: without private ('_') keys, so only akasa sets its own (_identities, _batch, _pending_seq:...
│   │   ├── def check_write_batch(workspace_id, operations, locate, is_read_only, ...) # The one write door's check, for a whole batch of plain operations ({action: save|delete|move, filepath, content, dest_path, delete_source, i...
│   │   ├── def carried(check)      # The identities a check saw, by role, carried to the commit.
│   │   ├── def move_as_checked(src, dest, name_inside, named) # Carries out a queued move and returns where it landed: exactly where the recheck decided (`name_inside` is its LANDS_INSIDE_AS), whatever fo...
│   │   ├── def recheck_write(op, locate, roots) # At commit: why an operation's paths no longer name the files its check saw (the identities it carries as `_identities`), or None when each s...
│   │   ├── def for_one_call(check) # A per-call write's check in the rules' order: a path refused for what it names goes to no handler; else the gate's own refusal is raised; else protected goes to the handler.
│   │   └── def refusal_answer(check) # The answer to a refused write: 400 when its paths name no file (invalid, unresolvable), 403 otherwise; nothing queued.
│   ├── vfs_identity.py             # Ring 0: file identity: the real file a path names (links followed, case folded below the mount point of a case-insensitive volume, a new file as its folder's real path plus its name).
│   │   ├── class UnresolvablePath(ValueError) # A path that names no file akasa can identify (kind: unresolvable or outside_volume); callers refuse it, never skip it.
│   │   ├── class FileIdentity(str) # A file's identity: compares, hashes and pickles by value; `real` (as spelled on disk), `folded`, `volume` and `uri` (None outside every volume), contains(other) by whole path segments.
│   │   ├── def set_case_probe(probe) # DI Interface: replaces how a volume's case sensitivity is detected (unknown counts as insensitive).
│   │   └── def reset()             # Forgets what was learned about volumes (case sensitivity, mount points).
│   ├── vfs_router.py               # Ring 2: the volume router, split out of vfs.py (which re-exports it): mount table, drivers, URI to host path, and identities from a URI or a real path, located in their volume.
│   │   ├── def set_vfs_artifact_path_resolver(resolver_fn) # DI Interface: Ring 2 state module binds resolve_system_artifact_path so the router has zero upward dependencies.
│   │   ├── class DefaultVFSDriver  # Standard filesystem VFS driver mapping logical paths to physical volume targets; a path is judged by the deepest volume it lands in: '..' above it, out of every volume, or into a volume with its own driver resolves to None.
│   │   ├── def register_driver(scheme, driver_instance, volume) # Registers a custom VFS driver for a URI scheme or volume.
│   │   ├── def mount_volume(workspace_id, scheme, volume, physical_target) # Binds a logical volume target to a physical directory path.
│   │   ├── def resolve_physical_path(filepath, workspace_id, is_absolute_artifact) # Public SSOT gateway for resolving a canonical URI to its physical host path; a bare path names nothing (None).
│   │   ├── def frozen_roots(workspace_id) # The volume roots reused for a write-door pass or a queued write at commit while the mount table's generation stands.
│   │   ├── def volume_roots(workspace_id) # The identity of every mounted volume's root folder in the workspace, located; cached on the mount table's generation (and each folder's real path and stat, the case probe's generation).
│   │   ├── def located(ident, workspace_id, own) # `ident` with where it lives: the deepest mounted volume holding it and its canonical URI there, or None and None outside every volume.
│   │   ├── def file_identity(filepath, workspace_id, is_absolute_artifact) # The identity of the file a URI names (URIs only; a real absolute path with is_absolute_artifact), located; a link out of every volume is the file it points at, located outside; raises UnresolvablePath.
│   │   ├── def write_identity(filepath, workspace_id, is_absolute_artifact, resolve) # The identity a write acts on: a bare path is refused (invalid), a link out of every volume or into a volume with its own driver is outside_volume.
│   │   ├── def names_a_file(filepath, is_absolute_artifact) # True for a URI with a scheme, or with is_absolute_artifact a real absolute path.
│   │   ├── def walk_uris(directory_path, workspace_id, exts) # The file URIs under a folder URI (VFSTransaction.walk): none for a bare path; no folder in a different volume with its own driver; a file link only when the router serves it.
│   │   └── def path_identity(path, workspace_id) # The identity of an absolute filesystem path (paths only), located: the same identity file_identity gives for a URI naming that file.
│   ├── vfs_tickets.py              # Write tickets: the record of queued VFS writes that failed, and VFSWriteError, which reports them (split out of vfs.py).
│   │   ├── class VFSWriteNotLanded(Exception) # A write that is not on disk.
│   │   ├── class VFSWriteError(VFSWriteNotLanded, OSError) # A queued VFS write whose ticket was passed to sync_vfs_barrier failed.
│   │   ├── class VFSWriteRefused(VFSWriteNotLanded, PermissionError) # A write the VFS refused before queuing it, carrying the refusal body and optional status code.
│   │   ├── class VFSWriteHeld(VFSWriteNotLanded) # A write the VFS handler held for confirmation, carrying the handler's answer body.
│   │   ├── def record_failed_write(ticket, workspace_id, filepath, error) # Remembers that a queued VFS write identified by its ticket failed.
│   │   ├── def ticket_list(tickets) # Validates and returns a list of VFS ticket integers (1+) or Nones, raising TypeError on invalid inputs.
│   │   ├── def failed_writes(tickets, workspace_id, issued_upto) # The recorded failures among `tickets`, each once, in the order given.
│   │   └── def reset(dropped_upto) # Forgets every recorded failure (kernel reset).
│   ├── vfs_view.py                 # New Ring 2 module: the VFS's in-memory view of file contents, moved unchanged from akasa/vfs.py, plus last_ticket, view_counts, reset_view a...
│   │   ├── def set_ancestor_recorder(recorder) # Sets how a cached read keeps its text as a merge base; akasa.vfs registers record_vfs_ancestor("default", ...).
│   │   ├── def has_pending_vfs_write(resolved_path) # Returns True if resolved_path currently has an un-flushed write in _VFS_PENDING_WRITES.
│   │   ├── def read_cached_physical_text(resolved_path, bypass_read_cache) # Unified Ring 2 Read-Your-Writes primitive: Inspects _VFS_PENDING_WRITES first (returning (-seq, content)), then _VFS_READ_CACHE (verifying s...
│   │   ├── def evict_vfs_cache(resolved_path, preserve_ancestors) # Purges a path and its children from VFS read caches, optionally preserving ancestor records.
│   │   ├── def last_ticket()       # The newest ticket issued so far (a barrier waits for writes up to it).
│   │   ├── def view_counts()       # (files in the read cache, its size in MB, files with a pending write), for telemetry.
│   │   └── def reset_view()        # Purges the read cache and the pending overlay; returns the last ticket issued before the purge.
│   └── workers/                    # Metronome worker engine and job ledger
│       ├── __init__.py             # Metronome worker engine, task scheduler, and job ledger
│       │   ├── class ChainStepSchema(TypedDict) # Specification schema for an execution step in a worker chain.
│       │   ├── class ChainStepArtifact(TypedDict) # Standard output envelope returned by a worker chain step.
│       │   ├── def resolve_dag_chain(ctx, hook_name) # Generic Akasa DAG Orchestrator.
│       │   ├── def validate_worker_kwargs(ext_name, callback_name, kwargs, allow_extra) # Synchronously validates worker keyword arguments against the registered function signature and type annotations, and verifies strict JSON se...
│       │   ├── def validate_dag_chain_kwargs(steps, kwargs) # Validates shared pipeline kwargs across all steps in a DAG chain.
│       │   ├── def start_dag_chain(steps, workspace_id, on_complete_hook, job_category, **kwargs) # Parallel-capable DAG Chain Coordinator.
│       │   ├── def run_parallel(fn, items, max_workers) # Executes `fn(item)` across `items` using the shared bounded Akasa I/O ThreadPoolExecutor with contextvars propagation and deterministically closes thread-local SQLite co...
│       │   ├── def register_callback(ext_name, callback_name, func, raw_func) # Extensions register their background functions here to be triggered by the Metronome.
│       │   ├── def submit_job(job_id, ext_name, callback_name, interval_ms, ...) # Schedules a recurring background task in the SQLite Ledger.
│       │   ├── def submit_one_shot_job(job_id, ext_name, callback_name, delay_ms, ...) # Schedules a one-time delayed task.
│       │   ├── def cancel_job(job_id, workspace_id) # Cancels and removes a scheduled background job from the Metronome ledger.
│       │   ├── def cancel_immediate_job(job_id, workspace_id) # Cancels a pending or processing immediate job; kills process tree only for processing jobs.
│       │   ├── def pause_job(job_id, workspace_id) # Freezes a scheduled job in the Metronome ledger without deleting its record.
│       │   ├── def resume_job(job_id, workspace_id, reset_timer) # Restores a paused job to pending status, optionally recalculating next_run_at.
│       │   ├── def submit_immediate_job(job_id, ext_name, callback_name, args_json, ...) # Drops a task directly into the active ThreadPoolExecutor and logs its lifecycle for UI polling.
│       │   ├── def update_immediate_job_meta(job_id, meta_dict, workspace_id) # Helper for workers to safely update discrete metrics without altering stream status.
│       │   ├── def update_immediate_job_status(job_id, status, message, artifact, ...) # Helper for workers to update their streaming status.
│       │   ├── def sweep_ephemeral_artifacts(workspace_id) # Sweeps and deletes expired temporary files and old immediate jobs.
│       │   ├── def get_active_pipeline_modules(workspace_id) # Fast, single-query helper returning active_modules, pending_modules, and is_pipeline_active without scanning vfs_event_log or firing manifes...
│       │   ├── def reset()         # Quiesces background workers, resets process state, and clears workspace schema watermarks.
│       │   ├── def start_workers(**kwargs) # Starts the Metronome scheduler loop and worker thread pools.
│       │   └── def stop_workers(**kwargs) # Stops the Metronome loop, terminates worker thread pools, and requeues pending jobs on shutdown.
│       ├── job_leases.py           # How jobs hold leases (ADR 0020): a run holds its submitter's lease instances from queue to thread end under a deadline; coalesced submission...
│       │   ├── def job_baggage(deferred) # The baggage a job records from its submitter's execution context.
│       │   ├── def run_deadline_seconds(run_deadline) # A job's run deadline in seconds: the default when None, else a positive, finite number (LeaseError if not).
│       │   ├── def hold_job_run(workspace_id, job_id, deadline) # A run is queued: it holds the leases its submitter carries until `end_job_run`, or until `delay + deadline` seconds from now.
│       │   ├── def scheduled_row(conn, workspace_id, job_id, deadline, ...) # Around a scheduled row's write, under that row's lock (`write_scheduled_row` is its one caller): a one-shot's new run is taken first (a bad...
│       │   ├── def run_ends_if_not_written(run_id) # Around a row's write for a run taken before it (an immediate job's row): if the write fails, the run ends.
│       │   ├── def join_job_run(job_id, created_at) # A submission coalesced into an immediate job (the row with that id and creation time, whichever workspace queued it) holds its own leases on...
│       │   ├── def claim_waiting_run(workspace_id, job_id, args_json) # A scheduled row is being marked running (`start_scheduled_row`): the run whose id the row carries is now running (None when no run of this p...
│       │   ├── def write_scheduled_row(conn, workspace_id, job_id, ext_name, ...) # Writes a scheduled row, or replaces the one with its id, waiting to run at `next_run_at`; a one-shot's row carries a new run that holds its...
│       │   ├── def drop_scheduled_row(conn, job_id) # Cancels a scheduled row: it is deleted, and the run waiting in it, if it hasn't started, holds nothing.
│       │   ├── def pause_scheduled_row(conn, job_id) # Pauses a scheduled row (a paused one-shot may never run, so its waiting run holds nothing).
│       │   ├── def resume_scheduled_row(conn, job_id, now, reset_timer) # Puts a paused scheduled row back to waiting, from `now` plus its interval if `reset_timer`.
│       │   ├── def start_scheduled_row(conn, workspace_id, row) # The metronome starts a row it read as waiting: marked running only if it is still that row, waiting (not replaced, paused, cancelled or star...
│       │   ├── def unstart_scheduled_row(conn, job_id, run_id) # A started row's run never got a thread: it ends, and with `requeue` the row waits again (for a later boot).
│       │   ├── def finish_scheduled_row(conn, job_id, run_id) # A started row's run is done: the row it started (`started` is that row's next_run_at and arguments) waits for `next_run_at`, or is deleted w...
│       │   ├── def requeue_started_rows(conn) # Rows marked running that this process didn't start wait again: a previous process's, at boot or when a workspace's schema is set up again.
│       │   ├── def end_job_run(run_id) # The run is over, however it ended (its thread is done with it, or it will never run); with `only_waiting`, only if it hasn't started (checke...
│       │   ├── def finish_job_run(workspace_id, job_id, run_id) # An immediate job's thread is done with it (or it never got one): whoever waits on it is woken, and its run's holds end.
│       │   └── def reset()         # Forgets every run (test isolation and a reset of the host's state).
│       ├── job_tracking.py         # Which immediate jobs' threads are still running, by (workspace, job id), moved out of workers/__init__; wait_for_jobs waits on these.
│       │   ├── def track_job(workspace_id, job_id) # The job is queued for a thread.
│       │   ├── def untrack_job(workspace_id, job_id) # The job's thread is done with it (or it never got one); whoever waits on it is woken.
│       │   ├── def job_thread_runs(workspace_id, job_id) # Whether the job is queued for or held by a thread in that workspace.
│       │   ├── def tracked_job_events(workspace_id, job_id, prefix) # The events of the workspace's tracked jobs with that id or id prefix (set when each is untracked).
│       │   ├── def reset()         # Forgets every tracked job (part of workers.reset(), after the pools are quiesced) and wakes whoever waits on one.
│       │   └── def wait_for_jobs(workspace_id, prefix, job_id, timeout) # Blocks the calling thread until all matching in-flight immediate jobs complete or timeout elapses.
│       └── scratch.py              # 1b stubs for domain-neutral job scratch directory helpers and ranged file reads.
│           ├── def register_ephemeral_artifact(filepath, owner, ttl_seconds, workspace_id) # Registers a temporary file for automatic TTL garbage collection.
│           ├── def sweep_ephemeral_artifacts(workspace_id, dag_coordinators, dag_lock) # Sweeps and deletes expired temporary files/directories, old immediate jobs, and stale DAG state.
│           ├── def open_job_output(path, workspace_id) # Opens a binary write handle strictly inside an active (unexpired) job-owned folder for workspace_id.
│           ├── def read_file_range(filepath, workspace_id, offset, max_bytes) # Reads a UTF-8 file by byte offset from valid vfs/ctx URIs or active job-owned folders.
│           ├── def write_scratch_file(ext_name, filename, content, ttl_seconds, ...) # Atomically writes a single ephemeral scratch file under cache/<ext>/scratch/ and registers it for TTL cleanup.
│           ├── def create_scratch_dir(scratch_root, sources) # Creates a job-owned scratch directory copying sources (with exclusions) and linking sibling entries.
│           ├── def write_scratch_files(scratch_root, file_buffers, workspace_id) # Writes (str) or deletes (None) relative file buffers confined strictly under scratch_root inside tenant cache.
│           └── def remove_scratch_dir(scratch_root, workspace_id) # Removes a job-owned scratch directory and its corresponding entry in the ephemeral_artifacts table.
├── docs/                           # Architectural documentation and standards
│   ├── 00_index.md                 # Master documentation index
│   ├── 01_engineering_standards.md # Core engineering standards and audit guardrails
│   ├── 02_kernel_api_and_ioc_contracts.md # External SDK, DI, and IoC hook interface contracts
│   └── adrs/                       # Architectural Decision Records (ADRs)
│       ├── 0006_resource_governance_bounded_executors_and_secret_lifecycle.md # ADR 0006 specification
│       ├── 0007_kernel_bootloader_vfs_3way_merge_and_substrate_purity.md # ADR 0007 kernel bootloader, 3-way VFS merge, and substrate purity specification
│       ├── 0008_microbatched_vfs_dual_pool_workers_and_ipc_gateway.md # ADR 0008 micro-batched VFS commits, dual-pool workers, signature validation, and IPC gateway specification
│       ├── 0009_5ring_acyclic_dag_execution_frame_and_causal_state_caching.md # ADR 0009 5-ring acyclic DAG, ExecutionFrame contextvars, and causal state caching specification
│       ├── 0010_fail_closed_peer_trust_dns_rebinding_gate_and_dag_wavefronts.md # ADR 0010: Fail-Closed Peer Classification, DNS-Rebinding Host Gate, Topological DAG Wavefronts, and Test Sandbox Quiescing
│       ├── 0011_durable_credential_store_lazy_tokens_and_guarded_job_settlement.md # ADR 0011: Durable Stdlib Credential Store, Lazy Boot Token Initialization, and Claim-Guarded Worker Settlement
│       ├── 0012_host_protected_vfs_targets_and_sandbox_drainage.md # ADR 0012: Host-Protected VFS Targets, Import Shadowing Defense, and Pre-Reset Write Drainage
│       ├── 0013_process_tree_termination_and_verbatim_shell_execution.md # ADR 0013: Process-Tree Termination on Timeout and Verbatim Shell Command Execution
│       ├── 0014_host_protected_write_policy_and_execution_origin.md # ADR 0014: Host Policy for Protected Writes and Execution Origin
│       ├── 0015_public_origin_readonly_vfs_bounded_cache_and_baggage.md # ADR 0015: Public-Origin Read-Only VFS Boundary, Ring 0 BoundedCache, ExecutionFrame Baggage Propagation, and MemoryVFSTransaction
│       ├── 0016_immediate_job_cancellation_scratch_confinement_and_streaming_output.md # ADR 0016: Immediate-Job Cancellation, Job-Owned Scratch Confinement, Streaming Process Output, and Ring 4 Settings Extraction.
│       ├── 0017_origins_and_authority.md # ADR 0017, Origins and Authority: every call carries an origin, inherited and never invented; one predicate for what machines may call; confi...
│       ├── 0018_write_tickets_and_write_outcomes.md # ADR 0018, Write Tickets and Write Outcomes: every queued write has a ticket; a write that didn't land is failed, refused or held; writers that promise a result raise.
│       ├── 0019_file_identity_one_write_door_and_mount_generation.md # ADR 0019: File Identity, Mount-Table Generation, and the One Write Door.
│       ├── 0020_leases.md          # ADR 0020: leases: three invariants (a hold belongs to a run, a lease has instances, a lapse is a fact of time), the sweep table, run deadlin...
│       ├── 0021_protected_volumes.md # ADR 0021: protected volumes and folders.
│       ├── archived/               # Baseline architectural decisions assimilated into kernel
│       │   ├── 0001_domain_agnostic_ioc_and_process_sandboxing.md # ADR 0001: Domain-Agnostic Inversion of Control & Process Sandboxing
│       │   ├── 0002_thread_safe_caching_sse_bus_and_vfs_barriers.md # ADR 0002: Thread-Safe Caching, SSE Event Bus, and Non-Blocking VFS Barriers
│       │   └── 0004_vfs_bulk_mutation_batching_and_atomic_consolidation.md # ADR 0004: Asynchronous VFS Bulk Mutation Batching and Transaction Consolidation
│       └── superseded/             # Obsolete architectural decisions replaced by newer ADRs
│           ├── .gitkeep            # Git preservation marker
│           ├── 0003_openapi_reflection_dag_orchestration_and_error_hooks.md # ADR 0003 specification
│           └── 0005_parallel_dag_orchestration_vfs_ram_caching_and_inter_workspace_routing.md # ADR 0005 specification
├── pyproject.toml                  # Build system specification and dependencies
└── tests/                          # Architectural fitness tests and unit test suite
    ├── fitness/                    # Fitness rule package directory
    │   ├── __init__.py             # Unit test package initialization
    │   │   └── def run_all()       # Runs every kernel fitness rule.
    │   ├── core.py                 # Shared fitness test state, path collection, and violation reporter
    │   │   ├── class FitnessState  # Shared counter of violations found during one fitness run.
    │   │   ├── def collect_unique_files(directories, extensions) # Walks the given directories and returns each file with a listed extension once, skipping __pycache__.
    │   │   └── def report_violation(rule_name, filepath, line_num, message) # Prints one rule violation with its repo-relative location and counts it.
    │   └── rules_python.py         # AST visitor rules enforcing Tier 1 substrate purity and guardrails
    │       ├── class KernelFitnessVisitor(ast.NodeVisitor) # AST visitor that checks one kernel module against the Tier 1 substrate rules.
    │       ├── def check_pytest_discovery_mandate(repo_root, report) # Flags code patterns in tests/unit/ that cause pytest to silently skip test files, classes, or methods.
    │       └── def check_python_files() # Parses kernel/test files, runs fitness visitors, checks pytest rules, and validates CODE_INDEX entries.
    ├── fitness_functions.py        # CLI executable entry point for fitness validation
    ├── run_unit_tests.py           # CLI runner for Akasa kernel behavioral unit tests
    └── unit/                       # Behavioral unit tests for the Akasa kernel
        ├── __init__.py             # Unit test package initialization
        ├── authority_support.py    # Shared sandbox for the origin and authority tests: a temporary root, control directory, master key path and mounted volume, with per-test ho...
        │   ├── def kernel_name(module, name) # Returns module.name, or None when the plan has not added it yet.
        │   └── class AuthoritySandbox(unittest.TestCase) # Temporary root, control directory, master key path and a mounted 'alpha' volume for the default workspace.
        ├── test_auth_credentials.py # Tests for the durable, stdlib-only credential store and the lazy boot token built on it
        │   ├── class TestCredentialStore(unittest.TestCase) # credentials.py creates, reads, rotates and verifies the session token with owner-only files.
        │   └── class TestBootToken(unittest.TestCase) # get_boot_token: an explicit environment token wins; otherwise the durable token under the daemon's control dir.
        ├── test_auth_peer_trust.py # Tests for peer classification, the localhost bootstrap route, the Host gate, and the forwarding-header rule
        │   ├── class TestPeerClassification(unittest.TestCase) # S1: classify_peer is the single source of truth for request origin and fails closed on any proxy signal.
        │   ├── class TestBootstrapAndHostGate(unittest.TestCase) # S1: /auth/bootstrap only grants localhost trust to direct loopback requests; the gate rejects foreign Hosts.
        │   └── class TestForwardedHeaderMembraneRule(unittest.TestCase) # S1: the FORWARDED_HEADER_MEMBRANE fitness rule keeps forwarding-header reads inside akasa/auth/peer.py.
        ├── test_authority_review_fixes.py # New: one test per blind-review finding in akasa.
        │   ├── class TestLayerOneReviewFixes(AuthoritySandbox) # KEEP
        │   ├── class TestLayerZeroReviewFixes(AuthoritySandbox) # KEEP
        │   ├── class TestConfigurationGateReviewFixes(AuthoritySandbox) # KEEP
        │   ├── class TestMasterKeyReviewFixes(AuthoritySandbox) # KEEP
        │   ├── class TestFixReviewFindings(AuthoritySandbox) # The review of the fixes (Neon high, 12-08).
        │   ├── class TestCumulativeReviewFindings(AuthoritySandbox) # Carbon medium's review of the whole change (12-08).
        │   ├── class TestBlindWholeReviewFindings(AuthoritySandbox) # Carbon medium's blind review of the whole change (12-08).
        │   ├── class TestSecondBlindWholeReviewFindings(AuthoritySandbox) # Carbon medium's second blind review of the whole change (12-08).
        │   ├── class TestThirdBlindWholeReviewFindings(AuthoritySandbox) # Carbon medium's third blind review of the whole change (12-08).
        │   └── class TestFourthBlindWholeReviewFindings(AuthoritySandbox) # Carbon medium's fourth blind review of the whole change (12-08).
        ├── test_bounded_cache_baggage_and_public_origin.py # Behavioral unit tests for Ring 0 BoundedCache, ExecutionFrame baggage propagation, public-origin read-only VFS enforcement, MemoryVFSTransac...
        │   ├── class TestBoundedCache(unittest.TestCase) # BoundedCache enforces LRU capacity, revision matching, monotonic TTL, defensive cloning, and reset purging.
        │   ├── class TestExecutionFrameBaggageAndWorkers(unittest.TestCase) # ExecutionFrame baggage merges across nested frames, run_parallel(), and worker job payloads.
        │   └── class TestPublicOriginReadOnlyVfsAndMemoryVfs(unittest.TestCase) # Unauthenticated public routes execute with origin='public' and are blocked from mutating the VFS.
        ├── test_event_bus_barrier.py # Tests that the event-bus barrier waits for every background hook queued before it, reports a timeout, and that reset_state() waits for queue...
        │   └── class TestEventBusBarrier(unittest.TestCase) # A background hook still running must hold up the barrier and the test-harness reset.
        ├── test_git_dir_reads.py   # #145, written red first: no machine origin, and no frame, reads a git path or the credential store through the VFS; a planted repository lay...
        │   ├── class TestGitPathsNeedTheReadPermission(AuthoritySandbox) # Verifies that git paths and credential stores require explicit permissions, restricting machine-level VFS access.
        │   ├── class TestWhatCountsAsGits(AuthoritySandbox) # git's credential store counts (Fable, check 1); a folder doesn't become git's by its contents, so a machine can't lock machines out of a rep...
        │   └── class TestReadGateRule(AuthoritySandbox) # READ_GATE_MANDATE flags a kernel read through the view outside the allowed functions, by name, alias or attribute (Opus, check 1: an aliased...
        ├── test_git_dir_writes.py  # #142: tests for git paths through the configuration gate and every VFS write path.
        │   └── class TestGitPathsAreConfiguration(AuthoritySandbox) # Git paths are configuration: no machine writes them through any VFS path; people and the system can.
        ├── test_kernel_hardening.py # Unit tests for RFC 0048 VFS micro-batching, idempotency, slotted AkasaURI, hook auth caching, and SQLite PRAGMAs
        │   └── class TestAkasaKernelHardening(unittest.TestCase) # Behavioral unit tests for RFC 0048 Akasa Micro-Kernel hardening, VFS idempotency, and system isolation.
        ├── test_kiemma_isolation.py # 1b failing test for KIEMMA_IMPORT_ISOLATION in akasa's fitness suite (asserts the specific rule name fired).
        │   └── class TestKiemmaImportIsolation(unittest.TestCase) # Production code in akasa must never import kiemma (any import form).
        ├── test_leases.py          # Leases: the invariants, the sweep table, holds by jobs, one-shots, hooks and writes, deadlines, scheduled rows, settle retries.
        │   ├── class LeaseCase(unittest.TestCase) # Provides test base methods for managing lease lifecycles, background jobs, and event-driven cleanup.
        │   ├── class TestLifecycle(LeaseCase) # Tests fundamental lease acquisition, renewal, workspace scoping, and automatic expiration/sweeping.
        │   ├── class TestALapseIsAFactOfTime(LeaseCase) # Tests that leases terminate at the correct deadline regardless of activity or when they are detected.
        │   ├── class TestLeaseCallsNeverBlock(LeaseCase) # Tests that lease management operations remain performant and non-blocking under high contention.
        │   ├── class TestTheHostsRouterIsNotOnTheCallersThread(LeaseCase) # Tests that event bus routing and error reporting do not introduce synchronous delays to the host.
        │   ├── class TestCarrying(LeaseCase) # Tests that lease context is correctly attached to execution environments and baggage is validated.
        │   ├── class TestHolds(LeaseCase) # Tests that holds correctly enforce run deadlines and manage termination for tasks and hooks.
        │   ├── class TestJobsHoldLeases(LeaseCase) # Tests that active job execution extends lease lifespans and that terminations are handled gracefully.
        │   ├── class TestDelayedOneShotsHoldLeases(LeaseCase) # Tests that scheduled one-shot tasks manage their lease holds during pending, running, or cancelled states.
        │   ├── class TestBackgroundHooksHoldLeases(LeaseCase) # Tests that background hook emissions maintain lease validity until completion or deadline expiration.
        │   ├── class TestQueuedWritesHoldLeases(LeaseCase) # Tests that queued database writes hold their associated leases until commit, even during failures.
        │   ├── class TestRound3hFixes(LeaseCase) # Tests regression fixes for lease cross-workspace interaction, deadline handling, and job cancellation.
        │   ├── class TestRound3iRaces(LeaseCase) # Tests race conditions involving job submission, joining, and termination states.
        │   ├── class TestRound3jRowSteps(LeaseCase) # Tests row-level state machine transitions and write failures under the Metronome ledger.
        │   ├── class TestRound3lOneOwner(LeaseCase) # Round 3l: a scheduled job's ledger row has one owner, the job lease module, which changes it only together with its run, under that row's on...
        │   ├── class TestRound3mStartedRows(LeaseCase) # Round 3m: a row this process is running is never set back to waiting under it, a row is matched by what it holds even when that is NULL, and...
        │   ├── class TestRound3nOneMarkPerStart(LeaseCase) # Round 3n: the mark that keeps a running row from being set back to waiting belongs to the start that made it, and a run that ends settles it...
        │   ├── class TestRound3oSettling(LeaseCase) # Round 3o: a run's settle is retried once and reported if it still fails (Decisions 12-20 21:11); only the start that owns a row settles it;...
        │   └── class TestEveryQueueChoosesAboutLeases(unittest.TestCase) # Verifies that every task-queuing path explicitly declares whether it carries the caller's leases.
        ├── test_machine_authority.py # Layer 1 tests: per-method audience, is_machine_callable, the dispatch check in ctx.call, and settings routes human-only.
        │   └── class TestMachineAuthority(AuthoritySandbox) # KEEP
        ├── test_master_key_boundary.py # Layers 2 and 3 in the kernel: no key in any schema, nothing created or written on read, describe/reveal/rotate human-only, rotation never st...
        │   └── class TestMasterKeyBoundary(AuthoritySandbox) # KEEP
        ├── test_origins.py         # Layer 0 tests: every call carries an origin, inherited, never invented; a missing one fails closed and is reported; queued writes, jobs, hoo...
        │   └── class TestOrigins(AuthoritySandbox) # KEEP
        ├── test_process_tree_timeout.py # ProcessManager.run() and execute_binary(timeout=...) kill the whole process tree on timeout, and shell commands run as written.
        │   └── class TestProcessTreeTimeout(unittest.TestCase) # Verifies that process tree timeouts kill the entire subtree and validates specific process execution rules.
        ├── test_protected_vfs_targets.py # Tests for host-registered protected VFS targets: whole-segment matching and import-shadowing paths
        │   └── class TestProtectedVfsTargets(unittest.TestCase) # register_protected_vfs_targets protects a module, everything that would shadow it, and nothing else.
        ├── test_protected_volumes.py # Protected volumes and folders, by origin and every spelling.
        │   └── class TestProtectedVolumes(unittest.TestCase)
        ├── test_protected_write_handler.py # Tests for the protected write handler, confirmed protected writes, and execution-frame origins (defaults, inheritance, jobs)
        │   ├── class TestProtectedWriteHandler(unittest.TestCase) # Verifies handler-based mutation blocking, confirmation workflows, and transaction-based operation handling.
        │   └── class TestExecutionFrameOrigin(unittest.TestCase) # Tests transport defaults, explicit origin setting, frame inheritance, and worker job origin propagation.
        ├── test_pytest_discovery_rule.py # Carry-over Item 7: 1b failing tests for akasa's PYTEST_DISCOVERY_MANDATE (all 6 forms + 3 negatives).
        │   ├── def test_akasa_pytest_discovery_mandate_catches_form(rel_path, source) # Verifies that the pytest discovery mandate correctly identifies and flags prohibited file structures.
        │   └── def test_akasa_pytest_discovery_mandate_allows_valid_forms(rel_path, source) # Guard: TestCase subclasses with any name, conftest.py, and helper modules are allowed.
        ├── test_settings_is_set.py # Tests that SettingsManager.is_set distinguishes saved values from schema defaults in every scope
        │   └── class TestSettingsIsSet(unittest.TestCase) # Verifies SettingsManager.is_set distinguishes saved values from schema defaults across every scope.
        ├── test_test_mode_and_schema_migrations.py # Unit tests for akasa.context.is_test_mode() and akasa.db._schema_migrations recording.
        │   └── class TestIsTestModeAndSchemaMigrations(unittest.TestCase) # Verifies is_test_mode() flag sources and idempotent _schema_migrations column timestamps.
        ├── test_three_way_merge.py # Tests for the merge: one-sided and identical changes, edits to different and neighbouring lines, overlapping edits as conflicts that return...
        │   └── class TestThreeWayMerge(unittest.TestCase) # three_way_merge_text(base, disk, incoming) merges two edits of one base, or reports a conflict and loses nothing.
        ├── test_vfs_identity.py    # File identity (links, case, dots, new files, unresolvable paths, containment) and the one write door (batch all-or-nothing, gate once over identities, protected by identity, per-call writes through the door).
        │   ├── class TestFileIdentity(_Volume) # A URI's identity: links followed, dots and doubled slashes, new files in linked folders, unresolvable paths raise, containment.
        │   ├── class TestCaseFolding(_Volume) # Case folded below the mount point of a case-insensitive volume (simulated through the probe hook on this host); unknown folds.
        │   ├── class TestOneWriteDoor(_Volume) # A batch is written whole or not at all, its refusal names each refused path, and the gate runs once over every identity.
        │   ├── class TestPerCallThroughTheDoor(_Volume) # save, delete, move and bulk pass the door; a link out of the volume is refused and the volume survives.
        │   └── class TestProtectedByIdentity(_Volume) # The protected check by identity: a save's old file, a transaction's move, is_protected_vfs_target and a batch.
        ├── test_vfs_mount_generation.py # The write door, rounds 6 to 8: the mount table's generation (moved after each change); lazy mounts; a pass located under one generation; mounts between check and commit; ties labelled with the URI's own volume; links out of subclass and wrapper volumes; the outside note read for its own URI only; walk; ctx.resolve_path takes no bare path, and with real_path=True a real path through path_identity; a mount that changes nothing; other workspaces' mounts never relocate a pass; a change undone within a pass relocates it.
        │   ├── class TestTheMountTableHasAGeneration(_Generation) # Every change moves the generation; one pass sees a mount made meanwhile.
        │   ├── class TestLazyMounts(_Generation) # A volume mounted on first use: its first write is written, its root never deleted; a batch's lazy mount judges its other paths.
        │   ├── class TestMountsBetweenCheckAndCommit(_Generation) # A folder that became a root, a driver volume mounted after the check or after the recheck: nothing written.
        │   ├── class TestTiesAndOwnVolumes(_Generation) # A tie labelled with the URI's own volume; own is scheme and volume; links out of subclass and wrapper volumes are outside_volume.
        │   ├── class TestWalkAndRead(_Generation) # walk lists what no volume holds; a read of an absolute path needs the artifact flag.
        │   ├── class TestAPassIsLocatedUnderOneGeneration(_Generation) # Tests the lifecycle of pass relocation when mount changes occur, enforcing a 3-try limit for settlement.
        │   ├── class TestTheOutsideNoteIsForItsOwnPath(_Generation) # Verifies that outside volume notes are only read for their own URI and do not incorrectly leak to other paths.
        │   ├── class TestEveryMutationMovesTheGenerationAfterIt(_Generation) # Ensures that every write-door mutation correctly triggers a mount table generation update after the change.
        │   ├── class TestAMountThatChangesNothing(_Generation) # Tests that redundant mount declarations do not trigger generation moves or batch refusals.
        │   ├── class TestOtherWorkspacesMountsDoNotRelocate(_Generation) # Confirms that mounting activity in peer workspaces does not cause local workspace batch relocations.
        │   ├── class TestWalkAsksTheRouter(_Generation) # Verifies that the file walk operation correctly filters out links leading out of all volumes.
        │   ├── class TestTheExtensionContextResolvesNoBarePath(_Generation) # Tests that the extension context forces URI/flagged-path use, preventing bare path ambiguity.
        │   ├── class TestAChangeUndoneWithinAPassIsSeen(_Generation) # Ensures that changes effectively undone within a pass still trigger pass relocation.
        │   ├── class TestAFlaggedRealPathTakesItsUrisRoute(_Generation) # Verifies that real paths resolved with the flag behave consistently with their canonical URIs.
        │   └── class TestTheReadSideFlagIsNamedRealPath(_Generation) # Tests that the read-side path flag is correctly named 'real_path' and enforces its usage.
        ├── test_vfs_reset_drain.py # Tests that reset_state drains queued VFS writes before switching the daemon cwd
        │   └── class TestVfsResetDrain(unittest.TestCase) # reset_state() drains queued VFS writes first, so they land under the cwd they were queued for.
        ├── test_vfs_view.py        # The split changes no behaviour: merge-base keys (absolute and relative), the recorder, and what akasa.vfs re-exports and shares.
        │   └── class TestVfsViewSplit(unittest.TestCase) # The view answers as akasa.vfs did: same merge-base keys, same names reachable from akasa.vfs.
        ├── test_vfs_write_door.py  # The write door, round 2: where an identity lives, volume roots, the order of the rules, protected folders, overlaps, transactions, the check carried to the commit, and the case probe.
        │   ├── class TestWhereAnIdentityLives(_Door) # A URI and its real path give one located identity; outside every volume is said; neither entry point guesses; a link into another volume is that volume's file.
        │   ├── class TestVolumeRoots(_Door) # A volume's root is never deleted or moved, in any spelling, through any write path; '..' never climbs; a folder holding a root is kept.
        │   ├── class TestRuleOrder(_Door) # A path refused for what it names never reaches the handler; the gate runs before the handler, inside a transaction too.
        │   ├── class TestProtectedFolders(_Door) # Deleting or moving a folder holding a protected file, or landing on a protected name, is not written unasked.
        │   ├── class TestOverlaps(_Door) # A folder delete or move covering another operation's file is refused; one identity twice runs in order.
        │   ├── class TestTransactions(_Door) # A one-write transaction raises on refusal; a single buffered move is carried out; a refusal while buffering writes nothing.
        │   ├── class TestCheckedAtCommit(_Door) # A path that names another file at commit fails its ticket; a batch with one is not run at all.
        │   └── class TestPathsAndProbe(_Door) # NUL refused; the case probe isn't fooled by hard links or listed twins and stops at the volume; NFC where folded; reset forgets.
        ├── test_vfs_write_rules.py # The write door, round 3: no entry point guesses, the authorizer sees identities, links into driver volumes, move landings, the recheck before each operation, private keys, answers, overlaps, transaction proposals, spelling on disk.
        │   ├── class TestNoEntryPointGuesses(_Rules) # The primitive is private and takes real absolute paths; an artifact path is never a URI; the door refuses bare paths.
        │   ├── class TestTheAuthorizerSeesIdentities(_Rules) # authorize_vfs_write hands the authorizer identities and refuses a path with none.
        │   ├── class TestLinksIntoOtherVolumes(_Rules) # A link into a volume with its own driver, or into another workspace's volume, is refused.
        │   ├── class TestMoveLanding(_Rules) # A destination the batch writes into is a folder; the landing is worked out again at commit.
        │   ├── class TestRecheckedBeforeEachOperation(_Rules) # Each operation is rechecked just before it runs: destinations, old files, moves, bulk items; private keys never reach the commit.
        │   ├── class TestAMoveLandsWhereItWasJudged(_Rules) # The commit decides where a move lands (on its destination, or inside a folder standing there), and the move goes exactly there or not at all...
        │   ├── class TestCheckedAgainAfterTheHooks(_Rules) # pre_file_save hooks run after the commit's check of an operation.
        │   ├── class TestAnswersAndOverlaps(_Rules) # Answers name no real path; a moved folder's landing and a save's old file are covering paths; a folder as an old file is refused.
        │   ├── class TestTransactionProposals(_Rules) # Protected changes are proposed only once the transaction passes; bulk and gate refusals; public batches; named refusals answered.
        │   ├── class TestWhereIdentitiesLiveAndSpelling(_Rules) # The deepest nested volume; one spelling on disk for equal identities; disk checks read the real path.
        │   ├── class TestNestedVolumesWithTheirOwnDriver(_Rules) # Round 4: a volume with its own driver is never reached through its parent's URI, with or without a link.
        │   ├── class TestVolumeRootsAreCached(_Rules) # Round 4: root identities worked out once per mount table; the cache follows mounts and the case probe.
        │   ├── class TestTheGateSeesWhereAMoveLands(_Rules) # Round 4: the authorizer gets a move's landing.
        │   ├── class TestTheProbeStaysInsideItsVolume(_Rules) # Round 4: a volume's root is judged by a folder it holds, not its name in the parent filesystem.
        │   ├── class TestNoGuessingLeft(_Rules) # Round 4: an empty scheme is refused; the public resolver reads no bare path.
        │   ├── class TestRound4Transactions(_Rules) # Round 4: no handler refuses the transaction whole; an old file that is the saved file is not removed.
        │   ├── class TestDriversThatExtendTheDefault(_Rules) # Round 5: a driver extending or delegating to the default serves its own volume; nested still refused; the tie rule.
        │   ├── class TestTheRootsCacheFollowsLinks(_Rules) # Round 5: a re-pointed mount link or parent link is seen; a cleared cache still answers.
        │   ├── class TestTheReadSideStopsGuessing(_Rules) # Round 5: read and walk take no bare path; walk lists nothing in a driver volume.
        │   ├── class TestRound5Probes(_Rules) # Round 5: folded holder match; the inside probe never follows a link.
        │   └── class TestRootsSnapshots(_Rules) # Round 5: the cache key is the real path, not only the inode.
        ├── test_vfs_write_tickets.py # Tests for write tickets (#94): failed saves, deletes, moves and bulk operations are reported by their tickets and no longer served; a barrie...
        │   ├── class TestTicketsReportFailedWrites(_Sandbox) # KEEP
        │   ├── class TestTicketsReviewRound(_Sandbox) # Tests verifying fixes from the first blind review of the write-tickets mechanism.
        │   ├── class TestTicketsReviewRound2(_Sandbox) # Tests verifying fixes from the second blind review of the write-tickets mechanism.
        │   ├── class TestTicketsReviewRound3(_Sandbox) # Tests verifying fixes from the third blind review of the write-tickets mechanism (pc48 x10 to x12).
        │   ├── class TestTicketsReviewRound4(_Sandbox) # Fixes from the fourth blind round (pc48 x13 to x15).
        │   ├── class TestTicketsReviewRound4b(_Sandbox) # Fixes found by the fresh-agent checks of fix round 4 (Fable and Opus, before the patch went out).
        │   ├── class TestTicketsReviewRound4c(_Sandbox) # Verifies low-level fixes from the second fresh-agent check of fix round 4.
        │   ├── class TestTicketsReviewRound5(_Sandbox) # Tests verifying fixes from the fifth blind review of the write-tickets mechanism.
        │   ├── class TestTicketsReviewRound5b(_Sandbox) # Verifies fixes from the fresh-agent checks of fix round 5, specifically regarding move semantics and status code propagation.
        │   └── class TestTicketsReviewRound6(_Sandbox) # Small fixes from blind round 6 (x19 to x21), done at once.
        ├── test_worker_contracts.py # Unit tests for signature-driven worker validation, DAG chains, and envelope isolation
        │   └── class TestAkasaWorkerContracts(unittest.TestCase) # Behavioral tests for worker validation, DAG chains, job lifecycles, cancellation, and scratch management.
        ├── test_workers_reset_quiesce.py # Tests that reset_state stops the metronome and job pools so no background thread outlives its sandbox
        │   ├── class TestWorkersResetQuiesce(unittest.TestCase) # reset_state() stops the metronome and job pools so no background thread outlives its sandbox.
        │   └── class TestJobTrackingReset(unittest.TestCase) # Gemini's akasa close: job_tracking kept its tracked jobs across workers.reset(); now it forgets them and wakes whoever waits on one.
        └── test_wrapper_cwd.py     # A2.12 Part 1 implementation (Gemini rounds 1 to 3, combined by Claude).
            ├── def test_wrapper_from_tests_dir_matches_root() # Confirms that the ID collection results are consistent when run from the tests directory versus the root.
            └── def test_wrapper_from_unrelated_temp_dir_matches_root() # Confirms that the ID collection results are consistent when run from an unrelated temporary directory.
```
