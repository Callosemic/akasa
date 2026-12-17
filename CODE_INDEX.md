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
│   │   │   ├── def rotate_master_key(new_key) # [stale?] Replaces the master key and re-encrypts all workspace secrets, keeping old keys until verification.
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
│   │   ├── class ExtensionContext  # [stale?] Pre-scoped context object injected into all SDK routes.
│   │   └── class AkasaExtension    # [stale?] Agnostic Blueprint wrapper enforcing tenant isolation, API routing, authorization, and SQLite schema migrations.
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
│   │   └── class HookRegistry      # The central Event Bus for the Akasa Micro-Kernel; background hooks run with the emitter's origin.
│   ├── http_answers.py             # New (ring 4): write_failure_answer, the one HTTP answer for a write that didn't land on every route (held 202, refused 403 including an auth...
│   │   └── def write_failure_answer(exc) # [stale?] The (body, status) to answer a request whose write raised `exc`.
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
│   │   ├── class SettingsManager   # [stale?] Multi-scoped settings resolver across daemon, workspace, repo, and secure scopes; set and update raise VFSWriteNotLanded when a write didn't land.
│   │   └── class StoreManager      # Scoped key-value JSON persistence manager for extension data.
│   ├── state.py                    # Ring 2: Workspace physics, extension enablement, and causal parsed-object JSON configuration cache
│   │   ├── def register_secret_file_name() # Names a file the host keeps secrets in, so writing, moving or deleting it in a control directory needs write_secret.
│   │   ├── def register_configuration_files() # DI Interface: Adds JSON file names whose writes are configuration (people and 'system' only).
│   │   ├── def resolve_global_key_path(control_dir_name) # Returns the global master_key.txt path, isolating test sandboxes from mutating Path.home().
│   │   ├── def config_write_permission_for(filepath) # The permission a write to filepath needs: 'write_secret', 'write_configuration', or None for any other file.
│   │   ├── def require_config_write_permission() # Raises PermissionError when the active origin may not write (save, move or delete) one of these files.
│   │   ├── def config_read_permission_for(filepath) # The permission a read of filepath needs: 'read_git' for a path git keeps its settings, history and hooks in (_is_git_configuration: anything...
│   │   ├── def require_config_read_permission() # Raises PermissionError when the active origin may not read one of these files.
│   │   ├── def heal_daemon_config_files(remove_legacy_system_json) # Kernel-level daemon config healer: Synchronizes any legacy system.json into workspaces.json and host.json.
│   │   ├── def get_system_index_path() # Returns the canonical path to the daemon's workspaces.json routing index.
│   │   ├── def get_daemon_host_config_path() # Returns the canonical path to the daemon's host.json settings file.
│   │   ├── def get_json_cache_stats() # Returns telemetry statistics for the internal BoundedCache-backed JSON configuration cache.
│   │   ├── def get_kernel_memory_telemetry() # Combines VFS read/write cache statistics and JSON config cache statistics with registered BoundedCache stats into a single telemetry dict.
│   │   ├── def load_json_config(filepath, default_fallback) # Reads and parses a JSON configuration file backed by the VFS Read-Your-Writes cache and BoundedCache.
│   │   ├── def save_json_config(filepath, data, workspace_id) # [stale?] Stages a JSON configuration write, updates the parsed object cache, and returns the write's ticket (None when nothing needed writing); raises VFSWriteRefused or VFSWriteHeld when it didn't land.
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
│   ├── vfs.py                      # Ring 2: Virtual File System, volume router, and async write queue (re-exports vfs_guard's names)
│   │   ├── def set_vfs_artifact_path_resolver(resolver_fn) # DI Interface: Ring 2 state module binds resolve_system_artifact_path so vfs.py has zero upward dependencies.
│   │   ├── def drain_write_queue(timeout) # Blocks until every queued VFS write has reached disk; on failure, logs and returns (test-harness use).
│   │   ├── def reset()             # [stale?] Drains the async write queue, then purges the VFS read cache, pending write overlay, and ancestor ring buffer for isolated test harnesses.
│   │   ├── def compute_vfs_sha256(text) # [stale?] Computes deterministic SHA-256 hash of file content for causal receipts.
│   │   ├── def record_vfs_ancestor(workspace_id, filepath_or_resolved, text, text_hash) # [stale?] Records file revision in the in-memory ancestor ring buffer.
│   │   ├── def lookup_vfs_ancestor(workspace_id, filepath_or_resolved, base_hash, fallback_base_content) # [stale?] Retrieves historical file content from ancestor cache by hash.
│   │   ├── def get_vfs_cache_stats() # [stale?] Returns public telemetry statistics for the VFS read cache and write queue.
│   │   ├── class DefaultVFSDriver  # Standard filesystem VFS driver mapping logical paths to physical volume targets.
│   │   ├── def set_mount_authorizer(authorizer_fn) # DI Interface: Host OS registers its peer-to-peer mount authorization policy.
│   │   ├── class InterWorkspaceVFSDriver # Zero-copy Inter-Workspace VFS Driver (ws://<source_workspace_id>/<domain>/<relative_path>).
│   │   ├── def register_driver(scheme, driver_instance, volume) # Registers a custom VFS driver for a URI scheme or volume.
│   │   ├── def mount_volume(workspace_id, scheme, volume, physical_target) # Binds a logical volume target to a physical directory path.
│   │   ├── def resolve_physical_path(filepath, workspace_id, is_absolute_artifact) # Public SSOT gateway for resolving a canonical URI to its physical host path.
│   │   ├── def sync_vfs_barrier(workspace_id, timeout, seqs) # [stale?] Waits until VFS writes queued before the call are flushed; with seqs (write tickets), raises VFSWriteError for any that failed.
│   │   ├── def start_vfs_pipeline(**kwargs) # Starts the background worker thread for asynchronous VFS writes.
│   │   ├── def stop_vfs_pipeline(**kwargs) # Drains and terminates the background VFS commit worker thread.
│   │   ├── def is_protected_vfs_target(filepath, workspace_id, is_absolute_artifact) # True when filepath (or, given a workspace, the physical path it resolves to) is a host-protected target or would shadow one.
│   │   ├── def execute_confirmed_protected_write(workspace_id, filepath, content, data) # Writes or deletes one protected target for the host's human confirmation path; every other guard still applies.
│   │   ├── def execute_vfs_move(workspace_id, filepath, dest_path) # [stale?] Queues an atomic file move; protected targets are routed to the host handler.
│   │   ├── def execute_vfs_delete(workspace_id, filepath) # [stale?] Queues an atomic file deletion; protected targets are routed to the host handler.
│   │   ├── def execute_vfs_bulk(workspace_id, operations) # [stale?] Queues a batch of VFS operations for atomic commit; protected items are routed to the host handler.
│   │   ├── def execute_vfs_save(workspace_id, filepath, content, data) # [stale?] Stages and queues an atomic file save; protected targets are routed to the host handler.
│   │   ├── class VFSTransaction    # [stale?] Immediate or buffered (context-manager) VFS mutations with read_with_revision() causal tokens; protected mutations are never buffered and go to the host handler at once.
│   │   └── class MemoryVFSTransaction(VFSTransaction) # Canonical in-memory VFSTransaction backed by a dict (`files`), implementing the full VFS contract without disk I/O.
│   ├── vfs_ancestors.py            # Merge bases: the recent versions of each file, by physical path and content hash, for three-way merges (split out of vfs.py).
│   │   ├── def content_sha256(text) # [comment required]
│   │   ├── def record(resolved, text, text_hash) # [stale?] Keeps `text` as a version of the file at `resolved`; returns its hash.
│   │   ├── def lookup(resolved, base_hash) # [stale?] The version of the file at `resolved` whose hash is `base_hash`, or None.
│   │   ├── def relocate(resolved_src, resolved_dest) # [stale?] Moves a file's versions with the file.
│   │   ├── def forget(resolved)    # [stale?] Drops the versions of `resolved` and of everything under it.
│   │   └── def reset()             # [comment required]
│   ├── vfs_guard.py                # The write guards (protected targets, the protected-write handler, the configuration gate) move out of vfs.py, as planned in Part 5 of the de...
│   │   ├── def register_protected_vfs_targets() # DI Interface: Host OS registers protected (namespace, basename) pairs that VFS mutations must refuse.
│   │   ├── def set_vfs_write_authorizer(authorizer_fn) # DI Interface: Ring 2 state binds the configuration gate (Layers 2 and 3).
│   │   ├── def authorize_vfs_write() # The check every VFS save, move, delete and bulk write passes, for a host that writes a file outside the VFS (a multipart upload): raises Per...
│   │   ├── def set_vfs_read_authorizer(authorizer_fn) # DI Interface: Ring 2 state binds the read gate.
│   │   ├── def authorize_vfs_read() # The read gate every VFS read passes, for a host that reads a file outside the VFS (a binary download): raises PermissionError when the activ...
│   │   └── def set_protected_write_handler(handler) # DI Interface: the host decides what happens to a mutation that touches a protected target; without a handler it is refused.
│   ├── vfs_tickets.py              # Write tickets: the record of queued VFS writes that failed, and VFSWriteError, which reports them (split out of vfs.py).
│   │   ├── class VFSWriteNotLanded(Exception) # A write that is not on disk.
│   │   ├── class VFSWriteError(VFSWriteNotLanded, OSError) # [stale?] A queued VFS write whose ticket was passed to sync_vfs_barrier failed.
│   │   ├── class VFSWriteRefused(VFSWriteNotLanded, PermissionError) # [stale?] A write the VFS (or the host's protected-write handler) refused before queuing it: nothing was written.
│   │   ├── class VFSWriteHeld(VFSWriteNotLanded) # [stale?] A write the host's protected-write handler held (for a person to confirm, say): nothing is written yet.
│   │   ├── def record_failed_write(ticket, workspace_id, filepath, error) # [stale?] Remembers that the write holding `ticket` failed.
│   │   ├── def ticket_list(tickets) # [stale?] `tickets` as a list; refuses a bare ticket, which is the usual mistake.
│   │   ├── def failed_writes(tickets, workspace_id, issued_upto) # The recorded failures among `tickets`, each once, in the order given.
│   │   └── def reset(dropped_upto) # Forgets every recorded failure (kernel reset).
│   ├── vfs_view.py                 # New Ring 2 module: the VFS's in-memory view of file contents, moved unchanged from akasa/vfs.py, plus last_ticket, view_counts, reset_view a...
│   │   ├── def set_ancestor_recorder(recorder) # Sets how a cached read keeps its text as a merge base; akasa.vfs registers record_vfs_ancestor("default", ...).
│   │   ├── def has_pending_vfs_write(resolved_path) # Returns True if resolved_path currently has an un-flushed write in _VFS_PENDING_WRITES.
│   │   ├── def read_cached_physical_text(resolved_path, bypass_read_cache) # Unified Ring 2 Read-Your-Writes primitive: Inspects _VFS_PENDING_WRITES first (returning (-seq, content)), then _VFS_READ_CACHE (verifying s...
│   │   ├── def evict_vfs_cache(resolved_path, preserve_ancestors) # [stale?] Purges a path and its children from VFS read and ancestor caches.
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
│       │   ├── def wait_for_jobs(workspace_id, prefix, job_id, timeout) # Blocks the calling thread until all matching in-flight immediate jobs complete or timeout elapses.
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
│       │   └── def stop_workers(**kwargs) # Stops the Metronome loop and terminates worker thread pools.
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
│       ├── 0015_public_origin_readonly_vfs_bounded_cache_and_baggage.md # ADR 0015: Public-Origin Read-Only VFS Boundary, Ring 0 BoundedCache, ExecutionFrame Baggage Propagation, and MemoryVFSTransaction│       ├── archived/               # Baseline architectural decisions assimilated into kernel
│       ├── 0016_immediate_job_cancellation_scratch_confinement_and_streaming_output.md # ADR 0016: Immediate-Job Cancellation, Job-Owned Scratch Confinement, Streaming Process Output, and Ring 4 Settings Extraction.
│       ├── 0017_origins_and_authority.md # ADR 0017, Origins and Authority: every call carries an origin, inherited and never invented; one predicate for what machines may call; confi...
│       ├── 0018_write_tickets_and_write_outcomes.md # ADR 0018, Write Tickets and Write Outcomes: every queued write has a ticket; a write that didn't land is failed, refused or held; writers that promise a result raise.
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
    │       └── def check_python_files() # [stale?] Parses Python kernel files, runs fitness visitors, checks pytest discovery rules, and validates CODE_INDEX.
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
        │   ├── class TestMasterKeyReviewFixes(AuthoritySandbox) # [stale?] KEEP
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
        │   ├── class TestGitPathsNeedTheReadPermission(AuthoritySandbox) # No machine reads git's files through the VFS; people and the system can; other files read as before.
        │   ├── class TestWhatCountsAsGits(AuthoritySandbox) # git's credential store counts (Fable, check 1); a folder doesn't become git's by its contents, so a machine can't lock machines out of a rep...
        │   └── class TestReadGateRule(AuthoritySandbox) # READ_GATE_MANDATE flags a kernel read through the view outside the allowed functions, by name, alias or attribute (Opus, check 1: an aliased...
        ├── test_git_dir_writes.py  # #142: tests for git paths through the configuration gate and every VFS write path.
        │   └── class TestGitPathsAreConfiguration(AuthoritySandbox) # Git paths are configuration: no machine writes them through any VFS path; people and the system can.
        ├── test_kernel_hardening.py # Unit tests for RFC 0048 VFS micro-batching, idempotency, slotted AkasaURI, hook auth caching, and SQLite PRAGMAs
        │   └── class TestAkasaKernelHardening(unittest.TestCase) # Behavioral unit tests for RFC 0048 Akasa Micro-Kernel hardening, VFS idempotency, and system isolation.
        ├── test_kiemma_isolation.py # 1b failing test for KIEMMA_IMPORT_ISOLATION in akasa's fitness suite (asserts the specific rule name fired).
        │   └── class TestKiemmaImportIsolation(unittest.TestCase) # Production code in akasa must never import kiemma (any import form).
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
        ├── test_vfs_reset_drain.py # Tests that reset_state drains queued VFS writes before switching the daemon cwd
        │   └── class TestVfsResetDrain(unittest.TestCase) # reset_state() drains queued VFS writes first, so they land under the cwd they were queued for.
        ├── test_vfs_view.py        # The split changes no behaviour: merge-base keys (absolute and relative), the recorder, and what akasa.vfs re-exports and shares.
        │   └── class TestVfsViewSplit(unittest.TestCase) # The view answers as akasa.vfs did: same merge-base keys, same names reachable from akasa.vfs.
        ├── test_vfs_write_tickets.py # Tests for write tickets (#94): failed saves, deletes, moves and bulk operations are reported by their tickets and no longer served; a barrie...
        │   ├── class TestTicketsReportFailedWrites(_Sandbox) # [comment required]
        │   ├── class TestTicketsReviewRound(_Sandbox) # [stale?] Fixes from the blind reviews of the write-tickets change (pc48 x4 to x6).
        │   ├── class TestTicketsReviewRound2(_Sandbox) # [stale?] Fixes from the second blind round on the write-tickets change (pc48 x7 to x9).
        │   ├── class TestTicketsReviewRound3(_Sandbox) # [stale?] Fixes from the third blind round (pc48 x10 to x12).
        │   ├── class TestTicketsReviewRound4(_Sandbox) # Fixes from the fourth blind round (pc48 x13 to x15).
        │   ├── class TestTicketsReviewRound4b(_Sandbox) # Fixes found by the fresh-agent checks of fix round 4 (Fable and Opus, before the patch went out).
        │   ├── class TestTicketsReviewRound4c(_Sandbox) # Fixes from the second fresh-agent checks of fix round 4 (both said ready; these are their low findings).
        │   ├── class TestTicketsReviewRound5(_Sandbox) # [stale?] Fixes from the fifth blind round (pc48 x16 to x18).
        │   ├── class TestTicketsReviewRound5b(_Sandbox) # Fixes from the fresh-agent checks of fix round 5 (Fable and Opus).
        │   └── class TestTicketsReviewRound6(_Sandbox) # Small fixes from blind round 6 (x19 to x21), done at once.
        ├── test_worker_contracts.py # Unit tests for signature-driven worker validation, DAG chains, and envelope isolation
        │   └── class TestAkasaWorkerContracts(unittest.TestCase) # Behavioral tests for worker validation, DAG chains, job lifecycles, cancellation, and scratch management.
        ├── test_workers_reset_quiesce.py # Tests that reset_state stops the metronome and job pools so no background thread outlives its sandbox
        │   └── class TestWorkersResetQuiesce(unittest.TestCase) # reset_state() stops the metronome and job pools so no background thread outlives its sandbox.
        └── test_wrapper_cwd.py     # A2.12 Part 1 implementation (Gemini rounds 1 to 3, combined by Claude).
            ├── def test_wrapper_from_tests_dir_matches_root() # Confirms that the ID collection results are consistent when run from the tests directory versus the root.
            └── def test_wrapper_from_unrelated_temp_dir_matches_root() # Confirms that the ID collection results are consistent when run from an unrelated temporary directory.
```
