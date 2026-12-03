from collections import OrderedDict
from functools import wraps
from graphlib import TopologicalSorter, CycleError
from pathlib import Path
import contextlib, contextvars, copy, ctypes, gc, json, os, re, socket, sys, threading, time, typing, unicodedata, weakref
from akasa.uri import AkasaURI

try: import fcntl as _fcntl
except ImportError: _fcntl = None
try: import msvcrt as _msvcrt
except ImportError: _msvcrt = None

_cwd = os.getcwd()
_in_test_sandbox = False
_TRUSTED_HOST_SUFFIXES: typing.Set[str] = set()


def is_test_mode() -> bool:
    """Returns True when running under a test runner or isolated test sandbox."""
    return os.environ.get("AKASA_TEST_MODE") == "1" or bool(os.environ.get("PYTEST_CURRENT_TEST")) or bool(_in_test_sandbox)
_FILE_LOCKS_GUARD = threading.Lock()
_FILE_LOCKS: typing.Dict[str, threading.RLock] = {}
_TENANT_RESOLVER: typing.Optional[typing.Callable[[], typing.Optional[str]]] = None


# Default origin of a frame that starts a call chain, by transport. Hosts set more specific origins explicitly
# (for example 'mcp', 'routine' or 'agent') where they dispatch; nested frames inherit their caller's origin.
DEFAULT_ORIGIN_BY_TRANSPORT: typing.Dict[str, str] = {
    "HTTP": "ui",
    "WORKER": "worker",
    "CLI": "cli",
    "IPC": "internal",
}


class ExecutionFrame:
    """Immutable-style slotted execution frame bound to contextvars across HTTP, IPC, Worker, and CLI calls."""
    __slots__ = ("workspace_id", "transport", "method", "payload", "job_id", "origin", "baggage")

    def __init__(self, workspace_id: str = "default", transport: str = "CLI", method: str = "CALL",
                 payload: typing.Optional[typing.Dict[str, typing.Any]] = None, job_id: typing.Optional[str] = None,
                 origin: typing.Optional[str] = None, baggage: typing.Optional[typing.Dict[str, typing.Any]] = None):
        self.workspace_id = workspace_id or "default"
        self.transport, self.method = transport, method
        self.payload = payload if isinstance(payload, dict) else {}
        self.job_id = job_id
        self.origin = origin or DEFAULT_ORIGIN_BY_TRANSPORT.get(transport, "internal")
        self.baggage = dict(baggage) if isinstance(baggage, dict) else {}


_CURRENT_FRAME: contextvars.ContextVar[typing.Optional[ExecutionFrame]] = contextvars.ContextVar("akasa_current_frame", default=None)


@contextlib.contextmanager
def execution_frame(workspace_id: typing.Optional[str] = None, transport: str = "CLI", method: str = "CALL",
                    payload: typing.Optional[typing.Dict[str, typing.Any]] = None, job_id: typing.Optional[str] = None,
                    origin: typing.Optional[str] = None, baggage: typing.Optional[typing.Dict[str, typing.Any]] = None):
    """Context manager binding an active ExecutionFrame for transport-agnostic tenant, payload, origin, and baggage resolution."""
    prev = _CURRENT_FRAME.get()
    resolved_ws = workspace_id or (prev.workspace_id if prev else None) or resolve_active_tenant("default")
    merged_baggage = dict(prev.baggage) if (prev and prev.baggage) else {}
    if isinstance(baggage, dict):
        for k, v in baggage.items():
            if v is not None and v != "":
                merged_baggage[str(k)] = v
    frame = ExecutionFrame(
        workspace_id=resolved_ws, transport=transport, method=method,
        payload=payload if payload is not None else (prev.payload if prev else None),
        job_id=job_id if job_id is not None else (prev.job_id if prev else None),
        origin="public" if (prev and prev.origin == "public") else (origin or (prev.origin if prev else None)),
        baggage=merged_baggage,
    )
    token = _CURRENT_FRAME.set(frame)
    try:
        yield frame
    finally:
        _CURRENT_FRAME.reset(token)


def get_current_frame() -> typing.Optional[ExecutionFrame]:
    """Returns the currently active ExecutionFrame on this context/thread, or None."""
    return _CURRENT_FRAME.get()


def get_current_origin() -> typing.Optional[str]:
    """Who started the active call chain ('ui', 'worker', or a host-set origin such as 'mcp'), or None outside a frame."""
    frame = _CURRENT_FRAME.get()
    return frame.origin if frame is not None else None


def get_current_baggage() -> typing.Dict[str, typing.Any]:
    """Returns a shallow copy of the active ExecutionFrame's domain-agnostic baggage dictionary."""
    frame = _CURRENT_FRAME.get()
    return dict(frame.baggage) if (frame is not None and frame.baggage) else {}


def set_tenant_resolver(resolver_fn: typing.Optional[typing.Callable[[], typing.Optional[str]]]) -> None:
    """DI Interface: Registers a transport-agnostic callable returning the active tenant workspace_id."""
    global _TENANT_RESOLVER
    _TENANT_RESOLVER = resolver_fn
def resolve_active_tenant(default: str = "default") -> str:
    """Resolves the active workspace_id from the active ExecutionFrame first, falling back to the injected tenant_resolver."""
    frame = _CURRENT_FRAME.get()
    if frame is not None and frame.workspace_id:
        return frame.workspace_id
    if _TENANT_RESOLVER is not None:
        try:
            resolved = _TENANT_RESOLVER()
            if resolved:
                return str(resolved)
        except Exception:
            pass
    return default


def sniff_tenant_id() -> str:
    """Returns the active tenant workspace_id (defaults to 'default')."""
    return resolve_active_tenant("default")


def get_control_dir_name() -> str:
    """SSOT for resolving the active host control directory name (defaults to '.akasa')."""
    return os.environ.get("AKASA_CONTROL_DIR", ".akasa")
def get_daemon_cwd() -> str:
    """Returns the anchored working directory of the Akasa daemon (honoring direct akasa.utils._cwd mutations in tests)."""
    utils_mod = sys.modules.get("akasa.utils")
    if utils_mod is not None and "_cwd" in utils_mod.__dict__:
        utils_cwd = utils_mod.__dict__["_cwd"]
        if utils_cwd != _cwd:
            return str(utils_cwd)
    return _cwd


def set_daemon_cwd(new_cwd: str) -> None:
    """Updates the anchored working directory of the Akasa daemon."""
    global _cwd
    _cwd = str(new_cwd)
    utils_mod = sys.modules.get("akasa.utils")
    if utils_mod is not None:
        utils_mod.__dict__["_cwd"] = _cwd


def register_trusted_host_suffix(*suffixes: str) -> None:
    """DI Interface: Registers trusted reverse-proxy/tunnel hostname suffixes (e.g., '.internal.net')."""
    for sfx in suffixes:
        if sfx:
            _TRUSTED_HOST_SUFFIXES.add(str(sfx))


def get_trusted_host_suffixes() -> tuple:
    """Returns the tuple of registered trusted host suffixes."""
    return tuple(_TRUSTED_HOST_SUFFIXES)


def reclaim_process_memory() -> None:
    """Tier 1 Kernel Memory Governance: Forces Python garbage collection and releases free glibc arenas back to the OS."""
    gc.collect()
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


def is_port_listening(port: int, host: str = "127.0.0.1") -> bool:
    """Checks if a TCP port is actively accepting connections on the given host."""
    if not port or port <= 0:
        return False
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.15)
        return s.connect_ex((host, int(port))) == 0


def can_bind_port(port: int, host: str = "0.0.0.0") -> bool:
    """Checks if a TCP port is free to bind on the given host interface."""
    if not port or port <= 0:
        return False
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind((host, int(port)))
            return True
        except OSError:
            return False


def allocate_ephemeral_port(host: str = "0.0.0.0") -> int:
    """Asks the OS kernel for an available ephemeral TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((host, 0))
        return int(s.getsockname()[1])


@contextlib.contextmanager
def _file_write_lock(target: Path, inter_process: bool = False):
    """Serializes concurrent writes to the same target path across threads (and optionally across OS processes for control-plane files)."""
    norm_key = target.as_posix()
    with _FILE_LOCKS_GUARD:
        thread_lock = _FILE_LOCKS.get(norm_key)
        if thread_lock is None:
            if len(_FILE_LOCKS) > 512:
                _FILE_LOCKS.clear()
            thread_lock = threading.RLock()
            _FILE_LOCKS[norm_key] = thread_lock

    with thread_lock:
        if not inter_process:
            yield
            return

        lock_path = Path(_cwd).joinpath(get_control_dir_name(), ".state.lock")
        lock_fd = None
        try:
            os.makedirs(lock_path.parent.as_posix(), exist_ok=True)
            if _fcntl is not None:
                lock_fd = os.open(lock_path.as_posix(), os.O_CREAT | os.O_RDWR, 0o600)
                _fcntl.flock(lock_fd, _fcntl.LOCK_EX)
            elif _msvcrt is not None:
                lock_fd = os.open(lock_path.as_posix(), os.O_CREAT | os.O_RDWR, 0o600)
                _msvcrt.locking(lock_fd, _msvcrt.LK_LOCK, 1)
        except OSError:
            if lock_fd is not None:
                try:
                    os.close(lock_fd)
                except OSError:
                    pass
                lock_fd = None
        try:
            yield
        finally:
            if lock_fd is not None:
                try:
                    if _fcntl is not None:
                        _fcntl.flock(lock_fd, _fcntl.LOCK_UN)
                    elif _msvcrt is not None:
                        _msvcrt.locking(lock_fd, _msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
                try:
                    os.close(lock_fd)
                except OSError:
                    pass


def atomic_write_bytes(filepath: str, data: bytes, mode: typing.Optional[int] = None, lock: bool = False) -> None:
    """
    Atomically writes bytes to filepath using a dot-prefixed sibling temporary file,
    os.fsync, permission preservation, and os.replace.
    """
    target = Path(filepath)
    parent = target.parent
    os.makedirs(parent.as_posix(), exist_ok=True)

    with _file_write_lock(target, inter_process=lock):
        existing_mode = mode
        if existing_mode is None and target.exists():
            try:
                existing_mode = target.stat().st_mode & 0o777
            except OSError:
                existing_mode = None

        tmp_name = f".tmp_{os.getpid()}_{threading.get_ident()}_{target.name}"
        tmp_path = parent.joinpath(tmp_name)
        try:
            with open(tmp_path.as_posix(), "wb") as f:
                f.write(data)
                f.flush()
                try:
                    os.fsync(f.fileno())
                except OSError:
                    pass
            if existing_mode is not None:
                try:
                    os.chmod(tmp_path.as_posix(), existing_mode)
                except OSError:
                    pass
            os.replace(tmp_path.as_posix(), target.as_posix())
        except Exception:
            if tmp_path.exists():
                try:
                    os.remove(tmp_path.as_posix())
                except OSError:
                    pass
            raise


def atomic_write_text(filepath: str, content: str, encoding: str = "utf-8", mode: typing.Optional[int] = None, lock: bool = False) -> None:
    """Atomically writes UTF-8 text to filepath via atomic_write_bytes."""
    atomic_write_bytes(filepath, content.encode(encoding), mode=mode, lock=lock)


def clone_json_value(val: typing.Any) -> typing.Any:
    """Fast recursive container cloner for JSON-compatible structures (dicts/lists/tuples) without copy.deepcopy overhead."""
    if isinstance(val, dict):
        return {k: clone_json_value(v) for k, v in val.items()}
    if isinstance(val, list):
        return [clone_json_value(item) for item in val]
    if isinstance(val, tuple):
        return tuple(clone_json_value(item) for item in val)
    return val


_REGISTERED_CACHES_LOCK = threading.Lock()
_REGISTERED_CACHES: typing.Dict[str, "BoundedCache"] = {}
_ALL_CACHE_INSTANCES: "weakref.WeakSet[BoundedCache]" = weakref.WeakSet()
_UNSET = object()


class BoundedCache:
    """Ring 0 thread-safe bounded LRU cache with causal revision-token validation, optional monotonic TTL, and auto-reset."""

    def __init__(self, name: str, max_entries: int = 512, ttl: typing.Optional[float] = None, copy_mode: str = "json"):
        self.name, self.max_entries = str(name), max(1, int(max_entries))
        self.ttl = float(ttl) if ttl is not None and ttl > 0 else None
        self.copy_mode = copy_mode if copy_mode in ("json", "deepcopy", "none") else "json"
        self._lock = threading.RLock()
        self._store: "OrderedDict[typing.Any, typing.Tuple[typing.Any, float, typing.Any]]" = OrderedDict()
        with _REGISTERED_CACHES_LOCK:
            _REGISTERED_CACHES[self.name] = self
            _ALL_CACHE_INSTANCES.add(self)

    def _clone(self, val: typing.Any) -> typing.Any:
        if self.copy_mode == "none" or val is None: return val
        return copy.deepcopy(val) if self.copy_mode == "deepcopy" else clone_json_value(val)

    def get(self, key: typing.Any, default: typing.Any = None, *, revision: typing.Any = _UNSET) -> typing.Any:
        with self._lock:
            entry = self._store.get(key)
            if entry is None: return default
            stored_rev, expires_at, stored_val = entry
            if expires_at is not None and time.monotonic() >= expires_at:
                del self._store[key]
                return default
            if revision is not _UNSET and stored_rev != revision: return default
            self._store.move_to_end(key)
            return self._clone(stored_val)

    def put(self, key: typing.Any, value: typing.Any, *, revision: typing.Any = None, ttl: typing.Optional[float] = None) -> typing.Any:
        eff_ttl = float(ttl) if (ttl is not None and ttl > 0) else self.ttl
        expires_at = (time.monotonic() + eff_ttl) if eff_ttl is not None else None
        with self._lock:
            self._store[key] = (revision, expires_at, self._clone(value))
            self._store.move_to_end(key)
            while len(self._store) > self.max_entries:
                self._store.popitem(last=False)
        return value

    def pop(self, key: typing.Any, default: typing.Any = None) -> typing.Any:
        with self._lock:
            entry = self._store.pop(key, None)
            return self._clone(entry[2]) if entry is not None else default

    def clear(self) -> None:
        with self._lock: self._store.clear()

    def clear_where(self, predicate: typing.Callable[[typing.Any], bool]) -> int:
        with self._lock:
            keys = [k for k in self._store.keys() if predicate(k)]
            for k in keys: del self._store[k]
            return len(keys)

    def __contains__(self, key: typing.Any) -> bool:
        with self._lock:
            if key not in self._store: return False
            expires_at = self._store[key][1]
            if expires_at is not None and time.monotonic() >= expires_at:
                del self._store[key]
                return False
            return True

    def __len__(self) -> int:
        with self._lock: return len(self._store)

    def approx_kb(self) -> float:
        """Returns the approximate UTF-8 serialized size in KB of all entries currently in the cache."""
        with self._lock:
            vals = [e[2] for e in self._store.values()]
        total = sum(len(v.encode("utf-8")) if isinstance(v, str) else len(json.dumps(v, default=str).encode("utf-8")) for v in vals)
        return round(total / 1024.0, 2)


def get_registered_cache_stats() -> typing.Dict[str, int]:
    """Returns entry counts for all registered Ring 0 BoundedCache instances."""
    with _REGISTERED_CACHES_LOCK:
        caches = list(_REGISTERED_CACHES.values())
    return {f"cache_{c.name}_entries": len(c) for c in caches}


def thread_safe_cache(ttl=2.0, key_maker=lambda *args, **kwargs: "global"):
    """Non-blocking, single-flight TTL cache with invalidation race protection."""
    def decorator(func):
        cache, compilation_locks, invalidated_at = {}, {}, {}
        state_lock = threading.Lock()
        _copy_out = lambda v: dict(v) if isinstance(v, dict) else (list(v) if isinstance(v, list) else v)

        def _get_key_lock(key):
            with state_lock:
                return compilation_locks.setdefault(key, threading.Lock())

        @wraps(func)
        def wrapper(*args, **kwargs):
            key = key_maker(*args, **kwargs)
            with state_lock:
                if key in cache and (not ttl or time.time() - cache[key]['ts'] < ttl):
                    return _copy_out(cache[key]['val'])
            with _get_key_lock(key):
                with state_lock:
                    if key in cache and (not ttl or time.time() - cache[key]['ts'] < ttl):
                        return _copy_out(cache[key]['val'])
                calc_start = time.time()
                result = func(*args, **kwargs)
                with state_lock:
                    if invalidated_at.get(key, 0) < calc_start:
                        cache[key] = {'ts': time.time(), 'val': result}
                    return _copy_out(result)

        def invalidate(*args, **kwargs):
            key = key_maker(*args, **kwargs)
            with state_lock:
                invalidated_at[key] = time.time()
                cache.pop(key, None)

        def clear_all():
            with state_lock:
                now = time.time()
                for k in list(cache.keys()):
                    invalidated_at[k] = now
                cache.clear()

        wrapper.invalidate, wrapper.clear_all = invalidate, clear_all
        return wrapper
    return decorator


def typeddict_to_openapi(td_class):
    """Transforms a Python TypedDict into an OpenAPI 3.0 JSON Schema object natively."""
    if not hasattr(td_class, "__annotations__"):
        return {"type": "object"}

    properties = {}
    required = []
    req_keys = getattr(td_class, '__required_keys__', td_class.__annotations__.keys())

    for key, typ in td_class.__annotations__.items():
        if key in req_keys:
            required.append(key)

        origin = typing.get_origin(typ)
        args = typing.get_args(typ)

        if origin is typing.Union and type(None) in args:
            typ = next(a for a in args if a is not type(None))
            origin = typing.get_origin(typ)
            args = typing.get_args(typ)
        if origin is typing.Literal:
            properties[key] = {"type": "string", "enum": list(args)}
        elif origin is list or origin is typing.List or typ is list:
            item_type = {"type": "string"}
            if args:
                if hasattr(args[0], '__annotations__'):
                    item_type = typeddict_to_openapi(args[0])
                else:
                    item_str = str(args[0]).lower()
                    if 'int' in item_str:
                        item_type = {"type": "integer"}
                    elif 'float' in item_str:
                        item_type = {"type": "number"}
                    elif 'bool' in item_str:
                        item_type = {"type": "boolean"}
                    elif 'dict' in item_str or 'object' in item_str:
                        item_type = {"type": "object", "additionalProperties": True}
            properties[key] = {"type": "array", "items": item_type}
        elif origin is dict or origin is typing.Dict or typ is dict:
            properties[key] = {"type": "object", "additionalProperties": True}
        elif hasattr(typ, '__annotations__'):
            properties[key] = typeddict_to_openapi(typ)
        else:
            type_str = str(typ).lower()
            if 'str' in type_str:
                properties[key] = {"type": "string"}
            elif 'int' in type_str:
                properties[key] = {"type": "integer"}
            elif 'float' in type_str:
                properties[key] = {"type": "number"}
            elif 'bool' in type_str:
                properties[key] = {"type": "boolean"}
            elif 'bytes' in type_str or 'file' in type_str:
                properties[key] = {"type": "string", "format": "binary"}
            else:
                properties[key] = {"type": "object"}

    schema = {"type": "object", "properties": properties}
    if required:
        schema["required"] = list(required)

    return schema


def generate_idempotency_hash(payload: dict) -> str:
    """Generates a deterministic JSON string hash for a dictionary payload."""
    return json.dumps(payload, sort_keys=True)


def parse_uri(path_str):
    """SDK Helper: Parses any scheme:// or relative path into (volume, relative_path)."""
    if not path_str:
        return "", ""

    uri = AkasaURI(path_str)
    if uri.scheme:
        return uri.volume, uri.path
    clean_path = str(path_str).replace('\\', '/').strip()
    fallback_uri = AkasaURI(f"vfs://{clean_path}")
    if fallback_uri.volume and (fallback_uri.path or '/' in clean_path):
        return fallback_uri.volume, fallback_uri.path
    elif fallback_uri.volume and not fallback_uri.path:
        return fallback_uri.volume, ""
    return "", uri.path


def fold_vfs_events(events):
    """
    Mathematical state machine for VFS event stream folding.
    Reduces a chronological list of high-velocity VFS events down to their net-effective state.
    """
    folded = {}

    for ev in events:
        fp = ev.get('filepath') if isinstance(ev, dict) else getattr(ev, 'filepath', None)
        op = ev.get('mutation_type', ev.get('operation', 'save')) if isinstance(ev, dict) else getattr(ev, 'event_type', 'save')

        if not fp:
            continue

        op = op.lower()
        is_dir = fp.endswith('/')

        if op in ('delete', 'deleted', 'remove', 'removed'):
            dir_prefix = fp if is_dir else f"{fp}/"
            keys_to_remove = [k for k in folded.keys() if k.startswith(dir_prefix)]
            for k in keys_to_remove:
                del folded[k]

            if fp in folded:
                first_op = folded[fp].get('original_op', '')
                if first_op in ('added', 'create', 'created'):
                    del folded[fp]
                    continue

            folded[fp] = {'op': 'delete', 'event': ev, 'original_op': 'delete'}

        elif op in ('save', 'modified', 'added', 'create', 'created'):
            original_op = op
            if fp in folded and folded[fp]['op'] not in ('delete', 'deleted'):
                original_op = folded[fp].get('original_op', op)

            folded[fp] = {'op': 'save', 'event': ev, 'original_op': original_op}

    return [state['event'] for state in folded.values()]


def slugify(text):
    """Normalizes arbitrary text into a clean lowercase alphanumeric slug."""
    if not text:
        return ""
    charmap = {
        'Đ': 'D', 'đ': 'd',
        'Æ': 'AE', 'æ': 'ae',
        'Ø': 'O', 'ø': 'o',
        'ß': 'ss'
    }
    for broken, fixed in charmap.items():
        text = text.replace(broken, fixed)
    clean = unicodedata.normalize('NFKD', text).encode('ascii', 'ignore').decode('utf-8')
    clean = re.sub(r'[^a-zA-Z0-9_-]', '_', clean.lower())
    return re.sub(r'_+', '_', clean).strip('_')


def is_subpath(child_path, parent_path) -> bool:
    """Returns True if child_path resolves inside or equal to parent_path without prefix collision."""
    try:
        c = Path(child_path).resolve()
        p = Path(parent_path).resolve()
        return c == p or p in c.parents
    except Exception:
        return False


def build_tree_dict(file_paths):
    """Builds a nested dictionary representing a directory hierarchy from a list of file paths."""
    tree = {}
    for path in file_paths:
        parts = Path(path).parts
        current = tree
        for part in parts:
            if part not in current:
                current[part] = {}
            current = current[part]
    return tree


def generate_ascii_tree(file_paths):
    """Renders an ASCII directory tree string from a list of file paths."""
    tree = build_tree_dict(file_paths)

    def print_tree(node, prefix=""):
        lines = []
        entries = sorted(list(node.keys()))
        for i, key in enumerate(entries):
            is_last = (i == len(entries) - 1)
            lines.append(f"{prefix}{'└── ' if is_last else '├── '}{key}")
            lines.extend(print_tree(node[key], prefix + ("    " if is_last else "│   ")))
        return lines
    return ".\n" + "\n".join(print_tree(tree))


def resolve_dag_wavefronts(
    items: typing.List[typing.Dict[str, typing.Any]],
    id_key: str = "id",
    parents_key: str = "depends_on",
    order_key: str = "order",
) -> typing.List[typing.List[typing.Dict[str, typing.Any]]]:
    """
    Compiles a list of node dictionaries into level-order topological wavefronts (generations)
    using stdlib graphlib.TopologicalSorter.
    - Raises ValueError on duplicate or missing IDs.
    - Raises CycleError (a ValueError subclass) on circular dependencies.
    - Preserves deterministic tie-breaking within each wavefront via (order_key, insertion_index).
    """
    if not items:
        return []

    node_map: typing.Dict[str, typing.Dict[str, typing.Any]] = {}
    order_meta: typing.Dict[str, typing.Tuple[int, int]] = {}

    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            raise ValueError(f"DAG node at index {idx} must be a dict.")
        raw_id = item.get(id_key)
        node_id = str(raw_id or "").strip()
        if not node_id:
            raise ValueError(f"DAG node at index {idx} is missing a valid '{id_key}'.")
        if node_id in node_map:
            raise ValueError(f"Duplicate DAG node '{id_key}' detected: '{node_id}'.")
        node_map[node_id] = item
        raw_order = item.get(order_key, 50)
        try:
            order_val = int(raw_order) if raw_order is not None else 50
        except (TypeError, ValueError):
            order_val = 50
        order_meta[node_id] = (order_val, idx)

    sorter: TopologicalSorter = TopologicalSorter()
    for node_id, item in node_map.items():
        raw_parents = item.get(parents_key) or []
        if isinstance(raw_parents, str):
            raw_parents = [p.strip() for p in raw_parents.split(",") if p.strip()]
        valid_parents = []
        for p in raw_parents:
            p_str = str(p or "").strip()
            if not p_str:
                continue
            if p_str not in node_map:
                raise ValueError(f"DAG node '{node_id}' references unknown parent '{p_str}'.")
            valid_parents.append(p_str)
        sorter.add(node_id, *valid_parents)

    sorter.prepare()
    wavefronts: typing.List[typing.List[typing.Dict[str, typing.Any]]] = []
    while sorter.is_active():
        ready_ids = list(sorter.get_ready())
        if not ready_ids:
            break
        ready_ids.sort(key=lambda nid: (order_meta[nid][0], order_meta[nid][1], nid))
        wavefronts.append([node_map[nid] for nid in ready_ids])
        sorter.done(*ready_ids)

    return wavefronts
_TEMPLATE_VAR_RE = re.compile(r'\{\{\s*(?:macro_)?([a-zA-Z0-9_.\[\]-]+)(?:\s*\|\s*([^{}]*?))?\s*\}\}')
_INNERMOST_MUSTACHE_RE = re.compile(r'\{\{\s*([^{}|]+?)(?:\s*\|\s*([^{}]*?))?\s*\}\}')
_RESERVED_TEMPLATE_MACROS = frozenset({
    "UNTIL", "triple", "inputs", "nodes", "item", "loop", "global", "sys",
    "system_prompt", "user_message", "user_prompt", "context_block", "history_summary", "plan_uri",
})
_RESERVED_TEMPLATE_PREFIXES = ("wordcount_", "nodes.", "inputs.", "global.", "sys.", "item.", "loop.", "include_prompt:")


def extract_template_variables(text: str) -> typing.List[typing.Dict[str, typing.Any]]:
    """
    Scans text for {{ var }} or {{ var | default }} placeholders (including {{ macro_var }}),
    ignoring system multipliers, wordcount tags, and runtime orchestrator namespaces.
    Returns a deduplicated list of {'name': str, 'default': Optional[str], 'required': bool, 'description': str}.
    """
    if not text or "{{" not in text:
        return []
    vars_map: typing.Dict[str, typing.Dict[str, typing.Any]] = {}
    for m in _TEMPLATE_VAR_RE.finditer(text):
        name = m.group(1).strip()
        if (
            not name
            or "." in name
            or "[" in name
            or name.startswith(_RESERVED_TEMPLATE_PREFIXES)
            or name in _RESERVED_TEMPLATE_MACROS
        ):
            continue
        default_val = m.group(2).strip() if m.group(2) is not None else None
        if default_val and default_val.startswith(_RESERVED_TEMPLATE_PREFIXES):
            default_val = None
        if name not in vars_map:
            vars_map[name] = {
                "name": name,
                "default": default_val,
                "required": default_val is None,
                "description": f"Template parameter '{name}'" + (f" (default: {default_val})" if default_val else ""),
            }
        elif vars_map[name]["default"] is None and default_val is not None:
            vars_map[name]["default"] = default_val
            vars_map[name]["required"] = False
            vars_map[name]["description"] = f"Template parameter '{name}' (default: {default_val})"
    return list(vars_map.values())


def interpolate_template_variables(
    text: str,
    values: typing.Optional[typing.Dict[str, typing.Any]] = None,
    resolver: typing.Optional[typing.Callable[[str], typing.Any]] = None,
) -> str:
    """
    Inside-out template variable interpolator for {{ var }}, {{ var | fallback_var | default }},
    and nested {{ var | {{ fallback }} }} placeholders.
    """
    if not text or "{{" not in text:
        return text or ""
    normalized_vals: typing.Dict[str, typing.Any] = {}
    for raw_k, raw_v in (values or {}).items():
        if raw_v is None:
            continue
        clean_k = raw_k[len("macro_"):] if str(raw_k).startswith("macro_") else str(raw_k)
        normalized_vals[clean_k] = raw_v

    def _lookup(token: str) -> typing.Any:
        clean_tok = token[len("macro_"):] if token.startswith("macro_") else token
        if clean_tok in normalized_vals:
            return normalized_vals[clean_tok]
        if resolver is not None:
            return resolver(clean_tok)
        return None

    def _format_val(val: typing.Any) -> str:
        if isinstance(val, (dict, list)):
            return json.dumps(val)
        return str(val)

    def _repl(match: typing.Match) -> str:
        raw_head = (match.group(1) or "").strip()
        if (
            not raw_head
            or raw_head.startswith(("wordcount_", "include_prompt"))
            or raw_head in ("UNTIL", "triple")
            or "*" in raw_head
        ):
            return match.group(0)
        raw_tail = match.group(2)
        candidates = [raw_head] + ([p.strip() for p in raw_tail.split("|")] if raw_tail is not None else [])
        for idx, cand in enumerate(candidates):
            if not cand:
                continue
            val = _lookup(cand)
            if val is not None and val != "":
                return _format_val(val)
            # If this is the final pipe segment and not a runtime namespace reference, treat it as a literal default
            if idx == len(candidates) - 1 and idx > 0:
                if not cand.startswith(("nodes.", "inputs.", "global.", "sys.", "item.", "loop.")):
                    return cand.strip("'\"")
                return ""
        return "" if resolver is not None else match.group(0)

    current = text
    for _ in range(4):
        if "{{" not in current:
            break
        next_str = _INNERMOST_MUSTACHE_RE.sub(_repl, current)
        if next_str == current:
            break
        current = next_str
    return current


def reset() -> None:
    """Resets Ring 0 context state and purges all registered BoundedCache instances for isolated test harnesses."""
    set_tenant_resolver(None)
    with _FILE_LOCKS_GUARD:
        _FILE_LOCKS.clear()
    with _REGISTERED_CACHES_LOCK:
        caches = list(set(_REGISTERED_CACHES.values()) | set(_ALL_CACHE_INSTANCES))
    for c in caches:
        c.clear()