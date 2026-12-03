from pathlib import Path
import os
import time
import shutil
import sqlite3
import threading
from typing import Callable, Optional, Tuple, List
from akasa.context import sniff_tenant_id
from akasa.hooks import hooks

# Thread-local storage guarantees safe connection pooling across the ASGI / Worker matrix
_local = threading.local()

_REGISTERED_SCHEMAS = {}


class Row(sqlite3.Row):
    """
    A query result row: sqlite3.Row (read by column name or position, unpacks to its values) plus a dict-style get().
    Every connection uses it, so a row from execute() and a dict from the context's get_all() or get_by_id() can
    both be read with row["col"] and row.get("col"). It stays a Row and not a dict on purpose: a dict would unpack
    to column names and silently drop one of two columns with the same name in a join.
    """
    __slots__ = ()

    def get(self, key, default=None):
        try:
            return self[key]
        except (IndexError, KeyError):
            return default


_PHYSICS_RESOLVER: Optional[Callable[[Optional[str]], Tuple[str, str]]] = None
_ALL_WORKSPACES_RESOLVER: Optional[Callable[[], List[str]]] = None


def set_db_physics_resolvers(
    physics_fn: Callable[[Optional[str]], Tuple[str, str]],
    all_workspaces_fn: Callable[[], List[str]],
) -> None:
    """DI Interface: Ring 2 state module binds workspace physics resolvers so db.py has zero upward dependencies."""
    global _PHYSICS_RESOLVER, _ALL_WORKSPACES_RESOLVER
    _PHYSICS_RESOLVER = physics_fn
    _ALL_WORKSPACES_RESOLVER = all_workspaces_fn


def _get_workspace_physics(workspace_id: Optional[str] = None) -> Tuple[str, str]:
    if _PHYSICS_RESOLVER is not None:
        return _PHYSICS_RESOLVER(workspace_id)
    raise RuntimeError("Database physics resolver not initialized.")


def _get_tenant_control_dir(workspace_id: Optional[str] = None) -> str:
    cfg_path, _ = _get_workspace_physics(workspace_id)
    return Path(cfg_path).parent.as_posix()


def _get_all_workspace_ids() -> List[str]:
    if _ALL_WORKSPACES_RESOLVER is not None:
        return _ALL_WORKSPACES_RESOLVER()
    return ["default"]

def register_schema(ext_name, schema_dict):
    """Registers a declarative SQLite schema for automatic workspace migration."""
    _REGISTERED_SCHEMAS[ext_name] = schema_dict

def _build_table_ddl_and_indexes(table_name: str, columns: dict) -> Tuple[str, dict, List[str]]:
    """Separates column definitions from declarative '__constraints__' and '__indexes__' metadata."""
    real_cols = {
        col: dtype
        for col, dtype in columns.items()
        if not str(col).startswith("__") and isinstance(dtype, str)
    }
    raw_constraints = columns.get("__constraints__") or []
    constraints = [str(c).strip() for c in raw_constraints if str(c).strip()] if isinstance(raw_constraints, (list, tuple)) else []
    raw_indexes = columns.get("__indexes__") or []
    indexes: List[str] = []
    if isinstance(raw_indexes, (list, tuple)):
        for idx_spec in raw_indexes:
            idx_str = str(idx_spec or "").strip()
            if not idx_str:
                continue
            if idx_str.upper().startswith("CREATE "):
                indexes.append(idx_str)
            else:
                indexes.append(f"CREATE INDEX IF NOT EXISTS {idx_str}")

    col_defs = [f"{col} {dtype}" for col, dtype in real_cols.items()] + constraints
    create_sql = f"CREATE TABLE IF NOT EXISTS {table_name} ({', '.join(col_defs)})"
    return create_sql, real_cols, indexes


def _apply_schema_to_conn(conn, schema_dict: dict) -> None:
    """Applies CREATE TABLE, ALTER TABLE ADD COLUMN diffing, and declarative indexes to an open SQLite connection.

    Records `_schema_migrations.added_at` once per `(table_name, col_name)`: when the column is added, or first
    seen for a column that predates the `_schema_migrations` table.
    """
    conn.execute(
        "CREATE TABLE IF NOT EXISTS _schema_migrations "
        "(table_name TEXT NOT NULL, col_name TEXT NOT NULL, added_at REAL NOT NULL, PRIMARY KEY (table_name, col_name))"
    )
    now_ts = time.time()
    for table_name, columns in (schema_dict or {}).items():
        if not isinstance(columns, dict):
            continue
        create_sql, real_cols, index_sqls = _build_table_ddl_and_indexes(table_name, columns)
        conn.execute(create_sql)
        cursor = conn.execute(f"PRAGMA table_info({table_name})")
        existing_cols = {row["name"] for row in cursor.fetchall()}
        for col, dtype in real_cols.items():
            if col not in existing_cols:
                try:
                    conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {col} {dtype}")
                except Exception as e:
                    print(f"⚠️ Auto-migration failed for {table_name}.{col}: {e}")
                    continue
            conn.execute(
                "INSERT OR IGNORE INTO _schema_migrations (table_name, col_name, added_at) VALUES (?, ?, ?)",
                (table_name, col, now_ts),
            )
        for idx_sql in index_sqls:
            try:
                conn.execute(idx_sql)
            except Exception as e:
                print(f"⚠️ Auto-index creation failed on {table_name}: {e}")
    conn.commit()


def apply_declarative_schema(db_name, schema_dict, workspace_id=None):
    """Generates CREATE TABLE (including '__constraints__' and '__indexes__') and executes ALTER TABLE ADD COLUMN migrations via diffing."""
    conn = get_connection(db_name, workspace_id)
    _apply_schema_to_conn(conn, schema_dict)
    if not hasattr(_local, "applied_schemas"):
        _local.applied_schemas = set()
    _local.applied_schemas.add(id(conn))
# Register core worker database schema for tracking all file deltas and worker ledgers contextually
register_schema('workers', {
    'vfs_event_log': {
        'filepath': 'TEXT PRIMARY KEY',
        'mutation_type': 'TEXT',
        'timestamp': 'REAL'
    },
    'jobs': {
        'id': 'TEXT PRIMARY KEY',
        'ext_name': 'TEXT',
        'callback_name': 'TEXT',
        'interval_ms': 'INTEGER',
        'jitter_ms': 'INTEGER DEFAULT 0',
        'next_run_at': 'REAL',
        'status': 'TEXT',
        'args_json': 'TEXT'
    },
    'ephemeral_artifacts': {
        'id': 'TEXT PRIMARY KEY',
        'filepath': 'TEXT',
        'module_owner': 'TEXT',
        'created_at': 'REAL',
        'expires_at': 'REAL'
    },
    'immediate_jobs': {
        'id': 'TEXT PRIMARY KEY',
        'ext_name': 'TEXT',
        'callback_name': 'TEXT',
        'status': 'TEXT',
        'status_message': 'TEXT',
        'artifact_json': 'TEXT',
        'meta_json': 'TEXT',
        'created_at': 'REAL',
        'updated_at': 'REAL',
        'args_json': 'TEXT',
        'job_category': "TEXT DEFAULT 'system_background'"
    }
})
def provision_workspace_schemas(workspace_id: str) -> None:
    """Applies all registered declarative SQLite schemas for a specific tenant workspace."""
    for ext_name, schema in _REGISTERED_SCHEMAS.items():
        apply_declarative_schema(ext_name, schema, workspace_id)
def recover_corrupt_databases(workspace_id: str) -> None:
    """Self-healing recovery routine: salvages rows from *.db.corrupt_* dumps inside the workspace's cache/db directory."""
    base_dir = Path(_get_tenant_control_dir(workspace_id))
    cache_db_dir = base_dir.joinpath("cache", "db")
    if not cache_db_dir.exists() or not cache_db_dir.is_dir():
        return
    for item in os.listdir(cache_db_dir.as_posix()):
        if ".db.corrupt_" in item:
            ext_name = item.split(".db.corrupt_")[0]
            target_db_path = cache_db_dir.joinpath(f"{ext_name}.db").as_posix()
            c_path = cache_db_dir.joinpath(item).as_posix()
            if not os.path.exists(target_db_path):
                continue
            try:
                conn = sqlite3.connect(target_db_path)
                conn.execute(f"ATTACH DATABASE '{c_path}' AS corrupt_db")
                cursor = conn.execute("SELECT name FROM corrupt_db.sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")
                tables = [r[0] for r in cursor.fetchall()]
                recovered_any = False
                for tbl in tables:
                    try:
                        count = conn.execute(f"SELECT COUNT(*) FROM main.{tbl}").fetchone()[0]
                        if count == 0:
                            conn.execute(f"INSERT OR IGNORE INTO main.{tbl} SELECT * FROM corrupt_db.{tbl}")
                            conn.commit()
                            if conn.changes() > 0:
                                recovered_any = True
                                print(f"✨ [DB Recovery] Restored {conn.changes()} rows for '{tbl}' in {ext_name}.db from {item}")
                    except Exception:
                        pass
                conn.execute("DETACH DATABASE corrupt_db")
                conn.close()
                if recovered_any:
                    try:
                        os.remove(c_path)
                    except Exception:
                        pass
            except Exception as e:
                print(f"⚠️ [DB Recovery] Could not recover from {item}: {e}")
def migrate_legacy_sqlite_paths(workspace_id: str, db_name: str, table: str, column: str, old_sub: str, new_sub: str) -> None:
    """Updates legacy substring paths inside a specific workspace SQLite table column if the database exists."""
    base_dir = Path(_get_tenant_control_dir(workspace_id))
    db_file = base_dir.joinpath("cache", "db", f"{db_name}.db")
    if not db_file.exists():
        return
    try:
        conn = sqlite3.connect(db_file.as_posix())
        conn.execute(
            f"UPDATE {table} SET {column} = REPLACE({column}, ?, ?) WHERE {column} LIKE ?",
            (old_sub, new_sub, f"%{old_sub}%")
        )
        conn.commit()
        conn.close()
    except Exception:
        pass
@hooks.on('system_boot', priority=90)
def init_declarative_schemas(**kwargs):
    """Automatically provisions schemas and boots workspaces across all tenants."""
    for ws_id in _get_all_workspace_ids():
        provision_workspace_schemas(ws_id)
        hooks.emit('workspace_boot', workspace_id=ws_id)
def _close_pooled_conn(conn) -> None:
    """Closes a pooled SQLite connection and removes its id from thread-local applied_schemas tracking."""
    if conn is None:
        return
    if hasattr(_local, "applied_schemas"):
        _local.applied_schemas.discard(id(conn))
    try:
        conn.close()
    except Exception:
        pass


@hooks.on('workspace_shutdown')
def close_workspace_connections(workspace_id=None, **kwargs):
    """Evicts and closes thread-local SQLite connections for an unmounting tenant workspace."""
    if not workspace_id or not hasattr(_local, 'connections'):
        return
    ws_dict = _local.connections.pop(workspace_id, None)
    if isinstance(ws_dict, dict):
        for conn in ws_dict.values():
            _close_pooled_conn(conn)


def evict_cached_connection(workspace_id, db_name):
    """Safely closes and removes a single cached database connection on the current thread."""
    if not hasattr(_local, 'connections'):
        return
    ws_dict = _local.connections.get(workspace_id)
    if isinstance(ws_dict, dict) and db_name in ws_dict:
        _close_pooled_conn(ws_dict.pop(db_name))


def close_thread_connections():
    """Closes and purges all cached SQLite connections on the calling thread to prevent FD leaks in per-request WSGI threads."""
    if hasattr(_local, "applied_schemas"):
        _local.applied_schemas.clear()
    if not hasattr(_local, 'connections'):
        return
    conns_map = _local.connections
    _local.connections = {}
    for ws_dict in conns_map.values():
        if isinstance(ws_dict, dict):
            for conn in ws_dict.values():
                _close_pooled_conn(conn)


hooks.set_thread_cleanup(close_thread_connections)


_DB_GENERATION = 0


def reset() -> None:
    """Closes this thread's pooled connections and retires every other thread's at its next get_connection() call."""
    global _DB_GENERATION
    _DB_GENERATION += 1
    close_thread_connections()
    _local.generation = _DB_GENERATION


def get_connection(db_name, workspace_id=None):
    """
    Returns a thread-local SQLite connection.
    Groups connections by workspace_id -> db_name to support stateless multi-tenancy
    without prematurely evicting active databases within the same workspace.
    """
    if getattr(_local, "generation", 0) != _DB_GENERATION:
        # A reset() ran on another thread since this thread last connected: its cached connections may point at a retired sandbox.
        close_thread_connections()
        _local.generation = _DB_GENERATION
    if not hasattr(_local, 'connections'):
        _local.connections = {}
    if not workspace_id:
        workspace_id = sniff_tenant_id()

    # True Workspace-Level & DB-Level LRU: Move accessed workspace_id and db_name to the end
    if workspace_id in _local.connections:
        ws_conns = _local.connections.pop(workspace_id)
        _local.connections[workspace_id] = ws_conns
        if db_name in ws_conns:
            conn = ws_conns.pop(db_name)
            ws_conns[db_name] = conn
            return conn
        if len(ws_conns) >= 16:
            oldest_db = next(iter(ws_conns))
            _close_pooled_conn(ws_conns.pop(oldest_db, None))
    else:
        # Evict oldest workspace when more than 3 distinct workspaces are open on this thread
        if len(_local.connections) >= 3:
            oldest_ws = next(iter(_local.connections))
            old_conns = _local.connections.pop(oldest_ws, {})
            if isinstance(old_conns, dict):
                for old_c in old_conns.values():
                    _close_pooled_conn(old_c)
        _local.connections[workspace_id] = {}

    cfg_path, _ = _get_workspace_physics(workspace_id)
    db_dir = Path(cfg_path).parent.joinpath("cache", "db")
    db_path = db_dir.joinpath(f"{db_name}.db").as_posix()
    os.makedirs(db_dir, exist_ok=True)

    def _connect():
        conn = sqlite3.connect(db_path, check_same_thread=False)
        conn.row_factory = Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA temp_store=MEMORY;")
        conn.execute("PRAGMA cache_size=-2000;")
        conn.commit()
        return conn

    try:
        conn = _connect()
    except sqlite3.DatabaseError as e:
        if "malformed" in str(e).lower() or "corrupt" in str(e).lower():
            print(f"⚠️ [Akasa DB] Malformed database detected at '{db_path}'. Healing database...")
            try:
                sqlite3.connect(db_path).close()
            except Exception:
                pass
            corrupt_path = f"{db_path}.corrupt_{int(time.time())}"
            try:
                if os.path.exists(db_path):
                    shutil.move(db_path, corrupt_path)
                for ext in ["-wal", "-shm"]:
                    if os.path.exists(db_path + ext):
                        os.remove(db_path + ext)
            except Exception as move_err:
                print(f"⚠️ [Akasa DB] Failed to move corrupt db: {move_err}")

            conn = _connect()
            if db_name in _REGISTERED_SCHEMAS:
                apply_declarative_schema(db_name, _REGISTERED_SCHEMAS[db_name], workspace_id)
        else:
            raise
    _local.connections[workspace_id][db_name] = conn
    if not hasattr(_local, "applied_schemas"):
        _local.applied_schemas = set()
    if db_name in _REGISTERED_SCHEMAS and id(conn) not in _local.applied_schemas:
        try:
            _apply_schema_to_conn(conn, _REGISTERED_SCHEMAS[db_name])
            _local.applied_schemas.add(id(conn))
        except Exception:
            pass
    return conn