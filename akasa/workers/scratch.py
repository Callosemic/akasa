"""Domain-neutral job scratch directory helpers, job output handles, ephemeral artifact sweeping, and byte-offset ranged file reads."""
import os
import shutil
import time
import uuid
from pathlib import Path
from typing import Dict, Iterable, Optional, Tuple

from akasa.context import atomic_write_text, is_subpath, reclaim_process_memory, resolve_active_tenant
from akasa.db import get_connection
from akasa.state import get_tenant_control_dir, get_workspace_physics
from akasa.uri import AkasaURI
from akasa.vfs import execute_vfs_delete, resolve_physical_path


def register_ephemeral_artifact(filepath, owner, ttl_seconds, workspace_id="default"):
    """Registers a temporary file or directory for automatic TTL garbage collection."""
    conn = get_connection("workers", workspace_id=workspace_id)
    now = time.time()
    art_id = str(uuid.uuid4())
    conn.execute(
        "INSERT INTO ephemeral_artifacts (id, filepath, module_owner, created_at, expires_at) VALUES (?, ?, ?, ?, ?)",
        (art_id, filepath, owner, now, now + ttl_seconds),
    )
    conn.commit()


def _tenant_cache_dir(workspace_id: str) -> Path:
    return Path(get_tenant_control_dir(workspace_id or "default")).resolve().joinpath("cache")


def _require_in_tenant_cache(scratch_root: str, workspace_id: str) -> Path:
    if not scratch_root:
        raise ValueError("scratch_root is required")
    root = Path(scratch_root).resolve()
    cache_dir = _tenant_cache_dir(workspace_id)
    if root == cache_dir or not is_subpath(root, cache_dir):
        raise PermissionError(f"Scratch root '{scratch_root}' must be inside tenant cache '{cache_dir}'.")
    return root


def _is_inside_active_job_folder(target: Path, workspace_id: str) -> bool:
    conn = get_connection("workers", workspace_id=workspace_id or "default")
    rows = conn.execute(
        "SELECT filepath FROM ephemeral_artifacts WHERE expires_at >= ?",
        (time.time(),),
    ).fetchall()
    for row in rows:
        reg = Path(row["filepath"]).resolve()
        if reg.is_dir() and is_subpath(target, reg):
            return True
    return False


def sweep_ephemeral_artifacts(workspace_id="default", dag_coordinators=None, dag_lock=None):
    """Sweeps and deletes expired temporary files/directories and old immediate jobs (including cancelled)."""
    conn = get_connection("workers", workspace_id=workspace_id)
    now = time.time()
    cursor = conn.execute("SELECT id, filepath FROM ephemeral_artifacts WHERE expires_at < ?", (now,))
    for row in cursor.fetchall():
        try:
            art_path = row["filepath"]
            if os.path.islink(art_path):
                os.unlink(art_path)
            elif os.path.isdir(art_path):
                shutil.rmtree(art_path)
            elif os.path.exists(art_path):
                execute_vfs_delete(workspace_id, art_path)
            conn.execute("DELETE FROM ephemeral_artifacts WHERE id=?", (row["id"],))
        except Exception as e:
            print(f"⚠️ Failed to garbage collect ephemeral artifact {row['filepath']}: {e}")
    cutoff = now - 86400
    conn.execute("DELETE FROM immediate_jobs WHERE updated_at < ? AND status IN ('completed', 'failed', 'cancelled')", (cutoff,))
    conn.execute("DELETE FROM vfs_event_log WHERE timestamp < ?", (cutoff,))
    conn.commit()
    if dag_coordinators is not None and dag_lock is not None:
        with dag_lock:
            stale_dags = [k for k, v in dag_coordinators.items() if now - v.get("created_at", now) > 3600]
            for k in stale_dags:
                dag_coordinators.pop(k, None)
    try:
        cfg_path, _ = get_workspace_physics(workspace_id)
        db_base = Path(cfg_path).parent.joinpath("cache", "db")
        if db_base.exists() and db_base.is_dir():
            seven_days_ago = now - (7 * 86400)
            for corrupt_file in db_base.rglob("*.db.corrupt_*"):
                if corrupt_file.is_file() and corrupt_file.stat().st_mtime < seven_days_ago:
                    os.remove(corrupt_file.as_posix())
    except Exception as e:
        print(f"⚠️ Failed to garbage collect old corrupt database dumps: {e}")
    reclaim_process_memory()


def open_job_output(path: str, workspace_id: str = "default"):
    """Opens a binary write handle strictly inside an active (unexpired) job-owned folder for workspace_id."""
    if not path:
        raise ValueError("output_path is required")
    target = Path(path).resolve()
    if not _is_inside_active_job_folder(target, workspace_id):
        raise PermissionError(f"Output path '{path}' is not inside an active registered job-owned folder.")
    target.parent.mkdir(parents=True, exist_ok=True)
    return open(target.as_posix(), "wb")


def _utf8_lead_len(byte_val: int) -> int:
    if 0xC2 <= byte_val <= 0xDF:
        return 2
    if 0xE0 <= byte_val <= 0xEF:
        return 3
    if 0xF0 <= byte_val <= 0xF4:
        return 4
    return 0


def read_file_range(filepath: str, workspace_id: str = "default", offset: int = 0, max_bytes: int = 65536) -> Tuple[str, int, int]:
    """Reads a UTF-8 file by byte offset. Accepts only vfs:// or mounted ctx:// URIs (no escape) or paths inside an active job-owned folder.

    Raises PermissionError for a refused path and FileNotFoundError when an accepted path holds no file;
    an empty file returns ("", offset, 0).
    """
    if not filepath:
        raise ValueError("filepath is required")
    raw_p = str(filepath)
    if raw_p.startswith(("vfs://", "ctx://")):
        uri_obj = AkasaURI(raw_p)
        if ".." in uri_obj.parts:
            raise PermissionError(f"Path '{filepath}' contains forbidden traversal segments.")
        resolved = resolve_physical_path(raw_p, workspace_id, is_absolute_artifact=False)
        if not resolved:
            raise PermissionError(f"Path '{filepath}' is outside mounted volumes.")
        target = Path(resolved).resolve()
        vol_root = resolve_physical_path(f"{uri_obj.scheme}://{uri_obj.volume}", workspace_id, is_absolute_artifact=False)
        if not vol_root or not is_subpath(target, Path(vol_root).resolve()):
            raise PermissionError(f"Path '{filepath}' escapes its mounted volume.")
    else:
        target = Path(raw_p).resolve()
        if not _is_inside_active_job_folder(target, workspace_id):
            raise PermissionError(f"Path '{filepath}' is not a mounted URI or inside an active job-owned folder.")
    if not target.is_file():
        raise FileNotFoundError(f"No file at '{filepath}'.")
    total_size = target.stat().st_size
    start = max(0, min(int(offset), total_size))
    limit = max(1, int(max_bytes))
    with open(target.as_posix(), "rb") as f:
        f.seek(start)
        raw = f.read(limit + 3)
    if not raw:
        return "", start, total_size
    consume = min(len(raw), limit)
    if len(raw) > limit:
        for i in range(max(0, limit - 3), limit):
            seq_len = _utf8_lead_len(raw[i])
            if seq_len and i + seq_len > limit and i + seq_len <= len(raw):
                try:
                    raw[i : i + seq_len].decode("utf-8")
                except UnicodeDecodeError:
                    continue
                consume = i if i > 0 else seq_len
                break
    text = raw[:consume].decode("utf-8", errors="replace")
    return text, start + consume, total_size


def write_scratch_file(
    ext_name: str,
    filename: str,
    content: str,
    ttl_seconds: int = 3600,
    owner: Optional[str] = None,
    workspace_id: str = "default",
) -> str:
    """Atomically writes a single ephemeral scratch file under cache/<ext>/scratch/ and registers it for TTL cleanup."""
    control_dir = get_tenant_control_dir(workspace_id)
    scratch_dir = Path(control_dir).joinpath("cache", ext_name, "scratch")
    clean_name = Path(filename).name
    scratch_file = scratch_dir.joinpath(clean_name).as_posix()
    atomic_write_text(scratch_file, content)
    register_ephemeral_artifact(scratch_file, owner or f"{ext_name}_scratch", ttl_seconds, workspace_id=workspace_id)
    return scratch_file


def create_scratch_dir(
    scratch_root: str,
    sources: Dict[str, str],
    *,
    exclude_names: Iterable[str] = (),
    ttl_seconds: int = 3600,
    owner: str = "scratch",
    workspace_id: str = "default",
    link_siblings_of: Optional[str] = None,
) -> str:
    """Creates a job-owned scratch directory copying sources (exact-name exclusions) and linking sibling entries."""
    root = _require_in_tenant_cache(scratch_root, workspace_id)
    if root.exists():
        shutil.rmtree(root.as_posix())
    root.mkdir(parents=True, exist_ok=True)
    excluded = frozenset(str(n) for n in (exclude_names or ()))

    def _ignore(_dir, names):
        return [n for n in names if n in excluded]

    copied_names = set()
    for rel_name, src_path in (sources or {}).items():
        clean_name = Path(rel_name).name
        dest = (root / clean_name).resolve()
        if not is_subpath(dest, root):
            raise ValueError(f"Scratch target '{rel_name}' escapes scratch_root.")
        shutil.copytree(Path(src_path).as_posix(), dest.as_posix(), ignore=_ignore, symlinks=True)
        copied_names.add(clean_name)

    if link_siblings_of:
        parent_dir = Path(link_siblings_of).resolve()
        if parent_dir.is_dir():
            for entry in parent_dir.iterdir():
                if entry.name in copied_names or entry.name in excluded:
                    continue
                dest = root / entry.name
                if dest.exists() or dest.is_symlink():
                    continue
                try:
                    os.symlink(entry.as_posix(), dest.as_posix(), target_is_directory=entry.is_dir())
                except OSError:
                    if entry.is_dir():
                        shutil.copytree(entry.as_posix(), dest.as_posix(), ignore=_ignore)
                    else:
                        shutil.copy2(entry.as_posix(), dest.as_posix())

    register_ephemeral_artifact(root.as_posix(), owner, ttl_seconds, workspace_id=workspace_id)
    return root.as_posix()


def write_scratch_files(scratch_root: str, file_buffers: Dict[str, Optional[str]], workspace_id: Optional[str] = None) -> None:
    """Writes (str) or deletes (None) relative file buffers confined strictly under scratch_root inside tenant cache."""
    wid = workspace_id or resolve_active_tenant()
    root = _require_in_tenant_cache(scratch_root, wid)
    for rel_path, content in (file_buffers or {}).items():
        target = (root / rel_path).resolve()
        if not is_subpath(target, root):
            raise PermissionError(f"Scratch file '{rel_path}' escapes scratch_root.")
        if content is None:
            if target.exists():
                target.unlink()
        else:
            atomic_write_text(target.as_posix(), content)


def remove_scratch_dir(scratch_root: str, workspace_id: str = "default") -> None:
    """Removes a job-owned scratch directory inside tenant cache and deletes its ephemeral_artifacts row."""
    root = _require_in_tenant_cache(scratch_root, workspace_id)
    if root.exists():
        shutil.rmtree(root.as_posix())
    conn = get_connection("workers", workspace_id=workspace_id or "default")
    conn.execute("DELETE FROM ephemeral_artifacts WHERE filepath=?", (root.as_posix(),))
    conn.commit()


__all__ = [
    "create_scratch_dir",
    "open_job_output",
    "read_file_range",
    "register_ephemeral_artifact",
    "remove_scratch_dir",
    "sweep_ephemeral_artifacts",
    "write_scratch_file",
    "write_scratch_files",
]
