from pathlib import Path, PurePath
import inspect
import json
import os
import re
import threading
import typing
from akasa.context import (
    BoundedCache,
    get_control_dir_name,
    get_daemon_cwd,
    get_registered_cache_stats,
    sniff_tenant_id,
    atomic_write_text,
    clone_json_value,
    thread_safe_cache,
    is_subpath,
    require_origin_permission,
    is_test_mode,
)
from akasa.uri import AkasaURI
from akasa.hooks import hooks
from akasa.db import set_db_physics_resolvers
from akasa.vfs import (
    read_cached_physical_text,
    execute_vfs_save,
    get_vfs_cache_stats,
    set_vfs_artifact_path_resolver,
    set_vfs_write_authorizer,
)
from akasa.vfs_guard import set_vfs_read_authorizer
from akasa.vfs_tickets import VFSWriteHeld, VFSWriteRefused
_HEAL_LOCAL = threading.local()
# The files behind configuration (Layer 2) and the secret vault (Layer 3): these names, directly inside a control
# directory (the daemon's or a workspace's), compared case-folded. Hosts register their own names.
_BASE_CONFIGURATION_FILE_NAMES = frozenset({"host.json", "config.json", "workspaces.json", "workspace.settings.json", "repo.settings.json"})
_CONFIGURATION_FILE_NAMES: typing.Set[str] = set(_BASE_CONFIGURATION_FILE_NAMES)
_SECRET_FILE_NAMES = frozenset({"secrets.json"})
_REGISTERED_SECRET_FILE_NAMES: typing.Set[str] = set()


def register_secret_file_name(*names: str) -> None:
    """Names a file the host keeps secrets in, so writing, moving or deleting it in a control directory needs write_secret."""
    _REGISTERED_SECRET_FILE_NAMES.update(str(n) for n in names if n)


def register_configuration_files(*names: str) -> None:
    """DI Interface: Adds file names whose writes, inside a control directory, are configuration (people and 'system' only)."""
    _CONFIGURATION_FILE_NAMES.update(str(n) for n in names if n)


def _on_disk(path) -> str:
    """The path to read the disk at: a file identity's real path (its value may be case folded, naming nothing on a
    case-sensitive disk), else the path as given."""
    return str(getattr(path, "real", path))


def _folded(path) -> str:
    """A path compared by what it names: links resolved, case folded, in the platform's own separators."""
    return os.path.normcase(os.path.realpath(_on_disk(path))).casefold()


def resolve_global_key_path(control_dir_name: str) -> Path:
    """Returns the global master_key.txt path, isolating test sandboxes from mutating Path.home()."""
    override = os.environ.get("AKASA_MASTER_KEY_PATH")
    if override:
        return Path(override)
    if is_test_mode():
        return Path(get_daemon_cwd()).joinpath(control_dir_name, "master_key.txt")
    return Path.home().joinpath(control_dir_name, "master_key.txt")


def _known_control_dirs() -> typing.Tuple[typing.Set[str], bool]:
    """The control directories akasa knows (the daemon's, the home one, the global key's, each workspace's), folded,
    and whether the workspaces could be listed."""
    name = get_control_dir_name()
    dirs = {Path(get_daemon_cwd()).joinpath(name), Path.home().joinpath(name), resolve_global_key_path(name).parent}
    try:
        dirs.update(Path(get_tenant_control_dir(ws_id)) for ws_id in get_all_workspace_ids())
        listed = True
    except Exception:
        listed = False
    return {_folded(d) for d in dirs}, listed


def _is_control_dir(folded_dir: str) -> bool:
    known, listed = _known_control_dirs()
    # The workspaces can't be listed: the known ones and any directory with the control dir's name count (fail closed).
    return folded_dir in known or (not listed and os.path.basename(folded_dir) == get_control_dir_name().casefold())


# Characters HFS+ ignores in names (git's is_hfs_dotgit list): zero-width, direction marks, deprecated format characters.
_HFS_IGNORED = dict.fromkeys(map(ord, "\u200c\u200d\u200e\u200f\u202a\u202b\u202c\u202d\u202e"
                                     "\u206a\u206b\u206c\u206d\u206e\u206f\ufeff"))


def _canonical_name(segment: str) -> str:
    """The entry a path segment opens on any filesystem: without the characters HFS+ ignores, an NTFS stream name
    (`name::$DATA`) or the trailing dots and spaces Windows drops."""
    return segment.translate(_HFS_IGNORED).split(":", 1)[0].rstrip(". ")


def _canonical_parts(path: str) -> typing.List[str]:
    return [_canonical_name(seg) for seg in PurePath(path).parts if seg not in (os.sep, "/")]


def _is_git_configuration(folded: str) -> bool:
    """A path git reads settings (and so commands) from: anything under or named .git (a folder, or a file pointing
    git at another folder), git's credential store (.git-credentials, wherever it is), and the user's git config (~/.gitconfig, ~/.config/git/, $XDG_CONFIG_HOME/git/; a relative
    $XDG_CONFIG_HOME counts under any folder, since git resolves it against the folder it runs in) (#142). Every segment is compared by the entry it opens (_canonical_name), and the GIT~N
    short names count as .git."""
    parts = _canonical_parts(folded)
    if any(name == ".git" or (name.startswith("git~") and name[4:].isdigit()) for name in parts):
        return True
    if parts and parts[-1] in (".gitconfig", ".git-credentials"):  # git's plaintext credential store (#145, Fable)
        return True
    if any(parts[i] == ".config" and parts[i + 1] == "git" for i in range(len(parts) - 1)):
        return True
    xdg = os.environ.get("XDG_CONFIG_HOME")
    if xdg and os.path.isabs(xdg):
        git_home = _canonical_parts(_folded(os.path.join(xdg, "git")))
        return parts[:len(git_home)] == git_home
    if xdg:  # git resolves a relative value against the folder it runs in, so <anywhere>/<xdg>/git counts
        tail = _canonical_parts(os.path.join(xdg, "git").casefold())
        return any(parts[i:i + len(tail)] == tail for i in range(len(parts) - len(tail) + 1))
    return False


def config_write_permission_for(filepath) -> typing.Optional[str]:
    """The permission a write to filepath needs: 'write_secret', 'write_configuration', or None for any other file.
    A control directory itself (the daemon's, each workspace's and the one in the home directory), its key files,
    registered secret files and everything under its auth/ hold secrets. Paths git reads settings from are
    configuration wherever they are (_is_git_configuration)."""
    if not filepath:
        return None
    folded = _folded(filepath)  # the file a link points at, so a link named note.txt is judged as its target
    parent, name = os.path.dirname(folded), os.path.basename(folded)
    if _is_control_dir(folded):
        return "write_secret"
    real = os.path.realpath(_on_disk(filepath))
    if os.path.isdir(real):  # a directory holding a control directory: moving or deleting it takes the vault along
        prefix = folded.rstrip(os.sep) + os.sep
        if any(d.startswith(prefix) for d in _known_control_dirs()[0]) or os.path.isdir(os.path.join(real, get_control_dir_name())):
            return "write_secret"
    here = folded
    while os.path.dirname(here) != here:  # auth/ in a control directory and everything under it, at any depth
        if os.path.basename(here) == "auth" and _is_control_dir(os.path.dirname(here)):
            return "write_secret"
        here = os.path.dirname(here)
    if _is_git_configuration(folded):
        return "write_configuration"
    if name in {n.casefold() for n in _SECRET_FILE_NAMES | _REGISTERED_SECRET_FILE_NAMES} or (name.startswith("master_key") and name.endswith(".txt")):
        needed = "write_secret"
    elif name in {n.casefold() for n in _CONFIGURATION_FILE_NAMES}:
        needed = "write_configuration"
    else:
        return None
    return needed if _is_control_dir(parent) else None


def require_config_write_permission(*filepaths) -> None:
    """Raises PermissionError when the active origin may not write (save, move or delete) one of these files."""
    for filepath in filepaths:
        needed = config_write_permission_for(filepath)
        if needed:
            require_origin_permission(needed, f"write {Path(str(filepath)).name}")


def config_read_permission_for(filepath) -> typing.Optional[str]:
    """The permission a read of filepath needs: 'read_git' for a path git keeps its settings, history and hooks in
    (_is_git_configuration: anything under or named .git, git's credential store and the user's git config), else
    None (#145). A link is judged by the file it points at."""
    if not filepath:
        return None
    return "read_git" if _is_git_configuration(_folded(filepath)) else None


def require_config_read_permission(*filepaths) -> None:
    """Raises PermissionError when the active origin may not read one of these files."""
    for filepath in filepaths:
        needed = config_read_permission_for(filepath)
        if needed:
            require_origin_permission(needed, f"read {Path(str(filepath)).name}")


_JSON_CONFIG_CACHE = BoundedCache("json_config", max_entries=256)
_CORE_MODULES: typing.Set[str] = set()


def heal_daemon_config_files(remove_legacy_system_json: bool = False) -> typing.Tuple[str, str]:
    """
    Kernel-level daemon config healer:
    Synchronizes any legacy system.json into workspaces.json (multi-tenant routing index)
    and host.json (daemon-scoped settings). Optionally removes system.json once split.
    Returns (workspaces_index_path, host_config_path).
    """
    control_dir_name = get_control_dir_name()
    base_dir = Path(get_daemon_cwd()).joinpath(control_dir_name)
    ws_path = base_dir.joinpath("workspaces.json")
    host_path = base_dir.joinpath("host.json")
    sys_path = base_dir.joinpath("system.json")

    if getattr(_HEAL_LOCAL, "active", False):
        return ws_path.as_posix(), host_path.as_posix()

    _HEAL_LOCAL.active = True
    try:
        if sys_path.exists():
            try:
                sys_data = load_json_config(sys_path.as_posix(), {})
                if isinstance(sys_data, dict):
                    sys_ws = sys_data.get("workspaces")
                    existing_ws_data = load_json_config(ws_path.as_posix(), {}) if ws_path.exists() else {}
                    cur_ws = (
                        existing_ws_data.get("workspaces")
                        if isinstance(existing_ws_data, dict) and not existing_ws_data.get("_deprecated")
                        else {}
                    )
                    if not isinstance(cur_ws, dict):
                        cur_ws = {}

                    if isinstance(sys_ws, dict) and (
                        not ws_path.exists()
                        or existing_ws_data.get("_deprecated")
                        or any(k not in cur_ws for k in sys_ws)
                    ):
                        merged_ws = {"default": {"config_path": "config.json"}, **cur_ws, **sys_ws}
                        active_ws = (
                            sys_data.get("active_workspace")
                            or (existing_ws_data.get("active_workspace") if isinstance(existing_ws_data, dict) else None)
                            or "default"
                        )
                        restored = {"workspaces": merged_ws, "active_workspace": active_ws}
                        atomic_write_text(ws_path.as_posix(), json.dumps(restored, indent=2), encoding="utf-8", lock=True)
                        _JSON_CONFIG_CACHE.pop(ws_path.as_posix(), None)

                    host_keys = {k: v for k, v in sys_data.items() if k not in ("workspaces", "active_workspace")}
                    if host_keys and (remove_legacy_system_json or not host_path.exists()):
                        host_data = load_json_config(host_path.as_posix(), {}) if host_path.exists() else {}
                        merged_host = {**host_keys, **host_data} if host_path.exists() else host_keys
                        atomic_write_text(host_path.as_posix(), json.dumps(merged_host, indent=2), encoding="utf-8", lock=True)
                        _JSON_CONFIG_CACHE.pop(host_path.as_posix(), None)

                    if remove_legacy_system_json:
                        try:
                            os.remove(sys_path.as_posix())
                        except OSError:
                            pass
                        _JSON_CONFIG_CACHE.pop(sys_path.as_posix(), None)
            except Exception:
                pass
        elif ws_path.exists():
            try:
                existing_ws_data = load_json_config(ws_path.as_posix(), {})
                if isinstance(existing_ws_data, dict) and existing_ws_data.get("_deprecated"):
                    restored_default = {
                        "workspaces": {"default": {"config_path": "config.json"}},
                        "active_workspace": "default",
                    }
                    atomic_write_text(ws_path.as_posix(), json.dumps(restored_default, indent=2), encoding="utf-8", lock=True)
                    _JSON_CONFIG_CACHE.pop(ws_path.as_posix(), None)
            except Exception:
                pass
    finally:
        _HEAL_LOCAL.active = False

    return ws_path.as_posix(), host_path.as_posix()


def get_system_index_path() -> str:
    """Returns the canonical path to the daemon's workspaces.json routing index."""
    ws_path, _ = heal_daemon_config_files(remove_legacy_system_json=True)
    return ws_path


def get_daemon_host_config_path() -> str:
    """Returns the canonical path to the daemon's host.json settings file."""
    _, host_path = heal_daemon_config_files(remove_legacy_system_json=True)
    return host_path


def get_json_cache_stats() -> dict:
    """Returns telemetry statistics for the internal JSON configuration cache."""
    return {
        "json_config_cache_files": len(_JSON_CONFIG_CACHE),
        "json_config_cache_kb": _JSON_CONFIG_CACHE.approx_kb(),
    }


def get_kernel_memory_telemetry() -> dict:
    """Combines VFS read/write cache statistics, JSON config cache statistics, and BoundedCache stats into a single telemetry dict."""
    return {
        **get_vfs_cache_stats(),
        **get_json_cache_stats(),
        **get_registered_cache_stats(),
    }


def load_json_config(filepath, default_fallback=None):
    """
    Reads and parses a JSON configuration file backed by the VFS Read-Your-Writes cache.
    Caches parsed Python objects in `_JSON_CONFIG_CACHE` keyed by the VFS causal revision token
    (-pending_seq or st_mtime_ns), returning a fast container clone on cache hits without re-running json.loads().
    """
    if default_fallback is None:
        default_fallback = {}
    if not filepath:
        return clone_json_value(default_fallback)

    norm_key = Path(filepath).as_posix()
    has_cached_key = norm_key in _JSON_CONFIG_CACHE
    rev_token, raw_text = read_cached_physical_text(norm_key, bypass_read_cache=not has_cached_key)
    if rev_token is None or raw_text is None:
        _JSON_CONFIG_CACHE.pop(norm_key, None)
        return clone_json_value(default_fallback)

    cached = _JSON_CONFIG_CACHE.get(norm_key, revision=rev_token)
    if cached is not None:
        return cached

    try:
        parsed = json.loads(raw_text)
    except Exception:
        return clone_json_value(default_fallback)

    _JSON_CONFIG_CACHE.put(norm_key, parsed, revision=rev_token)
    return clone_json_value(parsed)


def save_json_config(filepath, data, workspace_id=None) -> typing.Optional[int]:
    """Stages a JSON configuration write onto the VFS pipeline and updates the parsed object cache. Returns the write's
    ticket (pass it to sync_vfs_barrier(seqs=[...]) to learn whether it landed), or None when nothing needed writing
    (the file already holds this data, or the host's protected-write handler saved it). Raises VFSWriteRefused when
    the write was refused and VFSWriteHeld when it was held (both VFSWriteNotLanded): nothing is written or cached.
    Raises ValueError for a path that names no file ('', ' ', '.', '..', a root or drive root, one ending in '..').
    It never trims the path itself (spaces are part of a name)."""
    norm_key = Path(filepath).as_posix() if filepath else ""
    named = str(filepath or "").strip()  # only to tell whether the path names a file
    if PurePath(named.replace("\\", "/")).name in ("", ".", "..") or re.fullmatch(r"[A-Za-z]:[\\/]*", named):
        raise ValueError("save_json_config needs a path to a file")
    require_config_write_permission(norm_key)  # raised here for every caller; the vfs save checks direct writes too
    content = json.dumps(data, indent=2)

    body = execute_vfs_save(
        workspace_id or "default",
        norm_key,
        content,
        data={"is_absolute_artifact": True, "ignore_ledger": True},
    )

    code = None
    if isinstance(body, tuple):  # (body, status): a refusal or a held write from the protected-write path
        body, code = body[0], body[1] if len(body) > 1 else None
        code = int(code) if isinstance(code, int) and not isinstance(code, bool) else None  # a bool is not a code
    status = body.get("status") if isinstance(body, dict) else None
    if code is None and isinstance(body, dict) and isinstance(body.get("status_code"), int) \
            and not isinstance(body.get("status_code"), bool):  # a bool is not a code
        code = body["status_code"]  # execute_vfs_save keeps a refusal's code in the body
    if status == "error" or (isinstance(code, int) and code >= 400):
        raise VFSWriteRefused(body if isinstance(body, dict) else {"status": "error", "result": body}, status_code=code)
    if status != "accepted":
        raise VFSWriteHeld(body if isinstance(body, dict) else {"status": status, "result": body})
    ticket = body.get("ticket")
    rev_token, text = read_cached_physical_text(norm_key)
    # Cached only when the read returns this content: as this write's own pending revision (-ticket), or as the disk
    # when nothing needed writing. A write the worker already failed, or a newer one, leaves nothing cached.
    if rev_token is not None and text == content and (rev_token == -ticket if ticket else True):
        _JSON_CONFIG_CACHE.put(norm_key, data, revision=rev_token)
    return ticket


def get_workspace_physics(workspace_id=None):
    """Resolves the canonical (config_path, workspace_root) 2-tuple for a tenant workspace."""
    if not workspace_id:
        workspace_id = sniff_tenant_id()
    cwd = get_daemon_cwd()
    control_dir_name = get_control_dir_name()
    local_control_dir = Path(cwd).joinpath(control_dir_name).as_posix()
    default_config = Path(local_control_dir).joinpath("config.json").as_posix()
    index_path = get_system_index_path()
    env_config = os.environ.get("AKASA_CONFIG")
    if env_config:
        resolved_cfg = os.path.abspath(os.path.expanduser(env_config))
        return resolved_cfg, cwd
    target_ws = workspace_id or "default"

    resolved_cfg = default_config
    cfg_path = None
    if os.path.exists(index_path) or read_cached_physical_text(index_path)[0] is not None:
        try:
            w_data = load_json_config(index_path, {})
            registered = w_data.get("workspaces", {})
            if target_ws in registered:
                cfg_path = registered[target_ws].get("config_path")
            elif target_ws != "default":
                raise KeyError(f"Workspace '{target_ws}' is not registered.")
        except KeyError:
            raise
        except Exception:
            pass
    if cfg_path:
        if not os.path.isabs(os.path.expanduser(cfg_path)):
            resolved_cfg = os.path.abspath(Path(local_control_dir).joinpath(cfg_path).as_posix())
        else:
            resolved_cfg = os.path.abspath(os.path.expanduser(cfg_path))
    if not os.path.exists(resolved_cfg) and target_ws == "default":
        resolved_cfg = default_config

    if os.path.exists(resolved_cfg) or read_cached_physical_text(resolved_cfg)[0] is not None:
        try:
            c_data = load_json_config(resolved_cfg, {})
            if "workspace_root" in c_data:
                return resolved_cfg, Path(c_data["workspace_root"]).expanduser().resolve().as_posix()
        except Exception:
            pass

        return resolved_cfg, Path(resolved_cfg).parent.parent.as_posix()

    if target_ws != "default":
        return resolved_cfg, Path(resolved_cfg).parent.parent.as_posix()

    return resolved_cfg, cwd


def get_physics_for(workspace_id):
    """Alias for get_workspace_physics(workspace_id)."""
    return get_workspace_physics(workspace_id)


def get_tenant_control_dir(workspace_id=None):
    """Returns the control directory path for the specified tenant workspace."""
    cfg_path, _ = get_workspace_physics(workspace_id)
    return Path(cfg_path).parent.as_posix()


def get_all_workspace_ids():
    """Returns a list of all registered tenant workspace IDs (always including 'default')."""
    index_path = get_system_index_path()
    workspace_ids = ["default"]
    if os.path.exists(index_path) or read_cached_physical_text(index_path)[0] is not None:
        try:
            w_data = load_json_config(index_path, {})
            workspace_ids = list(w_data.get("workspaces", {}).keys())
            if "default" not in workspace_ids:
                workspace_ids.append("default")
        except Exception:
            pass
    return workspace_ids


@thread_safe_cache(ttl=2.0, key_maker=lambda workspace_id=None, **kwargs: str(workspace_id))
def load_config(workspace_id=None):
    """Loads the active tenant's config.json and applies mutate_workspace_config hook listeners."""
    cfg_path, _ = get_workspace_physics(workspace_id)
    cfg = load_json_config(cfg_path, {})
    hooks.emit('mutate_workspace_config', cfg, workspace_id=workspace_id)
    return cfg


@hooks.on('config_mutated')
def _invalidate_config_on_mutation(workspace_id=None, **kwargs):
    if workspace_id:
        load_config.invalidate(workspace_id=workspace_id)
    else:
        load_config.clear_all()


def register_core_module(ext_name):
    """DI Interface: Host OS declares its foundational modules."""
    _CORE_MODULES.add(ext_name)


def get_core_modules() -> set:
    """Returns a copy of the registered foundational core module names."""
    return set(_CORE_MODULES)


def is_core_module(ext_name):
    """Returns True if ext_name is registered as a foundational core module."""
    return ext_name in _CORE_MODULES


def get_active_modules(workspace_id=None) -> list:
    """Returns a sorted list of all active modules (registered core modules + enabled workspace extensions)."""
    cfg = load_config(workspace_id)
    return sorted(set(_CORE_MODULES) | set(cfg.get("extensions", [])))


def is_extension_enabled(ext_name, workspace_id=None):
    """Returns True if ext_name is a core module or enabled in the active workspace's extensions list."""
    if is_core_module(ext_name):
        return True
    cfg = load_config(workspace_id)
    return ext_name in cfg.get("extensions", [])


def _authorize_hook_callback(cb, event_name: str, workspace_id: typing.Optional[str], trusted_namespaces: set) -> bool:
    """Ring 2 Hook Authorization Evaluator injected into Ring 1 HookRegistry."""
    target_cb = inspect.unwrap(cb)
    mod = getattr(target_cb, '__module__', None) or cb.__module__ or ""

    stamped_ext = getattr(cb, '_akasa_ext_name', None) or getattr(target_cb, '_akasa_ext_name', None)
    is_core_flag = getattr(cb, 'is_core', False) or getattr(target_cb, 'is_core', False)
    if is_core_flag or (stamped_ext and is_core_module(stamped_ext)):
        return True
    if stamped_ext:
        if event_name == 'system_boot':
            print(f"⚠️ [Event Bus] Banned hook: Non-core extension '{stamped_ext}' attempted to subscribe to 'system_boot'. Use 'workspace_boot' instead.")
            return False
        return is_extension_enabled(stamped_ext, workspace_id)

    if not mod or mod.startswith('akasa.'):
        return True

    if any(mod.startswith(ns) for ns in trusted_namespaces):
        return True

    ext_name = None
    try:
        enabled_exts = set(load_config(workspace_id).get("extensions", []))
        for part in mod.split('.'):
            if part in enabled_exts:
                ext_name = part
                break
    except Exception:
        pass

    if event_name == 'system_boot':
        if ext_name and is_core_module(ext_name):
            return True
        if any(is_core_module(p) for p in mod.split('.')):
            return True
        print(f"⚠️ [Event Bus] Banned hook: Non-core extension '{mod}' attempted to subscribe to 'system_boot'. Use 'workspace_boot' instead.")
        return False

    if ext_name:
        return is_extension_enabled(ext_name, workspace_id)

    return True


def resolve_sandbox_path(filepath, workspace_id=None):
    """Tier 1 Safe Path Resolution: Prevents directory traversal breakouts."""
    _, workspace_root = get_workspace_physics(workspace_id)
    ws_root_path = Path(workspace_root).resolve()

    filepath_str = str(filepath)
    uri = AkasaURI(filepath_str)
    norm_path = uri.path

    if Path(norm_path).is_absolute():
        resolved_abs = Path(norm_path).resolve()
        if is_subpath(resolved_abs, ws_root_path):
            return resolved_abs.as_posix()
        try:
            norm_path = resolved_abs.relative_to(ws_root_path).as_posix()
        except ValueError:
            norm_path = resolved_abs.name

    resolved = ws_root_path.joinpath(norm_path).resolve()
    if not is_subpath(resolved, ws_root_path):
        return ws_root_path.as_posix()
    return resolved.as_posix()


def resolve_system_artifact_path(filepath, workspace_id):
    """Safely resolves a system artifact path inside active or registered tenant control directories."""
    cfg_path, _ = get_workspace_physics(workspace_id)
    control_dir_name = get_control_dir_name()

    active_control_base = Path(cfg_path).parent.resolve()
    default_control_base = Path(get_daemon_cwd()).joinpath(control_dir_name).resolve()
    resolved_abs = Path(filepath).resolve()

    if is_subpath(resolved_abs, active_control_base) or is_subpath(resolved_abs, default_control_base):
        return resolved_abs.as_posix()

    for ws_id in get_all_workspace_ids():
        try:
            ws_control = Path(get_tenant_control_dir(ws_id)).resolve()
            if is_subpath(resolved_abs, ws_control):
                return resolved_abs.as_posix()
        except Exception:
            pass

    return resolve_sandbox_path(filepath, workspace_id)
def reset() -> None:
    """Purges JSON configuration caches and load_config TTL cache for isolated test harnesses."""
    _JSON_CONFIG_CACHE.clear()
    load_config.clear_all()
    _CONFIGURATION_FILE_NAMES.clear()  # back to the base names; a host registers its own again when it boots
    _CONFIGURATION_FILE_NAMES.update(_BASE_CONFIGURATION_FILE_NAMES)


# Wire Ring 2 state callbacks into Ring 1 (HookRegistry) and Ring 2 peers (db, vfs)
hooks.set_hook_authorizer(_authorize_hook_callback)
set_db_physics_resolvers(get_workspace_physics, get_all_workspace_ids)
set_vfs_artifact_path_resolver(resolve_system_artifact_path)
set_vfs_write_authorizer(require_config_write_permission)
set_vfs_read_authorizer(require_config_read_permission)