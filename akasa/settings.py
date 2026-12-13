"""Multi-scoped settings (SettingsManager) and JSON store (StoreManager) for Akasa extensions."""
import contextlib
import inspect
import os
import shutil
from pathlib import Path
from typing import Any, Dict, List, Optional

from akasa.auth import SECRET_VAULT_LOCK, decrypt_secret, encrypt_secret
from akasa.context import require_origin_permission
from akasa.hooks import hooks
from akasa.state import (
    get_daemon_host_config_path,
    get_tenant_control_dir,
    load_json_config,
    save_json_config,
)
from akasa.vfs import sync_vfs_barrier as _vfs_sync_barrier
from akasa.vfs_tickets import VFSWriteNotLanded

_REGISTERED_SETTINGS_SCHEMAS = {}
MASKED_SECRET_SENTINEL = "••••••••"


def _materialize_schema_node(node: Any, wid: str) -> Any:
    if callable(node):
        try:
            sig = inspect.signature(node)
            node = node(wid) if len(sig.parameters) >= 1 else node()
        except Exception:
            return []
    if isinstance(node, list):
        return [_materialize_schema_node(item, wid) for item in node]
    if isinstance(node, dict):
        out: Dict[str, Any] = {}
        for k, v in node.items():
            if k in ("options", "default") and callable(v):
                try:
                    sig = inspect.signature(v)
                    out[k] = v(wid) if len(sig.parameters) >= 1 else v()
                except Exception:
                    out[k] = [] if k == "options" else None
            elif k in ("item_schema", "fields", "columns") and (isinstance(v, (list, dict)) or callable(v)):
                out[k] = _materialize_schema_node(v, wid)
            else:
                out[k] = v
        return out
    return node


def get_registered_settings_schemas(workspace_id: Optional[str] = None) -> Dict[str, List[Dict[str, Any]]]:
    """Evaluates and returns all registered declarative settings schemas for the target workspace."""
    wid = workspace_id or "default"
    evaluated: Dict[str, List[Dict[str, Any]]] = {}
    for ext_id, schema_spec in _REGISTERED_SETTINGS_SCHEMAS.items():
        try:
            raw_schema = schema_spec(wid) if callable(schema_spec) else schema_spec
            evaluated[ext_id] = _materialize_schema_node(raw_schema, wid)
        except Exception:
            evaluated[ext_id] = []
    return evaluated


class SettingsManager:
    def __init__(self, ext_name, workspace_id, schema=None):
        self.ext_name = ext_name
        self.workspace_id = workspace_id
        self.secrets_filename = "secrets.json"
        self.workspace_filename = "workspace.settings.json"
        self.repo_filename = "repo.settings.json"
        if schema is None:
            schema = _REGISTERED_SETTINGS_SCHEMAS.get(ext_name)
        self.schema = schema(workspace_id) if callable(schema) else (schema or [])

    def _get_field_meta(self, key):
        for field in self.schema:
            if field.get('id') == key:
                return field
        return None

    def _resolve_filepath(self, scope):
        if scope == 'daemon':
            return get_daemon_host_config_path()
        control_dir = get_tenant_control_dir(self.workspace_id)
        if scope == 'repo':
            return Path(control_dir).joinpath(self.repo_filename).as_posix()
        return Path(control_dir).joinpath(self.workspace_filename).as_posix()

    def get(self, key, default=None, repo=None, mask_secrets=False):
        field = self._get_field_meta(key)
        if not field:
            return default
        scope = field.get('scope', 'workspace')
        if field.get('secure', False):
            control_dir = get_tenant_control_dir(self.workspace_id)
            filepath = Path(control_dir).joinpath(self.secrets_filename).as_posix()
            data = load_json_config(filepath, {})
            ext_secrets = data.get(self.ext_name, {})
            if scope == 'repo' and repo:
                ext_secrets = ext_secrets.get(repo, {})
            if key in ext_secrets:
                val = ext_secrets[key]
                # Reading never writes: a plaintext value left in secrets.json is returned as it is and is encrypted
                # the next time a person saves it.
                decrypted = decrypt_secret(val) if isinstance(val, str) and val.startswith("v1:") else val
                if mask_secrets:
                    return MASKED_SECRET_SENTINEL if decrypted else ""
                return decrypted
        else:
            found, stored = self._lookup_stored_plain(scope, key, repo)
            if found:
                return stored
        return field.get('default', default)

    def _lookup_stored_plain(self, scope, key, repo=None):
        data = load_json_config(self._resolve_filepath(scope), {})
        if scope == 'daemon':
            if key in data.get(self.ext_name, {}):
                return True, data[self.ext_name][key]
            if key in data:
                return True, data[key]
        elif scope == 'repo':
            if repo and key in data.get(repo, {}).get(self.ext_name, {}):
                return True, data[repo][self.ext_name][key]
        else:
            if key in data.get(self.ext_name, {}):
                return True, data[self.ext_name][key]
        return False, None

    def is_set(self, key, repo=None) -> bool:
        """True when a value for key has been saved in its scope's storage, False when get() falls back to default."""
        field = self._get_field_meta(key)
        if not field:
            return False
        scope = field.get('scope', 'workspace')
        if field.get('secure', False):
            control_dir = get_tenant_control_dir(self.workspace_id)
            data = load_json_config(Path(control_dir).joinpath(self.secrets_filename).as_posix(), {})
            ext_secrets = data.get(self.ext_name, {})
            if scope == 'repo' and repo:
                ext_secrets = ext_secrets.get(repo, {})
            return key in ext_secrets
        found, _ = self._lookup_stored_plain(scope, key, repo)
        return found

    def _require_write(self, fields) -> None:
        """Layers 2 and 3: configuration is written by people and the host's own upkeep, secrets by people only.
        A field holding a secure subfield at any depth holds secrets until the host's vault moves them, so it needs a person."""
        for field in fields:
            if _holds_secret(field):
                require_origin_permission("write_secret", f"store the secret {self.ext_name}.{field.get('id')}")
            else:
                require_origin_permission("write_configuration", f"change the setting {self.ext_name}.{field.get('id')}")

    def set(self, key, value, repo=None):
        field = self._get_field_meta(key)
        if not field:
            return
        if field.get('secure', False) and value == MASKED_SECRET_SENTINEL:
            return  # the masked placeholder means "unchanged", as in update()
        self._require_write([field])
        scope = field.get('scope', 'workspace')
        if field.get('secure', False):
            with SECRET_VAULT_LOCK:  # a rotation never re-encrypts a vault mid-write
                if value:
                    value = encrypt_secret(value)
                control_dir = get_tenant_control_dir(self.workspace_id)
                filepath = Path(control_dir).joinpath(self.secrets_filename).as_posix()
                data = load_json_config(filepath, {})
                if self.ext_name not in data:
                    data[self.ext_name] = {}
                if scope == 'repo' and repo:
                    data[self.ext_name].setdefault(repo, {})[key] = value
                else:
                    data[self.ext_name][key] = value
                ticket = save_json_config(filepath, data, self.workspace_id)
        else:
            filepath = self._resolve_filepath(scope)
            data = load_json_config(filepath, {})
            if scope == 'daemon':
                if key in data and not isinstance(data[key], dict):
                    data[key] = value
                else:
                    data.setdefault(self.ext_name, {})[key] = value
            elif scope == 'repo':
                if repo:
                    data.setdefault(repo, {}).setdefault(self.ext_name, {})[key] = value
            else:
                data.setdefault(self.ext_name, {})[key] = value
            ticket = save_json_config(filepath, data, self.workspace_id)
        try:
            self._sync_vfs_barrier(seqs=[ticket])
        finally:  # announced once the write landed or failed, so listeners read what is on disk
            hooks.emit('config_mutated', workspace_id=self.workspace_id)

    def get_all(self, repo=None, mask_secrets=False):
        result = {}
        for field in self.schema:
            fid = field.get('id')
            if fid:
                result[fid] = self.get(fid, repo=repo, mask_secrets=mask_secrets)
        return result

    def update(self, payload_dict, repo=None):
        control_dir = get_tenant_control_dir(self.workspace_id)
        scope_paths = {
            'daemon': self._resolve_filepath('daemon'),
            'workspace': self._resolve_filepath('workspace'),
            'repo': self._resolve_filepath('repo'),
            'secure': Path(control_dir).joinpath(self.secrets_filename).as_posix(),
        }
        buffers: Dict[str, dict] = {}
        dirty = set()
        # Every permission is checked before anything is written, so a refused secret never leaves half an update.
        self._require_write([f for f in self.schema if f.get('id') and f.get('id') in payload_dict
                             and not (f.get('secure', False) and payload_dict[f.get('id')] == MASKED_SECRET_SENTINEL)])

        def _get_buffer(target_scope: str) -> dict:
            if target_scope not in buffers:
                buffers[target_scope] = load_json_config(scope_paths[target_scope], {})
            return buffers[target_scope]

        writes_secret = any(f.get('secure', False) and f.get('id') in payload_dict
                            and payload_dict[f.get('id')] != MASKED_SECRET_SENTINEL for f in self.schema)
        # A rotation never re-encrypts a vault mid-write; plain configuration never waits for one.
        with (SECRET_VAULT_LOCK if writes_secret else contextlib.nullcontext()):
            for field in self.schema:
                k = field.get('id')
                if not k or k not in payload_dict:
                    continue
                val = payload_dict[k]
                scope = field.get('scope', 'workspace')
                if field.get('secure', False):
                    if val == MASKED_SECRET_SENTINEL:
                        continue
                    if val:
                        val = encrypt_secret(val)
                    sec_buf = _get_buffer('secure')
                    sec_buf.setdefault(self.ext_name, {})
                    if scope == 'repo' and repo:
                        sec_buf[self.ext_name].setdefault(repo, {})[k] = val
                    else:
                        sec_buf[self.ext_name][k] = val
                    dirty.add('secure')
                else:
                    target = _get_buffer(scope)
                    if scope == 'daemon':
                        if k in target and not isinstance(target[k], dict):
                            target[k] = val
                        else:
                            target.setdefault(self.ext_name, {})[k] = val
                    elif scope == 'repo':
                        if repo:
                            target.setdefault(repo, {}).setdefault(self.ext_name, {})[k] = val
                    else:
                        target.setdefault(self.ext_name, {})[k] = val
                    dirty.add(scope)

            # Each scope is its own file: a scope that raises (refused, held or any other error) stops the rest, and the ones before it stay queued.
            tickets, not_landed = [], None
            for s in sorted(dirty):
                try:
                    tickets.append(save_json_config(scope_paths[s], buffers[s], self.workspace_id))
                except Exception as exc:  # refused, held, or any other error: the scopes before it are still checked
                    not_landed = exc
                    break
        # Any scope saved (with or without a ticket: None can't tell unchanged from saved by the host's handler) is
        # checked at the barrier and announced. The error that stopped the loop (refused, held or other) is raised after
        # that, with a failure of the scopes before it as its cause (else its own), so a held write's answer still
        # reaches the caller.
        barrier_error = None
        if tickets:  # every scope saved before the loop stopped (or all of them) put an entry here, None included
            try:
                self._sync_vfs_barrier(seqs=tickets)
            except Exception as exc:
                if not_landed is None:
                    raise
                barrier_error = exc
                not_landed.earlier_writes = "failed" if isinstance(exc, VFSWriteNotLanded) else "unknown"  # for the HTTP answer
            finally:  # announced once the writes landed or failed, so listeners read what is on disk
                hooks.emit('config_mutated', workspace_id=self.workspace_id)
        if not_landed is not None:
            if barrier_error is not None:
                raise not_landed from barrier_error
            raise not_landed  # keeps its own cause

    def _sync_vfs_barrier(self, timeout=5.0, seqs=None):
        """Waits for this manager's writes; raises VFSWriteError if one failed (save_json_config already raised for a
        refused or held one)."""
        _vfs_sync_barrier(self.workspace_id, timeout=timeout, seqs=seqs)


def _holds_secret(field) -> bool:
    """True when a field is secure or holds a secure subfield (item_schema, fields, columns), at any depth. A nested
    schema that is not a list (a callable not yet materialized) counts as holding one: fail closed."""
    if not isinstance(field, dict):
        return False
    if field.get('secure', False):
        return True
    for key in ('item_schema', 'fields', 'columns'):
        nested = field.get(key)
        if nested is None:
            continue
        if not isinstance(nested, (list, tuple)) or any(_holds_secret(sub) for sub in nested):
            return True
    return False


class StoreManager:
    def __init__(self, workspace_id, ext_name="system"):
        self.workspace_id = workspace_id
        self.ext_name = ext_name

    def _resolve_store_path(self, filename):
        control_dir = get_tenant_control_dir(self.workspace_id)
        data_dir = Path(control_dir).joinpath("data", self.ext_name)
        target_path = data_dir.joinpath(filename)
        if not target_path.exists():
            legacy_candidates = [
                Path(control_dir).joinpath("data", filename),
                Path(control_dir).joinpath(filename),
                Path(control_dir).joinpath("ext", self.ext_name, "data", filename),
                Path(control_dir).joinpath("ext", self.ext_name, filename),
            ]
            for cand in legacy_candidates:
                if cand.exists() and cand.is_file():
                    try:
                        os.makedirs(data_dir.as_posix(), exist_ok=True)
                        shutil.move(cand.as_posix(), target_path.as_posix())
                        break
                    except Exception:
                        return cand.as_posix()
        os.makedirs(data_dir.as_posix(), exist_ok=True)
        return target_path.as_posix()

    def get(self, filename, key, default=None):
        filepath = self._resolve_store_path(filename)
        data = load_json_config(filepath, {})
        return data.get(key, default)

    def set(self, filename, key, value):
        filepath = self._resolve_store_path(filename)
        data = load_json_config(filepath, {})
        data[key] = value
        save_json_config(filepath, data, self.workspace_id)
