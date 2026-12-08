import os
import hmac
import json
import hashlib
import shutil
import socket
import secrets
import threading
from pathlib import Path
from cryptography.fernet import Fernet, InvalidToken
from flask import Blueprint, request, jsonify
import akasa.context as _akasa_context
from akasa.context import (
    get_daemon_cwd,
    get_control_dir_name,
    atomic_write_bytes,
    require_human_origin,
)
from akasa.auth import credentials as _credentials
from akasa.auth.peer import classify_peer, is_loopback_origin
from akasa.hooks import hooks
from akasa.state import (
    load_config,
    save_json_config,
    get_all_workspace_ids,
    get_tenant_control_dir,
    resolve_global_key_path as _resolve_global_key_path,
)
from akasa.vfs import sync_vfs_barrier

auth_bp = Blueprint('auth', __name__)
_PREVIOUS_KEY_NAME = "master_key.previous.txt"
# Rotation and every secret write in akasa hold this lock, so a rotation never re-encrypts a vault that is changing.
SECRET_VAULT_LOCK = threading.RLock()
def _key_in(path: Path) -> bytes:
    """The key stored in path, stripped, or b'' when the file is missing, blank or unreadable."""
    try:
        return path.read_bytes().strip() if path.exists() else b""
    except OSError:
        return b""


def _active_master_key_path() -> Path:
    """The file the active key lives in: a legacy workspace-local key when one exists, else the global key."""
    control_dir_name = get_control_dir_name()
    local_key_path = Path(get_daemon_cwd()).joinpath(control_dir_name, "master_key.txt")
    if _key_in(local_key_path):
        return local_key_path
    return _resolve_global_key_path(control_dir_name)


def _read_master_key_if_present() -> bytes:
    """The active key, or b'' when none exists. Never creates one: keys are made on the first secret a person stores."""
    return _key_in(_active_master_key_path())


def describe_master_key() -> dict:
    """Where the master key lives and its fingerprint, computed without creating or revealing anything."""
    path = _active_master_key_path()
    key = _read_master_key_if_present()
    return {
        "exists": bool(key),
        "path": path.as_posix(),
        "fingerprint": hashlib.sha256(key).hexdigest()[:16] if key else "",
    }


def reveal_master_key() -> str:
    """Returns the master key for a person to copy (human origins only; never for a machine or for 'system')."""
    require_human_origin("reveal the master encryption key")
    key = _read_master_key_if_present()
    if not key:
        raise FileNotFoundError("No master key exists yet: one is made when the first secret is stored.")
    try:
        return key.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("The master key file is not text; it may be damaged.") from None


def get_master_key():
    """The active key, creating or moving the key file if needed, under SECRET_VAULT_LOCK so a rotation never races it."""
    with SECRET_VAULT_LOCK:
        control_dir_name = get_control_dir_name()
        global_key_path = _resolve_global_key_path(control_dir_name)
        local_key_path = Path(get_daemon_cwd()).joinpath(control_dir_name, "master_key.txt")

        # Safe Migration: If a legacy local key exists...
        if _key_in(local_key_path):
            # If no global key exists yet, elevate this local key to be the global key
            if not global_key_path.exists():
                global_key_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.move(local_key_path.as_posix(), global_key_path.as_posix())
                return global_key_path.read_bytes()
            else:
                # A global key already exists. This local key is different.
                # We MUST keep using the local one here so we don't brick this specific workspace's secrets.
                return local_key_path.read_bytes()
        # Standard Global Key Generation/Loading (Atomic write with 0o600 permissions)
        if not _key_in(global_key_path):
            key = Fernet.generate_key()
            atomic_write_bytes(global_key_path.as_posix(), key, mode=0o600)
            return key

        return global_key_path.read_bytes()


def _get_fallback_master_keys() -> list:
    """Returns a deduplicated list of candidate Fernet keys across active and default control directories."""
    control_dir_name = get_control_dir_name()
    candidate_dirs = [control_dir_name]
    if ".akasa" not in candidate_dirs:
        candidate_dirs.append(".akasa")
    candidates = []
    seen = set()
    search_bases = [Path(get_daemon_cwd()), Path.home()]
    try:
        for ws_id in get_all_workspace_ids():
            ctrl = Path(get_tenant_control_dir(ws_id))
            if ctrl.parent not in search_bases:
                search_bases.append(ctrl.parent)
    except Exception:
        pass

    paths = [base.joinpath(c_dir, "master_key.txt") for c_dir in candidate_dirs for base in search_bases]
    # A rotation interrupted between writing the new key and the last vault leaves the previous key beside it.
    global_key = _resolve_global_key_path(control_dir_name)
    paths += [global_key, *_previous_key_files()]
    for p in paths:
        k = _key_in(p)
        if k and k not in seen:
            seen.add(k)
            candidates.append(k)
    return candidates


def _previous_key_files() -> list:
    """The keys an unfinished rotation kept (master_key.previous*.txt beside the global and the active key)."""
    dirs = dict.fromkeys([_resolve_global_key_path(get_control_dir_name()).parent, _active_master_key_path().parent])
    return sorted(p for d in dirs if d.exists() for p in d.glob("master_key.previous*.txt"))

def ensure_master_key_on_disk() -> bytes:
    """Synchronously guarantees the Fernet master key exists on disk."""
    return get_master_key()

def encrypt_secret(val: str) -> str:
    if not val: return val
    f = Fernet(get_master_key())
    return "v1:" + f.encrypt(val.encode('utf-8')).decode('utf-8')
def decrypt_secret(val: str) -> str:
    if not val or not val.startswith("v1:"):
        return val
    token_bytes = val[3:].encode('utf-8')
    primary_key = _read_master_key_if_present()
    try:
        if not primary_key:
            raise InvalidToken()  # no main key: the keys a rotation kept may still read it
        return Fernet(primary_key).decrypt(token_bytes).decode('utf-8')
    except (InvalidToken, ValueError) as primary_err:
        for alt_key in _get_fallback_master_keys():
            if alt_key == primary_key:
                continue
            try:
                return Fernet(alt_key).decrypt(token_bytes).decode('utf-8')
            except Exception:
                continue
        reason = ("master_key.txt is missing" if not primary_key else "master_key.txt key mismatch (InvalidToken)"
                  if isinstance(primary_err, InvalidToken) else f"corrupt secret payload ({primary_err})")
        print(f"⚠️ [Security] Failed to decrypt secret in secrets.json: {reason}.")
        return ""
class MasterKeyRotationError(RuntimeError):
    """Rotation refused (nothing written), or stopped with the previous key kept so no secret is stranded."""


def _new_key_bytes(new_key) -> bytes:
    if new_key is None:
        return Fernet.generate_key()
    if isinstance(new_key, str):
        new_key = new_key.encode("utf-8")
    if not isinstance(new_key, bytes):
        raise TypeError("The new master key must be text or bytes.")
    key = new_key.strip()
    if not key:
        raise ValueError("The new master key is blank; give a key, or none to generate one.")
    Fernet(key)  # raises ValueError on a malformed key, before anything is touched
    return key


def rotate_master_key(new_key=None) -> dict:
    """Replaces the master key and re-encrypts every workspace's secrets.json (human origins only).

    Every vault is read from disk and re-encrypted in memory first; if any can't be read or any value can't be
    decrypted with a known key, nothing is written. Then each key a vault may still need (the current one, and any
    an unfinished rotation kept) stays on disk until every vault is written and read back under the new key.
    With no key given, a new one is generated.
    """
    require_human_origin("rotate the master encryption key")
    new_key_bytes = _new_key_bytes(new_key)
    new_fernet = Fernet(new_key_bytes)
    with SECRET_VAULT_LOCK:
        old_key = _read_master_key_if_present()
        if old_key == new_key_bytes and not _previous_key_files():  # kept keys mean an unfinished rotation: finish it
            return {"rotated": False, "fingerprint": describe_master_key()["fingerprint"], "workspaces": 0}
        candidate_fernets = []
        for k in dict.fromkeys(k for k in [old_key, *_get_fallback_master_keys()] if k):
            try:
                candidate_fernets.append(Fernet(k))
            except Exception:
                continue
        failures = []

        def _reencrypt(obj, ws_id):
            if isinstance(obj, dict):
                return {k: _reencrypt(v, ws_id) for k, v in obj.items()}
            if isinstance(obj, list):
                return [_reencrypt(v, ws_id) for v in obj]
            if isinstance(obj, str) and obj.startswith("v1:"):
                for f in candidate_fernets:
                    try:
                        return "v1:" + new_fernet.encrypt(f.decrypt(obj[3:].encode("utf-8"))).decode("utf-8")
                    except Exception:
                        continue
                failures.append(ws_id)
            return obj

        planned = []
        for ws_id in get_all_workspace_ids():
            try:
                sync_vfs_barrier(ws_id)  # queued secret writes reach disk before the vault is read
            except (TimeoutError, RuntimeError) as exc:
                raise MasterKeyRotationError(f"Rotation refused, nothing written: workspace {ws_id}'s writes didn't settle ({exc}).") from exc
            secrets_path = Path(get_tenant_control_dir(ws_id)).joinpath("secrets.json")
            if not secrets_path.exists():
                continue
            try:
                data = json.loads(secrets_path.read_text(encoding="utf-8") or "{}")
            except (OSError, ValueError):
                failures.append(ws_id)
                continue
            if data:
                planned.append((ws_id, secrets_path, _reencrypt(data, ws_id)))
        if failures:
            raise MasterKeyRotationError(
                f"Rotation refused, nothing written: workspace(s) {sorted(set(failures))} hold a vault that can't be "
                "read or a secret that can't be decrypted with any known key."
            )
        key_path = _active_master_key_path()
        if old_key:  # kept beside any key an unfinished rotation left, never over it
            previous_path = key_path.with_name(_PREVIOUS_KEY_NAME)
            if _key_in(previous_path) not in (b"", old_key):
                previous_path = key_path.with_name(f"master_key.previous.{hashlib.sha256(old_key).hexdigest()[:16]}.txt")
            atomic_write_bytes(previous_path.as_posix(), old_key, mode=0o600)
        atomic_write_bytes(key_path.as_posix(), new_key_bytes, mode=0o600)
        stranded = []
        for ws_id, secrets_path, rotated in planned:
            save_json_config(secrets_path.as_posix(), rotated, workspace_id=ws_id)
            try:
                sync_vfs_barrier(ws_id)
            except (TimeoutError, RuntimeError):
                pass  # the read-back below decides
            if not _vault_matches(secrets_path, rotated):
                stranded.append(ws_id)
        if stranded:
            raise MasterKeyRotationError(
                f"Rotation stopped: the vault of workspace(s) {sorted(stranded)} was not written. The previous key is "
                "kept beside the new one, so every secret still decrypts; rotate again to finish."
            )
        for kept in _previous_key_files():
            kept.unlink(missing_ok=True)
        return {"rotated": True, "fingerprint": describe_master_key()["fingerprint"], "workspaces": len(planned)}


def _vault_matches(secrets_path: Path, expected: dict) -> bool:
    """True when the vault on disk is exactly what rotation wrote (the vfs queue reports no write failures)."""
    try:
        return json.loads(secrets_path.read_text(encoding="utf-8")) == expected
    except (OSError, ValueError):
        return False


security_bp = None


def get_security_blueprint():
    """Returns the core security AkasaExtension blueprint bound by Ring 4 extension initialization."""
    return security_bp
_BOOT_TOKEN_LOCK = threading.Lock()


def get_boot_token() -> str:
    """
    The token the gate accepts. An explicit AKASA_BOOT_TOKEN wins; otherwise the durable session
    token in <daemon cwd>/<control dir>/auth/ (created on first use), so devices stay signed in across
    restarts and a recovery server reading the same file accepts them too. Resolved lazily, never at
    import, so importing akasa writes nothing. Exported to the environment so os.execv() reboots and
    Werkzeug reloads keep it; execute_binary strips it from child processes.
    """
    token = os.environ.get("AKASA_BOOT_TOKEN")
    if token:
        return token
    with _BOOT_TOKEN_LOCK:
        token = os.environ.get("AKASA_BOOT_TOKEN")
        if token:
            return token
        control_dir = Path(get_daemon_cwd()).joinpath(get_control_dir_name())
        try:
            token = _credentials.load_or_create_token(control_dir)
            for problem in _credentials.permission_problems(control_dir):
                print(f"⚠️ [Auth] {problem}")
        except OSError as e:
            # Read-only or missing control dir: fall back to a per-process token rather than fail open.
            print(f"⚠️ [Auth] Could not persist the session token ({e}); using a per-process token.")
            token = secrets.token_hex(_credentials.TOKEN_BYTES)
        os.environ["AKASA_BOOT_TOKEN"] = token
        return token


def __getattr__(name):
    # Backwards compatibility: `from akasa.auth import BOOT_TOKEN` resolves the token on access.
    if name == "BOOT_TOKEN":
        return get_boot_token()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
@auth_bp.route('/auth/bootstrap', methods=['POST'])
def bootstrap():
    """Unauthenticated token exchange gate supporting absolute dynamic fallback routing."""
    data = request.json or {}

    # Single source of truth for request origin (fail-closed proxy detection, rightmost-hop client IP)
    peer = classify_peer(request.remote_addr, request.headers)
    # --- ROUTE A: LOCALHOST BYPASS ---
    # Only an unproxied request from this machine naming a loopback Host is auto-authenticated.
    # Any forwarding header disqualifies the request, so proxies can never inherit localhost trust.
    if peer.is_direct_loopback:
        # Check for cross-origin browser requests (Localhost Drive-By CSRF prevention).
        # Only loopback origins qualify; remote origins must authenticate through Route B or C.
        origin = request.headers.get('Origin', '')
        referer = request.headers.get('Referer', '')
        if origin and not is_loopback_origin(origin):
            return jsonify({"error": "Forbidden: Cross-origin request blocked"}), 403
        if referer and not is_loopback_origin(referer):
            return jsonify({"error": "Forbidden: Cross-origin request blocked"}), 403

        return jsonify({
            "status": "authenticated", 
            "token": get_boot_token(), 
            "method": "localhost"
        })
    cfg = load_config()
    # --- ROUTE B: INVERSION OF CONTROL (Zero-Knowledge Identity Protocols) ---
    # Providers receive the classified peer; client_ip is the trusted (rightmost-hop) address,
    # or '' when a proxied request carried no usable forwarding address.
    auth_res = hooks.emit_first(
        'execute_identity_handshake',
        request=request,
        peer=peer,
        client_ip=peer.client_ip,
        config=cfg,
        predicate=lambda r: isinstance(r, dict) and r.get("status") == "authenticated"
    )
    if auth_res:
        return jsonify({
            "status": "authenticated", 
            "token": get_boot_token(), 
            "method": auth_res.get("method", "hook"),
            "user": auth_res.get("user")
        })
    # --- ROUTE C: PERSISTENT CONFIG TOKEN CHECK ---
    client_token = data.get("token")
    system_token = cfg.get("auth_token")

    if system_token and client_token and hmac.compare_digest(str(client_token), str(system_token)):
        return jsonify({
            "status": "authenticated", 
            "token": get_boot_token(), 
            "method": "static_config"
        })

    return jsonify({
        "status": "challenge", 
        "message": "Authentication required."
    }), 401