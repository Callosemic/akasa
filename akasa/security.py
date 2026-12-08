"""The core 'security' extension: the settings hub shows where the master key lives and its fingerprint, and offers two
human-only actions, copy and rotate. The key itself never appears in a schema or a settings reply."""
import akasa.auth as akasa_auth
from akasa.extension import AkasaExtension


def _security_settings_schema(workspace_id=None):
    """The security hub: where the master key lives and its fingerprint, and two human-only actions. Never the key."""
    info = akasa_auth.describe_master_key()
    where = (
        f"Stored at {info['path']} (fingerprint {info['fingerprint']})."
        if info["exists"] else
        f"No key yet: one is made at {info['path']} when the first secret is stored."
    )
    return [
        {
            "id": "reveal_master_key",
            "label": "Master encryption key",
            "button_label": "Copy key",
            "type": "action",
            "scope": "daemon",
            "endpoint": "security/key/reveal",
            "reveal": True,
            "description": (
                "This global key encrypts every workspace's secrets.json. " + where +
                " If you move a workspace to another machine, copy this key there too. Copying puts it on your "
                "clipboard; it is never shown."
            ),
        },
        {
            "id": "rotate_master_key",
            "label": "Rotate master encryption key",
            "button_label": "Rotate key",
            "type": "action",
            "scope": "daemon",
            "endpoint": "security/key/rotate",
            "intent": "danger",
            "confirm": (
                "Replace the master encryption key and re-encrypt every workspace's secrets? Copies of the old "
                "key elsewhere will no longer decrypt them."
            ),
            "description": "Generates a new key and re-encrypts every stored secret. Nothing is written if any secret can't be decrypted.",
        },
    ]


akasa_auth.security_bp = AkasaExtension(
    'security',
    akasa_auth.__name__,
    title="Security & Encryption",
    description="Local encryption key management.",
    core=True,
    settings_schema=_security_settings_schema,
)


@akasa_auth.security_bp.route('key/reveal', methods=['POST'], audience="human", docstring="[sync] Returns the master encryption key for a person to copy. Human-only; never cached.")
def _reveal_master_key_route(ctx):
    try:
        value = akasa_auth.reveal_master_key()
    except FileNotFoundError as exc:
        return {"status": "error", "error": str(exc)}, 404, {"Cache-Control": "no-store"}
    except ValueError as exc:
        return {"status": "error", "error": str(exc)}, 409, {"Cache-Control": "no-store"}
    return {"status": "success", "value": value, "message": "Master key copied."}, 200, {"Cache-Control": "no-store"}


@akasa_auth.security_bp.route('key/rotate', methods=['POST'], audience="human", docstring="[sync] Replaces the master encryption key and re-encrypts every workspace's secrets. Human-only.")
def _rotate_master_key_route(ctx):
    try:
        result = akasa_auth.rotate_master_key()
    except akasa_auth.MasterKeyRotationError as exc:
        return {"status": "error", "error": str(exc)}, 409, {"Cache-Control": "no-store"}
    body = {"status": "success", "message": f"Master key rotated (fingerprint {result['fingerprint']}).", **result}
    return body, 200, {"Cache-Control": "no-store"}
