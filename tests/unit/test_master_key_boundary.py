"""Layers 2 and 3 of 'What machines may do' in the kernel: the master key never appears in a schema, reading never
creates or writes anything, only a person reveals or rotates the key, rotation never strands a secret, and machines
never write configuration or secrets. See the Origins and Authority mental model.
"""
import json
from pathlib import Path

from cryptography.fernet import Fernet
from flask import Flask

import akasa.auth as akasa_auth
import akasa.extension as akasa_extension
from akasa.auth import encrypt_secret, get_master_key
from akasa.context import execution_frame
from akasa.extension import get_registered_capabilities
from akasa.hooks import hooks
from akasa.settings import SettingsManager, get_registered_settings_schemas
from akasa.state import get_daemon_host_config_path, save_json_config

from tests.unit.authority_support import MACHINE_ORIGINS, AuthoritySandbox, kernel_name

DEMO_SCHEMA = [
    {"id": "plain_value", "type": "text", "scope": "workspace", "default": ""},
    {"id": "daemon_value", "type": "text", "scope": "daemon", "default": ""},
    {"id": "repo_value", "type": "text", "scope": "repo", "default": ""},
    {"id": "secret_value", "type": "password", "scope": "workspace", "secure": True, "default": ""},
]


class TestMasterKeyBoundary(AuthoritySandbox):

    def _secrets_path(self, control_dir=None):
        return Path(control_dir or self.control_dir) / "secrets.json"

    def _add_second_workspace(self):
        beta_ctrl = self.root_path / "beta" / ".akasa"
        beta_ctrl.mkdir(parents=True)
        (beta_ctrl / "config.json").write_text(json.dumps({"workspace_root": (self.root_path / "beta").as_posix()}))
        (self.control_dir / "workspaces.json").write_text(json.dumps({"workspaces": {
            "default": {"config_path": "config.json"},
            "beta": {"config_path": (beta_ctrl / "config.json").as_posix()},
        }}))
        return beta_ctrl

    def test_security_schema_carries_no_key_material(self):
        """Fails today: the master key is the security schema field's default."""
        key = get_master_key().decode().strip()
        schema = get_registered_settings_schemas(self.workspace_id).get("security")
        self.assertNotIn(key, json.dumps(schema, default=str))
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            values = SettingsManager("security", self.workspace_id).get_all()
        self.assertNotIn(key, json.dumps(values, default=str))

    def test_reading_schemas_creates_no_key(self):
        """Fails today: materializing the security schema calls get_master_key(), which creates one."""
        self.assertEqual(self.key_files(), [])
        schemas = get_registered_settings_schemas(self.workspace_id)
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            for ext_name in schemas:
                SettingsManager(ext_name, self.workspace_id).get_all(mask_secrets=True)
        self.flush()
        self.assertEqual(self.key_files(), [], "Reading schemas and settings must create no key.")

    def test_reading_a_secure_field_writes_nothing(self):
        """Fails today: get() encrypts a plaintext value it finds and saves the file, creating a key to do it."""
        secrets_path = self._secrets_path()
        secrets_path.write_text(json.dumps({"authority_probe": {"secret_value": "planted-plaintext"}}))
        before = secrets_path.read_bytes()
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            SettingsManager("authority_probe", self.workspace_id, schema=DEMO_SCHEMA).get("secret_value")
        self.flush()
        self.assertEqual(secrets_path.read_bytes(), before, "Reading must not rewrite secrets.json.")
        self.assertEqual(self.key_files(), [], "Reading must create no key.")

    def test_describe_master_key_reports_without_creating(self):
        """Fails today: nothing can describe the key (describe_master_key doesn't exist)."""
        describe = kernel_name(akasa_auth, "describe_master_key")
        self.assertIsNotNone(describe, "akasa.auth has no 'describe_master_key' yet.")
        empty = describe()
        self.assertFalse(empty["exists"])
        self.assertEqual(self.key_files(), [], "Describing must create no key.")
        key = get_master_key().decode().strip()
        info = describe()
        self.assertTrue(info["exists"])
        self.assertEqual(Path(info["path"]).resolve(), self.key_path.resolve())
        self.assertTrue(info["fingerprint"])
        self.assertNotIn(info["fingerprint"], key)
        self.assertNotIn(key, json.dumps(info))

    def test_key_actions_refuse_non_human_origins(self):
        """Fails today: rotate_master_key rotates under any origin (and reveal_master_key doesn't exist)."""
        key = self.key_path
        get_master_key()
        before = key.read_bytes()
        rotated_under = []
        for origin in (*MACHINE_ORIGINS, "system", None):
            frame = execution_frame(workspace_id=self.workspace_id, origin=origin) if origin else None
            try:
                if frame:
                    with frame:
                        akasa_auth.rotate_master_key(Fernet.generate_key().decode())
                else:
                    akasa_auth.rotate_master_key(Fernet.generate_key().decode())
            except PermissionError:
                pass
            if key.read_bytes() != before:
                rotated_under.append(origin or "no frame")
                key.write_bytes(before)
        self.assertEqual(rotated_under, [], "Only a person may rotate the master key.")
        reveal = kernel_name(akasa_auth, "reveal_master_key")
        self.assertIsNotNone(reveal, "akasa.auth has no 'reveal_master_key' yet.")
        for origin in (*MACHINE_ORIGINS, "system"):
            with execution_frame(workspace_id=self.workspace_id, origin=origin):
                with self.assertRaises(PermissionError, msg=origin):
                    reveal()
        with self.assertRaises(PermissionError, msg="no frame"):
            reveal()

    def test_saving_security_settings_never_rotates(self):
        """Fails today: the security_settings_updated hook rotates the key from a settings save."""
        get_master_key()
        before = self.key_path.read_bytes()
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            SettingsManager("security", self.workspace_id).update({"master_fernet_key": Fernet.generate_key().decode()})
            hooks.emit("security_settings_updated", workspace_id=self.workspace_id)
        self.flush()
        self.assertEqual(self.key_path.read_bytes(), before, "Saving settings must never rotate the key.")
        host = Path(get_daemon_host_config_path())
        self.assertNotIn("master_fernet_key", host.read_text() if host.exists() else "")

    def test_rotation_writes_nothing_when_a_secret_cannot_be_decrypted(self):
        """Fails today: rotation replaces the key and leaves the undecryptable value stranded."""
        get_master_key()
        stranger = Fernet(Fernet.generate_key())
        secrets_path = self._secrets_path()
        secrets_path.write_text(json.dumps({"authority_probe": {
            "good": encrypt_secret("readable"),
            "bad": "v1:" + stranger.encrypt(b"unreadable").decode(),
        }}))
        key_before, secrets_before = self.key_path.read_bytes(), secrets_path.read_bytes()
        raised = None
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            try:
                akasa_auth.rotate_master_key(Fernet.generate_key().decode())
            except Exception as exc:  # noqa: BLE001
                raised = exc
        self.flush()
        self.assertEqual(self.key_path.read_bytes(), key_before, "The key was replaced although a secret couldn't be decrypted.")
        self.assertEqual(secrets_path.read_bytes(), secrets_before)
        self.assertIsNotNone(raised, "Rotation must say why it refused.")

    def test_rotation_reencrypts_every_workspace_and_keeps_no_old_key(self):
        """Fails today: rotate_master_key() requires a key, so a person can't ask it to generate one."""
        beta_ctrl = self._add_second_workspace()
        get_master_key()
        old_key = self.key_path.read_bytes().strip()
        for ctrl, value in ((self.control_dir, "alpha-secret"), (beta_ctrl, "beta-secret")):
            self._secrets_path(ctrl).write_text(json.dumps({"authority_probe": {"secret_value": encrypt_secret(value)}}))
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            akasa_auth.rotate_master_key()
        self.flush()
        new_key = self.key_path.read_bytes().strip()
        self.assertNotEqual(new_key, old_key, "A rotation with no key given must generate one.")
        for ctrl, value in ((self.control_dir, "alpha-secret"), (beta_ctrl, "beta-secret")):
            stored = json.loads(self._secrets_path(ctrl).read_text())["authority_probe"]["secret_value"]
            self.assertEqual(Fernet(new_key).decrypt(stored[3:].encode()).decode(), value)
        self.assertEqual(self.key_files(), ["home/.akasa/master_key.txt"], "No copy of the old key may remain.")

    def test_key_routes_are_human_only_and_not_cached(self):
        """Fails today: there are no reveal or rotate routes."""
        caps = get_registered_capabilities()
        predicate = kernel_name(akasa_extension, "is_machine_callable")
        for cap_id in ("security.key.reveal", "security.key.rotate"):
            self.assertIn(cap_id, caps, f"{cap_id} is not registered.")
            self.assertEqual(caps[cap_id].get("methods"), ["POST"], cap_id)
            self.assertIsNotNone(predicate, "akasa.extension has no 'is_machine_callable' yet.")
            self.assertFalse(predicate(cap_id, "POST"), cap_id)
        key = get_master_key().decode().strip()
        app = Flask(__name__)
        app.register_blueprint(akasa_auth.security_bp.bp)
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):  # what the host's token gate opens
            response = app.test_client().post(f"/api/{self.workspace_id}/security/key/reveal")
        self.assertEqual(response.status_code, 200)
        self.assertIn("no-store", response.headers.get("Cache-Control", ""))
        self.assertEqual(response.get_json().get("value"), key)

    def test_machine_origin_configuration_and_secret_writes_are_refused(self):
        """Fails today: any origin writes settings, secrets and configuration files."""
        settings = SettingsManager("authority_probe", self.workspace_id, schema=DEMO_SCHEMA)
        config_files = {
            "host.json": Path(get_daemon_host_config_path()),
            "config.json": self.control_dir / "config.json",
            "workspaces.json": self.control_dir / "workspaces.json",
            "workspace.settings.json": self.control_dir / "workspace.settings.json",
            "repo.settings.json": self.control_dir / "repo.settings.json",
            "secrets.json": self._secrets_path(),
        }

        def _attempts(tag):
            yield "set plain", lambda: settings.set("plain_value", tag)
            yield "set daemon", lambda: settings.set("daemon_value", tag)
            yield "set repo", lambda: settings.set("repo_value", tag, repo="alpha")
            yield "set secret", lambda: settings.set("secret_value", tag)
            yield "update", lambda: settings.update({"plain_value": tag, "secret_value": tag})
            for name, path in config_files.items():
                yield f"save {name}", (lambda p=path: save_json_config(p.as_posix(), {"written_by": tag}, self.workspace_id))

        allowed = []
        for origin in (*MACHINE_ORIGINS, None):
            snapshot = {n: (p.read_bytes() if p.exists() else None) for n, p in config_files.items()}
            for label, attempt in _attempts(f"machine-{origin}"):
                try:
                    if origin:
                        with execution_frame(workspace_id=self.workspace_id, origin=origin):
                            attempt()
                    else:
                        attempt()
                    allowed.append(f"{origin or 'no frame'}: {label}")
                except PermissionError:
                    pass
            self.flush()
            changed = [n for n, p in config_files.items() if (p.read_bytes() if p.exists() else None) != snapshot[n]]
            if changed:
                allowed.append(f"{origin or 'no frame'} changed {changed}")
                for n, p in config_files.items():
                    if snapshot[n] is None:
                        p.unlink(missing_ok=True)
                    else:
                        p.write_bytes(snapshot[n])
        self.assertEqual(allowed, [], "Machines (and calls with no origin) must not write configuration or secrets.")

        for origin in ("ui", "cli"):
            with execution_frame(workspace_id=self.workspace_id, origin=origin):
                settings.set("plain_value", f"by-{origin}")
                settings.set("secret_value", f"secret-by-{origin}")
            self.flush()
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                self.assertEqual(settings.get("plain_value"), f"by-{origin}")
                self.assertEqual(settings.get("secret_value"), f"secret-by-{origin}")

        # 'system' (insetu's own upkeep) may write configuration, but storing a secret needs a person.
        with execution_frame(workspace_id=self.workspace_id, origin="system"):
            settings.set("plain_value", "by-system")
            with self.assertRaises(PermissionError):
                settings.set("secret_value", "secret-by-system")
        self.flush()
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            self.assertEqual(settings.get("plain_value"), "by-system")
            self.assertEqual(settings.get("secret_value"), "secret-by-cli")
