"""The blind reviews of 'What machines may do' Phase 1: each test pins one finding, and fails on the reviewed
snapshot for the reason its docstring gives. See the Origins and Authority mental model.
"""
import json
import tempfile
import threading
import importlib.util
import os
import akasa.templates as akasa_templates
from typing import TypedDict
from pathlib import Path
from unittest.mock import patch

from cryptography.fernet import Fernet
from flask import Flask

import akasa.auth as akasa_auth
import akasa.context as akasa_context
import akasa.extension as akasa_extension
import akasa.http_answers as akasa_http_answers
import akasa.settings as akasa_settings
import akasa.state as akasa_state
import akasa.vfs as akasa_vfs
import akasa.vfs_tickets as akasa_vfs_tickets
from akasa.auth import decrypt_secret
from akasa.context import (
    ExecutionFrame,
    MissingOriginError,
    execution_frame,
    get_current_baggage,
    get_current_origin,
    require_origin,
    require_origin_permission,
    start_thread,
)
from akasa.extension import AkasaExtension
from akasa.hooks import hooks
from akasa.settings import MASKED_SECRET_SENTINEL, SettingsManager
from akasa.state import save_json_config
from akasa.vfs import execute_vfs_save
from akasa.workers import _execute_immediate_job, register_callback, submit_immediate_job, submit_job, wait_for_jobs

from tests.unit.authority_support import AuthoritySandbox

REPEATER_SCHEMA = [
    {"id": "endpoints", "type": "repeater", "scope": "workspace", "default": [],
     "item_schema": [{"id": "url", "type": "text"}, {"id": "api_key", "type": "password", "secure": True}]},
    {"id": "secret_value", "type": "password", "scope": "workspace", "secure": True, "default": ""},
    {"id": "plain_value", "type": "text", "scope": "workspace", "default": ""},
]


class TestLayerOneReviewFixes(AuthoritySandbox):

    def _ext(self):
        return AkasaExtension("authority_probe", __name__, core=True)

    def test_unmapped_methods_and_head_never_reach_a_human_only_route(self):
        """Neon high, low 1 and 2: an unmapped method counts as 'machine', so Flask's automatic HEAD on a human-only
        GET route runs the handler for a machine; a lowercase method or a missing spec passes too."""
        ext = self._ext()
        ran = []

        @ext.route("private_view", methods=["GET"], audience="human")
        def _view(ctx):
            ran.append(get_current_origin())
            return {"status": "ran"}

        app = Flask(__name__)
        app.testing = True
        app.register_blueprint(ext.bp)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            response = app.test_client().head(f"/api/{self.workspace_id}/authority_probe/private_view")
        self.assertEqual(response.status_code, 403)
        self.assertEqual(ran, [], "HEAD is GET without a body: a machine may not run a human-only GET handler.")

        spec = akasa_extension._CAPABILITY_REGISTRY["authority_probe.private_view"]
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            for method in ("get", "HEAD", "OPTIONS"):
                with self.assertRaises(PermissionError, msg=method):
                    akasa_extension._require_audience(spec, method)
            with self.assertRaises(PermissionError, msg="no spec"):
                akasa_extension._require_audience({}, "GET")
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            akasa_extension._require_audience(spec, "head")

    def test_audience_declarations_that_do_not_match_raise(self):
        """Neon medium and high: a lowercase key, a key for a method the route doesn't serve, and audience='' all
        quietly become 'machine'."""
        ext = self._ext()

        @ext.route("lower", methods=["POST"], audience={"post": "human"})
        def _lower(ctx):
            return {}

        self.assertFalse(akasa_extension.is_machine_callable("authority_probe.lower", "POST"),
                         "A lowercase method key still declares that method.")
        for audience in ({"PUT": "human"}, "", {"GET": "machine", "PATCH": "human"}):
            with self.assertRaises(ValueError, msg=repr(audience)):
                @ext.route(f"bad_{len(str(audience))}", methods=["GET"], audience=audience)
                def _bad(ctx):
                    return {}

    def test_ctx_call_runs_the_method_it_checked(self):
        """All five reviews: a call with no _method reached its handler with ctx.method 'CALL', so dual-method
        handlers guessed from the payload whether to write. An unknown _method was ignored (Neon low 2, high)."""
        ext = self._ext()
        seen = []

        @ext.route("profiles", methods=["GET"], audience="machine")
        def _read(ctx):
            seen.append(("GET handler", ctx.method))
            return {}

        @ext.route("profiles", methods=["POST"], audience="human")
        def _save(ctx):
            seen.append(("POST handler", ctx.method))
            return {}

        ctx = ext.get_context(self.workspace_id)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            ctx.call("authority_probe.profiles", _method="GET", endpoints=["x"])
            with self.assertRaises(PermissionError):
                ctx.call("authority_probe.profiles", _method="POST", endpoints=["x"])
            with self.assertRaises(ValueError):
                ctx.call("authority_probe.profiles", _method="DELETE")
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            ctx.call("authority_probe.profiles", endpoints=["x"])
        self.assertEqual(seen, [("GET handler", "GET"), ("POST handler", "POST")],
                         "A handler sees the method that was checked, never 'CALL'.")

    def test_http_entry_invents_no_origin(self):
        """All but Neon low 2: with no frame the wrapper invents 'ui' (a person), and it turns a MissingOriginError
        into a 403, hiding the missing origin from tests."""
        ext = self._ext()
        ran = []

        @ext.route("approve", methods=["POST"], audience="human")
        def _approve(ctx):
            ran.append(get_current_origin())
            return {"status": "ran"}

        app = Flask(__name__)
        app.testing = True
        app.register_blueprint(ext.bp)
        with self.assertRaises(MissingOriginError):
            app.test_client().post(f"/api/{self.workspace_id}/authority_probe/approve")
        self.assertEqual(ran, [])
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            response = app.test_client().post(f"/api/{self.workspace_id}/authority_probe/approve")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(ran, ["ui"])


class TestLayerZeroReviewFixes(AuthoritySandbox):

    def test_queued_writes_keep_their_baggage(self):
        """Neon high: the vfs queue stamps the writer's origin but drops its baggage (session, turn)."""
        seen = {}

        def _record(mutations=None, **kw):
            for m in mutations or []:
                seen[str(m.get("filepath"))] = (get_current_origin(), get_current_baggage().get("session_id"))

        self.on_event("vfs_mutated", _record)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp", baggage={"session_id": "s1"}):
            execute_vfs_save(self.workspace_id, "vfs://alpha/one.txt", "1")
        with execution_frame(workspace_id=self.workspace_id, origin="mcp", baggage={"session_id": "s2"}):
            execute_vfs_save(self.workspace_id, "vfs://alpha/two.txt", "2")
        self.flush()
        hooks.sync_event_bus_barrier(timeout=5)
        self.assertEqual(seen, {"vfs://alpha/one.txt": ("mcp", "s1"), "vfs://alpha/two.txt": ("mcp", "s2")})

    def test_mutations_reach_listeners_in_the_order_they_were_made(self):
        """Neon medium, high, Carbon: grouping a batch by origin sends save, delete, save of one file to the
        listeners as save, save, delete, from separate pool threads."""
        order = []
        lock = threading.Lock()

        def _record(mutations=None, **kw):
            with lock:
                order.extend(get_current_origin() for _m in mutations or [])

        self.on_event("vfs_mutated", _record)
        real = akasa_vfs._execute_single_vfs_op
        gate = threading.Event()
        holding = threading.Event()

        def _hold_on_gate(workspace_id, action, filepath, *args, **kwargs):
            if str(filepath).endswith("gate.txt"):
                holding.set()
                gate.wait(10)
            return real(workspace_id, action, filepath, *args, **kwargs)

        with patch.object(akasa_vfs, "_execute_single_vfs_op", side_effect=_hold_on_gate):
            # The commit thread is held on gate.txt, so the next three writes are drained into one batch.
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                execute_vfs_save(self.workspace_id, "vfs://alpha/gate.txt", "g")
            self.assertTrue(holding.wait(10))
            with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
                execute_vfs_save(self.workspace_id, "vfs://alpha/order.txt", "a")
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                execute_vfs_save(self.workspace_id, "vfs://alpha/order.txt", "", {"action": "delete"})
            with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
                execute_vfs_save(self.workspace_id, "vfs://alpha/order.txt", "b")
            gate.set()
            self.flush()
            hooks.sync_event_bus_barrier(timeout=5)
        self.assertEqual(order, ["ui", "mcp", "ui", "mcp"])

    def test_public_never_coalesces_with_other_machines(self):
        """Carbon: 'public' and 'mcp' are both the machine class, so a read-only public request joins a writing job."""
        release = threading.Event()
        started = threading.Event()
        register_callback("authority_probe", "coalesce_public", lambda **kw: (started.set(), release.wait(10)))
        try:
            with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
                first = submit_immediate_job("coalesce_mcp", "authority_probe", "coalesce_public", "{}",
                                             workspace_id=self.workspace_id, coalesce=True)
            self.assertTrue(started.wait(10))
            with execution_frame(workspace_id=self.workspace_id, origin="public"):
                second = submit_immediate_job("coalesce_pub", "authority_probe", "coalesce_public", "{}",
                                              workspace_id=self.workspace_id, coalesce=True)
        finally:
            release.set()
        wait_for_jobs(self.workspace_id, timeout=10)
        self.assertNotEqual(first, second)

    def test_job_arguments_must_be_an_object(self):
        """All but Neon low 1: a JSON list or null as args_json skips the origin check, and coalescing crashes."""
        register_callback("authority_probe", "args_probe", lambda **kw: None)
        for args in ("[]", "null", "3"):
            with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
                with self.assertRaises(ValueError, msg=args):
                    submit_immediate_job(f"args_{len(args)}", "authority_probe", "args_probe", args,
                                         workspace_id=self.workspace_id, coalesce=True)
                with self.assertRaises(ValueError, msg=args):
                    submit_job(f"args_r_{len(args)}", "authority_probe", "args_probe", 60000, args,
                               workspace_id=self.workspace_id)

    def test_an_older_job_row_with_no_origin_runs_as_scheduled(self):
        """Neon high, Carbon: a row stored before origins has none, so its run (and a chain step it starts) has
        no origin."""
        seen = []
        register_callback("authority_probe", "legacy_probe", lambda **kw: seen.append(get_current_origin()))
        _execute_immediate_job("legacy_row", "authority_probe", "legacy_probe", json.dumps({"x": 1}), self.workspace_id)
        self.assertEqual(seen, ["scheduled"])

    def test_pass_through_files_match_by_path_not_suffix(self):
        """All but Neon low 2: a host file named my_threading.py is skipped as if it were the stdlib's threading.py."""
        with tempfile.TemporaryDirectory() as tmp:
            module_path = Path(tmp) / "my_threading.py"
            module_path.write_text("from akasa.context import require_origin\n\ndef call():\n    return require_origin('probe')\n")
            spec = importlib.util.spec_from_file_location("my_threading_probe", module_path)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            with self.assertRaises(MissingOriginError) as raised:
                module.call()
        self.assertIn("my_threading.py", str(raised.exception))

    def test_a_blank_origin_is_a_missing_origin(self):
        """Neon high: ExecutionFrame(origin=' ') keeps the blank string, which skips the missing-origin check."""
        self.assertIsNone(ExecutionFrame(origin="  ").origin)
        with execution_frame(workspace_id=self.workspace_id, origin=" "):
            with self.assertRaises(MissingOriginError):
                require_origin("probe")

    def test_a_configuration_refusal_names_who_may(self):
        """Neon low 1, 2 and high: every refusal says 'needs a person', but 'system' may write configuration."""
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            with self.assertRaises(PermissionError) as config_refusal:
                require_origin_permission("write_configuration", "change x")
            with self.assertRaises(PermissionError) as secret_refusal:
                require_origin_permission("write_secret", "store y")
        self.assertIn("a person or the host's own upkeep", str(config_refusal.exception))
        self.assertIn("needs a person", str(secret_refusal.exception))

    def test_reset_restores_the_configuration_file_names(self):
        """Neon low 2, Carbon: names a test registers stay registered after reset()."""
        akasa_state.register_configuration_files("probe.settings.json")
        probe = self.control_dir / "probe.settings.json"
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            with self.assertRaises(PermissionError, msg="registered: configuration"):
                save_json_config(probe.as_posix(), {"a": 1}, self.workspace_id)
        akasa_state.reset()
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            save_json_config(probe.as_posix(), {"a": 1}, self.workspace_id)

    def test_start_thread_and_start_timer_carry_the_context_and_pass_arguments_through(self):
        """All five: start_thread swallows a target's own 'name' and 'daemon' keyword arguments, and there is no
        timer helper, so timers copy the context by hand. start_thread had no test."""
        got = []
        done = threading.Event()

        def _target(value, name=None, daemon=None):
            got.append((get_current_origin(), get_current_baggage().get("session_id"), value, name, daemon))
            done.set()

        with execution_frame(workspace_id=self.workspace_id, origin="mcp", baggage={"session_id": "s"}):
            thread = start_thread(_target, args=("v",), kwargs={"name": "target-name", "daemon": "target-daemon"})
        thread.join(5)
        self.assertEqual(got, [("mcp", "s", "v", "target-name", "target-daemon")])

        start_timer = getattr(akasa_context, "start_timer", None)
        self.assertIsNotNone(start_timer, "akasa.context has no start_timer.")
        fired = threading.Event()
        seen = []
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            start_timer(0.01, lambda: (seen.append(get_current_origin()), fired.set()))
        self.assertTrue(fired.wait(5))
        self.assertEqual(seen, ["ui"])


class TestConfigurationGateReviewFixes(AuthoritySandbox):

    def test_an_extensions_own_config_json_is_not_configuration(self):
        """All five: the gate matches the file name, so a machine can't write an extension's data/<ext>/config.json."""
        store = self.control_dir / "data" / "authority_probe" / "config.json"
        store.parent.mkdir(parents=True)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            save_json_config(store.as_posix(), {"cursor": 1}, self.workspace_id)
        self.flush()
        self.assertEqual(json.loads(store.read_text()), {"cursor": 1})

    def test_configuration_paths_are_gated_whatever_their_case_and_however_they_are_written(self):
        """All five: the name check is case-sensitive (Secrets.JSON passes on macOS and Windows), and a direct
        vfs write to a control-dir file skips the gate, which sits in save_json_config only."""
        for name in ("Secrets.JSON", "CONFIG.json"):
            with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
                with self.assertRaises(PermissionError, msg=name):
                    save_json_config((self.control_dir / name).as_posix(), {"x": 1}, self.workspace_id)
        target = (self.control_dir / "config.json").as_posix()
        before = (self.control_dir / "config.json").read_text()
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            with self.assertRaises(PermissionError):
                execute_vfs_save(self.workspace_id, target, "{}", {"is_absolute_artifact": True})
            with self.assertRaises(PermissionError):
                execute_vfs_save(self.workspace_id, target, "", {"is_absolute_artifact": True, "action": "delete"})
        self.flush()
        self.assertEqual((self.control_dir / "config.json").read_text(), before)

    def test_a_repeater_with_secret_fields_needs_a_person(self):
        """Neon high (Carbon suspected): a repeater whose items carry a secure field counts as plain configuration,
        so 'system' writes plaintext keys into a configuration file."""
        settings = SettingsManager("authority_probe", self.workspace_id, schema=REPEATER_SCHEMA)
        with execution_frame(workspace_id=self.workspace_id, origin="system"):
            with self.assertRaises(PermissionError):
                settings.set("endpoints", [{"url": "u", "api_key": "plaintext"}])
            with self.assertRaises(PermissionError):
                settings.update({"endpoints": [{"url": "u", "api_key": "plaintext"}]})

    def test_set_and_update_treat_the_masked_placeholder_alike(self):
        """Neon medium, high, Carbon: update() skips the permission check for an unchanged masked secret, set()
        refuses it."""
        settings = SettingsManager("authority_probe", self.workspace_id, schema=REPEATER_SCHEMA)
        with execution_frame(workspace_id=self.workspace_id, origin="system"):
            settings.update({"secret_value": MASKED_SECRET_SENTINEL, "plain_value": "p"})
            settings.set("secret_value", MASKED_SECRET_SENTINEL)


class TestMasterKeyReviewFixes(AuthoritySandbox):

    def _secrets(self, control_dir=None):
        return Path(control_dir or self.control_dir) / "secrets.json"

    def _store(self, key, value, control_dir=None):
        token = "v1:" + Fernet(key).encrypt(value.encode()).decode()
        self._secrets(control_dir).write_text(json.dumps({"authority_probe": {"secret_value": token}}))

    def _read(self, key, control_dir=None):
        token = json.loads(self._secrets(control_dir).read_text())["authority_probe"]["secret_value"]
        return Fernet(key).decrypt(token[3:].encode()).decode()

    def _start_key(self):
        key = Fernet.generate_key()
        self.key_path.parent.mkdir(parents=True, exist_ok=True)
        self.key_path.write_bytes(key)
        return key

    def test_rotation_keeps_the_previous_key_when_a_vault_write_fails(self):
        """Neon medium, high, Carbon: rotation ignores the barrier's result and write failures, deletes the previous
        key and reports success, stranding the vault."""
        old = self._start_key()
        self._store(old, "alpha-secret")
        real = akasa_vfs._execute_single_vfs_op

        def _fail_on_secrets(workspace_id, action, filepath, *args, **kwargs):
            if str(filepath).endswith("secrets.json"):
                raise OSError("disk full")
            return real(workspace_id, action, filepath, *args, **kwargs)

        with patch.object(akasa_vfs, "_execute_single_vfs_op", side_effect=_fail_on_secrets):
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                with self.assertRaises(akasa_auth.MasterKeyRotationError):
                    akasa_auth.rotate_master_key()
        self.assertIn("home/.akasa/master_key.previous.txt", self.key_files(), "The previous key must survive.")
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            stored = json.loads(self._secrets().read_text())["authority_probe"]["secret_value"]
            self.assertEqual(decrypt_secret(stored), "alpha-secret")

    def test_rotation_keeps_the_previous_key_when_a_vault_write_is_refused(self):
        """Fails on the first write-tickets round (pc48 x4, x5): a refused vault write queues nothing and returns no
        ticket; the barrier ignores a missing ticket, so rotation deletes the previous key under a vault it never
        rewrote. (Round 2: the refusal now raises from save_json_config; rotation no longer reads vaults back.)"""
        old = self._start_key()
        self._store(old, "alpha-secret")
        real = akasa_state.execute_vfs_save

        def _refuse_secrets(workspace_id, filepath, *args, **kwargs):
            if str(filepath).endswith("secrets.json"):
                return {"status": "error", "message": "refused"}
            return real(workspace_id, filepath, *args, **kwargs)

        with patch.object(akasa_state, "execute_vfs_save", side_effect=_refuse_secrets):
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                with self.assertRaises(akasa_auth.MasterKeyRotationError):
                    akasa_auth.rotate_master_key()
        self.assertIn("home/.akasa/master_key.previous.txt", self.key_files(), "The previous key must survive.")
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            stored = json.loads(self._secrets().read_text())["authority_probe"]["secret_value"]
            self.assertEqual(decrypt_secret(stored), "alpha-secret")

    def test_a_failed_settings_write_raises_instead_of_reporting_success(self):
        """Fails on the first fix round (pc48 x7, x8): SettingsManager waits at the barrier without its tickets, so a
        settings write that failed on disk is reported as saved."""
        schema = [{"id": "colour", "type": "string"}]
        real = akasa_vfs.atomic_write_text

        def _fail_json(path, *args, **kwargs):
            if str(path).endswith(".json"):
                raise OSError("disk full")
            return real(path, *args, **kwargs)

        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_fail_json):
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                with self.assertRaises(akasa_vfs.VFSWriteError):
                    SettingsManager("probe", self.workspace_id, schema=schema).set("colour", "red")
                with self.assertRaises(akasa_vfs.VFSWriteError):
                    SettingsManager("probe", self.workspace_id, schema=schema).update({"colour": "blue"})

    def test_settings_announce_a_change_after_the_barrier_even_when_it_fails(self):
        """Fails on the second fix round (pc48 x10 to x12): set() announces config_mutated before its write is checked,
        while the failed write is still served, and a failed update() never announces, so caches keep stale values."""
        schema = [{"id": "colour", "type": "string"}]
        seen = []
        hooks.on('config_mutated')(lambda **kw: seen.append(akasa_vfs._VFS_PENDING_WRITES.copy()))
        real = akasa_vfs.atomic_write_text

        def _fail_json(path, *args, **kwargs):
            if str(path).endswith(".json"):
                raise OSError("disk full")
            return real(path, *args, **kwargs)

        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_fail_json):
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                for write in (lambda m: m.set("colour", "red"), lambda m: m.update({"colour": "blue"})):
                    with self.assertRaises(akasa_vfs.VFSWriteError):
                        write(SettingsManager("probe", self.workspace_id, schema=schema))
        self.assertEqual(len(seen), 2, "each failed write still announces a change, so caches re-read the disk")
        self.assertTrue(all(not pending for pending in seen), "announced after the failed write stopped being served")

    def test_a_refused_write_inside_a_route_is_403_and_a_held_one_202(self):
        """Fails on the second fix round: save_json_config now raises for a refused or held write, and the route
        wrapper only answers an authority refusal, so these escaped as 500."""
        ext = AkasaExtension("authority_probe", __name__, core=True)

        @ext.route("refused", methods=["POST"], audience="machine")
        def _refused(ctx):
            raise akasa_vfs_tickets.VFSWriteRefused({"status": "error", "message": "read-only"})

        @ext.route("held", methods=["POST"], audience="machine")
        def _held(ctx):
            raise akasa_vfs_tickets.VFSWriteHeld({"status": "pending_confirmation", "change_id": "c9"})

        app = Flask(__name__)
        app.testing = True
        app.register_blueprint(ext.bp)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            response = app.test_client().post(f"/api/{self.workspace_id}/authority_probe/refused")
            self.assertEqual(response.status_code, 403)
            response = app.test_client().post(f"/api/{self.workspace_id}/authority_probe/held")
            self.assertEqual(response.status_code, 202)
            self.assertEqual(response.get_json()["change_id"], "c9")

    def test_an_update_refused_part_way_still_checks_the_scopes_it_wrote(self):
        """Fails on the third fix round (pc48 x13 to x15): when a later scope is refused, update() announces and
        raises without waiting at the barrier for the scopes it already queued, so a failed earlier write goes
        unreported. (Changed in round 4b: the refusal is raised, with the earlier failure as its cause, so a held
        write's answer isn't lost; the 'nothing queued' case moved to the next test.)"""
        schema = [{"id": "a", "type": "string", "scope": "daemon"}, {"id": "b", "type": "string", "scope": "workspace"}]
        real_save = akasa_settings.save_json_config
        real_write = akasa_vfs.atomic_write_text
        seen = []

        @hooks.on('config_mutated')
        def _seen_partial_update(**kw):  # named: the registry keeps one handler per name
            seen.append(True)

        def _refuse_workspace(path, *args, **kwargs):
            if str(path).endswith("workspace.settings.json"):
                raise akasa_vfs_tickets.VFSWriteRefused({"status": "error", "message": "read-only"})
            return real_save(path, *args, **kwargs)

        def _fail_host(path, *args, **kwargs):
            if str(path).endswith("host.json"):
                raise OSError("disk full")
            return real_write(path, *args, **kwargs)

        with patch.object(akasa_settings, "save_json_config", side_effect=_refuse_workspace), \
                patch.object(akasa_vfs, "atomic_write_text", side_effect=_fail_host):
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                manager = SettingsManager("probe", self.workspace_id, schema=schema)
                with self.assertRaises(akasa_vfs_tickets.VFSWriteRefused) as caught:
                    manager.update({"a": "1", "b": "2"})
        self.assertIsInstance(caught.exception.__cause__, akasa_vfs.VFSWriteError, "the earlier write was checked")
        self.assertEqual(len(seen), 1, "the queued scope is announced once, after its write was checked")

    def test_an_update_refused_part_way_keeps_both_problems_and_announces_what_was_saved(self):
        """Fails on fix round 4 (fresh-agent checks): a failed earlier scope hid a held later one (the route answered
        500 and the change id was lost), and an earlier scope with no ticket was not announced, though no ticket can
        mean the host's handler saved it. (Replaces round 4's 'nothing to announce' case: None can't tell unchanged
        from handler-saved, so announcing on both is the safe side.)"""
        schema = [{"id": "a", "type": "string", "scope": "daemon"}, {"id": "b", "type": "string", "scope": "workspace"}]
        real_write = akasa_vfs.atomic_write_text
        seen = []

        @hooks.on('config_mutated')
        def _seen_kept_problems(**kw):  # named: the registry keeps one handler per name
            seen.append(True)

        def _hold_workspace(path, *args, **kwargs):
            if str(path).endswith("workspace.settings.json"):
                raise akasa_vfs_tickets.VFSWriteHeld({"status": "pending_confirmation", "change_id": "c7"})
            return real_save(path, *args, **kwargs)

        def _handler_saves_host(path, *args, **kwargs):
            if str(path).endswith("host.json"):
                return None  # the host's handler saw it through: no ticket
            return _hold_workspace(path, *args, **kwargs)

        def _fail_host(path, *args, **kwargs):
            if str(path).endswith("host.json"):
                raise OSError("disk full")
            return real_write(path, *args, **kwargs)

        real_save = akasa_settings.save_json_config
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            manager = SettingsManager("probe", self.workspace_id, schema=schema)
            with patch.object(akasa_settings, "save_json_config", side_effect=_hold_workspace), \
                    patch.object(akasa_vfs, "atomic_write_text", side_effect=_fail_host):
                with self.assertRaises(akasa_vfs_tickets.VFSWriteHeld) as caught:
                    manager.update({"a": "1", "b": "2"})
            self.assertEqual(caught.exception.body["change_id"], "c7")
            self.assertIsInstance(caught.exception.__cause__, akasa_vfs.VFSWriteError)
            self.assertEqual(caught.exception.earlier_writes, "failed")
            self.assertIn("also", akasa_http_answers.write_failure_answer(caught.exception)[0])
            seen.clear()
            with patch.object(akasa_settings, "save_json_config", side_effect=_handler_saves_host):
                with self.assertRaises(akasa_vfs_tickets.VFSWriteHeld):
                    manager.update({"a": "9", "b": "3"})
        self.assertEqual(len(seen), 1, "a scope saved without a ticket is announced")

    def test_an_update_stopped_by_any_error_still_checks_what_it_saved(self):
        """Fails on fix round 4 (pc48 x17): only a refused or held write stopped the scope loop cleanly; any other error
        (a value json can't serialise) skipped the barrier and the announcement for the scopes already queued."""
        schema = [{"id": "a", "type": "string", "scope": "daemon"}, {"id": "b", "type": "string", "scope": "workspace"}]
        real_save = akasa_settings.save_json_config
        seen = []

        @hooks.on('config_mutated')
        def _seen_any_error(**kw):  # named: the registry keeps one handler per name
            seen.append(True)

        def _break_workspace(path, *args, **kwargs):
            if str(path).endswith("workspace.settings.json"):
                raise TypeError("Object of type set is not JSON serializable")
            return real_save(path, *args, **kwargs)

        with patch.object(akasa_settings, "save_json_config", side_effect=_break_workspace):
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                with self.assertRaises(TypeError):
                    SettingsManager("probe", self.workspace_id, schema=schema).update({"a": "1", "b": "2"})
        self.assertEqual(len(seen), 1, "the scope saved before the error is announced")

    def test_an_update_stopped_by_an_error_keeps_its_cause(self):
        """Fails on fix round 5 (fresh-agent checks): raising the stopping error 'from' no barrier error erased its own
        cause, so the server log lost the root of an internal error."""
        schema = [{"id": "a", "type": "string", "scope": "daemon"}, {"id": "b", "type": "string", "scope": "workspace"}]
        real_save = akasa_settings.save_json_config

        def _break_workspace(path, *args, **kwargs):
            if str(path).endswith("workspace.settings.json"):
                try:
                    raise OSError("root cause: disk detail")
                except OSError as root:
                    raise RuntimeError("save failed") from root
            return real_save(path, *args, **kwargs)

        with patch.object(akasa_settings, "save_json_config", side_effect=_break_workspace):
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                with self.assertRaises(RuntimeError) as caught:
                    SettingsManager("probe", self.workspace_id, schema=schema).update({"a": "1", "b": "2"})
        self.assertIsInstance(caught.exception.__cause__, OSError)

    def test_rotating_after_an_interrupted_rotation_loses_no_key(self):
        """Neon high: with a previous key left by a crash and a vault still under it, the next rotation overwrites
        master_key.previous.txt before that vault is rewritten."""
        k0 = Fernet.generate_key()
        k1 = self._start_key()
        (self.key_path.parent / "master_key.previous.txt").write_bytes(k0)
        beta_ctrl = self.root_path / "beta" / ".akasa"
        beta_ctrl.mkdir(parents=True)
        (beta_ctrl / "config.json").write_text(json.dumps({"workspace_root": (self.root_path / "beta").as_posix()}))
        (self.control_dir / "workspaces.json").write_text(json.dumps({"workspaces": {
            "default": {"config_path": "config.json"}, "beta": {"config_path": (beta_ctrl / "config.json").as_posix()}}}))
        self._store(k1, "alpha-secret")
        self._store(k0, "beta-secret", beta_ctrl)
        seen_previous = []
        real_write = akasa_auth.atomic_write_bytes

        def _watch(path, data, *a, **kw):
            if str(path).endswith("master_key.previous.txt"):
                seen_previous.append(data)
            return real_write(path, data, *a, **kw)

        with patch.object(akasa_auth, "atomic_write_bytes", side_effect=_watch):
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                akasa_auth.rotate_master_key()
        self.assertNotIn(k1, seen_previous, "k0 was overwritten while beta's vault still needed it.")
        k2 = self.key_path.read_bytes().strip()
        self.assertEqual(self._read(k2), "alpha-secret")
        self.assertEqual(self._read(k2, beta_ctrl), "beta-secret")
        self.assertEqual(self.key_files(), ["home/.akasa/master_key.txt"])

    def test_rotation_refuses_blank_keys_and_corrupt_vaults_and_strips_given_keys(self):
        """All five: '' or whitespace generates a random key; bytes with a newline are written unstripped; a corrupt
        secrets.json is skipped and the key rotated anyway."""
        old = self._start_key()
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            for blank in ("", "   ", b"", b" \n"):
                with self.assertRaises(ValueError, msg=repr(blank)):
                    akasa_auth.rotate_master_key(blank)
            self.assertEqual(self.key_path.read_bytes().strip(), old)
            given = Fernet.generate_key()
            akasa_auth.rotate_master_key(given + b"\n")
            self.assertEqual(self.key_path.read_bytes(), given)
            self._secrets().write_text("{not json")
            with self.assertRaises(akasa_auth.MasterKeyRotationError):
                akasa_auth.rotate_master_key()
        self.assertEqual(self.key_path.read_bytes(), given)

    def test_concurrent_rotations_never_strand_a_secret(self):
        """All five: rotation takes no lock, so two at once interleave their key files and vault writes."""
        old = self._start_key()
        self._store(old, "alpha-secret")
        errors = []

        def _rotate():
            try:
                with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                    akasa_auth.rotate_master_key()
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=_rotate) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        self.assertEqual(errors, [])
        self.flush()
        self.assertEqual(self._read(self.key_path.read_bytes().strip()), "alpha-secret")
        self.assertEqual(self.key_files(), ["home/.akasa/master_key.txt"])

    def test_decryption_falls_back_when_the_main_key_is_missing(self):
        """Neon medium, high: decrypt_secret returns '' when master_key.txt is missing, without trying the previous key."""
        k0 = Fernet.generate_key()
        self.key_path.parent.mkdir(parents=True, exist_ok=True)
        (self.key_path.parent / "master_key.previous.txt").write_bytes(k0)
        token = "v1:" + Fernet(k0).encrypt(b"kept").decode()
        self.assertEqual(decrypt_secret(token), "kept")

    def test_a_blank_workspace_key_does_not_hide_the_global_key(self):
        """Neon medium, high: a whitespace-only workspace master_key.txt is chosen over a valid global key."""
        key = self._start_key()
        (self.control_dir / "master_key.txt").write_text("  \n")
        self.assertEqual(akasa_auth._read_master_key_if_present(), key)
        self.assertEqual(akasa_auth.get_master_key().strip(), key)

    def test_reveal_refuses_a_key_file_that_is_not_text(self):
        """Neon high: a key file with non-UTF-8 bytes raises UnicodeDecodeError (a 500)."""
        self.key_path.parent.mkdir(parents=True, exist_ok=True)
        self.key_path.write_bytes(b"\xff\xfe\x00bad")
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            with self.assertRaises(ValueError) as raised:
                akasa_auth.reveal_master_key()
        self.assertNotIsInstance(raised.exception, UnicodeDecodeError)

    def test_rotate_route_is_not_cached(self):
        """Neon medium, high: security/key/rotate has no Cache-Control: no-store (the plan asks for it on both)."""
        self._start_key()
        app = Flask(__name__)
        app.register_blueprint(akasa_auth.security_bp.bp)
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            response = app.test_client().post(f"/api/{self.workspace_id}/security/key/rotate")
        self.assertEqual(response.status_code, 200)
        self.assertIn("no-store", response.headers.get("Cache-Control", ""))


class TestFixReviewFindings(AuthoritySandbox):
    """The review of the fixes (Neon high, 12-08). Each fails on the first round of fixes for the reason given."""

    def test_a_refused_bulk_write_stages_nothing(self):
        """A machine bulk write whose second item is refused left the first item staged as a pending write that
        never commits, so reads saw a file that was never written."""
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            with self.assertRaises(PermissionError):
                akasa_vfs.execute_vfs_bulk(self.workspace_id, [
                    {"action": "save", "filepath": "vfs://alpha/phantom.txt", "content": "never written"},
                    {"action": "save", "filepath": (self.control_dir / "config.json").as_posix(), "content": "{}",
                     "is_absolute_artifact": True},
                ])
        self.flush()
        self.assertFalse((self.repo_dir / "phantom.txt").exists())
        self.assertNotIn((self.repo_dir / "phantom.txt").as_posix(), [Path(k).as_posix() for k in akasa_vfs._VFS_PENDING_WRITES])

    def test_moves_and_deletes_of_configuration_are_gated(self):
        """The first round tested only saves; a move checked protected targets before the gate. A volume mounted
        over the workspace root reaches the control directory by a vfs:// path."""
        akasa_vfs.mount_volume(self.workspace_id, "vfs", "rootvol", self.root_path.as_posix())
        config = "vfs://rootvol/.akasa/config.json"
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            with self.assertRaises(PermissionError):
                akasa_vfs.execute_vfs_delete(self.workspace_id, config)
            with self.assertRaises(PermissionError):
                akasa_vfs.execute_vfs_move(self.workspace_id, "vfs://alpha/x.json", config)
            with self.assertRaises(PermissionError):
                akasa_vfs.execute_vfs_move(self.workspace_id, config, "vfs://alpha/moved.json")
        self.assertTrue((self.control_dir / "config.json").exists())

    def test_a_link_to_a_secrets_file_is_gated(self):
        """The gate read the name of the path as given, so a link named note.txt pointing at secrets.json passed."""
        target = self.control_dir / "secrets.json"
        target.write_text("{}")
        link = self.root_path / "note.txt"
        link.symlink_to(target)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            with self.assertRaises(PermissionError):
                save_json_config(link.as_posix(), {"x": 1}, self.workspace_id)

    def test_the_gate_holds_when_workspaces_cannot_be_listed(self):
        """When listing workspaces failed, other workspaces' control directories silently dropped out of the gate."""
        other = self.root_path / "beta" / ".akasa"
        other.mkdir(parents=True)
        with patch.object(akasa_state, "get_all_workspace_ids", side_effect=RuntimeError("index unreadable")):
            with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
                with self.assertRaises(PermissionError):
                    save_json_config((other / "config.json").as_posix(), {"x": 1}, self.workspace_id)

    def test_secret_fields_are_found_at_any_depth_and_in_dynamic_schemas(self):
        """Only one level of item_schema was searched (not fields or columns), and a callable item_schema raised
        TypeError. A schema that can't be read now counts as holding a secret."""
        schema = [
            {"id": "nested", "type": "object", "scope": "workspace", "default": {},
             "fields": [{"id": "inner", "type": "repeater", "item_schema": [{"id": "token", "secure": True}]}]},
            {"id": "dynamic", "type": "repeater", "scope": "workspace", "default": [], "item_schema": lambda workspace_id=None: []},
        ]
        settings = SettingsManager("authority_probe", self.workspace_id, schema=schema)
        with execution_frame(workspace_id=self.workspace_id, origin="system"):
            for key, value in (("nested", {"inner": []}), ("dynamic", [])):
                with self.assertRaises(PermissionError, msg=key):
                    settings.set(key, value)

    def test_plain_settings_do_not_wait_for_a_rotation(self):
        """update() took the secret-vault lock for every write, so a configuration change waited on a rotation."""
        settings = SettingsManager("authority_probe", self.workspace_id, schema=REPEATER_SCHEMA)
        held, release, done = threading.Event(), threading.Event(), threading.Event()

        def _hold():
            with akasa_auth.SECRET_VAULT_LOCK:
                held.set()
                release.wait(10)

        threading.Thread(target=_hold, daemon=True).start()
        self.assertTrue(held.wait(5))

        def _update():
            with execution_frame(workspace_id=self.workspace_id, origin="system"):
                settings.update({"plain_value": "p"})
            done.set()

        threading.Thread(target=_update, daemon=True).start()
        finished = done.wait(3)
        release.set()
        self.assertTrue(finished, "A plain configuration write must not wait for the vault lock.")

    def test_rotation_reports_a_queue_that_does_not_settle(self):
        """A barrier timeout before the vaults were read escaped as a 500 instead of a refusal."""
        self._start_key()
        with patch.object(akasa_auth, "sync_vfs_barrier", side_effect=TimeoutError("queue stuck")):
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                with self.assertRaises(akasa_auth.MasterKeyRotationError):
                    akasa_auth.rotate_master_key()

    def _start_key(self):
        key = Fernet.generate_key()
        self.key_path.parent.mkdir(parents=True, exist_ok=True)
        self.key_path.write_bytes(key)
        return key

    def test_reveal_route_answers_409_for_a_damaged_key(self):
        """The 409 for a key file that is not text was not exercised over HTTP."""
        self.key_path.parent.mkdir(parents=True, exist_ok=True)
        self.key_path.write_bytes(b"\xff\xfe\x00bad")
        app = Flask(__name__)
        app.register_blueprint(akasa_auth.security_bp.bp)
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            response = app.test_client().post(f"/api/{self.workspace_id}/security/key/reveal")
        self.assertEqual(response.status_code, 409)
        self.assertIn("no-store", response.headers.get("Cache-Control", ""))

    def test_falsy_job_arguments_and_clashing_audience_keys_raise(self):
        """args_json=[] or 0 slipped through as {}; audience={'get': ..., 'GET': ...} let one key silently win."""
        register_callback("authority_probe", "falsy_probe", lambda **kw: None)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            for args in ([], 0, False):
                with self.assertRaises(ValueError, msg=repr(args)):
                    submit_immediate_job(f"falsy_{args!r}", "authority_probe", "falsy_probe", args, workspace_id=self.workspace_id)
        ext = AkasaExtension("authority_probe", __name__, core=True)
        with self.assertRaises(ValueError):
            @ext.route("clash", methods=["GET"], audience={"get": "human", "GET": "machine"})
            def _clash(ctx):
                return {}

    def test_a_blank_stored_origin_runs_as_scheduled(self):
        """A row whose _origin is whitespace ran with no origin (the frame strips it) instead of 'scheduled'."""
        seen = []
        register_callback("authority_probe", "blank_row_probe", lambda **kw: seen.append(get_current_origin()))
        _execute_immediate_job("blank_row", "authority_probe", "blank_row_probe", json.dumps({"_origin": "  "}), self.workspace_id)
        self.assertEqual(seen, ["scheduled"])


class TestCumulativeReviewFindings(AuthoritySandbox):
    """Carbon medium's review of the whole change (12-08). Each fails on the second round of fixes for the reason given."""

    def test_a_machine_call_with_arguments_takes_the_method_it_may_use(self):
        """On a capability whose GET is for machines and POST for people, a machine's call with arguments picked
        POST and was refused, so an MCP client could not pass a read's parameters."""
        ext = AkasaExtension("authority_probe", __name__, core=True)
        seen = []

        @ext.route("listing", methods=["GET"], audience="machine")
        def _read(ctx):
            seen.append(("read", ctx.method, dict(ctx.payload)))
            return {}

        @ext.route("listing", methods=["POST"], audience="human")
        def _write(ctx):
            seen.append(("write", ctx.method, dict(ctx.payload)))
            return {}

        ctx = ext.get_context(self.workspace_id)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            ctx.call("authority_probe.listing", page=2)
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            ctx.call("authority_probe.listing", page=3)
        self.assertEqual(seen, [("read", "GET", {"page": 2}), ("write", "POST", {"page": 3})])

    def test_key_files_and_the_auth_directory_are_secrets(self):
        """The gate knew configuration and secrets.json by name, but not a workspace master_key.txt, a kept previous
        key, the session token under auth/, or the control directory itself (a move or delete of it)."""
        akasa_vfs.mount_volume(self.workspace_id, "vfs", "rootvol", self.root_path.as_posix())
        (self.control_dir / "auth").mkdir(exist_ok=True)
        for rel in ("master_key.txt", "master_key.previous.abc.txt", "auth/session_token"):
            with self.subTest(path=rel):
                self.assertEqual(akasa_state.config_write_permission_for((self.control_dir / rel).as_posix()), "write_secret")
        self.assertEqual(akasa_state.config_write_permission_for(self.control_dir.as_posix()), "write_secret")
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            with self.assertRaises(PermissionError):
                akasa_vfs.execute_vfs_delete(self.workspace_id, "vfs://rootvol/.akasa")
            with self.assertRaises(PermissionError):
                akasa_vfs.execute_vfs_move(self.workspace_id, "vfs://rootvol/.akasa", "vfs://rootvol/moved")

    def test_rotating_again_to_the_same_key_finishes_an_interrupted_rotation(self):
        """After a rotation stopped with the new key written and a vault not yet rewritten, rotating again to the
        same key returned 'nothing to do', leaving the vault on the previous key for good."""
        k0 = Fernet.generate_key()
        k1 = Fernet.generate_key()
        self.key_path.parent.mkdir(parents=True, exist_ok=True)
        self.key_path.write_bytes(k1)
        (self.key_path.parent / "master_key.previous.txt").write_bytes(k0)
        token = "v1:" + Fernet(k0).encrypt(b"stranded").decode()
        (self.control_dir / "secrets.json").write_text(json.dumps({"authority_probe": {"secret_value": token}}))
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            result = akasa_auth.rotate_master_key(k1)
        self.assertTrue(result["rotated"])
        stored = json.loads((self.control_dir / "secrets.json").read_text())["authority_probe"]["secret_value"]
        self.assertEqual(Fernet(k1).decrypt(stored[3:].encode()), b"stranded")
        self.assertEqual(self.key_files(), ["home/.akasa/master_key.txt"])



class TestBlindWholeReviewFindings(AuthoritySandbox):
    """Carbon medium's blind review of the whole change (12-08). Each fails on the third round of fixes for the reason given."""

    def test_a_machine_cannot_send_a_write_through_a_read(self):
        """A machine's call with arguments on a capability whose POST is for people went to GET, so the write's
        fields were dropped without a word, and a handler that looked at the payload could still act on them."""
        class _Switch(TypedDict):
            target: str

        ext = AkasaExtension("authority_probe", __name__, core=True)
        seen = []

        @ext.route("switchable", methods=["GET", "POST"], audience={"GET": "machine", "POST": "human"},
                   request_schema={"POST": _Switch})
        def _handler(ctx):
            seen.append((ctx.method, dict(ctx.payload)))
            return {}

        ctx = ext.get_context(self.workspace_id)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            with self.assertRaises(PermissionError):
                ctx.call("authority_probe.switchable", target="other")
            ctx.call("authority_probe.switchable", page=2)
        self.assertEqual(seen, [("GET", {"page": 2})])

    def test_the_home_control_directory_and_all_of_auth_are_secrets(self):
        """The gate knew the daemon's and the workspaces' control directories, not the one in the home directory
        where the production master key lives; under auth/ it knew direct children only, not auth/ itself or
        anything deeper; and a host application had no way to name a secret file of its own."""
        akasa_state.register_secret_file_name("install.key")
        self.addCleanup(akasa_state._REGISTERED_SECRET_FILE_NAMES.discard, "install.key")
        global_dir = self.key_path.parent
        global_dir.mkdir(parents=True, exist_ok=True)
        for path in (global_dir / "master_key.txt", global_dir / "install.key", global_dir,
                     self.control_dir / "auth", self.control_dir / "auth" / "tokens" / "session"):
            with self.subTest(path=path):
                self.assertEqual(akasa_state.config_write_permission_for(path.as_posix()), "write_secret")
        self.assertEqual(akasa_state.config_write_permission_for((global_dir / "config.json").as_posix()),
                         "write_configuration")
        akasa_vfs.mount_volume(self.workspace_id, "vfs", "rootvol", self.root_path.as_posix())
        (self.control_dir / "auth").mkdir(exist_ok=True)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            with self.assertRaises(PermissionError):
                akasa_vfs.execute_vfs_delete(self.workspace_id, "vfs://rootvol/.akasa/auth")

    def test_each_method_keeps_its_own_path_parameters(self):
        """Routes sharing a capability id merged their path parameters, so a machine's GET was told it needed the
        human-only DELETE's parameter as well."""
        ext = AkasaExtension("authority_probe", __name__, core=True)

        @ext.route("items/<item_id>", methods=["DELETE"], audience="human")
        def _remove(ctx, item_id):
            return {}

        @ext.route("items/<group_id>", methods=["GET"], audience="machine")
        def _list(ctx, group_id):
            return {}

        spec = akasa_extension.get_registered_capabilities()["authority_probe.items"]
        self.assertEqual(spec["path_params_by_method"], {"DELETE": ["item_id"], "GET": ["group_id"]})


class TestSecondBlindWholeReviewFindings(AuthoritySandbox):
    """Carbon medium's second blind review of the whole change (12-08). Each fails on round 4 for the reason given."""

    def test_the_gate_keeps_a_custom_key_directory_when_workspaces_cannot_be_listed(self):
        """When the workspaces could not be listed, the gate fell back to the control directory's name alone and
        dropped a master key directory set through AKASA_MASTER_KEY_PATH under another name."""
        keys = self.root_path / "keys"
        keys.mkdir()
        with patch.dict(os.environ, {"AKASA_MASTER_KEY_PATH": (keys / "master_key.txt").as_posix()}), \
                patch.object(akasa_state, "get_all_workspace_ids", side_effect=OSError("unreadable")):
            self.assertEqual(akasa_state.config_write_permission_for((keys / "master_key.txt").as_posix()), "write_secret")

    def test_moves_and_bulk_writes_check_the_physical_path_for_protected_files(self):
        """Save and delete checked the resolved path against protected targets; move and bulk checked the virtual
        path only, so a volume mounted over the root reached a protected file under another name."""
        saved = set(akasa_vfs._PROTECTED_VFS_TARGETS)
        self.addCleanup(lambda: (akasa_vfs._PROTECTED_VFS_TARGETS.clear(), akasa_vfs._PROTECTED_VFS_TARGETS.update(saved)))
        akasa_vfs._PROTECTED_VFS_TARGETS.clear()
        akasa_vfs.register_protected_vfs_targets(("hostpkg", "launcher.py"))
        (self.root_path / "hostpkg").mkdir()
        (self.root_path / "hostpkg" / "launcher.py").write_text("x = 1\n", encoding="utf-8")
        akasa_vfs.mount_volume(self.workspace_id, "vfs", "rootvol", self.root_path.as_posix())
        akasa_vfs.mount_volume(self.workspace_id, "vfs", "pkgvol", (self.root_path / "hostpkg").as_posix())
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            _, moved = akasa_vfs.execute_vfs_move(self.workspace_id, "vfs://pkgvol/launcher.py", "vfs://rootvol/elsewhere.py")
            _, bulk = akasa_vfs.execute_vfs_bulk(self.workspace_id, [{"action": "save", "filepath": "vfs://pkgvol/launcher.py", "content": "y = 2\n"}])
        self.assertNotEqual(moved, 202)
        self.flush()
        self.assertEqual((self.root_path / "hostpkg" / "launcher.py").read_text(encoding="utf-8"), "x = 1\n")

    def test_a_failed_job_reports_its_error_as_the_host(self):
        """A failed job's system_error was emitted outside any frame, so it carried no origin and a listener that
        checked authority (or submitted work) failed."""
        seen = []
        reported = threading.Event()
        self.on_event("system_error", lambda **kw: (seen.append(get_current_origin()), reported.set()))

        def _boom(**kw):
            raise RuntimeError("boom")

        register_callback("authority_probe", "boom_probe", _boom)
        _execute_immediate_job("boom_row", "authority_probe", "boom_probe", json.dumps({"_origin": "mcp"}), self.workspace_id)
        self.assertTrue(reported.wait(5))
        self.assertEqual(seen, ["system"])

    def test_template_vocabulary_belongs_to_the_host(self):
        """akasa's Ring 0 template module carried a host's words (prompt macros, routine namespaces, wordcount tags)."""
        source = Path(akasa_templates.__file__).read_text(encoding="utf-8")
        for word in ("system_prompt", "wordcount_", "include_prompt", "UNTIL", "plan_uri", "nodes."):
            with self.subTest(word=word):
                self.assertFalse(word in source, f"{word!r} is in akasa/templates.py")
        saved = akasa_templates._snapshot_vocabulary()
        self.addCleanup(akasa_templates._restore_vocabulary, saved)
        akasa_templates._restore_vocabulary(akasa_templates._snapshot_vocabulary(empty=True))
        names = lambda text: [v["name"] for v in akasa_templates.extract_template_variables(text)]
        self.assertEqual(names("{{ topic }} {{ step_prompt }} {{ tag_x }}"), ["topic", "step_prompt", "tag_x"])
        akasa_templates.register_template_vocabulary(reserved_macros=["step_prompt"], reserved_prefixes=["tag_", "steps."],
                                                     passthrough_names=["HOLD"], passthrough_prefixes=["tag_"])
        self.assertEqual(names("{{ topic }} {{ step_prompt }} {{ tag_x }}"), ["topic"])
        out = akasa_templates.interpolate_template_variables("{{ HOLD }} {{ tag_x }} {{ a | steps.b | 'd' }} {{ c | steps.e }}",
                                                             {}, resolver=lambda tok: None)
        self.assertEqual(out, "{{ HOLD }} {{ tag_x }} d ")


class TestThirdBlindWholeReviewFindings(AuthoritySandbox):
    """Carbon medium's third blind review of the whole change (12-08). Each fails on round 5 for the reason given."""

    def test_a_directory_holding_a_control_directory_is_a_secret(self):
        """Deleting or moving a directory that contains a control directory took the vault with it, and the gate
        looked only at the path itself."""
        self.assertEqual(akasa_state.config_write_permission_for(self.root_path.as_posix()), "write_secret")
        beta = self.root_path / "beta"
        (beta / ".akasa").mkdir(parents=True)  # a workspace the index does not list
        self.assertEqual(akasa_state.config_write_permission_for(beta.as_posix()), "write_secret")
        self.assertIsNone(akasa_state.config_write_permission_for(self.repo_dir.as_posix()))
        akasa_vfs.mount_volume(self.workspace_id, "vfs", "parentvol", self.root_path.parent.as_posix())
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            with self.assertRaises(PermissionError):
                akasa_vfs.execute_vfs_delete(self.workspace_id, f"vfs://parentvol/{self.root_path.name}/beta")

    def test_each_method_keeps_its_own_request_schema(self):
        """Two routes sharing a capability id kept one request schema for every method, so a machine's GET took the
        human-only POST's schema: MCP listed it, and the write-field refusal let the write's fields through."""
        class _Write(TypedDict):
            target: str

        ext = AkasaExtension("authority_probe", __name__, core=True)
        seen = []

        @ext.route("split", methods=["POST"], audience="human", request_schema=_Write)
        def _write(ctx):
            return {}

        @ext.route("split", methods=["GET"], audience="machine")
        def _read(ctx):
            seen.append(dict(ctx.payload))
            return {}

        spec = akasa_extension.get_registered_capabilities()["authority_probe.split"]
        self.assertEqual(spec["request_schema_by_method"], {"POST": _Write, "GET": None})
        ctx = ext.get_context(self.workspace_id)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            with self.assertRaises(PermissionError):
                ctx.call("authority_probe.split", target="x")
        self.assertEqual(seen, [])


class TestFourthBlindWholeReviewFindings(AuthoritySandbox):
    """Carbon medium's fourth blind review of the whole change (12-08). Each fails on round 6 for the reason given."""

    def test_a_refusal_inside_a_handler_is_403_and_a_disk_error_is_not(self):
        """The HTTP wrapper turned an audience refusal into 403, but a refusal raised inside the handler (a settings
        or configuration write, a secret) escaped as a 500. A disk PermissionError is not an authority refusal."""
        ext = AkasaExtension("authority_probe", __name__, core=True)

        @ext.route("writes_config", methods=["POST"], audience="machine")
        def _writes(ctx):
            akasa_context.require_origin_permission("write_configuration", "change a setting")
            return {"status": "ran"}

        @ext.route("disk_error", methods=["POST"], audience="machine")
        def _disk(ctx):
            raise PermissionError(13, "Permission denied", "/root/locked")

        self.assertTrue(issubclass(akasa_context.AuthorityRefusal, PermissionError))
        self.assertFalse(issubclass(akasa_context.MissingOriginError, akasa_context.AuthorityRefusal))
        app = Flask(__name__)
        app.testing = True
        app.register_blueprint(ext.bp)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            response = app.test_client().post(f"/api/{self.workspace_id}/authority_probe/writes_config")
            self.assertEqual(response.status_code, 403)
            self.assertIn("change a setting", response.get_json()["error"])
            with self.assertRaises(PermissionError):
                app.test_client().post(f"/api/{self.workspace_id}/authority_probe/disk_error")

    def test_getting_the_master_key_holds_the_vault_lock(self):
        """get_master_key can create or move the key file; it did so without SECRET_VAULT_LOCK, so a first key
        could be made while a rotation was writing."""
        entered = []

        class _Recorder:
            def __enter__(self):
                entered.append(True)

            def __exit__(self, *exc):
                return False

        with patch.object(akasa_auth, "SECRET_VAULT_LOCK", _Recorder()):
            akasa_auth.get_master_key()
        self.assertEqual(entered, [True])
