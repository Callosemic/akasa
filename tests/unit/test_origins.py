"""Layer 0 of 'What machines may do': every call carries an origin, inherited from its caller, never invented.

See the Origins and Authority mental model. Each test names, in its docstring, why it fails before Layer 0.
"""
import json
import threading
from unittest.mock import patch

import akasa
import akasa.context as akasa_context
from akasa.context import execution_frame, get_current_origin
from akasa.extension import AkasaExtension
from akasa.hooks import hooks
from akasa.settings import SettingsManager
from akasa.vfs import execute_vfs_save
from akasa.workers import (
    _execute_job,
    register_callback,
    run_parallel,
    start_dag_chain,
    submit_immediate_job,
    submit_job,
    submit_one_shot_job,
    wait_for_jobs,
)
from akasa.db import get_connection

from tests.unit.authority_support import HUMAN_ORIGINS, MACHINE_ORIGINS, AuthoritySandbox

DEMO_SCHEMA = [
    {"id": "plain_value", "type": "text", "scope": "workspace", "default": ""},
    {"id": "secret_value", "type": "password", "scope": "workspace", "secure": True, "default": ""},
]


class TestOrigins(AuthoritySandbox):

    def _human_only_route(self, name):
        """A route machines may not call: mcp_expose=False is the declaration that exists before the plan."""
        ext = AkasaExtension("authority_probe", __name__, core=True)
        ran = []

        @ext.route(name, methods=["POST"], mcp_expose=False)
        def _handler(ctx):
            ran.append(get_current_origin())
            return {"status": "ran"}

        return ext, ran

    def test_origin_classes(self):
        """Fails today: akasa has no origin classes, no 'system' and no 'external' or 'scheduled'."""
        origin_class = self.context_name("origin_class")
        for origin in HUMAN_ORIGINS:
            self.assertEqual(origin_class(origin), "human", origin)
        self.assertEqual(origin_class("system"), "system")
        for origin in MACHINE_ORIGINS:
            self.assertEqual(origin_class(origin), "machine", origin)
        self.assertEqual(origin_class(None), "machine", "A missing origin must count as machine.")

    def test_no_origin_is_invented(self):
        """Fails today: a frame opened with no caller takes an origin from its transport, and the default is 'cli'."""
        invented = {}
        for transport in ("CLI", "IPC", "WORKER", "HTTP"):
            with execution_frame(transport=transport):
                invented[transport] = get_current_origin()
        self.assertEqual(invented, {t: None for t in invented}, "A frame must never invent an origin from its transport.")
        with execution_frame(origin="mcp"):
            with execution_frame(transport="HTTP"):
                self.assertEqual(get_current_origin(), "mcp", "A nested frame inherits its caller's origin.")

    def test_jobs_and_hooks_keep_the_starters_origin(self):
        """Guards what works today: an immediate job and a background hook run under their starter's origin,
        and a forged '_origin' in a job's arguments is overwritten (may pass before the plan; stated as such)."""
        seen = {}
        register_callback("authority_probe", "origin_probe", lambda **kw: seen.setdefault("job", get_current_origin()))
        self.on_event("authority_probe_event", lambda **kw: seen.setdefault("hook", get_current_origin()))
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            jid = submit_immediate_job("authority_job_1", "authority_probe", "origin_probe",
                                       json.dumps({"_origin": "ui"}), workspace_id=self.workspace_id)
            hooks.emit_background("authority_probe_event", workspace_id=self.workspace_id)
        self.assertTrue(wait_for_jobs(self.workspace_id, job_id=jid, timeout=10))
        hooks.sync_event_bus_barrier(timeout=5)
        self.assertEqual(seen, {"job": "mcp", "hook": "mcp"})

    def test_queued_vfs_write_reaches_its_hooks_with_its_origin(self):
        """Fails today: the VFS commit thread emits vfs_mutated with no origin, so its hooks run as 'worker'."""
        seen = {}

        def _record(mutations=None, workspace_id=None, **kw):
            for m in mutations or []:
                seen[str(m.get("filepath"))] = get_current_origin()

        self.on_event("vfs_mutated", _record)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            execute_vfs_save(self.workspace_id, "vfs://alpha/from_mcp.txt", "m")
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            execute_vfs_save(self.workspace_id, "vfs://alpha/from_ui.txt", "u")
        self.flush()
        self.assertEqual(seen, {"vfs://alpha/from_mcp.txt": "mcp", "vfs://alpha/from_ui.txt": "ui"})

    def test_a_chain_keeps_its_starters_origin_to_the_end(self):
        """Found 12-07 by the secrets sweep: a chain's next step and its completion hook were dispatched after the
        finished step's frame had closed, so they ran with no origin."""
        seen = []
        done = threading.Event()
        register_callback("authority_probe", "chain_a", lambda **kw: seen.append(("a", get_current_origin())))
        register_callback("authority_probe", "chain_b", lambda **kw: seen.append(("b", get_current_origin())))
        self.on_event("authority_chain_done", lambda **kw: (seen.append(("done", get_current_origin())), done.set()))
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            start_dag_chain([{"ext_name": "authority_probe", "worker_name": "chain_a"},
                             {"ext_name": "authority_probe", "worker_name": "chain_b"}],
                            self.workspace_id, on_complete_hook="authority_chain_done")
        self.assertTrue(done.wait(10), f"The chain didn't finish: {seen!r}")
        hooks.sync_event_bus_barrier(timeout=5)
        self.assertEqual(seen, [("a", "mcp"), ("b", "mcp"), ("done", "mcp")])

    def test_threads_akasa_starts_keep_the_origin(self):
        """The I/O executor (which already copied the context before the plan), the event bus's background pool and
        the VFS commit thread, together, as the plan's table lists them (Carbon's blind review: only run_parallel was
        exercised here)."""
        seen = {}
        self.on_event("authority_bg_probe", lambda **kw: seen.setdefault("event bus", get_current_origin()))
        self.on_event("vfs_mutated", lambda **kw: seen.setdefault("vfs commit thread", get_current_origin()))
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            origins = run_parallel(lambda _item: get_current_origin(), [1, 2, 3, 4, 5, 6])
            hooks.emit_background("authority_bg_probe", workspace_id=self.workspace_id)
            execute_vfs_save(self.workspace_id, "vfs://alpha/thread_probe.txt", "t")
        self.flush()
        hooks.sync_event_bus_barrier(timeout=5)
        seen["I/O executor"] = origins[0] if set(origins) == {"mcp"} else sorted(set(map(str, origins)))
        self.assertEqual(seen, {"I/O executor": "mcp", "event bus": "mcp", "vfs commit thread": "mcp"})

    def test_missing_origin_fails_closed(self):
        """Fails today: with no origin and test mode off, a human-only route runs and configuration and secrets are written."""
        ext, ran = self._human_only_route("fails_closed")
        settings = SettingsManager("authority_probe", self.workspace_id, schema=DEMO_SCHEMA)
        reports = []
        real_emit = hooks.emit_background

        def _capture(event_name, *args, **kwargs):
            if event_name == "system_error":
                reports.append(kwargs)
            return real_emit(event_name, *args, **kwargs)

        with patch.object(akasa_context, "is_test_mode", return_value=False), \
                patch.object(hooks, "emit_background", side_effect=_capture):
            outcomes = {}
            for label, call in (
                ("human-only route", lambda: ext.get_context(self.workspace_id).call("authority_probe.fails_closed", _method="POST")),
                ("configuration write", lambda: settings.set("plain_value", "x")),
                ("secret write", lambda: settings.set("secret_value", "s3cret")),
            ):
                for _ in range(2):  # the same call site twice: one report, not two
                    try:
                        call()
                        outcomes[label] = "allowed"
                    except PermissionError:
                        outcomes[label] = "refused"
        self.flush()
        self.assertEqual(ran, [], "The human-only handler must not run without an origin.")
        self.assertEqual(outcomes, {k: "refused" for k in outcomes})
        origin_reports = [r for r in reports if r.get("source") == "Origins"]
        self.assertEqual(len(origin_reports), 3, f"One report per call site, got {origin_reports!r}")
        self.assertTrue(all("test_origins.py" in str(r.get("message", "")) for r in origin_reports))

    def test_missing_origin_raises_under_test_mode(self):
        """Fails today: nothing raises when a call has no origin."""
        ext, ran = self._human_only_route("raises_in_tests")
        settings = SettingsManager("authority_probe", self.workspace_id, schema=DEMO_SCHEMA)
        errors = {}
        for label, call in (
            ("human-only route", lambda: ext.get_context(self.workspace_id).call("authority_probe.raises_in_tests", _method="POST")),
            ("configuration write", lambda: settings.set("plain_value", "x")),
            ("secret write", lambda: settings.set("secret_value", "s3cret")),
        ):
            try:
                call()
                errors[label] = None
            except Exception as exc:  # noqa: BLE001 - the type is what is checked
                errors[label] = exc
        self.flush()
        for label, exc in errors.items():
            self.assertIsNotNone(exc, f"{label}: no error raised for a call with no origin")
            self.assertEqual(type(exc).__name__, "MissingOriginError", label)
            self.assertIsInstance(exc, PermissionError, label)
            self.assertIn("origin", str(exc).lower(), label)
            self.assertIn("test_origins.py", str(exc), f"{label}: the error must name the call site")

    def test_boot_writes_carry_system(self):
        """Fails today: akasa.boot() emits system_boot with no origin. A boot hook's configuration write lands
        (Carbon's blind review: the test only checked the origin, not a write)."""
        seen = []
        real_emit = hooks.emit
        settings = SettingsManager("authority_probe", self.workspace_id, schema=DEMO_SCHEMA)

        def _capture(event_name, *args, **kwargs):
            if event_name == "system_boot":
                seen.append(get_current_origin())
                settings.set("plain_value", "written at boot")
                return []
            return real_emit(event_name, *args, **kwargs)

        with patch.object(hooks, "emit", side_effect=_capture):
            akasa.boot()
        self.flush()
        self.assertEqual(seen, ["system"])
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            self.assertEqual(settings.get("plain_value"), "written at boot")

    def test_a_forged_origin_never_survives(self):
        """Fails today: from no frame, a caller-supplied '_origin: ui' is kept and the job runs as a person."""
        seen = []
        register_callback("authority_probe", "forged_probe", lambda **kw: seen.append(get_current_origin()))
        raised = None
        try:
            jid = submit_immediate_job("authority_forged_1", "authority_probe", "forged_probe",
                                       json.dumps({"_origin": "ui"}), workspace_id=self.workspace_id)
        except Exception as exc:  # noqa: BLE001
            raised = exc
        if raised is None:
            wait_for_jobs(self.workspace_id, job_id=jid, timeout=10)
            self.fail(f"A job submitted with no origin was accepted and ran as {seen!r}; a forged '_origin' survived.")
        self.assertEqual(type(raised).__name__, "MissingOriginError")

    def _stored_args(self, table, job_id):
        row = get_connection("workers", workspace_id=self.workspace_id).execute(
            f"SELECT args_json FROM {table} WHERE id=?", (job_id,)
        ).fetchone()
        self.assertIsNotNone(row, f"{job_id} was not stored")
        return row["args_json"]

    def test_deferred_work_runs_as_scheduled(self):
        """Fails today: a recurring or delayed job runs under its scheduler's origin, a person's included.
        Jobs run from their stored row, which is also what the metronome resumes after a restart."""
        ext, ran = self._human_only_route("deferred_target")
        settings = SettingsManager("authority_probe", self.workspace_id, schema=DEMO_SCHEMA)
        results = []

        def _deferred(**kw):
            outcome = {"origin": get_current_origin()}
            for label, call in (
                ("configuration", lambda: settings.set("plain_value", "from a timer")),
                ("human-only", lambda: ext.get_context(self.workspace_id).call("authority_probe.deferred_target", _method="POST")),
            ):
                try:
                    call()
                    outcome[label] = "allowed"
                except PermissionError:
                    outcome[label] = "refused"
            results.append(outcome)

        register_callback("authority_probe", "deferred_probe", _deferred)
        runs = []
        for scheduler in ("ui", "mcp"):
            with execution_frame(workspace_id=self.workspace_id, origin=scheduler):
                submit_job(f"recurring_{scheduler}", "authority_probe", "deferred_probe", 60000, "{}", workspace_id=self.workspace_id)
                submit_one_shot_job(f"delayed_{scheduler}", "authority_probe", "deferred_probe", 60000, "{}", workspace_id=self.workspace_id)
            runs += [(f"recurring_{scheduler}", 60000), (f"delayed_{scheduler}", 0)]
        for job_id, interval in runs:
            _execute_job(job_id, "authority_probe", "deferred_probe", interval, 0, self._stored_args("jobs", job_id),
                         fallback_ws=self.workspace_id)
        self.flush()
        expected = {"origin": "scheduled", "configuration": "refused", "human-only": "refused"}
        self.assertEqual(results, [expected] * len(runs))

    def test_coalescing_keeps_origin_classes_apart(self):
        """Fails today: a machine request for a job a person has running joins it instead of starting its own."""
        release = threading.Event()
        started = threading.Event()

        def _blocking(**kw):
            started.set()
            release.wait(10)

        register_callback("authority_probe", "coalesce_probe", _blocking)
        try:
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                first = submit_immediate_job("coalesce_person", "authority_probe", "coalesce_probe", "{}",
                                             workspace_id=self.workspace_id, coalesce=True)
            self.assertTrue(started.wait(10))
            with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
                second = submit_immediate_job("coalesce_machine", "authority_probe", "coalesce_probe", "{}",
                                              workspace_id=self.workspace_id, coalesce=True)
        finally:
            release.set()
        wait_for_jobs(self.workspace_id, timeout=10)
        self.assertNotEqual(first, second, "A machine request must not join a person's running job.")
