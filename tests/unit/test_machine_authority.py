"""Layer 1 of 'What machines may do': each route declares per method whether machines may call it, and one check
where every call passes enforces it. See the Origins and Authority mental model.
"""
import json

import akasa.extension as akasa_extension
from akasa.context import execution_frame, get_current_origin
from akasa.extension import AkasaExtension, get_registered_capabilities
from akasa.workers import register_callback, submit_immediate_job, wait_for_jobs

from tests.unit.authority_support import HUMAN_ORIGINS, MACHINE_ORIGINS, AuthoritySandbox, kernel_name


class TestMachineAuthority(AuthoritySandbox):

    def _predicate(self):
        predicate = kernel_name(akasa_extension, "is_machine_callable")
        self.assertIsNotNone(predicate, "akasa.extension has no 'is_machine_callable' yet (Layer 1 of the plan).")
        return predicate

    def test_require_human_origin(self):
        """Fails today: akasa has no require_human_origin."""
        require_human_origin = self.context_name("require_human_origin")
        for origin in HUMAN_ORIGINS:
            with execution_frame(workspace_id=self.workspace_id, origin=origin):
                require_human_origin("test action")
        for origin in (*MACHINE_ORIGINS, "system"):
            with execution_frame(workspace_id=self.workspace_id, origin=origin):
                with self.assertRaises(PermissionError, msg=origin):
                    require_human_origin("test action")
        with self.assertRaises(PermissionError, msg="no frame"):
            require_human_origin("test action")

    def test_audience_is_per_method(self):
        """Fails today: a route can't declare an audience, and the registry merges mcp_expose across methods."""
        ext = AkasaExtension("authority_probe", __name__, core=True)
        try:
            @ext.route("profiles", methods=["GET"], audience="machine")
            def _read(ctx):
                return {"profiles": []}

            @ext.route("profiles", methods=["POST"], audience="human")
            def _save(ctx):
                return {"status": "saved"}
        except TypeError as exc:
            self.fail(f"Routes can't declare an audience yet: {exc}")
        predicate = self._predicate()
        self.assertTrue(predicate("authority_probe.profiles", "GET"))
        self.assertFalse(predicate("authority_probe.profiles", "POST"))

    def test_dispatch_refuses_human_only_methods_for_machines(self):
        """Fails today: ctx.call checks nothing, so a machine runs a route declared mcp_expose=False."""
        ext = AkasaExtension("authority_probe", __name__, core=True)
        ran = []

        @ext.route("approve", methods=["POST"], mcp_expose=False)
        def _approve(ctx):
            ran.append(get_current_origin())
            return {"status": "approved"}

        ctx = ext.get_context(self.workspace_id)
        outcomes = {}
        for origin in MACHINE_ORIGINS:
            with execution_frame(workspace_id=self.workspace_id, origin=origin):
                try:
                    ctx.call("authority_probe.approve", _method="POST")
                    outcomes[origin] = "ran"
                except PermissionError:
                    outcomes[origin] = "refused"
        self.assertEqual(outcomes, {o: "refused" for o in MACHINE_ORIGINS})
        self.assertEqual(ran, [], "The handler must never run for a machine.")

        for origin in HUMAN_ORIGINS:
            with execution_frame(workspace_id=self.workspace_id, origin=origin):
                ctx.call("authority_probe.approve", _method="POST")
        self.assertEqual(ran, list(HUMAN_ORIGINS))

        job_outcome = []

        def _job(**kw):
            try:
                ext.get_context(self.workspace_id).call("authority_probe.approve", _method="POST")
                job_outcome.append("ran")
            except PermissionError:
                job_outcome.append("refused")

        register_callback("authority_probe", "machine_job", _job)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            jid = submit_immediate_job("authority_machine_job", "authority_probe", "machine_job", json.dumps({}),
                                       workspace_id=self.workspace_id)
        self.assertTrue(wait_for_jobs(self.workspace_id, job_id=jid, timeout=10))
        self.assertEqual(job_outcome, ["refused"], "A job a machine started can't reach a human-only route either.")

    def test_settings_routes_are_human_only(self):
        """Fails today: an extension's settings and schema routes are machine-callable (mcp_expose is not False)."""
        AkasaExtension("authority_settings_probe", __name__, core=True,
                       settings_schema=[{"id": "x", "type": "text", "scope": "workspace", "default": ""}])
        caps = get_registered_capabilities()
        for cap_id in ("authority_settings_probe.settings", "authority_settings_probe.settings.schema"):
            self.assertIn(cap_id, caps)
            predicate = kernel_name(akasa_extension, "is_machine_callable")
            if predicate is None:
                self.fail(f"{cap_id} is machine-callable today (mcp_expose={caps[cap_id].get('mcp_expose')!r}, "
                          "no is_machine_callable).")
            for method in caps[cap_id].get("methods") or ["GET"]:
                self.assertFalse(predicate(cap_id, method), f"{cap_id} {method}")
