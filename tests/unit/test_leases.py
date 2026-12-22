"""Leases (ADR 0020): a host's claim, kept alive by activity and held by the runs that carry it, each under a deadline.
A lease has instances, and a lapse is a fact of time."""

import ast
import contextlib
import json
import os
import re
import sys
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path
from unittest import mock

import akasa
import akasa.db as akasa_db
import akasa.leases as leases
import akasa.workers as akasa_workers
import akasa.workers.job_leases as job_leases
import akasa.utils as akasa_utils
import akasa.vfs as akasa_vfs
from akasa.context import execution_frame, get_current_baggage, get_current_origin
from akasa.db import get_connection
from akasa.extension import JobManager
from akasa.process import is_job_cancelled
from akasa.vfs import execute_vfs_save, sync_vfs_barrier
from akasa.hooks import hooks
from akasa.leases import (LeaseError, acquire_lease, carry_lease, current_leases, end_hold, hold_for_work, lease_info,
                          lease_is_live, leases_in, release_lease, renew_lease, sweep_leases)
from akasa.workers import (_init_worker_schema, _prepare_job_payload, cancel_immediate_job, cancel_job, register_callback,
                           pause_job, resume_job, start_workers, stop_workers, submit_immediate_job, submit_job, submit_one_shot_job,
                           wait_for_jobs)


_ENDED = []
_ENDED_AT = {}
_ENDED_LOCK = threading.Lock()
_BLOCK_NOTICES = threading.Event()  # set: the listener below holds its bus thread until _UNBLOCK_NOTICES is set
_UNBLOCK_NOTICES = threading.Event()


@hooks.on("lease_ended")
def _record_lease_ended(**kw):
    """One listener for the module: the event bus keeps a hook by its name, so a listener per test would be one."""
    with _ENDED_LOCK:
        _ENDED.append((kw["lease_id"], kw["reason"], get_current_origin(), tuple(leases.current_leases())))
        _ENDED_AT[kw["lease_id"]] = kw.get("ended_at")
    if _BLOCK_NOTICES.is_set():
        _UNBLOCK_NOTICES.wait(10)


_ERRORS = []


@hooks.on("system_error")
def _record_system_error(**kw):
    with _ENDED_LOCK:
        _ERRORS.append((kw.get("source"), kw.get("message"), get_current_origin(), tuple(leases.current_leases()),
                        kw.get("workspace_id"), kw.get("error_type")))


class _Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class LeaseCase(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name).resolve()
        (self.root / ".akasa" / "cache" / "db").mkdir(parents=True, exist_ok=True)
        self.orig_cwd = akasa_utils.get_daemon_cwd()
        self.orig_env_ctrl = os.environ.get("AKASA_CONTROL_DIR")
        akasa.reset_state(cwd=self.root.as_posix(), control_dir=".akasa")
        self.ws = f"ws_{uuid.uuid4().hex[:8]}"
        (self.root / ".akasa" / "workspaces.json").write_text(json.dumps({"workspaces": {
            "default": {"config_path": "config.json"},
            self.ws: {"config_path": (self.root / ".akasa" / "config.json").as_posix()}}}), encoding="utf-8")
        (self.root / ".akasa" / "config.json").write_text(
            json.dumps({"workspace_root": self.root.as_posix(), "extensions": ["lease_test"]}), encoding="utf-8")
        _init_worker_schema(self.ws)
        frame = execution_frame(workspace_id=self.ws, origin="cli")
        frame.__enter__()
        self.addCleanup(frame.__exit__, None, None, None)
        self.clock = _Clock()
        leases._set_clock(self.clock)
        self.addCleanup(leases._set_clock, None)
        with _ENDED_LOCK:
            _ENDED.clear()
            _ENDED_AT.clear()
            _ERRORS.clear()

    def tearDown(self):
        _UNBLOCK_NOTICES.set()
        _BLOCK_NOTICES.clear()
        hooks.sync_event_bus_barrier()
        _UNBLOCK_NOTICES.clear()
        akasa.reset_state(cwd=self.orig_cwd, control_dir=self.orig_env_ctrl or ".akasa")
        try:
            self.temp_dir.cleanup()
        except OSError:
            pass

    def announced(self):
        hooks.sync_event_bus_barrier()
        with _ENDED_LOCK:
            return [e for e in _ENDED if e[0].startswith(self.ws + "/") or e[0].startswith("default/")]

    def ended_at(self, lid):
        hooks.sync_event_bus_barrier()
        with _ENDED_LOCK:
            return _ENDED_AT.get(lid)

    def overrun_reports(self):
        hooks.sync_event_bus_barrier()
        hooks.sync_event_bus_barrier()
        with _ENDED_LOCK:
            return [e for e in _ERRORS if e[0] == "Leases" and "deadline" in (e[1] or "")]

    def holds(self, lid, kind):
        return lease_info(lid)["holds"][kind]

    def blocking_job(self, lease_id, name="hold", workspace_id=None, **submit):
        """Submits an immediate job under the lease that runs until the returned event is set."""
        started, release = threading.Event(), threading.Event()

        def _worker(**_kw):
            started.set()
            release.wait(10)

        register_callback("lease_test", name, _worker)
        with (carry_lease(lease_id) if lease_id else execution_frame()):
            jid = submit_immediate_job(f"lj_{uuid.uuid4().hex[:8]}", "lease_test", name, "{}",
                                       workspace_id=workspace_id or self.ws, **submit)
        self.assertTrue(started.wait(5))
        self.addCleanup(release.set)
        return jid, release

    def wait_until(self, check, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if check():
                return True
            time.sleep(0.02)
        return check()


class TestLifecycle(LeaseCase):
    def test_a_lease_is_live_until_its_idle_timeout_and_renewal_restarts_the_clock(self):
        lid = acquire_lease("session:s1", workspace_id=self.ws, idle_timeout=60)
        self.assertTrue(lid.startswith(f"{self.ws}/session:s1#"))
        self.clock.now += 50
        self.assertTrue(lease_is_live(lid))
        self.assertTrue(renew_lease(lid))
        self.clock.now += 50
        self.assertTrue(lease_is_live(lid), "renewal restarts the idle clock")
        self.clock.now += 11
        self.assertFalse(lease_is_live(lid), "lapses once idle past its timeout")
        self.assertFalse(renew_lease(lid), "a lapsed lease can't be renewed")
        self.assertEqual(self.announced(), [(lid, "lapsed", "system", ())])

    def test_an_id_names_one_instance_with_a_random_part(self):
        lid = acquire_lease("s", workspace_id=self.ws)
        self.assertRegex(lid, rf"^{self.ws}/s#[0-9a-f]{{16}}$")
        self.assertTrue(leases.is_lease_id(lid))
        for bad in (f"{self.ws}/s", f"{self.ws}/s#", f"{self.ws}/s#a-b", "/s#ab", f"{self.ws}/#ab"):
            self.assertFalse(leases.is_lease_id(bad), bad)

    def test_acquire_takes_an_ended_lease_anew_as_a_new_instance(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=10)
        self.clock.now += 11
        again = acquire_lease("s", workspace_id=self.ws, idle_timeout=100)
        self.assertNotEqual(again, lid, "a new instance, with a new id")
        self.assertFalse(lease_is_live(lid), "the ended id never comes back")
        self.assertFalse(renew_lease(lid))
        self.clock.now += 50
        self.assertTrue(lease_is_live(again))
        self.assertEqual(self.announced(), [(lid, "lapsed", "system", ())])

    def test_acquire_renews_a_live_instance_keeping_its_id_and_taking_the_new_timeout(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=10)
        self.clock.now += 9
        self.assertEqual(acquire_lease("s", workspace_id=self.ws, idle_timeout=100), lid)
        self.clock.now += 50
        self.assertTrue(lease_is_live(lid), "renewed with the new 100 s timeout")

    def test_calls_on_an_ended_instance_leave_the_new_one_alone(self):
        old = acquire_lease("s", workspace_id=self.ws)
        release_lease(old)
        new = acquire_lease("s", workspace_id=self.ws)
        release_lease(old, wait_for_work=False)
        self.assertFalse(renew_lease(old))
        self.assertTrue(lease_is_live(new), "releasing the ended instance's id doesn't touch the new one")

    def test_the_workspace_scopes_a_lease(self):
        a = acquire_lease("s", workspace_id=self.ws)
        b = acquire_lease("s", workspace_id="default")
        self.assertNotEqual(a, b)
        release_lease(b)
        self.assertTrue(lease_is_live(a))
        self.assertFalse(lease_is_live(b))

    def test_bad_names_and_timeouts_are_refused(self):
        for name in ("", "   ", None, 3):
            with self.assertRaises(LeaseError, msg=repr(name)):
                acquire_lease(name, workspace_id=self.ws)
        for timeout in (0, -1, True, "30", float("nan")):
            with self.assertRaises(LeaseError, msg=repr(timeout)):
                acquire_lease("s", workspace_id=self.ws, idle_timeout=timeout)

    def test_release_with_no_work_ends_it_at_once_and_says_released(self):
        lid = acquire_lease("s", workspace_id=self.ws)
        release_lease(lid)
        self.assertFalse(lease_is_live(lid))
        self.assertFalse(renew_lease(lid))
        self.assertEqual(self.announced(), [(lid, "released", "system", ())])

    def test_sweep_ends_what_nobody_asked_about_and_announces_each_once(self):
        a = acquire_lease("a", workspace_id=self.ws, idle_timeout=10)
        b = acquire_lease("b", workspace_id=self.ws, idle_timeout=100)
        other = acquire_lease("a", workspace_id="default", idle_timeout=10)
        self.clock.now += 20
        self.assertEqual(sweep_leases(self.ws), [a], "one workspace's sweep leaves the others alone")
        self.assertEqual(sweep_leases(self.ws), [])
        self.assertTrue(lease_is_live(b))
        self.assertEqual(self.announced(), [(a, "lapsed", "system", ())])
        self.assertEqual(sweep_leases(), [other])

    def test_an_announcement_that_fails_loses_no_end_and_raises_nothing(self):
        a = acquire_lease("a", workspace_id=self.ws, idle_timeout=10)
        b = acquire_lease("b", workspace_id=self.ws, idle_timeout=10)
        self.clock.now += 11
        real = hooks._background_runner

        def _router_down_for_lease_ends(event_name, *args, **kwargs):
            if event_name == "lease_ended":
                raise RuntimeError("router down")
            return real(event_name, *args, **kwargs)

        with mock.patch.object(hooks, "_background_runner", side_effect=_router_down_for_lease_ends):
            self.assertEqual(sorted(sweep_leases(self.ws)), sorted([a, b]))
        hooks.sync_event_bus_barrier()
        with _ENDED_LOCK:
            reported = [e for e in _ERRORS if e[0] == "Leases" and "router down" in (e[1] or "")]
        self.assertEqual(len(reported), 2, "each lost announcement is reported")

    def test_an_announcement_whose_report_fails_too_still_raises_nothing(self):
        lid = acquire_lease("a", workspace_id=self.ws, idle_timeout=10)
        self.clock.now += 11
        with mock.patch.object(hooks, "_background_runner", side_effect=RuntimeError("bus down")):
            self.assertEqual(sweep_leases(self.ws), [lid])

    def test_reset_state_ends_every_lease(self):
        lid = acquire_lease("s", workspace_id=self.ws)
        akasa.reset_state(cwd=self.root.as_posix(), control_dir=".akasa")
        self.assertFalse(lease_is_live(lid))
        self.assertNotEqual(acquire_lease("s", workspace_id=self.ws), lid, "a restart's instances are new")

    def test_acquire_defaults_to_the_execution_contexts_workspace(self):
        self.assertTrue(acquire_lease("s").startswith(f"{self.ws}/s#"))

    def test_acquire_on_a_live_released_lease_takes_it_back_with_the_new_timeout(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=10)
        jid, release = self.blocking_job(lid)
        release_lease(lid)
        self.assertEqual(acquire_lease("s", workspace_id=self.ws, idle_timeout=100), lid)
        self.assertFalse(lease_info(lid)["released"], "taken back: no longer released")
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
        self.clock.now += 50
        self.assertTrue(lease_is_live(lid), "the new 100 s timeout, not the old 10 s")
        self.assertTrue(renew_lease(lid))
        self.assertEqual(self.announced(), [])

    def test_boundary_timeouts_are_refused_as_lease_errors(self):
        for timeout in (float("inf"), float("-inf"), 10 ** 400):
            with self.assertRaises(LeaseError, msg=repr(timeout)):
                acquire_lease("s", workspace_id=self.ws, idle_timeout=timeout)

    def test_a_name_or_workspace_with_a_slash_or_hash_is_refused_so_an_id_names_one_instance(self):
        for name, wid in (("b/c", "a"), ("c", "a/b"), ("b#c", "a"), ("c", "a#b")):
            with self.assertRaises(LeaseError, msg=(name, wid)):
                acquire_lease(name, workspace_id=wid)
        for bad in ("/", "a/", "/b", "a/b/c", "a/b#c/d", "a#b/c#d"):
            self.assertEqual(leases_in({"_leases": [bad]}), (), bad)
            with self.assertRaises(LeaseError, msg=bad):
                carry_lease(bad)

    def test_queries_on_something_that_is_not_a_lease_id_answer_no(self):
        for bad in (None, 3, ["a/b#c"], {"a": 1}):
            self.assertFalse(lease_is_live(bad), repr(bad))
            self.assertFalse(renew_lease(bad), repr(bad))
            self.assertIsNone(lease_info(bad), repr(bad))
            release_lease(bad)

    def test_the_end_is_announced_as_system_even_when_a_public_request_finds_it(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=10)
        self.clock.now += 11
        with execution_frame(origin="public", baggage={"other": 1}):
            self.assertFalse(lease_is_live(lid))
        self.assertEqual(self.announced(), [(lid, "lapsed", "system", ())])

    def test_a_lease_in_a_workspace_that_is_not_registered_still_lapses(self):
        lid = acquire_lease("s", workspace_id="ws_not_registered", idle_timeout=10)
        self.clock.now += 11
        self.assertFalse(lease_is_live(lid))


class TestALapseIsAFactOfTime(LeaseCase):
    def test_nothing_after_the_end_revives_it_even_before_anyone_looked(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        self.clock.now += 61  # it has ended; nobody has asked yet
        self.assertIsNone(hold_for_work({"_leases": [lid]}, "hook", "late work"), "late work holds nothing")
        self.assertFalse(renew_lease(lid), "a late renewal doesn't bring it back")
        self.assertFalse(lease_is_live(lid))
        self.assertEqual(self.announced(), [(lid, "lapsed", "system", ())])

    def test_a_hook_queued_after_the_end_but_before_anyone_looked_holds_nothing(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()

        @hooks.on("lease_test_late")
        def _late(**_kw):
            started.set()
            release.wait(10)

        self.clock.now += 61
        with carry_lease(lid):
            hooks.emit_background("lease_test_late", workspace_id=self.ws)
        self.assertTrue(started.wait(5))
        self.assertFalse(lease_is_live(lid), "the hook was queued after its end")
        release.set()

    def test_a_job_submitted_after_the_end_holds_nothing(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        self.clock.now += 61
        self.blocking_job(lid)
        self.assertFalse(lease_is_live(lid))

    def test_the_notice_carries_the_time_the_end_happened_not_when_it_was_found(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        self.clock.now += 1000  # ended 940 s ago
        self.assertEqual(sweep_leases(self.ws), [lid])
        self.assertAlmostEqual(self.ended_at(lid), time.time() - 940, delta=5)

    def test_a_released_lease_ends_when_its_last_hold_ends(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=600)
        token = hold_for_work({"_leases": [lid]}, "hook", "probe")
        release_lease(lid)
        self.clock.now += 20
        end_hold(token)
        self.assertAlmostEqual(self.ended_at(lid), time.time(), delta=5)
        self.assertEqual(self.announced(), [(lid, "released", "system", ())])

    def test_an_idle_lease_held_past_its_timeout_ends_when_the_hold_ends(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        token = hold_for_work({"_leases": [lid]}, "hook", "probe")
        self.clock.now += 300
        self.assertTrue(lease_is_live(lid))
        self.clock.now += 100
        end_hold(token)
        self.assertEqual(self.announced(), [(lid, "lapsed", "system", ())], "found by the hold's end, not a query")
        self.assertAlmostEqual(self.ended_at(lid), time.time(), delta=5)


class TestLeaseCallsNeverBlock(LeaseCase):
    def test_lease_calls_read_nothing_from_the_job_ledger(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        other = acquire_lease("t", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(lid)
        real = akasa_db.get_connection
        reads = []

        def _spy(*args, **kwargs):
            reads.append(args)
            return real(*args, **kwargs)

        patchers = [mock.patch.object(module, "get_connection", _spy) for name, module in list(sys.modules.items())
                    if name.startswith("akasa") and getattr(module, "get_connection", None) is real]
        for patcher in patchers:
            patcher.start()
        try:
            self.clock.now += 120
            self.assertTrue(lease_is_live(lid))
            self.assertEqual(lease_info(lid)["holds"]["job"], 1)
            self.assertFalse(renew_lease(other))
            sweep_leases()
            release_lease(lid)
        finally:
            for patcher in patchers:
                patcher.stop()
        self.assertEqual(reads, [], "a lease call opened the database")
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))

    def test_a_listener_stuck_on_the_end_notice_slows_no_lease_call(self):
        _BLOCK_NOTICES.set()
        first = acquire_lease("a", workspace_id=self.ws, idle_timeout=10)
        self.clock.now += 11
        began = time.monotonic()
        self.assertFalse(lease_is_live(first))  # its notice now holds a bus thread
        for i in range(20):
            lid = acquire_lease(f"b{i}", workspace_id=self.ws, idle_timeout=10)
            token = hold_for_work({"_leases": [lid]}, "hook", "probe")
            end_hold(token)
            release_lease(lid)
            self.assertFalse(lease_is_live(lid))
        sweep_leases()
        self.assertLess(time.monotonic() - began, 2.0)
        _UNBLOCK_NOTICES.set()


class TestTheHostsRouterIsNotOnTheCallersThread(LeaseCase):
    def test_finding_an_end_or_an_overrun_does_not_wait_on_the_hosts_workspace_router(self):
        callers = []

        def _slow_router(event_name, **_kw):
            if event_name in ("lease_ended", "system_error"):
                callers.append(threading.current_thread().name)
                time.sleep(1.0)
            return set()

        real = hooks._workspace_router
        hooks.set_workspace_router(_slow_router)
        self.addCleanup(hooks.set_workspace_router, real)
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        hold_for_work({"_leases": [lid]}, "hook", "probe run")
        self.clock.now += leases.RUN_DEADLINES["hook"] + 1
        began = time.monotonic()
        self.assertFalse(lease_is_live(lid))
        self.assertLess(time.monotonic() - began, 0.5)
        hooks.sync_event_bus_barrier()
        self.assertNotIn(threading.current_thread().name, callers)

    def test_an_error_report_carries_no_lease(self):
        lid = acquire_lease("s", workspace_id=self.ws)
        with carry_lease(lid):
            hooks.emit_system_error(source="probe", error_type="E", message="m", traceback="", payload="{}",
                                    workspace_id=self.ws)
        hooks.sync_event_bus_barrier()
        with _ENDED_LOCK:
            self.assertEqual([e[3] for e in _ERRORS if e[0] == "probe"], [()])


class TestCarrying(LeaseCase):
    def test_carry_lease_adds_to_what_the_execution_context_carries_and_nothing_else(self):
        a = acquire_lease("a", workspace_id=self.ws)
        b = acquire_lease("b", workspace_id=self.ws)
        with carry_lease(a):
            with carry_lease(b):
                self.assertEqual(current_leases(), tuple(sorted((a, b))))
            self.assertEqual(current_leases(), (a,))
        self.assertEqual(current_leases(), ())

    def test_malformed_baggage_carries_nothing(self):
        for bag in (None, [], {"_leases": "ws/s#ab"}, {"_leases": [1, None, "noslash"]}, {"_leases": {"ws/s#ab": 1}}):
            self.assertEqual(leases_in(bag), (), repr(bag))
        with self.assertRaises(LeaseError):
            carry_lease("noslash")


class TestHolds(LeaseCase):
    def test_a_hold_counts_by_kind_and_unknown_kinds_or_bad_deadlines_are_refused(self):
        lid = acquire_lease("s", workspace_id=self.ws)
        tokens = [hold_for_work({"_leases": [lid]}, kind, "probe") for kind in ("job", "hook", "hook", "write")]
        self.assertEqual(lease_info(lid)["holds"], {"job": 1, "hook": 2, "write": 1})
        for token in tokens:
            end_hold(token)
        self.assertEqual(lease_info(lid)["holds"], {"job": 0, "hook": 0, "write": 0})
        with self.assertRaises(LeaseError):
            hold_for_work({"_leases": [lid]}, "other", "probe")
        for bad in (-1, float("inf"), "10", True):
            with self.assertRaises(LeaseError, msg=repr(bad)):
                hold_for_work({"_leases": [lid]}, "job", "probe", deadline=bad)

    def test_a_run_past_its_deadline_lets_go_and_its_owner_hears_of_it_once(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        heard = []
        hold_for_work({"_leases": [lid]}, "hook", "probe run", on_overrun=lambda *args: heard.append(args))
        self.clock.now += leases.RUN_DEADLINES["hook"]
        self.assertTrue(lease_is_live(lid), "at its deadline, not yet past it")
        self.clock.now += 1
        self.assertFalse(lease_is_live(lid), "past its deadline the run counts as ended")
        sweep_leases()
        self.assertEqual(heard, [(True, [lid])], "its owner hears once, while it still runs")
        self.assertEqual(self.overrun_reports(), [], "the owner reports it, not the lease")
        self.assertAlmostEqual(self.ended_at(lid), time.time() - 1, delta=5, msg="ended at the deadline")

    def test_a_run_past_its_deadline_with_no_owner_to_hear_is_reported_as_the_hosts_upkeep(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        hold_for_work({"_leases": [lid]}, "hook", "probe run")
        self.clock.now += leases.RUN_DEADLINES["hook"] + 1
        with execution_frame(origin="public"):
            self.assertFalse(lease_is_live(lid))
        reports = self.overrun_reports()
        self.assertEqual(len(reports), 1)
        self.assertIn("probe run", reports[0][1])
        self.assertIn("runs on", reports[0][1])
        self.assertEqual(reports[0][2:5], ("system", (), self.ws), "as the host's upkeep, carrying no lease")

    def test_an_overrun_found_through_one_lease_lets_go_of_all_of_them(self):
        a = acquire_lease("a", workspace_id=self.ws, idle_timeout=60)
        b = acquire_lease("b", workspace_id=self.ws, idle_timeout=10_000)
        hold_for_work({"_leases": [a, b]}, "write", "probe write")
        self.clock.now += leases.RUN_DEADLINES["write"] + 1
        self.assertFalse(lease_is_live(a))
        self.assertEqual(lease_info(b)["holds"]["write"], 0)
        self.assertEqual(len(self.overrun_reports()), 1)

    def test_a_run_that_ends_after_its_deadline_counts_as_ended_at_it_and_its_owner_hears(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        heard = []
        token = hold_for_work({"_leases": [lid]}, "hook", "late run", on_overrun=lambda *args: heard.append(args))
        self.clock.now += leases.RUN_DEADLINES["hook"] + 100
        end_hold(token)
        self.assertEqual(heard, [(False, [lid])], "it is done: nothing to cancel")
        self.assertAlmostEqual(self.ended_at(lid), time.time() - 100, delta=5)

    def test_a_hold_with_its_own_deadline(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        hold_for_work({"_leases": [lid]}, "job", "probe", deadline=7200)
        self.clock.now += 7000
        self.assertTrue(lease_is_live(lid))
        self.clock.now += 201
        self.assertFalse(lease_is_live(lid))

    def test_the_run_deadlines_are_the_owners_placeholder_figures(self):
        self.assertEqual(leases.RUN_DEADLINES, {"job": 3600.0, "hook": 600.0, "write": 300.0})

    def test_an_overrun_report_names_only_the_leases_it_still_held(self):
        a = acquire_lease("a", workspace_id=self.ws, idle_timeout=10_000)
        b = acquire_lease("b", workspace_id=self.ws, idle_timeout=10_000)
        hold_for_work({"_leases": [a, b]}, "hook", "probe run")
        release_lease(a, wait_for_work=False)
        self.clock.now += leases.RUN_DEADLINES["hook"] + 1
        sweep_leases()
        reports = self.overrun_reports()
        self.assertEqual(len(reports), 1)
        self.assertIn(b, reports[0][1])
        self.assertNotIn(a, reports[0][1], "a's forced end took it out of the run's hold")

    def test_an_overrun_found_after_a_later_hold_ended_does_not_move_the_end_back(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        hold_for_work({"_leases": [lid]}, "write", "probe write")  # its deadline: 1300
        hook = hold_for_work({"_leases": [lid]}, "hook", "probe hook")  # its deadline: 1600
        self.clock.now = 1500.0
        end_hold(hook)  # ends at 1500, and finds the write past its deadline at 1300
        self.assertAlmostEqual(self.ended_at(lid), time.time(), delta=5, msg="ended at 1500, not 1300")

    def test_an_overrun_is_reported_to_each_workspace_whose_lease_it_held(self):
        a = acquire_lease("a", workspace_id=self.ws, idle_timeout=10_000)
        b = acquire_lease("b", workspace_id="default", idle_timeout=10_000)
        hold_for_work({"_leases": [a, b]}, "hook", "probe run")
        self.clock.now += leases.RUN_DEADLINES["hook"] + 1
        sweep_leases()
        self.assertEqual(sorted(r[4] for r in self.overrun_reports()), sorted(["default", self.ws]))

    def test_a_hook_that_ended_late_is_reported_as_ended(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        token = hold_for_work({"_leases": [lid]}, "hook", "probe run")
        self.clock.now += leases.RUN_DEADLINES["hook"] + 5
        end_hold(token)
        reports = self.overrun_reports()
        self.assertEqual(len(reports), 1)
        self.assertIn("has ended", reports[0][1])
        self.assertNotIn("cancelled", reports[0][1])

    def test_a_forced_end_leaves_the_holds_on_other_leases(self):
        a = acquire_lease("a", workspace_id=self.ws, idle_timeout=60)
        b = acquire_lease("b", workspace_id=self.ws, idle_timeout=60)
        token = hold_for_work({"_leases": [a, b]}, "hook", "probe")
        release_lease(a, wait_for_work=False)
        self.clock.now += 61
        self.assertTrue(lease_is_live(b), "still held")
        end_hold(token)
        self.assertFalse(lease_is_live(b))


class TestJobsHoldLeases(LeaseCase):
    def test_a_running_job_that_carries_the_lease_delays_its_lapse_until_it_ends(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(lid)
        self.clock.now += 600
        self.assertTrue(lease_is_live(lid), "held while its job runs")
        self.assertEqual(self.holds(lid, "job"), 1)
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)), "idle past its timeout when the job ended")
        self.assertEqual(self.announced(), [(lid, "lapsed", "system", ())])

    def test_a_job_that_ends_within_the_idle_time_does_not_renew_the_lease(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(lid)
        self.clock.now += 50
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
        self.assertTrue(self.wait_until(lambda: self.holds(lid, "job") == 0))
        self.assertTrue(lease_is_live(lid))
        self.clock.now += 11
        self.assertFalse(lease_is_live(lid), "61 s since the last activity; the job's end was not activity")

    def test_a_released_lease_ends_when_its_last_job_finishes(self):
        lid = acquire_lease("s", workspace_id=self.ws)
        jid, release = self.blocking_job(lid)
        release_lease(lid)
        self.assertTrue(lease_is_live(lid), "released, but its job still runs")
        self.assertFalse(renew_lease(lid), "a released lease takes no renewals")
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)))
        self.assertEqual(self.announced(), [(lid, "released", "system", ())])

    def test_release_without_waiting_ends_it_now(self):
        lid = acquire_lease("s", workspace_id=self.ws)
        jid, release = self.blocking_job(lid)
        release_lease(lid, wait_for_work=False)
        self.assertFalse(lease_is_live(lid))
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))

    def test_a_cancelled_job_holds_the_lease_until_its_thread_exits(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(lid)
        self.assertTrue(cancel_immediate_job(jid, workspace_id=self.ws))
        self.clock.now += 600
        self.assertTrue(lease_is_live(lid), "cancelled, but its thread still runs and may still read")
        self.assertEqual(self.holds(lid, "job"), 1)
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)), "its thread has exited")

    def test_a_released_lease_waits_for_a_cancelled_jobs_thread(self):
        lid = acquire_lease("s", workspace_id=self.ws)
        jid, release = self.blocking_job(lid)
        self.assertTrue(cancel_immediate_job(jid, workspace_id=self.ws))
        release_lease(lid)
        self.assertTrue(lease_is_live(lid))
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)))

    def test_a_job_carrying_one_lease_holds_only_that_one(self):
        short = acquire_lease("s1", workspace_id=self.ws, idle_timeout=60)
        longer = acquire_lease("s10", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(longer)
        self.clock.now += 61
        self.assertFalse(lease_is_live(short))
        self.assertTrue(lease_is_live(longer))
        release.set()
        wait_for_jobs(self.ws, job_id=jid, timeout=5)

    def test_a_job_submitted_outside_the_lease_holds_nothing(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(None, name="plain")
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid))
        release.set()
        wait_for_jobs(self.ws, job_id=jid, timeout=5)

    def test_a_job_in_another_workspace_holds_the_lease_too(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(lid, workspace_id="default")
        self.clock.now += 600
        self.assertTrue(lease_is_live(lid), "work queued on the lease's behalf holds it, wherever it runs")
        release.set()
        self.assertTrue(wait_for_jobs("default", job_id=jid, timeout=5))
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)))

    def test_a_job_whose_thread_dies_hard_still_ends_its_hold(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)

        def _dies(**_kw):
            raise SystemExit("gone")

        register_callback("lease_test", "dies", _dies)
        with carry_lease(lid):
            jid = submit_immediate_job("dies_1", "lease_test", "dies", "{}", workspace_id=self.ws)
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
        self.clock.now += 61
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)), "the ledger may still say processing")

    def test_a_job_the_pool_refuses_holds_nothing(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "never", lambda **_kw: None)
        start_workers()
        with mock.patch.object(akasa_workers._executor, "submit", side_effect=RuntimeError("cannot schedule after shutdown")):
            with carry_lease(lid):
                submit_immediate_job("never_1", "lease_test", "never", "{}", workspace_id=self.ws)
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid))

    def test_a_steady_chain_of_short_work_does_not_keep_an_idle_lease_alive(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "quick", lambda **_kw: None)
        live = []
        for i in range(10):  # a 1 s job every 30 s, each started under the lease: never a gap as long as the timeout
            with carry_lease(lid):
                jid = submit_immediate_job(f"quick_{i}", "lease_test", "quick", "{}", workspace_id=self.ws)
            self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
            self.wait_until(lambda: not lease_is_live(lid) or self.holds(lid, "job") == 0)
            self.clock.now += 30
            live.append(lease_is_live(lid))
        self.assertEqual(live[:3], [True, True, False], "only activity renews: it lapsed once 60 s had passed")

    def test_a_job_that_joins_one_already_running_holds_the_lease_until_that_job_ends(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "shared", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        first = submit_immediate_job("shared_1", "lease_test", "shared", "{}", workspace_id=self.ws, coalesce=True)
        self.assertTrue(started.wait(5))
        with carry_lease(lid):
            joined = submit_immediate_job("shared_2", "lease_test", "shared", "{}", workspace_id=self.ws,
                                          coalesce=True)
        self.assertEqual(joined, first, "coalesced into the running job")
        self.clock.now += 600
        self.assertTrue(lease_is_live(lid), "the job it joined holds the lease")
        self.assertEqual(self.holds(lid, "job"), 1)
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=first, timeout=5))
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)), "the job it joined has ended")

    def test_a_join_holds_only_the_run_it_joined_not_a_later_one_with_its_id(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "fixed", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        first = submit_immediate_job("fixed_id", "lease_test", "fixed", "{}", workspace_id=self.ws, coalesce=True)
        self.assertTrue(started.wait(5))
        with carry_lease(lid):
            self.assertEqual(submit_immediate_job("fixed_2", "lease_test", "fixed", "{}", workspace_id=self.ws,
                                                  coalesce=True), first)
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=first, timeout=5))
        started.clear()
        release.clear()
        submit_immediate_job("fixed_id", "lease_test", "fixed", "{}", workspace_id=self.ws)  # same id, no lease
        self.assertTrue(started.wait(5))
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid), "the run it joined has ended; this one only shares its id")
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=first, timeout=5))

    def test_a_join_lets_go_at_the_deadline_of_the_run_it_joined_but_never_cancels_it(self):
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "shared_dl", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        first = submit_immediate_job("dl_1", "lease_test", "shared_dl", "{}", workspace_id=self.ws, coalesce=True)
        self.assertTrue(started.wait(5))
        self.clock.now += 3000
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        with carry_lease(lid):
            submit_immediate_job("dl_2", "lease_test", "shared_dl", "{}", workspace_id=self.ws, coalesce=True)
        self.clock.now += 599
        self.assertTrue(lease_is_live(lid), "within the deadline of the run it joined")
        self.clock.now += 2  # 3601 s into the run it joined
        self.assertFalse(lease_is_live(lid), "the run it joined is past its deadline")
        self.assertFalse(is_job_cancelled(first), "only a run's own submitter's hold can get it cancelled")
        reports = self.overrun_reports()
        self.assertEqual(len(reports), 1)
        self.assertIn("runs on", reports[0][1])
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=first, timeout=5))

    def test_a_join_found_past_the_deadline_first_still_gets_the_submitters_job_cancelled(self):
        own = acquire_lease("own", workspace_id=self.ws, idle_timeout=10_000)
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "first_dl", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        with carry_lease(own):
            first = submit_immediate_job("jf_1", "lease_test", "first_dl", "{}", workspace_id=self.ws, coalesce=True)
        self.assertTrue(started.wait(5))
        joiner = acquire_lease("joiner", workspace_id=self.ws, idle_timeout=10_000)
        with carry_lease(joiner):
            submit_immediate_job("jf_2", "lease_test", "first_dl", "{}", workspace_id=self.ws, coalesce=True)
        self.clock.now += leases.RUN_DEADLINES["job"] + 1
        self.assertEqual(self.holds(joiner, "job"), 0)  # only the join's lease is looked at
        self.assertTrue(is_job_cancelled(first), "its submitter's own hold is past the same deadline")
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=first, timeout=5))

    def test_once_the_submitters_lease_is_ended_by_force_no_join_can_cancel_its_job(self):
        own = acquire_lease("own", workspace_id=self.ws, idle_timeout=10_000)
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "forced_dl", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        with carry_lease(own):
            first = submit_immediate_job("fdl_1", "lease_test", "forced_dl", "{}", workspace_id=self.ws, coalesce=True)
        self.assertTrue(started.wait(5))
        joiner = acquire_lease("joiner", workspace_id=self.ws, idle_timeout=10_000)
        with carry_lease(joiner):
            submit_immediate_job("fdl_2", "lease_test", "forced_dl", "{}", workspace_id=self.ws, coalesce=True)
        release_lease(own, wait_for_work=False)  # the submitter gives up its claim
        self.clock.now += leases.RUN_DEADLINES["job"] + 1
        sweep_leases()
        self.assertEqual(self.holds(joiner, "job"), 0, "the join let go at the deadline")
        self.assertFalse(is_job_cancelled(first), "only the submitter's own hold could have cancelled it")
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=first, timeout=5))

    def test_a_join_to_a_run_already_past_its_deadline_holds_nothing_and_reports_nothing(self):
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "late_dl", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        first = submit_immediate_job("late_1", "lease_test", "late_dl", "{}", workspace_id=self.ws, coalesce=True)
        self.assertTrue(started.wait(5))
        self.clock.now += 3700
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        for _ in range(3):
            with carry_lease(lid):
                submit_immediate_job("late_2", "lease_test", "late_dl", "{}", workspace_id=self.ws, coalesce=True)
        self.assertEqual(self.holds(lid, "job"), 0)
        sweep_leases()
        self.assertEqual(self.overrun_reports(), [])
        self.assertFalse(is_job_cancelled(first))
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=first, timeout=5))

    def test_a_run_joined_by_several_leases_is_reported_once(self):
        lid = acquire_lease("own", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "joined3", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        with carry_lease(lid):
            first = submit_immediate_job("j3_1", "lease_test", "joined3", "{}", workspace_id=self.ws, coalesce=True)
        self.assertTrue(started.wait(5))
        for name in ("a", "b"):
            with carry_lease(acquire_lease(name, workspace_id=self.ws, idle_timeout=60)):
                submit_immediate_job(f"j3_{name}", "lease_test", "joined3", "{}", workspace_id=self.ws, coalesce=True)
        self.clock.now += leases.RUN_DEADLINES["job"] + 1
        sweep_leases()
        self.assertEqual(len(self.overrun_reports()), 1, "one run, one report")
        self.assertTrue(is_job_cancelled(first), "its own submitter's hold gets it cancelled")
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=first, timeout=5))
        self.assertTrue(self.wait_until(lambda: not is_job_cancelled(first)), "the cancel mark goes with the run")

    def test_a_join_to_a_run_that_ended_meanwhile_holds_nothing(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(None, name="meanwhile")
        real = job_leases.hold_for_work

        def _run_ends_meanwhile(*args, **kwargs):
            token = real(*args, **kwargs)
            job_leases.end_job_run(next(rid for rid, run in job_leases._RUNS.items() if run["job_id"] == jid))
            return token

        with mock.patch.object(job_leases, "hold_for_work", side_effect=_run_ends_meanwhile), carry_lease(lid):
            submit_immediate_job("meanwhile_2", "lease_test", "meanwhile", "{}", workspace_id=self.ws, coalesce=True)
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid))
        release.set()

    def test_a_job_queued_as_the_workers_shut_down_holds_nothing(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "never", lambda **_kw: None)
        real = akasa_workers._prepare_job_payload

        def _shutdown_meanwhile(*args, **kwargs):
            prepared = real(*args, **kwargs)
            akasa_workers._shutdown_event.set()
            return prepared

        self.addCleanup(akasa_workers._shutdown_event.clear)
        with mock.patch.object(akasa_workers, "_prepare_job_payload", side_effect=_shutdown_meanwhile), \
                carry_lease(lid):
            submit_immediate_job("late_queue", "lease_test", "never", "{}", workspace_id=self.ws)
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid))

    def test_a_job_that_hangs_past_its_deadline_lets_go_and_is_cancelled_and_reported(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(lid)
        self.clock.now += leases.RUN_DEADLINES["job"]
        self.assertTrue(lease_is_live(lid))
        self.assertFalse(is_job_cancelled(jid))
        self.clock.now += 1
        self.assertFalse(lease_is_live(lid), "past its deadline: a failed run, holding nothing")
        self.assertTrue(is_job_cancelled(jid), "and cancelled")
        reports = self.overrun_reports()
        self.assertEqual(len(reports), 1)
        self.assertIn(jid, reports[0][1])
        self.assertIn("is cancelled", reports[0][1])
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
        row = get_connection("workers", workspace_id=self.ws).execute(
            "SELECT status FROM immediate_jobs WHERE id=?", (jid,)).fetchone()
        self.assertEqual(row["status"], "cancelled")
        self.assertTrue(self.wait_until(lambda: not is_job_cancelled(jid)), "the cancel mark goes with the run")

    def test_a_job_may_ask_for_a_longer_deadline(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(lid, run_deadline=7200)
        self.clock.now += 7000
        self.assertTrue(lease_is_live(lid))
        self.clock.now += 201
        self.assertFalse(lease_is_live(lid))
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))

    def test_an_extension_can_ask_for_a_longer_deadline(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "ext_long", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        with carry_lease(lid):
            jid = JobManager("lease_test", self.ws).submit("ext_long", run_deadline=7200)
        self.assertTrue(started.wait(5))
        self.clock.now += 7000
        self.assertTrue(lease_is_live(lid))
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))

    def test_a_bad_run_deadline_is_refused_before_anything_is_queued(self):
        register_callback("lease_test", "nothing", lambda **_kw: None)
        for bad in (0, -1, float("inf"), "60", True):
            with self.assertRaises(LeaseError, msg=repr(bad)):
                submit_immediate_job("bad_dl", "lease_test", "nothing", "{}", workspace_id=self.ws, run_deadline=bad)
            with self.assertRaises(LeaseError, msg=repr(bad)):
                submit_one_shot_job("bad_dl", "lease_test", "nothing", 10, "{}", workspace_id=self.ws,
                                    run_deadline=bad)
        conn = get_connection("workers", workspace_id=self.ws)
        self.assertIsNone(conn.execute("SELECT 1 FROM immediate_jobs WHERE id='bad_dl'").fetchone())
        self.assertIsNone(conn.execute("SELECT 1 FROM jobs WHERE id='bad_dl'").fetchone())

    def test_a_caller_supplied_baggage_is_discarded_so_it_cannot_pin_a_lease(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        _ws, _conn, _now, args = _prepare_job_payload({"_baggage": {"_leases": [lid]}}, self.ws)
        self.assertNotIn("_baggage", json.loads(args))
        started, done = threading.Event(), threading.Event()
        register_callback("lease_test", "forged", lambda **_kw: (started.set(), done.wait(10)))
        self.addCleanup(done.set)
        jid = submit_immediate_job("forged_1", "lease_test", "forged", json.dumps({"_baggage": {"_leases": [lid]}}),
                                   workspace_id=self.ws)
        self.assertTrue(started.wait(5))
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid))
        done.set()
        wait_for_jobs(self.ws, job_id=jid, timeout=5)

    def test_the_job_runs_with_the_lease_in_its_execution_context(self):
        lid = acquire_lease("s", workspace_id=self.ws)
        seen = []
        register_callback("lease_test", "look", lambda **_kw: seen.append(current_leases()))
        with carry_lease(lid):
            jid = submit_immediate_job("look_1", "lease_test", "look", "{}", workspace_id=self.ws)
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
        self.assertEqual(seen, [(lid,)])


class TestDelayedOneShotsHoldLeases(LeaseCase):
    def running_one_shot(self, lid, job_id):
        """A one-shot under the lease, started by the metronome and held running until the returned event is set."""
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", f"run_{job_id}", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        start_workers()
        with carry_lease(lid):
            submit_one_shot_job(job_id, "lease_test", f"run_{job_id}", 10, "{}", workspace_id=self.ws)
        self.assertTrue(started.wait(10))
        return release

    def test_recurring_jobs_do_not_carry_the_lease_and_delayed_one_shots_do(self):
        lid = acquire_lease("s", workspace_id=self.ws)
        with carry_lease(lid), execution_frame(baggage={"trace": "t1"}):
            _ws, _conn, _now, recurring = _prepare_job_payload("{}", self.ws, deferred=True)
            _ws, _conn, _now, immediate = _prepare_job_payload("{}", self.ws)
            register_callback("lease_test", "tick", lambda **_kw: None)
            submit_job("tick_1", "lease_test", "tick", 3_600_000, "{}", workspace_id=self.ws)
            submit_job("tick_0", "lease_test", "tick", 0, "{}", workspace_id=self.ws)  # interval 0: one shot
            submit_one_shot_job("once_1", "lease_test", "tick", 3_600_000, "{}", workspace_id=self.ws)
        for jid in ("tick_1", "tick_0", "once_1"):
            self.addCleanup(cancel_job, jid, self.ws)
        self.assertEqual(json.loads(recurring)["_baggage"], {"trace": "t1"}, "other baggage still travels")
        self.assertEqual(leases_in(json.loads(immediate)["_baggage"]), (lid,))
        carried = {row["id"]: leases_in(json.loads(row["args_json"]).get("_baggage")) for row in get_connection(
            "workers", workspace_id=self.ws).execute("SELECT id, args_json FROM jobs WHERE id LIKE 'tick_%' OR id='once_1'")}
        self.assertEqual(carried, {"tick_1": (), "tick_0": (lid,), "once_1": (lid,)})
        self.assertEqual(self.holds(lid, "job"), 2, "the two one-shots hold it; the schedule doesn't")

    def test_a_delayed_one_shot_holds_the_lease_while_it_waits_and_cancelling_it_lets_go(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("later_1", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.clock.now += 600
        self.assertTrue(lease_is_live(lid), "its delayed job hasn't run yet")
        self.assertEqual(self.holds(lid, "job"), 1)
        cancel_job("later_1", self.ws)
        self.assertFalse(lease_is_live(lid), "cancelled before it ran: nothing holds it")

    def test_a_paused_one_shot_holds_nothing(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("later_3", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "later_3", self.ws)
        pause_job("later_3", self.ws)
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid), "paused: it may never run")

    def test_replacing_a_waiting_one_shot_lets_go_of_the_one_it_replaced(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("later_4", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "later_4", self.ws)
        submit_one_shot_job("later_4", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)  # no lease
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid), "the row it held was replaced")

    def test_a_delayed_one_shot_runs_under_the_lease_and_its_end_lets_it_go(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        seen = []
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "later_run", lambda **_kw: (seen.append(current_leases()), started.set(),
                                                                    release.wait(10)))
        self.addCleanup(release.set)
        start_workers()
        with carry_lease(lid):
            submit_one_shot_job("later_2", "lease_test", "later_run", 10, "{}", workspace_id=self.ws)
        self.assertTrue(started.wait(10))
        self.assertEqual(seen, [(lid,)])
        release_lease(lid)
        self.assertTrue(lease_is_live(lid), "released, but its delayed job still runs")
        release.set()
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)))

    def test_a_running_one_shot_keeps_its_hold_when_its_row_is_paused_cancelled_or_replaced(self):
        for i, change in enumerate((lambda jid: pause_job(jid, self.ws), lambda jid: cancel_job(jid, self.ws),
                                    lambda jid: submit_one_shot_job(jid, "lease_test", "noop", 3_600_000, "{}",
                                                                    workspace_id=self.ws))):
            with self.subTest(change=("paused", "cancelled", "replaced")[i]):
                register_callback("lease_test", "noop", lambda **_kw: None)
                lid = acquire_lease(f"s{i}", workspace_id=self.ws, idle_timeout=60)
                jid = f"running_{i}"
                release = self.running_one_shot(lid, jid)
                self.addCleanup(cancel_job, jid, self.ws)
                change(jid)
                self.clock.now += 600
                self.assertTrue(lease_is_live(lid), "its run still runs")
                release.set()
                self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)), "its run has ended")

    def test_a_one_shot_waiting_across_a_restart_holds_nothing_for_the_new_instance(self):
        old = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(old):
            submit_one_shot_job("later_5", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "later_5", self.ws)
        leases.reset()  # what a restart leaves: the row, not the memory
        job_leases.reset()
        new = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        self.assertNotEqual(new, old)
        self.assertIsNone(hold_for_work({"_leases": [old]}, "job", "row run"), "its instance has ended")
        self.clock.now += 61
        self.assertFalse(lease_is_live(new))

    def test_a_schedule_replacing_a_waiting_one_shot_lets_go_of_it(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("later_7", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "later_7", self.ws)
        submit_job("later_7", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid))

    def test_a_one_shot_whose_row_write_fails_holds_nothing(self):
        register_callback("lease_test", "later", lambda **_kw: None)
        real = akasa_workers.get_connection

        class _Refusing:
            def __init__(self, conn):
                self.conn = conn

            def execute(self, sql, *args):
                if "INTO jobs" in sql:
                    raise RuntimeError("database is locked")
                return self.conn.execute(sql, *args)

            def __getattr__(self, name):
                return getattr(self.conn, name)

        for i, submit in enumerate((lambda: submit_one_shot_job("fail_1", "lease_test", "later", 3_600_000, "{}",
                                                                 workspace_id=self.ws),
                                    lambda: submit_job("fail_0", "lease_test", "later", 0, "{}", workspace_id=self.ws))):
            with self.subTest(i=i):
                lid = acquire_lease(f"s{i}", workspace_id=self.ws, idle_timeout=60)
                with mock.patch.object(akasa_workers, "get_connection", side_effect=lambda *a, **k: _Refusing(real(*a, **k))), \
                        carry_lease(lid):
                    with self.assertRaises(RuntimeError):
                        submit()
                self.clock.now += 61
                self.assertFalse(lease_is_live(lid))

    def test_a_one_shot_replaced_while_its_old_row_starts_keeps_the_new_rows_hold(self):
        old = acquire_lease("old", workspace_id=self.ws, idle_timeout=60)
        new = acquire_lease("new", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(old):
            submit_one_shot_job("swap_1", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "swap_1", self.ws)
        old_args = get_connection("workers", workspace_id=self.ws).execute(
            "SELECT args_json FROM jobs WHERE id='swap_1'").fetchone()["args_json"]
        real = job_leases.scheduled_row

        @contextlib.contextmanager
        def _old_row_starts_meanwhile(*args, **kwargs):
            with real(*args, **kwargs) as queued:
                started = job_leases.claim_waiting_run(self.ws, "swap_1", old_args)  # the metronome, on the old row
                job_leases.end_job_run(started)  # and the old row's job ends
                yield queued

        with mock.patch.object(job_leases, "scheduled_row", side_effect=_old_row_starts_meanwhile), \
                carry_lease(new):
            submit_one_shot_job("swap_1", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.clock.now += 61
        self.assertTrue(lease_is_live(new), "the new row still waits, holding its lease")
        self.assertFalse(lease_is_live(old))

    def test_a_one_shot_with_its_own_workspace_in_its_arguments_lets_go_when_it_runs(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        started = threading.Event()
        register_callback("lease_test", "elsewhere", lambda **_kw: started.set())
        start_workers()
        with carry_lease(lid):
            submit_one_shot_job("elsewhere_1", "lease_test", "elsewhere", 10, json.dumps({"_workspace_id": "default"}),
                                workspace_id=self.ws)
        self.assertTrue(started.wait(10))
        self.clock.now += 61
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)), "its run ended")

    def test_a_waiting_run_whose_row_went_away_is_let_go_at_its_deadline_and_not_cancelled(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("gone_1", "lease_test", "later", 10_000, "{}", workspace_id=self.ws)
        conn = get_connection("workers", workspace_id=self.ws)
        conn.execute("DELETE FROM jobs WHERE id='gone_1'")  # the row goes another way (another workspace's cancel)
        conn.commit()
        self.clock.now += 10 + leases.RUN_DEADLINES["job"] + 1
        self.assertFalse(lease_is_live(lid))
        self.assertFalse(is_job_cancelled("gone_1"), "it never started: nothing to cancel")
        reports = self.overrun_reports()
        self.assertEqual(len(reports), 1)
        self.assertIn("never started", reports[0][1])

    def test_a_running_one_shot_past_its_deadline_is_cancelled_and_the_mark_goes_with_its_run(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        release = self.running_one_shot(lid, "late_run_1")
        self.clock.now += leases.RUN_DEADLINES["job"] + 2
        self.assertFalse(lease_is_live(lid))
        self.assertTrue(is_job_cancelled("late_run_1"))
        release.set()
        self.assertTrue(self.wait_until(lambda: not is_job_cancelled("late_run_1")), "cleared when its run ended")

    def test_a_row_is_claimed_once(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("once_only", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "once_only", self.ws)
        args = get_connection("workers", workspace_id=self.ws).execute(
            "SELECT args_json FROM jobs WHERE id='once_only'").fetchone()["args_json"]
        self.assertIsNotNone(job_leases.claim_waiting_run(self.ws, "once_only", args))
        self.assertIsNone(job_leases.claim_waiting_run(self.ws, "once_only", args), "already running")

    def test_a_waiting_run_let_go_at_its_deadline_is_not_claimed_if_its_row_runs_later(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("stale_1", "lease_test", "later", 10_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "stale_1", self.ws)
        args = get_connection("workers", workspace_id=self.ws).execute(
            "SELECT args_json FROM jobs WHERE id='stale_1'").fetchone()["args_json"]
        with mock.patch.object(job_leases, "mark_job_cancelled") as marked:
            self.clock.now += 10 + leases.RUN_DEADLINES["job"] + 1
            self.assertFalse(lease_is_live(lid))
        marked.assert_not_called()
        self.assertIsNone(job_leases.claim_waiting_run(self.ws, "stale_1", args), "it let go; it holds nothing now")

    def test_a_row_cannot_claim_another_rows_run_by_naming_it(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("victim", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "victim", self.ws)
        run_id = json.loads(get_connection("workers", workspace_id=self.ws).execute(
            "SELECT args_json FROM jobs WHERE id='victim'").fetchone()["args_json"])[job_leases.RUN_KEY]
        ran = threading.Event()
        register_callback("lease_test", "forger", lambda **_kw: ran.set())
        start_workers()
        submit_job("forger_1", "lease_test", "forger", 3_600_000, json.dumps({job_leases.RUN_KEY: run_id}),
                   workspace_id=self.ws)  # a schedule's row carries no run of its own
        self.addCleanup(cancel_job, "forger_1", self.ws)
        self.assertTrue(ran.wait(10))
        time.sleep(0.2)
        self.clock.now += 61
        self.assertTrue(lease_is_live(lid), "the forged run id claimed nothing: the victim still waits, holding")

    def test_a_delayed_one_shots_deadline_counts_from_when_it_may_start(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("later_6", "lease_test", "later", 7_200_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "later_6", self.ws)
        self.clock.now += 7200 + leases.RUN_DEADLINES["job"]
        self.assertTrue(lease_is_live(lid), "two hours of delay, then an hour to run")
        self.clock.now += 1
        self.assertFalse(lease_is_live(lid))
        self.assertEqual(len(self.overrun_reports()), 1)


class TestBackgroundHooksHoldLeases(LeaseCase):
    def test_a_background_hook_carrying_the_lease_keeps_it_live_until_it_ends(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()

        @hooks.on("lease_test_event")
        def _slow(**_kw):
            started.set()
            release.wait(10)

        with carry_lease(lid):
            hooks.emit_background("lease_test_event", workspace_id=self.ws)
        self.assertTrue(started.wait(5))
        self.clock.now += 500
        self.assertTrue(lease_is_live(lid))
        self.assertEqual(self.holds(lid, "hook"), 1)
        release.set()
        hooks.sync_event_bus_barrier()
        self.assertFalse(lease_is_live(lid), "the hook has ended, long after the lease went idle")

    def test_a_hook_that_hangs_past_its_deadline_lets_go_and_is_reported(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()

        @hooks.on("lease_test_hang")
        def _hangs(**_kw):
            started.set()
            release.wait(10)

        with carry_lease(lid):
            hooks.emit_background("lease_test_hang", workspace_id=self.ws)
        self.assertTrue(started.wait(5))
        self.clock.now += leases.RUN_DEADLINES["hook"] + 1
        self.assertFalse(lease_is_live(lid))
        release.set()
        reports = self.overrun_reports()
        self.assertEqual(len(reports), 1)
        self.assertIn("lease_test_hang", reports[0][1])

    def test_a_hook_that_raises_still_ends_its_hold(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)

        @hooks.on("lease_test_boom")
        def _boom(**_kw):
            raise RuntimeError("boom")

        with carry_lease(lid):
            hooks.emit_background("lease_test_boom", workspace_id=self.ws)
        hooks.sync_event_bus_barrier()
        hooks.sync_event_bus_barrier()  # its error report is queued behind the hook
        self.assertEqual(self.holds(lid, "hook"), 0)
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid))

    def test_each_queued_emission_holds_until_it_ends(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()

        @hooks.on("lease_test_pair")
        def _first_blocks(**kw):
            if kw.get("n") == 1:
                started.set()
                release.wait(10)

        with carry_lease(lid):
            bag = get_current_baggage()
        hooks.emit_background_in_order("lease_test_pair", [({"n": 1, "workspace_id": self.ws}, "cli", bag),
                                                            ({"n": 2, "workspace_id": self.ws}, "cli", bag)])
        self.assertTrue(started.wait(5))
        self.assertEqual(self.holds(lid, "hook"), 2, "the second is queued, not yet run, and holds too")
        release.set()
        hooks.sync_event_bus_barrier()
        self.assertEqual(self.holds(lid, "hook"), 0)
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid))

    def test_holds_taken_before_a_later_emission_fails_to_queue_are_ended(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)

        @hooks.on("lease_test_fail")
        def _quiet(**_kw):
            pass

        with carry_lease(lid):
            bag = get_current_baggage()
        real = hooks._resolve_target_workspaces
        calls = []

        def _second_fails(event_name, kwargs):
            calls.append(event_name)
            if len(calls) == 2:
                raise RuntimeError("config unreadable")
            return real(event_name, kwargs)

        with mock.patch.object(hooks, "_resolve_target_workspaces", side_effect=_second_fails):
            with self.assertRaises(RuntimeError):
                hooks.emit_background_in_order("lease_test_fail", [({"workspace_id": self.ws}, "cli", bag),
                                                                    ({"workspace_id": self.ws}, "cli", bag)])
        self.assertEqual(self.holds(lid, "hook"), 0)
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid))

    def test_reset_forgets_hook_holds_so_a_lease_taken_anew_is_not_held_by_them(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()

        @hooks.on("lease_test_reset")
        def _slow_reset(**_kw):
            started.set()
            release.wait(10)

        with carry_lease(lid):
            hooks.emit_background("lease_test_reset", workspace_id=self.ws)
        self.assertTrue(started.wait(5))
        leases.reset()
        again = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        self.clock.now += 61
        self.assertFalse(lease_is_live(again), "the hold from before the reset is gone")
        self.assertFalse(lease_is_live(lid))
        release.set()

    def test_an_emission_nobody_listens_to_holds_nothing(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        with carry_lease(lid):
            hooks.emit_background("lease_test_unheard", workspace_id=self.ws)
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid))


class TestQueuedWritesHoldLeases(LeaseCase):
    def setUp(self):
        super().setUp()
        (self.root / "vol").mkdir()
        akasa_vfs.mount_volume(self.ws, "vfs", "leasevol", (self.root / "vol").as_posix())

    def held_write(self, lid, name, fail=False):
        """Queues a save under the lease; the commit thread holds on it until the returned event is set."""
        real = akasa_vfs._execute_single_vfs_op
        holding, gate = threading.Event(), threading.Event()

        def _gated(workspace_id, action, filepath, *args, **kwargs):
            if str(filepath).endswith(name):
                holding.set()
                gate.wait(10)
                if fail:
                    raise OSError("disk full")
            return real(workspace_id, action, filepath, *args, **kwargs)

        patcher = mock.patch.object(akasa_vfs, "_execute_single_vfs_op", side_effect=_gated)
        patcher.start()
        self.addCleanup(patcher.stop)
        with (carry_lease(lid) if lid else execution_frame()):
            answer = execute_vfs_save(self.ws, f"vfs://leasevol/{name}", "x")
        self.assertIn("ticket", answer)
        self.addCleanup(gate.set)
        self.assertTrue(holding.wait(10))
        return gate

    def test_a_queued_write_holds_its_lease_until_it_is_committed(self):
        lid = acquire_lease("turn", workspace_id=self.ws, idle_timeout=60)
        gate = self.held_write(lid, "a.txt")
        release_lease(lid)
        self.assertTrue(lease_is_live(lid), "its write is still queued")
        self.assertEqual(self.holds(lid, "write"), 1)
        gate.set()
        sync_vfs_barrier(self.ws, timeout=10)
        hooks.sync_event_bus_barrier()
        self.assertFalse(lease_is_live(lid), "committed: nothing holds it now")
        self.assertEqual(self.announced(), [(lid, "released", "system", ())])

    def test_an_idle_commit_thread_keeps_no_finished_batch(self):
        """Gemini's akasa close: the commit thread kept its last batch while idle, re-ending its holds every second."""
        seen, real = [], akasa_vfs.end_holds_in
        with mock.patch.object(akasa_vfs, "end_holds_in", lambda payloads: (seen.append(list(payloads)), real(iter(())))[1]):
            execute_vfs_save(self.ws, "vfs://leasevol/idle.txt", "x")
            sync_vfs_barrier(self.ws, timeout=10)
            seen.clear()
            time.sleep(1.3)  # at least one idle pass (the queue waits 1 s)
        self.assertTrue(seen, "the idle pass ran")
        self.assertEqual([p for p in seen if p], [], "an idle pass ends no hold and holds no payload")

    def test_every_write_in_a_batch_ends_its_hold(self):
        lid = acquire_lease("turn", workspace_id=self.ws, idle_timeout=60)
        gate = self.held_write(None, "gate.txt")  # holds the commit thread, so the next writes batch together
        with carry_lease(lid):
            for name in ("d1.txt", "d2.txt", "d3.txt"):
                execute_vfs_save(self.ws, f"vfs://leasevol/{name}", "x")
        self.assertEqual(self.holds(lid, "write"), 3)
        gate.set()
        sync_vfs_barrier(self.ws, timeout=10)
        hooks.sync_event_bus_barrier()
        self.assertEqual(self.holds(lid, "write"), 0)
        release_lease(lid)
        self.assertFalse(lease_is_live(lid))

    def test_a_queued_write_that_fails_still_ends_its_hold(self):
        lid = acquire_lease("turn", workspace_id=self.ws, idle_timeout=60)
        gate = self.held_write(lid, "b.txt", fail=True)
        self.clock.now += 200
        self.assertTrue(lease_is_live(lid))
        gate.set()
        with self.assertRaises(Exception):
            sync_vfs_barrier(self.ws, timeout=10, seqs=[akasa_vfs._view.last_ticket()])
        hooks.sync_event_bus_barrier()
        self.assertFalse(lease_is_live(lid), "the failed write was its last hold, long after it went idle")

    def test_a_write_that_hangs_past_its_deadline_lets_go_and_is_reported(self):
        lid = acquire_lease("turn", workspace_id=self.ws, idle_timeout=60)
        gate = self.held_write(lid, "slow.txt")
        self.clock.now += leases.RUN_DEADLINES["write"] + 1
        self.assertFalse(lease_is_live(lid))
        gate.set()
        sync_vfs_barrier(self.ws, timeout=10)
        reports = self.overrun_reports()
        self.assertEqual(len(reports), 1)
        self.assertIn("slow.txt", reports[0][1])

    def test_a_commit_thread_that_dies_mid_batch_still_ends_the_holds(self):
        lid = acquire_lease("turn", workspace_id=self.ws, idle_timeout=60)
        with mock.patch.object(akasa_vfs, "_abandon_queued_op", side_effect=RuntimeError("ticket store gone")):
            gate = self.held_write(lid, "e.txt", fail=True)
            gate.set()
            for _ in range(100):
                if not akasa_vfs._VFS_WORKER_THREAD.is_alive():
                    break
                time.sleep(0.05)
        self.assertFalse(akasa_vfs._VFS_WORKER_THREAD.is_alive(), "the probe needs the commit thread to die")
        self.assertEqual(self.holds(lid, "write"), 0)
        release_lease(lid)
        self.assertFalse(lease_is_live(lid))

    def test_the_hooks_reacting_to_a_write_hold_the_lease_with_no_gap(self):
        lid = acquire_lease("turn", workspace_id=self.ws, idle_timeout=60)
        seen = []

        @hooks.on("vfs_mutated")
        def _lease_seen_by_write_hooks(**_kw):
            if lid in leases.current_leases():
                seen.append(lease_is_live(lid))

        gate = self.held_write(lid, "c.txt")
        release_lease(lid)
        gate.set()
        sync_vfs_barrier(self.ws, timeout=10)
        hooks.sync_event_bus_barrier()
        self.assertEqual(seen, [True], "still live while the write's own hooks run")
        self.assertFalse(lease_is_live(lid))


class TestRound3hFixes(LeaseCase):
    def run_of(self, job_id):
        return next(rid for rid, run in job_leases._RUNS.items() if run["job_id"] == job_id)

    def test_a_join_from_another_workspace_that_shares_the_ledger_holds_the_lease(self):
        jid, release = self.blocking_job(None, name="shared_ledger", workspace_id="default")
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        with carry_lease(lid):
            joined = submit_immediate_job("other_ws", "lease_test", "shared_ledger", "{}", workspace_id=self.ws,
                                          coalesce=True)
        self.assertEqual(joined, jid, "this harness's workspaces share one ledger, so it joined the other's job")
        self.clock.now += 61
        self.assertTrue(lease_is_live(lid), "the job it joined still runs")
        release.set()
        self.assertTrue(wait_for_jobs("default", job_id=jid, timeout=5))
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)))

    def test_a_job_that_ends_after_its_deadline_unnoticed_is_reported_as_ended(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(lid)
        self.clock.now += leases.RUN_DEADLINES["job"] + 100  # nobody looks
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
        self.assertTrue(self.wait_until(lambda: not job_leases._RUNS), "its run is over")
        self.assertFalse(lease_is_live(lid))
        reports = self.overrun_reports()
        self.assertEqual(len(reports), 1)
        self.assertIn("has ended", reports[0][1])

    def test_a_run_that_ends_as_its_overrun_is_found_leaves_no_cancel_mark(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(lid)
        run_id = self.run_of(jid)
        real = job_leases.mark_job_cancelled

        def _run_ends_first(job_id):
            job_leases.end_job_run(run_id)  # the run ends in the instant its overrun is found
            real(job_id)

        self.clock.now += leases.RUN_DEADLINES["job"] + 1
        with mock.patch.object(job_leases, "mark_job_cancelled", side_effect=_run_ends_first):
            self.assertFalse(lease_is_live(lid))
        self.assertFalse(is_job_cancelled(jid), "its run is over: the mark goes with it")
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))

    def test_a_one_shot_cancelled_or_paused_from_another_workspace_that_shares_the_ledger_lets_go(self):
        register_callback("lease_test", "later", lambda **_kw: None)
        for i, change in enumerate((cancel_job, pause_job)):
            with self.subTest(change=change.__name__):
                lid = acquire_lease(f"s{i}", workspace_id=self.ws, idle_timeout=60)
                with carry_lease(lid):
                    submit_one_shot_job(f"far_{i}", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
                self.addCleanup(cancel_job, f"far_{i}", self.ws)
                change(f"far_{i}", "default")
                self.clock.now += 61
                self.assertFalse(lease_is_live(lid))

    def test_a_one_shot_that_holds_nothing_is_not_kept_and_a_bad_delay_registers_nothing(self):
        register_callback("lease_test", "later", lambda **_kw: None)
        submit_one_shot_job("bare_1", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "bare_1", self.ws)
        self.assertEqual(job_leases._RUNS, {}, "no lease: no run to keep")
        lid = acquire_lease("s", workspace_id=self.ws)
        with carry_lease(lid), self.assertRaises(LeaseError):
            submit_one_shot_job("bad_delay", "lease_test", "later", float("inf"), "{}", workspace_id=self.ws)
        self.assertEqual(job_leases._RUNS, {})
        self.assertIsNone(get_connection("workers", workspace_id=self.ws).execute(
            "SELECT 1 FROM jobs WHERE id='bad_delay'").fetchone())

    def test_an_owner_that_raises_on_an_overrun_loses_no_end_notice(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)

        def _raises(*_args):
            raise RuntimeError("owner broke")

        hold_for_work({"_leases": [lid]}, "hook", "probe run", on_overrun=_raises)
        self.clock.now += leases.RUN_DEADLINES["hook"] + 1
        self.assertFalse(lease_is_live(lid))
        self.assertEqual(self.announced(), [(lid, "lapsed", "system", ())])

    def test_a_run_past_its_deadline_is_reported_to_every_workspace_whose_lease_held_it(self):
        for first_looked_at in ("joiner", "own"):
            with self.subTest(first_looked_at=first_looked_at):
                own = acquire_lease(f"own_{first_looked_at}", workspace_id=self.ws, idle_timeout=10_000)
                name = f"two_ws_{first_looked_at}"
                jid, release = self.blocking_job(own, name=name)
                joiner = acquire_lease(f"joiner_{first_looked_at}", workspace_id="default", idle_timeout=10_000)
                with carry_lease(joiner):
                    submit_immediate_job(f"{name}_2", "lease_test", name, "{}", workspace_id=self.ws, coalesce=True)
                with _ENDED_LOCK:
                    _ERRORS.clear()
                self.clock.now += leases.RUN_DEADLINES["job"] + 1
                lease_is_live(joiner if first_looked_at == "joiner" else own)
                reports = self.overrun_reports()
                self.assertEqual(sorted(r[4] for r in reports), sorted(["default", self.ws]))
                self.assertTrue(all("is cancelled" in r[1] for r in reports))
                release.set()
                self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
                self.assertTrue(self.wait_until(lambda: not job_leases._RUNS))

    def test_a_one_shot_callback_without_extra_parameters_runs(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        ran = threading.Event()

        def _fixed():
            ran.set()

        register_callback("lease_test", "fixed_sig", _fixed)
        start_workers()
        with carry_lease(lid):
            submit_one_shot_job("fixed_1", "lease_test", "fixed_sig", 10, "{}", workspace_id=self.ws)
        self.assertTrue(ran.wait(10), "its row's run id is not passed to the callback")

    def test_a_one_shot_row_from_submit_job_with_interval_zero_lets_go_when_it_runs(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        ran = threading.Event()
        register_callback("lease_test", "zero", lambda **_kw: ran.set())
        start_workers()
        with carry_lease(lid):
            submit_job("zero_1", "lease_test", "zero", 0, "{}", workspace_id=self.ws)
        self.assertTrue(ran.wait(10))
        self.clock.now += 61
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)))

    def test_a_one_shot_the_pool_refuses_lets_go(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "refused", lambda **_kw: None)
        start_workers()
        real = akasa_workers._executor.submit

        def _refuse_scheduled(fn, *args, **kwargs):
            if fn is akasa_workers._execute_job and args and args[0] == "refused_1":
                raise RuntimeError("cannot schedule new futures after shutdown")
            return real(fn, *args, **kwargs)

        with mock.patch.object(akasa_workers._executor, "submit", side_effect=_refuse_scheduled):
            with carry_lease(lid):
                submit_one_shot_job("refused_1", "lease_test", "refused", 10, "{}", workspace_id=self.ws)
            self.addCleanup(cancel_job, "refused_1", self.ws)
            self.clock.now += 61
            self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)), "its run never got a thread")
            row = lambda: get_connection("workers", workspace_id=self.ws).execute(
                "SELECT status FROM jobs WHERE id='refused_1'").fetchone()
            self.assertTrue(self.wait_until(lambda: row() is not None and row()["status"] == "pending"),
                            "a stopping pool leaves the row waiting for a later start")
            self.assertTrue(self.wait_until(lambda: not job_leases._STARTED), "a row that never got a thread isn't ours")

    def test_an_extension_one_shot_can_ask_for_a_longer_deadline(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "ext_later", lambda **_kw: None)
        with carry_lease(lid):
            jid = JobManager("lease_test", self.ws).submit_one_shot("ext_later", 3_600_000, run_deadline=7200)
        self.addCleanup(cancel_job, jid, self.ws)
        self.clock.now += 3600 + 7000
        self.assertTrue(lease_is_live(lid))
        self.clock.now += 201
        self.assertFalse(lease_is_live(lid))


class TestRound3iRaces(LeaseCase):
    def created(self, job_id):
        return get_connection("workers", workspace_id=self.ws).execute(
            "SELECT created_at FROM immediate_jobs WHERE id=?", (job_id,)).fetchone()["created_at"]

    def test_a_join_that_lands_while_its_job_is_ending_holds_nothing(self):
        own = acquire_lease("own", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(own, name="ending")
        created = self.created(jid)
        joiner = acquire_lease("joiner", workspace_id=self.ws, idle_timeout=60)
        real, joined = job_leases.end_hold, []

        def _join_meanwhile(token):
            if not joined:
                joined.append(True)
                with carry_lease(joiner):
                    job_leases.join_job_run(jid, created)
            real(token)

        with mock.patch.object(job_leases, "end_hold", side_effect=_join_meanwhile):
            release.set()
            self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
            self.assertTrue(self.wait_until(lambda: not job_leases._RUNS))
        self.assertEqual(joined, [True])
        self.clock.now += 61
        self.assertFalse(lease_is_live(joiner), "the job it joined had ended")
        self.assertEqual(job_leases._IMMEDIATE, {}, "an ended run leaves no key behind")

    def test_a_submission_coalesced_before_the_job_is_registered_still_holds(self):
        joiner = acquire_lease("joiner", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "early", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        real, coalesced = akasa_workers.track_job, []

        def _coalesce_meanwhile(workspace_id, job_id):
            real(workspace_id, job_id)
            if job_id == "early_1" and not coalesced:
                with carry_lease(joiner):
                    coalesced.append(submit_immediate_job("early_2", "lease_test", "early", "{}",
                                                          workspace_id=self.ws, coalesce=True))

        with mock.patch.object(akasa_workers, "track_job", side_effect=_coalesce_meanwhile):
            submit_immediate_job("early_1", "lease_test", "early", "{}", workspace_id=self.ws, coalesce=True)
        self.assertEqual(coalesced, ["early_1"])
        self.assertTrue(started.wait(5))
        self.clock.now += 61
        self.assertTrue(lease_is_live(joiner), "the job it joined still runs")
        release.set()
        self.assertTrue(wait_for_jobs(self.ws, job_id="early_1", timeout=5))

    def test_a_resubmission_with_a_bad_delay_leaves_the_waiting_row_holding(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("redo_1", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "redo_1", self.ws)
        for bad in (float("inf"), float("nan")):
            with self.assertRaises(LeaseError, msg=repr(bad)):
                submit_one_shot_job("redo_1", "lease_test", "later", bad, "{}", workspace_id=self.ws)
        self.clock.now += 61
        self.assertTrue(lease_is_live(lid), "the first row still waits, holding its lease")
        with self.assertRaises(LeaseError):
            submit_one_shot_job("nan_1", "lease_test", "later", float("nan"), "{}", workspace_id=self.ws)
        self.assertIsNone(get_connection("workers", workspace_id=self.ws).execute(
            "SELECT 1 FROM jobs WHERE id='nan_1'").fetchone())

    def test_a_pause_racing_the_metronome_leaves_a_started_run_holding(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("race_1", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "race_1", self.ws)
        args = get_connection("workers", workspace_id=self.ws).execute(
            "SELECT args_json FROM jobs WHERE id='race_1'").fetchone()["args_json"]
        real, claimed = job_leases.end_job_run, []

        def _metronome_claims_meanwhile(run_id, *args_, **kwargs):
            if not claimed:
                claimed.append(job_leases.claim_waiting_run(self.ws, "race_1", args))
            return real(run_id, *args_, **kwargs)

        with mock.patch.object(job_leases, "end_job_run", side_effect=_metronome_claims_meanwhile):
            pause_job("race_1", self.ws)
        self.assertIsNotNone(claimed[0])
        self.clock.now += 61
        self.assertTrue(lease_is_live(lid), "its run had started: the pause doesn't end it")
        job_leases.end_job_run(claimed[0])

    def test_two_resubmissions_of_one_row_at_once_strand_no_run(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        real, inner, other_done = job_leases.scheduled_row, [], [threading.Event()]

        @contextlib.contextmanager
        def _other_thread_resubmits_meanwhile(*args, **kwargs):
            with real(*args, **kwargs) as queued:  # this submitter has read the old row, not yet written
                if not inner:
                    inner.append(True)
                    done = other_done[0]

                    def _other():
                        with carry_lease(lid):
                            submit_one_shot_job("twice", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
                        done.set()

                    threading.Thread(target=_other, daemon=True).start()
                    done.wait(0.5)  # the other submitter runs as far as it can meanwhile
                yield queued

        with mock.patch.object(job_leases, "scheduled_row", side_effect=_other_thread_resubmits_meanwhile):
            with carry_lease(lid):
                submit_one_shot_job("twice", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.assertTrue(other_done[0].wait(5), "the other submitter finished")
        self.assertTrue(self.wait_until(lambda: len(job_leases._RUNS) == 1), "only the row's own run is kept")
        cancel_job("twice", self.ws)
        self.assertTrue(self.wait_until(lambda: not job_leases._ROW_LOCKS), "a row's lock is kept only while in use")
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid), "cancelled: nothing holds it")

    def test_a_job_found_late_while_it_is_ending_is_reported_as_ended(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        jid, release = self.blocking_job(lid, name="found_ending")
        self.clock.now += leases.RUN_DEADLINES["job"] + 100
        real = job_leases.end_hold

        def _sweep_meanwhile(token):
            sweep_leases()
            real(token)

        with mock.patch.object(job_leases, "end_hold", side_effect=_sweep_meanwhile):
            release.set()
            self.assertTrue(wait_for_jobs(self.ws, job_id=jid, timeout=5))
            self.assertTrue(self.wait_until(lambda: not job_leases._RUNS))
        reports = self.overrun_reports()
        self.assertEqual(len(reports), 1)
        self.assertIn("has ended", reports[0][1])
        self.assertFalse(is_job_cancelled(jid))


class TestRound3jRowSteps(LeaseCase):
    def connection_doing(self, on_sql):
        """Patches the workers' ledger connections so `on_sql(sql, params)` runs after each matching statement."""
        real = akasa_workers.get_connection

        class _Conn:
            def __init__(self, conn):
                self.conn = conn

            def execute(self, sql, *args):
                return on_sql(sql, args, lambda: self.conn.execute(sql, *args))

            def commit(self):
                return on_sql("COMMIT", (), self.conn.commit)

            def __getattr__(self, name):
                return getattr(self.conn, name)

        patcher = mock.patch.object(akasa_workers, "get_connection", side_effect=lambda *a, **k: _Conn(real(*a, **k)))
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_a_pause_landing_as_the_metronome_starts_the_row_leaves_its_run_holding(self):
        for change in ("pause", "cancel"):
            with self.subTest(change=change):
                lid = acquire_lease(f"s_{change}", workspace_id=self.ws, idle_timeout=60)
                started, release = threading.Event(), threading.Event()
                register_callback("lease_test", f"gap_{change}", lambda **_kw: (started.set(), release.wait(10)))
                self.addCleanup(release.set)
                job_id, changed, marked = f"gap_{change}_1", [], []

                def _on_sql(sql, args, run, job_id=job_id, changed=changed, change=change, marked=marked):
                    result = run()
                    if sql.startswith("UPDATE jobs SET status='running'") and args and args[0][0] == job_id:
                        marked.append(True)
                    elif sql == "COMMIT" and marked and not changed:
                        changed.append(True)  # the owner pauses or cancels just after the row is marked running
                        (pause_job if change == "pause" else cancel_job)(job_id, self.ws)
                    return result

                self.connection_doing(_on_sql)
                start_workers()
                with carry_lease(lid):
                    submit_one_shot_job(job_id, "lease_test", f"gap_{change}", 10, "{}", workspace_id=self.ws)
                self.addCleanup(cancel_job, job_id, self.ws)
                self.assertTrue(started.wait(10))
                self.assertEqual(changed, [True])
                self.clock.now += 61
                self.assertTrue(lease_is_live(lid), "the row had started: its run holds until its thread exits")
                release.set()
                self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)))
                mock.patch.stopall()

    def test_a_replacement_whose_write_fails_leaves_the_old_row_holding(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("keep_1", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "keep_1", self.ws)

        def _insert_fails(sql, args, run):
            if "INTO jobs" in sql:
                raise RuntimeError("database is locked")
            return run()

        self.connection_doing(_insert_fails)
        with self.assertRaises(RuntimeError):
            submit_one_shot_job("keep_1", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        mock.patch.stopall()
        self.clock.now += 61
        self.assertTrue(lease_is_live(lid), "the old row still waits, holding its lease")

    def test_an_immediate_job_whose_row_write_fails_holds_nothing(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "never", lambda **_kw: None)

        def _insert_fails(sql, args, run):
            if "INTO immediate_jobs" in sql:
                raise RuntimeError("database is locked")
            return run()

        self.connection_doing(_insert_fails)
        with carry_lease(lid), self.assertRaises(RuntimeError):
            submit_immediate_job("wf_1", "lease_test", "never", "{}", workspace_id=self.ws)
        self.assertEqual((job_leases._RUNS, job_leases._IMMEDIATE), ({}, {}))
        self.clock.now += 61
        self.assertFalse(lease_is_live(lid))

    def test_a_cancel_whose_write_fails_leaves_the_row_holding(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "later", lambda **_kw: None)
        with carry_lease(lid):
            submit_one_shot_job("stay_1", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "stay_1", self.ws)

        def _delete_fails(sql, args, run):
            if sql.startswith("DELETE FROM jobs"):
                raise RuntimeError("database is locked")
            return run()

        self.connection_doing(_delete_fails)
        with self.assertRaises(RuntimeError):
            cancel_job("stay_1", self.ws)
        mock.patch.stopall()
        self.clock.now += 61
        self.assertTrue(lease_is_live(lid), "the row is still there, waiting and holding")

    def test_a_row_the_metronome_could_not_mark_still_holds_when_it_runs(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "unmarked", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        failed = []

        def _mark_fails(sql, args, run):
            if sql.startswith("UPDATE jobs SET status='running'") and args and args[0][0] == "unmarked_1" and not failed:
                failed.append(True)
                raise RuntimeError("database is locked")
            return run()

        self.connection_doing(_mark_fails)
        start_workers()
        with carry_lease(lid):
            submit_one_shot_job("unmarked_1", "lease_test", "unmarked", 10, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "unmarked_1", self.ws)
        self.assertTrue(started.wait(15), "the row still waited, so a later pass ran it")
        self.assertEqual(failed, [True])
        self.clock.now += 61
        self.assertTrue(lease_is_live(lid), "its run waited again for the row, and holds while it runs")
        release.set()
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)))

    def test_a_slow_row_write_in_one_ledger_holds_up_no_row_in_another(self):
        other_ws = f"ws2_{uuid.uuid4().hex[:6]}"
        other_root = self.root / "other"
        (other_root / ".akasa").mkdir(parents=True)
        (other_root / ".akasa" / "config.json").write_text(json.dumps(
            {"workspace_root": other_root.as_posix(), "extensions": ["lease_test"]}), encoding="utf-8")
        index = json.loads((self.root / ".akasa" / "workspaces.json").read_text(encoding="utf-8"))
        index["workspaces"][other_ws] = {"config_path": (other_root / ".akasa" / "config.json").as_posix()}
        (self.root / ".akasa" / "workspaces.json").write_text(json.dumps(index), encoding="utf-8")
        _init_worker_schema(other_ws)
        register_callback("lease_test", "later", lambda **_kw: None)
        submit_one_shot_job("same_id", "lease_test", "later", 3_600_000, "{}", workspace_id=other_ws)
        writing = threading.Event()

        def _slow_insert(sql, args, run):
            if "INTO jobs" in sql and args and args[0][0] == "same_id" and not writing.is_set():
                writing.set()
                time.sleep(1.5)
            return run()

        self.connection_doing(_slow_insert)
        slow = threading.Thread(target=lambda: submit_one_shot_job("same_id", "lease_test", "later", 3_600_000, "{}",
                                                                   workspace_id=self.ws), daemon=True)
        slow.start()
        self.assertTrue(writing.wait(5))
        began = time.monotonic()
        cancel_job("same_id", other_ws)
        self.assertLess(time.monotonic() - began, 0.75, "the same id's row in another ledger waited on this write")
        slow.join(10)
        cancel_job("same_id", self.ws)

    def test_a_slow_row_write_holds_up_no_other_jobs_row(self):
        register_callback("lease_test", "later", lambda **_kw: None)
        submit_one_shot_job("other_row", "lease_test", "later", 3_600_000, "{}", workspace_id=self.ws)
        writing = threading.Event()

        def _slow_insert(sql, args, run):
            if "INTO jobs" in sql and args and args[0][0] == "slow_row":
                writing.set()
                time.sleep(1.5)
            return run()

        self.connection_doing(_slow_insert)
        slow = threading.Thread(target=lambda: submit_one_shot_job("slow_row", "lease_test", "later", 3_600_000, "{}",
                                                                   workspace_id=self.ws), daemon=True)
        slow.start()
        self.assertTrue(writing.wait(5))
        began = time.monotonic()
        cancel_job("other_row", self.ws)
        self.assertLess(time.monotonic() - began, 0.75, "another job's row waited on this one's write")
        slow.join(10)
        cancel_job("slow_row", self.ws)


class _Rows:
    def __init__(self, rows):
        self.rows = rows

    def fetchall(self):
        return list(self.rows)

    def __iter__(self):
        return iter(self.rows)


class TestRound3lOneOwner(LeaseCase):
    """Round 3l: a scheduled job's ledger row has one owner, the job lease module, which changes it only together with
    its run, under that row's one lock (Decisions 12-20 19:34)."""
    connection_doing = TestRound3jRowSteps.connection_doing

    def test_only_the_job_lease_module_changes_a_scheduled_row(self):
        root = Path(akasa.__file__).parent
        writes = re.compile(r"(INSERT\s+(OR\s+\w+\s+)?INTO\s+jobs\b|UPDATE\s+jobs\b|DELETE\s+FROM\s+jobs\b)", re.I)
        owner = root / "workers" / "job_leases.py"
        found = [f"{path.relative_to(root).as_posix()}: {' '.join(m.group(0).split())}"
                 for path in sorted(root.rglob("*.py")) if path != owner
                 for m in writes.finditer(path.read_text(encoding="utf-8"))]
        self.assertEqual(found, [], "a scheduled row changes only through its owner, with its run")
        self.assertTrue(writes.search(owner.read_text(encoding="utf-8")))

    def test_a_row_replaced_after_the_metronome_read_it_runs_as_replaced(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        seen = []
        register_callback("lease_test", "which", lambda version=None, **_kw: seen.append(version))
        replaced = []

        def _on_sql(sql, args, run):
            if sql.startswith("SELECT * FROM jobs WHERE status='pending'") and not replaced:
                rows = run().fetchall()
                if any(row["id"] == "swap_1" for row in rows):
                    replaced.append(True)  # a resubmission lands after the metronome read the row, before it marks it
                    with carry_lease(lid):
                        submit_one_shot_job("swap_1", "lease_test", "which", 0, json.dumps({"version": "new"}),
                                            workspace_id=self.ws)
                return _Rows(rows)
            return run()

        self.connection_doing(_on_sql)
        with carry_lease(lid):
            submit_one_shot_job("swap_1", "lease_test", "which", 10, json.dumps({"version": "old"}), workspace_id=self.ws)
        self.addCleanup(cancel_job, "swap_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: "new" in seen, timeout=10), f"the replacement never ran: {seen}")
        self.assertEqual(replaced, [True])
        self.assertNotIn("old", seen, "the replaced row's arguments ran in its place")
        self.assertTrue(self.wait_until(lambda: not job_leases._RUNS), "the replacement's run let go when it ended")

    def test_a_change_landing_while_the_metronome_marks_a_row_ends_its_run_even_if_the_mark_fails(self):
        for change in ("cancel", "pause"):
            with self.subTest(change=change):
                lid = acquire_lease(f"s_{change}", workspace_id=self.ws, idle_timeout=60)
                register_callback("lease_test", f"marked_{change}", lambda **_kw: None)
                job_id, other = f"markfail_{change}", []

                def _on_sql(sql, args, run, job_id=job_id, other=other, change=change):
                    if sql.startswith("UPDATE jobs SET status='running'") and args and job_id in args[0] and not other:
                        changer = threading.Thread(
                            target=lambda: (pause_job if change == "pause" else cancel_job)(job_id, self.ws), daemon=True)
                        other.append(changer)
                        changer.start()
                        changer.join(0.5)  # the owner's change, as far as it can go meanwhile
                        raise RuntimeError("database is locked")
                    return run()

                self.connection_doing(_on_sql)
                with carry_lease(lid):
                    submit_one_shot_job(job_id, "lease_test", f"marked_{change}", 10, "{}", workspace_id=self.ws)
                self.addCleanup(cancel_job, job_id, self.ws)
                start_workers()
                self.assertTrue(self.wait_until(lambda: bool(other), timeout=10))
                other[0].join(5)
                self.assertFalse(other[0].is_alive())
                self.clock.now += 61  # (if the metronome won the row back first, it ran, and let go when it ended)
                self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)),
                                f"the {change} came before it ran: its run holds nothing")
                mock.patch.stopall()

    def test_a_run_that_ends_settles_only_the_row_it_started_not_a_replacement_running_now(self):
        first, second, release_first, release_second = (threading.Event() for _ in range(4))
        self.addCleanup(release_first.set)
        self.addCleanup(release_second.set)

        def _runs(version=None, **_kw):
            (first if version == "old" else second).set()
            (release_first if version == "old" else release_second).wait(10)

        register_callback("lease_test", "recurs", _runs)
        start_workers()
        submit_job("rec_1", "lease_test", "recurs", 3_600_000, json.dumps({"version": "old"}), workspace_id=self.ws)
        self.addCleanup(cancel_job, "rec_1", self.ws)
        self.assertTrue(first.wait(10))
        submit_job("rec_1", "lease_test", "recurs", 3_600_000, json.dumps({"version": "new"}), workspace_id=self.ws)
        self.assertTrue(second.wait(10), "the replacement started while the old run was still going")
        status = lambda: get_connection("workers", workspace_id=self.ws).execute(
            "SELECT status FROM jobs WHERE id='rec_1'").fetchone()["status"]
        release_first.set()
        time.sleep(0.5)  # the old run settles
        self.assertEqual(status(), "running", "the old run rescheduled the replacement that is running now")
        release_second.set()
        self.assertTrue(self.wait_until(lambda: status() == "pending"))

    def test_a_change_from_another_thread_during_the_mark_waits_and_leaves_the_started_run_holding(self):
        for change in ("cancel", "pause"):
            with self.subTest(change=change):
                lid = acquire_lease(f"w_{change}", workspace_id=self.ws, idle_timeout=60)
                started, release = threading.Event(), threading.Event()
                register_callback("lease_test", f"waits_{change}", lambda **_kw: (started.set(), release.wait(10)))
                self.addCleanup(release.set)
                job_id, other = f"waits_{change}_1", []

                def _on_sql(sql, args, run, job_id=job_id, other=other, change=change):
                    result = run()
                    if sql.startswith("UPDATE jobs SET status='running'") and args and job_id in args[0] and not other:
                        changer = threading.Thread(
                            target=lambda: (pause_job if change == "pause" else cancel_job)(job_id, self.ws), daemon=True)
                        other.append(changer)
                        changer.start()
                        changer.join(0.5)  # the owner's change lands while the row is being marked
                    return result

                self.connection_doing(_on_sql)
                with carry_lease(lid):
                    submit_one_shot_job(job_id, "lease_test", f"waits_{change}", 10, "{}", workspace_id=self.ws)
                self.addCleanup(cancel_job, job_id, self.ws)
                start_workers()
                self.assertTrue(started.wait(10))
                other[0].join(5)
                self.clock.now += 61
                self.assertTrue(lease_is_live(lid), f"the {change} came once it had started: its run holds")
                release.set()
                self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)))
                mock.patch.stopall()

    def test_a_row_whose_mark_could_not_be_saved_still_holds_when_a_later_pass_runs_it(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        started, release = threading.Event(), threading.Event()
        register_callback("lease_test", "unsaved", lambda **_kw: (started.set(), release.wait(10)))
        self.addCleanup(release.set)
        marked, failed = [], []

        def _commit_fails(sql, args, run):
            if sql.startswith("UPDATE jobs SET status='running'") and args and "unsaved_1" in args[0]:
                marked.append(True)
            elif sql == "COMMIT" and marked and not failed:
                failed.append(True)
                raise RuntimeError("disk I/O error")
            return run()

        self.connection_doing(_commit_fails)
        with carry_lease(lid):
            submit_one_shot_job("unsaved_1", "lease_test", "unsaved", 10, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "unsaved_1", self.ws)
        start_workers()
        self.assertTrue(started.wait(15), "the row still waited, so a later pass ran it")
        self.assertEqual(failed, [True])
        self.clock.now += 61
        self.assertTrue(lease_is_live(lid), "its run waited again with the row, and holds while it runs")
        release.set()
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)))

    def test_two_names_for_one_ledger_file_share_a_rows_lock(self):
        path = self.root / "ledger.db"
        path.write_bytes(b"")
        alias = self.root / "LEDGER-alias.db"  # as a filesystem that ignores case gives one file two names
        os.link(path, alias)

        class _Opened:  # a connection, as far as a row's lock asks: which file it opened, by the name it was given
            def __init__(self, name):
                self.name = name

            def execute(self, sql, *_args):
                assert sql == "PRAGMA database_list"
                return mock.Mock(fetchone=lambda: (0, "main", self.name))

        first, second = _Opened(path.as_posix()), _Opened(alias.as_posix())
        entered, release, got = threading.Event(), threading.Event(), []

        def _hold():
            with job_leases._row_lock(first, "x"):
                entered.set()
                release.wait(5)

        def _other():
            with job_leases._row_lock(second, "x"):
                got.append(True)

        holder = threading.Thread(target=_hold, daemon=True)
        holder.start()
        self.assertTrue(entered.wait(5))
        waiter = threading.Thread(target=_other, daemon=True)
        waiter.start()
        waiter.join(0.3)
        self.assertEqual(got, [], "a second name for the same ledger took the row's lock while it was held")
        release.set()
        holder.join(5)
        waiter.join(5)
        self.assertEqual(got, [True])


class TestRound3mStartedRows(LeaseCase):
    """Round 3m: a row this process is running is never set back to waiting under it, a row is matched by what it
    holds even when that is NULL, and a run settles in the ledger it was started from."""
    connection_doing = TestRound3jRowSteps.connection_doing

    def row(self, job_id, ws=None):
        found = get_connection("workers", workspace_id=ws or self.ws).execute(
            "SELECT status, next_run_at, args_json FROM jobs WHERE id=?", (job_id,)).fetchone()
        return dict(found) if found else None

    def wake(self):
        with akasa_workers._metronome_wakeup:
            akasa_workers._metronome_wakeup.notify_all()

    def running_one_shot(self, job_id, lid):
        """A one-shot under the lease, started: returns the list of its starts and the event that ends the first."""
        starts, release = [], threading.Event()
        self.addCleanup(release.set)
        register_callback("lease_test", f"cb_{job_id}", lambda **_kw: (starts.append(1), release.wait(15)))
        with carry_lease(lid):
            submit_one_shot_job(job_id, "lease_test", f"cb_{job_id}", 0, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, job_id, self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: len(starts) == 1, 10))
        return starts, release

    def assert_runs_once_holding(self, starts, release, lid, job_id):
        try:
            time.sleep(1.0)
            self.assertEqual(len(starts), 1, "the row it was running was set back to waiting and started again")
            self.clock.now += 61
            self.assertTrue(lease_is_live(lid), "its one run still holds the lease")
        finally:
            release.set()
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)))
        self.assertTrue(self.wait_until(lambda: self.row(job_id) is None), "its run settled its row")
        self.assertTrue(self.wait_until(lambda: not job_leases._STARTED), "a settled row is no longer this process's")

    def test_a_workspace_set_up_again_while_its_one_shot_runs_does_not_start_it_again(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        starts, release = self.running_one_shot("again_1", lid)
        hooks.emit("workspace_shutdown", workspace_id=self.ws)
        hooks.sync_event_bus_barrier()
        self.wake()
        self.assert_runs_once_holding(starts, release, lid, "again_1")

    def test_resuming_a_running_row_changes_nothing(self):
        for reset in (True, False):
            with self.subTest(reset_timer=reset):
                lid = acquire_lease(f"s_{reset}", workspace_id=self.ws, idle_timeout=60)
                job_id = f"resumed_{reset}"
                starts, release = self.running_one_shot(job_id, lid)
                self.assertFalse(resume_job(job_id, workspace_id=self.ws, reset_timer=reset), "only a paused row resumes")
                self.wake()
                self.assert_runs_once_holding(starts, release, lid, job_id)

    def test_workers_stopped_and_started_while_a_one_shot_runs_do_not_start_it_again(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        starts, release = self.running_one_shot("restart_1", lid)
        real = akasa_workers.get_connection
        with mock.patch.object(akasa_workers, "get_connection", side_effect=lambda name, **_k: real(name, workspace_id=self.ws)):
            stop_workers()
        akasa_workers._shutdown_event.clear()
        start_workers()
        self.wake()
        self.assert_runs_once_holding(starts, release, lid, "restart_1")

    def test_a_waiting_row_with_no_arguments_runs_once(self):
        ran = []
        register_callback("lease_test", "bare", lambda **_kw: ran.append(1))
        conn = get_connection("workers", workspace_id=self.ws)
        conn.execute("INSERT INTO jobs (id, ext_name, callback_name, interval_ms, jitter_ms, next_run_at, status, args_json)"
                     " VALUES ('bare_1', 'lease_test', 'bare', 0, 0, 0, 'pending', NULL)")  # a row akasa didn't write
        conn.commit()
        self.addCleanup(cancel_job, "bare_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: ran == [1] and self.row("bare_1") is None, timeout=5), f"ran {ran}")

    def test_a_run_settles_in_the_ledger_it_was_started_from(self):
        other = f"ws2_{uuid.uuid4().hex[:6]}"
        other_root = self.root / "other"
        (other_root / ".akasa").mkdir(parents=True)
        (other_root / ".akasa" / "config.json").write_text(json.dumps(
            {"workspace_root": other_root.as_posix(), "extensions": ["lease_test"]}), encoding="utf-8")
        index = json.loads((self.root / ".akasa" / "workspaces.json").read_text(encoding="utf-8"))
        index["workspaces"][other] = {"config_path": (other_root / ".akasa" / "config.json").as_posix()}
        (self.root / ".akasa" / "workspaces.json").write_text(json.dumps(index), encoding="utf-8")
        _init_worker_schema(other)
        seen = []
        register_callback("lease_test", "elsewhere_tick", lambda **_kw: seen.append(1))
        submit_job("ticks_1", "lease_test", "elsewhere_tick", 200, json.dumps({"_workspace_id": other}), workspace_id=self.ws)
        self.addCleanup(cancel_job, "ticks_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: (self.wake(), len(seen) >= 3)[1], timeout=8),
                        f"the schedule stopped after {len(seen)} run(s)")
        self.assertIsNone(self.row("ticks_1", other), "nothing was written to the other workspace's ledger")

    def test_a_row_rescheduled_after_the_metronome_read_it_is_not_started_early(self):
        ran, moved = [], []
        register_callback("lease_test", "hourly", lambda **_kw: ran.append(1))

        def _on_sql(sql, args, run):
            if sql.startswith("SELECT * FROM jobs WHERE status='pending'") and not moved:
                rows = run().fetchall()
                if any(row["id"] == "hourly_1" for row in rows):
                    moved.append(True)  # paused and resumed after the read: its next run is an hour away now
                    pause_job("hourly_1", self.ws)
                    resume_job("hourly_1", workspace_id=self.ws, reset_timer=True)
                return _Rows(rows)
            return run()

        self.connection_doing(_on_sql)
        submit_job("hourly_1", "lease_test", "hourly", 3_600_000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "hourly_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: bool(moved), timeout=5))
        time.sleep(1.0)
        self.assertEqual(ran, [], "the row ran on the time it had when it was read")

    def test_a_row_whose_arguments_another_writer_changed_after_the_read_runs_as_changed(self):
        seen, changed = [], []
        register_callback("lease_test", "rewritten", lambda version=None, **_kw: seen.append(version))

        def _on_sql(sql, args, run):
            if sql.startswith("SELECT * FROM jobs WHERE status='pending'") and not changed:
                rows = run().fetchall()
                if any(row["id"] == "rewritten_1" for row in rows):
                    changed.append(True)  # another process rewrites the row's arguments, keeping its time
                    other = get_connection("workers", workspace_id=self.ws)
                    other.execute("UPDATE jobs SET args_json=? WHERE id='rewritten_1'", (json.dumps({"version": "new"}),))
                    other.commit()
                return _Rows(rows)
            return run()

        self.connection_doing(_on_sql)
        submit_one_shot_job("rewritten_1", "lease_test", "rewritten", 0, json.dumps({"version": "old"}), workspace_id=self.ws)
        self.addCleanup(cancel_job, "rewritten_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: "new" in seen, timeout=8), f"ran {seen}")
        self.assertNotIn("old", seen)

    def test_a_run_leaves_a_row_another_writer_changed_while_it_ran(self):
        for column, value in (("args_json", json.dumps({"version": "other"})), ("next_run_at", 12345.0)):
            with self.subTest(changed=column):
                job_id, started, release = f"kept_{column}", threading.Event(), threading.Event()
                self.addCleanup(release.set)
                register_callback("lease_test", f"keep_{column}", lambda **_kw: (started.set(), release.wait(10)))
                submit_job(job_id, "lease_test", f"keep_{column}", 3_600_000, "{}", workspace_id=self.ws)
                self.addCleanup(cancel_job, job_id, self.ws)
                start_workers()
                self.assertTrue(started.wait(10))
                other = get_connection("workers", workspace_id=self.ws)
                other.execute(f"UPDATE jobs SET {column}=? WHERE id=?", (value, job_id))  # still running, but not its row
                other.commit()
                before = self.row(job_id)
                release.set()
                time.sleep(0.5)
                self.assertEqual(self.row(job_id), before, "the run settled a row it didn't start")

    def test_a_re_queue_landing_as_a_run_settles_its_row_does_not_start_it_again(self):
        ran, requeued = [], []
        register_callback("lease_test", "settling", lambda **_kw: ran.append(1))

        def _on_sql(sql, args, run):
            if sql.startswith("DELETE FROM jobs WHERE id=? AND status='running'") and args and "settling_1" in args[0] \
                    and not requeued:  # a workspace is set up again just as the run settles its row
                other = threading.Thread(target=lambda: job_leases.requeue_started_rows(
                    get_connection("workers", workspace_id=self.ws)), daemon=True)
                requeued.append(other)
                other.start()
                other.join(5)
            return run()

        self.connection_doing(_on_sql)
        submit_one_shot_job("settling_1", "lease_test", "settling", 0, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "settling_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: bool(requeued) and self.row("settling_1") is None, timeout=5))
        time.sleep(0.5)
        self.assertEqual(ran, [1], "the row was set back to waiting under its run, and ran again")
        self.assertIsNone(self.row("settling_1"))

    def test_a_disabled_extensions_run_drops_only_the_row_it_started(self):
        conn = get_connection("workers", workspace_id=self.ws)
        conn.execute("INSERT INTO jobs (id, ext_name, callback_name, interval_ms, jitter_ms, next_run_at, status, args_json)"
                     " VALUES ('off_1', 'lease_test', 'off', 0, 0, 2.0, 'running', '{\"version\": \"new\"}')")
        conn.commit()  # a replacement, already running, under the id of the run that finds its extension disabled
        self.addCleanup(cancel_job, "off_1", self.ws)
        with mock.patch.object(akasa_workers, "is_extension_enabled", return_value=False):
            akasa_workers._execute_job("off_1", "lease_test", "off", 0, 0, '{"version": "old"}', self.ws, None, 1.0)
        self.assertIsNotNone(self.row("off_1"), "the replacement's row was dropped")

    def test_a_cancel_landing_after_a_failed_mark_waits_for_the_run_to_wait_again(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        register_callback("lease_test", "gap", lambda **_kw: None)
        state, test = {"marked": False, "failed": False, "changer": None}, self
        real = akasa_workers.get_connection

        class _Conn:
            def __init__(self, conn):
                self.conn = conn

            def execute(self, sql, *args):
                if sql.startswith("UPDATE jobs SET status='running'") and args and "gap_1" in args[0]:
                    state["marked"] = True
                return self.conn.execute(sql, *args)

            def commit(self):
                if state["marked"] and not state["failed"]:
                    state["failed"] = True
                    raise RuntimeError("disk I/O error")
                return self.conn.commit()

            def rollback(self):
                result = self.conn.rollback()
                if state["failed"] and state["changer"] is None:  # the owner cancels just after the mark rolls back
                    state["changer"] = threading.Thread(target=lambda: cancel_job("gap_1", test.ws), daemon=True)
                    state["changer"].start()
                    state["changer"].join(0.5)
                return result

            def __getattr__(self, name):
                return getattr(self.conn, name)

        patcher = mock.patch.object(akasa_workers, "get_connection", side_effect=lambda *a, **k: _Conn(real(*a, **k)))
        patcher.start()
        self.addCleanup(patcher.stop)
        with carry_lease(lid):
            submit_one_shot_job("gap_1", "lease_test", "gap", 10, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "gap_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: state["changer"] is not None, timeout=10))
        state["changer"].join(5)
        self.clock.now += 61
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)), "cancelled before it ran: it holds nothing")


class TestRound3nOneMarkPerStart(LeaseCase):
    """Round 3n: the mark that keeps a running row from being set back to waiting belongs to the start that made it,
    and a run that ends settles its row even while the workers stop."""
    row = TestRound3mStartedRows.row
    wake = TestRound3mStartedRows.wake
    connection_doing = TestRound3jRowSteps.connection_doing

    def reopen(self):
        hooks.emit("workspace_shutdown", workspace_id=self.ws)
        hooks.sync_event_bus_barrier()
        self.wake()
        time.sleep(1.0)

    def test_an_older_run_ending_leaves_a_newer_start_of_its_id_protected(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        starts, gates = [], [threading.Event() for _ in range(4)]
        for gate in gates:
            self.addCleanup(gate.set)
        register_callback("lease_test", "twice", lambda **_kw: (starts.append(len(starts)), gates[len(starts) - 1].wait(15)))
        with carry_lease(lid):
            submit_one_shot_job("twice_1", "lease_test", "twice", 0, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "twice_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: len(starts) == 1, 10))
        with carry_lease(lid):  # submitted again under the same id while the first run still goes
            submit_one_shot_job("twice_1", "lease_test", "twice", 0, "{}", workspace_id=self.ws)
        self.wake()
        self.assertTrue(self.wait_until(lambda: len(starts) == 2, 10))
        try:
            gates[0].set()  # the first run ends; its settle matches nothing, the second still runs
            time.sleep(0.5)
            self.reopen()
            self.assertEqual(len(starts), 2, "the second start's row was set back to waiting and started a third time")
            self.clock.now += 61
            self.assertTrue(lease_is_live(lid), "the second run still holds the lease")
        finally:
            for gate in gates:
                gate.set()
        self.assertTrue(self.wait_until(lambda: self.row("twice_1") is None and not job_leases._STARTED))

    def test_a_schedule_running_at_a_stop_runs_on_after_the_workers_start_again(self):
        runs, gate = [], threading.Event()
        self.addCleanup(gate.set)
        register_callback("lease_test", "ticking", lambda **_kw: (runs.append(1), len(runs) == 1 and gate.wait(15)))
        submit_job("ticking_1", "lease_test", "ticking", 200, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "ticking_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: len(runs) == 1, 10))
        real = akasa_workers.get_connection
        with mock.patch.object(akasa_workers, "get_connection", side_effect=lambda name, **_k: real(name, workspace_id=self.ws)):
            stop_workers()
        gate.set()  # its thread ends while the workers are stopped
        self.assertTrue(self.wait_until(lambda: self.row("ticking_1")["status"] == "pending"), "it settled its row")
        akasa_workers._shutdown_event.clear()
        start_workers()
        self.assertTrue(self.wait_until(lambda: (self.wake(), len(runs) >= 3)[1], timeout=8), f"runs {len(runs)}")

    def test_a_row_whose_thread_died_without_settling_it_stays_running_and_is_not_started_again(self):
        lid = acquire_lease("s", workspace_id=self.ws, idle_timeout=60)
        runs = []

        def _dies(**_kw):
            runs.append(1)
            raise SystemExit("gone")

        register_callback("lease_test", "dies_hard", _dies)
        with carry_lease(lid):
            submit_one_shot_job("dead_1", "lease_test", "dies_hard", 0, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "dead_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: len(runs) == 1, 10))
        self.clock.now += 61
        self.assertTrue(self.wait_until(lambda: not lease_is_live(lid)), "its run ended with its thread")
        self.reopen()
        self.assertEqual(len(runs), 1, "a row whose run died stays this process's until a restart (ADR 0020)")
        self.assertEqual(self.row("dead_1")["status"], "running")

    def test_a_re_queue_decides_with_the_ledger_locked_so_a_row_started_meanwhile_is_spared(self):
        submit_one_shot_job("meanwhile_1", "lease_test", "never_called", 0, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "meanwhile_1", self.ws)
        row = get_connection("workers", workspace_id=self.ws).execute("SELECT * FROM jobs WHERE id='meanwhile_1'").fetchone()
        started = []

        def _start_meanwhile():  # the metronome starts the row, from its own thread and connection
            started.append(job_leases.start_scheduled_row(get_connection("workers", workspace_id=self.ws), self.ws, row))

        class _Requeuing:  # the re-queue's connection: the start lands between its look at the marks and its write
            def __init__(self, conn):
                self.conn = conn

            def execute(self, sql, *args):
                if sql.startswith("UPDATE jobs SET status='pending' WHERE status='running'") and not started:
                    starter = threading.Thread(target=_start_meanwhile, daemon=True)
                    starter.start()
                    starter.join(1.0)
                return self.conn.execute(sql, *args)

            def __getattr__(self, name):
                return getattr(self.conn, name)

        theirs = threading.Thread(target=lambda: job_leases.requeue_started_rows(
            _Requeuing(get_connection("workers", workspace_id=self.ws))), daemon=True)
        theirs.start()
        theirs.join(10)
        self.assertTrue(self.wait_until(lambda: bool(started) and started[0][0] is not None))
        self.assertEqual(self.row("meanwhile_1")["status"], "running", "the row started meanwhile was set back to waiting")

    def test_a_run_of_a_row_with_no_arguments_settles_only_that_row(self):
        starts, gates = [], [threading.Event(), threading.Event()]
        for gate in gates:
            self.addCleanup(gate.set)
        register_callback("lease_test", "bare_twice", lambda **_kw: (starts.append(1), gates[len(starts) - 1].wait(15)))
        conn = get_connection("workers", workspace_id=self.ws)
        conn.execute("INSERT INTO jobs (id, ext_name, callback_name, interval_ms, jitter_ms, next_run_at, status, args_json)"
                     " VALUES ('bare_2', 'lease_test', 'bare_twice', 0, 0, 0, 'pending', NULL)")
        conn.commit()
        self.addCleanup(cancel_job, "bare_2", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: len(starts) == 1, 10))
        submit_one_shot_job("bare_2", "lease_test", "bare_twice", 0, "{}", workspace_id=self.ws)  # replaced while it runs
        self.wake()
        self.assertTrue(self.wait_until(lambda: len(starts) == 2, 10))
        gates[0].set()
        time.sleep(0.5)
        self.assertIsNotNone(self.row("bare_2"), "the bare row's run settled the replacement that is running now")
        gates[1].set()

    def test_a_re_queue_spares_only_rows_this_process_runs_in_that_ledger(self):
        other = f"ws2_{uuid.uuid4().hex[:6]}"
        other_root = self.root / "other"
        (other_root / ".akasa").mkdir(parents=True)
        (other_root / ".akasa" / "config.json").write_text(json.dumps(
            {"workspace_root": other_root.as_posix(), "extensions": ["lease_test"]}), encoding="utf-8")
        index = json.loads((self.root / ".akasa" / "workspaces.json").read_text(encoding="utf-8"))
        index["workspaces"][other] = {"config_path": (other_root / ".akasa" / "config.json").as_posix()}
        (self.root / ".akasa" / "workspaces.json").write_text(json.dumps(index), encoding="utf-8")
        _init_worker_schema(other)
        started, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        register_callback("lease_test", "same_id", lambda **_kw: (started.set(), release.wait(15)))
        submit_one_shot_job("same_1", "lease_test", "same_id", 0, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "same_1", self.ws)
        start_workers()
        self.assertTrue(started.wait(10))
        theirs = get_connection("workers", workspace_id=other)  # a previous process's row of that id, in another ledger
        theirs.execute("INSERT INTO jobs (id, ext_name, callback_name, interval_ms, jitter_ms, next_run_at, status, args_json)"
                       " VALUES ('same_1', 'lease_test', 'nothing', 0, 0, 0, 'running', '{}')")
        theirs.commit()
        self.addCleanup(cancel_job, "same_1", other)
        job_leases.requeue_started_rows(theirs)
        self.assertEqual(self.row("same_1", other)["status"], "pending", "another ledger's row of that id isn't ours")
        self.assertEqual(self.row("same_1")["status"], "running")
        release.set()

    def test_a_reset_forgets_which_rows_this_process_runs(self):
        job_leases._STARTED[("ledger", "job")] = "start"
        job_leases.reset()
        self.assertFalse(job_leases._STARTED)


class TestRound3oSettling(LeaseCase):
    """Round 3o: a run's settle is retried once and reported if it still fails (Decisions 12-20 21:11); only the start
    that owns a row settles it; a start takes its mark before its commit."""
    row = TestRound3mStartedRows.row
    wake = TestRound3mStartedRows.wake
    reopen = TestRound3nOneMarkPerStart.reopen
    connection_doing = TestRound3jRowSteps.connection_doing

    def settle_fails(self, job_id, times):
        failed = []

        def _on_sql(sql, args, run):
            if sql.startswith("UPDATE jobs SET status='pending', next_run_at=? WHERE id=? AND status='running'") and args \
                    and job_id in args[0] and len(failed) < times:
                failed.append(True)
                raise RuntimeError("database is locked")
            return run()

        self.connection_doing(_on_sql)
        return failed

    def unsettled_reports(self, job_id):
        hooks.sync_event_bus_barrier()
        with _ENDED_LOCK:
            return [e for e in _ERRORS if job_id in (e[1] or "") and "couldn't be settled" in (e[1] or "")]

    def test_a_settle_that_fails_once_is_tried_again_and_the_schedule_runs_on(self):
        runs = []
        register_callback("lease_test", "retried", lambda **_kw: runs.append(1))
        failed = self.settle_fails("retried_1", 1)
        submit_job("retried_1", "lease_test", "retried", 200, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "retried_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: (self.wake(), len(runs) >= 3)[1], timeout=8), f"runs {len(runs)}")
        self.assertEqual(failed, [True])
        self.assertEqual(self.unsettled_reports("retried_1"), [], "a settle that worked the second time is no failure")

    def test_a_settle_that_fails_twice_is_reported_and_its_row_stays_this_processs(self):
        runs = []
        register_callback("lease_test", "stalled", lambda **_kw: runs.append(1))
        failed = self.settle_fails("stalled_1", 2)
        submit_job("stalled_1", "lease_test", "stalled", 200, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "stalled_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: len(failed) == 2, timeout=8), f"settle tries {len(failed)}")
        self.assertTrue(self.wait_until(lambda: bool(self.unsettled_reports("stalled_1"))), "the stall was reported")
        self.assertIn("tried twice", self.unsettled_reports("stalled_1")[0][1])
        self.reopen()
        self.assertEqual(runs, [1], "a row whose settle failed stays this process's, marked running, until a restart")
        self.assertEqual(self.row("stalled_1")["status"], "running")

    def test_a_settle_that_fails_twice_is_reported_from_the_ledger_it_was_started_from(self):
        other = f"ws2_{uuid.uuid4().hex[:6]}"
        other_root = self.root / "other"
        (other_root / ".akasa").mkdir(parents=True)
        (other_root / ".akasa" / "config.json").write_text(json.dumps(
            {"workspace_root": other_root.as_posix(), "extensions": ["lease_test"]}), encoding="utf-8")
        index = json.loads((self.root / ".akasa" / "workspaces.json").read_text(encoding="utf-8"))
        index["workspaces"][other] = {"config_path": (other_root / ".akasa" / "config.json").as_posix()}
        (self.root / ".akasa" / "workspaces.json").write_text(json.dumps(index), encoding="utf-8")
        _init_worker_schema(other)
        register_callback("lease_test", "elsewhere_stall", lambda **_kw: None)
        failed = self.settle_fails("elsewhere_stall_1", 2)
        submit_job("elsewhere_stall_1", "lease_test", "elsewhere_stall", 200, json.dumps({"_workspace_id": other}),
                   workspace_id=self.ws)
        self.addCleanup(cancel_job, "elsewhere_stall_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: len(failed) == 2 and bool(self.unsettled_reports("elsewhere_stall_1"))))
        report = self.unsettled_reports("elsewhere_stall_1")[0]
        self.assertEqual((report[0], report[5]), ("Cron:lease_test:elsewhere_stall", "ScheduleNotSettled"))
        self.assertNotEqual(report[4], other, "reported where its arguments point, not from the ledger that started it")

    def started_row(self, job_id):
        """A schedule's row, started as the metronome would: (its ledger, the row as read, the start's token, its run)."""
        submit_job(job_id, "lease_test", "never_called", 60000, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, job_id, self.ws)
        conn = get_connection("workers", workspace_id=self.ws)
        row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        return (conn, row, *job_leases.start_scheduled_row(conn, self.ws, row))

    def settle_with(self, job_id, between_tries):
        """Settles a started row whose first try fails, running `between_tries` in another thread during the wait."""
        conn, row, token, run = self.started_row(job_id)
        failed, finished = [], []

        class _FailsOnce:
            def execute(self, sql, *args):
                if "SET status='pending', next_run_at=?" in sql and not failed:
                    failed.append(True)
                    raise RuntimeError("database is locked")
                return conn.execute(sql, *args)

            def __getattr__(self, name):
                return getattr(conn, name)

        def _wait(_seconds):
            other = threading.Thread(target=lambda: (between_tries(row), finished.append(True)), daemon=True)
            other.start()
            other.join(3)
            self.assertTrue(finished, "the wait between the two tries held the row's lock")

        with mock.patch.object(job_leases.time, "sleep", side_effect=_wait):
            job_leases.finish_scheduled_row(_FailsOnce(), job_id, run, next_run_at=time.time() + 60,
                                            started=(row["next_run_at"], row["args_json"]), token=token)
        self.assertEqual(failed, [True])

    def test_the_wait_between_the_two_tries_leaves_the_row_free(self):
        """Fails: the wait holds the row's lock, so pausing that job waits out the whole settle."""
        self.settle_with("free_1", lambda _row: pause_job("free_1", self.ws))
        self.assertEqual(self.row("free_1")["status"], "paused", "the second try undid the pause")
        self.assertFalse(job_leases._STARTED)

    def test_a_row_started_anew_between_the_two_tries_is_left_to_that_start(self):
        def _start_again(row):
            conn = get_connection("workers", workspace_id=self.ws)
            job_leases.pause_scheduled_row(conn, "anew_1")
            job_leases.resume_scheduled_row(conn, "anew_1", time.time(), reset_timer=False)
            self.assertIsNotNone(job_leases.start_scheduled_row(conn, self.ws, row)[0])

        self.settle_with("anew_1", _start_again)
        self.assertEqual(self.row("anew_1")["status"], "running", "the older run settled the newer start's row")
        self.assertEqual(len(job_leases._STARTED), 1, "the older run gave up the newer start's mark")

    def test_a_settle_that_never_reached_the_row_does_not_say_it_was_tried_twice(self):
        """Fails: a connection or jitter failure is reported as 'tried twice'."""
        def _no_ledger(*_args, **_kwargs):
            raise RuntimeError("ledger unreachable")

        for name, broken in (("get_connection", mock.patch.object(akasa_workers, "get_connection", side_effect=_no_ledger)),
                             ("jitter", mock.patch.object(akasa_workers.random, "randint", side_effect=_no_ledger))):
            with self.subTest(broken=name):
                _conn, row, token, run = self.started_row(f"unreached_{name}")
                register_callback("lease_test", "never_called", lambda **_kw: None)
                with broken:
                    akasa_workers._execute_job(row["id"], "lease_test", "never_called", 60000, 5, row["args_json"], self.ws,
                                               run, row["next_run_at"], token)
                reports = self.unsettled_reports(row["id"])
                self.assertEqual([r[5] for r in reports], ["ScheduleNotSettled"])
                self.assertNotIn("twice", reports[0][1])
                self.assertIn("before its row was tried", reports[0][1])
                self.assertEqual(self.row(row["id"])["status"], "running")

    def test_a_dropped_row_that_cannot_be_settled_is_reported_too(self):
        """Fails: a disabled extension's row was dropped outside the report, so a failed drop said nothing (ADR 0020)."""
        for name, extension, callback in (("disabled", "switched_off", "any"), ("missing", "lease_test", "no_such_callback")):
            with self.subTest(row=name):
                conn, row, token, run = self.started_row(f"dropped_{name}")
                tries = []

                class _Locked:
                    def execute(self, sql, *args):
                        if sql.startswith("DELETE FROM jobs"):
                            tries.append(sql)
                            raise RuntimeError("database is locked")
                        return conn.execute(sql, *args)

                    def __getattr__(self, attribute):
                        return getattr(conn, attribute)

                with mock.patch.object(akasa_workers, "get_connection", return_value=_Locked()):
                    akasa_workers._execute_job(row["id"], extension, callback, 60000, 0, row["args_json"], self.ws,
                                               run, row["next_run_at"], token)
                self.assertEqual(len(tries), 2)
                reports = self.unsettled_reports(row["id"])
                self.assertEqual([(r[0], r[5]) for r in reports], [(f"Cron:{extension}:{callback}", "ScheduleNotSettled")])
                self.assertIn("tried twice", reports[0][1])
                self.assertNotIn(" ran,", reports[0][1])
                self.assertEqual(self.row(row["id"])["status"], "running")

    def test_a_schedule_paused_and_resumed_while_it_runs_is_settled_by_its_newer_start_only(self):
        starts, gates = [], [threading.Event() for _ in range(3)]
        for gate in gates:
            self.addCleanup(gate.set)
        register_callback("lease_test", "resumed_tick", lambda **_kw: (starts.append(1), gates[min(len(starts), 3) - 1].wait(15)))
        submit_job("resumed_tick_1", "lease_test", "resumed_tick", 300, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "resumed_tick_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: len(starts) == 1, 10))
        pause_job("resumed_tick_1", self.ws)
        self.assertTrue(resume_job("resumed_tick_1", workspace_id=self.ws, reset_timer=False))
        self.wake()
        self.assertTrue(self.wait_until(lambda: len(starts) == 2, 10))
        try:
            gates[0].set()  # the older run ends while the newer one still goes
            time.sleep(0.8)
            self.wake()
            time.sleep(0.5)
            self.assertEqual(len(starts), 2, "the older run set the newer start's row back to waiting, and it started again")
            self.assertEqual(self.row("resumed_tick_1")["status"], "running")
        finally:
            for gate in gates:
                gate.set()

    def test_a_re_queue_right_after_a_starts_commit_spares_the_row(self):
        submit_one_shot_job("committed_1", "lease_test", "never_called", 0, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "committed_1", self.ws)
        row = get_connection("workers", workspace_id=self.ws).execute("SELECT * FROM jobs WHERE id='committed_1'").fetchone()
        requeued, test = [], self

        class _Starting:  # the start's connection: a re-queue takes the ledger the moment the start's commit lets it go
            def __init__(self, conn):
                self.conn = conn

            def commit(self):
                result = self.conn.commit()
                if not requeued:
                    other = threading.Thread(target=lambda: requeued.append(job_leases.requeue_started_rows(
                        get_connection("workers", workspace_id=test.ws))), daemon=True)
                    other.start()
                    other.join(5)
                return result

            def __getattr__(self, name):
                return getattr(self.conn, name)

        token, _run = job_leases.start_scheduled_row(_Starting(get_connection("workers", workspace_id=self.ws)), self.ws, row)
        self.assertIsNotNone(token)
        self.assertTrue(requeued)
        self.assertEqual(self.row("committed_1")["status"], "running", "the row just started was set back to waiting")

    def test_an_older_run_never_settles_a_row_a_newer_start_owns(self):
        starts, gates = [], [threading.Event(), threading.Event()]
        for gate in gates:
            self.addCleanup(gate.set)
        register_callback("lease_test", "paused_running", lambda **_kw: (starts.append(1), gates[len(starts) - 1].wait(15)))
        submit_one_shot_job("owned_1", "lease_test", "paused_running", 0, "{}", workspace_id=self.ws)
        self.addCleanup(cancel_job, "owned_1", self.ws)
        start_workers()
        self.assertTrue(self.wait_until(lambda: len(starts) == 1, 10))
        pause_job("owned_1", self.ws)  # paused and resumed while it runs, keeping its time: the metronome starts it again
        self.assertTrue(resume_job("owned_1", workspace_id=self.ws, reset_timer=False))
        self.wake()
        self.assertTrue(self.wait_until(lambda: len(starts) == 2, 10))
        try:
            gates[0].set()
            time.sleep(0.5)
            self.assertIsNotNone(self.row("owned_1"), "the older run settled the row the newer start owns")
            self.assertEqual(self.row("owned_1")["status"], "running")
        finally:
            gates[1].set()
        self.assertTrue(self.wait_until(lambda: self.row("owned_1") is None and not job_leases._STARTED))


# Every place akasa queues work on a caller's behalf, and whether that work holds the caller's leases (ADR 0020's
# table). "hold": the run carries its execution context's leases and holds them until it ends. "excluded": why.
QUEUING_POINTS = {
    ("akasa/hooks.py", "_submit_background", "submit"): "hold: a background emission, until its drainer is done",
    ("akasa/hooks.py", "_submit_background", "Thread"): "hold: the same emission, when the pool is shut down",
    ("akasa/vfs.py", "_enqueue_vfs_write", "put"): "hold: a queued write, until the commit thread is done with it",
    ("akasa/workers/__init__.py", "submit_immediate_job", "submit"): "hold: an immediate job, until its thread is done",
    ("akasa/workers/__init__.py", "submit_immediate_job", "sql:immediate_jobs"): "hold: the same job's row",
    ("akasa/workers/job_leases.py", "write_scheduled_row", "sql:jobs"): "hold for a one-shot (submit_one_shot_job, "
                                                                        "submit_job with interval 0); excluded for a "
                                                                        "schedule and the kernel's sweep schedule",
    ("akasa/workers/__init__.py", "_metronome_loop", "submit"): "runs a jobs row: a one-shot's waiting hold runs on",
    ("akasa/workers/job_leases.py", "unstart_scheduled_row", "sql-requeue:jobs"): "excluded: a stop interrupted the "
                                                                                  "start; its run's hold ended",
    ("akasa/workers/job_leases.py", "finish_scheduled_row", "sql-requeue:jobs"): "excluded: a schedule's next tick, "
                                                                                 "no lease",
    ("akasa/workers/job_leases.py", "resume_scheduled_row", "sql-requeue:jobs"): "excluded: a paused one-shot's hold "
                                                                                 "ended at the pause",
    ("akasa/workers/job_leases.py", "requeue_started_rows", "sql-requeue:jobs"): "excluded: at boot a run of a "
                                                                                 "previous process; at a stop, an "
                                                                                 "interrupted run",
    ("akasa/workers/__init__.py", "run_parallel", "submit"): "excluded: synchronous, the caller waits for every item",
    ("akasa/workers/__init__.py", "start_workers", "Thread"): "excluded: the metronome itself, not a caller's work",
    ("akasa/hooks.py", "sync_event_bus_barrier", "submit"): "excluded: the barrier's sentinels, the caller waits",
    ("akasa/vfs.py", "sync_vfs_barrier", "put"): "excluded: a barrier, the caller waits",
    ("akasa/vfs.py", "start_vfs_pipeline", "Thread"): "excluded: the commit thread itself",
    ("akasa/vfs.py", "stop_vfs_pipeline", "put"): "excluded: the shutdown sentinel",
    ("akasa/context.py", "start_thread", "Thread"): "excluded: a thread the host starts is the host's to wait for",
    ("akasa/context.py", "start_timer", "Timer"): "excluded: a timer the host starts is the host's to wait for",
    ("akasa/process.py", "_spawn", "Popen"): "excluded: popen=True hands the caller a process to wait for",
    ("akasa/process.py", "_run_with_tree_timeout", "Popen"): "excluded: synchronous, the caller waits; a cancel kills "
                                                             "it",
    ("akasa/events.py", "emit_sse", "put_nowait"): "excluded: a message to the browser, no work",
    ("akasa/state.py", "load_json_config", "put"): "excluded: a cache, not a queue",
    ("akasa/state.py", "save_json_config", "put"): "excluded: a cache, not a queue",
}
_QUEUING_CALLS = ("submit", "Thread", "Timer", "put", "put_nowait", "start_new_thread", "run_in_executor",
                  "create_task", "apply_async", "call_soon", "call_later", "call_soon_threadsafe", "Popen")


def _queuing_points_in_akasa():
    """(file, function, kind) for every call that queues or starts work, every SQL insert into a job table, and every
    SQL update that sets a job row back to waiting."""
    root = Path(akasa.__file__).resolve().parent
    found = set()
    for path in sorted(root.rglob("*.py")):
        rel = "akasa/" + path.relative_to(root).as_posix()

        def visit(node, fn):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                fn = node.name
            if isinstance(node, ast.Call):
                name = node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")
                if name in _QUEUING_CALLS:
                    found.add((rel, fn, name))
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                for table in re.findall(r"INSERT\s+(?:OR\s+\w+\s+)?INTO\s+(immediate_jobs|jobs)\b", node.value, re.I):
                    found.add((rel, fn, f"sql:{table}"))
                for table in re.findall(r"UPDATE\s+(immediate_jobs|jobs)\s+SET\s+(?:(?!WHERE)[^;])*?\bstatus\s*=\s*'(?:pending|processing)'",
                                        node.value, re.I):
                    found.add((rel, fn, f"sql-requeue:{table}"))
            for child in ast.iter_child_nodes(node):
                visit(child, fn)

        visit(ast.parse(path.read_text(encoding="utf-8")), None)
    return found


class TestEveryQueueChoosesAboutLeases(unittest.TestCase):
    def test_every_place_akasa_queues_work_holds_the_lease_or_is_excluded_on_purpose(self):
        found = _queuing_points_in_akasa()
        self.assertEqual(sorted(found - set(QUEUING_POINTS)), [],
                         "a new way akasa queues work: decide whether it holds the caller's leases (ADR 0020), "
                         "then list it in QUEUING_POINTS")
        self.assertEqual(sorted(set(QUEUING_POINTS) - found), [], "listed, but no longer in akasa: take it out")


if __name__ == "__main__":
    unittest.main()
