"""
Write tickets (issue #94): every queued VFS write gets a ticket in its 202 body,
the commit worker records the tickets whose write failed, and sync_vfs_barrier(seqs=[...]) raises VFSWriteError for
any of them. A write that failed is no longer served from the pending overlay: readers see the disk again.
"""
import contextlib
import io
import json
import os
import pickle
from http import HTTPStatus
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import akasa
import akasa.utils as akasa_utils
import akasa.context as akasa_context
import akasa.http_answers as akasa_http_answers
import akasa.settings as akasa_settings
import akasa.state as akasa_state
import akasa.vfs as akasa_vfs
import akasa.vfs_guard as akasa_vfs_guard
import akasa.vfs_view as akasa_vfs_view
import akasa.vfs_ancestors as akasa_vfs_ancestors
import akasa.vfs_tickets as akasa_vfs_tickets
from akasa.extension import ExtensionContext
from akasa.hooks import hooks
from akasa.state import load_json_config
from akasa.vfs import (
    DefaultVFSDriver,
    VFSTransaction,
    execute_vfs_bulk,
    execute_vfs_delete,
    execute_vfs_move,
    execute_vfs_save,
    lookup_vfs_ancestor,
    mount_volume,
    record_vfs_ancestor,
    register_driver,
    sync_vfs_barrier,
)
from akasa.state import save_json_config
from akasa.workers import _init_worker_schema


def _failing(target_suffix, real, error="disk full"):
    """A stand-in for a physical file operation that raises for paths ending in target_suffix."""
    def fake(path, *args, **kwargs):
        if str(path).endswith(target_suffix):
            raise OSError(error)
        return real(path, *args, **kwargs)
    return fake


def _unresolvable(suffix, real):
    """A stand-in for _resolve_physical_path that can't resolve paths ending in suffix."""
    def fake(path, *args, **kwargs):
        if str(path).endswith(suffix):
            return None
        return real(path, *args, **kwargs)
    return fake


class _Sandbox(unittest.TestCase):
    def setUp(self):
        self.orig_cwd = akasa_utils.get_daemon_cwd()
        self.orig_env_ctrl = os.environ.get("AKASA_CONTROL_DIR")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        control = self.root / ".akasa"
        (control / "cache" / "db").mkdir(parents=True)
        (self.root / "alpha").mkdir()
        akasa.reset_state(cwd=self.root.as_posix(), control_dir=".akasa")
        (control / "workspaces.json").write_text(json.dumps({"workspaces": {"default": {"config_path": "config.json"}}}), encoding="utf-8")
        (control / "config.json").write_text(json.dumps({"workspace_root": self.root.as_posix()}), encoding="utf-8")
        _init_worker_schema("default")
        register_driver("vfs", DefaultVFSDriver())
        mount_volume("default", "vfs", "alpha", (self.root / "alpha").as_posix())

    def tearDown(self):
        akasa.reset_state(cwd=self.orig_cwd, control_dir=self.orig_env_ctrl or ".akasa")

    def _ticket(self, body):
        body = body[0] if isinstance(body, tuple) else body
        self.assertIn("ticket", body, f"a queued write's 202 carries its ticket: {body}")
        return body["ticket"]

    def _read(self, uri):
        return VFSTransaction("default").read(uri)


class TestTicketsReportFailedWrites(_Sandbox):

    def test_a_failed_save_is_reported_by_its_ticket(self):
        """Fails on 0.14.0: the 202 carries no ticket, and the barrier returns normally after a failed write."""
        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_failing("note.txt", akasa_vfs.atomic_write_text)):
            ticket = self._ticket(execute_vfs_save("default", "vfs://alpha/note.txt", "hello"))
            with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
                sync_vfs_barrier("default", seqs=[ticket])
        [failure] = caught.exception.failures
        self.assertEqual(failure["ticket"], ticket)
        self.assertEqual(failure["filepath"], "vfs://alpha/note.txt")
        self.assertIn("disk full", failure["error"])

    def test_a_ticket_that_succeeded_passes_while_another_write_failed(self):
        """Fails on 0.14.0: there are no tickets."""
        good = self._ticket(execute_vfs_save("default", "vfs://alpha/good.txt", "fine"))
        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_failing("bad.txt", akasa_vfs.atomic_write_text)):
            bad = self._ticket(execute_vfs_save("default", "vfs://alpha/bad.txt", "lost"))
            sync_vfs_barrier("default", seqs=[good])
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=[good, bad])
        self.assertEqual((self.root / "alpha" / "good.txt").read_text(encoding="utf-8"), "fine")

    def test_a_barrier_without_tickets_only_waits(self):
        """Guard: callers that pass no tickets keep today's behaviour (no raise after a failed write)."""
        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_failing("note.txt", akasa_vfs.atomic_write_text)):
            execute_vfs_save("default", "vfs://alpha/note.txt", "hello")
            sync_vfs_barrier("default")

    def test_a_failed_delete_is_reported_and_the_file_is_served_again(self):
        """Fails on 0.14.0: no ticket, and the failed delete's tombstone stays, so readers see the file as gone."""
        (self.root / "alpha" / "keep.txt").write_text("still here", encoding="utf-8")
        with patch.object(akasa_vfs.os, "remove", side_effect=_failing("keep.txt", os.remove)):
            ticket = self._ticket(execute_vfs_delete("default", "vfs://alpha/keep.txt"))
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual(self._read("vfs://alpha/keep.txt"), "still here")

    def test_a_failed_move_is_reported_and_both_paths_are_served_from_disk(self):
        """Fails on 0.14.0: no ticket; the source keeps its tombstone and the destination its unwritten content."""
        (self.root / "alpha" / "src.txt").write_text("moving", encoding="utf-8")
        with patch.object(akasa_vfs._guard, "move_as_checked", side_effect=OSError("disk full")):
            ticket = self._ticket(execute_vfs_move("default", "vfs://alpha/src.txt", "vfs://alpha/dest.txt"))
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual(self._read("vfs://alpha/src.txt"), "moving")
        self.assertIsNone(self._read("vfs://alpha/dest.txt"))

    def test_a_failed_save_is_not_served_after_the_barrier(self):
        """Guard: a failed save already clears its pending entry (a finally); readers see the disk."""
        (self.root / "alpha" / "note.txt").write_text("on disk", encoding="utf-8")
        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_failing("note.txt", akasa_vfs.atomic_write_text)):
            execute_vfs_save("default", "vfs://alpha/note.txt", "never written")
            sync_vfs_barrier("default")
        self.assertEqual(self._read("vfs://alpha/note.txt"), "on disk")

    def test_a_bulk_reports_the_failed_operation_and_the_ones_it_stopped(self):
        """Fails on 0.14.0: no tickets. A bulk stops at its first failure; the failed op and every op after it report."""
        ops = [{"action": "save", "filepath": f"vfs://alpha/b{i}.txt", "content": f"v{i}"} for i in range(3)]
        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_failing("b1.txt", akasa_vfs.atomic_write_text)):
            body, _status = execute_vfs_bulk("default", ops)
            self.assertIn("tickets", body, body)
            first, second, third = body["tickets"]
            sync_vfs_barrier("default", seqs=[first])
            with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
                sync_vfs_barrier("default", seqs=[first, second, third])
        self.assertEqual(sorted(f["ticket"] for f in caught.exception.failures), sorted([second, third]))
        self.assertEqual(sorted(p.name for p in (self.root / "alpha").glob("b*.txt")), ["b0.txt"])
        self.assertIsNone(self._read("vfs://alpha/b2.txt"), "an op the bulk never reached is not served")

    def test_the_failure_record_is_bounded(self):
        """Fails on 0.14.0: there is no failure record. (Changed in review round 2: a dropped ticket now reads as of
        unknown outcome, not as succeeded, so the check reads the record's own entries.)"""
        with patch.object(akasa_vfs_tickets, "MAX_FAILED", 3), \
                patch.object(akasa_vfs, "atomic_write_text", side_effect=_failing(".txt", akasa_vfs.atomic_write_text)):
            tickets = [self._ticket(execute_vfs_save("default", f"vfs://alpha/f{i}.txt", "x")) for i in range(5)]
            sync_vfs_barrier("default")
            self.assertEqual(sorted(akasa_vfs_tickets._FAILED), sorted(tickets[-3:]))

    def test_save_json_config_returns_its_ticket(self):
        """Fails on 0.14.0: save_json_config returns None, so its callers can't check the write."""
        target = self.root / ".akasa" / "probe.json"
        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_failing("probe.json", akasa_vfs.atomic_write_text)):
            ticket = save_json_config(target.as_posix(), {"a": 1})
            self.assertIsInstance(ticket, int)
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=[ticket])



class TestTicketsReviewRound(_Sandbox):
    """Fixes from the blind reviews of the write-tickets change (pc48 x4 to x6). Each fails on the first-round change
    for the reason in its docstring, unless it says it is a guard."""

    def test_a_bulk_skips_a_move_whose_source_is_missing_and_carries_on(self):
        """Fails: a missing move source now raises, which reports a system error and stops the bulk. Before tickets it
        printed a message and the bulk carried on; now it is reported under its ticket and the bulk still carries on."""
        ops = [
            {"action": "move", "filepath": "vfs://alpha/ghost.txt", "dest_path": "vfs://alpha/moved.txt"},
            {"action": "save", "filepath": "vfs://alpha/after.txt", "content": "written"},
        ]
        with patch.object(hooks, "emit_system_error") as system_error:
            body, _status = execute_vfs_bulk("default", ops)
            move_ticket, save_ticket = body["tickets"]
            with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
                sync_vfs_barrier("default", seqs=[move_ticket, save_ticket])
        self.assertEqual([f["ticket"] for f in caught.exception.failures], [move_ticket])
        self.assertEqual((self.root / "alpha" / "after.txt").read_text(encoding="utf-8"), "written")
        system_error.assert_not_called()

    def test_a_save_whose_path_does_not_resolve_is_refused_with_no_ticket(self):
        """Fails: a write staged with no resolved path gets ticket 0, which the failure record ignores, so the barrier
        passes a save that never happened (and the worker reports a system error). Since file identity (0.16) a path
        that doesn't resolve when the write is asked for is refused then, not queued to fail later."""
        resolver = _unresolvable("ghost.json", akasa_vfs._resolve_physical_path)
        with patch.object(akasa_vfs, "_resolve_physical_path", side_effect=resolver), \
                patch.object(hooks, "emit_system_error") as system_error:
            body = execute_vfs_save("default", "/nowhere/ghost.json", "{}", data={"is_absolute_artifact": True})
            self.assertEqual(body["status"], "error", body)
            self.assertNotIn("ticket", body)
            sync_vfs_barrier("default")
        system_error.assert_not_called()

    def test_a_delete_whose_path_does_not_resolve_is_refused_with_no_ticket(self):
        """Fails: the delete gets ticket 0, and the worker logs a deletion it never made instead of failing. Since file
        identity (0.16) it is refused when asked for (400), with no ticket."""
        resolver = _unresolvable("gone.txt", akasa_vfs._resolve_physical_path)
        with patch.object(akasa_vfs, "_resolve_physical_path", side_effect=resolver):
            body, status = execute_vfs_delete("default", "vfs://alpha/gone.txt")
        self.assertEqual((status, body["status"]), (400, "error"), body)
        self.assertNotIn("ticket", body)

    def test_a_failed_move_keeps_the_sources_merge_bases(self):
        """Fails: the move hands the source's merge bases to the destination before the move is tried, so after a
        failed move the source (still on disk) has lost them."""
        src = self.root / "alpha" / "src.txt"
        src.write_text("base text", encoding="utf-8")
        base = record_vfs_ancestor("default", src.as_posix(), "base text")
        with patch.object(akasa_vfs._guard, "move_as_checked", side_effect=OSError("disk full")):
            ticket = self._ticket(execute_vfs_move("default", "vfs://alpha/src.txt", "vfs://alpha/dest.txt"))
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual(lookup_vfs_ancestor("default", src.as_posix(), base), "base text")

    def test_forgetting_an_empty_path_keeps_every_merge_base(self):
        """Fails: forget('') builds the prefix '/', which matches every absolute path, so it drops every file's bases."""
        base = akasa_vfs_ancestors.record("/somewhere/a.txt", "kept")
        akasa_vfs_ancestors.forget("")
        akasa_vfs_ancestors.forget("/")
        self.assertEqual(akasa_vfs_ancestors.lookup("/somewhere/a.txt", base), "kept")

    def test_an_absolute_path_object_and_its_string_share_merge_bases(self):
        """Fails: an absolute Path is used as the key unchanged, so a base recorded under Path('/x') is not found
        under '/x'."""
        target = self.root / "alpha" / "p.txt"
        base = record_vfs_ancestor("default", target, "text")
        self.assertEqual(lookup_vfs_ancestor("default", target.as_posix(), base), "text")

    def test_bulk_tickets_line_up_with_the_operations_given(self):
        """Fails: items the bulk doesn't queue (read-only ws:// targets, protected targets) are dropped from
        `tickets`, so every later ticket sits at the wrong index; and a bulk with nothing left is still queued."""
        ops = [
            {"action": "save", "filepath": "ws://other/x.txt", "content": "no"},
            {"action": "save", "filepath": "vfs://alpha/kept.txt", "content": "yes"},
        ]
        body, _status = execute_vfs_bulk("default", ops)
        self.assertEqual(len(body["tickets"]), 2)
        self.assertIsNone(body["tickets"][0])
        sync_vfs_barrier("default", seqs=body["tickets"])
        self.assertEqual((self.root / "alpha" / "kept.txt").read_text(encoding="utf-8"), "yes")
        with patch.object(akasa_vfs, "_enqueue_vfs_write") as enqueue:
            body, _status = execute_vfs_bulk("default", ops[:1])
        enqueue.assert_not_called()
        self.assertEqual(body["tickets"], [None])

    def test_unreached_bulk_operations_say_they_were_not_run(self):
        """Fails: every op after the failed one is recorded with the failed op's error, as if it had failed itself."""
        ops = [{"action": "save", "filepath": f"vfs://alpha/n{i}.txt", "content": "x"} for i in range(3)]
        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_failing("n1.txt", akasa_vfs.atomic_write_text)):
            body, _status = execute_vfs_bulk("default", ops)
            with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
                sync_vfs_barrier("default", seqs=body["tickets"])
        failed, unreached = caught.exception.failures
        self.assertIn("disk full", failed["error"])
        self.assertTrue(unreached["error"].startswith("not run"), unreached["error"])
        self.assertIn("vfs://alpha/n1.txt", unreached["error"])

    def test_failed_tickets_are_reported_before_waiting_on_the_event_bus(self):
        """Fails: the barrier waits on the event bus first, so a slow hook turns a failed write into a TimeoutError,
        which callers treat as 'not known to have landed' instead of 'failed'."""
        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_failing("note.txt", akasa_vfs.atomic_write_text)):
            ticket = self._ticket(execute_vfs_save("default", "vfs://alpha/note.txt", "hello"))
            with patch.object(hooks, "sync_event_bus_barrier", side_effect=TimeoutError("slow hook")):
                with self.assertRaises(akasa_vfs.VFSWriteError):
                    sync_vfs_barrier("default", seqs=[ticket])

    def test_a_failure_in_another_workspace_is_reported_without_its_details(self):
        """Fails: tickets are sequential across workspaces, and the barrier hands back any recorded failure, path and
        error text included, whatever workspace asks."""
        akasa_vfs_tickets.record_failed_write(999_999, "other", "vfs://private/keys.json", "boom at /private/keys.json")
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=[999_999])
        [failure] = caught.exception.failures
        self.assertEqual(failure["ticket"], 999_999)
        self.assertNotIn("private", json.dumps(failure))
        self.assertNotIn("private", str(caught.exception))

    def test_a_ticket_passed_twice_is_reported_once(self):
        """Fails: each occurrence of a ticket is reported."""
        akasa_vfs_tickets.record_failed_write(999_998, "default", "vfs://alpha/x.txt", "boom")
        self.assertEqual(len(akasa_vfs_tickets.failed_writes([999_998, 999_998])), 1)

    def test_a_bare_ticket_is_refused_with_a_clear_error(self):
        """Fails: seqs=5 fails deep inside with 'int object is not iterable', after waiting for the queue."""
        with self.assertRaises(TypeError) as caught:
            sync_vfs_barrier("default", seqs=5)
        self.assertIn("list", str(caught.exception))

    def test_vfs_write_error_survives_pickling(self):
        """Fails: OSError's pickling passes the message back as `failures`, which then breaks on str.get."""
        error = akasa_vfs.VFSWriteError([{"ticket": 1, "workspace_id": "default", "filepath": "a", "error": "b"}])
        restored = pickle.loads(pickle.dumps(error))
        self.assertEqual(restored.failures, error.failures)
        self.assertEqual(str(restored), str(error))

    def test_vfs_write_error_is_exported_from_akasa(self):
        """Fails: callers of ctx.sync_vfs_barrier(seqs=...) have to import it from akasa.vfs."""
        self.assertIs(akasa.VFSWriteError, akasa_vfs.VFSWriteError)

    def test_save_physical_accepts_no_data(self):
        """Fails: execute_vfs_save_physical reads data.get(...) before checking that data is a dict. (Round 3: the
        function is the worker's _commit_save now, named for its one caller.)"""
        akasa_vfs._commit_save("default", "vfs://alpha/plain.txt", "body", None)
        self.assertEqual((self.root / "alpha" / "plain.txt").read_text(encoding="utf-8"), "body")

    def test_the_context_barrier_reports_failed_tickets(self):
        """Guard: ctx.sync_vfs_barrier passes tickets through."""
        ctx = ExtensionContext("probe", "default")
        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_failing("note.txt", akasa_vfs.atomic_write_text)):
            ticket = self._ticket(execute_vfs_save("default", "vfs://alpha/note.txt", "hello"))
            with self.assertRaises(akasa_vfs.VFSWriteError):
                ctx.sync_vfs_barrier(seqs=[ticket])

    def test_a_missing_ticket_is_ignored(self):
        """Guard: an unchanged save queues nothing and returns no ticket; passing that None does not raise."""
        sync_vfs_barrier("default", seqs=[None])

    def test_vfs_write_error_is_not_caught_as_a_timeout(self):
        """Guard: callers that only catch (TimeoutError, RuntimeError) let a failed write through to their caller."""
        self.assertFalse(issubclass(akasa_vfs.VFSWriteError, (TimeoutError, RuntimeError)))
        self.assertTrue(issubclass(akasa_vfs.VFSWriteError, OSError))

    def test_reset_forgets_recorded_failures(self):
        """Guard: a kernel reset clears the failure record. (Changed in round 5: it read the record through a ticket
        number never issued, which says nothing about real tickets; it now checks the record itself.)"""
        akasa_vfs_tickets.record_failed_write(999_997, "default", "vfs://alpha/x.txt", "boom")
        akasa.reset_state(cwd=self.root.as_posix(), control_dir=".akasa")
        self.assertNotIn(999_997, akasa_vfs_tickets._FAILED)


class TestTicketsReviewRound2(_Sandbox):
    """Fixes from the second blind round on the write-tickets change (pc48 x7 to x9). Each fails on the first fix
    round's tree for the reason in its docstring, unless it says it is a guard."""

    def _held(self):
        """Holds queued writes until release() is called, so a test can change things between queueing and the worker."""
        held = []
        real = akasa_vfs._enqueue_vfs_write
        patcher = patch.object(akasa_vfs, "_enqueue_vfs_write", side_effect=lambda *a, **k: held.append((a, k)))
        patcher.start()

        def release():
            patcher.stop()
            for a, k in held:
                real(*a, **k)
        return release

    def test_a_response_body_passed_as_tickets_is_refused(self):
        """Fails: a 202 body passed as seqs is iterated as its keys, nothing matches, and a failed write passes."""
        for bad in ({"ticket": 1}, ["12"], [True], [[1]]):
            with self.assertRaises(TypeError, msg=repr(bad)):
                sync_vfs_barrier("default", seqs=bad)

    def test_a_barrier_with_no_workspace_is_scoped_to_default(self):
        """Fails: workspace None turns redaction off (another workspace's path and error come back) and "" redacts the
        default workspace's own failures."""
        akasa_vfs_tickets.record_failed_write(999_996, "other", "vfs://private/a.json", "boom at /private/a.json")
        akasa_vfs_tickets.record_failed_write(999_995, "default", "vfs://alpha/mine.txt", "disk full")
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier(None, seqs=[999_996])
        self.assertNotIn("private", str(caught.exception))
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("", seqs=[999_995])
        self.assertEqual(caught.exception.failures[0]["filepath"], "vfs://alpha/mine.txt")

    def test_a_ticket_older_than_the_record_reads_as_unknown(self):
        """Fails: once a failure is evicted from the bounded record, its ticket reads as succeeded, so a caller (key
        rotation) can act on a write that failed."""
        with patch.object(akasa_vfs_tickets, "MAX_FAILED", 2):
            for t in (900_010, 900_011, 900_012):
                akasa_vfs_tickets.record_failed_write(t, "default", f"vfs://alpha/{t}.txt", "boom")
            unknown = akasa_vfs_tickets.failed_writes([900_010, 900_005], "default")
            self.assertEqual([f["ticket"] for f in unknown], [900_010, 900_005])
            self.assertTrue(all("unknown" in f["error"] for f in unknown))
            self.assertEqual(akasa_vfs_tickets.failed_writes([900_013], "default"), [])

    def test_a_redacted_failure_names_its_ticket(self):
        """Fails: a failure from another workspace prints as 'None (...)'."""
        akasa_vfs_tickets.record_failed_write(999_994, "other", "vfs://x/y.txt", "boom")
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=[999_994])
        self.assertIn("999994", str(caught.exception))
        self.assertNotIn("None (", str(caught.exception))

    def test_a_bulk_queues_only_what_it_staged(self):
        """Fails: items with no path, a move with no destination, or an unknown action are queued with no ticket; the
        unknown action is even run as a save."""
        ops = [
            {"action": "frobnicate", "filepath": "vfs://alpha/odd.txt", "content": "no"},
            {"action": "save", "filepath": "", "content": "no"},
            {"action": "move", "filepath": "vfs://alpha/odd.txt"},
            {"action": "save", "filepath": "vfs://alpha/real.txt", "content": "yes"},
        ]
        body, _status = execute_vfs_bulk("default", ops)
        self.assertEqual(body["tickets"][:3], [None, None, None])
        self.assertEqual(len(body["operations"]), 1)
        sync_vfs_barrier("default", seqs=body["tickets"])
        self.assertFalse((self.root / "alpha" / "odd.txt").exists())
        self.assertEqual((self.root / "alpha" / "real.txt").read_text(encoding="utf-8"), "yes")

    def test_a_move_whose_destination_does_not_resolve_says_so(self):
        """Fails: the skip message says the source is missing when only the destination failed to resolve. Since file
        identity (0.16) the move is refused when asked for, naming the destination alone."""
        (self.root / "alpha" / "here.txt").write_text("x", encoding="utf-8")
        resolver = _unresolvable("nowhere.txt", akasa_vfs._resolve_physical_path)
        with patch.object(akasa_vfs, "_resolve_physical_path", side_effect=resolver):
            body, status = execute_vfs_move("default", "vfs://alpha/here.txt", "vfs://alpha/nowhere.txt")
        self.assertEqual(status, 400, body)
        self.assertEqual([r["filepath"] for r in body["refused"]], ["vfs://alpha/nowhere.txt"])
        self.assertEqual((self.root / "alpha" / "here.txt").read_text(encoding="utf-8"), "x")

    def test_a_move_stages_both_paths_under_its_ticket(self):
        """Fails: the source is staged under one sequence number and the destination under the next, so a write to the
        source queued in between can be cleared by the move's cleanup."""
        (self.root / "alpha" / "m.txt").write_text("x", encoding="utf-8")
        release = self._held()
        try:
            ticket = self._ticket(execute_vfs_move("default", "vfs://alpha/m.txt", "vfs://alpha/n.txt"))
            src = (self.root / "alpha" / "m.txt").as_posix()
            dest = (self.root / "alpha" / "n.txt").as_posix()
            self.assertEqual(akasa_vfs._VFS_PENDING_WRITES[src][0], ticket)
            self.assertEqual(akasa_vfs._VFS_PENDING_WRITES[dest][0], ticket)
        finally:
            release()
        sync_vfs_barrier("default", seqs=[ticket])

    def test_a_write_whose_path_stops_resolving_is_not_served_after_the_barrier(self):
        """Fails: the worker re-resolves a failed write's paths to clear them; a path that stopped resolving after it
        was queued is never cleared, so readers keep seeing a write that never happened."""
        target = (self.root / "alpha" / "late.txt").as_posix()
        release = self._held()
        ticket = self._ticket(execute_vfs_save("default", "vfs://alpha/late.txt", "never written"))
        resolver = _unresolvable("late.txt", akasa_vfs._resolve_physical_path)
        with patch.object(akasa_vfs, "_resolve_physical_path", side_effect=resolver):
            release()
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=[ticket])
        self.assertFalse(akasa_vfs.has_pending_vfs_write(target))

    def test_a_refused_config_write_raises_and_is_not_cached(self):
        """Fails: a refused write returns None, the same answer as an unchanged file, and its data is cached, so the
        next load serves data that is not on disk. (The person's decision, 12-13: refusals raise.)"""
        path = self.root / "alpha" / "conf.json"
        path.write_text(json.dumps({"v": "disk"}), encoding="utf-8")
        self.assertEqual(load_json_config(path.as_posix(), {}), {"v": "disk"})
        for refusal in ({"status": "error", "message": "refused"}, ({"status": "error", "message": "refused"}, 403)):
            with patch.object(akasa_state, "execute_vfs_save", return_value=refusal):
                with self.assertRaises(akasa.VFSWriteRefused):
                    save_json_config(path.as_posix(), {"v": "refused"})
        self.assertEqual(load_json_config(path.as_posix(), {}), {"v": "disk"})

    def test_a_held_config_write_raises_and_is_not_cached(self):
        """Fails: a write the host held for confirmation returns None, as if it were on disk, and is cached."""
        path = self.root / "alpha" / "held.json"
        path.write_text(json.dumps({"v": "disk"}), encoding="utf-8")
        held = {"status": "pending_confirmation", "change_id": "c1", "message": "waits for a person"}
        with patch.object(akasa_state, "execute_vfs_save", return_value=held):
            with self.assertRaises(akasa.VFSWriteHeld) as caught:
                save_json_config(path.as_posix(), {"v": "held"})
        self.assertEqual(caught.exception.body["change_id"], "c1")
        self.assertIsInstance(caught.exception, akasa.VFSWriteNotLanded)
        self.assertEqual(load_json_config(path.as_posix(), {}), {"v": "disk"})

    def test_an_unchanged_config_write_returns_no_ticket(self):
        """Guard: a file that already holds the data needs no write; None means it is on disk."""
        path = self.root / "alpha" / "same.json"
        save_json_config(path.as_posix(), {"v": 1})
        sync_vfs_barrier("default")
        self.assertIsNone(save_json_config(path.as_posix(), {"v": 1}))

    def test_write_outcome_errors_survive_pickling(self):
        """Fails: VFSWriteRefused and VFSWriteHeld don't exist."""
        for error in (akasa.VFSWriteRefused({"status": "error", "message": "no"}), akasa.VFSWriteHeld({"status": "pending_confirmation"})):
            restored = pickle.loads(pickle.dumps(error))
            self.assertEqual(restored.body, error.body)

    def test_a_settings_save_failure_is_answered_by_kind(self):
        """Fails: the settings route answers every failure with 500 and the exception text, which for a failed write
        carries its physical path."""
        from_settings = akasa_http_answers.write_failure_answer  # round 3: one answer for every route
        self.assertEqual(from_settings(akasa.VFSWriteHeld({"status": "pending_confirmation"}))[1], 202)
        self.assertEqual(from_settings(akasa.VFSWriteRefused({"status": "error", "message": "no"}))[1], 403)
        body, status = from_settings(akasa.VFSWriteError([{"ticket": 1, "workspace_id": "default", "filepath": "/srv/x/secret.json", "error": "disk full"}]))
        self.assertEqual(status, 500)
        self.assertNotIn("secret.json", json.dumps(body))

    def test_a_save_that_cannot_remove_its_old_file_keeps_the_old_files_merge_bases(self):
        """Fails: a save with delete_source hands the old file's merge bases to the new path before removing the old
        file; when the remove fails, the old file is still on disk without them."""
        old = self.root / "alpha" / "old.txt"
        old.write_text("base", encoding="utf-8")
        base = record_vfs_ancestor("default", old.as_posix(), "base")
        real_remove = os.remove

        def _remove(path, *a, **k):
            if str(path).endswith("old.txt"):
                raise OSError("busy")
            return real_remove(path, *a, **k)

        with patch.object(akasa_vfs.os, "remove", side_effect=_remove):
            ticket = self._ticket(execute_vfs_save("default", "vfs://alpha/new.txt", "base", data={"delete_source": "vfs://alpha/old.txt"}))
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual(lookup_vfs_ancestor("default", old.as_posix(), base), "base")

    def test_merge_base_paths_are_normalised(self):
        """Fails: record('') keeps an entry that forget('') won't drop; forget() of a Path raises; moving a file with
        no recorded versions onto one that has them keeps the overwritten file's versions."""
        akasa_vfs_ancestors.record("", "orphan")
        self.assertNotIn("", akasa_vfs_ancestors._CACHE)
        akasa_vfs_ancestors.forget(Path("/somewhere/else"))
        base = akasa_vfs_ancestors.record("/d/dest.txt", "old dest")
        akasa_vfs_ancestors.relocate("/d/src.txt", "/d/dest.txt")
        self.assertIsNone(akasa_vfs_ancestors.lookup("/d/dest.txt", base))


class TestTicketsReviewRound3(_Sandbox):
    """Fixes from the third blind round (pc48 x10 to x12). Each fails on the second fix round's tree for the reason in
    its docstring, unless it says it is a guard."""

    def _held(self):
        held = []
        real = akasa_vfs._enqueue_vfs_write
        patcher = patch.object(akasa_vfs, "_enqueue_vfs_write", side_effect=lambda *a, **k: held.append((a, k)))
        patcher.start()

        def release():
            patcher.stop()
            for a, k in held:
                real(*a, **k)
        return release

    def _protect(self, *targets):
        saved = set(akasa_vfs._PROTECTED_VFS_TARGETS)
        self.addCleanup(lambda: (akasa_vfs._PROTECTED_VFS_TARGETS.clear(), akasa_vfs._PROTECTED_VFS_TARGETS.update(saved)))
        akasa_vfs.register_protected_vfs_targets(*targets)

    def test_a_bulk_save_cannot_remove_a_protected_file_through_delete_source(self):
        """Fails (since 0.14.0): a bulk save checks its filepath and dest_path against the protected targets, but not
        its delete_source, which the worker then removes."""
        guarded = self.root / "alpha" / "guarded.txt"
        guarded.write_text("keep me", encoding="utf-8")
        self._protect(("alpha", "guarded.txt"))
        body, _status = execute_vfs_bulk("default", [{"action": "save", "filepath": "vfs://alpha/new.txt", "content": "x",
                                                      "delete_source": "vfs://alpha/guarded.txt"}])
        sync_vfs_barrier("default")
        self.assertEqual(guarded.read_text(encoding="utf-8"), "keep me")
        self.assertEqual(body["tickets"], [None])

    def test_a_save_identical_to_a_queued_write_gets_its_own_ticket(self):
        """Fails on fix round 2: a save identical to a write still in the queue returned no ticket, which means 'on
        disk'. (Changed in round 4: round 3 returned the queued write's ticket, but that write may not be queued yet
        when a second caller's barrier runs, so the second save now queues and gets a ticket of its own.)"""
        release = self._held()
        try:
            first = self._ticket(execute_vfs_save("default", "vfs://alpha/twice.txt", "same"))
            second = self._ticket(execute_vfs_save("default", "vfs://alpha/twice.txt", "same"))
            self.assertNotEqual(second, first)
        finally:
            release()
        sync_vfs_barrier("default", seqs=[first, second])
        self.assertEqual((self.root / "alpha" / "twice.txt").read_text(encoding="utf-8"), "same")

    def test_a_config_write_is_cached_only_under_its_own_pending_token(self):
        """Fails: save_json_config caches the data under whatever revision the read returns; if the worker already
        failed the write and cleared it, that is the old file's revision, and the next load serves data not on disk."""
        path = self.root / "alpha" / "race.json"
        path.write_text(json.dumps({"v": "disk"}), encoding="utf-8")
        self.assertEqual(load_json_config(path.as_posix(), {}), {"v": "disk"})
        with patch.object(akasa_state, "execute_vfs_save", return_value={"status": "accepted", "ticket": 987_654}):
            self.assertEqual(save_json_config(path.as_posix(), {"v": "lost"}), 987_654)
        self.assertEqual(load_json_config(path.as_posix(), {}), {"v": "disk"})

    def test_a_refusal_by_status_code_is_a_refusal(self):
        """Fails: a (body, 403) answer whose body doesn't say status 'error' is read as held, not refused."""
        path = self.root / "alpha" / "denied.json"
        with patch.object(akasa_state, "execute_vfs_save", return_value=({"status": "denied", "message": "no"}, 403)):
            with self.assertRaises(akasa.VFSWriteRefused):
                save_json_config(path.as_posix(), {"v": 1})

    def test_writes_that_name_no_file_are_refused_without_a_ticket(self):
        """Fails: an empty path, a move with no destination, or an unknown action gets a ticket, and the worker then
        does nothing (or saves), so the barrier reports a write that never happened."""
        answers = [
            execute_vfs_save("default", "", "x"),
            execute_vfs_save("default", "vfs://alpha/odd.txt", "x", data={"action": "frobnicate"}),
            execute_vfs_delete("default", ""),
            execute_vfs_move("default", "vfs://alpha/odd.txt", ""),
            execute_vfs_move("default", "", "vfs://alpha/odd2.txt"),
        ]
        for answer in answers:
            body = answer[0] if isinstance(answer, tuple) else answer
            self.assertEqual(body.get("status"), "error", body)
            self.assertIsNone(body.get("ticket"), body)
        sync_vfs_barrier("default")
        self.assertFalse((self.root / "alpha" / "odd.txt").exists())

    def test_tickets_are_positive_and_issued(self):
        """Fails: ticket 0 passes as succeeded, a negative ticket reads as 'unknown' with nothing dropped, and a ticket
        never issued passes as succeeded."""
        for bad in ([0], [-1]):
            with self.assertRaises(TypeError, msg=repr(bad)):
                sync_vfs_barrier("default", seqs=bad)
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=[akasa_vfs_view.last_ticket() + 1000])
        self.assertIn("never issued", caught.exception.failures[0]["error"])

    def test_a_failure_recorded_without_a_workspace_belongs_to_default(self):
        """Fails: a failure recorded under '' (an entry point called with no workspace) is redacted from the default
        workspace's own barrier."""
        akasa_vfs_tickets.record_failed_write(akasa_vfs._stage_pending_write(None, None), "", "vfs://alpha/x.txt", "boom")
        ticket = akasa_vfs_view.last_ticket()
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual(caught.exception.failures[0]["filepath"], "vfs://alpha/x.txt")

    def test_a_save_that_removes_its_old_file_keeps_the_new_content_as_a_merge_base(self):
        """Fails: relocating the old file's bases onto the new path drops the version just recorded for it."""
        (self.root / "alpha" / "was.txt").write_text("old", encoding="utf-8")
        ticket = self._ticket(execute_vfs_save("default", "vfs://alpha/now.txt", "new text", data={"delete_source": "vfs://alpha/was.txt"}))
        sync_vfs_barrier("default", seqs=[ticket])
        now = (self.root / "alpha" / "now.txt").as_posix()
        self.assertEqual(lookup_vfs_ancestor("default", now, akasa_vfs.compute_vfs_sha256("new text")), "new text")

    def test_a_failed_delete_keeps_the_files_merge_bases(self):
        """Fails: the delete forgets the file's merge bases before removing it; when the remove fails, the file is
        still there without them."""
        keep = self.root / "alpha" / "stay.txt"
        keep.write_text("base", encoding="utf-8")
        base = record_vfs_ancestor("default", keep.as_posix(), "base")
        with patch.object(akasa_vfs.os, "remove", side_effect=_failing("stay.txt", os.remove)):
            ticket = self._ticket(execute_vfs_delete("default", "vfs://alpha/stay.txt"))
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual(lookup_vfs_ancestor("default", keep.as_posix(), base), "base")

    def test_moving_a_directory_moves_its_files_merge_bases(self):
        """Fails: relocate moves only the directory's own key, orphaning its files' merge bases."""
        base = akasa_vfs_ancestors.record("/d/sub/a.txt", "inner")
        akasa_vfs_ancestors.relocate("/d/sub", "/d/moved")
        self.assertEqual(akasa_vfs_ancestors.lookup("/d/moved/a.txt", base), "inner")
        self.assertIsNone(akasa_vfs_ancestors.lookup("/d/sub/a.txt", base))

    def test_a_path_that_does_not_resolve_keeps_no_merge_base(self):
        """Fails: an unresolvable URI's content is kept under the bare URI, shared by every workspace."""
        resolver = _unresolvable("nomount.txt", akasa_vfs._resolve_physical_path)
        with patch.object(akasa_vfs, "_resolve_physical_path", side_effect=resolver):
            record_vfs_ancestor("default", "vfs://beta/nomount.txt", "private")
        self.assertFalse(any("nomount" in k for k in akasa_vfs_ancestors._CACHE))

    def test_a_drive_root_names_no_file(self):
        """Fails: forget('C:/') keys as 'C:' and drops every merge base on the drive."""
        base = akasa_vfs_ancestors.record("C:/work/a.txt", "kept")
        akasa_vfs_ancestors.forget("C:/")
        self.assertEqual(akasa_vfs_ancestors.lookup("C:/work/a.txt", base), "kept")

    def test_the_commit_step_is_named_for_its_one_caller(self):
        """Fails: the worker's commit step is named like a public entry point (execute_vfs_save_physical), which
        reviewers read as public API."""
        self.assertTrue(hasattr(akasa_vfs, "_commit_save"))
        self.assertFalse(hasattr(akasa_vfs, "execute_vfs_save_physical"))

    def test_a_failed_write_is_answered_by_kind(self):
        """Fails: there is one answer for write failures on every route, not only settings; an authority refusal
        inside a settings save was a 500."""
        answer = akasa_http_answers.write_failure_answer
        self.assertEqual(answer(akasa.VFSWriteHeld({"status": "pending_confirmation"}))[1], 202)
        self.assertEqual(answer(akasa.VFSWriteRefused({"status": "error", "message": "no"}))[1], 403)
        self.assertEqual(answer(akasa_context.AuthorityRefusal("no"))[1], 403)
        body, status = answer(akasa.VFSWriteError([{"ticket": 1, "workspace_id": "default", "filepath": "/srv/x/secret.json", "error": "disk"}]))
        self.assertEqual(status, 500)
        self.assertNotIn("secret.json", json.dumps(body))
        with self.assertRaises(akasa_context.MissingOriginError):
            answer(akasa_context.MissingOriginError("bug"))


class TestTicketsReviewRound4(_Sandbox):
    """Fixes from the fourth blind round (pc48 x13 to x15). Each fails on the third fix round's tree for the reason in
    its docstring, unless it says it is a guard."""

    def _held(self):
        held = []
        real = akasa_vfs._enqueue_vfs_write
        patcher = patch.object(akasa_vfs, "_enqueue_vfs_write", side_effect=lambda *a, **k: held.append((a, k)))
        patcher.start()

        def release():
            patcher.stop()
            for a, k in held:
                real(*a, **k)
        return release

    def test_a_ws_delete_source_is_refused(self):
        """Fails (since 0.14.0): a save refuses a ws:// filepath but not a ws:// delete_source, which the commit step
        then removes in the other workspace."""
        body = execute_vfs_save("default", "vfs://alpha/new.txt", "x", data={"delete_source": "ws://other/vfs/peer.txt"})
        self.assertEqual(body.get("status"), "error", body)
        self.assertIsNone(body.get("ticket"))

    def test_a_config_write_with_no_ticket_is_cached_only_if_the_disk_holds_it(self):
        """Fails: with no ticket, save_json_config caches its data under whatever revision the read returns, even one
        holding other content (a newer write, or a handler's answer that doesn't match the disk)."""
        path = self.root / "alpha" / "other.json"
        path.write_text(json.dumps({"v": "disk"}), encoding="utf-8")
        self.assertEqual(load_json_config(path.as_posix(), {}), {"v": "disk"})
        with patch.object(akasa_state, "execute_vfs_save", return_value={"status": "accepted"}):
            self.assertIsNone(save_json_config(path.as_posix(), {"v": "not on disk"}))
        self.assertEqual(load_json_config(path.as_posix(), {}), {"v": "disk"})

    def test_a_refusal_keeps_its_status_code(self):
        """Fails: every refusal is answered 403, losing the handler's own code (404, 409, 429). (Changed in round 4b:
        the round-4 version patched execute_vfs_save to return a (body, code) tuple it never returns; this one goes
        through a real protected-write handler, whose code execute_vfs_save used to drop.)"""
        target = self.root / "alpha" / "locked.json"
        saved = set(akasa_vfs._PROTECTED_VFS_TARGETS)
        self.addCleanup(lambda: (akasa_vfs._PROTECTED_VFS_TARGETS.clear(), akasa_vfs._PROTECTED_VFS_TARGETS.update(saved)))
        akasa_vfs.register_protected_vfs_targets(("alpha", "locked.json"))
        akasa_vfs.set_protected_write_handler(lambda request: ({"status": "error", "message": "conflict"}, 409))
        self.addCleanup(lambda: akasa_vfs.set_protected_write_handler(None))
        with self.assertRaises(akasa.VFSWriteRefused) as caught:
            save_json_config(target.as_posix(), {"v": 1})
        self.assertEqual(caught.exception.status_code, 409)
        self.assertEqual(akasa_http_answers.write_failure_answer(caught.exception)[1], 409)
        restored = pickle.loads(pickle.dumps(caught.exception))
        self.assertEqual(restored.status_code, 409)
        self.assertEqual(akasa_http_answers.write_failure_answer(akasa.VFSWriteRefused({"status": "error"}))[1], 403)

    def test_an_unexpected_error_is_answered_without_its_text(self):
        """Fails: any other exception's text (which can hold a host path) goes into the 500 body; and the log line
        reads 'NoneType: None' when the answer is built outside an except block."""
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            body, status = akasa_http_answers.write_failure_answer(RuntimeError("cannot open /srv/private/key"))
        self.assertEqual(status, 500)
        self.assertNotIn("/srv/private", json.dumps(body))
        self.assertIn("RuntimeError", out.getvalue())
        self.assertNotIn("NoneType: None", out.getvalue())

    def test_a_ticket_from_before_a_reset_has_no_known_outcome(self):
        """Fails: a reset clears the failure record but ticket numbers carry on, so a ticket that failed before the
        reset reads as succeeded after it."""
        with patch.object(akasa_vfs, "atomic_write_text", side_effect=_failing("note.txt", akasa_vfs.atomic_write_text)):
            ticket = self._ticket(execute_vfs_save("default", "vfs://alpha/note.txt", "hello"))
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=[ticket])
        akasa.reset_state(cwd=self.root.as_posix(), control_dir=".akasa")
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=[ticket])
        self.assertIn("unknown", caught.exception.failures[0]["error"])

    def test_a_bytearray_is_not_a_list_of_tickets(self):
        """Fails: a bytearray is iterated as ticket numbers."""
        with self.assertRaises(TypeError):
            sync_vfs_barrier("default", seqs=bytearray(b"\x01"))

    def test_a_save_whose_old_file_does_not_resolve_writes_nothing(self):
        """Fails: the commit step writes the new file, then quietly skips removing an old file whose path doesn't
        resolve, so half the save lands and the ticket passes."""
        resolver = _unresolvable("lost.txt", akasa_vfs._resolve_physical_path)
        release = self._held()
        ticket = self._ticket(execute_vfs_save("default", "vfs://alpha/fresh.txt", "x", data={"delete_source": "vfs://alpha/lost.txt"}))
        with patch.object(akasa_vfs, "_resolve_physical_path", side_effect=resolver):
            release()
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=[ticket])
        self.assertFalse((self.root / "alpha" / "fresh.txt").exists())

    def test_save_json_config_refuses_an_empty_path(self):
        """Fails: an empty path becomes '.' and a doomed write is queued with a ticket."""
        with self.assertRaises(ValueError):
            save_json_config("", {"v": 1})


class TestTicketsReviewRound4b(_Sandbox):
    """Fixes found by the fresh-agent checks of fix round 4 (Fable and Opus, before the patch went out). Each fails on
    the round-4 tree for the reason in its docstring."""

    def _held(self):
        held = []
        real = akasa_vfs._enqueue_vfs_write
        patcher = patch.object(akasa_vfs, "_enqueue_vfs_write", side_effect=lambda *a, **k: held.append((a, k)))
        patcher.start()

        def release():
            patcher.stop()
            for a, k in held:
                real(*a, **k)
        return release

    def test_a_ws_target_is_refused_however_it_is_spelled(self):
        """Fails: the read-only check compares the raw string with 'ws://', but the URI parser lower-cases the scheme
        and strips spaces, so 'WS://' or ' ws://' reaches the other workspace (a save's delete_source removes a file
        there)."""
        answers = [
            execute_vfs_save("default", "WS://other/vfs/a.txt", "x"),
            execute_vfs_save("default", "vfs://alpha/n.txt", "x", data={"delete_source": " ws://other/vfs/b.txt"}),
            execute_vfs_delete("default", "Ws://other/vfs/c.txt"),
            execute_vfs_move("default", "vfs://alpha/n.txt", " WS://other/vfs/d.txt"),
        ]
        for answer in answers:
            body = answer[0] if isinstance(answer, tuple) else answer
            self.assertEqual(body.get("status"), "error", body)
            self.assertIsNone(body.get("ticket"))
        body, _status = execute_vfs_bulk("default", [{"action": "save", "filepath": "vfs://alpha/m.txt", "content": "x",
                                                      "delete_source": "WS://other/vfs/e.txt"}])
        self.assertEqual(body["tickets"], [None])

    def test_a_context_save_identical_to_a_queued_write_gets_its_own_ticket(self):
        """Fails: ctx.vfs.save runs its own idempotency check, which reads the pending overlay, so a save identical
        to a queued write answers 'unchanged' with no ticket (meaning 'on disk') before execute_vfs_save's rule runs."""
        release = self._held()
        try:
            first = self._ticket(execute_vfs_save("default", "vfs://alpha/ctx.txt", "same"))
            second = VFSTransaction("default").save("vfs://alpha/ctx.txt", "same")
            self.assertIsNotNone(second.get("ticket"), second)
            self.assertNotEqual(second.get("ticket"), first)
        finally:
            release()
        sync_vfs_barrier("default", seqs=[first, second["ticket"]])

    def test_a_save_under_a_queued_directory_delete_is_queued(self):
        """Fails (since 0.14.0): a save of content matching the disk is skipped while a delete of its parent directory
        is queued, so the delete then removes the file the caller was told was saved."""
        folder = self.root / "alpha" / "d"
        folder.mkdir()
        (folder / "f.txt").write_text("x", encoding="utf-8")
        release = self._held()
        try:
            gone = self._ticket(execute_vfs_delete("default", "vfs://alpha/d"))
            again = execute_vfs_save("default", "vfs://alpha/d/f.txt", "x")
            self.assertIsNotNone(again.get("ticket"), again)
        finally:
            release()
        sync_vfs_barrier("default", seqs=[gone, again["ticket"]])
        self.assertEqual((folder / "f.txt").read_text(encoding="utf-8"), "x")

    def test_save_json_config_refuses_an_empty_path_object(self):
        """Fails: Path('') becomes '.' and a doomed write is queued; only '' and None were refused."""
        with self.assertRaises(ValueError):
            save_json_config(Path(""), {"v": 1})


class TestTicketsReviewRound4c(_Sandbox):
    """Fixes from the second fresh-agent checks of fix round 4 (both said ready; these are their low findings).
    Each fails on the round-4b tree for the reason in its docstring."""

    def _peer_file(self, name):
        """A real file in the read-only ws:// mount's target (ws://default/vfs/<name>)."""
        peer = Path(akasa_vfs._resolve_physical_path(f"ws://default/vfs/{name}", "default"))
        peer.parent.mkdir(parents=True, exist_ok=True)
        peer.write_text("peer", encoding="utf-8")
        return peer

    def test_a_ws_peer_file_survives_every_spelling(self):
        """Guard with teeth (the earlier ws:// tests aimed at a workspace that doesn't exist, so they never showed a
        peer file surviving): a real peer file is left alone however the ws:// path is spelled."""
        peer = self._peer_file("peer.txt")
        for spelling in ("WS://default/vfs/peer.txt", " ws://default/vfs/peer.txt", "Ws://default/vfs/peer.txt"):
            execute_vfs_save("default", "vfs://alpha/n.txt", "x", data={"delete_source": spelling})
            execute_vfs_delete("default", spelling)
            execute_vfs_bulk("default", [{"action": "save", "filepath": "vfs://alpha/m.txt", "content": "x", "delete_source": spelling}])
        sync_vfs_barrier("default")
        self.assertEqual(peer.read_text(encoding="utf-8"), "peer")

    def test_a_context_save_to_ws_is_refused_before_anything_else(self):
        """Fails: ctx.vfs.save checks for an unchanged file (and buffers inside a transaction) before the read-only
        check, so a ws:// save answers 'unchanged' or is buffered and then silently dropped."""
        self._peer_file("same.txt")
        vfs = VFSTransaction("default")
        self.assertEqual(vfs.save("WS://default/vfs/same.txt", "peer").get("status"), "error")
        with self.assertRaises(akasa_vfs.VFSBatchRefused):  # since 0.16 a refusal inside a transaction ends it, nothing written
            with VFSTransaction("default") as tx:
                tx.save("ws://default/vfs/same.txt", "other")

    def test_a_context_save_to_a_protected_file_always_asks_the_handler(self):
        """Fails: ctx.vfs.save answers 'unchanged' for a protected file whose disk already holds the content, without
        asking the host's handler, which execute_vfs_save would ask."""
        target = self.root / "alpha" / "guard.json"
        target.write_text("same", encoding="utf-8")
        saved = set(akasa_vfs._PROTECTED_VFS_TARGETS)
        self.addCleanup(lambda: (akasa_vfs._PROTECTED_VFS_TARGETS.clear(), akasa_vfs._PROTECTED_VFS_TARGETS.update(saved)))
        akasa_vfs.register_protected_vfs_targets(("alpha", "guard.json"))
        asked = []
        akasa_vfs.set_protected_write_handler(lambda request: (asked.append(request), ({"status": "error", "message": "no"}, 409))[1])
        self.addCleanup(lambda: akasa_vfs.set_protected_write_handler(None))
        answer = VFSTransaction("default").save("vfs://alpha/guard.json", "same")
        self.assertEqual(len(asked), 1)
        self.assertEqual((answer[0] if isinstance(answer, tuple) else answer).get("status"), "error")

    def test_a_refusal_with_a_non_dict_body_is_still_a_refusal(self):
        """Fails: a handler answering ('nope', 409) is read as held (202), because only a dict body kept its code."""
        target = self.root / "alpha" / "plain.json"
        saved = set(akasa_vfs._PROTECTED_VFS_TARGETS)
        self.addCleanup(lambda: (akasa_vfs._PROTECTED_VFS_TARGETS.clear(), akasa_vfs._PROTECTED_VFS_TARGETS.update(saved)))
        akasa_vfs.register_protected_vfs_targets(("alpha", "plain.json"))
        akasa_vfs.set_protected_write_handler(lambda request: ("nope", 409))
        self.addCleanup(lambda: akasa_vfs.set_protected_write_handler(None))
        with self.assertRaises(akasa.VFSWriteRefused) as caught:
            save_json_config(target.as_posix(), {"v": 1})
        self.assertEqual(caught.exception.status_code, 409)

    def test_save_json_config_refuses_blank_and_parent_paths(self):
        """Fails: ' ' and '..' still queue a write that can only fail."""
        for bad in (" ", ".."):
            with self.assertRaises(ValueError, msg=repr(bad)):
                save_json_config(bad, {"v": 1})

    def test_the_answer_says_when_an_earlier_write_also_failed(self):
        """Fails: when a held or refused write is raised with an earlier write's failure as its cause, the HTTP answer
        says nothing about the earlier write (which the caller was told stays written)."""
        held = akasa.VFSWriteHeld({"status": "pending_confirmation", "change_id": "c7"})
        held.__cause__ = akasa.VFSWriteError([{"ticket": 1, "workspace_id": "default", "filepath": "/srv/x/host.json", "error": "disk"}])
        held.earlier_writes = "failed"  # as SettingsManager.update marks it (the checks' tightening: not inferred from __cause__)
        body, status = akasa_http_answers.write_failure_answer(held)
        self.assertEqual(status, 202)
        self.assertEqual(body["change_id"], "c7")
        self.assertIn("earlier write in this request failed", body.get("also", ""))
        self.assertNotIn("host.json", json.dumps(body))
        unmarked = akasa_context.AuthorityRefusal("not allowed")
        unmarked.__cause__ = RuntimeError("an extension's own error")
        self.assertNotIn("also", akasa_http_answers.write_failure_answer(unmarked)[0], "a cause alone adds nothing")


class TestTicketsReviewRound5(_Sandbox):
    """Fixes from the fifth blind round (pc48 x16 to x18). Each fails on the fourth fix round's tree for the reason in
    its docstring."""

    def _protect(self, name):
        saved = set(akasa_vfs._PROTECTED_VFS_TARGETS)
        self.addCleanup(lambda: (akasa_vfs._PROTECTED_VFS_TARGETS.clear(), akasa_vfs._PROTECTED_VFS_TARGETS.update(saved)))
        akasa_vfs.register_protected_vfs_targets(("alpha", name))

    def test_a_context_save_checks_who_may_write_before_saying_unchanged(self):
        """Fails (since 0.14.0): ctx.vfs.save answers 'unchanged' before the public-origin and configuration checks,
        so a caller who may not write a file can learn whether it holds a given text."""
        target = self.root / "alpha" / "known.txt"
        target.write_text("guess", encoding="utf-8")
        with akasa_context.execution_frame(workspace_id="default", origin="public"):
            answer = VFSTransaction("default").save("vfs://alpha/known.txt", "guess")
        self.assertEqual(answer.get("status"), "error", answer)
        refuse = lambda *paths: (_ for _ in ()).throw(akasa_context.AuthorityRefusal("may not write"))
        with patch.object(akasa_vfs_guard, "_authorize_write", side_effect=refuse):  # the door's gate (0.16)
            with self.assertRaises(akasa_context.AuthorityRefusal):
                VFSTransaction("default").save("vfs://alpha/known.txt", "guess")

    def test_a_context_save_with_a_delete_action_is_not_unchanged(self):
        """Fails: ctx.vfs.save with action 'delete' and content equal to the disk answers 'unchanged' and deletes
        nothing."""
        target = self.root / "alpha" / "bye.txt"
        target.write_text("same", encoding="utf-8")
        answer = VFSTransaction("default").save("vfs://alpha/bye.txt", "same", data={"action": "delete"})
        self.assertIsNotNone(answer.get("ticket"), answer)
        sync_vfs_barrier("default", seqs=[answer["ticket"]])
        self.assertFalse(target.exists())

    def test_moving_a_file_into_a_folder_keeps_the_folders_merge_bases(self):
        """Fails (from round 3): a move into an existing folder hands the file's merge bases to the folder's path and
        drops those of every file already in the folder."""
        folder = self.root / "alpha" / "box"
        folder.mkdir()
        (folder / "inner.txt").write_text("inner", encoding="utf-8")
        src = self.root / "alpha" / "loose.txt"
        src.write_text("loose", encoding="utf-8")
        inner_base = record_vfs_ancestor("default", (folder / "inner.txt").as_posix(), "inner")
        loose_base = record_vfs_ancestor("default", src.as_posix(), "loose")
        ticket = self._ticket(execute_vfs_move("default", "vfs://alpha/loose.txt", "vfs://alpha/box"))
        sync_vfs_barrier("default", seqs=[ticket])
        self.assertTrue((folder / "loose.txt").exists())
        self.assertEqual(lookup_vfs_ancestor("default", (folder / "inner.txt").as_posix(), inner_base), "inner")
        self.assertEqual(lookup_vfs_ancestor("default", (folder / "loose.txt").as_posix(), loose_base), "loose")

    def test_the_handlers_status_code_wins_over_one_in_its_body(self):
        """Fails (from round 4): a handler answering ({..., "status_code": 200}, 409) is read as held, because the
        body's own status_code overrode the handler's code."""
        target = self.root / "alpha" / "odd.json"
        self._protect("odd.json")
        akasa_vfs.set_protected_write_handler(lambda request: ({"status": "pending", "status_code": 200}, 409))
        self.addCleanup(lambda: akasa_vfs.set_protected_write_handler(None))
        with self.assertRaises(akasa.VFSWriteRefused) as caught:
            save_json_config(target.as_posix(), {"v": 1})
        self.assertEqual(caught.exception.status_code, 409)

    def test_the_earlier_failure_is_in_the_log_and_survives_pickling(self):
        """Fails (from round 4): the 'also' note sends readers to the server log, which never got the earlier failure;
        and the earlier_writes mark is lost when the error is pickled."""
        held = akasa.VFSWriteHeld({"status": "pending_confirmation", "change_id": "c9"})
        held.__cause__ = TimeoutError("barrier timed out on ticket 12")
        held.earlier_writes = "unknown"
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            body, status = akasa_http_answers.write_failure_answer(held)
        self.assertEqual(status, 202)
        self.assertIn("barrier timed out on ticket 12", out.getvalue())
        self.assertEqual(pickle.loads(pickle.dumps(held)).earlier_writes, "unknown")
        refused = akasa.VFSWriteRefused({"status": "error"}, status_code=409)
        refused.earlier_writes = "failed"
        self.assertEqual(pickle.loads(pickle.dumps(refused)).earlier_writes, "failed")

    def test_the_barrier_counts_issued_tickets_before_it_waits(self):
        """Fails (from round 4): the barrier read the highest issued ticket after waiting, so a ticket issued during
        the wait (queued behind the barrier, not yet run) passed as succeeded. (Round 5b: the late ticket is issued
        when the barrier queues its sentinel, instead of patching every thread's Event.wait.)"""
        late = []
        queue = akasa_vfs._VFS_WRITE_QUEUE
        real_put = queue.put

        def _put_and_issue(item, *args, **kwargs):
            if isinstance(item, tuple) and isinstance(item[3], dict) and item[3].get("action") == "barrier" and not late:
                late.append(akasa_vfs._stage_pending_write(None, None))  # issued just as the barrier starts to wait
            return real_put(item, *args, **kwargs)

        future = akasa_vfs_view.last_ticket() + 1
        with patch.object(queue, "put", side_effect=_put_and_issue):
            with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
                sync_vfs_barrier("default", seqs=[future])
        self.assertEqual(late, [future])
        self.assertIn("never issued", caught.exception.failures[0]["error"])

    def test_paths_of_only_spaces_are_refused_without_a_ticket(self):
        """Fails: '   ' is not an empty string, so save, delete and move issue a ticket for a write that can only
        fail."""
        for answer in (execute_vfs_save("default", "   ", "x", data={"is_absolute_artifact": True}),
                       execute_vfs_delete("default", "   "), execute_vfs_move("default", "vfs://alpha/a.txt", "  ")):
            body = answer[0] if isinstance(answer, tuple) else answer
            self.assertEqual(body.get("status"), "error", body)
            self.assertIsNone(body.get("ticket"))

    def test_a_bulk_accepts_a_generator(self):
        """Fails (since 0.14.0): the bulk walks its operations twice, so a generator is used up by the first pass and
        nothing is queued."""
        body, _status = execute_vfs_bulk("default", (op for op in [{"action": "save", "filepath": "vfs://alpha/gen.txt", "content": "g"}]))
        sync_vfs_barrier("default", seqs=body["tickets"])
        self.assertEqual((self.root / "alpha" / "gen.txt").read_text(encoding="utf-8"), "g")

    def test_a_dot_path_names_no_merge_base(self):
        """Fails: Path('') keys as '.', so a merge base is kept for no file."""
        akasa_vfs_ancestors.record(Path(""), "nowhere")
        self.assertNotIn(".", akasa_vfs_ancestors._CACHE)

    def test_a_transaction_refuses_ws_deletes_and_moves_at_once(self):
        """Fails: inside a transaction a ws:// delete or move is buffered (and dropped at the end) instead of refused
        like a ws:// save."""
        for step in (lambda tx: tx.delete("WS://default/vfs/peer.txt"),  # since 0.16 the refusal ends the transaction
                     lambda tx: tx.move("vfs://alpha/a.txt", " ws://default/vfs/peer.txt")):
            with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
                with VFSTransaction("default") as tx:
                    step(tx)
            self.assertEqual(caught.exception.refused[0]["kind"], "read_only")


class TestTicketsReviewRound5b(_Sandbox):
    """Fixes from the fresh-agent checks of fix round 5 (Fable and Opus). Each fails on the round-5 tree for the reason
    in its docstring."""

    def _protect(self, name):
        saved = set(akasa_vfs._PROTECTED_VFS_TARGETS)
        self.addCleanup(lambda: (akasa_vfs._PROTECTED_VFS_TARGETS.clear(), akasa_vfs._PROTECTED_VFS_TARGETS.update(saved)))
        akasa_vfs.register_protected_vfs_targets(("alpha", name))

    def test_a_folder_moved_onto_itself_keeps_its_merge_bases(self):
        """Fails (from round 5): a folder moved onto itself is renamed in place, but its files' merge bases were filed
        under the folder inside itself (box/box/...), paths that don't exist."""
        folder = self.root / "alpha" / "box"
        folder.mkdir()
        (folder / "inner.txt").write_text("inner", encoding="utf-8")
        base = record_vfs_ancestor("default", (folder / "inner.txt").as_posix(), "inner")
        ticket = self._ticket(execute_vfs_move("default", "vfs://alpha/box", "vfs://alpha/box"))
        sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual(lookup_vfs_ancestor("default", (folder / "inner.txt").as_posix(), base), "inner")

    def test_bulk_paths_of_only_spaces_are_not_queued(self):
        """Fails: a bulk item whose path is only spaces gets a ticket for a write that can only fail."""
        body, _status = execute_vfs_bulk("default", [{"action": "save", "filepath": "   ", "content": "x"},
                                                     {"action": "delete", "filepath": "  "},
                                                     {"action": "move", "filepath": "vfs://alpha/a.txt", "dest_path": " "}])
        self.assertEqual(body["tickets"], [None, None, None])

    def test_the_handlers_code_wins_on_every_path(self):
        """Fails: a body's own status_code still beat the handler's code below 400 (a held 202 read as a 403 refusal),
        and in both bulk paths at any code."""
        target = self.root / "alpha" / "held.json"
        self._protect("held.json")
        akasa_vfs.set_protected_write_handler(lambda request: ({"status": "pending", "status_code": 403}, 202))
        self.addCleanup(lambda: akasa_vfs.set_protected_write_handler(None))
        with self.assertRaises(akasa.VFSWriteHeld):
            save_json_config(target.as_posix(), {"v": 1})
        akasa_vfs.set_protected_write_handler(lambda request: ({"status": "pending", "status_code": 200}, 409))
        body, _status = execute_vfs_bulk("default", [{"action": "save", "filepath": "vfs://alpha/held.json", "content": "x"}])
        self.assertEqual(body["protected"][0]["status_code"], 409)
        with VFSTransaction("default") as tx:  # since 0.16 the in-transaction bulk path hands protected items over at commit
            tx.bulk([{"action": "save", "filepath": "vfs://alpha/held.json", "content": "x"}])
        self.assertEqual(tx.protected[0]["status_code"], 409)

    def test_a_body_alone_gives_its_own_code(self):
        """Fails on round 5b (Fable recheck): a handler answering with a body alone was given 202 as its code, so the
        409 in that body was dropped and its refusal answered 403 (and a held body's 403 read as held)."""
        target = self.root / "alpha" / "bare.json"
        self._protect("bare.json")
        akasa_vfs.set_protected_write_handler(lambda request: {"status": "error", "message": "conflict", "status_code": 409})
        self.addCleanup(lambda: akasa_vfs.set_protected_write_handler(None))
        with self.assertRaises(akasa.VFSWriteRefused) as caught:
            save_json_config(target.as_posix(), {"v": 1})
        self.assertEqual(caught.exception.status_code, 409)
        body, _status = execute_vfs_bulk("default", [{"action": "save", "filepath": "vfs://alpha/bare.json", "content": "x"}])
        self.assertEqual(body["protected"][0]["status_code"], 409)


class TestTicketsReviewRound6(_Sandbox):
    """Small fixes from blind round 6 (x19 to x21), done at once. Each fails on the round-5 tree for the reason in its
    docstring."""

    def test_a_reset_must_say_which_tickets_it_leaves_unknown(self):
        """Fails: reset() with no argument set the unknown-outcome mark to 0, so tickets issued before it read as
        succeeded. Now the mark is required (vfs.reset passes the tickets issued)."""
        with self.assertRaises(TypeError):
            akasa_vfs._tickets.reset()

    def test_a_root_path_names_no_config_file(self):
        """Fails: save_json_config queued a write to a drive root, and turned '/' or a path ending in '..' away only as
        a permission refusal; none of them names a file."""
        for path in ("/", "  /  ", "C:/", "C:\\", "/tmp/a/.."):
            with self.subTest(path=path), self.assertRaises(ValueError):
                save_json_config(path, {"v": 1})

    def test_a_bool_is_not_a_status_code(self):
        """True is never a status code, from a handler's tuple or a body's own status_code. Fails on round 5 for bulk,
        which listed the bool as the item's status_code (save_json_config already ignored it: a guard there)."""
        target = self.root / "alpha" / "flag.json"
        saved = set(akasa_vfs._PROTECTED_VFS_TARGETS)
        self.addCleanup(lambda: (akasa_vfs._PROTECTED_VFS_TARGETS.clear(), akasa_vfs._PROTECTED_VFS_TARGETS.update(saved)))
        akasa_vfs.register_protected_vfs_targets(("alpha", "flag.json"))
        self.addCleanup(lambda: akasa_vfs.set_protected_write_handler(None))
        for answer in (({"status": "error"}, True), {"status": "error", "status_code": True}):
            akasa_vfs.set_protected_write_handler(lambda request, answer=answer: answer)
            with self.subTest(answer=answer), self.assertRaises(akasa.VFSWriteRefused) as caught:
                save_json_config(target.as_posix(), {"v": 1})
            self.assertIsNone(caught.exception.status_code)
        akasa_vfs.set_protected_write_handler(lambda request: ({"status": "error"}, True))
        body, _status = execute_vfs_bulk("default", [{"action": "save", "filepath": "vfs://alpha/flag.json", "content": "x"}])
        self.assertEqual(body["protected"][0]["status_code"], 202)

    def test_an_int_enum_is_a_status_code(self):
        """Fails on round 6's first pass (Fable check): excluding bools with type(code) is int also excluded HTTPStatus,
        so a handler's HTTPStatus.FORBIDDEN refusal read as saved."""
        target = self.root / "alpha" / "enum.json"
        saved = set(akasa_vfs._PROTECTED_VFS_TARGETS)
        self.addCleanup(lambda: (akasa_vfs._PROTECTED_VFS_TARGETS.clear(), akasa_vfs._PROTECTED_VFS_TARGETS.update(saved)))
        akasa_vfs.register_protected_vfs_targets(("alpha", "enum.json"))
        self.addCleanup(lambda: akasa_vfs.set_protected_write_handler(None))
        akasa_vfs.set_protected_write_handler(lambda request: ({"status": "accepted"}, HTTPStatus.FORBIDDEN))
        with self.assertRaises(akasa.VFSWriteRefused) as caught:
            save_json_config(target.as_posix(), {"v": 1})
        self.assertEqual(caught.exception.status_code, 403)
        _body, status = execute_vfs_delete("default", "vfs://alpha/enum.json")
        self.assertEqual(status, 403)

    def test_a_write_error_keeps_its_marks_when_pickled(self):
        """Fails: VFSWriteError dropped attributes set after it was raised (earlier_writes) when pickled, unlike the
        other write outcomes."""
        err = akasa_vfs.VFSWriteError([{"ticket": 1, "workspace_id": "default", "filepath": None, "error": "x"}])
        err.earlier_writes = "failed"
        self.assertEqual(pickle.loads(pickle.dumps(err)).earlier_writes, "failed")


if __name__ == "__main__":
    unittest.main()
