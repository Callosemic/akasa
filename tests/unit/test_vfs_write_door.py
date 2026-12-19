"""The write door, round 2: where an identity lives, volume roots, the order of the rules, protected folders,
transactions, the check carried to the commit, and the case probe. Each test names what it fails on in round 1's tree.
"""
import os
import pickle
import unicodedata
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import akasa.vfs as akasa_vfs
import akasa.vfs_guard as akasa_vfs_guard
from akasa.context import execution_frame
from akasa.vfs import (
    VFSTransaction,
    execute_confirmed_protected_write,
    execute_vfs_bulk,
    execute_vfs_delete,
    execute_vfs_move,
    execute_vfs_save,
    mount_volume,
    set_protected_write_handler,
    sync_vfs_barrier,
)
from tests.unit.test_vfs_identity import _Volume, akasa_vfs_identity


def _refused(answer):
    """True when a per-call answer (a body, or (body, status)) is a refusal."""
    body, status = answer if isinstance(answer, tuple) else (answer, None)
    return isinstance(body, dict) and body.get("status") == "error" and (status is None or status >= 400)


class _Door(_Volume):
    def setUp(self):
        super().setUp()
        self.keep = self.write("keep.txt", "k")
        self.requests = []

    def mount(self, name, folder):
        mount_volume("default", "vfs", name, folder.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "vfs", name), None)

    def hold(self, request):
        self.requests.append(request)
        return {"status": "pending_confirmation"}, 202

    def held(self):
        """Holds queued writes until release() is called, so a test can change the disk between check and commit."""
        held, real = [], akasa_vfs._enqueue_vfs_write
        patcher = patch.object(akasa_vfs, "_enqueue_vfs_write", side_effect=lambda *a, **k: held.append((a, k)))
        patcher.start()
        self.addCleanup(patcher.stop)

        def release():
            patcher.stop()
            for a, k in held:
                real(*a, **k)
        return release

    def relink(self, name, target):
        os.remove(self.vol / name)
        os.symlink(target, self.vol / name)


class TestWhereAnIdentityLives(_Door):

    def test_a_uri_and_its_real_path_give_one_identity_with_its_volume_and_uri(self):
        """Fails: akasa has no path_identity, and an identity doesn't say where it lives."""
        real = self.write("a/b.txt")
        by_uri = akasa_vfs.file_identity("vfs://alpha/a/b.txt", "default")
        by_path = akasa_vfs.path_identity(real.as_posix(), "default")
        self.assertEqual(by_uri, by_path)
        for ident in (by_uri, by_path):
            self.assertEqual((ident.volume, ident.uri), ("vfs://alpha", "vfs://alpha/a/b.txt"))
        again = pickle.loads(pickle.dumps(by_path))
        self.assertEqual((again.volume, again.uri), ("vfs://alpha", "vfs://alpha/a/b.txt"))

    def test_outside_every_volume_is_said_and_is_not_permission(self):
        """Fails: akasa has no path_identity."""
        out = self.outside / "o.txt"
        out.write_text("o", encoding="utf-8")
        ident = akasa_vfs.path_identity(out.as_posix(), "default")
        self.assertEqual((ident.volume, ident.uri), (None, None))
        os.symlink(out, self.vol / "lo")
        self.assertTrue(_refused(execute_vfs_save("default", "vfs://alpha/lo", "w")))
        sync_vfs_barrier("default")
        self.assertEqual(out.read_text(encoding="utf-8"), "o")

    def test_neither_entry_point_guesses_what_a_string_is(self):
        """Fails: akasa has no path_identity; file_identity reads 'alpha/x.txt' as a URI."""
        self.write("x.txt")
        with self.assertRaises(akasa_vfs.UnresolvablePath):
            akasa_vfs.file_identity("alpha/x.txt", "default")
        for not_a_path in ("vfs://alpha/x.txt", "alpha/x.txt"):
            with self.assertRaises(akasa_vfs.UnresolvablePath):
                akasa_vfs.path_identity(not_a_path, "default")

    def test_a_link_into_another_volume_is_that_volumes_file_and_is_written(self):
        """Fails: the router refuses any link out of its own volume, so the write is refused as leaving it."""
        beta = self.root / "beta"
        beta.mkdir()
        (beta / "t.txt").write_text("before", encoding="utf-8")
        self.mount("beta", beta)
        os.symlink(beta / "t.txt", self.vol / "to_beta")
        ident = akasa_vfs.file_identity("vfs://alpha/to_beta", "default")
        self.assertEqual((ident.volume, ident.uri), ("vfs://beta", "vfs://beta/t.txt"))
        body = execute_vfs_save("default", "vfs://alpha/to_beta", "after")
        sync_vfs_barrier("default", seqs=[body["ticket"]])
        self.assertEqual((beta / "t.txt").read_text(encoding="utf-8"), "after")
        self.assertEqual([str(p) for p in self.gate_calls[-1]], [str(ident)])


class TestVolumeRoots(_Door):

    def setUp(self):
        super().setUp()
        (self.vol / "sub").mkdir()
        os.symlink(self.vol, self.vol / "lroot")
        self.inner = self.vol / "inner"
        self.inner.mkdir()
        self.mount("inner", self.inner)

    def _paths(self, spelling):
        return [
            ("delete", lambda: execute_vfs_delete("default", spelling)),
            ("move", lambda: execute_vfs_move("default", spelling, "vfs://alpha/moved")),
            ("delete_source", lambda: execute_vfs_save("default", "vfs://alpha/n.txt", "n", data={"delete_source": spelling})),
            ("bulk", lambda: execute_vfs_bulk("default", [{"action": "delete", "filepath": spelling}])),
            ("batch", lambda: akasa_vfs.execute_vfs_batch("default", [{"action": "delete", "filepath": spelling}])),
            ("transaction", lambda: self._in_transaction(lambda vfs: vfs.delete(spelling))),
            ("transaction move", lambda: self._in_transaction(lambda vfs: vfs.move(spelling, "vfs://alpha/moved"))),
        ]

    def _in_transaction(self, step):
        with VFSTransaction("default") as vfs:
            return step(vfs)

    def test_a_volume_root_is_never_deleted_or_moved_in_any_spelling(self):
        """Fails: 'vfs://alpha/', '.', 'sub/..' and a link to the root all resolve to the root, which is deleted."""
        for spelling in ("vfs://alpha/", "vfs://alpha", "vfs://alpha/.", "vfs://alpha/sub/..", "vfs://alpha/lroot",
                         "vfs://alpha/inner", "vfs://inner/", "vfs://alpha/sub/../inner/."):
            for name, call in self._paths(spelling):
                with self.subTest(spelling=spelling, path=name):
                    try:
                        answer = call()
                    except akasa_vfs.VFSBatchRefused:
                        answer = None
                    if answer is not None and name != "bulk":
                        self.assertTrue(_refused(answer), answer)
                    if name == "bulk":
                        self.assertEqual(answer[0]["tickets"], [None])
                    sync_vfs_barrier("default")
                    self.assertTrue(self.keep.exists())
                    self.assertTrue(self.inner.is_dir())

    def test_the_root_has_an_identity_and_is_refused_as_a_root(self):
        """Fails: no volume_root refusal (the root is deleted). A router that answers None for the root would refuse it as
        unresolvable instead, and the root would have no identity."""
        root = akasa_vfs.file_identity("vfs://alpha/", "default")
        self.assertEqual((root, root.volume, root.uri), (akasa_vfs.path_identity(self.vol.as_posix(), "default"), "vfs://alpha", "vfs://alpha"))
        body, status = execute_vfs_delete("default", "vfs://alpha/")
        self.assertEqual((status, body["refused"][0]["kind"]), (403, "volume_root"), body)

    def test_dot_dot_never_climbs_into_another_volume(self):
        """Guard (round 1 refused it too): round 2 lets a link reach another mounted volume, but '..' above the volume
        never climbs into one."""
        beta = self.root / "beta"
        beta.mkdir()
        self.mount("beta", beta)
        body, status = execute_vfs_save("default", "vfs://alpha/../beta/x.txt", "x"), None
        self.assertTrue(_refused(body), body)
        sync_vfs_barrier("default")
        self.assertFalse((beta / "x.txt").exists())

    def test_a_folder_holding_a_volume_root_is_not_deleted(self):
        """Fails: deleting a folder that holds another volume's root removes that volume."""
        holder = self.vol / "holder"
        (holder / "deep").mkdir(parents=True)
        self.mount("deep", holder / "deep")
        body, status = execute_vfs_delete("default", "vfs://alpha/holder")
        self.assertEqual(status, 403, body)
        self.assertEqual(body["refused"][0]["kind"], "volume_root")
        sync_vfs_barrier("default")
        self.assertTrue((holder / "deep").is_dir())


class TestRuleOrder(_Door):

    def setUp(self):
        super().setUp()
        akasa_vfs._PROTECTED_VFS_TARGETS.clear()
        akasa_vfs.register_protected_vfs_targets("guarded.json")
        self.guarded = self.write("guarded.json", "G")
        set_protected_write_handler(self.hold)

    def test_a_path_that_does_not_resolve_is_refused_before_the_protected_check(self):
        """Fails: the protected check wins, so the handler is asked to move a protected file out of the volume."""
        for dest in ("vfs://alpha/../evil.json", "vfs://nowhere/x.json"):
            with self.subTest(dest=dest):
                body, status = execute_vfs_move("default", "vfs://alpha/guarded.json", dest)
                self.assertEqual(status, 400, body)
        self.assertEqual(self.requests, [])

    def test_a_read_only_path_is_refused_before_the_protected_check(self):
        """Guard (holds on round 1 too, through _door clearing `protected`): a ws:// destination is refused at once."""
        body, status = execute_vfs_move("default", "vfs://alpha/guarded.json", "ws://default/vfs/x.json")
        self.assertEqual(status, 403, body)
        self.assertEqual(self.requests, [])

    def test_a_per_call_check_refused_for_what_it_names_leaves_nothing_for_the_handler(self):
        """Holds for_one_call's own contract (mutant R7b, which left `protected` set beside a named refusal, survived
        through every entry point, since each reads `refused` first): a caller reading `protected` first is never
        handed a path the door refused."""
        check = akasa_vfs._check("default", [{"action": "move", "filepath": "vfs://alpha/guarded.json",
                                              "dest_path": "ws://default/vfs/x.json"}])[0]
        self.assertEqual(check["protected"], ["vfs://alpha/guarded.json"])
        check = akasa_vfs_guard.for_one_call(check)
        self.assertEqual([r["kind"] for r in check["refused"]], ["read_only"])
        self.assertEqual(check["protected"], [])

    def test_a_transaction_runs_the_gate_before_handing_a_protected_write_over(self):
        """Fails: inside a transaction, delete, move and bulk hand a protected file to the handler without the gate."""
        self.refuse.add("guarded.json")
        steps = {
            "delete": lambda vfs: vfs.delete("vfs://alpha/guarded.json"),
            "move": lambda vfs: vfs.move("vfs://alpha/guarded.json", "vfs://alpha/g2.json"),
            "bulk": lambda vfs: vfs.bulk([{"action": "delete", "filepath": "vfs://alpha/guarded.json"}]),
            "save": lambda vfs: vfs.save("vfs://alpha/guarded.json", "X"),
        }
        for name, step in steps.items():
            with self.subTest(step=name):
                with self.assertRaises(PermissionError):
                    with VFSTransaction("default") as vfs:
                        step(vfs)
        self.assertEqual(self.requests, [])

    def test_a_public_caller_gets_no_proposal_from_a_transaction(self):  # (answered, as outside a transaction)
        """Fails: a transaction's delete of a protected file reaches the handler under the public origin."""
        with execution_frame(workspace_id="default", origin="public"):
            with VFSTransaction("default") as vfs:
                answer = vfs.delete("vfs://alpha/guarded.json")
        self.assertTrue(_refused(answer), answer)
        self.assertEqual(self.requests, [])

    def test_the_gate_is_asked_even_when_another_operation_is_refused(self):
        """Holds the round-1 rule (a mutant skipping the gate when any operation was refused survived)."""
        self.refuse.add("blocked.txt")
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", [
                {"action": "save", "filepath": "vfs://nowhere/x.txt", "content": "x"},
                {"action": "save", "filepath": "vfs://alpha/blocked.txt", "content": "x"},
            ])
        self.assertEqual([r["kind"] for r in caught.exception.refused], ["unresolvable", "refused"])

    def test_a_confirmed_write_still_passes_the_gate(self):
        """Holds the round-1 rule (a mutant letting a confirmed write skip the gate survived)."""
        self.refuse.add("guarded.json")
        with self.assertRaises(PermissionError):
            execute_confirmed_protected_write("default", "vfs://alpha/guarded.json", "CONFIRMED")
        sync_vfs_barrier("default")
        self.assertEqual(self.guarded.read_text(encoding="utf-8"), "G")


class TestProtectedFolders(_Door):

    def setUp(self):
        super().setUp()
        akasa_vfs._PROTECTED_VFS_TARGETS.clear()
        akasa_vfs.register_protected_vfs_targets("sub/settings.json")
        self.settings = self.write("sub/settings.json", "PROT")

    def test_deleting_or_moving_a_folder_that_holds_a_protected_file_is_not_written(self):
        """Fails: the protected check matches names only, so the folder and the protected file in it go."""
        self.assertEqual(execute_vfs_delete("default", "vfs://alpha/sub")[1], 403)
        self.assertEqual(execute_vfs_move("default", "vfs://alpha/sub", "vfs://alpha/elsewhere")[1], 403)
        set_protected_write_handler(self.hold)
        self.assertEqual(execute_vfs_delete("default", "vfs://alpha/sub")[0]["status"], "pending_confirmation")
        sync_vfs_barrier("default")
        self.assertEqual(self.settings.read_text(encoding="utf-8"), "PROT")
        self.assertEqual(len(self.requests), 1)

    def test_moving_a_file_into_a_folder_where_it_lands_on_a_protected_name_is_not_written(self):
        """Fails: the check sees the destination folder, not where the file lands in it."""
        os.remove(self.settings)
        self.write("x/settings.json", "EVIL")
        body, status = execute_vfs_move("default", "vfs://alpha/x/settings.json", "vfs://alpha/sub")
        self.assertEqual(status, 403, body)
        sync_vfs_barrier("default")
        self.assertFalse((self.vol / "sub" / "settings.json").exists())

    def test_renaming_a_folder_so_its_files_land_on_a_protected_name_is_not_written(self):
        """Fails: a folder's contents are not checked where they land."""
        os.remove(self.settings)
        os.rmdir(self.vol / "sub")
        self.write("stage/settings.json", "EVIL")
        body, status = execute_vfs_move("default", "vfs://alpha/stage", "vfs://alpha/sub")
        self.assertEqual(status, 403, body)
        sync_vfs_barrier("default")
        self.assertFalse((self.vol / "sub").exists())

    def test_a_batch_deleting_a_protected_folder_is_refused_whole(self):
        """Fails: the folder delete is not seen as protected, and the batch is written."""
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", [
                {"action": "delete", "filepath": "vfs://alpha/sub"},
                {"action": "save", "filepath": "vfs://alpha/other.txt", "content": "o"},
            ])
        self.assertIn("protected", [r["kind"] for r in caught.exception.refused])
        sync_vfs_barrier("default")
        self.assertFalse((self.vol / "other.txt").exists())


class TestOverlaps(_Door):

    def test_a_folder_delete_or_move_covering_another_operation_is_refused(self):
        """Fails: both operations are queued and the outcome depends on their order."""
        self.write("dir/a.txt")
        for first in ({"action": "delete", "filepath": "vfs://alpha/dir"},
                      {"action": "move", "filepath": "vfs://alpha/dir", "dest_path": "vfs://alpha/moved"}):
            with self.subTest(first=first["action"]):
                with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
                    akasa_vfs.execute_vfs_batch("default", [first, {"action": "save", "filepath": "vfs://alpha/dir/in.txt", "content": "i"}])
                self.assertEqual([(r["filepath"], r["kind"]) for r in caught.exception.refused], [("vfs://alpha/dir", "overlap")])
        sync_vfs_barrier("default")
        self.assertTrue((self.vol / "dir" / "a.txt").exists())
        self.assertFalse((self.vol / "dir" / "in.txt").exists())

    def test_two_operations_on_one_identity_run_in_order(self):
        """Guard: aliases are not overlaps; the last write wins."""
        real = self.write("a.txt", "a")
        os.symlink(real, self.vol / "la")
        body, _ = akasa_vfs.execute_vfs_batch("default", [
            {"action": "save", "filepath": "vfs://alpha/la", "content": "first"},
            {"action": "save", "filepath": "vfs://alpha/a.txt", "content": "second"},
        ])
        sync_vfs_barrier("default", seqs=body["tickets"])
        self.assertEqual(real.read_text(encoding="utf-8"), "second")


class TestTransactions(_Door):

    def test_a_one_operation_transaction_raises_on_refusal_at_commit(self):
        """Fails: one buffered write is committed through execute_vfs_save, whose refusal is dropped."""
        (self.vol / "d").mkdir()
        with self.assertRaises(akasa_vfs.VFSBatchRefused):
            with VFSTransaction("default") as vfs:
                vfs.save("vfs://alpha/d/new.txt", "n")
                os.rmdir(self.vol / "d")
                os.symlink(self.outside, self.vol / "d")
        sync_vfs_barrier("default")
        self.assertFalse((self.outside / "new.txt").exists())

    def test_a_single_buffered_move_is_carried_out(self):
        """Fails: one buffered move goes to execute_vfs_save, which refuses the action and drops the move."""
        self.write("free.txt", "f")
        with VFSTransaction("default") as vfs:
            vfs.move("vfs://alpha/free.txt", "vfs://alpha/moved.txt")
        sync_vfs_barrier("default")
        self.assertEqual((self.vol / "moved.txt").read_text(encoding="utf-8"), "f")

    def test_a_write_refused_when_buffered_ends_the_transaction_with_nothing_written(self):
        """Fails: a transaction's delete of a path that doesn't resolve is buffered, and only refused at commit."""
        for refused_step in (lambda vfs: vfs.delete("vfs://nowhere/x.txt"), lambda vfs: vfs.save("vfs://alpha/../x.txt", "x"),
                             lambda vfs: vfs.bulk([{"action": "delete", "filepath": "vfs://alpha/"}])):
            with self.subTest(step=refused_step):
                with self.assertRaises(akasa_vfs.VFSBatchRefused):
                    with VFSTransaction("default") as vfs:
                        vfs.save("vfs://alpha/first.txt", "1")
                        self.assertEqual(len(vfs._buffer), 1)
                        refused_step(vfs)
                sync_vfs_barrier("default")
                self.assertFalse((self.vol / "first.txt").exists())


class TestCheckedAtCommit(_Door):

    def setUp(self):
        super().setUp()
        akasa_vfs._PROTECTED_VFS_TARGETS.clear()
        akasa_vfs.register_protected_vfs_targets("guarded.json")
        self.plain = self.write("plain.txt", "plain")
        self.guarded = self.write("guarded.json", "G")
        os.symlink(self.plain, self.vol / "lk")

    def test_a_link_swapped_after_the_check_fails_the_save(self):
        """Fails: the commit re-resolves the link and writes the protected file the check never saw."""
        release = self.held()
        ticket = execute_vfs_save("default", "vfs://alpha/lk", "SWAPPED")["ticket"]
        self.relink("lk", self.guarded)
        release()
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=[ticket])
        self.assertIn("checked", caught.exception.failures[0]["error"])
        self.assertEqual((self.guarded.read_text(encoding="utf-8"), self.plain.read_text(encoding="utf-8")), ("G", "plain"))

    def test_a_link_swapped_after_the_check_fails_the_delete(self):
        """Fails: the commit deletes whatever the link names by then."""
        release = self.held()
        ticket = execute_vfs_delete("default", "vfs://alpha/lk")[0]["ticket"]
        self.relink("lk", self.guarded)
        release()
        with self.assertRaises(akasa_vfs.VFSWriteError):
            sync_vfs_barrier("default", seqs=[ticket])
        self.assertTrue(self.guarded.exists() and self.plain.exists())

    def test_a_batch_with_a_swapped_link_writes_none_of_it(self):
        """Fails: the batch's other operation is written, and the swapped one writes the protected file."""
        release = self.held()
        body, _ = akasa_vfs.execute_vfs_batch("default", [
            {"action": "save", "filepath": "vfs://alpha/first.txt", "content": "1"},
            {"action": "save", "filepath": "vfs://alpha/lk", "content": "SWAPPED"},
        ])
        self.relink("lk", self.guarded)
        release()
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=body["tickets"])
        self.assertEqual(sorted(f["ticket"] for f in caught.exception.failures), sorted(body["tickets"]))
        self.assertFalse((self.vol / "first.txt").exists())
        self.assertEqual(self.guarded.read_text(encoding="utf-8"), "G")

    def _stops_resolving(self, name, queue):
        """Queues a write, then makes `name` stop resolving: at the commit's recheck, and (the recheck passed, as if the
        path went in the moment after it) at the worker's own last guard. Returns each run's failure text."""
        errors = []
        for after_recheck in (False, True):
            with self.subTest(after_recheck=after_recheck):
                release = self.held()
                ticket = queue()
                real = akasa_vfs._resolve_physical_path
                fake = lambda path, *a, **k: None if str(path).endswith(name) else real(path, *a, **k)
                recheck = patch.object(akasa_vfs, "_recheck", return_value=None) if after_recheck else patch.object(akasa_vfs, "_recheck", wraps=akasa_vfs._recheck)
                with patch.object(akasa_vfs, "_resolve_physical_path", side_effect=fake), recheck:
                    release()
                    with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
                        sync_vfs_barrier("default", seqs=[ticket])
                errors.append(caught.exception.failures[0]["error"])
        return errors

    def test_a_delete_whose_path_stops_resolving_after_it_was_queued_fails(self):
        """Restores round 1's lost commit-time test: a worker that skips an unresolvable delete in silence passes (once
        the recheck has passed, only the worker's own guard stands)."""
        errors = self._stops_resolving("plain.txt", lambda: execute_vfs_delete("default", "vfs://alpha/plain.txt")[0]["ticket"])
        self.assertIn("refused at commit", errors[0])  # the recheck names it (round 2's mutant M1 survived)
        self.assertIn("Delete aborted", errors[1])
        self.assertTrue(self.plain.exists())

    def test_a_move_whose_destination_stops_resolving_says_so(self):
        """Restores round 1's lost commit-time test: the failure names the destination, at the recheck and at the
        worker's own guard."""
        errors = self._stops_resolving("late.txt", lambda: execute_vfs_move("default", "vfs://alpha/plain.txt", "vfs://alpha/late.txt")[0]["ticket"])
        for error in errors:
            self.assertIn("destination", error)
        self.assertTrue(self.plain.exists())


class TestPathsAndProbe(_Door):

    def setUp(self):
        super().setUp()
        akasa_vfs_identity.set_case_probe(None)
        self.addCleanup(akasa_vfs_identity.set_case_probe, None)

    def test_a_nul_in_a_path_is_refused_not_raised(self):
        """Fails: the router raises ValueError (embedded null character) out of every write call."""
        bad = "vfs://alpha/a\x00b.txt"
        self.assertTrue(_refused(execute_vfs_save("default", bad, "x")))
        self.assertTrue(_refused(execute_vfs_delete("default", bad)))
        self.assertTrue(_refused(execute_vfs_move("default", "vfs://alpha/keep.txt", bad)))
        with self.assertRaises(akasa_vfs.VFSBatchRefused):
            akasa_vfs.execute_vfs_batch("default", [{"action": "save", "filepath": bad, "content": "x"}])

    def test_a_hard_link_with_the_swapped_case_name_does_not_fool_the_probe(self):
        """Fails: the probe compares a file with its swapped-case name, and a hard link is the same inode."""
        upper = self.write("hl/A.txt", "upper")
        os.link(upper, self.vol / "hl" / "a.TXT")  # "A.txt" with its case swapped
        self.assertFalse(akasa_vfs_identity._probe_case_insensitive(upper.as_posix()))

    def test_a_swapped_case_name_listed_as_its_own_entry_is_another_file(self):
        """Fails: a link named with the swapped case opens the same folder, and the probe reads that as insensitive."""
        (self.vol / "Twin").mkdir()
        os.symlink(self.vol / "Twin", self.vol / "tWIN")
        self.assertFalse(akasa_vfs_identity._probe_case_insensitive((self.vol / "Twin").as_posix()))
        listed = os.listdir
        hide = lambda folder: [n for n in listed(folder) if n != "tWIN"]
        with patch.object(akasa_vfs_identity.os, "listdir", side_effect=hide):
            self.assertTrue(akasa_vfs_identity._probe_case_insensitive((self.vol / "Twin").as_posix()))

    def test_the_probe_stops_at_the_volume_boundary(self):
        """Holds the round-1 rule (a mutant dropping the device check survived): above the volume it answers None."""
        (self.vol / "123").mkdir()
        real_stat = os.stat

        def stat(path, *a, **k):
            found = real_stat(path, *a, **k)
            if Path(path) == self.vol:
                return SimpleNamespace(st_dev=found.st_dev + 1, st_ino=found.st_ino, st_mode=found.st_mode)
            return found
        with patch.object(akasa_vfs_identity.os, "stat", side_effect=stat):
            self.assertIsNone(akasa_vfs_identity._probe_case_insensitive((self.vol / "123").as_posix()))

    def test_composed_and_decomposed_names_are_one_file_where_the_volume_folds(self):
        """Fails: folding lowers case but does not normalise, so the two spellings are two identities."""
        composed = unicodedata.normalize("NFC", "caf\u00e9.txt")
        decomposed = unicodedata.normalize("NFD", composed)
        self.write(composed)
        akasa_vfs_identity.set_case_probe(lambda folder: True)
        self.assertEqual(self.identity(f"vfs://alpha/{composed}"), self.identity(f"vfs://alpha/{decomposed}"))
        akasa_vfs_identity.set_case_probe(lambda folder: False)
        self.assertNotEqual(self.identity(f"vfs://alpha/{composed}"), self.identity(f"vfs://alpha/{decomposed}"))

    def test_resetting_the_vfs_forgets_what_it_learned_about_volumes(self):
        """Holds the round-1 rule (a mutant skipping vfs_identity.reset() in vfs.reset() survived)."""
        self.identity("vfs://alpha/keep.txt")
        self.assertTrue(akasa_vfs_identity._FOLDS_BY_DEVICE)
        akasa_vfs.reset()
        self.assertEqual(akasa_vfs_identity._FOLDS_BY_DEVICE, {})
