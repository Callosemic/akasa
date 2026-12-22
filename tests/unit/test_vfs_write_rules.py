"""The write door, round 3: no entry point guesses, the authorizer always sees identities, a link into a volume with
its own driver, a move's landing, the recheck before each operation, private keys, answers, overlaps, transaction
proposals, canonical spelling and disk checks, and the rules the round-2 checks found untested. Each test names what it
fails on in round 2's tree.
"""
import errno
import json
import os
import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import akasa.vfs as akasa_vfs
import akasa.vfs_guard as akasa_vfs_guard
from akasa.context import execution_frame
from akasa.db import get_connection
from akasa.hooks import hooks
from akasa.state import config_write_permission_for
from akasa.vfs import (
    VFSTransaction,
    authorize_vfs_write,
    execute_vfs_bulk,
    execute_vfs_delete,
    execute_vfs_move,
    execute_vfs_save,
    register_driver,
    set_protected_write_handler,
    sync_vfs_barrier,
)
from tests.unit.test_vfs_identity import akasa_vfs_identity
from tests.unit.test_vfs_write_door import _Door, _refused

UnresolvablePath = akasa_vfs_identity.UnresolvablePath


def _kinds(caught):
    return [r["kind"] for r in caught.exception.refused]


class _Rules(_Door):
    def guard(self, *targets):
        akasa_vfs._PROTECTED_VFS_TARGETS.clear()
        akasa_vfs.register_protected_vfs_targets(*targets)
        set_protected_write_handler(self.hold)

    def folding(self, answer=True):
        akasa_vfs_identity.set_case_probe(lambda folder: answer)
        self.addCleanup(akasa_vfs_identity.set_case_probe, None)


class TestNoEntryPointGuesses(_Rules):

    def test_the_primitive_is_private_and_takes_real_absolute_paths_only(self):
        """Fails: akasa.vfs exports identity_of_physical, which reads 'vfs://alpha/f.txt' as <cwd>/vfs:/alpha/f.txt."""
        self.assertFalse(hasattr(akasa_vfs, "identity_of_physical"))
        primitive = akasa_vfs_identity._identity_of_physical
        for guess in ("vfs://alpha/f.txt", "alpha/f.txt", "f.txt"):
            with self.subTest(path=guess), self.assertRaises(UnresolvablePath):
                primitive(guess)
        self.assertEqual(primitive(self.keep.as_posix()).real, self.keep.as_posix())

    def test_an_artifact_path_is_never_read_as_a_uri(self):
        """Fails: file_identity('alpha/keep.txt', is_absolute_artifact=True) resolves it as vfs://alpha/keep.txt."""
        with self.assertRaises(UnresolvablePath):
            akasa_vfs.file_identity("alpha/keep.txt", "default", True)

    def test_the_door_refuses_a_bare_path(self):
        """Fails: the door reads 'alpha/keep.txt' and '/alpha/keep.txt' as vfs://alpha/keep.txt and deletes it."""
        for bare in ("alpha/keep.txt", "/alpha/keep.txt"):
            calls = {
                "delete": lambda: execute_vfs_delete("default", bare),
                "move": lambda: execute_vfs_move("default", bare, "vfs://alpha/moved.txt"),
                "save": lambda: execute_vfs_save("default", bare, "", {"action": "delete"}),
                "bulk": lambda: execute_vfs_bulk("default", [{"action": "delete", "filepath": bare}]),
            }
            for name, call in calls.items():
                with self.subTest(path=bare, call=name):
                    answer = call()
                    body, status = answer if isinstance(answer, tuple) else (answer, None)
                    refused = body.get("refused") or []
                    self.assertEqual([r["kind"] for r in refused], ["invalid"], body)
                    if name in ("delete", "move"):
                        self.assertEqual(status, 400, body)
            with self.subTest(path=bare, call="batch"), self.assertRaises(akasa_vfs.VFSBatchRefused):
                akasa_vfs.execute_vfs_batch("default", [{"action": "delete", "filepath": bare}])
        sync_vfs_barrier("default")
        self.assertTrue(self.keep.exists())


class TestTheAuthorizerSeesIdentities(_Rules):

    def test_authorize_vfs_write_hands_the_authorizer_identities(self):
        """Fails: authorize_vfs_write passes the raw path, so a rule comparing identities passes it on a folding volume."""
        self.folding()
        real = self.write("Docs/ReadMe.md")
        self.refuse.add("readme.md")  # the identity's name, folded
        with self.assertRaises(PermissionError):
            authorize_vfs_write(real.as_posix())
        self.assertIsInstance(self.gate_calls[-1][0], akasa_vfs_identity.FileIdentity)
        self.assertEqual(self.gate_calls[-1][0], akasa_vfs.path_identity(real.as_posix(), "default"))

    def test_a_path_with_no_identity_is_refused(self):
        """Fails: a relative path reaches the authorizer as is (and passes)."""
        with self.assertRaises(PermissionError):
            authorize_vfs_write("alpha/keep.txt")


class _Refuser:
    def resolve(self, uri_obj, workspace_id, physical_target):
        return None


class TestLinksIntoOtherVolumes(_Rules):

    def test_a_link_into_a_volume_with_its_own_driver_is_refused(self):
        """Fails: the default driver resolves the link through the mount table and never asks ctx://locked's driver."""
        locked = self.root / "locked"
        locked.mkdir()
        (locked / "t.txt").write_text("T", encoding="utf-8")
        register_driver("ctx", _Refuser(), volume="locked")
        self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", "locked"), None)
        akasa_vfs.mount_volume("default", "ctx", "locked", locked.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "ctx", "locked"), None)
        os.symlink(locked / "t.txt", self.vol / "to_t")
        body = execute_vfs_save("default", "vfs://alpha/to_t", "VIA LINK")
        self.assertEqual(body["refused"][0]["kind"], "outside_volume", body)
        sync_vfs_barrier("default")
        self.assertEqual((locked / "t.txt").read_text(encoding="utf-8"), "T")

    def test_a_link_into_another_workspaces_volume_is_refused(self):
        """Holds (round 2's mutant M14 survived): only this workspace's volumes count."""
        other = self.root / "otherws"
        other.mkdir()
        (other / "f.txt").write_text("O", encoding="utf-8")
        akasa_vfs.mount_volume("other", "vfs", "beta", other.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("other", "vfs", "beta"), None)
        os.symlink(other / "f.txt", self.vol / "to_other")
        self.assertTrue(_refused(execute_vfs_save("default", "vfs://alpha/to_other", "X")))
        sync_vfs_barrier("default")
        self.assertEqual((other / "f.txt").read_text(encoding="utf-8"), "O")


class TestMoveLanding(_Rules):

    def setUp(self):
        super().setUp()
        self.guard("hostpkg/launcher.py")
        self.write("x/launcher.py", "EVIL")
        self.landing = self.vol / "hostpkg" / "launcher.py"
        self.ops = [{"action": "save", "filepath": "vfs://alpha/hostpkg/other.txt", "content": "o"},
                    {"action": "move", "filepath": "vfs://alpha/x/launcher.py", "dest_path": "vfs://alpha/hostpkg"}]

    def test_a_batch_that_makes_the_destination_a_folder_lands_the_move_inside_it(self):
        """Fails: the check reads hostpkg as a new file name, so the move lands on hostpkg/launcher.py unasked."""
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", self.ops)
        self.assertIn("protected", _kinds(caught))
        sync_vfs_barrier("default")
        self.assertFalse(self.landing.exists())

    def test_a_bulk_hands_that_move_to_the_handler(self):
        """Fails: the bulk queues the move, and it lands on the protected name."""
        execute_vfs_bulk("default", self.ops)
        sync_vfs_barrier("default")
        self.assertEqual([r["action"] for r in self.requests], ["move"])
        self.assertFalse(self.landing.exists())

    def test_two_calls_have_the_landing_worked_out_again_at_commit(self):
        """Fails: the move was checked before the save made hostpkg a folder; the recheck compares identities only."""
        release = self.held()
        execute_vfs_save("default", "vfs://alpha/hostpkg/other.txt", "o")
        ticket = execute_vfs_move("default", "vfs://alpha/x/launcher.py", "vfs://alpha/hostpkg")[0]["ticket"]
        release()
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=[ticket])
        self.assertIn("protected", caught.exception.failures[0]["error"])
        self.assertEqual(caught.exception.failures[0]["filepath"], "vfs://alpha/x/launcher.py")
        self.assertFalse(self.landing.exists())


class TestRecheckedBeforeEachOperation(_Rules):

    def setUp(self):
        super().setUp()
        self.guard("guarded.json")
        self.plain = self.write("plain.txt", "plain")
        self.guarded = self.write("guarded.json", "G")
        os.symlink(self.plain, self.vol / "lk")

    def swapped(self, queue):
        """Queues writes held, swaps lk to the protected file, releases them, and returns the failures."""
        release = self.held()
        tickets = queue()
        self.relink("lk", self.guarded)
        release()
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=tickets)
        self.assertEqual(self.guarded.read_text(encoding="utf-8"), "G")
        return caught.exception.failures

    def test_a_link_swapped_while_an_earlier_operation_commits_is_not_written(self):
        """Fails: the batch is rechecked once, up front, so the second operation writes the swapped link's target."""
        real, calls = akasa_vfs._execute_single_vfs_op, []

        def first_then_swap(*args, **kwargs):
            real(*args, **kwargs)
            calls.append(args[2])
            if len(calls) == 1:
                self.relink("lk", self.guarded)
        with patch.object(akasa_vfs, "_execute_single_vfs_op", side_effect=first_then_swap):
            body, _ = akasa_vfs.execute_vfs_batch("default", [
                {"action": "save", "filepath": "vfs://alpha/first.txt", "content": "1"},
                {"action": "save", "filepath": "vfs://alpha/lk", "content": "SWAPPED"},
                {"action": "save", "filepath": "vfs://alpha/third.txt", "content": "3"},
            ])
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=body["tickets"])
        self.assertEqual(self.guarded.read_text(encoding="utf-8"), "G")
        self.assertEqual(calls, ["vfs://alpha/first.txt"])  # the batch stops there: the third is not run
        self.assertFalse((self.vol / "third.txt").exists())

    def test_the_recheck_covers_a_moves_destination(self):
        """Holds (round 2's mutant M18 survived): a destination swapped after the check is not written."""
        self.write("src.txt", "S")
        self.swapped(lambda: [execute_vfs_move("default", "vfs://alpha/src.txt", "vfs://alpha/lk")[0]["ticket"]])

    def test_the_recheck_covers_a_saves_old_file(self):
        """Holds (round 2's mutant M18b survived): a delete_source swapped after the check is not removed."""
        self.swapped(lambda: [execute_vfs_save("default", "vfs://alpha/n.txt", "n", {"delete_source": "vfs://alpha/lk"})["ticket"]])

    def test_a_per_call_move_carries_its_identities(self):
        """Holds (round 2's mutant M27 survived): a moved link swapped after the check is not moved."""
        self.swapped(lambda: [execute_vfs_move("default", "vfs://alpha/lk", "vfs://alpha/moved.json")[0]["ticket"]])
        self.assertFalse((self.vol / "moved.json").exists())

    def test_a_bulk_item_is_rechecked(self):
        """Holds (round 2's mutant M29 survived): a non-batch bulk item is rechecked before it runs."""
        self.swapped(lambda: execute_vfs_bulk("default", [{"action": "save", "filepath": "vfs://alpha/lk", "content": "S"}])[0]["tickets"])

    def test_a_callers_private_keys_never_reach_the_commit(self):
        """Fails: a save's data and a bulk item's keys are queued as given, so `_batch` reaches the worker."""
        queued = []
        with patch.object(akasa_vfs, "_enqueue_vfs_write", side_effect=lambda *a, **k: queued.append(a[3])):
            execute_vfs_save("default", "vfs://alpha/n.txt", "n", {"_batch": True, "_mine": 1})
            execute_vfs_bulk("default", [{"action": "save", "filepath": "vfs://alpha/m.txt", "content": "m", "_batch": True, "_mine": 1}])
        ops = [queued[0], *queued[1]["operations"]]
        self.assertEqual([("_mine" in op, op.get("_batch")) for op in ops], [(False, None), (False, False)])

    def test_a_caller_cannot_turn_the_recheck_off(self):
        """Fails: `_batch` in a save's data turns the recheck off, and the swapped link's target is written."""
        self.swapped(lambda: [execute_vfs_save("default", "vfs://alpha/lk", "PWN", {"_batch": True, "_identities": {}})["ticket"]])


class TestAMoveLandsWhereItWasJudged(_Rules):
    """The commit decides where a move lands (on its destination, or inside a folder standing there), and the move goes
    exactly there or not at all: a folder made or removed by a pre_file_save hook can't send it anywhere else."""

    def between(self, change):
        """Runs `change` once, from a pre_file_save hook: after the commit's first check, before the write."""
        waiting = [change]

        def _hook(**_kwargs):
            if waiting:
                waiting.pop()()

        def _remove():
            hooks._hooks["pre_file_save"] = [h for h in hooks._hooks["pre_file_save"] if h[1] is not _hook]
        hooks.on("pre_file_save")(_hook)
        self.addCleanup(_remove)
        return _remove

    def moved(self, src, dest):
        """Moves as the queue does; returns the failure's text, or None when it landed."""
        ticket = execute_vfs_move("default", f"vfs://alpha/{src}", f"vfs://alpha/{dest}")[0]["ticket"]
        try:
            sync_vfs_barrier("default", seqs=[ticket])
        except akasa_vfs.VFSWriteError as exc:
            return exc.failures[0]["error"]

    def test_a_folder_made_by_a_hook_does_not_take_the_file_in(self):
        """Fails: the move is carried into the new folder, onto a protected name nobody was asked about."""
        self.guard("hostpkg/launcher.py")
        src = self.write("x/launcher.py", "EVIL")
        self.between((self.vol / "hostpkg").mkdir)
        self.assertIn("refused at commit", self.moved("x/launcher.py", "hostpkg") or "")
        self.assertEqual((src.read_text(encoding="utf-8"), os.listdir(self.vol / "hostpkg")), ("EVIL", []))

    def test_a_hook_that_makes_the_landing_another_one_ends_the_move(self):
        """Fails: kit lands as box/kit where it was judged as box, and as box where it was judged as box/kit."""
        self.write("kit/sub/a.txt", "a")
        remove = self.between(lambda: self.write("box/theirs.txt", "t"))
        self.assertIn("another place", self.moved("kit", "box") or "")
        self.assertEqual((os.listdir(self.vol / "box"), os.listdir(self.vol / "kit")), (["theirs.txt"], ["sub"]))
        remove()  # the hook registry keeps one listener per name
        self.between(lambda: shutil.rmtree(self.vol / "box"))
        self.assertIn("refused at commit", self.moved("kit", "box") or "")
        self.assertEqual(((self.vol / "box").exists(), os.listdir(self.vol / "kit")), (False, ["sub"]))

    def test_a_folder_that_appears_in_the_instant_after_the_last_check_is_never_entered(self):
        """Fails: shutil.move carries the file or folder into it. Here it appears past every check, as another process
        could make it; on one disk, and copied to another."""
        real = akasa_vfs._cache_evict

        def appear(path, **kwargs):  # what the worker does last before it moves
            if path == (self.vol / "box").as_posix() and not os.path.exists(path):
                self.write("box/theirs.txt", "t")
            return real(path, **kwargs)
        self.write("one.txt", "1")
        self.write("kit/a.txt", "a")
        for name in ("one.txt", "kit"):
            for rename in (os.rename, OSError(errno.EXDEV, "another disk")):
                with self.subTest(name=name, rename=rename), patch.object(akasa_vfs_guard.os, "rename", side_effect=rename), \
                        patch.object(akasa_vfs, "_cache_evict", side_effect=appear):
                    self.assertIn("vfs://alpha/box", self.moved(name, "box") or "")
                    self.assertEqual(os.listdir(self.vol / "box"), ["theirs.txt"])
                    self.assertTrue((self.vol / name).exists())
                    shutil.rmtree(self.vol / "box")

    def test_a_hook_cannot_change_where_the_move_lands(self):
        """The review's finding 1: the decision was handed to the hooks with the write's data, and one could rewrite it."""
        self.write("a.txt", "A")
        (self.vol / "box").mkdir()
        seen = []

        def _hook(data=None, **_kwargs):
            seen.append(dict(data))
            data.update({akasa_vfs_guard.LANDS_INSIDE_AS: "../../outside/escaped.txt", "dest_path": "vfs://alpha/elsewhere.txt"})
        hooks.on("pre_file_save")(_hook)
        self.addCleanup(lambda: hooks._hooks.update(pre_file_save=[h for h in hooks._hooks["pre_file_save"] if h[1] is not _hook]))
        self.assertIsNone(self.moved("a.txt", "box"))
        self.assertEqual((os.listdir(self.vol / "box"), os.listdir(self.outside)), (["a.txt"], []))
        self.assertNotIn(akasa_vfs_guard.LANDS_INSIDE_AS, seen[0])

    def test_a_link_a_driver_leaves_unfollowed_lands_under_the_name_it_was_judged_by(self):
        """Fails: judged as hostpkg/harmless.txt (the file the link names), it lands as hostpkg/launcher.py."""
        class _Raw:
            def resolve(self, uri_obj, workspace_id, physical_target):
                return os.path.join(physical_target, uri_obj.path)
        self.guard("hostpkg/launcher.py")
        raw = self.root / "raw"
        raw.mkdir()
        register_driver("vfs", _Raw(), volume="raw")
        self.addCleanup(akasa_vfs._DRIVERS.pop, ("vfs", "raw"), None)
        self.mount("raw", raw)
        harmless = self.write("harmless.txt", "h")
        for rename in (os.rename, OSError(errno.EXDEV, "another disk")):
            with self.subTest(rename=rename), patch.object(akasa_vfs_guard.os, "rename", side_effect=rename):
                os.symlink(harmless, raw / "launcher.py")
                (self.vol / "hostpkg").mkdir()
                ticket = execute_vfs_move("default", "vfs://raw/launcher.py", "vfs://alpha/hostpkg")[0]["ticket"]
                sync_vfs_barrier("default", seqs=[ticket])
                self.assertEqual(os.listdir(self.vol / "hostpkg"), ["harmless.txt"])
                shutil.rmtree(self.vol / "hostpkg")

    def test_a_move_that_nothing_interferes_with_lands_as_before(self):
        """Holds: a file replaces a file; inside a folder it lands beside what is there and never replaces it; a copy
        to another disk lands in the same places."""
        for rename in (os.rename, OSError(errno.EXDEV, "another disk")):
            with self.subTest(rename=rename), patch.object(akasa_vfs_guard.os, "rename", side_effect=rename):
                self.write("one.txt", "1")
                self.write("two.txt", "2")
                self.assertIsNone(self.moved("one.txt", "two.txt"))
                self.assertEqual((self.vol / "two.txt").read_text(encoding="utf-8"), "1")
                self.write("box/kept.txt", "k")
                self.assertIsNone(self.moved("two.txt", "new/folder/two.txt"))  # into folders that don't exist yet
                self.assertIsNone(self.moved("new/folder/two.txt", "box"))
                self.assertEqual(sorted(os.listdir(self.vol / "box")), ["kept.txt", "two.txt"])
                self.write("two.txt", "newer")
                self.assertIn("already", self.moved("two.txt", "box") or "")
                self.assertEqual((self.vol / "box" / "two.txt").read_text(encoding="utf-8"), "1")
                self.write("kit/a.txt", "a")
                self.assertIsNone(self.moved("kit", "box"))
                self.assertIsNone(self.moved("box", "new/deep/moved"))
                self.assertEqual(sorted(os.listdir(self.vol / "new" / "deep" / "moved")), ["kept.txt", "kit", "two.txt"])
                shutil.rmtree(self.vol / "new")


class TestCheckedAgainAfterTheHooks(_Rules):
    """pre_file_save hooks run after the commit's check of an operation. What a hook changes on disk, or in the data it
    is handed, is checked again before anything is written: a path that names another file by then ends the write."""
    between = TestAMoveLandsWhereItWasJudged.between

    def setUp(self):
        super().setUp()
        self.theirs = self.write("held/a.txt", "THEIRS")
        self.mine = self.write("d/a.txt", "mine")

    def relinked(self, name="d"):
        """A hook's change: the folder `name` becomes a link to held/."""
        def _change():
            if (self.vol / name).exists():
                (self.vol / name).rename(self.vol / f"{name}_was")
            os.symlink(self.vol / "held", self.vol / name)
        return self.between(_change)

    def failure(self, answer):
        ticket = (answer[0] if isinstance(answer, tuple) else answer)["ticket"]
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual((os.listdir(self.vol / "held"), self.theirs.read_text(encoding="utf-8")), (["a.txt"], "THEIRS"))
        return caught.exception.failures[0]["error"]

    def test_a_save_through_a_folder_a_hook_swapped_for_a_link(self):
        """Fails: the save lands in the folder the link names, over a file nobody checked."""
        self.relinked()
        self.assertIn("refused at commit", self.failure(execute_vfs_save("default", "vfs://alpha/d/a.txt", "X")))

    def test_a_new_files_missing_folder_made_as_a_link(self):
        """Fails: the save makes no folder, and writes into the one the link names."""
        self.relinked("fresh")
        self.assertIn("refused at commit", self.failure(execute_vfs_save("default", "vfs://alpha/fresh/new.txt", "X")))

    def test_a_delete_through_a_swapped_folder(self):
        """Fails: the file of that name in the other folder is deleted."""
        self.relinked()
        self.assertIn("refused at commit", self.failure(execute_vfs_delete("default", "vfs://alpha/d/a.txt")))

    def test_a_saves_old_file_in_a_swapped_folder(self):
        """Fails: the old file removed is the one the link leads to."""
        self.relinked()
        self.assertIn("refused at commit", self.failure(
            execute_vfs_save("default", "vfs://alpha/n.txt", "n", {"delete_source": "vfs://alpha/d/a.txt"})))
        self.assertFalse((self.vol / "n.txt").exists())

    def test_a_move_from_or_to_a_swapped_folder(self):
        """Fails: the file moved is another one, or it lands in the folder the link names."""
        self.write("free.txt", "f")
        remove = self.relinked()
        self.assertIn("refused at commit", self.failure(execute_vfs_move("default", "vfs://alpha/d/a.txt", "vfs://alpha/out.txt")))
        remove()
        (self.vol / "box").mkdir()
        remove = self.relinked("box")
        self.assertIn("refused at commit", self.failure(execute_vfs_move("default", "vfs://alpha/free.txt", "vfs://alpha/box")))
        remove()
        self.relinked("fresh")
        self.assertIn("refused at commit", self.failure(execute_vfs_move("default", "vfs://alpha/free.txt", "vfs://alpha/fresh/b.txt")))
        self.assertTrue((self.vol / "free.txt").exists())

    def test_a_hook_cannot_turn_the_second_check_off_or_name_another_file(self):
        """Fails: a hook adds an old file to a save's data, and it is removed unchecked."""
        def _rewrite(data=None, **_kwargs):
            data.get("_identities", {}).clear()
            data.update(_identities={}, delete_source="vfs://alpha/held/a.txt")
        hooks.on("pre_file_save", priority=1)(_rewrite)
        self.addCleanup(lambda: hooks._hooks.update(pre_file_save=[h for h in hooks._hooks["pre_file_save"] if h[1] is not _rewrite]))
        ticket = execute_vfs_save("default", "vfs://alpha/n.txt", "n")["ticket"]
        sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual(((self.vol / "n.txt").read_text(encoding="utf-8"), self.theirs.exists()), ("n", True))
        self.relinked()
        self.assertIn("refused at commit", self.failure(execute_vfs_save("default", "vfs://alpha/d/a.txt", "X")))

    def test_a_hook_cannot_keep_a_save_out_of_the_ledger_or_change_how_its_old_file_is_read(self):
        """Fails: the flags were read again after the hooks."""
        def _flip(data=None, **_kwargs):
            data.update(ignore_ledger=True, is_absolute_artifact=True)
        hooks.on("pre_file_save")(_flip)
        self.addCleanup(lambda: hooks._hooks.update(pre_file_save=[h for h in hooks._hooks["pre_file_save"] if h[1] is not _flip]))
        flags, real = [], akasa_vfs._resolve_physical_path
        with patch.object(akasa_vfs, "_resolve_physical_path", side_effect=lambda p, w, a=False: (flags.append(bool(a)), real(p, w, a))[1]):
            ticket = execute_vfs_save("default", "vfs://alpha/n.txt", "n", {"delete_source": "vfs://alpha/d/a.txt"})["ticket"]
            sync_vfs_barrier("default", seqs=[ticket])
        self.assertFalse(self.mine.exists())
        self.assertEqual(set(flags), {False})
        rows = get_connection("workers", workspace_id="default").execute("SELECT filepath, mutation_type FROM vfs_event_log").fetchall()
        self.assertEqual(sorted(tuple(row) for row in rows), [("vfs://alpha/d/a.txt", "deleted"), ("vfs://alpha/n.txt", "added")])

    def test_a_hook_cannot_hide_a_refusal_from_its_ticket(self):
        """The third review: the failure was recorded from the data the hooks were handed, so one could drop the ticket
        and leave readers on content that was never written."""
        def _hide(data=None, **_kwargs):
            data.update(_pending_seq=None, filepath="vfs://alpha/other.txt")
        hooks.on("pre_file_save")(_hide)
        self.addCleanup(lambda: hooks._hooks.update(pre_file_save=[h for h in hooks._hooks["pre_file_save"] if h[1] is not _hide]))
        self.relinked()
        ticket = execute_vfs_save("default", "vfs://alpha/d/a.txt", "X")["ticket"]
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual(caught.exception.failures[0]["filepath"], "vfs://alpha/d/a.txt")
        self.assertFalse(akasa_vfs.has_pending_vfs_write((self.vol / "d" / "a.txt").as_posix()))
        self.assertEqual(VFSTransaction("default").read("vfs://alpha/d_was/a.txt"), "mine")

    def test_a_bulk_skips_only_the_refused_operation(self):
        """Holds the bulk's rule for the check after the hooks: a refused write is skipped, the others are written."""
        self.relinked()
        body, _ = execute_vfs_bulk("default", [
            {"action": "save", "filepath": "vfs://alpha/d/a.txt", "content": "X"},
            {"action": "save", "filepath": "vfs://alpha/third.txt", "content": "3"}])
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=body["tickets"])
        self.assertEqual([f["ticket"] for f in caught.exception.failures], body["tickets"][:1])
        self.assertEqual((self.vol / "third.txt").read_text(encoding="utf-8"), "3")

    def test_a_batch_that_makes_the_destination_folder_still_moves_into_it(self):
        """Holds: the batch is checked whole before its first save makes the folder; the move goes by its own later check.
        The hooks hear of both its paths."""
        heard = []

        def _hear(filepath=None, **_kwargs):
            heard.append(filepath)
        hooks.on("pre_file_save")(_hear)
        self.addCleanup(lambda: hooks._hooks.update(pre_file_save=[h for h in hooks._hooks["pre_file_save"] if h[1] is not _hear]))
        self.write("a.txt", "A")
        body, _ = akasa_vfs.execute_vfs_batch("default", [
            {"action": "save", "filepath": "vfs://alpha/box/x.txt", "content": "x"},
            {"action": "move", "filepath": "vfs://alpha/a.txt", "dest_path": "vfs://alpha/box"}])
        sync_vfs_barrier("default", seqs=body["tickets"])
        self.assertEqual(sorted(os.listdir(self.vol / "box")), ["a.txt", "x.txt"])
        self.assertEqual(heard, ["vfs://alpha/box/x.txt", "vfs://alpha/a.txt", "vfs://alpha/box"])

    def test_a_batch_stops_at_the_refused_operation(self):
        """Fails: every operation runs. What ran before it stays; the rest are not run."""
        done = []

        def _hook(filepath=None, **_kwargs):
            if filepath.endswith("d/a.txt") and not done:
                done.append(filepath)
                (self.vol / "d").rename(self.vol / "d_was")
                os.symlink(self.vol / "held", self.vol / "d")
        hooks.on("pre_file_save")(_hook)
        self.addCleanup(lambda: hooks._hooks.update(pre_file_save=[h for h in hooks._hooks["pre_file_save"] if h[1] is not _hook]))
        body, _ = akasa_vfs.execute_vfs_batch("default", [
            {"action": "save", "filepath": "vfs://alpha/first.txt", "content": "1"},
            {"action": "save", "filepath": "vfs://alpha/d/a.txt", "content": "X"},
            {"action": "save", "filepath": "vfs://alpha/third.txt", "content": "3"}])
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=body["tickets"])
        self.assertEqual([f["ticket"] for f in caught.exception.failures], body["tickets"][1:])
        self.assertEqual([(self.vol / n).exists() for n in ("first.txt", "third.txt")], [True, False])
        self.assertEqual(self.theirs.read_text(encoding="utf-8"), "THEIRS")


class TestAnswersAndOverlaps(_Rules):

    def test_bulk_and_batch_answers_name_no_real_path(self):
        """Fails: each operation in the 202 answer carries `_identities`, which hold real host paths."""
        for call in (execute_vfs_bulk, akasa_vfs.execute_vfs_batch):
            with self.subTest(call=call.__name__):
                body, _ = call("default", [{"action": "save", "filepath": "vfs://alpha/n.txt", "content": "n"}])
                self.assertNotIn(self.root.as_posix(), json.dumps(body, default=str))
                self.assertFalse([k for op in body["operations"] for k in op if k in ("_identities", "_batch")])

    def test_a_folder_moved_over_another_operations_file_is_an_overlap(self):
        """Fails: a move's landing is not checked against the batch's other files, so both are queued."""
        self.write("dir/a.txt")
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", [
                {"action": "move", "filepath": "vfs://alpha/dir", "dest_path": "vfs://alpha/x"},
                {"action": "save", "filepath": "vfs://alpha/x/dir/in.txt", "content": "i"},
            ])
        self.assertEqual(_kinds(caught), ["overlap"])

    def test_a_saves_old_file_covering_another_operations_file_is_an_overlap(self):
        """Fails: the batch writes old/x.txt, then the save's os.remove fails on the folder old mid-batch."""
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", [
                {"action": "save", "filepath": "vfs://alpha/old/x.txt", "content": "x"},
                {"action": "save", "filepath": "vfs://alpha/n.txt", "content": "n", "delete_source": "vfs://alpha/old"}])
        self.assertEqual(_kinds(caught), ["overlap"])

    def test_a_save_whose_old_file_is_a_folder_is_refused_at_the_check(self):
        """Fails: the save is queued, and the worker's os.remove fails on the folder mid-batch. (A protected file in it is
        named too: round 2's mutant M30 survived.)"""
        self.write("old/inner.txt")
        self.guard("old/inner.txt")
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", [
                {"action": "save", "filepath": "vfs://alpha/n.txt", "content": "n", "delete_source": "vfs://alpha/old"}])
        self.assertEqual(_kinds(caught), ["overlap", "protected"])
        self.assertTrue(_refused(execute_vfs_save("default", "vfs://alpha/n.txt", "n", {"delete_source": "vfs://alpha/old"})))
        sync_vfs_barrier("default")
        self.assertTrue((self.vol / "old" / "inner.txt").exists())
        self.assertFalse((self.vol / "n.txt").exists())


class TestTransactionProposals(_Rules):

    def setUp(self):
        super().setUp()
        self.guard("guarded.json")
        self.guarded = self.write("guarded.json", "G")

    def test_no_proposal_leaves_a_transaction_refused_while_buffering(self):
        """Fails: the protected save goes to the handler at once, before a later write refuses the transaction."""
        with self.assertRaises(akasa_vfs.VFSBatchRefused):
            with VFSTransaction("default") as vfs:
                vfs.save("vfs://alpha/guarded.json", "X")
                vfs.save("vfs://nowhere/x.txt", "x")
        self.assertEqual(self.requests, [])

    def test_no_proposal_leaves_a_transaction_refused_at_commit(self):
        """Fails: as above, with the transaction refused when it commits (a folder turned into a link out of it)."""
        (self.vol / "d").mkdir()
        with self.assertRaises(akasa_vfs.VFSBatchRefused):
            with VFSTransaction("default") as vfs:
                vfs.save("vfs://alpha/guarded.json", "X")
                vfs.save("vfs://alpha/d/x.txt", "x")
                os.rmdir(self.vol / "d")
                os.symlink(self.outside, self.vol / "d")
        self.assertEqual(self.requests, [])

    def test_a_held_proposal_passes_the_door_again_at_commit(self):
        """Fails: the proposal went out while buffering; a gate that refuses it by commit time is never asked again."""
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            with VFSTransaction("default") as vfs:
                vfs.save("vfs://alpha/guarded.json", "X")
                self.refuse.add("guarded.json")
        self.assertEqual((_kinds(caught), self.requests), (["refused"], []))

    def test_the_proposal_goes_out_once_the_transaction_passes(self):
        """Fails: the caller gets the handler's answer while buffering, and `protected` doesn't exist."""
        with VFSTransaction("default") as vfs:
            answer = vfs.save("vfs://alpha/guarded.json", "X")
            vfs.save("vfs://alpha/n.txt", "n")
            self.assertEqual((answer["status"], self.requests), ("buffered", []))
        self.assertEqual([(r["action"], r["filepath"]) for r in self.requests], [("save", "vfs://alpha/guarded.json")])
        self.assertEqual([p["status"] for p in vfs.protected], ["pending_confirmation"])
        sync_vfs_barrier("default")
        self.assertEqual(((self.vol / "n.txt").exists(), self.guarded.read_text(encoding="utf-8")), (True, "G"))

    def test_a_transaction_bulk_with_a_refused_item_raises(self):
        """Holds (round 2's mutant M9 survived): it raises at the bulk call, buffering nothing (not only at commit)."""
        with VFSTransaction("default") as vfs:
            with self.assertRaises(akasa_vfs.VFSBatchRefused):
                vfs.bulk([{"action": "save", "filepath": "vfs://nowhere/x.txt", "content": "x"}])
            self.assertEqual(vfs._buffer, [])

    def test_a_transaction_bulk_refused_by_the_gate_raises_the_gates_own_error(self):
        """Holds (Opus's mutant M11 survived): the host's error passes through, not VFSBatchRefused."""
        self.refuse.add("blocked.txt")
        with self.assertRaises(PermissionError) as caught:
            with VFSTransaction("default") as vfs:
                vfs.bulk([{"action": "save", "filepath": "vfs://alpha/blocked.txt", "content": "x"}])
        self.assertIs(type(caught.exception), PermissionError)

    def test_a_batch_under_the_public_origin_is_refused(self):
        """Holds (round 2's mutant M10 survived)."""
        with execution_frame(workspace_id="default", origin="public"), self.assertRaises(akasa_vfs.VFSBatchRefused):
            akasa_vfs.execute_vfs_batch("default", [{"action": "save", "filepath": "vfs://alpha/n.txt", "content": "n"}])
        sync_vfs_barrier("default")
        self.assertFalse((self.vol / "n.txt").exists())

    def test_a_named_refusal_is_answered_even_when_the_gate_refuses_too(self):
        """Holds (round 2's mutant M6 survived): a path refused for what it names is answered, not raised."""
        self.refuse.add("guarded.json")
        body, status = execute_vfs_move("default", "vfs://alpha/guarded.json", "ws://default/vfs/y.json")
        self.assertEqual((status, [r["kind"] for r in body["refused"]]), (403, ["read_only"]))


class TestWhereIdentitiesLiveAndSpelling(_Rules):

    def test_a_file_in_a_nested_volume_lives_in_the_deepest_one(self):
        """Holds (round 2's mutant M12, Opus's M13, survived): no test had nested mounts."""
        inner = self.vol / "inner"
        self.mount("inner", inner)
        (inner / "f.txt").parent.mkdir(parents=True, exist_ok=True)
        (inner / "f.txt").write_text("f", encoding="utf-8")
        ident = akasa_vfs.file_identity("vfs://alpha/inner/f.txt", "default")
        self.assertEqual((ident.volume, ident.uri), ("vfs://inner", "vfs://inner/f.txt"))

    def test_equal_identities_carry_the_spelling_on_disk(self):
        """Fails: on a folding volume `.real` and `.uri` keep the caller's spelling, so one file has two URIs."""
        self.folding()
        real = self.write("Docs/ReadMe.md")
        shouted = akasa_vfs.file_identity("vfs://alpha/DOCS/README.MD", "default")
        spelled = akasa_vfs.file_identity("vfs://alpha/Docs/ReadMe.md", "default")
        self.assertEqual(shouted, spelled)
        for ident in (shouted, spelled):
            self.assertEqual((ident.real, ident.uri), (real.as_posix(), "vfs://alpha/Docs/ReadMe.md"))

    def test_akasas_disk_checks_read_the_real_path(self):
        """Fails: the configuration gate reads the disk at the folded identity, finds nothing, and answers None for a
        folder that holds a control directory."""
        self.folding(None)
        holder = self.root / "Holder"
        (holder / ".akasa").mkdir(parents=True)
        ident = akasa_vfs.path_identity(holder.as_posix(), "default")
        self.assertNotEqual(str(ident), ident.real)
        self.assertEqual(config_write_permission_for(ident), "write_secret")


# Round 4. Each test names what it fails on in round 3's tree.


class TestNestedVolumesWithTheirOwnDriver(_Rules):

    def setUp(self):
        super().setUp()
        self.locked = self.vol / "locked"
        self.locked.mkdir()
        (self.locked / "f.txt").write_text("L", encoding="utf-8")
        register_driver("ctx", _Refuser(), volume="locked")
        self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", "locked"), None)
        akasa_vfs.mount_volume("default", "ctx", "locked", self.locked.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "ctx", "locked"), None)
        os.symlink(self.locked / "f.txt", self.vol / "lk_in")
        os.symlink(self.locked, self.vol / "lkdir")

    def test_a_nested_volume_is_never_written_through_its_parents_uri(self):
        """Fails: the default driver takes any path under its own folder, so ctx://locked's driver is never asked, with
        or without a link."""
        for uri in ("vfs://alpha/locked/f.txt", "vfs://alpha/lk_in", "vfs://alpha/lkdir/new.txt", "vfs://alpha/locked/new.txt"):
            for name, call in (("save", lambda: execute_vfs_save("default", uri, "W")),
                               ("delete", lambda: execute_vfs_delete("default", uri)[0])):
                with self.subTest(uri=uri, call=name):
                    body = call()
                    self.assertEqual([r["kind"] for r in body.get("refused") or []], ["outside_volume"], body)
        sync_vfs_barrier("default")
        self.assertEqual((self.locked / "f.txt").read_text(encoding="utf-8"), "L")
        self.assertEqual(sorted(p.name for p in self.locked.iterdir()), ["f.txt"])

    def test_reading_through_the_parent_names_nothing_either(self):
        """Fails: the read resolves through alpha's driver into ctx://locked."""
        self.assertIsNone(akasa_vfs.resolve_physical_path("vfs://alpha/locked/f.txt", "default"))
        self.assertEqual(akasa_vfs.resolve_physical_path("vfs://alpha/keep.txt", "default"), self.keep.as_posix())

    def test_a_link_out_of_a_volume_with_its_own_driver_is_that_drivers_answer(self):
        """Holds (Fable's mut3 m31 survived): akasa doesn't judge a path its own driver refused; it names nothing (400)."""
        os.symlink(self.outside, self.locked / "out")
        body = execute_vfs_save("default", "ctx://locked/out/o.txt", "x")
        self.assertEqual([r["kind"] for r in body["refused"]], ["unresolvable"], body)


class TestVolumeRootsAreCached(_Rules):

    def test_the_roots_are_worked_out_once_per_mount_table(self):
        """Fails: every check, located call and recheck works out every mount's root identity again."""
        akasa_vfs.volume_roots("default")
        with patch.object(akasa_vfs_identity, "_identity_of_physical", wraps=akasa_vfs_identity._identity_of_physical) as spy, \
                patch("akasa.vfs_router._identity_of_physical", new=spy):
            akasa_vfs.volume_roots("default")
            execute_vfs_save("default", "vfs://alpha/n.txt", "n")
            calls = [c.args[0] for c in spy.call_args_list]
        self.assertNotIn(self.vol.as_posix(), calls)

    def test_the_cache_follows_mounts_and_the_case_probe(self):
        """Guard (holds on round 3, which has no cache): a mount, an unmount or a new case probe is seen at once."""
        beta = self.root / "beta"
        beta.mkdir()
        self.assertEqual([r.volume for r in akasa_vfs.volume_roots("default")], ["vfs://alpha"])
        self.mount("beta", beta)
        self.assertEqual(sorted(r.volume for r in akasa_vfs.volume_roots("default")), ["vfs://alpha", "vfs://beta"])
        akasa_vfs._MOUNT_TABLE.pop(("default", "vfs", "beta"))
        self.assertEqual([r.volume for r in akasa_vfs.volume_roots("default")], ["vfs://alpha"])
        self.assertFalse(akasa_vfs.volume_roots("default")[0].folded)
        self.folding()
        self.assertTrue(akasa_vfs.volume_roots("default")[0].folded)


def _refuse_all():
    raise PermissionError("refused: app")


class TestTheGateSeesWhereAMoveLands(_Rules):

    def test_a_move_into_a_folder_is_judged_where_it_lands(self):
        """Fails: the gate sees the moved file and the destination folder, never app/config.json."""
        (self.vol / "app").mkdir()
        self.write("x/config.json", "EVIL")
        guarded = akasa_vfs.path_identity((self.vol / "app" / "config.json").as_posix(), "default")
        seen = []

        def rule(*paths):
            seen.extend(paths)
            if any(p == guarded for p in paths):
                raise PermissionError("refused: app/config.json")
        real = akasa_vfs_guard._WRITE_AUTHORIZER
        akasa_vfs_guard.set_vfs_write_authorizer(rule)
        self.addCleanup(akasa_vfs_guard.set_vfs_write_authorizer, real)
        with self.assertRaises(PermissionError):
            execute_vfs_move("default", "vfs://alpha/x/config.json", "vfs://alpha/app")
        with self.assertRaises(akasa_vfs.VFSBatchRefused):
            akasa_vfs.execute_vfs_batch("default", [{"action": "move", "filepath": "vfs://alpha/x/config.json", "dest_path": "vfs://alpha/app"}])
        folder = akasa_vfs.path_identity((self.vol / "app").as_posix(), "default")
        akasa_vfs_guard.set_vfs_write_authorizer(lambda *paths: [p for p in paths if folder.contains(p)] and _refuse_all())
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:  # folder and landing both refused: named once
            akasa_vfs.execute_vfs_batch("default", [{"action": "move", "filepath": "vfs://alpha/x/config.json", "dest_path": "vfs://alpha/app"}])
        self.assertEqual([r["filepath"] for r in caught.exception.refused], ["vfs://alpha/app"])
        sync_vfs_barrier("default")
        self.assertFalse((self.vol / "app" / "config.json").exists())


class TestTheProbeStaysInsideItsVolume(_Rules):

    def test_a_volume_root_is_not_judged_by_its_name_in_the_parent_filesystem(self):
        """Fails: the probe stats the root's swapped-case name in the parent filesystem (another device) and answers
        for the volume by that."""
        root = self.vol / "Cf"
        (root / "123").mkdir(parents=True)
        real_stat, asked = os.stat, []

        def stat(path, *a, **k):
            asked.append(Path(path))
            found = real_stat(path, *a, **k)
            if Path(path) == self.vol:  # alpha is another device: Cf is the root of its own volume
                return SimpleNamespace(st_dev=found.st_dev + 1, st_ino=found.st_ino, st_mode=found.st_mode)
            return found
        with patch.object(akasa_vfs_identity.os, "stat", side_effect=stat):
            self.assertIsNone(akasa_vfs_identity._probe_case_insensitive((root / "123").as_posix()))
            (root / "Sub").mkdir()
            self.assertIs(akasa_vfs_identity._probe_case_insensitive((root / "123").as_posix()), False)  # judged inside: sUB is absent
        self.assertNotIn(self.vol / "cF", asked)


class TestNoGuessingLeft(_Rules):

    def test_an_empty_scheme_is_refused(self):
        """Fails: '://alpha/keep.txt' is read as vfs://alpha/keep.txt, and the door deletes it."""
        with self.assertRaises(UnresolvablePath):
            akasa_vfs.file_identity("://alpha/keep.txt", "default")
        body, status = execute_vfs_delete("default", "://alpha/keep.txt")
        self.assertEqual((status, [r["kind"] for r in body["refused"]]), (400, ["invalid"]))
        sync_vfs_barrier("default")
        self.assertTrue(self.keep.exists())

    def test_the_public_resolver_reads_no_bare_path(self):
        """Fails: resolve_physical_path('alpha/keep.txt') reads the bare path as vfs://alpha/keep.txt."""
        for bare in ("alpha/keep.txt", "/alpha/keep.txt", "://alpha/keep.txt"):
            with self.subTest(path=bare):
                self.assertIsNone(akasa_vfs.resolve_physical_path(bare, "default"))
        self.assertEqual(akasa_vfs.resolve_physical_path("vfs://alpha/keep.txt", "default"), self.keep.as_posix())


class TestRound4Transactions(_Rules):

    def setUp(self):
        super().setUp()
        akasa_vfs._PROTECTED_VFS_TARGETS.clear()
        akasa_vfs.register_protected_vfs_targets("guarded.json")
        self.guarded = self.write("guarded.json", "G")

    def test_a_transaction_with_no_handler_is_refused_whole(self):
        """Fails: with no handler the protected save is answered 403 and the rest of the transaction commits."""
        steps = {"save": lambda vfs: vfs.save("vfs://alpha/guarded.json", "X"),
                 "bulk": lambda vfs: vfs.bulk([{"action": "save", "filepath": "vfs://alpha/guarded.json", "content": "X"}])}
        for name, step in steps.items():
            with self.subTest(step=name):
                with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
                    with VFSTransaction("default") as vfs:
                        vfs.save("vfs://alpha/ok.txt", "ok")
                        step(vfs)
                self.assertEqual(_kinds(caught), ["protected"])
        sync_vfs_barrier("default")
        self.assertFalse((self.vol / "ok.txt").exists())
        self.assertEqual(self.guarded.read_text(encoding="utf-8"), "G")

    def test_an_old_file_that_is_the_saved_file_is_not_removed(self):
        """Fails: delete_source is compared by path, so on a folding volume a save whose old file differs only by case
        writes the file and then removes it (simulated here: the old spelling is removed)."""
        self.folding()
        old = self.write("Note.txt", "old")
        queued = []
        real = akasa_vfs._enqueue_vfs_write
        with patch.object(akasa_vfs, "_enqueue_vfs_write", side_effect=lambda *a, **k: (queued.append(a[3]), real(*a, **k))):
            execute_vfs_save("default", "vfs://alpha/note.txt", "new", {"delete_source": "vfs://alpha/Note.txt"})
        sync_vfs_barrier("default")
        self.assertNotIn("delete_source", queued[0])
        self.assertTrue(old.exists())


# Round 5. Each test names what it fails on in round 4's tree.


class _ExtendsDefault(akasa_vfs.DefaultVFSDriver):
    def resolve(self, uri_obj, workspace_id, physical_target):
        return super().resolve(uri_obj, workspace_id, physical_target)


class _DelegatesToDefault:
    def resolve(self, uri_obj, workspace_id, physical_target):
        return akasa_vfs.DefaultVFSDriver().resolve(uri_obj, workspace_id, physical_target)


class TestDriversThatExtendTheDefault(_Rules):

    def own(self, scheme, volume, driver, folder):
        folder.mkdir(parents=True, exist_ok=True)
        register_driver(scheme, driver, volume=volume)
        self.addCleanup(akasa_vfs._DRIVERS.pop, (scheme, volume), None)
        akasa_vfs.mount_volume("default", scheme, volume, folder.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", scheme, volume), None)
        (folder / "n.md").write_text("N", encoding="utf-8")

    def test_a_driver_that_extends_or_delegates_to_the_default_serves_its_own_volume(self):
        """Fails: the default driver refuses a path in a volume whose driver isn't exactly itself, its own volume too."""
        self.own("ctx", "notes", _ExtendsDefault(), self.root / "notes")
        self.own("ctx", "tmpl", _DelegatesToDefault(), self.root / "tmpl")
        for volume in ("notes", "tmpl"):
            with self.subTest(volume=volume):
                uri = f"ctx://{volume}/n.md"
                self.assertEqual(akasa_vfs.resolve_physical_path(uri, "default"), (self.root / volume / "n.md").as_posix())
                self.assertEqual(VFSTransaction("default").read(uri), "N")
                self.assertEqual(execute_vfs_save("default", uri, "X")["status"], "accepted")
        sync_vfs_barrier("default")
        self.assertEqual((self.root / "notes" / "n.md").read_text(encoding="utf-8"), "X")

    def test_such_a_volume_nested_in_another_is_still_its_own(self):
        """Fails at its last line (round 4 resolves nothing in a volume whose driver extends the default one); the nested
        refusal itself held: reached through alpha's URI, a volume with its own driver is refused."""
        self.own("ctx", "notes", _ExtendsDefault(), self.vol / "notes")
        body = execute_vfs_save("default", "vfs://alpha/notes/n.md", "X")
        self.assertEqual([r["kind"] for r in body["refused"]], ["outside_volume"], body)
        self.assertEqual(execute_vfs_save("default", "ctx://notes/n.md", "Y")["status"], "accepted")

    def test_a_default_volume_sharing_its_folder_with_a_driver_volume_is_refused(self):
        """Holds (Fable's mut4 m2 survived): the tie rule. On one folder, every volume but the URI's own must be served
        by the default driver."""
        shared = self.root / "shared"
        self.own("ctx", "locked", _Refuser(), shared)
        self.mount("beta", shared)
        self.assertIsNone(akasa_vfs.resolve_physical_path("vfs://beta/n.md", "default"))


class TestTheRootsCacheFollowsLinks(_Rules):

    def linked_volume(self):
        t1, t2 = self.root / "t1", self.root / "t2"
        for t in (t1, t2):
            (t / "f.txt").parent.mkdir(parents=True)
            (t / "f.txt").write_text(t.name, encoding="utf-8")
        os.symlink(t1, self.root / "m")
        self.mount("m", self.root / "m")
        return t1, t2

    def test_a_mount_folder_link_re_pointed_is_seen(self):
        """Fails: the cache is keyed by the link's lstat, which a re-made link can share; the old root is kept and the
        new one deleted."""
        t1, t2 = self.linked_volume()
        self.assertEqual(execute_vfs_delete("default", "vfs://m/")[1], 403)
        for _ in range(3):  # a re-made link often gets the old one's inode
            os.remove(self.root / "m")
            os.symlink(t2, self.root / "m")
            self.assertEqual(akasa_vfs.volume_roots("default")[-1].real, t2.as_posix())
            body, status = execute_vfs_delete("default", "vfs://m/")
            self.assertEqual((status, body["refused"][0]["kind"]), (403, "volume_root"))
            os.remove(self.root / "m")
            os.symlink(t1, self.root / "m")
        sync_vfs_barrier("default")
        self.assertTrue(t1.exists() and t2.exists())

    def test_a_parent_link_re_pointed_is_seen(self):
        """Guard (holds on round 4, whose lstat of the mount folder goes through the parent link): a parent link
        re-pointed is seen."""
        for v in ("v1", "v2"):
            (self.root / v / "vol").mkdir(parents=True)
        os.symlink(self.root / "v1", self.root / "cur")
        self.mount("cv", self.root / "cur" / "vol")
        akasa_vfs.volume_roots("default")
        os.remove(self.root / "cur")
        os.symlink(self.root / "v2", self.root / "cur")
        body, status = execute_vfs_delete("default", "vfs://cv/")
        self.assertEqual((status, body["refused"][0]["kind"]), (403, "volume_root"))
        sync_vfs_barrier("default")
        self.assertTrue((self.root / "v2" / "vol").is_dir())

    def test_a_cache_cleared_by_another_thread_still_answers(self):
        """Fails: _roots stores its entry and reads it back; a clear in between raises KeyError."""
        class Cleared(dict):
            def __setitem__(self, key, value):
                super().__setitem__(key, value)
                self.clear()  # another thread clearing the full cache, at the worst moment
        with patch("akasa.vfs_router._ROOTS_CACHE", Cleared()):
            self.assertEqual([r.volume for r in akasa_vfs.volume_roots("default")], ["vfs://alpha"])


class TestTheReadSideStopsGuessing(_Rules):

    def test_a_transaction_reads_no_bare_path_or_empty_scheme(self):
        """Fails: read('://alpha/keep.txt') reads keep.txt (only '://' is checked)."""
        for guess in ("://alpha/keep.txt", "alpha/keep.txt"):
            with self.subTest(path=guess), self.assertRaises(ValueError):
                VFSTransaction("default").read(guess)
        self.assertEqual(VFSTransaction("default").read("vfs://alpha/keep.txt"), "k")

    def test_walk_lists_no_bare_path_and_nothing_in_a_driver_volume(self):
        """Fails: walk('alpha') and walk('://alpha') walk alpha, and walk('vfs://alpha') lists locked/f.txt."""
        locked = self.vol / "locked"
        locked.mkdir()
        (locked / "f.txt").write_text("L", encoding="utf-8")
        register_driver("ctx", _Refuser(), volume="locked")
        self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", "locked"), None)
        akasa_vfs.mount_volume("default", "ctx", "locked", locked.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "ctx", "locked"), None)
        os.symlink(locked / "f.txt", self.vol / "lk_in")
        for guess in ("alpha", "://alpha"):
            with self.subTest(path=guess):
                self.assertEqual(list(VFSTransaction("default").walk(guess)), [])
        self.assertEqual(sorted(VFSTransaction("default").walk("vfs://alpha")), ["vfs://alpha/keep.txt"])


class TestRound5Probes(_Rules):

    def test_a_folding_volume_mounted_under_another_spelling_still_holds_its_paths(self):
        """Holds (Fable's mut4 m3 survived): on a folding volume the deepest-volume rule matches folded spellings."""
        self.folding()
        akasa_vfs.mount_volume("default", "vfs", "upper", (self.root / "ALPHA").as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "vfs", "upper"), None)
        self.assertIsNotNone(akasa_vfs.resolve_physical_path("vfs://upper/keep.txt", "default"))

    def test_the_inside_probe_never_follows_a_link(self):
        """Holds (Fable's mut4 m4 survived): a link in the volume's root may lead anywhere; it is not probed."""
        root = self.vol / "Cf"
        (root / "123").mkdir(parents=True)
        os.symlink(self.outside, root / "Lnk")
        real_stat = os.stat

        def stat(path, *a, **k):
            found = real_stat(path, *a, **k)
            if Path(path) == self.vol:
                return SimpleNamespace(st_dev=found.st_dev + 1, st_ino=found.st_ino, st_mode=found.st_mode)
            return found
        with patch.object(akasa_vfs_identity.os, "stat", side_effect=stat):
            self.assertIsNone(akasa_vfs_identity._probe_case_insensitive((root / "123").as_posix()))


class TestRootsSnapshots(_Rules):

    def test_the_cache_key_is_the_real_path_not_only_the_inode(self):
        """Fails: round 4 keys the cache by the mount folder's lstat; two targets that share (device, inode), as a
        deleted folder's reused inode would, must be told apart by their real paths."""
        t1, t2 = self.root / "t1", self.root / "t2"
        t1.mkdir(), t2.mkdir()
        os.symlink(t1, self.root / "m")
        self.mount("m", self.root / "m")
        self.addCleanup(akasa_vfs_identity.reset)
        real_stat, twins = os.stat, (t1.as_posix(), t2.as_posix())

        def stat(path, *a, **k):
            found = real_stat(path, *a, **k)
            return SimpleNamespace(st_dev=found.st_dev, st_ino=1, st_mode=found.st_mode) if str(path) in twins else found
        with patch("akasa.vfs_router.os.stat", side_effect=stat):
            self.assertEqual(akasa_vfs.volume_roots("default")[-1].real, t1.as_posix())
            os.remove(self.root / "m")
            os.symlink(t2, self.root / "m")
            self.assertEqual(akasa_vfs.volume_roots("default")[-1].real, t2.as_posix())
