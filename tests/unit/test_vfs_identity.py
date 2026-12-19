"""File identity and the one write door.

A path names a file by its identity: the real file on disk with links followed, case folded below the mount point of a
case-insensitive volume, and for a file that doesn't exist yet its folder's real path plus its name. A path with no
identity is refused, never skipped. Every write (a batch, and each per-call save, delete and move) resolves every path it
touches to an identity, passes the write gate once over all of them before anything is staged, and is written only if
every operation passes. Each test names what it fails on in the tree before this change (akasa 0.15.2).
"""
import json
import os
import pickle
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import akasa
import akasa.utils as akasa_utils
import akasa.vfs as akasa_vfs
import akasa.vfs_guard as akasa_vfs_guard
from akasa.context import execution_frame
from akasa.vfs import (
    DefaultVFSDriver,
    VFSTransaction,
    execute_vfs_bulk,
    execute_vfs_delete,
    execute_vfs_move,
    execute_vfs_save,
    has_pending_vfs_write,
    mount_volume,
    register_driver,
    set_protected_write_handler,
    sync_vfs_barrier,
)
from akasa.workers import _init_worker_schema

try:  # imported softly so that, before this change, each test fails on its own reason
    import akasa.vfs_identity as akasa_vfs_identity
except ImportError:
    akasa_vfs_identity = None


class _Volume(unittest.TestCase):
    """A workspace with one mounted volume ('alpha'), a folder outside it, and a spy on the write gate."""

    def setUp(self):
        self.orig_cwd = akasa_utils.get_daemon_cwd()
        self.orig_env_ctrl = os.environ.get("AKASA_CONTROL_DIR")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        control = self.root / ".akasa"
        (control / "cache" / "db").mkdir(parents=True)
        self.vol = self.root / "alpha"
        self.vol.mkdir()
        self.outside = self.root / "outside"
        self.outside.mkdir()
        akasa.reset_state(cwd=self.root.as_posix(), control_dir=".akasa")
        (control / "workspaces.json").write_text(json.dumps({"workspaces": {"default": {"config_path": "config.json"}}}), encoding="utf-8")
        (control / "config.json").write_text(json.dumps({"workspace_root": self.root.as_posix()}), encoding="utf-8")
        _init_worker_schema("default")
        register_driver("vfs", DefaultVFSDriver())
        saved_mounts = dict(akasa_vfs._MOUNT_TABLE)  # other tests' mounts stay in the table; this workspace starts with alpha alone
        akasa_vfs._MOUNT_TABLE.clear()
        self.addCleanup(lambda: (akasa_vfs._MOUNT_TABLE.clear(), akasa_vfs._MOUNT_TABLE.update(saved_mounts)))
        mount_volume("default", "vfs", "alpha", self.vol.as_posix())
        self.gate_calls = []
        real_gate = akasa_vfs_guard._WRITE_AUTHORIZER
        self.refuse = set()

        def spy(*paths):
            self.gate_calls.append(paths)
            for p in paths:
                if Path(str(p)).name in self.refuse:
                    raise PermissionError(f"spy refuses {Path(str(p)).name}")
            if real_gate is not None:
                real_gate(*paths)
        akasa_vfs_guard.set_vfs_write_authorizer(spy)
        self.addCleanup(akasa_vfs_guard.set_vfs_write_authorizer, real_gate)
        self.saved_targets = set(akasa_vfs._PROTECTED_VFS_TARGETS)
        self.addCleanup(lambda: (akasa_vfs._PROTECTED_VFS_TARGETS.clear(), akasa_vfs._PROTECTED_VFS_TARGETS.update(self.saved_targets)))
        self.addCleanup(set_protected_write_handler, None)

    def tearDown(self):
        akasa.reset_state(cwd=self.orig_cwd, control_dir=self.orig_env_ctrl or ".akasa")

    def write(self, rel, text="x"):
        path = self.vol / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return path

    def identity(self, uri):
        return akasa_vfs.file_identity(uri, "default")


class TestFileIdentity(_Volume):

    def test_a_linked_file_is_its_target(self):
        """Fails: akasa has no file_identity."""
        real = self.write("real.txt")
        os.symlink(real, self.vol / "link.txt")
        self.assertEqual(self.identity("vfs://alpha/link.txt"), self.identity("vfs://alpha/real.txt"))
        self.assertEqual(str(self.identity("vfs://alpha/link.txt")), real.as_posix())

    def test_a_file_in_a_linked_folder_is_the_file_in_the_real_folder(self):
        """Fails: akasa has no file_identity."""
        self.write("src/mod.py")
        os.symlink(self.vol / "src", self.vol / "lib")
        self.assertEqual(self.identity("vfs://alpha/lib/mod.py"), self.identity("vfs://alpha/src/mod.py"))
        self.assertEqual(self.identity("vfs://alpha/lib"), self.identity("vfs://alpha/src"))

    def test_a_new_file_in_a_linked_folder_is_the_real_folder_plus_its_name(self):
        """Fails: akasa has no file_identity."""
        (self.vol / "src").mkdir()
        os.symlink(self.vol / "src", self.vol / "lib")
        self.assertEqual(str(self.identity("vfs://alpha/lib/new.py")), (self.vol / "src" / "new.py").as_posix())

    def test_a_link_out_of_the_volume_is_the_file_it_points_at(self):
        """Fails: akasa has no file_identity (and the volume router answers the volume's own folder for it)."""
        target = self.outside / "secret.txt"
        target.write_text("outside", encoding="utf-8")
        os.symlink(target, self.vol / "away.txt")
        self.assertEqual(str(self.identity("vfs://alpha/away.txt")), target.as_posix())

    def test_dots_and_doubled_slashes_name_the_same_file(self):
        """Fails: akasa has no file_identity."""
        self.write("a/b.txt")
        plain = self.identity("vfs://alpha/a/b.txt")
        for spelling in ("vfs://alpha/./a/b.txt", "vfs://alpha/a//b.txt", "vfs://alpha/a/x/../b.txt", "vfs://alpha//a/./b.txt"):
            with self.subTest(spelling=spelling):
                self.assertEqual(self.identity(spelling), plain)

    def test_a_path_with_no_identity_raises(self):
        """Fails: akasa has no file_identity or UnresolvablePath."""
        self.write("file.txt")
        os.symlink(self.vol / "loop_b", self.vol / "loop_a")
        os.symlink(self.vol / "loop_a", self.vol / "loop_b")
        unresolvable = akasa_vfs.UnresolvablePath
        for uri in ("vfs://beta/x.txt", "vfs://alpha/../outside/x.txt", "vfs://alpha/loop_a", "vfs://alpha/loop_a/new.txt",
                    "vfs://alpha/file.txt/under", "", "   "):
            with self.subTest(uri=uri):
                with self.assertRaises(unresolvable):
                    self.identity(uri)

    def test_identities_compare_by_value_and_survive_pickling(self):
        """Fails: akasa has no file_identity."""
        self.write("v.txt")
        first, second = self.identity("vfs://alpha/v.txt"), self.identity("vfs://alpha/./v.txt")
        self.assertIsNot(first, second)
        self.assertEqual(first, second)
        self.assertEqual(len({first, second}), 1)
        again = pickle.loads(pickle.dumps(first))
        self.assertEqual(again, first)
        self.assertEqual((again.real, again.folded), (first.real, first.folded))

    def test_a_folder_contains_everything_under_it_and_nothing_beside_it(self):
        """Fails: akasa has no file_identity."""
        self.write("pkg/sub/deep.txt")
        self.write("pkgx/other.txt")
        os.symlink(self.vol / "pkg", self.vol / "alias")
        folder = self.identity("vfs://alpha/pkg")
        self.assertTrue(folder.contains(self.identity("vfs://alpha/pkg/sub/deep.txt")))
        self.assertTrue(folder.contains(self.identity("vfs://alpha/alias/sub/new.txt")))
        self.assertTrue(folder.contains(folder))
        self.assertFalse(folder.contains(self.identity("vfs://alpha/pkgx/other.txt")))
        self.assertFalse(self.identity("vfs://alpha/pkg/sub/deep.txt").contains(folder))


class TestCaseFolding(_Volume):
    """This host's volumes tell cases apart (Linux), so an insensitive volume is simulated through the detection hook;
    the detection itself is checked against a real folder and against a sibling that names the same folder."""

    def setUp(self):
        super().setUp()
        self.addCleanup(lambda: akasa_vfs_identity and akasa_vfs_identity.set_case_probe(None))

    def test_case_variants_are_one_file_on_a_case_insensitive_volume(self):
        """Fails: akasa has no case probe or file_identity."""
        self.write("Docs/Read.ME")
        akasa_vfs_identity.set_case_probe(lambda folder: True)
        self.assertEqual(self.identity("vfs://alpha/docs/READ.me"), self.identity("vfs://alpha/Docs/Read.ME"))
        self.assertTrue(self.identity("vfs://alpha/DOCS").contains(self.identity("vfs://alpha/docs/read.me")))
        self.assertTrue(self.identity("vfs://alpha/docs/READ.me").folded)

    def test_case_variants_are_two_files_on_a_case_sensitive_volume(self):
        """Fails: akasa has no case probe or file_identity."""
        self.write("Docs/Read.ME")
        akasa_vfs_identity.set_case_probe(lambda folder: False)
        self.assertNotEqual(self.identity("vfs://alpha/docs/READ.me"), self.identity("vfs://alpha/Docs/Read.ME"))
        self.assertFalse(self.identity("vfs://alpha/Docs/Read.ME").folded)

    def test_only_the_part_below_the_mount_point_is_folded(self):
        """Fails: akasa has no case probe or file_identity. Folding the mount point's own path would name a folder that
        doesn't exist on the volume above it."""
        mount = self.root / "UpperMount"  # stands in for the mount point of an insensitive volume, below a sensitive one
        (mount / "Vol" / "Docs").mkdir(parents=True)
        (mount / "Vol" / "Docs" / "Read.ME").write_text("x", encoding="utf-8")
        mount_volume("default", "vfs", "upper", (mount / "Vol").as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "vfs", "upper"), None)
        akasa_vfs_identity.set_case_probe(lambda folder: True)
        real_mount_point = akasa_vfs_identity._mount_point
        stand_in = lambda existing: mount.as_posix() if Path(existing).is_relative_to(mount) else real_mount_point(existing)
        with patch.object(akasa_vfs_identity, "_mount_point", side_effect=stand_in):
            ident = akasa_vfs.file_identity("vfs://upper/Docs/Read.ME", "default")
        self.assertEqual(str(ident), f"{mount.as_posix()}/vol/docs/read.me")
        self.assertEqual(ident.real, (mount / "Vol" / "Docs" / "Read.ME").as_posix())
        self.assertEqual(akasa_vfs_identity._mount_point(self.vol.as_posix()),
                         akasa_vfs_identity._mount_point(self.root.as_posix()), "one volume, one mount point")

    def test_the_default_probe_reads_the_volume(self):
        """Fails: akasa has no case probe. A folder whose swapped-case name is absent is case-sensitive (the insensitive
        answer is in test_vfs_write_door.TestPathsAndProbe)."""
        (self.vol / "CaseDir").mkdir()
        self.assertFalse(akasa_vfs_identity._probe_case_insensitive((self.vol / "CaseDir").as_posix()))

    def test_a_volume_that_cannot_be_probed_is_folded(self):
        """Fails: akasa has no case probe. Unknown counts as insensitive: comparing too broadly refuses more, never less."""
        self.write("Up.txt")
        akasa_vfs_identity.set_case_probe(lambda folder: None)
        self.assertTrue(self.identity("vfs://alpha/Up.txt").folded)


class TestOneWriteDoor(_Volume):

    def test_a_batch_with_one_refused_operation_writes_nothing(self):
        """Fails: akasa has no execute_vfs_batch (the bulk call queues every item the gate lets through)."""
        self.write("old.txt", "old")
        self.refuse.add("blocked.txt")
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", [
                {"action": "save", "filepath": "vfs://alpha/fine.txt", "content": "fine"},
                {"action": "save", "filepath": "vfs://alpha/blocked.txt", "content": "no"},
                {"action": "delete", "filepath": "vfs://alpha/old.txt"},
            ])
        self.assertEqual([r["filepath"] for r in caught.exception.refused], ["vfs://alpha/blocked.txt"])
        sync_vfs_barrier("default")
        self.assertFalse((self.vol / "fine.txt").exists())
        self.assertEqual((self.vol / "old.txt").read_text(encoding="utf-8"), "old")
        self.assertFalse(has_pending_vfs_write((self.vol / "fine.txt").as_posix()))

    def test_a_refusal_names_each_refused_path_and_no_real_path(self):
        """Fails: akasa has no execute_vfs_batch."""
        os.symlink(self.outside, self.vol / "out")
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", [
                {"action": "save", "filepath": "vfs://beta/x.txt", "content": "x"},
                {"action": "save", "filepath": "vfs://alpha/ok.txt", "content": "x"},
                {"action": "move", "filepath": "vfs://alpha/ok.txt", "dest_path": "ws://default/vfs/x.txt"},
                {"action": "delete", "filepath": "vfs://alpha/out/thing.txt"},
            ])
        refused = caught.exception.refused
        self.assertEqual([r["filepath"] for r in refused], ["vfs://beta/x.txt", "ws://default/vfs/x.txt", "vfs://alpha/out/thing.txt"])
        self.assertNotIn(self.outside.as_posix(), str(caught.exception))
        self.assertEqual(pickle.loads(pickle.dumps(caught.exception)).refused, refused)
        sync_vfs_barrier("default")
        self.assertFalse((self.vol / "ok.txt").exists())

    def test_the_gate_runs_once_over_every_identity(self):
        """Fails: akasa has no execute_vfs_batch; the bulk call asks the gate once per item, with the router's paths."""
        real = self.write("real.txt")
        os.symlink(real, self.vol / "link.txt")
        body, status = akasa_vfs.execute_vfs_batch("default", [
            {"action": "save", "filepath": "vfs://alpha/link.txt", "content": "through"},
            {"action": "save", "filepath": "vfs://alpha/n.txt", "content": "n", "delete_source": "vfs://alpha/m.txt"},
        ])
        self.assertEqual(status, 202)
        self.assertEqual(len(self.gate_calls), 1)
        seen = self.gate_calls[0]
        self.assertTrue(all(isinstance(p, akasa_vfs.FileIdentity) for p in seen))
        self.assertEqual(sorted(str(p) for p in seen), sorted(p.as_posix() for p in (real, self.vol / "n.txt", self.vol / "m.txt")))
        sync_vfs_barrier("default", seqs=body["tickets"])
        self.assertEqual(real.read_text(encoding="utf-8"), "through")

    def test_a_multi_operation_transaction_is_written_whole_or_not_at_all(self):
        """Fails: the transaction's commit hands its buffer to the bulk call, which queues the items that resolve and
        leaves the one that doesn't to fail later, after the others are written. (Since round 2 each write is checked as
        it is buffered too, so the folder turns into a link out of the volume between buffering and commit.)"""
        (self.vol / "d").mkdir()
        with self.assertRaises(akasa_vfs.VFSBatchRefused):
            with VFSTransaction("default") as vfs:
                vfs.save("vfs://alpha/first.txt", "1")
                vfs.save("vfs://alpha/d/x.txt", "x")
                os.rmdir(self.vol / "d")
                os.symlink(self.outside, self.vol / "d")
        sync_vfs_barrier("default")
        self.assertFalse((self.vol / "first.txt").exists())
        self.assertFalse((self.outside / "x.txt").exists())


class TestPerCallThroughTheDoor(_Volume):

    def test_each_per_call_write_passes_the_one_door(self):
        """Fails: save, delete, move and bulk each run their own checks; none goes through check_write_batch."""
        self.write("a.txt")
        real = akasa_vfs_guard.check_write_batch
        with patch.object(akasa_vfs_guard, "check_write_batch", side_effect=real) as door:
            execute_vfs_save("default", "vfs://alpha/s.txt", "s")
            execute_vfs_delete("default", "vfs://alpha/a.txt")
            execute_vfs_move("default", "vfs://alpha/s.txt", "vfs://alpha/t.txt")
            execute_vfs_bulk("default", [{"action": "save", "filepath": "vfs://alpha/u.txt", "content": "u"}])
        self.assertEqual(door.call_count, 4)

    def test_a_per_call_write_shows_the_gate_identities(self):
        """Fails: the gate gets the router's plain paths, so a host compares them by spelling and folds case itself."""
        real = self.write("in.txt")
        os.symlink(real, self.vol / "in_link.txt")
        execute_vfs_save("default", "vfs://alpha/in_link.txt", "new")
        [seen] = self.gate_calls[-1]
        self.assertIsInstance(seen, akasa_vfs.FileIdentity)
        self.assertEqual(seen, akasa_vfs.file_identity("vfs://alpha/in.txt", "default"))

    def test_deleting_a_link_out_of_the_volume_is_refused_and_the_volume_survives(self):
        """Fails: the link resolves to the volume's own folder, and the delete removes the whole volume."""
        target = self.outside / "x.txt"
        target.write_text("o", encoding="utf-8")
        os.symlink(target, self.vol / "link.txt")
        self.write("keep.txt", "k")
        body, status = execute_vfs_delete("default", "vfs://alpha/link.txt")
        self.assertEqual(status, 403, body)
        self.assertNotIn("ticket", body)
        body, status = execute_vfs_delete("default", "vfs://alpha/..")
        self.assertIn(status, (400, 403), body)
        sync_vfs_barrier("default")
        self.assertEqual((self.vol / "keep.txt").read_text(encoding="utf-8"), "k")
        self.assertEqual(target.read_text(encoding="utf-8"), "o")

    def test_a_delete_that_does_not_resolve_is_refused_not_queued(self):
        """Fails: the delete is queued with a ticket and fails at commit (skipped, not refused)."""
        body, status = execute_vfs_delete("default", "vfs://beta/nowhere.txt")
        self.assertEqual(status, 400, body)
        self.assertEqual(body["status"], "error")
        self.assertNotIn("ticket", body)


class TestProtectedByIdentity(_Volume):

    def setUp(self):
        super().setUp()
        akasa_vfs._PROTECTED_VFS_TARGETS.clear()
        akasa_vfs.register_protected_vfs_targets(("hostpkg", "launcher.py"))
        self.protected = self.outside / "hostpkg" / "launcher.py"
        self.protected.parent.mkdir()
        self.protected.write_text("ORIGINAL = True\n", encoding="utf-8")
        inside = self.vol / "hostpkg"
        inside.mkdir()
        (inside / "launcher.py").write_text("INSIDE = True\n", encoding="utf-8")
        os.symlink(inside / "launcher.py", self.vol / "innocent.txt")
        self.requests = []

    def _hold(self, request):
        self.requests.append(request)
        return {"status": "pending_confirmation"}, 202

    def test_a_saves_old_file_linked_to_a_protected_file_goes_to_the_handler(self):
        """Fails: the save's delete_source is checked by its URI only, so the protected file behind the link is deleted."""
        set_protected_write_handler(self._hold)
        with execution_frame(transport="HTTP", origin="ui"):
            body = execute_vfs_save("default", "vfs://alpha/renamed.txt", "x", data={"delete_source": "vfs://alpha/innocent.txt"})
        self.assertEqual(body.get("status"), "pending_confirmation", body)
        self.assertEqual(len(self.requests), 1)
        sync_vfs_barrier("default")
        self.assertTrue((self.vol / "hostpkg" / "launcher.py").exists())
        self.assertFalse((self.vol / "renamed.txt").exists())

    def test_a_bulk_item_whose_old_file_is_linked_to_a_protected_file_is_not_queued(self):
        """Guard (passes before this change too: the bulk call already resolved delete_source); kept through the door."""
        body, _ = execute_vfs_bulk("default", [
            {"action": "save", "filepath": "vfs://alpha/r.txt", "content": "x", "delete_source": "vfs://alpha/innocent.txt"},
        ])
        self.assertEqual(body["tickets"], [None])
        self.assertEqual(len(body.get("protected", [])), 1)
        sync_vfs_barrier("default")
        self.assertTrue((self.vol / "hostpkg" / "launcher.py").exists())

    def test_a_transactions_move_onto_a_link_to_a_protected_file_is_not_buffered(self):
        """Fails: inside a transaction a move is checked by its URIs only and buffered. (Since round 4, with no handler
        the transaction is refused whole, as every refusal in a transaction is.)"""
        (self.vol / "src.txt").write_text("s", encoding="utf-8")
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            with VFSTransaction("default") as vfs:
                vfs.move("vfs://alpha/innocent.txt", "vfs://alpha/elsewhere.txt")
        self.assertEqual([r["kind"] for r in caught.exception.refused], ["protected"])
        self.assertEqual(vfs._buffer, [])
        sync_vfs_barrier("default")
        self.assertTrue((self.vol / "hostpkg" / "launcher.py").exists())

    def test_is_protected_vfs_target_sees_through_links(self):
        """Fails: is_protected_vfs_target checks the URI and the router's path; for a physical path it never follows the
        link, and a link out of the volume resolves to the volume's folder."""
        os.symlink(self.protected, self.vol / "away.txt")
        self.assertTrue(akasa_vfs.is_protected_vfs_target("vfs://alpha/away.txt", "default"))
        self.assertTrue(akasa_vfs.is_protected_vfs_target((self.vol / "innocent.txt").as_posix()))
        self.assertFalse(akasa_vfs.is_protected_vfs_target("vfs://alpha/src.txt", "default"))

    def test_a_batch_touching_a_protected_file_is_refused_whole(self):
        """Fails: akasa has no execute_vfs_batch."""
        set_protected_write_handler(self._hold)
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", [
                {"action": "save", "filepath": "vfs://alpha/fine.txt", "content": "f"},
                {"action": "delete", "filepath": "vfs://alpha/innocent.txt"},
            ])
        self.assertEqual([r["filepath"] for r in caught.exception.refused], ["vfs://alpha/innocent.txt"])
        self.assertNotIn("launcher", str(caught.exception))
        self.assertEqual(self.requests, [], "a batch is not split: the handler isn't asked about part of it")
        sync_vfs_barrier("default")
        self.assertFalse((self.vol / "fine.txt").exists())


if __name__ == "__main__":
    unittest.main()
