"""The write door, round 6: the mount table owns which volumes exist and has a generation; everything derived from it
(the roots cache, a pass's snapshot, the own-volume and deepest-volume checks, the root rules) follows that generation,
lazy mounts (the vfs_mount_missing hook) included. Each test names what it fails on in round 5's tree; from the
"Round 7" mark on, in round 6's tree; tests marked round 8 (and Round 8's classes), in round 7's tree; from the
"Round 9" mark on, in round 8's tree.
"""
import os
from pathlib import Path
from unittest.mock import patch

import akasa.vfs as akasa_vfs
import akasa.vfs_guard as akasa_vfs_guard
from akasa.extension import ExtensionContext
from akasa.hooks import hooks
from akasa.vfs import (
    VFSTransaction,
    execute_vfs_bulk,
    execute_vfs_delete,
    execute_vfs_move,
    execute_vfs_save,
    mount_volume,
    register_driver,
    sync_vfs_barrier,
)
from tests.unit.test_vfs_write_door import _refused
from tests.unit.test_vfs_write_rules import _DelegatesToDefault, _ExtendsDefault, _Refuser, _Rules


class _Own:
    """A driver with its own rules: it maps its volume onto its mount folder, as written."""
    def resolve(self, uri_obj, workspace_id, physical_target):
        return (Path(physical_target) / uri_obj.path).as_posix()


class _Overlay:
    """A driver that serves its volume from another folder than its mount folder (no mounted volume holds it)."""
    def __init__(self, store):
        self.store = store

    def resolve(self, uri_obj, workspace_id, physical_target):
        return (self.store / uri_obj.path).as_posix() if uri_obj.path else self.store.as_posix()


class _Generation(_Rules):

    def lazily(self, scheme, volume, folder, driver=None):
        """Mounts `scheme://volume` on `folder` from the vfs_mount_missing hook, on first use."""
        def mount_on_first_use(workspace_id=None, scheme=None, volume=None, **_kw):
            if (scheme, volume) == wanted:
                if driver is not None:
                    register_driver(scheme, driver, volume=volume)
                mount_volume(workspace_id, scheme, volume, folder.as_posix())
        wanted = (scheme, volume)
        mount_on_first_use.__name__ = f"mount_{scheme}_{volume}"
        hooks.on("vfs_mount_missing")(mount_on_first_use)
        self.addCleanup(lambda: hooks._hooks.get("vfs_mount_missing", []).__setitem__(
            slice(None), [h for h in hooks._hooks.get("vfs_mount_missing", []) if h[1] is not mount_on_first_use]))
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", scheme, volume), None)
        self.addCleanup(akasa_vfs._DRIVERS.pop, (scheme, volume), None)

    def unmount(self, scheme, volume):
        akasa_vfs._MOUNT_TABLE.pop(("default", scheme, volume), None)


class TestTheMountTableHasAGeneration(_Generation):

    def test_every_change_to_the_mount_table_moves_the_generation(self):
        """Fails: the mount table has no generation."""
        table = akasa_vfs._MOUNT_TABLE
        seen = [table.generation]
        mount_volume("default", "vfs", "g1", (self.root / "g1").as_posix())
        seen.append(table.generation)
        table.pop(("default", "vfs", "g1"))
        seen.append(table.generation)
        table.update({("default", "vfs", "g2"): (self.root / "g2").as_posix()})
        seen.append(table.generation)
        del table[("default", "vfs", "g2")]
        seen.append(table.generation)
        self.assertEqual(len(set(seen)), len(seen), seen)

    def test_one_pass_sees_a_mount_made_meanwhile(self):
        """Fails: round 5's snapshot hides a mount made during the pass (the test it replaces asserted that)."""
        beta = self.root / "beta"
        beta.mkdir()
        with akasa_vfs.frozen_roots("default"):
            self.mount("beta", beta)
            self.assertEqual(sorted(r.volume for r in akasa_vfs.volume_roots("default")), ["vfs://alpha", "vfs://beta"])
            self.assertEqual(akasa_vfs.volume_roots("other"), [])


class TestLazyMounts(_Generation):

    def setUp(self):
        super().setUp()
        self.lazy = self.root / "lazy"
        (self.lazy / "sub").mkdir(parents=True)
        (self.lazy / "a.txt").write_text("old", encoding="utf-8")
        self.lazily("vfs", "lazy", self.lazy)

    def test_the_first_write_to_a_lazily_mounted_volume_is_written(self):
        """Fails: the pass's snapshot was taken before the hook mounted the volume, so the write 'leads out of its
        volume' (Fable r5 t1)."""
        calls = {
            "save": lambda: execute_vfs_save("default", "vfs://lazy/a.txt", "A"),
            "move": lambda: execute_vfs_move("default", "vfs://alpha/keep.txt", "vfs://lazy/k.txt")[0],
            "bulk": lambda: execute_vfs_bulk("default", [{"action": "save", "filepath": "vfs://lazy/b.txt", "content": "B"}])[0],
            "batch": lambda: akasa_vfs.execute_vfs_batch("default", [{"action": "save", "filepath": "vfs://lazy/c.txt", "content": "C"}])[0],
        }
        for name, call in calls.items():
            with self.subTest(call=name):
                self.unmount("vfs", "lazy")
                body = call()
                self.assertEqual(body.get("status"), "accepted", body)
                self.assertFalse(body.get("refused"), body)

    def test_a_lazily_mounted_volumes_root_is_never_deleted_on_first_touch(self):
        """Fails: the roots were read before the hook mounted the volume, so its root is deleted (Fable r5 t5)."""
        calls = {
            "delete": lambda: execute_vfs_delete("default", "vfs://lazy"),
            "delete/": lambda: execute_vfs_delete("default", "vfs://lazy/"),
            "move": lambda: execute_vfs_move("default", "vfs://lazy", "vfs://alpha/gone"),
            "bulk": lambda: execute_vfs_bulk("default", [{"action": "delete", "filepath": "vfs://lazy"}]),
        }
        for name, call in calls.items():
            with self.subTest(call=name):
                self.unmount("vfs", "lazy")
                body, _status = call()
                self.assertTrue(body.get("refused") and body["refused"][0]["kind"] == "volume_root", body)
        self.unmount("vfs", "lazy")
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", [{"action": "delete", "filepath": "vfs://lazy"}])
        self.assertEqual([r["kind"] for r in caught.exception.refused], ["volume_root"])
        sync_vfs_barrier("default")
        self.assertTrue((self.lazy / "a.txt").exists())

    def test_a_batch_that_mounts_a_nested_driver_volume_judges_its_other_paths_by_it(self):
        """Fails: the check judges vfs://alpha/locked/secret.md as alpha's though the batch's first path mounted
        ctx://locked there (Fable r5 t3; round 5 refused it only at commit)."""
        locked = self.vol / "locked"
        locked.mkdir()
        (locked / "secret.md").write_text("S", encoding="utf-8")
        (locked / "x.md").write_text("x", encoding="utf-8")
        self.lazily("ctx", "locked", locked, _Own())
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", [
                {"action": "save", "filepath": "ctx://locked/x.md", "content": "X2"},
                {"action": "save", "filepath": "vfs://alpha/locked/secret.md", "content": "PWN"}])
        self.assertEqual([r["kind"] for r in caught.exception.refused], ["outside_volume"])
        sync_vfs_barrier("default")
        self.assertEqual((locked / "secret.md").read_text(encoding="utf-8"), "S")


class TestMountsBetweenCheckAndCommit(_Generation):

    def test_a_folder_mounted_as_a_volume_after_the_check_is_not_deleted(self):
        """Fails: the commit recheck compares identities only, so a folder that became a volume's root after the check
        is deleted."""
        self.write("sub/f.txt")
        release = self.held()
        ticket = execute_vfs_delete("default", "vfs://alpha/sub")[0]["ticket"]
        self.mount("sub", self.vol / "sub")
        release()
        with self.assertRaises(akasa_vfs.VFSWriteError) as caught:
            sync_vfs_barrier("default", seqs=[ticket])
        self.assertIn("root", caught.exception.failures[0]["error"])
        self.assertTrue((self.vol / "sub" / "f.txt").exists())

    def test_a_driver_volume_mounted_after_the_check_is_not_written(self):
        """Guard (holds on round 5: its recheck resolves again): a path that now lands in a driver volume is refused."""
        locked = self.vol / "locked"
        locked.mkdir()
        (locked / "f.txt").write_text("L", encoding="utf-8")
        release = self.held()
        ticket = execute_vfs_save("default", "vfs://alpha/locked/f.txt", "W")["ticket"]
        register_driver("ctx", _Refuser(), volume="locked")
        self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", "locked"), None)
        mount_volume("default", "ctx", "locked", locked.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "ctx", "locked"), None)
        release()
        with self.assertRaises(akasa_vfs.VFSWriteError):
            sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual((locked / "f.txt").read_text(encoding="utf-8"), "L")

    def test_a_mount_made_after_the_recheck_is_seen_by_the_write_itself(self):
        """Fails: the commit-side snapshot hides a driver volume mounted after the recheck, and the file in it is
        written (Opus r5 2)."""
        locked = self.vol / "locked"
        locked.mkdir()
        (locked / "f.txt").write_text("L", encoding="utf-8")
        real_recheck = akasa_vfs._recheck

        def recheck_then_mount(*args, **kwargs):
            why = real_recheck(*args, **kwargs)
            register_driver("ctx", _Refuser(), volume="locked")
            mount_volume("default", "ctx", "locked", locked.as_posix())
            return why
        self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", "locked"), None)
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "ctx", "locked"), None)
        with patch.object(akasa_vfs, "_recheck", side_effect=recheck_then_mount):
            ticket = execute_vfs_save("default", "vfs://alpha/locked/f.txt", "W")["ticket"]
            with self.assertRaises(akasa_vfs.VFSWriteError):
                sync_vfs_barrier("default", seqs=[ticket])
        self.assertEqual((locked / "f.txt").read_text(encoding="utf-8"), "L")


class TestTiesAndOwnVolumes(_Generation):

    def shared(self, first, second):
        shared = self.root / "shared"
        shared.mkdir(exist_ok=True)
        register_driver("ctx", _ExtendsDefault(), volume="d")
        self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", "d"), None)
        for scheme, volume in (first, second):
            mount_volume("default", scheme, volume, shared.as_posix())
            self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", scheme, volume), None)

    def test_a_tie_is_labelled_with_the_uris_own_volume(self):
        """Fails: located takes the first holder in mount order, so the gate sees ctx://d's write as vfs://a's."""
        for order in ((("vfs", "a"), ("ctx", "d")), (("ctx", "d"), ("vfs", "a"))):
            with self.subTest(order=order):
                akasa_vfs._MOUNT_TABLE.pop(("default", "vfs", "a"), None)
                akasa_vfs._MOUNT_TABLE.pop(("default", "ctx", "d"), None)
                self.shared(*order)
                self.gate_calls.clear()
                self.assertEqual(execute_vfs_save("default", "ctx://d/f.txt", "F")["status"], "accepted")
                self.assertEqual([(p.volume, p.uri) for p in self.gate_calls[-1]], [("ctx://d", "ctx://d/f.txt")])
                self.assertEqual(akasa_vfs.file_identity("ctx://d/f.txt", "default").volume, "ctx://d")

    def test_own_is_the_scheme_and_the_volume(self):
        """Holds (Opus r5 mutant O2, Fable r5 M1 survived): a volume named like a driver volume of another scheme, or
        another driver volume of the same scheme, is not the URI's own."""
        for scheme, volume, linker in (("ctx", "x", ("vfs", "x")), ("ctx", "b", ("ctx", "a"))):
            with self.subTest(target=(scheme, volume), through=linker):
                target, through = self.root / f"{scheme}-{volume}", self.root / f"{linker[0]}-{linker[1]}"
                target.mkdir(), through.mkdir()
                (target / "f.txt").write_text("T", encoding="utf-8")
                register_driver(scheme, _Refuser(), volume=volume)
                self.addCleanup(akasa_vfs._DRIVERS.pop, (scheme, volume), None)
                if linker[0] == "ctx":
                    register_driver("ctx", _ExtendsDefault(), volume=linker[1])
                    self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", linker[1]), None)
                for (s, v), folder in (((scheme, volume), target), (linker, through)):
                    mount_volume("default", s, v, folder.as_posix())
                    self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", s, v), None)
                os.symlink(target, through / "in")
                body = execute_vfs_save("default", f"{linker[0]}://{linker[1]}/in/f.txt", "W")
                self.assertEqual([r["kind"] for r in body["refused"]], ["outside_volume"], body)
                sync_vfs_barrier("default")
                self.assertEqual((target / "f.txt").read_text(encoding="utf-8"), "T")

    def test_a_link_out_of_a_subclass_or_wrapper_volume_is_outside_volume(self):
        """Fails: _beyond_volume asks for the default driver itself, so a link out of a volume whose driver extends or
        delegates to it is 'unresolvable' (400) and file_identity raises (Opus r5 3, Fable r5 4)."""
        for volume, driver in (("notes", _ExtendsDefault()), ("tmpl", _DelegatesToDefault())):
            with self.subTest(volume=volume):
                folder = self.root / volume
                folder.mkdir()
                os.symlink(self.outside, folder / "out")
                register_driver("ctx", driver, volume=volume)
                self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", volume), None)
                mount_volume("default", "ctx", volume, folder.as_posix())
                self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "ctx", volume), None)
                body, status = execute_vfs_delete("default", f"ctx://{volume}/out/o.txt")
                self.assertEqual((status, [r["kind"] for r in body["refused"]]), (403, ["outside_volume"]), body)
                ident = akasa_vfs.file_identity(f"ctx://{volume}/out/o.txt", "default")
                self.assertEqual((ident.real, ident.volume), ((self.outside / "o.txt").as_posix(), None))


class TestWalkAndRead(_Generation):

    def test_walk_lists_what_no_mounted_volume_holds(self):
        """Fails: walk drops every subfolder outside all mounted volumes (Fable r5 3: overlay drivers, ws:// folders)."""
        store, mnt = self.root / "store", self.root / "mnt"
        (store / "sub").mkdir(parents=True)
        mnt.mkdir()
        (store / "top.md").write_text("t", encoding="utf-8")
        (store / "sub" / "deep.md").write_text("d", encoding="utf-8")
        register_driver("ctx", _Overlay(store), volume="ovl")
        self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", "ovl"), None)
        mount_volume("default", "ctx", "ovl", mnt.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "ctx", "ovl"), None)
        self.assertEqual(sorted(VFSTransaction("default").walk("ctx://ovl")), ["ctx://ovl/sub/deep.md", "ctx://ovl/top.md"])

    def test_a_read_of_an_absolute_path_needs_the_artifact_flag(self):
        """Holds (Fable r5 mutant M5 survived): an absolute path without is_absolute_artifact is a bare path."""
        with self.assertRaises(ValueError):
            VFSTransaction("default").read(self.keep.as_posix())
        self.assertEqual(VFSTransaction("default").read("vfs://alpha/keep.txt"), "k")


# Round 7. Each test names what it fails on in round 6's tree.


class TestAPassIsLocatedUnderOneGeneration(_Generation):

    def setUp(self):
        super().setUp()
        self.inner, self.other = self.vol / "inner", self.root / "other"
        self.inner.mkdir()
        self.other.mkdir()
        (self.inner / "f.txt").write_text("F", encoding="utf-8")
        (self.other / "ok.txt").write_text("ok", encoding="utf-8")

        def mount_both(workspace_id=None, scheme=None, volume=None, **_kw):  # a host mounting its volumes on the first miss
            if volume in ("inner", "other"):
                mount_volume(workspace_id, "vfs", "inner", self.inner.as_posix())
                mount_volume(workspace_id, "vfs", "other", self.other.as_posix())
        hooks.on("vfs_mount_missing")(mount_both)
        self.addCleanup(lambda: hooks._hooks.get("vfs_mount_missing", []).__setitem__(
            slice(None), [h for h in hooks._hooks.get("vfs_mount_missing", []) if h[1] is not mount_both]))
        for v in ("inner", "other"):
            self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "vfs", v), None)
        real = akasa_vfs_guard._WRITE_AUTHORIZER

        def inner_is_read_only(*paths):
            if any(getattr(p, "volume", None) == "vfs://inner" for p in paths):
                raise PermissionError("host rule: vfs://inner is read-only")
        akasa_vfs_guard.set_vfs_write_authorizer(inner_is_read_only)
        self.addCleanup(akasa_vfs_guard.set_vfs_write_authorizer, real)

    def fresh(self):
        for v in ("inner", "other"):
            akasa_vfs._MOUNT_TABLE.pop(("default", "vfs", v), None)

    def test_a_path_located_before_a_later_paths_lazy_mount_is_located_again(self):
        """Fails: in one order the gate sees vfs://alpha/inner/f.txt labelled alpha (located before the hook mounted
        vfs://inner) and the batch is written (Fable r6 g6)."""
        a = {"action": "save", "filepath": "vfs://alpha/inner/f.txt", "content": "PWN"}
        b = {"action": "save", "filepath": "vfs://other/ok.txt", "content": "ok"}
        for ops in ([a, b], [b, a]):
            with self.subTest(first=ops[0]["filepath"]):
                self.fresh()
                with self.assertRaises(PermissionError):
                    akasa_vfs.execute_vfs_batch("default", [dict(op) for op in ops])
        self.fresh()
        with self.assertRaises(PermissionError):  # one call: the moved file is in the volume its destination mounts
            execute_vfs_move("default", "vfs://alpha/inner/f.txt", "vfs://other/f.txt")
        sync_vfs_barrier("default")
        self.assertEqual((self.inner / "f.txt").read_text(encoding="utf-8"), "F")

    def test_a_driver_volume_mounted_later_in_the_pass_judges_an_earlier_path(self):
        """Fails: [vfs://alpha/locked/secret.md, ctx://locked/x.md] is accepted at the check (only the commit
        recheck drops it) (Fable r6 g2)."""
        locked = self.vol / "locked"
        locked.mkdir()
        (locked / "secret.md").write_text("S", encoding="utf-8")
        self.lazily("ctx", "locked", locked, _Own())
        s = {"action": "save", "filepath": "vfs://alpha/locked/secret.md", "content": "PWN"}
        x = {"action": "save", "filepath": "ctx://locked/x.md", "content": "X"}
        for ops in ([s, x], [x, s]):
            with self.subTest(first=ops[0]["filepath"]):
                self.unmount("ctx", "locked")
                with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
                    akasa_vfs.execute_vfs_batch("default", [dict(op) for op in ops])
                self.assertEqual([r["kind"] for r in caught.exception.refused], ["outside_volume"])
        self.assertEqual((locked / "secret.md").read_text(encoding="utf-8"), "S")

    def churning(self, passes):
        """Mounts vfs://churn of this workspace on another folder while each of the first `passes` passes is located;
        returns the count of passes located."""
        located, real = [], akasa_vfs_guard._located_check

        def churn(op, *args):
            located.append(op)
            if len(located) <= passes:
                folder = self.root / f"churn{len(located)}"
                folder.mkdir(exist_ok=True)
                akasa_vfs.mount_volume("default", "vfs", "churn", folder.as_posix())
            return real(op, *args)
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "vfs", "churn"), None)
        patcher = patch.object(akasa_vfs_guard, "_located_check", side_effect=churn)
        patcher.start()
        self.addCleanup(patcher.stop)
        return located

    def test_a_pass_whose_volumes_keep_changing_is_refused(self):
        """Holds round 7's rule (a pass is located again at most three times; then it is refused, never guessed),
        with a real change to this workspace's mounts as the churn (round 7's test moved the bare counter, which the
        retry no longer reads)."""
        located = self.churning(passes=3)
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", [{"action": "save", "filepath": "vfs://alpha/n.txt", "content": "n"}])
        self.assertEqual([r["kind"] for r in caught.exception.refused], ["unresolvable"])
        self.assertEqual(len(located), 3)

    def test_a_pass_settled_on_its_third_try_is_judged(self):
        """Holds the bound's value (_LOCATE_TRIES = 3; a mutant with 2 survived round 7): changed during two passes,
        the third settles and the write is accepted."""
        located = self.churning(passes=2)
        body = akasa_vfs.execute_vfs_batch("default", [{"action": "save", "filepath": "vfs://alpha/n.txt", "content": "n"}])[0]
        self.assertEqual(body.get("status"), "accepted", body)
        self.assertEqual(len(located), 3)


class TestTheOutsideNoteIsForItsOwnPath(_Generation):

    def setUp(self):
        super().setUp()
        (self.outside / "o.txt").write_text("o", encoding="utf-8")
        os.symlink(self.outside / "o.txt", self.vol / "out_link")

    def test_a_hooks_own_lookup_is_not_read_for_the_outer_path(self):
        """Fails: the hook resolves vfs://alpha/out_link while vfs://ghost is looked up, and its note is read for
        vfs://ghost/f.txt: another file's identity, and outside_volume where it names nothing (Opus r6 c1, Fable r6 g3)."""
        def nosy(workspace_id=None, scheme=None, volume=None, **_kw):
            if volume == "ghost":
                akasa_vfs.resolve_physical_path("vfs://alpha/out_link", workspace_id)
        hooks.on("vfs_mount_missing")(nosy)
        self.addCleanup(lambda: hooks._hooks.get("vfs_mount_missing", []).__setitem__(
            slice(None), [h for h in hooks._hooks.get("vfs_mount_missing", []) if h[1] is not nosy]))
        with self.assertRaises(akasa_vfs.UnresolvablePath) as caught:
            akasa_vfs.file_identity("vfs://ghost/f.txt", "default")
        self.assertEqual(caught.exception.kind, "unresolvable")
        body = execute_vfs_save("default", "vfs://ghost/f.txt", "W")
        self.assertEqual([r["kind"] for r in body["refused"]], ["unresolvable"])

    def test_a_wrappers_lookup_of_another_file_is_not_read_for_its_own(self):
        """Fails: a wrapper asks the default driver about another file first, then refuses its own path for its own
        reason; that other file's note is read for it (Fable r6 g3)."""
        test = self

        class TwoPlaces:
            def resolve(self, uri_obj, workspace_id, physical_target):
                akasa_vfs.DefaultVFSDriver().resolve(akasa_vfs.AkasaURI("vfs://alpha/out_link"), workspace_id, test.vol.as_posix())
                return None if uri_obj.path.endswith(".secret") else akasa_vfs.DefaultVFSDriver().resolve(uri_obj, workspace_id, physical_target)
        two = self.root / "two"
        two.mkdir()
        register_driver("ctx", TwoPlaces(), volume="two")
        self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", "two"), None)
        mount_volume("default", "ctx", "two", two.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "ctx", "two"), None)
        with self.assertRaises(akasa_vfs.UnresolvablePath):
            akasa_vfs.file_identity("ctx://two/a.secret", "default")
        self.assertEqual(execute_vfs_save("default", "ctx://two/a.txt", "A")["status"], "accepted")

    def test_a_climb_above_the_volume_is_not_noted_as_outside(self):
        """Holds (round 2's rule; Fable r6 m17 survived): '..' above a volume names nothing (400, unresolvable); it is
        not a link out, so no identity is given for the folder above."""
        for path in ("vfs://alpha/..", "vfs://alpha/../outside/o.txt"):
            with self.subTest(path=path):
                with self.assertRaises(akasa_vfs.UnresolvablePath) as caught:
                    akasa_vfs.file_identity(path, "default")
                self.assertEqual(caught.exception.kind, "unresolvable")
                self.assertEqual([r["kind"] for r in execute_vfs_save("default", path, "W")["refused"]], ["unresolvable"])

    def test_a_note_is_for_its_whole_uri(self):
        """Holds (round 7's rule; dropping the path, the volume or the scheme from the note's key survived, Fable r7 2,
        Opus r7 M5): a wrapper asks the default driver about a URI differing from its own in one part only, which
        leads out, then refuses its own path; that note is not read for it."""
        decoy, two = self.root / "decoy", self.root / "two"
        decoy.mkdir()
        two.mkdir()
        for name in ("a.secret", "b.secret"):
            os.symlink(self.outside / "o.txt", decoy / name)
        for other in ("ctx://two/b.secret", "ctx://zz/a.secret", "vfs://two/a.secret"):
            class Asks:
                def resolve(self, uri_obj, workspace_id, physical_target, other=other):
                    akasa_vfs.DefaultVFSDriver().resolve(akasa_vfs.AkasaURI(other), workspace_id, decoy.as_posix())
                    return None
            register_driver("ctx", Asks(), volume="two")
            self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", "two"), None)
            mount_volume("default", "ctx", "two", two.as_posix())
            self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "ctx", "two"), None)
            with self.subTest(other=other):
                with self.assertRaises(akasa_vfs.UnresolvablePath) as caught:
                    akasa_vfs.file_identity("ctx://two/a.secret", "default")
                self.assertEqual(caught.exception.kind, "unresolvable")

    def test_the_drivers_last_word_on_a_uri_is_its_answer(self):
        """Fails only through a mutant (the first note read instead of the last): a wrapper asks the default driver
        about its own URI twice, under two folders, and its answer is the second refusal."""
        (self.outside / "b.txt").write_text("b", encoding="utf-8")
        first, second = self.root / "first", self.root / "second"
        first.mkdir()
        second.mkdir()
        os.symlink(self.outside / "o.txt", first / "f.txt")
        os.symlink(self.outside / "b.txt", second / "f.txt")
        mount_volume("default", "vfs", "first", first.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "vfs", "first"), None)

        class Twice:
            def resolve(self, uri_obj, workspace_id, physical_target):
                default = akasa_vfs.DefaultVFSDriver()
                return default.resolve(uri_obj, workspace_id, first.as_posix()) or default.resolve(uri_obj, workspace_id, physical_target)
        register_driver("ctx", Twice(), volume="second")
        self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", "second"), None)
        mount_volume("default", "ctx", "second", second.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "ctx", "second"), None)
        self.assertEqual(akasa_vfs.file_identity("ctx://second/f.txt", "default").real, (self.outside / "b.txt").resolve().as_posix())


class TestEveryMutationMovesTheGenerationAfterIt(_Generation):

    def test_each_mutating_method_moves_the_generation(self):
        """Fails for popitem, clear, setdefault and |= only through a mutant (Opus r6 A and B, Fable r6): each is
        tested here."""
        table, key = akasa_vfs._MOUNT_TABLE, ("default", "vfs", "zz")
        steps = {
            "set": lambda: table.__setitem__(key, "/tmp"),
            "del": lambda: table.__delitem__(key),
            "setdefault": lambda: table.setdefault(key, "/tmp"),
            "pop": lambda: table.pop(key),
            "update": lambda: table.update({key: "/tmp"}),
            "popitem": lambda: (table.popitem() if list(table)[-1] == key else None),
            "|=": lambda: table.__ior__({key: "/tmp2"}),
            "clear": lambda: (saved := dict(table), table.clear(), dict.update(table, saved)),
        }
        self.addCleanup(table.pop, key, None)
        for name, step in steps.items():
            with self.subTest(method=name):
                before = table.generation
                step()
                self.assertGreater(table.generation, before)

    def test_the_generation_moves_after_the_change_not_before(self):
        """Holds (round 6's pop and setdefault failed it; Opus r6 g1, mid-pop; bump-before in the other methods
        survived round 7). A key whose
        comparisons take a snapshot of the roots inside the change: one taken after an early move would keep the old
        roots under the new generation, and the roots read after the change would be stale. Every method with a
        point inside it is held to this; clear and popitem compare no key (nothing can look in mid-change)."""
        lazy, mounted = self.root / "lz", ("default", "vfs", "alpha")
        lazy.mkdir()
        key, table = ("default", "vfs", "lz"), akasa_vfs._MOUNT_TABLE

        class Key(tuple):
            twin, look = None, None

            def __hash__(self):
                return hash(Key.twin) if Key.twin is not None else tuple.__hash__(self)

            def __eq__(self, other):
                if Key.look:
                    Key.look()
                return tuple.__eq__(self, other)
        roots = lambda: sorted(r.volume for r in akasa_vfs.volume_roots("default"))  # noqa: E731
        adds = {  # each adds vfs://lz through a key whose hash is a mounted key's, so the lookup compares
            "set": lambda k: table.__setitem__(k, lazy.as_posix()),
            "setdefault": lambda k: table.setdefault(k, lazy.as_posix()),
            "update": lambda k: table.update({k: lazy.as_posix()}),
            "|=": lambda k: table.__ior__({k: lazy.as_posix()}),
        }
        removes = {"pop": lambda k: table.pop(k), "del": lambda k: table.__delitem__(k)}
        for name, add in adds.items():
            with self.subTest(method=name), akasa_vfs.frozen_roots("default"):
                roots()
                Key.twin, Key.look = mounted, roots
                add(Key(key))
                Key.look = None
                self.assertEqual(roots(), ["vfs://alpha", "vfs://lz"])
                table.pop(Key(key))  # stored under the twin's hash: removed the same way
                Key.twin = None
        for name, remove in removes.items():
            with self.subTest(method=name), akasa_vfs.frozen_roots("default"):
                table[key] = lazy.as_posix()
                roots()
                Key.look = roots
                remove(Key(key))
                Key.look = None
                self.assertEqual(roots(), ["vfs://alpha"])
        self.assertNotIn(key, table)


class TestAMountThatChangesNothing(_Generation):

    def test_a_mount_that_changes_nothing_leaves_the_generation_alone(self):
        """Fails: an equal re-mount moves the generation (Fable r7 1, Opus r7 1). Equal is the same key holding a
        folder value that compares equal; any other value moves it."""
        table, key = akasa_vfs._MOUNT_TABLE, ("default", "vfs", "alpha")
        same, other = (table[key] + "/")[:-1], (self.root / "elsewhere").as_posix()  # an equal copy, as a host builds it
        self.assertIsNot(same, table[key])
        steps = {
            "set": lambda v: table.__setitem__(key, v),
            "mount_volume": lambda v: mount_volume("default", "vfs", "alpha", v),
            "update": lambda v: table.update({key: v}),
            "|=": lambda v: table.__ior__({key: v}),
        }
        for name, step in steps.items():
            with self.subTest(method=name):
                before = table.generation
                step(same)
                self.assertEqual(table.generation, before)
                step(other)
                self.assertGreater(table.generation, before)
                table[key] = same
        before = table.generation
        self.assertEqual(table.setdefault(key, other), same)
        self.assertEqual(table.generation, before)
        self.assertIsNone(table.pop(("default", "vfs", "absent"), None))
        self.assertEqual(table.generation, before)
        empty = type(table)()
        empty.clear()
        with self.assertRaises(KeyError):
            empty.popitem()
        self.assertEqual(empty.generation, 0)
        table.update({key: same, ("default", "vfs", "zz"): other})  # one new entry among equal ones moves it
        self.addCleanup(table.pop, ("default", "vfs", "zz"), None)
        self.assertGreater(table.generation, before)

    def remounting(self):
        """A host hook that, on any missing volume, mounts every declared volume again, unchanged."""
        calls = []

        def remount_all(workspace_id=None, scheme=None, volume=None, **_kw):
            calls.append(volume)
            mount_volume(workspace_id, "vfs", "alpha", self.vol.as_posix())
        hooks.on("vfs_mount_missing")(remount_all)
        self.addCleanup(lambda: hooks._hooks.get("vfs_mount_missing", []).__setitem__(
            slice(None), [h for h in hooks._hooks.get("vfs_mount_missing", []) if h[1] is not remount_all]))
        return calls

    def test_a_missing_volume_is_refused_as_missing_under_a_remounting_hook(self):
        """Fails: the hook's equal re-mount moves the generation on every pass, so a write naming a missing volume is
        told the volumes 'kept changing', a bulk loses its good items, and a move's refusal names its file (Fable r7
        h5, Opus r7 h1)."""
        calls = self.remounting()
        body = execute_vfs_save("default", "vfs://nope/a.txt", "1")
        self.assertEqual([(r["filepath"], r["kind"]) for r in body["refused"]], [("vfs://nope/a.txt", "unresolvable")])
        self.assertNotIn("kept changing", body["refused"][0]["reason"])
        self.assertEqual(len(calls), 1)
        bulk = execute_vfs_bulk("default", [{"action": "save", "filepath": "vfs://alpha/b.txt", "content": "B"},
                                            {"action": "save", "filepath": "vfs://nope/a.txt", "content": "1"}])[0]
        self.assertEqual([r["filepath"] for r in bulk["refused"]], ["vfs://nope/a.txt"])
        moved = execute_vfs_move("default", "vfs://alpha/keep.txt", "vfs://nope/a.txt")[0]
        self.assertEqual([r["filepath"] for r in moved["refused"]], ["vfs://nope/a.txt"])
        sync_vfs_barrier("default")
        self.assertEqual((self.vol / "b.txt").read_text(encoding="utf-8"), "B")
        self.assertTrue(self.keep.exists())

    def test_a_remounting_hook_read_meanwhile_does_not_refuse_a_batch(self):
        """Fails: a missing-volume read made while a batch is located (Fable r7 h6, another thread there) re-mounts
        alpha unchanged and moves the generation, so the batch is refused."""
        self.remounting()
        real = akasa_vfs_guard._located_check

        def reader(op, *args):
            akasa_vfs.resolve_physical_path("vfs://nope/x.txt", "default")
            return real(op, *args)
        with patch.object(akasa_vfs_guard, "_located_check", side_effect=reader):
            ops = [{"action": "save", "filepath": f"vfs://alpha/b{n}.txt", "content": "x"} for n in range(5)]
            self.assertEqual(akasa_vfs.execute_vfs_batch("default", ops)[0].get("status"), "accepted")


class TestOtherWorkspacesMountsDoNotRelocate(_Generation):

    def test_a_volume_mounted_on_an_existing_folder_meanwhile_relocates_the_pass(self):
        """Holds (round 7 too; a projection keyed by scheme alone survived): vfs://alpha2, with its own driver, is
        mounted on alpha's folder by the hook while the pass is located; the earlier alpha path now ties with it (the
        tie rule) and is refused, though alpha's own entry is unchanged."""
        self.lazily("vfs", "alpha2", self.vol, _Own())
        ops = [{"action": "save", "filepath": "vfs://alpha/keep.txt", "content": "W"},
               {"action": "save", "filepath": "vfs://alpha2/x.txt", "content": "X"}]
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", ops)
        self.assertEqual([r["filepath"] for r in caught.exception.refused], ["vfs://alpha/keep.txt"])

    def test_another_workspaces_mounts_never_refuse_this_workspaces_batch(self):
        """Fails: the retry compared the global counter, so another workspace mounting while this batch is located
        refuses it (Opus r7 t1, Fable r7 h6). No path of this workspace resolves through another's volumes
        (notes.md Round 8: scratch/probe_r8_workspaces.py)."""
        real, count = akasa_vfs_guard._located_check, []

        def other(op, *args):
            count.append(op)
            folder = self.root / f"o{len(count)}"
            folder.mkdir(exist_ok=True)
            akasa_vfs.mount_volume("other_ws", "vfs", "o", folder.as_posix())
            return real(op, *args)
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("other_ws", "vfs", "o"), None)
        with patch.object(akasa_vfs_guard, "_located_check", side_effect=other):
            ops = [{"action": "save", "filepath": f"vfs://alpha/c{n}.txt", "content": "x"} for n in range(3)]
            self.assertEqual(akasa_vfs.execute_vfs_batch("default", ops)[0].get("status"), "accepted")
        self.assertEqual(len(count), 3)  # one pass: located once


class TestWalkAsksTheRouter(_Generation):

    def test_a_file_link_out_of_every_volume_is_not_listed(self):
        """Fails: walk lists vfs://alpha/o_link (it leads out of every volume), which read answers None for (Fable r6 3,
        Opus r6 4); a link into another default volume, which the router serves, stays listed."""
        beta = self.root / "beta"
        beta.mkdir()
        (beta / "b.txt").write_text("b", encoding="utf-8")
        self.mount("beta", beta)
        (self.outside / "o.txt").write_text("o", encoding="utf-8")
        os.symlink(self.outside / "o.txt", self.vol / "o_link")
        os.symlink(beta / "b.txt", self.vol / "b_link")
        self.assertEqual(sorted(VFSTransaction("default").walk("vfs://alpha")), ["vfs://alpha/b_link", "vfs://alpha/keep.txt"])


class TestTheExtensionContextResolvesNoBarePath(_Generation):

    def test_resolve_path_takes_a_uri_or_a_flagged_real_path(self):
        """Fails: ctx.resolve_path('alpha/keep.txt') (and '/alpha/keep.txt', '://alpha/keep.txt') is read as
        vfs://alpha/keep.txt."""
        ctx = ExtensionContext("probe", "default")
        for guess in ("alpha/keep.txt", "/alpha/keep.txt", "://alpha/keep.txt", self.keep.as_posix()):
            with self.subTest(path=guess):
                self.assertIsNone(ctx.resolve_path(guess))
        self.assertEqual(ctx.resolve_path("vfs://alpha/keep.txt"), self.keep.as_posix())
        self.assertIsNone(ctx.resolve_path("alpha/keep.txt", real_path=True))  # relative: never guessed

    def test_a_flagged_real_path_goes_through_the_real_path_entry_point(self):
        """Fails: with the flag, a real path is re-anchored by the artifact rule: one under the root comes back
        doubled, and one outside every volume is answered (Opus r7 x1)."""
        ctx = ExtensionContext("probe", "default")
        (self.outside / "o.txt").write_text("o", encoding="utf-8")
        os.symlink(self.outside / "o.txt", self.vol / "to_out")
        real = self.keep.resolve().as_posix()
        self.assertEqual(ctx.resolve_path(self.keep.as_posix(), real_path=True), real)
        self.assertEqual(ctx.resolve_path((self.vol / "sub" / ".." / "keep.txt").as_posix(), real_path=True), real)
        self.assertEqual(ctx.resolve_path("vfs://alpha/keep.txt", real_path=True), self.keep.as_posix())
        for outside in ((self.outside / "o.txt").as_posix(), (self.vol / "to_out").as_posix(), "/etc/hostname", self.root.as_posix(),
                        "./alpha/keep.txt", "C:\\alpha\\keep.txt", "", None):
            with self.subTest(path=outside):
                self.assertIsNone(ctx.resolve_path(outside, real_path=True))


# Round 9. Each test names what it fails on in round 8's tree.


class TestAChangeUndoneWithinAPassIsSeen(_Generation):

    def during_each_pass(self, change):
        real = akasa_vfs_guard._located_check

        def located(op, *args):
            if op.get("filepath") == "vfs://alpha/inner/f.txt" or op.get("filepath") == "vfs://alpha/x.txt":
                change()
            return real(op, *args)
        patcher = patch.object(akasa_vfs_guard, "_located_check", side_effect=located)
        patcher.start()
        self.addCleanup(patcher.stop)

    def assert_kept_changing(self, ops):
        with self.assertRaises(akasa_vfs.VFSBatchRefused) as caught:
            akasa_vfs.execute_vfs_batch("default", ops)
        self.assertEqual({r["kind"] for r in caught.exception.refused}, {"unresolvable"})
        self.assertIn("kept changing", caught.exception.refused[0]["reason"])

    def test_a_volume_unmounted_and_mounted_again_within_a_pass_relocates_it(self):
        """Fails: the retry compared the mounts by value, so vfs://inner popped and mounted again while the pass is
        located looks unchanged, and its file is labelled alpha (Fable r8 b1)."""
        inner = self.vol / "inner"
        inner.mkdir()
        self.mount("inner", inner)
        table, key = akasa_vfs._MOUNT_TABLE, ("default", "vfs", "inner")
        self.during_each_pass(lambda: (table.pop(key), table.__setitem__(key, inner.as_posix())))
        self.assert_kept_changing([{"action": "save", "filepath": "vfs://alpha/inner/f.txt", "content": "x"}])
        self.assertFalse((inner / "f.txt").exists())

    def test_a_folder_changed_and_changed_back_within_a_pass_relocates_it(self):
        """Fails: alpha's folder set to another and back (A to B to A) while the pass is located compares equal
        (Opus r8 b2)."""
        table, key = akasa_vfs._MOUNT_TABLE, ("default", "vfs", "alpha")
        orig = table[key]
        self.during_each_pass(lambda: (table.__setitem__(key, self.outside.as_posix()), table.__setitem__(key, orig)))
        self.assert_kept_changing([{"action": "save", "filepath": "vfs://alpha/x.txt", "content": "X"}])
        self.assertEqual(table[key], orig)

    def test_each_real_change_counts_for_its_own_workspace_only(self):
        """Fails: the mount table has no per-workspace count of changes."""
        table, mine, theirs = akasa_vfs._MOUNT_TABLE, ("default", "vfs", "c9"), ("other_ws", "vfs", "c9")
        self.addCleanup(table.pop, mine, None)
        self.addCleanup(table.pop, theirs, None)
        steps = [("set", lambda: table.__setitem__(mine, "/a"), 1), ("equal set", lambda: table.__setitem__(mine, "/a"), 0),
                 ("del", lambda: table.__delitem__(mine), 1), ("setdefault", lambda: table.setdefault(mine, "/a"), 1),
                 ("present setdefault", lambda: table.setdefault(mine, "/b"), 0), ("update", lambda: table.update({mine: "/b"}), 1),
                 ("|=", lambda: table.__ior__({mine: "/c"}), 1), ("pop", lambda: table.pop(mine), 1),
                 ("pop missing", lambda: table.pop(mine, None), 0), ("other workspace", lambda: table.__setitem__(theirs, "/a"), 0),
                 ("popitem", lambda: (table.__setitem__(mine, "/a"), table.popitem()), 2)]
        for name, step, moves in steps:
            with self.subTest(step=name):
                before = table.changes_of("default")
                step()
                self.assertEqual(table.changes_of("default") - before, moves)
        saved, before = dict(table), table.changes_of("default")
        table.clear()
        dict.update(table, saved)
        self.assertEqual(table.changes_of("default"), before + sum(1 for k in saved if k[0] == "default"))


class TestAFlaggedRealPathTakesItsUrisRoute(_Generation):

    def test_a_real_path_answers_as_its_uri_does(self):
        """Fails: a flagged real path in a volume whose own driver refuses it is answered from the disk (Opus r8 x2);
        a real path and its URI must answer alike."""
        locked = self.root / "locked"
        locked.mkdir()
        (locked / "s.txt").write_text("s", encoding="utf-8")
        os.symlink(locked, self.vol / "in_locked")

        class RefusesAll:
            def resolve(self, uri_obj, workspace_id, physical_target):
                return None
        register_driver("ctx", RefusesAll(), volume="locked")
        self.addCleanup(akasa_vfs._DRIVERS.pop, ("ctx", "locked"), None)
        mount_volume("default", "ctx", "locked", locked.as_posix())
        self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "ctx", "locked"), None)
        ctx = ExtensionContext("probe", "default")
        for real, uri in (((locked / "s.txt").as_posix(), "ctx://locked/s.txt"), ((self.vol / "in_locked" / "s.txt").as_posix(), "vfs://alpha/in_locked/s.txt"),
                          (self.keep.as_posix(), "vfs://alpha/keep.txt")):
            with self.subTest(path=real):
                self.assertEqual(ctx.resolve_path(real, real_path=True), ctx.resolve_path(uri))
        self.assertIsNone(ctx.resolve_path((locked / "s.txt").as_posix(), real_path=True))
        control = self.root / ".akasa" / "cache" / "art.json"
        control.parent.mkdir(parents=True, exist_ok=True)
        control.write_text("{}", encoding="utf-8")
        self.assertIsNone(ctx.resolve_path(control.as_posix(), real_path=True))  # an artifact outside every volume (Fable r8 c1)

    def test_a_folded_real_path_resolves_to_its_spelling_on_disk(self):
        """Holds (Opus r8 M6, the folded value in place of the real path, survived): on a folding volume a real path
        named in another case resolves to the file as spelled on disk."""
        self.folding()
        (self.vol / "Mixed.TXT").write_text("m", encoding="utf-8")
        ctx = ExtensionContext("probe", "default")
        self.assertEqual(ctx.resolve_path((self.vol / "Mixed.TXT").as_posix(), real_path=True), (self.vol / "Mixed.TXT").resolve().as_posix())


# Round 9b. Fails in round 9's tree.


class TestTheReadSideFlagIsNamedRealPath(_Generation):

    def test_the_read_side_flag_is_real_path_and_the_old_name_is_gone(self):
        """Fails: ctx.resolve_path's read-side flag is still named is_absolute_artifact (the write side's name, whose
        artifact rule it no longer follows); 0.16 renames it real_path, keyword only, with no alias."""
        ctx = ExtensionContext("probe", "default")
        self.assertEqual(ctx.resolve_path(self.keep.as_posix(), real_path=True), self.keep.resolve().as_posix())
        self.assertIsNone(ctx.resolve_path(self.keep.as_posix()))
        with self.assertRaises(TypeError):
            ctx.resolve_path(self.keep.as_posix(), is_absolute_artifact=True)
        with self.assertRaises(TypeError):
            ctx.resolve_path(self.keep.as_posix(), True)
