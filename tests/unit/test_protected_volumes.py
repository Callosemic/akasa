"""Protected volumes: a volume whose files only a person writes directly. A save, move or delete that writes a file in
one, from any origin but a person's, goes to the host's protected-write handler; a person's own writes are ordinary.
Matched by the file's identity, so every spelling of a path into the volume counts."""
import json
import os
import tempfile
import unittest
from unittest import mock
from pathlib import Path

import akasa
import akasa.utils as akasa_utils
import akasa.vfs as akasa_vfs
import akasa.vfs_guard as vfs_guard
from akasa.context import execution_frame
from akasa.vfs import (execute_confirmed_protected_write, execute_vfs_delete, execute_vfs_move, execute_vfs_save,
                       is_protected_vfs_target, register_protected_folders, register_protected_volumes,
                       set_protected_write_handler, sync_vfs_barrier)


class TestProtectedVolumes(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name).resolve()
        control = self.root / ".akasa"
        (control / "cache" / "db").mkdir(parents=True, exist_ok=True)
        self.orig_cwd = akasa_utils.get_daemon_cwd()
        self.orig_env_ctrl = os.environ.get("AKASA_CONTROL_DIR")
        akasa.reset_state(cwd=self.root.as_posix(), control_dir=".akasa")
        (control / "workspaces.json").write_text(json.dumps({"workspaces": {"default": {"config_path": "config.json"}}}), encoding="utf-8")
        (control / "config.json").write_text(json.dumps({"workspace_root": self.root.as_posix()}), encoding="utf-8")
        self.saved = set(vfs_guard._PROTECTED_VOLUMES)
        self.saved_folders = list(vfs_guard._PROTECTED_FOLDER_SOURCES)
        register_protected_volumes("vfs://Steer/")
        self.steer, self.work = self.root / "steer", self.root / "work"
        self.steer.mkdir()
        self.work.mkdir()
        (self.steer / "a.md").write_text("a\n", encoding="utf-8")
        (self.work / "w.md").write_text("w\n", encoding="utf-8")
        for name, folder in (("steer", self.steer), ("work", self.work)):
            akasa_vfs.mount_volume("default", "vfs", name, folder.as_posix())
            self.addCleanup(akasa_vfs._MOUNT_TABLE.pop, ("default", "vfs", name), None)
        self.requests = []
        set_protected_write_handler(self._hold)

    def tearDown(self):
        set_protected_write_handler(None)
        vfs_guard._PROTECTED_VOLUMES.clear()
        vfs_guard._PROTECTED_VOLUMES.update(self.saved)
        vfs_guard._PROTECTED_FOLDER_SOURCES[:] = self.saved_folders
        akasa.reset_state(cwd=self.orig_cwd, control_dir=self.orig_env_ctrl or ".akasa")
        try:
            self.temp_dir.cleanup()
        except OSError:
            pass

    def _hold(self, request):
        self.requests.append((request["action"], request["filepath"], request["origin"]))
        return {"status": "pending_confirmation"}, 202

    def _text(self, path):
        sync_vfs_barrier("default")
        return path.read_text(encoding="utf-8") if path.exists() else None

    def test_a_machine_save_goes_to_the_handler(self):
        for origin in ("agent", "routine", "mcp", "system"):
            with execution_frame(origin=origin):
                execute_vfs_save("default", "vfs://steer/a.md", f"{origin}\n")
        self.assertEqual(self._text(self.steer / "a.md"), "a\n")
        self.assertEqual([o for _a, _f, o in self.requests], ["agent", "routine", "mcp", "system"])

    def test_every_spelling_counts(self):
        (self.work / "link").symlink_to(self.steer, target_is_directory=True)
        with execution_frame(origin="agent"):
            execute_vfs_save("default", "vfs://work/link/a.md", "x\n")  # a link from another volume: the same file
            execute_vfs_save("default", "VFS://steer/b.md", "x\n")
        self.assertEqual(self._text(self.steer / "a.md"), "a\n")
        self.assertIsNone(self._text(self.steer / "b.md"))
        self.assertEqual(len(self.requests), 2)

    def test_a_machine_delete_and_moves_in_or_out_go_to_the_handler(self):
        with execution_frame(origin="agent"):
            execute_vfs_delete("default", "vfs://steer/a.md")
            execute_vfs_move("default", "vfs://work/w.md", "vfs://steer/w.md")
            execute_vfs_move("default", "vfs://steer/a.md", "vfs://work/a.md")
        self.assertEqual((self._text(self.steer / "a.md"), self._text(self.work / "w.md")), ("a\n", "w\n"))
        self.assertEqual([a for a, _f, _o in self.requests], ["delete", "move", "move"])

    def test_a_person_writes_directly(self):
        with execution_frame(origin="ui"):
            execute_vfs_save("default", "vfs://steer/a.md", "mine\n")
            sync_vfs_barrier("default")
            execute_vfs_move("default", "vfs://steer/a.md", "vfs://steer/b.md")
        self.assertEqual(self._text(self.steer / "b.md"), "mine\n")
        self.assertEqual(self.requests, [])

    def test_other_volumes_are_unchanged(self):
        with execution_frame(origin="agent"):
            execute_vfs_save("default", "vfs://work/w.md", "x\n")
        self.assertEqual(self._text(self.work / "w.md"), "x\n")
        self.assertEqual(self.requests, [])

    def test_is_protected_vfs_target_answers_by_origin(self):
        """Hosts sort a batch by this answer (a protected path goes to the handler, not the batch), so it must agree with
        the door."""
        with execution_frame(origin="agent"):
            self.assertTrue(is_protected_vfs_target("vfs://steer/a.md", "default"))
            self.assertFalse(is_protected_vfs_target("vfs://work/w.md", "default"))
        with execution_frame(origin="ui"):
            self.assertFalse(is_protected_vfs_target("vfs://steer/a.md", "default"))

    def test_a_confirmed_write_lands(self):
        with execution_frame(origin="ui"):
            execute_confirmed_protected_write("default", "vfs://steer/a.md", "ok\n")
        self.assertEqual(self._text(self.steer / "a.md"), "ok\n")


    def test_a_protected_folder_is_judged_like_a_volume(self):
        """register_protected_folders covers a real folder that isn't a volume of its own: here work/held, inside an
        ordinary volume. A machine's write into it, in any spelling, goes to the handler; the rest of the volume and a
        person's writes are ordinary."""
        held = self.work / "held"
        held.mkdir()
        seen = []
        register_protected_folders(lambda wid: seen.append(wid) or [held.as_posix()])
        (self.work / "alias").symlink_to(held, target_is_directory=True)
        with execution_frame(origin="agent", workspace_id="default"):
            execute_vfs_save("default", "vfs://work/held/x.md", "x\n")
            execute_vfs_save("default", "vfs://work/alias/y.md", "y\n")  # a link to the same folder
            execute_vfs_save("default", "vfs://work/w.md", "w2\n")
            self.assertTrue(is_protected_vfs_target("vfs://work/held/x.md", "default"))
        with execution_frame(origin="ui", workspace_id="default"):
            execute_vfs_save("default", "vfs://work/held/mine.md", "mine\n")
        self.assertIsNone(self._text(held / "x.md"))
        self.assertIsNone(self._text(held / "y.md"))
        self.assertEqual(self._text(self.work / "w.md"), "w2\n")
        self.assertEqual(self._text(held / "mine.md"), "mine\n")
        self.assertEqual([f for _a, f, _o in self.requests], ["vfs://work/held/x.md", "vfs://work/alias/y.md"])
        self.assertIn("default", seen)


    def test_a_folder_that_holds_a_protected_folder(self):
        """Deleting or moving the parent of a protected folder takes the folder with it, so it counts too; the folder
        counts before it exists."""
        outer = self.work / "outer"
        (outer / "other").mkdir(parents=True)
        register_protected_folders(lambda wid: [(outer / "held").as_posix()])
        with execution_frame(origin="agent", workspace_id="default"):
            execute_vfs_save("default", "vfs://work/outer/held/new.md", "x\n")
            execute_vfs_delete("default", "vfs://work/outer")
            execute_vfs_move("default", "vfs://work/outer", "vfs://work/moved")
            execute_vfs_save("default", "vfs://work/outer/other/fine.md", "f\n")
        self.assertTrue(outer.is_dir())
        self.assertIsNone(self._text(outer / "held" / "new.md"))
        self.assertEqual(self._text(outer / "other" / "fine.md"), "f\n")
        self.assertEqual([a for a, _f, _o in self.requests], ["save", "delete", "move"])


    def test_the_folders_of_the_writes_workspace_and_the_frames_both_count(self):
        """The second recheck (Opus B, Fable 2): the folders were read for the frame's workspace only, then for the
        write's only; a host rule may exempt by either, so both count."""
        held = self.work / "two_held"
        register_protected_folders(lambda wid: [held.as_posix()] if wid == "two" else [])
        ident = akasa_vfs.path_identity((held / "x.md").as_posix())
        with execution_frame(origin="agent", workspace_id="default"):
            self.assertTrue(vfs_guard._in_protected_volume(ident, "two"))   # the write's workspace
            self.assertFalse(vfs_guard._in_protected_volume(ident, "default"))
        with execution_frame(origin="agent", workspace_id="two"):
            self.assertTrue(vfs_guard._in_protected_volume(ident, "default"))  # the frame's

    def test_a_folder_list_is_read_again_after_a_second(self):
        listed = []
        register_protected_folders(lambda wid: listed.append(wid) or [])
        ident = akasa_vfs.path_identity((self.work / "w.md").as_posix())
        with execution_frame(origin="agent", workspace_id="default"):
            vfs_guard._in_protected_volume(ident, "default")
            vfs_guard._in_protected_volume(ident, "default")
            self.assertEqual(len(listed), 1)
            with mock.patch.object(vfs_guard.time, "monotonic", return_value=vfs_guard.time.monotonic() + 1.5):
                vfs_guard._in_protected_volume(ident, "default")
        self.assertEqual(len(listed), 2)


if __name__ == "__main__":
    unittest.main()
