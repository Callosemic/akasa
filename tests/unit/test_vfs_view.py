"""akasa.vfs_view: the VFS's in-memory view of file contents, split from akasa.vfs (0.15.2).

The split changes no behaviour. A cached read keeps its text as a merge base under the key akasa.vfs's
record_vfs_ancestor("default", ...) gives, because akasa.vfs registers that function as the view's recorder.
"""
import json
import os
import tempfile
import unittest
from pathlib import Path

import akasa
import akasa.utils as akasa_utils
import akasa.vfs as akasa_vfs
import akasa.vfs_ancestors as akasa_vfs_ancestors
import akasa.vfs_view as akasa_vfs_view


class TestVfsViewSplit(unittest.TestCase):
    """The view answers as akasa.vfs did: same merge-base keys, same names reachable from akasa.vfs."""

    def setUp(self):
        self.orig_cwd = akasa_utils.get_daemon_cwd()
        self.orig_env_ctrl = os.environ.get("AKASA_CONTROL_DIR")
        self.orig_dir = os.getcwd()
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()
        control = self.root / ".akasa"
        (control / "cache" / "db").mkdir(parents=True, exist_ok=True)
        akasa.reset_state(cwd=self.root.as_posix(), control_dir=".akasa")
        (control / "workspaces.json").write_text(json.dumps({"workspaces": {"default": {"config_path": "config.json"}}}), encoding="utf-8")
        (control / "config.json").write_text(json.dumps({"workspace_root": self.root.as_posix()}), encoding="utf-8")
        akasa_vfs.register_driver("vfs", akasa_vfs.DefaultVFSDriver())
        (self.root / "alpha").mkdir()
        akasa_vfs.mount_volume("default", "vfs", "alpha", (self.root / "alpha").as_posix())
        akasa_vfs.reset()

    def tearDown(self):
        os.chdir(self.orig_dir)
        akasa.reset_state(cwd=self.orig_cwd, control_dir=self.orig_env_ctrl or ".akasa")
        self.tmp.cleanup()

    def test_a_cached_read_keeps_its_merge_base_under_the_vfs_key(self):
        absolute = self.root / "alpha" / "notes.txt"
        absolute.write_text("absolute", encoding="utf-8")
        _token, text = akasa_vfs_view.read_cached_physical_text(absolute.as_posix())
        found = akasa_vfs.lookup_vfs_ancestor("default", absolute.as_posix(), akasa_vfs_ancestors.content_sha256(text))
        self.assertEqual(found, "absolute")

        # A relative path keys through the VFS router, as record_vfs_ancestor("default", ...) always has.
        os.chdir(self.root)
        absolute.write_text("relative read", encoding="utf-8")
        _token, text = akasa_vfs_view.read_cached_physical_text("alpha/notes.txt")
        expected_key = akasa_vfs._ancestor_key("default", "alpha/notes.txt")
        self.assertEqual(text, "relative read")
        self.assertEqual(akasa_vfs_ancestors.lookup(expected_key, akasa_vfs_ancestors.content_sha256(text)), "relative read")

    def test_the_recorder_is_akasa_vfs_record_vfs_ancestor(self):
        seen = []
        original = akasa_vfs.record_vfs_ancestor
        akasa_vfs.record_vfs_ancestor = lambda workspace_id, path, text, text_hash=None: seen.append((workspace_id, path))
        try:
            target = self.root / "alpha" / "seen.txt"
            target.write_text("x", encoding="utf-8")
            akasa_vfs_view.read_cached_physical_text(target.as_posix())
        finally:
            akasa_vfs.record_vfs_ancestor = original
        self.assertEqual(seen, [("default", target.as_posix())])

    def test_akasa_vfs_reexports_the_views_public_names_and_shares_its_overlay(self):
        for name in ("has_pending_vfs_write", "read_cached_physical_text", "evict_vfs_cache", "_stage_pending_write", "_clear_pending_write"):
            self.assertIs(getattr(akasa_vfs, name), getattr(akasa_vfs_view, name), name)
        self.assertIs(akasa_vfs._VFS_PENDING_WRITES, akasa_vfs_view._VFS_PENDING_WRITES)
        self.assertIs(akasa_vfs._VFS_TOMBSTONE, akasa_vfs_view._VFS_TOMBSTONE)
        # The ticket counter is an integer the view rebinds: read it through last_ticket(), never a stale copy.
        self.assertFalse(hasattr(akasa_vfs, "_VFS_PENDING_SEQ"))
        before = akasa_vfs_view.last_ticket()
        ticket = akasa_vfs_view._stage_pending_write(None, None)
        self.assertEqual(akasa_vfs_view.last_ticket(), ticket)
        self.assertGreater(ticket, before)


if __name__ == "__main__":
    unittest.main()
