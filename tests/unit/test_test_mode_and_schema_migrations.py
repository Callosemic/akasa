"""Unit tests for akasa.context.is_test_mode() and akasa.db._schema_migrations."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import akasa
import akasa.context as akasa_context
from akasa.db import apply_declarative_schema, get_connection


class TestIsTestModeAndSchemaMigrations(unittest.TestCase):
    """Verifies is_test_mode() flag sources and idempotent _schema_migrations column timestamps."""

    def test_is_test_mode_flag_sources_one_by_one(self):
        """is_test_mode() is False when no flag is set, and True for each individual source: AKASA_TEST_MODE=1, PYTEST_CURRENT_TEST, and _in_test_sandbox."""
        clean_env = {k: v for k, v in os.environ.items() if k not in ("AKASA_TEST_MODE", "PYTEST_CURRENT_TEST")}
        with patch.dict(os.environ, clean_env, clear=True), patch.object(akasa_context, "_in_test_sandbox", False):
            self.assertFalse(akasa_context.is_test_mode())

        with patch.dict(os.environ, {**clean_env, "AKASA_TEST_MODE": "1"}, clear=True), patch.object(akasa_context, "_in_test_sandbox", False):
            self.assertTrue(akasa_context.is_test_mode())

        with patch.dict(os.environ, {**clean_env, "PYTEST_CURRENT_TEST": "tests/x.py::test_a"}, clear=True), patch.object(akasa_context, "_in_test_sandbox", False):
            self.assertTrue(akasa_context.is_test_mode())

        with patch.dict(os.environ, clean_env, clear=True), patch.object(akasa_context, "_in_test_sandbox", True):
            self.assertTrue(akasa_context.is_test_mode())

    def test_schema_migrations_records_added_column_once_and_is_idempotent(self):
        """apply_declarative_schema records (table_name, col_name, added_at) once when a column is created or altered, and re-applying records nothing new."""
        orig_cwd = akasa_context.get_daemon_cwd()
        orig_ctrl = os.environ.get("AKASA_CONTROL_DIR")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            ctrl = root / ".akasa"
            (ctrl / "cache" / "db").mkdir(parents=True, exist_ok=True)
            (ctrl / "workspaces.json").write_text(
                json.dumps({"workspaces": {"default": {"config_path": "config.json"}}, "active_workspace": "default"}),
                encoding="utf-8",
            )
            (ctrl / "config.json").write_text(json.dumps({"workspace_root": root.as_posix()}), encoding="utf-8")
            akasa.reset_state(cwd=root.as_posix(), control_dir=".akasa")
            try:
                v1 = {"items": {"id": "TEXT PRIMARY KEY", "name": "TEXT"}}
                apply_declarative_schema("mig_test", v1, "default")

                v2 = {"items": {"id": "TEXT PRIMARY KEY", "name": "TEXT", "session_id": "TEXT DEFAULT ''"}}
                apply_declarative_schema("mig_test", v2, "default")

                conn = get_connection("mig_test", "default")
                rows_after_add = [
                    dict(r) for r in conn.execute(
                        "SELECT table_name, col_name, added_at FROM _schema_migrations WHERE table_name='items' AND col_name='session_id'"
                    ).fetchall()
                ]
                self.assertEqual(len(rows_after_add), 1)
                first_ts = float(rows_after_add[0]["added_at"])
                self.assertGreater(first_ts, 0.0)

                # Re-applying the same schema must not insert a duplicate or overwrite added_at
                apply_declarative_schema("mig_test", v2, "default")
                rows_after_reapply = [
                    dict(r) for r in conn.execute(
                        "SELECT table_name, col_name, added_at FROM _schema_migrations WHERE table_name='items' AND col_name='session_id'"
                    ).fetchall()
                ]
                self.assertEqual(len(rows_after_reapply), 1)
                self.assertEqual(float(rows_after_reapply[0]["added_at"]), first_ts)
            finally:
                akasa.reset_state(cwd=orig_cwd, control_dir=orig_ctrl or ".akasa")

    def test_schema_migrations_stamps_preexisting_column_without_marker(self):
        """Fix 1: A table whose column predates _schema_migrations gets stamped once when apply_declarative_schema runs."""
        orig_cwd = akasa_context.get_daemon_cwd()
        orig_ctrl = os.environ.get("AKASA_CONTROL_DIR")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            ctrl = root / ".akasa"
            (ctrl / "cache" / "db").mkdir(parents=True, exist_ok=True)
            (ctrl / "workspaces.json").write_text(
                json.dumps({"workspaces": {"default": {"config_path": "config.json"}}, "active_workspace": "default"}),
                encoding="utf-8",
            )
            (ctrl / "config.json").write_text(json.dumps({"workspace_root": root.as_posix()}), encoding="utf-8")
            akasa.reset_state(cwd=root.as_posix(), control_dir=".akasa")
            try:
                conn = get_connection("mig_preexist", "default")
                conn.execute("CREATE TABLE legacy_tbl (id TEXT PRIMARY KEY, session_id TEXT DEFAULT '')")
                conn.commit()

                schema = {"legacy_tbl": {"id": "TEXT PRIMARY KEY", "session_id": "TEXT DEFAULT ''"}}
                apply_declarative_schema("mig_preexist", schema, "default")
                rows = conn.execute(
                    "SELECT added_at FROM _schema_migrations WHERE table_name='legacy_tbl' AND col_name='session_id'"
                ).fetchall()
                self.assertEqual(len(rows), 1)
                first_ts = float(rows[0]["added_at"])
                self.assertGreater(first_ts, 0.0)

                apply_declarative_schema("mig_preexist", schema, "default")
                rows_again = conn.execute(
                    "SELECT added_at FROM _schema_migrations WHERE table_name='legacy_tbl' AND col_name='session_id'"
                ).fetchall()
                self.assertEqual(len(rows_again), 1)
                self.assertEqual(float(rows_again[0]["added_at"]), first_ts)
            finally:
                akasa.reset_state(cwd=orig_cwd, control_dir=orig_ctrl or ".akasa")


if __name__ == "__main__":
    unittest.main()
