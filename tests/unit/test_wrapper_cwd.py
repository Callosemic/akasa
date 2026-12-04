"""Verifies akasa/tests/run_unit_tests.py collects the same test IDs regardless of caller cwd."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

AKASA_ROOT = Path(__file__).resolve().parent.parent.parent
RUNNER = (AKASA_ROOT / "tests" / "run_unit_tests.py").as_posix()


def _collect_ids(cwd: str):
    res = subprocess.run(
        [sys.executable, RUNNER, "--collect-only", "-q"],
        cwd=cwd,
        capture_output=True,
        text=True,
        timeout=30,
    )
    return res.returncode, [ln.strip() for ln in res.stdout.splitlines() if "::" in ln], res.stdout + res.stderr


class TestAkasaWrapperCwd(unittest.TestCase):
    """akasa/tests/run_unit_tests.py collects the same test IDs from tests/ and an unrelated folder."""

    def test_wrapper_from_tests_dir_matches_root(self):
        rc_root, ids_root, out_root = _collect_ids(AKASA_ROOT.as_posix())
        self.assertEqual(rc_root, 0, out_root)
        rc_sub, ids_sub, out_sub = _collect_ids((AKASA_ROOT / "tests").as_posix())
        self.assertEqual(rc_sub, 0, out_sub)
        self.assertEqual(ids_sub, ids_root)

    def test_wrapper_from_unrelated_temp_dir_matches_root(self):
        rc_root, ids_root, out_root = _collect_ids(AKASA_ROOT.as_posix())
        self.assertEqual(rc_root, 0, out_root)
        with tempfile.TemporaryDirectory() as tmp:
            rc_tmp, ids_tmp, out_tmp = _collect_ids(tmp)
        self.assertEqual(rc_tmp, 0, out_tmp)
        self.assertEqual(ids_tmp, ids_root)


if __name__ == "__main__":
    unittest.main()
