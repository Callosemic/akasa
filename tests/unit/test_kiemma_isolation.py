"""Verifies KIEMMA_IMPORT_ISOLATION in akasa's fitness suite catches every import form."""
import ast
import contextlib
import io
import tempfile
import unittest
from pathlib import Path

from tests.fitness.core import FitnessState
from tests.fitness.rules_python import KernelFitnessVisitor


class TestKiemmaImportIsolation(unittest.TestCase):
    """Production code in akasa must never import kiemma (any import form)."""

    def _scan_output(self, source: str) -> str:
        FitnessState.violations_found = 0
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp:
            fp = Path(tmp) / "sample.py"
            fp.write_text(source, encoding="utf-8")
            tree = ast.parse(source, filename=str(fp))
            with contextlib.redirect_stdout(buf):
                KernelFitnessVisitor(fp, fp.name).visit(tree)
        return buf.getvalue()

    def test_catches_import_kiemma(self):
        self.assertIn("KIEMMA_IMPORT_ISOLATION", self._scan_output("import kiemma\n"))

    def test_catches_from_kiemma_import(self):
        self.assertIn("KIEMMA_IMPORT_ISOLATION", self._scan_output("from kiemma import plugin\n"))

    def test_catches_aliased_import_kiemma(self):
        self.assertIn("KIEMMA_IMPORT_ISOLATION", self._scan_output("import kiemma as k\n"))

    def test_catches_inline_import_kiemma(self):
        self.assertIn("KIEMMA_IMPORT_ISOLATION", self._scan_output("def f():\n    import kiemma as _k\n    return _k\n"))


if __name__ == "__main__":
    unittest.main()
