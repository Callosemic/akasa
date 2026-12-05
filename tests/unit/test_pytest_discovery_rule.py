"""Verifies PYTEST_DISCOVERY_MANDATE in akasa's fitness suite."""
import tempfile
from pathlib import Path

import pytest

from tests.fitness.rules_python import check_pytest_discovery_mandate


@pytest.mark.parametrize(
    "rel_path,source",
    [
        ("tests/unit/test_a.py", "class Helper:\n    def test_hidden(self):\n        assert True\n"),
        ("tests/unit/test_b.py", "class TestBadInit:\n    def __init__(self):\n        pass\n    def test_one(self):\n        assert True\n"),
        ("tests/unit/not_a_test_name.py", "def test_orphan():\n    assert True\n"),
        ("tests/unit/test_dup.py", "def test_same():\n    assert True\ndef test_same():\n    assert True\n"),
        ("tests/unit/test_empty_param.py", "import pytest\n@pytest.mark.parametrize('x', [])\ndef test_none(x):\n    assert x\n"),
        ("tests/unit/test_empty_file.py", "VALUE = 1\n"),
    ],
)
def test_akasa_pytest_discovery_mandate_catches_form(rel_path, source):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        target = root / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source, encoding="utf-8")
        violations = check_pytest_discovery_mandate(root, report=False)
        assert any("PYTEST_DISCOVERY_MANDATE" in v for v in violations), f"Expected violation on {rel_path}"


@pytest.mark.parametrize(
    "rel_path,source",
    [
        ("tests/unit/test_tc.py", "import unittest\nclass CustomCase(unittest.TestCase):\n    def test_ok(self): pass\n"),
        ("tests/unit/conftest.py", "import pytest\n@pytest.fixture\ndef fx(): return 1\n"),
        ("tests/unit/helper_mod.py", "def build_fixture(): return 1\n"),
    ],
)
def test_akasa_pytest_discovery_mandate_allows_valid_forms(rel_path, source):
    """Guard: TestCase subclasses with any name, conftest.py, and helper modules are allowed."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        target = root / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source, encoding="utf-8")
        assert check_pytest_discovery_mandate(root, report=False) == []
