"""Thin pytest wrapper for the Akasa kernel unit test suite."""
import os
import sys
from pathlib import Path

import pytest

AKASA_REPO_ROOT = Path(__file__).resolve().parent.parent
if AKASA_REPO_ROOT.as_posix() not in sys.path:
    sys.path.insert(0, AKASA_REPO_ROOT.as_posix())


def _resolve_caller_paths(raw_args, caller_cwd: Path):
    out = []
    for arg in raw_args:
        if not arg.startswith("-"):
            head, sep, tail = arg.partition("::")
            cand = (caller_cwd / head) if not Path(head).is_absolute() else Path(head)
            if cand.exists():
                out.append(cand.resolve().as_posix() + (sep + tail if sep else ""))
                continue
        out.append(arg)
    return out


if __name__ == "__main__":
    caller_cwd = Path.cwd()
    args = _resolve_caller_paths(sys.argv[1:], caller_cwd)
    os.chdir(AKASA_REPO_ROOT.as_posix())
    sys.exit(pytest.main(args))