"""Shared sandbox for the origin and authority tests (test_origins, test_machine_authority, test_master_key_boundary).

Each test runs in a temporary root with its own control directory and its own master key path, so nothing reaches
the checkout or the home directory. Names the plan adds to akasa are looked up when a test runs, not imported, so a
test fails for its own stated reason rather than the whole module failing to import.
"""
import json
import os
import tempfile
import unittest
from pathlib import Path

import akasa
import akasa.context as akasa_context
import akasa.utils as akasa_utils
from akasa.hooks import hooks
from akasa.vfs import DefaultVFSDriver, mount_volume, register_driver, sync_vfs_barrier
from akasa.workers import _init_worker_schema

MACHINE_ORIGINS = ("mcp", "routine", "agent", "public", "external", "scheduled")
HUMAN_ORIGINS = ("ui", "cli")


def kernel_name(module, name):
    """Returns module.name, or None when the plan has not added it yet."""
    return getattr(module, name, None)


class AuthoritySandbox(unittest.TestCase):
    """Temporary root, control directory, master key path and a mounted 'alpha' volume for the default workspace."""

    workspace_id = "default"
    enabled_extensions = ("authority_probe",)

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root_path = Path(self.temp_dir.name).resolve()
        self.control_dir = self.root_path / ".akasa"
        (self.control_dir / "cache" / "db").mkdir(parents=True, exist_ok=True)
        self.repo_dir = self.root_path / "alpha"
        self.repo_dir.mkdir(parents=True, exist_ok=True)
        self.home_dir = self.root_path / "home"
        self.key_path = self.home_dir / ".akasa" / "master_key.txt"

        self.orig_cwd = akasa_utils.get_daemon_cwd()
        self.orig_env_ctrl = os.environ.get("AKASA_CONTROL_DIR")
        self.orig_key_env = os.environ.get("AKASA_MASTER_KEY_PATH")
        os.environ["AKASA_MASTER_KEY_PATH"] = self.key_path.as_posix()
        akasa.reset_state(cwd=self.root_path.as_posix(), control_dir=".akasa")

        (self.control_dir / "workspaces.json").write_text(
            json.dumps({"workspaces": {"default": {"config_path": "config.json"}}}), encoding="utf-8"
        )
        (self.control_dir / "config.json").write_text(
            json.dumps({"workspace_root": self.root_path.as_posix(), "extensions": list(self.enabled_extensions)}), encoding="utf-8"
        )
        _init_worker_schema(self.workspace_id)
        register_driver("vfs", DefaultVFSDriver())
        mount_volume(self.workspace_id, "vfs", "alpha", self.repo_dir.as_posix())
        self._registered_hooks = []

    def tearDown(self):
        for event_name, func in self._registered_hooks:
            with hooks._lock:
                hooks._hooks[event_name] = [(p, f) for p, f in hooks._hooks.get(event_name, []) if f is not func]
        akasa.reset_state(cwd=self.orig_cwd, control_dir=self.orig_env_ctrl or ".akasa")
        if self.orig_key_env is None:
            os.environ.pop("AKASA_MASTER_KEY_PATH", None)
        else:
            os.environ["AKASA_MASTER_KEY_PATH"] = self.orig_key_env
        try:
            self.temp_dir.cleanup()
        except OSError:
            pass

    def on_event(self, event_name, func):
        """Subscribes func to event_name for this test only."""
        hooks.on(event_name)(func)
        self._registered_hooks.append((event_name, func))
        hooks.clear_auth_cache()
        return func

    def flush(self):
        sync_vfs_barrier(self.workspace_id)

    def context_name(self, name):
        value = kernel_name(akasa_context, name)
        self.assertIsNotNone(value, f"akasa.context has no '{name}' yet (Layer 0 of the plan).")
        return value

    def key_files(self):
        """Every master_key*.txt anywhere under the sandbox root."""
        return sorted(p.relative_to(self.root_path).as_posix() for p in self.root_path.rglob("master_key*.txt"))
