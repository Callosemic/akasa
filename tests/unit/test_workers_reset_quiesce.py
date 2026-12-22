import json
import os
import tempfile
import time
import unittest
from pathlib import Path

import akasa
import akasa.utils as akasa_utils
import akasa.workers as akasa_workers
import threading
from akasa.workers import job_tracking


class TestWorkersResetQuiesce(unittest.TestCase):
    """reset_state() stops the metronome and job pools so no background thread outlives its sandbox."""

    def _sandbox(self):
        tmp = tempfile.TemporaryDirectory()
        root = Path(tmp.name).resolve()
        control = root / ".akasa"
        (control / "cache" / "db").mkdir(parents=True, exist_ok=True)
        akasa.reset_state(cwd=root.as_posix(), control_dir=".akasa")
        (control / "workspaces.json").write_text(json.dumps({"workspaces": {"default": {"config_path": "config.json"}}}), encoding="utf-8")
        (control / "config.json").write_text(json.dumps({"workspace_root": root.as_posix()}), encoding="utf-8")
        return tmp, root

    def setUp(self):
        self.orig_cwd = akasa_utils.get_daemon_cwd()
        self.orig_env_ctrl = os.environ.get("AKASA_CONTROL_DIR")

    def tearDown(self):
        akasa.reset_state(cwd=self.orig_cwd, control_dir=self.orig_env_ctrl or ".akasa")

    def test_reset_stops_metronome_and_pools_then_allows_lazy_restart(self):
        first_tmp, _ = self._sandbox()
        second = tempfile.TemporaryDirectory()
        try:
            akasa_workers.start_workers()
            self.assertTrue(akasa_workers._metronome_thread.is_alive())

            akasa.reset_state(cwd=Path(second.name).resolve().as_posix(), control_dir=".akasa")
            self.assertIsNone(akasa_workers._metronome_thread)
            self.assertIsNone(akasa_workers._executor)
            self.assertIsNone(akasa_workers._interactive_executor)
            self.assertFalse(akasa_workers._shutdown_event.is_set(), "Lazy restart must stay armed after reset")

            time.sleep(0.5)
            stray = list(Path(second.name).rglob("workers.db"))
            self.assertEqual(stray, [], "No background tick may open databases under the next sandbox")

            akasa_workers.start_workers()
            self.assertTrue(akasa_workers._metronome_thread.is_alive(), "Workers restart normally after a reset")
        finally:
            akasa.reset_state(cwd=self.orig_cwd, control_dir=self.orig_env_ctrl or ".akasa")
            second.cleanup()
            first_tmp.cleanup()


if __name__ == "__main__":
    unittest.main()


class TestJobTrackingReset(unittest.TestCase):
    """Gemini's akasa close: job_tracking kept its tracked jobs across workers.reset(); now it forgets them and wakes
    whoever waits on one."""

    def test_reset_forgets_tracked_jobs_and_wakes_waiters(self):
        job_tracking.track_job("ws_t", "j1")
        answer = []
        waiter = threading.Thread(target=lambda: answer.append(job_tracking.wait_for_jobs("ws_t", job_id="j1", timeout=10)))
        waiter.start()
        time.sleep(0.1)
        job_tracking.reset()
        waiter.join(5)
        self.assertEqual(answer, [True])
        self.assertFalse(job_tracking.job_thread_runs("ws_t", "j1"))

    def test_workers_reset_resets_job_tracking(self):
        job_tracking.track_job("ws_t", "j2")
        akasa_workers.reset()
        self.assertFalse(job_tracking.job_thread_runs("ws_t", "j2"))
