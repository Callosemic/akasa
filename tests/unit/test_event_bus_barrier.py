"""The event-bus barrier waits for every background hook queued before it, and reset_state() uses it."""

import tempfile
import threading
import time
import unittest

import akasa
import akasa.utils as akasa_utils
from akasa.hooks import hooks


class TestEventBusBarrier(unittest.TestCase):
    """A background hook still running must hold up the barrier and the test-harness reset."""

    def setUp(self):
        self.orig_cwd = akasa_utils.get_daemon_cwd()

    def tearDown(self):
        hooks.sync_event_bus_barrier()
        akasa.reset_state(cwd=self.orig_cwd)

    def _queue_slow_task(self, seconds=0.3):
        finished = threading.Event()

        def slow():
            time.sleep(seconds)
            finished.set()

        hooks._bg_executor.submit(slow)
        return finished

    def test_barrier_waits_for_a_hook_still_running_on_another_worker(self):
        """With one worker busy, the barrier returns only after that worker's task has finished."""
        finished = self._queue_slow_task()
        self.assertTrue(hooks.sync_event_bus_barrier(timeout=5.0))
        self.assertTrue(finished.is_set(), "the barrier returned while a hook queued before it was still running")

    def test_reset_state_waits_for_background_hooks(self):
        """A hook queued before reset_state() finishes before it returns, while the old daemon cwd still applies."""
        with tempfile.TemporaryDirectory() as tmp:
            finished = self._queue_slow_task()
            akasa.reset_state(cwd=tmp)
            self.assertTrue(finished.is_set(), "reset_state() returned while a background hook was still running")

    def test_barrier_reports_a_timeout(self):
        """A hook that outlasts the timeout makes the barrier return False rather than claim the bus is idle."""
        self._queue_slow_task(seconds=0.5)
        self.assertFalse(hooks.sync_event_bus_barrier(timeout=0.1))


if __name__ == "__main__":
    unittest.main()
