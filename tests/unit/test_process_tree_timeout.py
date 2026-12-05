"""ProcessManager.run() and execute_binary(timeout=...) kill the whole process tree on timeout, and shell commands run as written."""
import os
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

import akasa
import akasa.utils as akasa_utils
from akasa.process import ProcessManager, execute_binary
from akasa.workers import _init_worker_schema
from akasa.workers.scratch import create_scratch_dir


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    # A zombie still answers kill(0); treat it as gone once its parent reaped or abandoned it.
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8") as f:
            return f.read().split(")")[-1].split()[0] != "Z"
    except OSError:
        return True


@unittest.skipUnless(os.name == "posix", "process groups are POSIX-specific here")
class TestProcessTreeTimeout(unittest.TestCase):
    """A shell that backgrounds a long sleep leaves nothing running after its timeout."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.pid_file = Path(self.tmp.name) / "grandchild.pid"

    def tearDown(self):
        if self.pid_file.exists():
            try:
                os.kill(int(self.pid_file.read_text().strip()), 9)
            except (ProcessLookupError, ValueError):
                pass
        self.tmp.cleanup()

    def _script(self):
        return f"sleep 30 & echo $! > {self.pid_file}; wait"

    def _assert_grandchild_gone(self):
        pid = int(self.pid_file.read_text().strip())
        deadline = time.time() + 3
        while time.time() < deadline and _alive(pid):
            time.sleep(0.05)
        self.assertFalse(_alive(pid), "the backgrounded grandchild survived the timeout")

    def test_process_manager_run_kills_grandchildren(self):
        with self.assertRaises(subprocess.TimeoutExpired):
            ProcessManager("default").run(["bash", "-c", self._script()], cwd=self.tmp.name, timeout=1)
        self._assert_grandchild_gone()

    def test_shell_true_commands_are_covered_too(self):
        with self.assertRaises(subprocess.TimeoutExpired):
            execute_binary(self._script(), cwd=self.tmp.name, shell=True, timeout=1)
        self._assert_grandchild_gone()

    def test_normal_runs_keep_subprocess_run_semantics(self):
        res = ProcessManager("default").run(["bash", "-c", "echo out; echo err >&2; exit 3"], cwd=self.tmp.name)
        self.assertEqual((res.returncode, res.stdout, res.stderr), (3, "out\n", "err\n"))
        with self.assertRaises(subprocess.CalledProcessError):
            ProcessManager("default").run(["bash", "-c", "exit 2"], cwd=self.tmp.name, check=True)
        res = ProcessManager("default").run(["cat"], cwd=self.tmp.name, input="piped")
        self.assertEqual(res.stdout, "piped")

    def test_shell_commands_run_as_written(self):
        res = execute_binary("echo one && echo two | tr a-z A-Z", shell=True, cwd=self.tmp.name)
        self.assertEqual((res.returncode, res.stdout), (0, "one\nTWO\n"))
        res = ProcessManager("default").run("exit 4", shell=True, cwd=self.tmp.name)
        self.assertEqual(res.returncode, 4)

    def test_timeout_keeps_partial_output(self):
        with self.assertRaises(subprocess.TimeoutExpired) as caught:
            ProcessManager("default").run(["bash", "-c", "echo started; sleep 30"], cwd=self.tmp.name, timeout=1)
        self.assertIn("started", caught.exception.output or "")

    def test_output_path_grows_while_process_runs(self):
        orig_cwd = akasa_utils.get_daemon_cwd()
        akasa.reset_state(cwd=self.tmp.name, control_dir=".akasa")
        try:
            _init_worker_schema("default")
            job_dir = Path(self.tmp.name) / ".akasa" / "cache" / "job_scratch"
            create_scratch_dir(job_dir.as_posix(), {}, owner="job_log_test", workspace_id="default")
            out_file = job_dir / "live.log"
            seen_mid_run = []

            def _watch():
                deadline = time.time() + 3.0
                while time.time() < deadline:
                    if out_file.exists() and out_file.stat().st_size > 0:
                        seen_mid_run.append(out_file.read_text(encoding="utf-8"))
                        if "line_one" in seen_mid_run[-1]:
                            return
                    time.sleep(0.03)

            watcher = threading.Thread(target=_watch, daemon=True)
            watcher.start()
            res = execute_binary(
                ["bash", "-c", "echo line_one; sleep 0.5; echo line_two >&2"],
                cwd=self.tmp.name,
                output_path=out_file.as_posix(),
                timeout=5,
            )
            watcher.join(timeout=2)
            self.assertEqual(res.returncode, 0)
            self.assertTrue(out_file.exists(), "output_path file must be created")
            self.assertTrue(seen_mid_run, "output_path must grow while the process is still running")
            final_text = out_file.read_text(encoding="utf-8")
            self.assertIn("line_one", final_text)
            self.assertIn("line_two", final_text)
        finally:
            akasa.reset_state(cwd=orig_cwd, control_dir=".akasa")

    def test_output_path_outside_job_folder_refused(self):
        orig_cwd = akasa_utils.get_daemon_cwd()
        akasa.reset_state(cwd=self.tmp.name, control_dir=".akasa")
        try:
            _init_worker_schema("default")
            outside_log = Path(self.tmp.name) / "unregistered.log"
            marker = Path(self.tmp.name) / "started.txt"
            with self.assertRaises(PermissionError):
                execute_binary(
                    ["bash", "-c", f"echo ran > {marker.as_posix()}"],
                    cwd=self.tmp.name,
                    output_path=outside_log.as_posix(),
                    timeout=5,
                )
            self.assertFalse(marker.exists(), "Process must not start when output_path is outside a job-owned folder")
        finally:
            akasa.reset_state(cwd=orig_cwd, control_dir=".akasa")

    def test_popen_with_output_path_raises_value_error(self):
        with self.assertRaises(ValueError):
            execute_binary(["echo", "hi"], cwd=self.tmp.name, popen=True, output_path="/tmp/x.log")

    def test_popen_with_on_spawn_raises_value_error(self):
        with self.assertRaises(ValueError):
            execute_binary(["echo", "hi"], cwd=self.tmp.name, popen=True, on_spawn=lambda pid: None)

    @unittest.skipUnless(os.name == "posix", "POSIX pid check")
    def test_on_spawn_exception_kills_process_tree(self):
        spawned_pid = []

        def _boom(pid):
            spawned_pid.append(pid)
            raise RuntimeError("boom in on_spawn")

        t0 = time.time()
        with self.assertRaises(RuntimeError):
            execute_binary(["bash", "-c", "sleep 30"], cwd=self.tmp.name, timeout=30, on_spawn=_boom)
        self.assertLess(time.time() - t0, 3.0, "Failing on_spawn must kill child quickly without waiting for sleep")
        self.assertEqual(len(spawned_pid), 1)
        deadline = time.time() + 2.0
        while time.time() < deadline and _alive(spawned_pid[0]):
            time.sleep(0.05)
        self.assertFalse(_alive(spawned_pid[0]), "Child process must be killed when on_spawn raises")

    @staticmethod
    def _find_workers_imports(source: str):
        import ast as _ast
        hits = []
        tree = _ast.parse(source)
        for node in _ast.walk(tree):
            if isinstance(node, _ast.Import):
                for alias in node.names:
                    if alias.name == "akasa.workers" or alias.name.startswith("akasa.workers."):
                        hits.append(alias.name)
            elif isinstance(node, _ast.ImportFrom) and node.module:
                if node.module == "akasa.workers" or node.module.startswith("akasa.workers."):
                    hits.append(node.module)
        return hits

    def test_process_py_imports_nothing_from_akasa_workers(self):
        """Carry-over Item 1: akasa/process.py imports nothing from akasa.workers (with negative plant check)."""
        proc_file = Path(__file__).resolve().parent.parent.parent / "akasa" / "process.py"
        src = proc_file.read_text(encoding="utf-8")
        self.assertEqual(self._find_workers_imports(src), [])
        anchor = "from akasa.vfs import _resolve_physical_path"
        self.assertEqual(src.count(anchor), 1, "Plant anchor must match exactly once")
        planted = src.replace(anchor, anchor + "\nimport akasa.workers")
        self.assertIn("akasa.workers", self._find_workers_imports(planted))


if __name__ == "__main__":
    unittest.main()
