import json
import os
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path
from typing import Dict, List, Literal, Optional, Tuple, Union
from unittest.mock import patch

import akasa
import akasa.utils as akasa_utils
from akasa.context import execution_frame
from akasa.db import get_connection
from akasa.extension import AkasaExtension
from akasa.process import _CANCELLED_JOB_IDS, execute_binary
from akasa.workers import (
    _execute_immediate_job,
    _execute_job,
    _init_worker_schema,
    cancel_immediate_job,
    pause_job,
    register_callback,
    submit_immediate_job,
    submit_one_shot_job,
    sweep_ephemeral_artifacts,
    validate_dag_chain_kwargs,
    wait_for_jobs,
)
from akasa.vfs import DefaultVFSDriver, mount_volume, register_driver
from akasa.workers.scratch import (
    create_scratch_dir,
    open_job_output,
    read_file_range,
    remove_scratch_dir,
    write_scratch_files,
)


class TestAkasaWorkerContracts(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root_path = Path(self.temp_dir.name).resolve()
        self.control_dir = self.root_path / ".akasa"
        (self.control_dir / "cache" / "db").mkdir(parents=True, exist_ok=True)

        self.orig_cwd = akasa_utils.get_daemon_cwd()
        self.orig_env_ctrl = os.environ.get("AKASA_CONTROL_DIR")
        akasa.reset_state(cwd=self.root_path.as_posix(), control_dir=".akasa")

        self.workspace_id = f"ws_{uuid.uuid4().hex[:8]}"
        (self.control_dir / "workspaces.json").write_text(
            json.dumps({
                "workspaces": {
                    "default": {"config_path": "config.json"},
                    self.workspace_id: {"config_path": (self.control_dir / "config.json").as_posix()},
                }
            }),
            encoding="utf-8",
        )
        (self.control_dir / "config.json").write_text(
            json.dumps({"workspace_root": self.root_path.as_posix(), "extensions": ["contract_test"]}),
            encoding="utf-8",
        )
        _init_worker_schema(self.workspace_id)
        # Submitting a job needs an origin (Origins and Authority); these tests act as a person at the command line.
        frame = execution_frame(workspace_id=self.workspace_id, origin="cli")
        frame.__enter__()
        self.addCleanup(frame.__exit__, None, None, None)

    def tearDown(self):
        akasa.reset_state(cwd=self.orig_cwd, control_dir=self.orig_env_ctrl or ".akasa")
        try:
            self.temp_dir.cleanup()
        except OSError:
            pass

    def test_signature_reflection_and_synchronous_type_validation(self):
        """AkasaExtension.worker reflects parameter types and synchronously rejects invalid types, unknown kwargs, and non-JSON objects."""
        contract_bp = AkasaExtension("contract_test", __name__, core=True)
        captured_calls = []
        @contract_bp.worker("strict_task")
        def _strict_worker(
            ctx,
            force_full: bool = False,
            retry_count: int = 0,
            mode: Literal["fast", "deep"] = "fast",
            target_repos: Optional[List[str]] = None,
            metadata: Optional[Dict[str, int]] = None,
            tags: Optional[Tuple[str, ...]] = None,
            pair: Optional[Tuple[str, int]] = None,
        ):
            captured_calls.append({
                "force_full": force_full,
                "retry_count": retry_count,
                "mode": mode,
                "target_repos": target_repos,
                "metadata": metadata,
                "current_job_id": ctx.jobs.current_job_id,
                "root_job_id": ctx.jobs.root_job_id,
                "chain_state": ctx.jobs.chain_state,
                "chain_history": ctx.jobs.chain_history,
            })
            return {
                "message": "Strict worker executed.",
                "artifact": {"state_deltas": {"touched_buckets": ["alpha::main"]}},
            }

        ctx = contract_bp.get_context(self.workspace_id)

        # 1. Passing list[str] to force_full: bool raises TypeError synchronously
        with self.assertRaises(TypeError) as err_list_for_bool:
            ctx.jobs.submit("strict_task", job_category="system_background", force_full=["alpha"])
        self.assertIn("force_full", str(err_list_for_bool.exception))
        self.assertIn("expected bool, got list", str(err_list_for_bool.exception))

        # 2. Passing bool to int parameter (isinstance(True, int) guard) raises TypeError
        with self.assertRaises(TypeError) as err_bool_for_int:
            ctx.jobs.submit("strict_task", job_category="system_background", retry_count=True)
        self.assertIn("retry_count", str(err_bool_for_int.exception))
        self.assertIn("expected int, got bool", str(err_bool_for_int.exception))

        # 3. Invalid Literal value raises TypeError
        with self.assertRaises(TypeError) as err_bad_literal:
            ctx.jobs.submit("strict_task", job_category="system_background", mode="invalid_mode")
        self.assertIn("mode", str(err_bad_literal.exception))

        # 4. Wrong list element type raises TypeError
        with self.assertRaises(TypeError) as err_bad_list:
            ctx.jobs.submit("strict_task", job_category="system_background", target_repos=[123])
        self.assertIn("target_repos", str(err_bad_list.exception))
        # 5. Wrong dict value type raises TypeError
        with self.assertRaises(TypeError) as err_bad_dict:
            ctx.jobs.submit("strict_task", job_category="system_background", metadata={"count": "not_an_int"})
        self.assertIn("metadata", str(err_bad_dict.exception))

        # 5b. Variable-length Tuple[str, ...] and fixed-length Tuple[str, int] validation
        with self.assertRaises(TypeError) as err_bad_var_tuple:
            ctx.jobs.submit("strict_task", job_category="system_background", tags=("valid_str", 999))
        self.assertIn("tags", str(err_bad_var_tuple.exception))

        with self.assertRaises(TypeError) as err_bad_fixed_tuple:
            ctx.jobs.submit("strict_task", job_category="system_background", pair=("label", "not_an_int"))
        self.assertIn("pair", str(err_bad_fixed_tuple.exception))

        # 6. Unknown keyword argument raises TypeError
        with self.assertRaises(TypeError) as err_unknown:
            ctx.jobs.submit("strict_task", job_category="system_background", typo_arg="val")
        self.assertIn("unexpected keyword argument", str(err_unknown.exception))
        self.assertIn("typo_arg", str(err_unknown.exception))

        # 7. Non-JSON-serializable argument raises TypeError
        with self.assertRaises(TypeError) as err_json:
            ctx.jobs.submit("strict_task", job_category="system_background", target_repos=object())
        self.assertIn("JSON-serializable", str(err_json.exception))

        # 8. Envelope isolation on ctx.jobs during _execute_immediate_job
        conn = get_connection("workers", workspace_id=self.workspace_id)
        now = time.time()
        envelope_payload = {
            "force_full": True,
            "retry_count": 2,
            "mode": "deep",
            "target_repos": ["alpha"],
            "metadata": {"files": 5},
            "root_job_id": "chn_root123",
            "chain_state": {"upstream_flag": "ok"},
            "chain_history": [{"ext_name": "topology", "job_id": "tpl_1", "status": "completed"}],
        }
        conn.execute(
            "INSERT OR REPLACE INTO immediate_jobs (id, ext_name, callback_name, status, args_json, created_at, updated_at, job_category) "
            "VALUES (?, ?, ?, 'processing', ?, ?, ?, 'ui_blocking')",
            ("job_strict_1", "contract_test", "strict_task", json.dumps(envelope_payload), now, now),
        )
        conn.commit()

        # Verify IoC predicate on find_active_pipeline_job while job is in 'processing' status
        matched_id = ctx.jobs.find_active_pipeline_job(
            ["strict_task"],
            predicate=lambda args: args.get("force_full") is True and args.get("retry_count") == 2,
        )
        self.assertEqual(matched_id, "job_strict_1")
        unmatched_id = ctx.jobs.find_active_pipeline_job(
            ["strict_task"],
            predicate=lambda args: args.get("retry_count") == 99,
        )
        self.assertIsNone(unmatched_id)

        _execute_immediate_job(
            "job_strict_1",
            "contract_test",
            "strict_task",
            json.dumps(envelope_payload),
            self.workspace_id,
        )

        self.assertEqual(len(captured_calls), 1)
        call_data = captured_calls[0]
        self.assertTrue(call_data["force_full"])
        self.assertEqual(call_data["retry_count"], 2)
        self.assertEqual(call_data["mode"], "deep")
        self.assertEqual(call_data["target_repos"], ["alpha"])
        self.assertEqual(call_data["metadata"], {"files": 5})
        self.assertEqual(call_data["current_job_id"], "job_strict_1")
        self.assertEqual(call_data["root_job_id"], "chn_root123")
        self.assertEqual(call_data["chain_state"], {"upstream_flag": "ok"})
        self.assertEqual(len(call_data["chain_history"]), 1)

    def test_dag_chain_cross_step_validation(self):
        """validate_dag_chain_kwargs allows step-specific kwargs across a chain but rejects unknown kwargs not accepted by any step."""
        step_a_bp = AkasaExtension("step_a", __name__, core=True)
        step_b_bp = AkasaExtension("step_b", __name__, core=True)

        @step_a_bp.worker("scan")
        def _scan(ctx, force_full: bool = False):
            return "scanned"

        @step_b_bp.worker("compile")
        def _compile(ctx, force_full: bool = False, target_repos: Optional[List[str]] = None):
            return "compiled"

        steps = [
            {"id": "a", "ext_name": "step_a", "worker_name": "scan"},
            {"id": "b", "ext_name": "step_b", "worker_name": "compile", "depends_on": ["a"]},
        ]

        # Valid: target_repos is accepted by step_b even though step_a does not declare it
        validate_dag_chain_kwargs(steps, {"force_full": True, "target_repos": ["repo_1"]})

        # Invalid type on shared parameter raises TypeError
        with self.assertRaises(TypeError):
            validate_dag_chain_kwargs(steps, {"force_full": ["not_a_bool"]})

        # Unknown kwarg not accepted by ANY step in the DAG raises TypeError
        with self.assertRaises(TypeError) as err_dag_unknown:
            validate_dag_chain_kwargs(steps, {"force_full": False, "completely_bogus": 123})
        self.assertIn("completely_bogus", str(err_dag_unknown.exception))

    @patch("akasa.workers.is_extension_enabled")
    def test_worker_drops_recurring_job_for_disabled_extension(self, mock_is_enabled):
        """_execute_job drops and deletes pending recurring jobs if extension is disabled."""
        mock_is_enabled.return_value = False
        executed = False

        def sample_callback(**kwargs):
            nonlocal executed
            executed = True

        register_callback("custom_ext", "sample_task", sample_callback)

        conn = get_connection("workers", workspace_id=self.workspace_id)
        conn.execute(
            "INSERT OR REPLACE INTO jobs (id, ext_name, callback_name, interval_ms, status) VALUES (?, ?, ?, ?, 'running')",
            ("job_recurring_123", "custom_ext", "sample_task", 60000),
        )
        conn.commit()
        _execute_job(
            job_id="job_recurring_123",
            ext_name="custom_ext",
            callback_name="sample_task",
            interval_ms=60000,
            jitter_ms=0,
            args_json="{}",
            fallback_ws=self.workspace_id,
        )

        self.assertFalse(executed, "Callback must not execute for disabled extensions.")
        fresh_conn = get_connection("workers", workspace_id=self.workspace_id)
        row = fresh_conn.execute("SELECT id FROM jobs WHERE id=?", ("job_recurring_123",)).fetchone()
        self.assertIsNone(row, "Job record must be purged from jobs table.")

    def _run_claimed_job(self, job_id, callback_name, interval_ms):
        conn = get_connection("workers", workspace_id=self.workspace_id)
        conn.execute(
            "INSERT OR REPLACE INTO jobs (id, ext_name, callback_name, interval_ms, status) VALUES (?, ?, ?, ?, 'running')",
            (job_id, "contract_test", callback_name, interval_ms),
        )
        conn.commit()
        _execute_job(
            job_id=job_id,
            ext_name="contract_test",
            callback_name=callback_name,
            interval_ms=interval_ms,
            jitter_ms=0,
            args_json="{}",
            fallback_ws=self.workspace_id,
        )
        return get_connection("workers", workspace_id=self.workspace_id).execute(
            "SELECT status, args_json FROM jobs WHERE id=?", (job_id,)
        ).fetchone()

    def test_one_shot_job_resubmitted_while_running_is_not_deleted(self):
        """A one-shot job re-submitted during its own run keeps the new submission (the debounced-compile pattern)."""
        def resubmitting_callback(**kwargs):
            submit_one_shot_job("debounced_1", "contract_test", "debounced_task", 2500,
                                args_json=json.dumps({"events": ["new"]}), workspace_id=self.workspace_id)

        register_callback("contract_test", "debounced_task", resubmitting_callback)
        row = self._run_claimed_job("debounced_1", "debounced_task", 0)
        self.assertIsNotNone(row, "The re-submitted job must survive the earlier run's cleanup.")
        self.assertEqual(row["status"], "pending")
        self.assertIn("new", row["args_json"])

    def test_one_shot_job_is_deleted_after_a_normal_run(self):
        register_callback("contract_test", "plain_task", lambda **kwargs: None)
        self.assertIsNone(self._run_claimed_job("plain_1", "plain_task", 0))

    def test_recurring_job_paused_while_running_stays_paused(self):
        def pausing_callback(**kwargs):
            pause_job("recurring_1", workspace_id=self.workspace_id)

        register_callback("contract_test", "pausing_task", pausing_callback)
        row = self._run_claimed_job("recurring_1", "pausing_task", 60000)
        self.assertEqual(row["status"], "paused")

    @patch("akasa.workers.is_extension_enabled")
    def test_immediate_job_fails_safely_for_disabled_extension(self, mock_is_enabled):
        """_execute_immediate_job logs failure without executing callback if extension is disabled."""
        mock_is_enabled.return_value = False
        executed = False

        def immediate_callback(**kwargs):
            nonlocal executed
            executed = True

        register_callback("disabled_ext", "immediate_task", immediate_callback)
        conn = get_connection("workers", workspace_id=self.workspace_id)
        now = time.time()
        conn.execute(
            "INSERT OR REPLACE INTO immediate_jobs (id, ext_name, callback_name, status, created_at, updated_at) VALUES (?, ?, ?, 'processing', ?, ?)",
            ("imm_456", "disabled_ext", "immediate_task", now, now),
        )
        conn.commit()

        _execute_immediate_job(
            job_id="imm_456",
            ext_name="disabled_ext",
            callback_name="immediate_task",
            args_json="{}",
            target_ws=self.workspace_id,
        )

        self.assertFalse(executed, "Immediate callback must not execute for disabled extensions.")
        fresh_conn = get_connection("workers", workspace_id=self.workspace_id)
        row = fresh_conn.execute("SELECT status, status_message FROM immediate_jobs WHERE id=?", ("imm_456",)).fetchone()
        self.assertEqual(row["status"], "failed")
        self.assertIn("disabled", row["status_message"].lower())

    def test_cancel_pending_immediate_job(self):
        """cancel_immediate_job marks a pending immediate job cancelled and prevents its callback from running."""
        ran = []
        register_callback("contract_test", "never_run_task", lambda **kwargs: ran.append(True))
        conn = get_connection("workers", workspace_id=self.workspace_id)
        now = time.time()
        conn.execute(
            "INSERT OR REPLACE INTO immediate_jobs (id, ext_name, callback_name, status, created_at, updated_at) VALUES (?, ?, ?, 'pending', ?, ?)",
            ("imm_pend_1", "contract_test", "never_run_task", now, now),
        )
        conn.commit()
        self.assertTrue(cancel_immediate_job("imm_pend_1", workspace_id=self.workspace_id))
        self.assertNotIn("imm_pend_1", _CANCELLED_JOB_IDS)
        _execute_immediate_job("imm_pend_1", "contract_test", "never_run_task", "{}", self.workspace_id)
        self.assertEqual(ran, [], "Cancelled pending job callback must never run")
        row = get_connection("workers", workspace_id=self.workspace_id).execute(
            "SELECT status FROM immediate_jobs WHERE id=?", ("imm_pend_1",)
        ).fetchone()
        self.assertEqual(row["status"], "cancelled")

    @unittest.skipUnless(os.name == "posix", "process groups are POSIX-specific here")
    def test_cancel_processing_immediate_job_kills_tree(self):
        """cancel_immediate_job on a processing job kills its process tree and marks it cancelled."""
        pid_file = self.root_path / "grandchild.pid"
        started = threading.Event()

        def _spawning_worker(**kwargs):
            started.set()
            execute_binary(
                ["bash", "-c", f"sleep 30 & echo $! > {pid_file.as_posix()}; wait"],
                cwd=self.root_path.as_posix(),
                timeout=30,
            )

        register_callback("contract_test", "spawn_tree_task", _spawning_worker)
        jid = submit_immediate_job("imm_tree_1", "contract_test", "spawn_tree_task", "{}", workspace_id=self.workspace_id)
        self.assertTrue(started.wait(timeout=3))
        deadline = time.time() + 3.0
        while time.time() < deadline and not (pid_file.exists() and pid_file.read_text(encoding="utf-8").strip()):
            time.sleep(0.03)
        self.assertTrue(pid_file.exists(), "Grandchild pid file was not written")
        gc_pid = int(pid_file.read_text(encoding="utf-8").strip())
        try:
            self.assertTrue(cancel_immediate_job(jid, workspace_id=self.workspace_id))
            self.assertTrue(wait_for_jobs(self.workspace_id, job_id=jid, timeout=5.0))
            row = get_connection("workers", workspace_id=self.workspace_id).execute(
                "SELECT status FROM immediate_jobs WHERE id=?", (jid,)
            ).fetchone()
            self.assertEqual(row["status"], "cancelled")
            alive_deadline = time.time() + 3.0
            alive = True
            while time.time() < alive_deadline:
                try:
                    os.kill(gc_pid, 0)
                except ProcessLookupError:
                    alive = False
                    break
                time.sleep(0.05)
            self.assertFalse(alive, "Grandchild process survived cancel_immediate_job")
        finally:
            try:
                os.kill(gc_pid, 9)
            except ProcessLookupError:
                pass

    def test_cancel_claimed_before_spawn_starts_nothing(self):
        """A cancel arriving after a job is claimed but before spawning starts no child process."""
        entered = threading.Event()
        proceed = threading.Event()
        marker = self.root_path / "should_not_exist.txt"

        def _gated_worker(**kwargs):
            entered.set()
            proceed.wait(timeout=3)
            execute_binary(["bash", "-c", f"echo ran > {marker.as_posix()}"], cwd=self.root_path.as_posix(), timeout=5)

        register_callback("contract_test", "gated_spawn", _gated_worker)
        jid = submit_immediate_job("imm_gate_1", "contract_test", "gated_spawn", "{}", workspace_id=self.workspace_id)
        self.assertTrue(entered.wait(timeout=3))
        cancelled = cancel_immediate_job(jid, workspace_id=self.workspace_id)
        proceed.set()
        self.assertTrue(wait_for_jobs(self.workspace_id, job_id=jid, timeout=5.0))
        self.assertFalse(marker.exists(), "Child process must not spawn after job was cancelled")
        self.assertTrue(cancelled)

    def test_cancel_finished_immediate_job_is_noop(self):
        """Guard: cancel_immediate_job on a completed immediate job returns False and leaves status unchanged."""
        conn = get_connection("workers", workspace_id=self.workspace_id)
        now = time.time()
        conn.execute(
            "INSERT OR REPLACE INTO immediate_jobs (id, ext_name, callback_name, status, created_at, updated_at) VALUES (?, ?, ?, 'completed', ?, ?)",
            ("imm_done_1", "contract_test", "plain_task", now, now),
        )
        conn.commit()
        self.assertFalse(cancel_immediate_job("imm_done_1", workspace_id=self.workspace_id))
        row = get_connection("workers", workspace_id=self.workspace_id).execute(
            "SELECT status FROM immediate_jobs WHERE id=?", ("imm_done_1",)
        ).fetchone()
        self.assertEqual(row["status"], "completed")

    def test_sweep_prunes_cancelled_jobs_and_expired_scratch_dirs(self):
        """sweep_ephemeral_artifacts prunes old cancelled immediate jobs and expired scratch directories."""
        conn = get_connection("workers", workspace_id=self.workspace_id)
        old_ts = time.time() - 90000
        conn.execute(
            "INSERT OR REPLACE INTO immediate_jobs (id, ext_name, callback_name, status, created_at, updated_at) VALUES (?, ?, ?, 'cancelled', ?, ?)",
            ("imm_old_cancel", "contract_test", "plain_task", old_ts, old_ts),
        )
        expired_dir = self.root_path / "expired_scratch"
        expired_dir.mkdir()
        (expired_dir / "file.txt").write_text("x", encoding="utf-8")
        conn.execute(
            "INSERT INTO ephemeral_artifacts (id, filepath, module_owner, created_at, expires_at) VALUES (?, ?, ?, ?, ?)",
            ("eph_dir_1", expired_dir.as_posix(), "scratch_owner", old_ts, old_ts + 10),
        )
        conn.commit()
        sweep_ephemeral_artifacts(workspace_id=self.workspace_id)
        row = get_connection("workers", workspace_id=self.workspace_id).execute(
            "SELECT id FROM immediate_jobs WHERE id=?", ("imm_old_cancel",)
        ).fetchone()
        self.assertIsNone(row, "Old cancelled immediate_jobs row must be pruned")
        self.assertFalse(expired_dir.exists(), "Expired scratch directory must be removed")

    def test_running_job_scratch_dir_not_swept(self):
        """A scratch directory whose TTL outlasts the run cap survives sweep_ephemeral_artifacts."""
        src = self.root_path / "src_repo"
        src.mkdir()
        (src / "app.py").write_text("x = 1\n", encoding="utf-8")
        scratch = self.control_dir / "cache" / "active_scratch"
        create_scratch_dir(
            scratch.as_posix(),
            {"src_repo": src.as_posix()},
            ttl_seconds=3600,
            owner="active_run",
            workspace_id=self.workspace_id,
        )
        sweep_ephemeral_artifacts(workspace_id=self.workspace_id)
        self.assertTrue((scratch / "src_repo" / "app.py").is_file())
        remove_scratch_dir(scratch.as_posix(), workspace_id=self.workspace_id)
        self.assertFalse(scratch.exists())

    def test_scratch_copy_exact_exclusions_and_neighbourhood_links(self):
        """create_scratch_dir excludes .ctrl but keeps .ctrl-data, and links sibling entries."""
        parent = self.root_path / "workspace_parent"
        repo = parent / "app_repo"
        sibling = parent / "peer_pkg"
        (repo / ".ctrl").mkdir(parents=True)
        (repo / ".ctrl" / "secret.txt").write_text("no", encoding="utf-8")
        (repo / ".ctrl-data").mkdir(parents=True)
        (repo / ".ctrl-data" / "keep.md").write_text("yes", encoding="utf-8")
        sibling.mkdir(parents=True)
        (sibling / "marker.py").write_text("OK = True\n", encoding="utf-8")

        scratch = self.control_dir / "cache" / "scratch_neigh"
        create_scratch_dir(
            scratch.as_posix(),
            {"app_repo": repo.as_posix()},
            exclude_names=(".ctrl", ".git"),
            link_siblings_of=parent.as_posix(),
            workspace_id=self.workspace_id,
        )
        self.assertFalse((scratch / "app_repo" / ".ctrl").exists())
        self.assertTrue((scratch / "app_repo" / ".ctrl-data" / "keep.md").is_file())
        self.assertTrue((scratch / "peer_pkg" / "marker.py").is_file())
        write_scratch_files(scratch.as_posix(), {"app_repo/new.py": "VAL = 1\n"}, workspace_id=self.workspace_id)
        self.assertEqual((scratch / "app_repo" / "new.py").read_text(encoding="utf-8"), "VAL = 1\n")

    def test_read_file_range_reads_by_byte_offset(self):
        """read_file_range reads incrementally by byte offset inside an active job folder."""
        job_dir = self.control_dir / "cache" / "job_range_1"
        create_scratch_dir(job_dir.as_posix(), {}, owner="log_test", workspace_id=self.workspace_id)
        log_file = job_dir / "sample.log"
        log_file.write_text("alpha\nbeta\ngamma\n", encoding="utf-8")
        chunk1, off1, total1 = read_file_range(log_file.as_posix(), workspace_id=self.workspace_id, offset=0, max_bytes=6)
        chunk2, off2, total2 = read_file_range(log_file.as_posix(), workspace_id=self.workspace_id, offset=off1, max_bytes=64)
        self.assertEqual(chunk1, "alpha\n")
        self.assertEqual(chunk2, "beta\ngamma\n")
        self.assertEqual(off2, total1)
        self.assertEqual(total1, total2)

    def test_read_file_range_handles_split_utf8_boundary_and_invalid_bytes(self):
        """read_file_range handles 2-byte char with max_bytes=1, invalid UTF-8 bytes, and 1-byte step parity."""
        job_dir = self.control_dir / "cache" / "job_utf8_1"
        create_scratch_dir(job_dir.as_posix(), {}, owner="log_test", workspace_id=self.workspace_id)

        single_char = job_dir / "e.log"
        single_char.write_text("é", encoding="utf-8")
        t1, o1, tot1 = read_file_range(single_char.as_posix(), workspace_id=self.workspace_id, offset=0, max_bytes=1)
        self.assertEqual((t1, o1, tot1), ("é", 2, 2))

        bad_file = job_dir / "bad.log"
        bad_file.write_bytes(b"abc\xffdef")
        t_bad, o_bad, tot_bad = read_file_range(bad_file.as_posix(), workspace_id=self.workspace_id, offset=3, max_bytes=1)
        self.assertEqual(t_bad, "\ufffd")
        self.assertEqual(o_bad, 4)
        self.assertEqual(tot_bad, 7)

        mixed = job_dir / "mixed.log"
        raw_bytes = "aé🚀".encode("utf-8") + b"\xffz"
        mixed.write_bytes(raw_bytes)
        parts, pos = [], 0
        while pos < len(raw_bytes):
            chunk, nxt, _ = read_file_range(mixed.as_posix(), workspace_id=self.workspace_id, offset=pos, max_bytes=1)
            self.assertGreater(nxt, pos)
            parts.append(chunk)
            pos = nxt
        self.assertEqual("".join(parts), raw_bytes.decode("utf-8", errors="replace"))

    def test_read_file_range_refuses_outside_and_control_credentials(self):
        """read_file_range refuses paths outside active job folders, including control-dir credentials."""
        auth_dir = self.control_dir / "auth"
        auth_dir.mkdir(parents=True, exist_ok=True)
        tok = auth_dir / "session_token"
        tok.write_text("secret-token", encoding="utf-8")
        with self.assertRaises(PermissionError):
            read_file_range(tok.as_posix(), workspace_id=self.workspace_id, offset=0, max_bytes=64)

    def test_create_and_remove_scratch_dir_refuse_outside_cache(self):
        """Carry-over Item 5: create_scratch_dir and remove_scratch_dir refuse paths outside tenant cache."""
        outside_dir = self.root_path / "precious_user_dir"
        outside_dir.mkdir()
        precious = outside_dir / "keep.txt"
        precious.write_text("do not delete", encoding="utf-8")
        with self.assertRaises(PermissionError):
            create_scratch_dir(outside_dir.as_posix(), {}, workspace_id=self.workspace_id)
        with self.assertRaises(PermissionError):
            remove_scratch_dir(outside_dir.as_posix(), workspace_id=self.workspace_id)
        self.assertTrue(precious.is_file())

    def test_write_scratch_files_refuses_outside_cache(self):
        """Carry-over Item 13: write_scratch_files refuses scratch_root outside tenant cache."""
        outside_dir = self.root_path / "outside_write_target"
        outside_dir.mkdir()
        with self.assertRaises(PermissionError):
            write_scratch_files(outside_dir.as_posix(), {"evil.txt": "bad"}, workspace_id=self.workspace_id)
        self.assertFalse((outside_dir / "evil.txt").exists())

    def test_expired_job_folder_refused_by_open_and_read_range(self):
        """An expired job folder in ephemeral_artifacts is refused by both open_job_output and read_file_range."""
        expired_dir = self.control_dir / "cache" / "expired_job_folder"
        expired_dir.mkdir(parents=True, exist_ok=True)
        log_file = expired_dir / "out.log"
        log_file.write_text("stale", encoding="utf-8")
        conn = get_connection("workers", workspace_id=self.workspace_id)
        old_ts = time.time() - 600
        conn.execute(
            "INSERT INTO ephemeral_artifacts (id, filepath, module_owner, created_at, expires_at) VALUES (?, ?, ?, ?, ?)",
            ("eph_exp_1", expired_dir.as_posix(), "job_owner", old_ts, old_ts + 10),
        )
        conn.commit()
        with self.assertRaises(PermissionError):
            open_job_output(log_file.as_posix(), workspace_id=self.workspace_id)
        with self.assertRaises(PermissionError):
            read_file_range(log_file.as_posix(), workspace_id=self.workspace_id, offset=0, max_bytes=32)

    def test_read_file_range_ctx_uri_confined_and_refuses_escape_or_unmounted(self):
        """Issue #4: read_file_range accepts mounted ctx:// URIs, refuses ../ escape, and refuses unmounted ctx:// volumes."""
        register_driver("ctx", DefaultVFSDriver())
        data_dir = self.control_dir / "data" / "test_runs"
        data_dir.mkdir(parents=True, exist_ok=True)
        (data_dir / "run.log").write_text("pinned log", encoding="utf-8")
        mount_volume(self.workspace_id, "ctx", "test_runs", data_dir.as_posix())
        txt, nxt, tot = read_file_range("ctx://test_runs/run.log", workspace_id=self.workspace_id, offset=0, max_bytes=64)
        self.assertEqual((txt, nxt, tot), ("pinned log", 10, 10))
        with self.assertRaises(PermissionError):
            read_file_range("ctx://test_runs/../../auth/session_token", workspace_id=self.workspace_id)
        with self.assertRaises(PermissionError):
            read_file_range("ctx://unmounted_vol/secret.txt", workspace_id=self.workspace_id)

    def test_read_file_range_missing_file_raises_and_empty_file_reads_empty(self):
        """read_file_range raises FileNotFoundError for a missing file and returns ("", 0, 0) for an empty one."""
        job_dir = self.control_dir / "cache" / "job_range_missing"
        create_scratch_dir(job_dir.as_posix(), {}, owner="log_test", workspace_id=self.workspace_id)
        empty_file = job_dir / "empty.log"
        empty_file.write_text("", encoding="utf-8")
        self.assertEqual(read_file_range(empty_file.as_posix(), workspace_id=self.workspace_id), ("", 0, 0))
        with self.assertRaises(FileNotFoundError):
            read_file_range((job_dir / "absent.log").as_posix(), workspace_id=self.workspace_id)

        register_driver("ctx", DefaultVFSDriver())
        data_dir = self.control_dir / "data" / "test_runs_missing"
        data_dir.mkdir(parents=True, exist_ok=True)
        (data_dir / "empty.log").write_text("", encoding="utf-8")
        mount_volume(self.workspace_id, "ctx", "test_runs_missing", data_dir.as_posix())
        self.assertEqual(read_file_range("ctx://test_runs_missing/empty.log", workspace_id=self.workspace_id), ("", 0, 0))
        with self.assertRaises(FileNotFoundError):
            read_file_range("ctx://test_runs_missing/absent.log", workspace_id=self.workspace_id)
        with self.assertRaises(PermissionError):
            read_file_range("ctx://unmounted_vol/absent.log", workspace_id=self.workspace_id)

    def test_write_scratch_files_uses_active_tenant_when_omitted(self):
        """Issue #26: write_scratch_files defaults workspace_id to active tenant."""
        scratch = self.control_dir / "cache" / "tenant_default_scratch"
        create_scratch_dir(scratch.as_posix(), {}, workspace_id=self.workspace_id)
        with execution_frame(workspace_id=self.workspace_id):
            write_scratch_files(scratch.as_posix(), {"ok.txt": "yes"})
        self.assertEqual((scratch / "ok.txt").read_text(encoding="utf-8"), "yes")

    def test_read_file_range_accepts_mounted_vfs_uri(self):
        """read_file_range accepts a vfs:// URI on a mounted volume."""
        register_driver("vfs", DefaultVFSDriver())
        repo_dir = self.root_path / "mounted_repo"
        repo_dir.mkdir(parents=True, exist_ok=True)
        (repo_dir / "note.txt").write_text("hello mounted vfs", encoding="utf-8")
        mount_volume(self.workspace_id, "vfs", "mounted_repo", repo_dir.as_posix())
        text, next_off, total = read_file_range("vfs://mounted_repo/note.txt", workspace_id=self.workspace_id, offset=0, max_bytes=64)
        self.assertEqual(text, "hello mounted vfs")
        self.assertEqual(next_off, total)

    @unittest.skipUnless(os.name == "posix", "directory symlinks tested on POSIX")
    def test_sweep_unlinks_expired_symlink_dir_without_removing_target(self):
        """sweep_ephemeral_artifacts unlinks an expired symlink to a folder without touching the target folder."""
        real_target = self.root_path / "real_target_dir"
        real_target.mkdir(parents=True, exist_ok=True)
        keep_file = real_target / "keep.txt"
        keep_file.write_text("safe", encoding="utf-8")
        sym_dir = self.control_dir / "cache" / "expired_symlink_dir"
        os.symlink(real_target.as_posix(), sym_dir.as_posix(), target_is_directory=True)
        conn = get_connection("workers", workspace_id=self.workspace_id)
        old_ts = time.time() - 600
        conn.execute(
            "INSERT INTO ephemeral_artifacts (id, filepath, module_owner, created_at, expires_at) VALUES (?, ?, ?, ?, ?)",
            ("eph_sym_1", sym_dir.as_posix(), "sym_owner", old_ts, old_ts + 10),
        )
        conn.commit()
        sweep_ephemeral_artifacts(workspace_id=self.workspace_id)
        self.assertFalse(sym_dir.exists() or sym_dir.is_symlink())
        self.assertTrue(keep_file.is_file(), "Symlink target directory must remain intact")

    def test_remove_scratch_dir_deletes_ephemeral_row(self):
        """remove_scratch_dir deletes both the folder on disk and its ephemeral_artifacts row."""
        scratch = self.control_dir / "cache" / "to_remove_scratch"
        create_scratch_dir(scratch.as_posix(), {}, owner="rem_test", workspace_id=self.workspace_id)
        conn = get_connection("workers", workspace_id=self.workspace_id)
        before = conn.execute("SELECT id FROM ephemeral_artifacts WHERE filepath=?", (scratch.as_posix(),)).fetchone()
        self.assertIsNotNone(before)
        remove_scratch_dir(scratch.as_posix(), workspace_id=self.workspace_id)
        self.assertFalse(scratch.exists())
        after = conn.execute("SELECT id FROM ephemeral_artifacts WHERE filepath=?", (scratch.as_posix(),)).fetchone()
        self.assertIsNone(after, "remove_scratch_dir must delete its ephemeral_artifacts row")


if __name__ == "__main__":
    unittest.main()