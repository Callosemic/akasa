import os
import signal
import sys
import shlex
import shutil
import subprocess
import threading
from pathlib import Path
from akasa.context import get_current_frame, resolve_active_tenant
from akasa.vfs import _resolve_physical_path

_JOB_OUTPUT_OPENER = None
_JOB_PROC_LOCK = threading.Lock()
_JOB_ACTIVE_PROCS = {}
_CANCELLED_JOB_IDS = set()


def set_job_output_opener(opener_fn) -> None:
    """DI Interface: binds the job-owned output file opener without creating a process <-> workers import cycle."""
    global _JOB_OUTPUT_OPENER
    _JOB_OUTPUT_OPENER = opener_fn


class JobCancelledError(RuntimeError):
    """Raised when an immediate job is cancelled before or during child process execution."""


def mark_job_cancelled(job_id: str) -> None:
    """Marks job_id as cancelled and kills any active child process tree registered under it."""
    if not job_id:
        return
    with _JOB_PROC_LOCK:
        _CANCELLED_JOB_IDS.add(job_id)
        procs = list(_JOB_ACTIVE_PROCS.get(job_id, ()))
    for proc in procs:
        _kill_process_tree(proc)


def is_job_cancelled(job_id: str) -> bool:
    if not job_id:
        return False
    with _JOB_PROC_LOCK:
        return job_id in _CANCELLED_JOB_IDS


def clear_job_cancelled(job_id: str) -> None:
    if not job_id:
        return
    with _JOB_PROC_LOCK:
        _CANCELLED_JOB_IDS.discard(job_id)
        _JOB_ACTIVE_PROCS.pop(job_id, None)


def reset() -> None:
    """Clears active job-process tracking and cancelled job IDs for isolated test harnesses."""
    with _JOB_PROC_LOCK:
        _CANCELLED_JOB_IDS.clear()
        _JOB_ACTIVE_PROCS.clear()


def _current_job_id():
    frame = get_current_frame()
    return frame.job_id if frame is not None else None


def execute_binary(cmd, cwd=None, env=None, check=False, capture_output=True, text=True, popen=False, output_path=None, on_spawn=None, **kwargs):
    """
    Universal binary execution wrapper resolving system PATH, venv directories,
    and module CLI fallbacks across systemd, desktop, and isolated environments.
    When output_path is given, stdout and stderr stream directly to that file with no reader thread.
    """
    if kwargs.get("shell"):
        full_cmd = cmd if isinstance(cmd, str) else shlex.join(str(part) for part in cmd)
        if not full_cmd.strip():
            raise ValueError("Command cannot be empty.")
        return _spawn(full_cmd, cwd, env, check, capture_output, text, popen, output_path=output_path, on_spawn=on_spawn, **kwargs)

    cmd_args = [cmd] if isinstance(cmd, str) else list(cmd)
    if not cmd_args:
        raise ValueError("Command list cannot be empty.")

    bin_name = cmd_args[0]
    resolved_bin = shutil.which(bin_name)

    if not resolved_bin:
        py_dir = Path(sys.executable).parent
        ext = '.exe' if os.name == 'nt' else ''
        candidate = py_dir / f"{bin_name}{ext}"
        if candidate.exists():
            resolved_bin = candidate.as_posix()
    if resolved_bin:
        full_cmd = [resolved_bin] + cmd_args[1:]
    else:
        module_name = bin_name.replace('-', '_')
        full_cmd = [sys.executable, '-m', module_name] + cmd_args[1:]
    return _spawn(full_cmd, cwd, env, check, capture_output, text, popen, output_path=output_path, on_spawn=on_spawn, **kwargs)


def _spawn(full_cmd, cwd, env, check, capture_output, text, popen, output_path=None, on_spawn=None, **kwargs):
    """Starts a resolved command with the boot token removed from its environment."""
    jid = _current_job_id()
    if jid and is_job_cancelled(jid):
        raise JobCancelledError(f"Job '{jid}' was cancelled before spawning.")
    child_env = dict(os.environ) if env is None else dict(env)
    child_env.pop("AKASA_BOOT_TOKEN", None)
    if popen:
        if output_path is not None:
            raise ValueError("output_path is not supported with popen=True.")
        if on_spawn is not None:
            raise ValueError("on_spawn is not supported with popen=True.")
        if capture_output:
            kwargs.setdefault("stdout", subprocess.PIPE)
            kwargs.setdefault("stderr", subprocess.PIPE)
        return subprocess.Popen(
            full_cmd,
            cwd=cwd,
            env=child_env,
            text=text,
            **kwargs
        )

    if kwargs.get("timeout") is None and output_path is None and not jid and on_spawn is None:
        return subprocess.run(
            full_cmd,
            cwd=cwd,
            env=child_env,
            check=check,
            capture_output=capture_output,
            text=text,
            **kwargs
        )
    return _run_with_tree_timeout(full_cmd, cwd, child_env, check, capture_output, text, output_path=output_path, on_spawn=on_spawn, **kwargs)


def _kill_process_tree(proc) -> None:
    """Kills a child and everything it started. The child leads its own session (POSIX) or process group (Windows)."""
    if proc.poll() is not None:
        return
    try:
        if os.name == "posix":
            os.killpg(proc.pid, signal.SIGKILL)
        else:
            subprocess.run(["taskkill", "/F", "/T", "/PID", str(proc.pid)], capture_output=True)
    except (ProcessLookupError, PermissionError, OSError):
        pass
    try:
        proc.kill()
    except OSError:
        pass


def _run_with_tree_timeout(full_cmd, cwd, env, check, capture_output, text, timeout=None, input=None, output_path=None, on_spawn=None, **kwargs):
    """
    subprocess.run() semantics, except that a timeout or job cancellation kills the whole process tree.
    When output_path is given, stdout and stderr write directly to that file with no reader thread.
    """
    out_handle = None
    if output_path is not None:
        if _JOB_OUTPUT_OPENER is None:
            raise PermissionError("No job output opener is registered.")
        out_handle = _JOB_OUTPUT_OPENER(str(output_path), workspace_id=resolve_active_tenant())
        kwargs["stdout"] = out_handle
        kwargs["stderr"] = subprocess.STDOUT
    elif capture_output:
        kwargs.setdefault("stdout", subprocess.PIPE)
        kwargs.setdefault("stderr", subprocess.PIPE)
    if input is not None:
        kwargs["stdin"] = subprocess.PIPE
    if os.name == "posix":
        if "preexec_fn" not in kwargs:
            kwargs.setdefault("start_new_session", True)
    else:
        kwargs.setdefault("creationflags", getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0))

    jid = _current_job_id()
    try:
        with _JOB_PROC_LOCK:
            if jid and jid in _CANCELLED_JOB_IDS:
                raise JobCancelledError(f"Job '{jid}' was cancelled before spawning.")
            proc = subprocess.Popen(full_cmd, cwd=cwd, env=env, text=text, **kwargs)
            if jid:
                _JOB_ACTIVE_PROCS.setdefault(jid, []).append(proc)
        if on_spawn is not None:
            try:
                on_spawn(proc.pid)
            except BaseException:
                _kill_process_tree(proc)
                if jid:
                    with _JOB_PROC_LOCK:
                        active = _JOB_ACTIVE_PROCS.get(jid)
                        if active and proc in active:
                            active.remove(proc)
                raise
        try:
            with proc:
                try:
                    stdout, stderr = proc.communicate(input, timeout=timeout)
                except subprocess.TimeoutExpired as exc:
                    _kill_process_tree(proc)
                    try:
                        stdout, stderr = proc.communicate(timeout=5)
                    except subprocess.TimeoutExpired:
                        stdout, stderr = exc.output, exc.stderr
                    raise subprocess.TimeoutExpired(proc.args, timeout, output=stdout, stderr=stderr) from None
                except BaseException:
                    _kill_process_tree(proc)
                    raise
                retcode = proc.poll()
        finally:
            if jid:
                with _JOB_PROC_LOCK:
                    active = _JOB_ACTIVE_PROCS.get(jid)
                    if active and proc in active:
                        active.remove(proc)
    finally:
        if out_handle is not None:
            out_handle.close()

    if jid and is_job_cancelled(jid):
        raise JobCancelledError(f"Job '{jid}' was cancelled.")
    if check and retcode:
        raise subprocess.CalledProcessError(retcode, proc.args, output=stdout, stderr=stderr)
    return subprocess.CompletedProcess(proc.args, retcode, stdout, stderr)


class ProcessManager:
    def __init__(self, workspace_id):
        self.workspace_id = workspace_id

    def _resolve_cwd(self, volume, kwargs):
        cwd = kwargs.pop('cwd', None)
        if cwd is not None:
            return str(cwd)
        if volume:
            volume_str = str(volume)
            if os.path.isabs(volume_str) or Path(volume_str).is_absolute():
                return volume_str
            resolved = _resolve_physical_path(f"vfs://{volume_str}", self.workspace_id)
            if resolved:
                return resolved
            if os.path.exists(volume_str):
                return volume_str
            raise ValueError(f"Cannot execute process: Volume '{volume}' is not mounted.")
        return None

    def run(self, cmd, volume: str = None, **kwargs):
        """Safely executes a subprocess within the sandboxed boundary of a mounted volume."""
        cwd = self._resolve_cwd(volume, kwargs)
        
        # Centralized Kernel Guardrails
        kwargs.setdefault('capture_output', True)
        kwargs.setdefault('text', True)
        kwargs.setdefault('timeout', 60) # Global circuit breaker; on expiry the whole process tree is killed
        return execute_binary(cmd, cwd=cwd, **kwargs)

    def popen(self, cmd, volume: str = None, **kwargs):
        """Safely spawns a detached or streaming subprocess within the sandboxed boundary."""
        cwd = self._resolve_cwd(volume, kwargs)
        return execute_binary(cmd, cwd=cwd, popen=True, **kwargs)