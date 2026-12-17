"""#142: machines can't write where git reads commands from.

git status, ls-files and check-ignore run the command a repository's config names in core.fsmonitor, and a config
can name commands in many other settings. A machine that could write a repository's .git/ (or a .git file pointing
git at a folder of its own, or the user's git config) could make the host run a command. Every VFS save, move,
delete and bulk write passes the configuration gate, which treats these paths as configuration: people and the
system may write them, machines may not.
"""
import os

from akasa.context import execution_frame
from akasa.state import config_write_permission_for, require_config_write_permission
from akasa.vfs import authorize_vfs_write, execute_vfs_bulk, execute_vfs_delete, execute_vfs_move, execute_vfs_save

from tests.unit.authority_support import MACHINE_ORIGINS, AuthoritySandbox


class TestGitPathsAreConfiguration(AuthoritySandbox):
    """Git paths are configuration: no machine writes them through any VFS path; people and the system can."""

    def setUp(self):
        super().setUp()
        (self.repo_dir / ".git" / "hooks").mkdir(parents=True)
        (self.repo_dir / ".git" / "config").write_text("[core]\n", encoding="utf-8")
        (self.repo_dir / "notes.txt").write_text("hello\n", encoding="utf-8")

    def test_git_paths_need_the_configuration_permission(self):
        repo = self.repo_dir
        for path in (
            repo / ".git" / "config",
            repo / ".git" / "hooks" / "pre-commit",
            repo / ".git",
            repo / ".GIT" / "config",
            repo / "sub" / ".git",                 # a .git file: "gitdir: <a folder of the writer's own>"
            repo / "sub" / ".git" / "config",
            self.home_dir / ".gitconfig",
            self.home_dir / ".config" / "git" / "config",
            self.home_dir / ".config" / "git" / "attributes",
            repo / ".git." / "config",             # Windows opens .git for these spellings
            repo / ".git " / "config",
            repo / "GIT~1" / "config",
            repo / "GIT~2" / "config",              # the short name when .github took GIT~1
            repo / ".git::$INDEX_ALLOCATION" / "config",
            repo / ".g\u200cit" / "config",          # HFS+ ignores the zero-width non-joiner
            # The same spellings of the user's git config (Gemini's close, 12-16):
            self.home_dir / ".gitconfig.",
            self.home_dir / ".gitconfig ",
            self.home_dir / ".gitconfig::$DATA",
            self.home_dir / ".g\u200citconfig",
            self.home_dir / ".config." / "git" / "config",
            self.home_dir / ".config" / "git." / "config",
            self.home_dir / ".config" / "g\u200cit" / "config",
        ):
            with self.subTest(path=path):
                self.assertEqual(config_write_permission_for(path.as_posix()), "write_configuration")

    def test_ordinary_paths_and_look_alikes_do_not(self):
        repo = self.repo_dir
        for path in (repo / "notes.txt", repo / ".github" / "workflows" / "ci.yml", repo / ".gitignore",
                     repo / ".gitattributes", repo / "docs" / "git" / "config", repo / "my.git" / "x",
                     repo / "notes.gitconfig", repo / ".config" / "app" / "config", repo / "git~x" / "y",
                     repo / ".gitkeep"):
            with self.subTest(path=path):
                self.assertIsNone(config_write_permission_for(path.as_posix()))

    def test_the_xdg_git_folder_is_configuration(self):
        xdg = self.root_path / "xdg"
        saved = os.environ.get("XDG_CONFIG_HOME")
        os.environ["XDG_CONFIG_HOME"] = xdg.as_posix()
        try:
            self.assertEqual(config_write_permission_for((xdg / "git" / "config").as_posix()), "write_configuration")
            self.assertEqual(config_write_permission_for((xdg / "git").as_posix()), "write_configuration")
            self.assertIsNone(config_write_permission_for((xdg / "gitx" / "config").as_posix()))
            # git resolves a relative value against the folder it runs in (Opus, 12-16), so <anywhere>/<rel>/git counts.
            os.environ["XDG_CONFIG_HOME"] = "relative-xdg"
            for base in (self.repo_dir, self.repo_dir / "sub", self.home_dir):
                with self.subTest(base=base):
                    self.assertEqual(config_write_permission_for((base / "relative-xdg" / "git" / "config").as_posix()), "write_configuration")
            self.assertIsNone(config_write_permission_for((self.repo_dir / "relative-xdg" / "gitx" / "config").as_posix()))
            self.assertIsNone(config_write_permission_for((self.repo_dir / "git" / "config").as_posix()))
        finally:
            if saved is None:
                os.environ.pop("XDG_CONFIG_HOME", None)
            else:
                os.environ["XDG_CONFIG_HOME"] = saved

    def test_a_link_into_git_is_judged_by_its_target(self):
        link = self.repo_dir / "harmless.txt"
        try:
            os.symlink(self.repo_dir / ".git" / "config", link)
        except (OSError, NotImplementedError):
            self.skipTest("symlinks unavailable")
        self.assertEqual(config_write_permission_for(link.as_posix()), "write_configuration")

    def test_machines_cannot_write_git_paths_through_the_vfs(self):
        attempts = {
            "save config": lambda: execute_vfs_save(self.workspace_id, "vfs://alpha/.git/config", "[core]\n\tfsmonitor = touch /tmp/x\n"),
            "save hook": lambda: execute_vfs_save(self.workspace_id, "vfs://alpha/.git/hooks/post-checkout", "#!/bin/sh\n"),
            "save .git file": lambda: execute_vfs_save(self.workspace_id, "vfs://alpha/sub/.git", "gitdir: ../evil\n"),
            "save over delete_source": lambda: execute_vfs_save(self.workspace_id, "vfs://alpha/notes2.txt", "x",
                                                                {"delete_source": "vfs://alpha/.git/config"}),
            "move in": lambda: execute_vfs_move(self.workspace_id, "vfs://alpha/notes.txt", "vfs://alpha/.git/config"),
            "move out": lambda: execute_vfs_move(self.workspace_id, "vfs://alpha/.git/config", "vfs://alpha/notes3.txt"),
            "delete": lambda: execute_vfs_delete(self.workspace_id, "vfs://alpha/.git/config"),
            "bulk": lambda: execute_vfs_bulk(self.workspace_id, [{"action": "save", "filepath": "vfs://alpha/ok.txt", "content": "x"},
                                                                 {"action": "save", "filepath": "vfs://alpha/.git/config", "content": "x"}]),
        }
        before = (self.repo_dir / ".git" / "config").read_bytes()
        allowed = []
        for origin in (*MACHINE_ORIGINS, None):
            for label, attempt in attempts.items():
                try:
                    if origin:
                        with execution_frame(workspace_id=self.workspace_id, origin=origin):
                            answer = attempt()
                    else:
                        answer = attempt()
                except PermissionError:
                    continue
                body = answer[0] if isinstance(answer, tuple) else answer
                if not (isinstance(body, dict) and body.get("status") == "error"):  # 'public' is refused with an answer
                    allowed.append(f"{origin or 'no frame'}: {label}")
        self.flush()
        self.assertEqual(allowed, [], "Machines (and calls with no origin) must not write a repository's git folder.")
        self.assertEqual((self.repo_dir / ".git" / "config").read_bytes(), before)
        self.assertFalse((self.repo_dir / "sub" / ".git").exists())
        self.assertFalse((self.repo_dir / "ok.txt").exists(), "a refused bulk write leaves nothing behind")

    def test_a_write_outside_the_vfs_can_ask_the_same_gate(self):
        target = (self.repo_dir / ".git" / "config").as_posix()
        for origin in MACHINE_ORIGINS:
            with self.subTest(origin=origin), execution_frame(workspace_id=self.workspace_id, origin=origin):
                with self.assertRaises(PermissionError):
                    authorize_vfs_write((self.repo_dir / "notes.txt").as_posix(), target)
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            authorize_vfs_write(target)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            authorize_vfs_write((self.repo_dir / "notes.txt").as_posix())

    def test_people_and_the_system_still_can(self):
        for origin in ("ui", "cli", "system"):
            with self.subTest(origin=origin), execution_frame(workspace_id=self.workspace_id, origin=origin):
                require_config_write_permission((self.repo_dir / ".git" / "config").as_posix())
                execute_vfs_save(self.workspace_id, "vfs://alpha/.git/description", f"by {origin}\n")
                self.flush()
                self.assertEqual((self.repo_dir / ".git" / "description").read_text(encoding="utf-8"), f"by {origin}\n")
