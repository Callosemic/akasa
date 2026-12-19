"""#145: machines can't read what git keeps.

A repository's .git/ holds its config (remote URLs can carry a token), its history and its hooks, and the user's git
config can hold credentials helpers and more. A machine-origin VFS read (an agent, an MCP client, a routine) could
fetch any of it, and whatever an agent reads can reach a model provider. Every VFS read passes a read gate that treats
the paths the #142 write gate calls git configuration as needing 'read_git': people and the system may read them,
machines may not. A host reading a file outside the VFS (a binary download) asks the same gate (authorize_vfs_read).
"""
import ast
import os
import textwrap
from pathlib import Path

from akasa.context import execution_frame
from akasa.state import config_read_permission_for, config_write_permission_for, require_config_read_permission
from akasa.vfs import VFSTransaction, authorize_vfs_read, execute_vfs_save
from tests.fitness.core import FitnessState
from tests.fitness.rules_python import _check_read_gate

from tests.unit.authority_support import MACHINE_ORIGINS, AuthoritySandbox


class TestGitPathsNeedTheReadPermission(AuthoritySandbox):
    """No machine reads git's files through the VFS; people and the system can; other files read as before."""

    def setUp(self):
        super().setUp()
        (self.repo_dir / ".git" / "hooks").mkdir(parents=True)
        (self.repo_dir / ".git" / "config").write_text("[remote \"origin\"]\n\turl = https://token@example.com/r.git\n", encoding="utf-8")
        (self.repo_dir / "sub").mkdir()
        (self.repo_dir / "sub" / ".git").write_text("gitdir: ../.git\n", encoding="utf-8")
        (self.repo_dir / "notes.txt").write_text("hello\n", encoding="utf-8")
        (self.repo_dir / ".gitignore").write_text("*.pyc\n", encoding="utf-8")

    def read(self, uri):
        with VFSTransaction(self.workspace_id) as vfs:
            return vfs.read(uri)

    def test_git_paths_need_read_git(self):
        repo = self.repo_dir
        for path in (repo / ".git" / "config", repo / ".git" / "HEAD", repo / ".GIT" / "config", repo / "sub" / ".git",
                     repo / ".git." / "config", repo / "GIT~1" / "config", repo / ".g\u200cit" / "config",
                     self.home_dir / ".gitconfig", self.home_dir / ".config" / "git" / "config"):
            with self.subTest(path=path):
                self.assertEqual(config_read_permission_for(path.as_posix()), "read_git")
        for path in (repo / "notes.txt", repo / ".gitignore", repo / ".gitattributes", repo / ".github" / "workflows" / "ci.yml",
                     repo / "docs" / "git" / "config"):
            with self.subTest(path=path):
                self.assertIsNone(config_read_permission_for(path.as_posix()))

    def test_machines_cannot_read_git_paths_through_the_vfs(self):
        leaked = []
        for origin in (*MACHINE_ORIGINS, None):
            for uri in ("vfs://alpha/.git/config", "vfs://alpha/sub/.git", "vfs://alpha/.GIT/config"):
                try:
                    if origin:
                        with execution_frame(workspace_id=self.workspace_id, origin=origin):
                            text = self.read(uri)
                    else:
                        text = self.read(uri)
                except PermissionError:
                    continue
                if text is not None:
                    leaked.append(f"{origin or 'no frame'}: {uri}")
        self.assertEqual(leaked, [], "Machines (and calls with no origin) must not read a repository's git folder.")

    def test_a_cached_read_by_a_person_is_not_served_to_a_machine(self):
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            self.assertIn("token@", self.read("vfs://alpha/.git/config"))
        with execution_frame(workspace_id=self.workspace_id, origin="agent"), self.assertRaises(PermissionError):
            self.read("vfs://alpha/.git/config")
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"), self.assertRaises(PermissionError):
            with VFSTransaction(self.workspace_id) as vfs:
                vfs.read_with_revision("vfs://alpha/.git/config")

    def test_the_gate_comes_before_the_transactions_buffer(self):
        with VFSTransaction(self.workspace_id) as vfs:  # a person buffers the write (since 0.16 the gate runs as it is buffered)
            with execution_frame(workspace_id=self.workspace_id, origin="ui"):
                vfs.save("vfs://alpha/.git/config", "buffered\n")
            with execution_frame(workspace_id=self.workspace_id, origin="agent"), self.assertRaises(PermissionError):
                vfs.read("vfs://alpha/.git/config")  # a machine can't read it out of the buffer
            vfs._buffer = []

    def test_the_gate_judges_a_link_by_its_target(self):
        link = self.repo_dir / "plain.txt"
        try:
            os.symlink(self.repo_dir / ".git" / "config", link)
        except (OSError, NotImplementedError):
            self.skipTest("symlinks unavailable")
        self.assertEqual(config_read_permission_for(link.as_posix()), "read_git")
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"), self.assertRaises(PermissionError):
            authorize_vfs_read(link.as_posix())

    def test_a_link_into_git_is_judged_by_its_target(self):
        link = self.repo_dir / "harmless.txt"
        try:
            os.symlink(self.repo_dir / ".git" / "config", link)
        except (OSError, NotImplementedError):
            self.skipTest("symlinks unavailable")
        with execution_frame(workspace_id=self.workspace_id, origin="agent"), self.assertRaises(PermissionError):
            self.read("vfs://alpha/harmless.txt")

    def test_machines_still_read_ordinary_files(self):
        for origin in MACHINE_ORIGINS:
            with self.subTest(origin=origin), execution_frame(workspace_id=self.workspace_id, origin=origin):
                self.assertEqual(self.read("vfs://alpha/notes.txt"), "hello\n")
                self.assertEqual(self.read("vfs://alpha/.gitignore"), "*.pyc\n")

    def test_people_and_the_system_still_can(self):
        for origin in ("ui", "cli", "system"):
            with self.subTest(origin=origin), execution_frame(workspace_id=self.workspace_id, origin=origin):
                require_config_read_permission((self.repo_dir / ".git" / "config").as_posix())
                self.assertIn("token@", self.read("vfs://alpha/.git/config"))

    def test_a_read_outside_the_vfs_can_ask_the_same_gate(self):
        target = (self.repo_dir / ".git" / "config").as_posix()
        for origin in MACHINE_ORIGINS:
            with self.subTest(origin=origin), execution_frame(workspace_id=self.workspace_id, origin=origin):
                with self.assertRaises(PermissionError):
                    authorize_vfs_read((self.repo_dir / "notes.txt").as_posix(), target)
        with execution_frame(workspace_id=self.workspace_id, origin="ui"):
            authorize_vfs_read(target)
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            authorize_vfs_read((self.repo_dir / "notes.txt").as_posix())

    def test_an_absolute_read_of_a_git_path_is_refused(self):
        """The gate holds for reads by physical path (is_absolute_artifact=True), not only vfs:// URIs (Opus, check 1)."""
        target = (self.repo_dir / ".git" / "config").as_posix()
        for origin in ("agent", "mcp"):
            with self.subTest(origin=origin), execution_frame(workspace_id=self.workspace_id, origin=origin):
                with self.assertRaises(PermissionError), VFSTransaction(self.workspace_id) as vfs:
                    vfs.read(target, is_absolute_artifact=True)



class TestWhatCountsAsGits(AuthoritySandbox):
    """git's credential store counts (Fable, check 1); a folder doesn't become git's by its contents, so a machine
    can't lock machines out of a repository by writing HEAD, objects/ and refs/ into it, and a bare repository's
    worktree stays readable (Fable, check 1, on a structural test this fix tried and dropped)."""

    def test_the_credential_store_needs_read_git(self):
        for path in (self.repo_dir / ".git-credentials", self.home_dir / ".git-credentials",
                     self.repo_dir / ".git-credentials.", self.home_dir / ".config" / "git" / "credentials"):
            with self.subTest(path=path):
                self.assertEqual(config_read_permission_for(path.as_posix()), "read_git")
                self.assertEqual(config_write_permission_for(path.as_posix()), "write_configuration")
        self.assertIsNone(config_read_permission_for((self.repo_dir / "docs" / "git-credentials.md").as_posix()))

    def test_a_planted_repository_layout_locks_nobody_out(self):
        (self.repo_dir / "notes.txt").write_text("hello\n", encoding="utf-8")
        with execution_frame(workspace_id=self.workspace_id, origin="mcp"):
            for rel, content in (("HEAD", "ref: refs/heads/main\n"), ("objects/a.txt", "x"), ("refs/a.txt", "x")):
                execute_vfs_save(self.workspace_id, f"vfs://alpha/{rel}", content)
        self.flush()
        for origin in ("agent", "mcp", "routine"):
            with self.subTest(origin=origin), execution_frame(workspace_id=self.workspace_id, origin=origin):
                with VFSTransaction(self.workspace_id) as vfs:
                    self.assertEqual(vfs.read("vfs://alpha/notes.txt"), "hello\n")
                self.assertIsNone(config_write_permission_for((self.repo_dir / "notes.txt").as_posix()))

    def test_a_worktree_inside_a_bare_repository_stays_readable(self):
        bare = self.repo_dir / "project"
        for folder in ("objects", "refs/heads", "worktrees/main"):
            (bare / folder).mkdir(parents=True)
        (bare / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
        (bare / "main").mkdir()
        (bare / "main" / ".git").write_text("gitdir: ../worktrees/main\n", encoding="utf-8")
        (bare / "main" / "README.md").write_text("# project\n", encoding="utf-8")
        with execution_frame(workspace_id=self.workspace_id, origin="agent"), VFSTransaction(self.workspace_id) as vfs:
            self.assertEqual(vfs.read("vfs://alpha/project/main/README.md"), "# project\n")

class TestReadGateRule(AuthoritySandbox):
    """READ_GATE_MANDATE flags a kernel read through the view outside the allowed functions, by name, alias or
    attribute (Opus, check 1: an aliased import slipped past)."""

    def violations(self, source, filename="vfs.py"):
        before = FitnessState.violations_found
        _check_read_gate(ast.parse(textwrap.dedent(source)), Path("akasa") / filename)
        found = FitnessState.violations_found - before
        FitnessState.violations_found = before
        return found

    def test_it_flags_each_spelling(self):
        self.assertEqual(self.violations("def f(p):\n    return read_cached_physical_text(p)\n"), 1)
        self.assertEqual(self.violations("from akasa.vfs_view import read_cached_physical_text as _r\ndef f(p):\n    return _r(p)\n"), 1)
        self.assertEqual(self.violations("import akasa.vfs_view as vv\ndef f(p):\n    return vv.read_cached_physical_text(p)\n"), 1)
        self.assertEqual(self.violations("def f(p):\n    r = read_cached_physical_text\n    return r(p)\n"), 1)
        self.assertEqual(self.violations("_r = read_cached_physical_text\ndef f(p):\n    return _r(p)\n"), 1)  # Opus, check 2
        self.assertEqual(self.violations("class C:\n    reader = read_cached_physical_text\n"), 1)
        self.assertEqual(self.violations("class Other:\n    def read_with_revision(self, p):\n        return read_cached_physical_text(p)\n"), 1)

    def test_it_allows_the_gated_read_and_the_control_directory_loaders(self):
        self.assertEqual(self.violations("class VFSTransaction:\n    def read_with_revision(self, p):\n        return read_cached_physical_text(p)\n"), 0)
        self.assertEqual(self.violations("def load_json_config(p):\n    return read_cached_physical_text(p)\n", "state.py"), 0)
