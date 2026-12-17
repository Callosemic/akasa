import os
import sys
import ast
from pathlib import Path
from .core import (
    PROJECT_ROOT,
    KERNEL_DIR,
    VFS_WRITE_WHITELIST,
    SQLITE_WHITELIST,
    FLASK_TRANSPORT_WHITELIST,
    KERNEL_RING_MAP,
    report_violation,
    collect_unique_files,
)
# Client-identity forwarding headers (HTTP and WSGI spellings). Only akasa/auth/peer.py may read them,
# so every trust decision about where a request came from flows through classify_peer().
FORWARDED_CLIENT_HEADERS = frozenset({
    "x-forwarded-for", "x-real-ip", "forwarded",
    "http_x_forwarded_for", "http_x_real_ip", "http_forwarded",
})


def _is_credential_store(filepath) -> bool:
    fp = Path(filepath)
    return fp.name == "credentials.py" and fp.parent.name == "auth"


def _check_credentials_import(filepath, lineno, module_name, level=0) -> None:
    """CREDENTIALS_STDLIB_ONLY: the recovery server loads akasa/auth/credentials.py by path, so it may import only the standard library."""
    top = (module_name or "").split(".")[0]
    if level or top not in sys.stdlib_module_names:
        shown = ("." * level) + (module_name or "")
        report_violation(
            "CREDENTIALS_STDLIB_ONLY",
            filepath,
            lineno,
            f"akasa/auth/credentials.py imports '{shown}'. It must stay standard-library only so the lifeboat can load it when the rest of akasa cannot."
        )


def _is_peer_classifier(filepath) -> bool:
    fp = Path(filepath)
    return fp.name == "peer.py" and fp.parent.name == "auth"


def _resolve_module_key(filepath: Path) -> str:
    try:
        rel = filepath.resolve().relative_to(KERNEL_DIR.resolve())
        parts = rel.parts
        if len(parts) > 1:
            return parts[0]
    except ValueError:
        pass
    return filepath.stem


class KernelFitnessVisitor(ast.NodeVisitor):
    """AST visitor that checks one kernel module against the Tier 1 substrate rules."""

    def __init__(self, filepath, filename, is_test=False):
        self.filepath = filepath
        self.filename = filename
        resolved_fp = Path(filepath).resolve()
        self.is_test = is_test or "tests" in resolved_fp.parts or filename.startswith("test_")
        self.in_kernel_dir = KERNEL_DIR.resolve() in resolved_fp.parents
        self.module_key = _resolve_module_key(resolved_fp) if not self.is_test else ""
        self.my_ring = KERNEL_RING_MAP.get(self.module_key, 4)
        self.top_level_imports = set()
    def visit_Module(self, node):
        if (
            not self.is_test
            and self.in_kernel_dir
            and self.module_key
            and self.module_key != "__init__"
            and self.module_key not in KERNEL_RING_MAP
        ):
            report_violation(
                "UNREGISTERED_KERNEL_RING_MODULE",
                self.filepath,
                1,
                f"Kernel module '{self.module_key}' is not registered in KERNEL_RING_MAP in tests/fitness/core.py."
            )
        top_level_funcs = set()
        for stmt in node.body:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if stmt.name in top_level_funcs:
                    report_violation(
                        "DUPLICATE_TOP_LEVEL_DEFINITION",
                        self.filepath,
                        stmt.lineno,
                        f"Duplicate top-level function '{stmt.name}' detected in '{self.filename}'."
                    )
                top_level_funcs.add(stmt.name)
            elif isinstance(stmt, ast.Import):
                for alias in stmt.names:
                    self.top_level_imports.add(alias.asname or alias.name)
            elif isinstance(stmt, ast.ImportFrom):
                module = stmt.module or ""
                for alias in stmt.names:
                    self.top_level_imports.add(f"{module}.{alias.name}" if module else alias.name)
                    self.top_level_imports.add(alias.asname or alias.name)
        self.generic_visit(node)
    def visit_FunctionDef(self, node):
        for child in ast.walk(node):
            if isinstance(child, (ast.Import, ast.ImportFrom)):
                if not self.is_test:
                    report_violation(
                        "STRICT_TOP_LEVEL_IMPORTS_MANDATE",
                        self.filepath,
                        child.lineno,
                        f"Inline import detected inside '{node.name}'. The Akasa Ring DAG prohibits inline imports in kernel modules; hoist all imports to the top of the file."
                    )
                elif isinstance(child, ast.Import):
                    for alias in child.names:
                        name = alias.asname or alias.name
                        if name in self.top_level_imports or alias.name in self.top_level_imports:
                            report_violation("REDUNDANT_INLINE_IMPORT", self.filepath, child.lineno, f"Redundant inline import '{alias.name}' inside '{node.name}' (already imported at module level).")
                        elif not (alias.asname and alias.asname.startswith('_')):
                            report_violation("UNALIASED_INLINE_IMPORT", self.filepath, child.lineno, f"Inline import '{alias.name}' inside '{node.name}' must be placed at the module top-level or aliased with a leading underscore.")
                elif isinstance(child, ast.ImportFrom):
                    module = child.module or ""
                    for alias in child.names:
                        full_name = f"{module}.{alias.name}" if module else alias.name
                        name = alias.asname or alias.name
                        if full_name in self.top_level_imports or name in self.top_level_imports:
                            report_violation("REDUNDANT_INLINE_IMPORT", self.filepath, child.lineno, f"Redundant inline import 'from {module} import {alias.name}' inside '{node.name}' (already imported at module level).")
                        elif not (alias.asname and alias.asname.startswith('_')):
                            report_violation("UNALIASED_INLINE_IMPORT", self.filepath, child.lineno, f"Inline import 'from {module} import {alias.name}' inside '{node.name}' must be placed at the module top-level or aliased with a leading underscore.")
        self.generic_visit(node)

    def visit_Import(self, node):
        for alias in node.names:
            if _is_credential_store(self.filepath):
                _check_credentials_import(self.filepath, node.lineno, alias.name)
            if alias.name.startswith('insetu'):
                report_violation(
                    "ZERO_DOMAIN_LEAKAGE",
                    self.filepath,
                    node.lineno,
                    f"Tier 1 kernel cannot import from host application '{alias.name}'."
                )
            if not self.is_test and (alias.name == 'kiemma' or alias.name.startswith('kiemma.')):
                report_violation(
                    "KIEMMA_IMPORT_ISOLATION",
                    self.filepath,
                    node.lineno,
                    f"Production code in akasa must never import test kit '{alias.name}'."
                )
            if self.filename not in SQLITE_WHITELIST and alias.name == 'sqlite3':
                report_violation(
                    "THREAD_LOCAL_POOLING_MANDATE",
                    self.filepath,
                    node.lineno,
                    "Direct sqlite3 import banned outside db.py. Use get_connection()."
                )
            if not self.is_test:
                if alias.name == 'flask' or alias.name.startswith('flask.'):
                    if self.my_ring < 4 and self.filename not in FLASK_TRANSPORT_WHITELIST:
                        report_violation(
                            "KERNEL_TRANSPORT_ISOLATION",
                            self.filepath,
                            node.lineno,
                            f"Ring {self.my_ring} module '{self.module_key}' cannot import from transport framework '{alias.name}'."
                        )
                if alias.name.startswith('akasa.'):
                    target_mod = alias.name.split('.')[1]
                    target_ring = KERNEL_RING_MAP.get(target_mod)
                    if target_ring is not None and target_ring > self.my_ring:
                        report_violation(
                            "KERNEL_RING_DAG_MANDATE",
                            self.filepath,
                            node.lineno,
                            f"Ring {self.my_ring} module '{self.module_key}' cannot import upward from Ring {target_ring} module 'akasa.{target_mod}'."
                        )
        self.generic_visit(node)
    def visit_ImportFrom(self, node):
        if _is_credential_store(self.filepath):
            _check_credentials_import(self.filepath, node.lineno, node.module, node.level)
        if node.module and node.module.startswith('insetu'):
            report_violation(
                "ZERO_DOMAIN_LEAKAGE",
                self.filepath,
                node.lineno,
                f"Tier 1 kernel cannot import from host application '{node.module}'."
            )
        if not self.is_test and node.module and (node.module == 'kiemma' or node.module.startswith('kiemma.')):
            report_violation(
                "KIEMMA_IMPORT_ISOLATION",
                self.filepath,
                node.lineno,
                f"Production code in akasa must never import test kit '{node.module}'."
            )
        if not self.is_test and node.module:
            if node.module == 'flask' or node.module.startswith('flask.'):
                if self.my_ring < 4 and self.filename not in FLASK_TRANSPORT_WHITELIST:
                    report_violation(
                        "KERNEL_TRANSPORT_ISOLATION",
                        self.filepath,
                        node.lineno,
                        f"Ring {self.my_ring} module '{self.module_key}' cannot import from transport framework '{node.module}'."
                    )
            if node.module.startswith('akasa.'):
                target_mod = node.module.split('.')[1]
                target_ring = KERNEL_RING_MAP.get(target_mod)
                if target_ring is not None and target_ring > self.my_ring:
                    report_violation(
                        "KERNEL_RING_DAG_MANDATE",
                        self.filepath,
                        node.lineno,
                        f"Ring {self.my_ring} module '{self.module_key}' cannot import upward from Ring {target_ring} module 'akasa.{target_mod}'."
                    )
        self.generic_visit(node)
    def visit_Constant(self, node):
        if isinstance(node.value, str):
            val = node.value.lower()
            if not self.is_test and val.strip() in FORWARDED_CLIENT_HEADERS and not _is_peer_classifier(self.filepath):
                report_violation(
                    "FORWARDED_HEADER_MEMBRANE",
                    self.filepath,
                    node.lineno,
                    f"Forwarding header '{node.value}' read outside akasa/auth/peer.py. Use classify_peer() so proxy trust stays fail-closed and rightmost-hop."
                )
            if ".insetu" in val or "insetu_" in val:
                report_violation(
                    "DYNAMIC_SPATIAL_PHYSICS", 
                    self.filepath, 
                    node.lineno, 
                    f"Hardcoded host token '{node.value}' detected. Use AKASA_CONTROL_DIR environments."
                )
            # Substrate Purity Check: Detect domain-specific leakage
            banned_domain_tokens = [
                "tailscale", ".ts.net", "_get_base_step_and_diffs", "resolve_macro_includes",
                "request_manifest", "request_vfs_manifest", "request_manifest_chunks",
                "save_manifest", "insetu", "yomama"
            ]
            for token in banned_domain_tokens:
                if token in val:
                    report_violation(
                        "SUBSTRATE_PURITY_VIOLATION",
                        self.filepath,
                        node.lineno,
                        f"Domain-specific token '{node.value}' detected in Tier 1 kernel."
                    )

            if self.filename != "utils.py" and ("_mutated_config_cache" in val or "_mutated_config_mtime" in val):
                report_violation(
                    "DEPRECATED_CACHE_MUTATION",
                    self.filepath,
                    node.lineno,
                    "Direct config cache dictionary mutation is deprecated. Emit 'config_mutated' event instead."
                )
        self.generic_visit(node)

    def visit_Assign(self, node):
        # Physics Signature Guard: Enforce 2-tuple unpacking for get_workspace_physics
        if isinstance(node.value, ast.Call):
            func_name = None
            if isinstance(node.value.func, ast.Name):
                func_name = node.value.func.id
            elif isinstance(node.value.func, ast.Attribute):
                func_name = node.value.func.attr

            if func_name == 'get_workspace_physics':
                if len(node.targets) == 1 and isinstance(node.targets[0], (ast.Tuple, ast.List)):
                    target_len = len(node.targets[0].elts)
                    if target_len != 2:
                        report_violation(
                            "PHYSICS_SIGNATURE_MISMATCH",
                            self.filepath,
                            node.lineno,
                            f"get_workspace_physics() must be unpacked into exactly 2 targets (got {target_len})."
                        )
        self.generic_visit(node)
    def visit_Call(self, node):
        if self.is_test:
            self.generic_visit(node)
            return

        if isinstance(node.func, ast.Name):
            if node.func.id == 'open' and self.filename not in VFS_WRITE_WHITELIST:
                if len(node.args) >= 2 and isinstance(node.args[1], ast.Constant) and any(m in node.args[1].value for m in ['w', 'a', 'x', '+']):
                    report_violation(
                        "ASYNC_VFS_PIPELINE_COMPLIANCE", 
                        self.filepath, 
                        node.lineno, 
                        "Native file write detected outside vfs.py. Route through VFS async queue."
                    )
                for kw in node.keywords:
                    if kw.arg == 'mode' and isinstance(kw.value, ast.Constant) and any(m in kw.value.value for m in ['w', 'a', 'x', '+']):
                        report_violation(
                            "ASYNC_VFS_PIPELINE_COMPLIANCE", 
                            self.filepath, 
                            node.lineno, 
                            "Native file write detected outside vfs.py. Route through VFS async queue."
                        )
        if isinstance(node.func, ast.Attribute):
            if node.func.attr == 'startswith' and self.filename not in ('rules_python.py', 'hooks.py'):
                is_scheme_check = (
                    len(node.args) > 0
                    and isinstance(node.args[0], ast.Constant)
                    and isinstance(node.args[0].value, str)
                    and "://" in node.args[0].value
                )
                # Flag string startswith on path-like variables in kernel modules
                if not is_scheme_check and isinstance(node.func.value, (ast.Call, ast.Name)):
                    val_repr = ast.unparse(node.func.value).lower()
                    if any(term in val_repr for term in ('path', 'resolved', 'dir', 'root', 'target')):
                        report_violation(
                            "SUBPATH_SAFETY_MANDATE",
                            self.filepath,
                            node.lineno,
                            f"Path prefix comparison '{val_repr}.startswith()' detected. Use is_subpath() to prevent traversal collisions."
                        )
            if node.func.attr in ('unlink', 'write_text', 'write_bytes') and self.filename not in VFS_WRITE_WHITELIST:
                report_violation(
                    "ASYNC_VFS_PIPELINE_COMPLIANCE", 
                    self.filepath, 
                    node.lineno, 
                    f"Synchronous mutation '{node.func.attr}()' detected outside vfs.py."
                )
            if (
                node.func.attr in ('remove', 'rmdir')
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == 'os'
                and self.filename not in VFS_WRITE_WHITELIST
            ):
                report_violation(
                    "ASYNC_VFS_PIPELINE_COMPLIANCE", 
                    self.filepath, 
                    node.lineno, 
                    f"Synchronous mutation 'os.{node.func.attr}()' detected outside vfs.py."
                )
            
            # AkasaURI parsing enforcement
            if node.func.attr == 'split' and self.filename != 'uri.py':
                if len(node.args) > 0 and isinstance(node.args[0], ast.Constant) and node.args[0].value == '/':
                    report_violation(
                        "ZERO_KNOWLEDGE_URI_ROUTING", 
                        self.filepath, 
                        node.lineno, 
                        "String math .split('/') detected. Cast to AkasaURI and use .basename or .volume instead."
                    )

        self.generic_visit(node)

    def visit_Subscript(self, node):
        if isinstance(node.value, ast.Call) and isinstance(node.value.func, ast.Attribute) and node.value.func.attr == 'split':
            if len(node.value.args) > 0 and isinstance(node.value.args[0], ast.Constant) and node.value.args[0].value == '/':
                report_violation(
                    "ZERO_KNOWLEDGE_URI_ROUTING", 
                    self.filepath, 
                    node.lineno, 
                    "Path slicing logic detected. Use AkasaURI primitives instead."
                )
        self.generic_visit(node)
def check_pytest_discovery_mandate(repo_root: Path = PROJECT_ROOT, report: bool = False):
    """PYTEST_DISCOVERY_MANDATE: flags patterns in tests/unit/ that pytest would silently skip."""
    violations = []
    unit_dir = Path(repo_root) / "tests" / "unit"
    if not unit_dir.is_dir():
        return violations

    def _flag(fp: Path, line: int, msg: str) -> None:
        rel = fp.relative_to(repo_root).as_posix()
        violations.append(f"❌ [VIOLATION: PYTEST_DISCOVERY_MANDATE] {rel}:{line} — {msg}")
        if report:
            report_violation("PYTEST_DISCOVERY_MANDATE", fp, line, msg)

    def _is_testcase_base(base: ast.expr) -> bool:
        name = base.id if isinstance(base, ast.Name) else (base.attr if isinstance(base, ast.Attribute) else "")
        return name in ("TestCase", "IsolatedAsyncioTestCase")

    for py_file in sorted(unit_dir.glob("*.py")):
        if py_file.name in ("__init__.py", "conftest.py"):
            continue
        try:
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        except (OSError, SyntaxError):
            continue
        is_test_file = py_file.name.startswith("test_")
        collectable = 0
        seen_top = set()
        for stmt in tree.body:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)) and stmt.name.startswith("test_"):
                if not is_test_file:
                    _flag(py_file, stmt.lineno, f"Test function '{stmt.name}' in non-test file '{py_file.name}' is skipped by pytest.")
                if stmt.name in seen_top:
                    _flag(py_file, stmt.lineno, f"Duplicate test function name '{stmt.name}' in '{py_file.name}'.")
                seen_top.add(stmt.name)
                collectable += 1
                for dec in stmt.decorator_list:
                    if isinstance(dec, ast.Call) and isinstance(dec.func, ast.Attribute) and dec.func.attr == "parametrize":
                        if len(dec.args) >= 2 and isinstance(dec.args[1], (ast.List, ast.Tuple)) and len(dec.args[1].elts) == 0:
                            _flag(py_file, dec.lineno, f"Empty parametrize list on '{stmt.name}' collects 0 tests.")
            elif isinstance(stmt, ast.ClassDef):
                is_tc = any(_is_testcase_base(b) for b in stmt.bases)
                is_test_cls = stmt.name.startswith("Test")
                test_methods = [m for m in stmt.body if isinstance(m, (ast.FunctionDef, ast.AsyncFunctionDef)) and m.name.startswith("test_")]
                has_init = any(isinstance(m, ast.FunctionDef) and m.name == "__init__" for m in stmt.body)
                if not is_test_file and (is_test_cls or test_methods):
                    _flag(py_file, stmt.lineno, f"Test class '{stmt.name}' in non-test file '{py_file.name}' is skipped by pytest.")
                if test_methods and not is_test_cls and not is_tc:
                    _flag(py_file, stmt.lineno, f"Class '{stmt.name}' has test_ methods but is neither named Test* nor a TestCase subclass.")
                if is_test_cls and not is_tc and has_init:
                    _flag(py_file, stmt.lineno, f"Test class '{stmt.name}' defines __init__ and will be skipped by pytest.")
                seen_m = set()
                for m in test_methods:
                    if m.name in seen_m:
                        _flag(py_file, m.lineno, f"Duplicate test method '{m.name}' in '{stmt.name}'.")
                    seen_m.add(m.name)
                    collectable += 1
        if is_test_file and collectable == 0:
            _flag(py_file, 1, f"Test file '{py_file.name}' contains no collectable tests.")
    return violations


# READ_GATE_MANDATE (#145): every VFS read passes the read gate in VFSTransaction.read_with_revision. Reading through
# the view directly skips it, so only these (class, function) pairs may: state's loaders read the control directory's
# own JSON.
READ_THROUGH_VIEW_ALLOWED = {
    "vfs.py": {("VFSTransaction", "read_with_revision")},
    "state.py": {(None, "load_json_config"), (None, "save_json_config"), (None, "get_workspace_physics"),
                 (None, "get_all_workspace_ids")},
}


def _check_read_gate(tree, filepath) -> None:
    """READ_GATE_MANDATE: flags a kernel reference to read_cached_physical_text (a call, an alias at any level, an
    attribute; by name or by a name it is imported under) anywhere but READ_THROUGH_VIEW_ALLOWED."""
    allowed = READ_THROUGH_VIEW_ALLOWED.get(Path(filepath).name, set())
    names = {"read_cached_physical_text"} | {  # and any name it is imported under
        alias.asname for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)
        for alias in node.names if alias.name == "read_cached_physical_text" and alias.asname}

    def visit(node, cls, fn):
        if isinstance(node, ast.ClassDef):
            cls, fn = node.name, None
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            fn = node.name
        if ((isinstance(node, ast.Name) and node.id in names) or (isinstance(node, ast.Attribute) and node.attr in names)) \
                and (cls, fn) not in allowed:
            report_violation(
                "READ_GATE_MANDATE", filepath, node.lineno,
                f"'{fn or cls or 'module level'}' uses read_cached_physical_text, which skips the VFS read gate (#145). "
                "Read through VFSTransaction, or add it to READ_THROUGH_VIEW_ALLOWED with its reason."
            )
        for child in ast.iter_child_nodes(node):
            visit(child, cls, fn)

    visit(tree, None, None)


def check_python_files():
    """Parses every Python file in the kernel and runs KernelFitnessVisitor over it."""
    print("🔍 Sweeping Akasa Kernel (AST Analysis)...")
    for filepath in collect_unique_files([KERNEL_DIR], [".py"]):
        with open(filepath, "r", encoding="utf-8") as f:
            try:
                tree = ast.parse(f.read(), filename=str(filepath))
                visitor = KernelFitnessVisitor(filepath, filepath.name)
                visitor.visit(tree)
                _check_read_gate(tree, filepath)
            except SyntaxError:
                print(f"⚠️  Skipping {filepath.name} due to SyntaxError.")

    unit_tests_dir = PROJECT_ROOT / "tests" / "unit"
    if unit_tests_dir.exists():
        for test_fp in sorted(unit_tests_dir.glob("test_*.py")):
            try:
                t_tree = ast.parse(test_fp.read_text(encoding="utf-8"), filename=str(test_fp))
                KernelFitnessVisitor(test_fp, test_fp.name, is_test=True).visit(t_tree)
            except SyntaxError as e:
                report_violation("UNITTEST_SYNTAX_ERROR", test_fp, e.lineno or 1, f"Syntax error in unit test file: {e}")
    check_pytest_discovery_mandate(PROJECT_ROOT, report=True)
    code_index_path = PROJECT_ROOT / "CODE_INDEX.md"
    if code_index_path.exists():
        for idx, line in enumerate(code_index_path.read_text(encoding="utf-8").splitlines(), start=1):
            if "[comment required]" in line:
                tree_entry = line.split("#", 1)[0].lstrip(" │├└─\t").strip()
                if tree_entry.startswith(("def ", "async def ", "class ", "function ")):
                    continue
                report_violation(
                    "CARTOGRAPHER_PLACEHOLDER_BAN",
                    code_index_path,
                    idx,
                    f"Unresolved file/directory '# [comment required]' placeholder in CODE_INDEX.md: {line.strip()}"
                )