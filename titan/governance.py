from __future__ import annotations

import ast
import builtins
import hashlib
import importlib
import inspect
from dataclasses import dataclass
from pathlib import Path

# Modules that are explicitly allowed for import in sandboxed code.
# This is an allowlist -- anything not listed is rejected.
ALLOWED_IMPORTS = frozenset(
    {
        "math",
        "json",
        "re",
        "datetime",
        "collections",
        "itertools",
        "functools",
        "string",
        "random",
        "statistics",
    }
)

# Builtins that are allowed in sandboxed code.
# Anything not listed is rejected.
ALLOWED_BUILTINS = frozenset(
    {
        "abs",
        "all",
        "any",
        "bool",
        "dict",
        "enumerate",
        "filter",
        "float",
        "int",
        "len",
        "list",
        "map",
        "max",
        "min",
        "range",
        "reversed",
        "round",
        "set",
        "sorted",
        "str",
        "sum",
        "tuple",
        "zip",
        "print",
    }
)

# Attribute names that are always forbidden (dunder access).
FORBIDDEN_DUNDER_PREFIX = "__"

# Method names on safe types that are allowed.
# This prevents access to dangerous methods like __class__, __base__, etc.
SAFE_METHOD_PREFIXES = frozenset(
    {
        "upper",
        "lower",
        "strip",
        "split",
        "join",
        "replace",
        "startswith",
        "endswith",
        "find",
        "index",
        "count",
        "encode",
        "decode",
        "items",
        "keys",
        "values",
        "get",
        "append",
        "extend",
        "insert",
        "remove",
        "pop",
        "clear",
        "copy",
        "update",
        "add",
        "discard",
        "difference",
        "intersection",
        "union",
        "issubset",
        "issuperset",
        "isdisjoint",
    }
)

DEFAULT_CONSTITUTION = (
    "# Default TITAN Constitution\nOperate safely and deterministically.\n"
)


@dataclass(frozen=True, slots=True)
class Constitution:
    content: str
    sha256: str
    source_path: Path

    @classmethod
    def load(cls, path: str | Path = "SOUL.md") -> Constitution:
        source_path = Path(path).resolve()
        if source_path.exists():
            content = source_path.read_text(encoding="utf-8")
        else:
            content = DEFAULT_CONSTITUTION
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        return cls(content=content, sha256=digest, source_path=source_path)


class SafetyViolation(ValueError):
    pass


# Builtins that sandboxed code may not even name, because naming one is
# enough to hand it to a higher-order builtin such as map() or sorted().
FORBIDDEN_BUILTIN_NAMES = frozenset(
    name for name in dir(builtins) if name not in ALLOWED_BUILTINS
)

# Attribute names that lead to frames, code objects or globals without using
# a dunder name.
FORBIDDEN_ATTRIBUTE_PREFIXES = ("_", "f_", "gi_", "cr_", "ag_", "tb_", "co_")


def _module_attribute_is_module(module_name: str, attr: str) -> bool:
    """Return True when ``module.attr`` is itself a module.

    Allowlisted modules re-export other modules (``json.codecs``,
    ``statistics.sys``), which would otherwise reach ``open`` or ``os``.
    """
    try:
        module = importlib.import_module(module_name)
    except ImportError:
        return True
    return inspect.ismodule(getattr(module, attr, None))


class _ASTAllowlistVisitor(ast.NodeVisitor):
    """Validates Python AST against a strict allowlist policy.

    This check is defence in depth. It is not a security boundary on its own:
    untrusted code must still run inside an OS-level sandbox.

    Only permits:
    - Imports of exactly the modules in ALLOWED_IMPORTS (no submodules)
    - Calls whose target is a plain name or attribute, never the result of
      another expression such as ``f()()`` or ``x[0]()``
    - Calls to ALLOWED_BUILTINS, names imported from allowlisted modules,
      safe method names and functions of allowlisted modules
    - No attribute starting with ``_`` and no frame or code attributes
    - No module-valued attributes or imports
    - No rebinding of allowed builtins or imported names
    - No naming of builtins outside ALLOWED_BUILTINS
    - No lambda, decorators, global, nonlocal, del, assert, raise, try,
      with, match, classes or comprehensions
    """

    # Node types that are always forbidden
    FORBIDDEN_NODES = (
        ast.Lambda,
        ast.Global,
        ast.Nonlocal,
        ast.Delete,
        ast.Assert,
        ast.Raise,
        ast.Try,
        ast.TryStar,
        ast.With,
        ast.AsyncWith,
        ast.AsyncFor,
        ast.AsyncFunctionDef,
        ast.Await,
        ast.Yield,
        ast.YieldFrom,
        ast.ClassDef,
        ast.Match,
        ast.comprehension,  # list comprehensions with complex scoping
    )

    def __init__(self) -> None:
        self.violations: list[str] = []
        # alias -> real module name for ``import x`` / ``import x as y``
        self._module_aliases: dict[str, str] = {}
        # names bound by ``from x import y``
        self._allowed_names: set[str] = set()

    @property
    def _protected_names(self) -> set[str]:
        return (
            set(ALLOWED_BUILTINS)
            | set(self._module_aliases)
            | self._allowed_names
        )

    def _add_violation(self, message: str) -> None:
        self.violations.append(message)

    def _check_binding(self, name: str) -> None:
        if name in self._protected_names:
            self._add_violation(f"Rebinding protected name: {name}")
        if name in FORBIDDEN_BUILTIN_NAMES:
            self._add_violation(f"Forbidden name: {name}")
        if name.startswith("_"):
            self._add_violation(f"Private name forbidden: {name}")

    def generic_visit(self, node: ast.AST) -> None:
        for forbidden in self.FORBIDDEN_NODES:
            if isinstance(node, forbidden):
                self._add_violation(
                    f"Forbidden construct: {type(node).__name__}"
                )
                return
        super().generic_visit(node)

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            if alias.name not in ALLOWED_IMPORTS:
                self._add_violation(f"Import not allowed: {alias.name}")
                continue
            bound = alias.asname or alias.name
            if self._module_aliases.get(bound) != alias.name:
                self._check_binding(bound)
            self._module_aliases[bound] = alias.name
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        if node.level:
            self._add_violation("Relative imports are forbidden")
            return
        if not node.module or node.module not in ALLOWED_IMPORTS:
            self._add_violation(f"Import not allowed: {node.module}")
            return
        for alias in node.names:
            if alias.name == "*":
                self._add_violation("Star imports are forbidden")
                continue
            if alias.name.startswith("_"):
                self._add_violation(f"Private import forbidden: {alias.name}")
                continue
            if _module_attribute_is_module(node.module, alias.name):
                self._add_violation(
                    f"Module import forbidden: {node.module}.{alias.name}"
                )
                continue
            bound = alias.asname or alias.name
            if bound not in self._allowed_names:
                self._check_binding(bound)
            self._allowed_names.add(bound)
        self.generic_visit(node)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        if node.decorator_list:
            self._add_violation("Decorators are forbidden")
        self._check_binding(node.name)
        self.generic_visit(node)

    def visit_arg(self, node: ast.arg) -> None:
        self._check_binding(node.arg)
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        if isinstance(node.func, ast.Name):
            func_name = node.func.id
            if (
                func_name not in ALLOWED_BUILTINS
                and func_name not in self._allowed_names
            ):
                self._add_violation(f"Builtin not allowed: {func_name}()")
        elif isinstance(node.func, ast.Attribute):
            attr_name = node.func.attr
            if attr_name not in SAFE_METHOD_PREFIXES and not (
                isinstance(node.func.value, ast.Name)
                and node.func.value.id in self._module_aliases
            ):
                self._add_violation(f"Method not allowed: {attr_name}()")
        else:
            self._add_violation(
                "Indirect call forbidden: only names and attributes may be called"
            )
        self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        attr_name = node.attr
        if attr_name.startswith(FORBIDDEN_DUNDER_PREFIX):
            self._add_violation(f"Dunder access forbidden: {attr_name}")
        elif attr_name.startswith(FORBIDDEN_ATTRIBUTE_PREFIXES):
            self._add_violation(f"Private attribute forbidden: {attr_name}")
        if (
            isinstance(node.value, ast.Name)
            and node.value.id in self._module_aliases
            and _module_attribute_is_module(
                self._module_aliases[node.value.id], attr_name
            )
        ):
            self._add_violation(
                f"Module attribute forbidden: {node.value.id}.{attr_name}"
            )
        self.generic_visit(node)

    def visit_Name(self, node: ast.Name) -> None:
        if node.id.startswith(FORBIDDEN_DUNDER_PREFIX):
            self._add_violation(f"Dunder name forbidden: {node.id}")
        elif node.id in FORBIDDEN_BUILTIN_NAMES:
            self._add_violation(f"Forbidden name: {node.id}")
        if isinstance(node.ctx, (ast.Store, ast.Del)):
            self._check_binding(node.id)
        self.generic_visit(node)

    def visit_Subscript(self, node: ast.Subscript) -> None:
        # Block subscript access on dunder attributes
        if isinstance(node.value, ast.Attribute):
            if node.value.attr.startswith(FORBIDDEN_DUNDER_PREFIX):
                self._add_violation(
                    f"Dunder subscript forbidden: {node.value.attr}"
                )
        self.generic_visit(node)


def validate_python_ast(source: str) -> None:
    """Validate Python source code against TITAN's safety policy.

    Uses an allowlist approach: only explicitly permitted imports, builtins,
    and methods are allowed. Everything else is rejected.

    Raises:
        SafetyViolation: If the code violates the safety policy.
    """
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:
        raise SafetyViolation(f"Syntax error in code payload: {exc}") from exc
    visitor = _ASTAllowlistVisitor()
    visitor.visit(tree)
    if visitor.violations:
        raise SafetyViolation("; ".join(visitor.violations))
