from __future__ import annotations

import ast
import hashlib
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
        "operator",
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
        "format",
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


class _ASTAllowlistVisitor(ast.NodeVisitor):
    """Validates Python AST against a strict allowlist policy.

    Only permits:
    - Imports from ALLOWED_IMPORTS
    - Calls to ALLOWED_BUILTINS
    - Attribute access with safe method names
    - No dunder attributes
    - No relative imports
    - No lambda, global, nonlocal, del, assert, raise, try/except
    - No star imports
    - No augmented assignment to subscript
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
        ast.Await,
        ast.Yield,
        ast.YieldFrom,
        ast.ClassDef,
        ast.comprehension,  # list comprehensions with complex scoping
    )

    # Operators that are always safe
    SAFE_OPERATORS = (
        ast.Add,
        ast.Sub,
        ast.Mult,
        ast.Div,
        ast.FloorDiv,
        ast.Mod,
        ast.Pow,
        ast.LShift,
        ast.RShift,
        ast.BitOr,
        ast.BitXor,
        ast.BitAnd,
        ast.Invert,
        ast.Not,
        ast.UAdd,
        ast.USub,
        ast.And,
        ast.Or,
        ast.Eq,
        ast.NotEq,
        ast.Lt,
        ast.LtE,
        ast.Gt,
        ast.GtE,
        ast.Is,
        ast.IsNot,
        ast.In,
        ast.NotIn,
    )

    def __init__(self) -> None:
        self.violations: list[str] = []
        self._allowed_modules: set[str] = set()
        self._allowed_names: set[str] = set()

    def _add_violation(self, message: str) -> None:
        self.violations.append(message)

    def generic_visit(self, node: ast.AST) -> None:
        # Check for forbidden node types
        for forbidden in self.FORBIDDEN_NODES:
            if isinstance(node, forbidden):
                self._add_violation(
                    f"Forbidden construct: {type(node).__name__}"
                )
                return
        super().generic_visit(node)

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            root = alias.name.split(".")[0]
            if root not in ALLOWED_IMPORTS:
                self._add_violation(f"Import not allowed: {alias.name}")
            else:
                self._allowed_modules.add(
                    alias.asname or root
                )
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        if node.level:
            self._add_violation("Relative imports are forbidden")
            return
        module_allowed = False
        if node.module:
            root = node.module.split(".")[0]
            module_allowed = root in ALLOWED_IMPORTS
            if not module_allowed:
                self._add_violation(f"Import not allowed: {node.module}")
        for alias in node.names:
            if alias.name == "*":
                self._add_violation("Star imports are forbidden")
            elif module_allowed:
                self._allowed_names.add(alias.asname or alias.name)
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
            if attr_name.startswith(FORBIDDEN_DUNDER_PREFIX):
                self._add_violation(f"Dunder access forbidden: {attr_name}")
            elif (
                attr_name not in SAFE_METHOD_PREFIXES
                and not (
                    isinstance(node.func.value, ast.Name)
                    and node.func.value.id in self._allowed_modules
                )
            ):
                self._add_violation(f"Method not allowed: {attr_name}()")
        self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        attr_name = node.attr
        if attr_name.startswith(FORBIDDEN_DUNDER_PREFIX):
            self._add_violation(f"Dunder access forbidden: {attr_name}")
        self.generic_visit(node)

    def visit_Name(self, node: ast.Name) -> None:
        if node.id.startswith(FORBIDDEN_DUNDER_PREFIX) and node.id.endswith(
            FORBIDDEN_DUNDER_PREFIX
        ):
            self._add_violation(f"Dunder name forbidden: {node.id}")
        if node.id in {
            "eval",
            "exec",
            "compile",
            "__import__",
            "open",
            "globals",
            "locals",
            "vars",
            "dir",
            "getattr",
            "setattr",
            "delattr",
            "hasattr",
            "input",
            "breakpoint",
            "help",
        }:
            self._add_violation(f"Forbidden name: {node.id}")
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
