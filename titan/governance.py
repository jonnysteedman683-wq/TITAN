from __future__ import annotations

import ast
import hashlib
from dataclasses import dataclass
from pathlib import Path

FORBIDDEN_IMPORTS = frozenset(
    {
        "os",
        "sys",
        "subprocess",
        "shutil",
        "socket",
        "ctypes",
        "importlib",
        "pathlib",
    }
)
FORBIDDEN_CALLS = frozenset(
    {
        "eval",
        "exec",
        "compile",
        "__import__",
        "open",
        "globals",
        "locals",
        "getattr",
        "setattr",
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


class _ASTPolicyVisitor(ast.NodeVisitor):
    def __init__(self) -> None:
        self.violations: list[str] = []

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            root = alias.name.split(".")[0]
            if root in FORBIDDEN_IMPORTS:
                self.violations.append(f"Forbidden import: {root}")
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        if node.module:
            root = node.module.split(".")[0]
            if root in FORBIDDEN_IMPORTS:
                self.violations.append(f"Forbidden import-from: {root}")
        elif node.level:
            self.violations.append("Forbidden relative import")
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        if isinstance(node.func, ast.Name) and node.func.id in FORBIDDEN_CALLS:
            self.violations.append(f"Forbidden call: {node.func.id}()")
        if isinstance(node.func, ast.Attribute) and node.func.attr in FORBIDDEN_CALLS:
            self.violations.append(f"Forbidden call: {node.func.attr}()")
        self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if node.attr.startswith("__") and node.attr.endswith("__"):
            self.violations.append(f"Forbidden dunder access: {node.attr}")
        self.generic_visit(node)


def validate_python_ast(source: str) -> None:
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:
        raise SafetyViolation(f"Syntax error in code payload: {exc}") from exc
    visitor = _ASTPolicyVisitor()
    visitor.visit(tree)
    if visitor.violations:
        raise SafetyViolation("; ".join(visitor.violations))
