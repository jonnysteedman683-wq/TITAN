from pathlib import Path

import pytest

from titan.governance import (
    DEFAULT_CONSTITUTION,
    Constitution,
    SafetyViolation,
    validate_python_ast,
)


def test_validate_python_ast_allows_safe_code() -> None:
    validate_python_ast("values = [1, 2, 3]\nprint(sum(values))")


@pytest.mark.parametrize(
    "source",
    [
        "import os",
        "from subprocess import run",
        "eval('1 + 1')",
        "open('secret.txt')",
        "value.__class__",
        "from . import sibling",
    ],
)
def test_validate_python_ast_rejects_forbidden_code(source: str) -> None:
    with pytest.raises(SafetyViolation):
        validate_python_ast(source)


def test_validate_python_ast_reports_syntax_errors() -> None:
    with pytest.raises(SafetyViolation, match="Syntax error"):
        validate_python_ast("if True print('missing colon')")


def test_constitution_loads_missing_file_default(tmp_path: Path) -> None:
    constitution = Constitution.load(tmp_path / "missing.md")

    assert constitution.content == DEFAULT_CONSTITUTION
    assert len(constitution.sha256) == 64


def test_constitution_loads_file_and_hashes_content(tmp_path: Path) -> None:
    path = tmp_path / "SOUL.md"
    path.write_text("Be safe.", encoding="utf-8")

    constitution = Constitution.load(path)

    assert constitution.content == "Be safe."
    assert constitution.source_path == path.resolve()
    assert constitution.sha256
