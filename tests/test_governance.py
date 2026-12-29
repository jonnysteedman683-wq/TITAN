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


def test_validate_python_ast_allows_allowlisted_module_functions() -> None:
    validate_python_ast(
        "import math\nfrom json import dumps\nprint(math.sqrt(4))\nprint(dumps({'ok': True}))"
    )


@pytest.mark.parametrize(
    "source",
    [
        "import os",
        "from subprocess import run",
        "eval('1 + 1')",
        "open('secret.txt')",
        "value.__class__",
        "from . import sibling",
        "import importlib\nimportlib.import_module('os')",
        "__builtins__['__import__']('os')",
        "getattr(__builtins__, '__import__')('os')",
        "[a for a in (1)][0].__class__.__base__.__subclasses__()",
        "(lambda: 1)()",
        "try:\n    print(1)\nexcept Exception:\n    pass",
        "from math import *",
        # Indirect access to forbidden builtins (Sourcery's critical finding)
        "import random, operator\nprint(operator.methodcaller('getuid')(random._os))",
        "import operator\nprint(operator.attrgetter('__class__.__base__')(()))",
        "from random import _os",
        "import random\nprint(random._os)",
        "from json.codecs import open as o\nprint(list(o('/etc/hostname')))",
        "import json\nprint(list(map(list, map(json.codecs.open, ['/etc/hostname']))))",
        "import statistics\nprint(statistics.sys.modules)",
        "print(list(map(open, ['/etc/hostname'])))",
        "import json\nprint = json.loads\nprint('1')",
        "def f(print):\n    return print",
        "import json\n@json.loads\ndef f():\n    return 1",
        "x = [print]\nx[0]('hi')",
        "def f():\n    return 1\nprint('{0.__globals__}'.format(f))",
        "match 1:\n    case 1:\n        print(1)",
    ],
)
def test_validate_python_ast_rejects_forbidden_code(source: str) -> None:
    with pytest.raises(SafetyViolation):
        validate_python_ast(source)


@pytest.mark.parametrize(
    "source",
    [
        "def double(x):\n    return x * 2\nprint(list(map(double, [1, 2])))",
        "total = 0\nfor i in range(3):\n    total = total + i\nprint(f'{total}')",
        "import math\nimport math\nprint(math.pi)",
        "import random, statistics\nrandom.seed(1)\nprint(statistics.mean([1, 2]))",
    ],
)
def test_validate_python_ast_still_allows_ordinary_code(source: str) -> None:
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
