import json

import pytest

from titan.tools import ToolRegistry, build_default_registry


@pytest.mark.asyncio
async def test_execute_returns_unknown_tool_error() -> None:
    result = await ToolRegistry().execute("missing", {})

    assert result == {"ok": False, "error": "Unknown tool: missing"}


@pytest.mark.asyncio
async def test_execute_enforces_tool_timeout() -> None:
    registry = ToolRegistry()

    @registry.register("slow", "Wait too long", timeout_s=0.01)
    async def slow() -> str:
        import asyncio

        await asyncio.sleep(1)
        return "done"

    result = await registry.execute("slow", {})

    assert result["ok"] is False
    assert "timed out" in result["error"]


@pytest.mark.asyncio
async def test_run_safe_python_executes_valid_code() -> None:
    registry = build_default_registry()

    result = await registry.execute(
        "run_safe_python", {"code": "print(6 * 7)"}
    )

    assert result["ok"] is True
    payload = json.loads(result["result"])
    assert payload["exit_code"] == 0
    assert payload["stdout"] == "42"
    assert payload["stderr"] == ""


@pytest.mark.asyncio
async def test_run_safe_python_rejects_forbidden_code() -> None:
    registry = build_default_registry()

    result = await registry.execute(
        "run_safe_python", {"code": "import os\nprint(os.name)"}
    )

    assert result["ok"] is False
    assert "Forbidden import: os" in result["error"]
