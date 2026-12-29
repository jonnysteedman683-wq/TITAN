import json

import httpx
import pytest

from titan.tools import (
    ToolRegistry,
    _docker_command,
    _run_python_runner,
    build_default_registry,
)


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
async def test_run_safe_python_executes_valid_code(monkeypatch) -> None:
    monkeypatch.setenv("TITAN_PYTHON_SANDBOX", "subprocess")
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
async def test_default_sandbox_uses_docker(monkeypatch) -> None:
    calls = []

    async def fake_docker(code: str) -> str:
        calls.append(("docker", code))
        return "{}"

    async def fake_subprocess(code: str) -> str:
        calls.append(("subprocess", code))
        return "{}"

    monkeypatch.delenv("TITAN_PYTHON_SANDBOX", raising=False)
    monkeypatch.delenv("TITAN_SANDBOX_RUNNER_URL", raising=False)
    monkeypatch.setattr("titan.tools._run_python_docker", fake_docker)
    monkeypatch.setattr("titan.tools._run_python_subprocess", fake_subprocess)
    registry = build_default_registry()

    result = await registry.execute("run_safe_python", {"code": "print(1)"})

    assert result["ok"] is True
    assert calls == [("docker", "print(1)")]


@pytest.mark.asyncio
async def test_docker_runner_url_uses_http_runner(monkeypatch) -> None:
    calls = []

    async def fake_http(code: str) -> str:
        calls.append(("http", code))
        return "{}"

    async def fake_docker(code: str) -> str:
        calls.append(("docker", code))
        return "{}"

    monkeypatch.setenv("TITAN_PYTHON_SANDBOX", "docker")
    monkeypatch.setenv("TITAN_SANDBOX_RUNNER_URL", "http://sandbox:8081")
    monkeypatch.setenv("TITAN_SANDBOX_TOKEN", "sandbox-token-32bytes-secur3")
    monkeypatch.setattr("titan.tools._run_python_runner", fake_http)
    monkeypatch.setattr("titan.tools._run_python_docker", fake_docker)
    registry = build_default_registry()

    result = await registry.execute("run_safe_python", {"code": "print(1)"})

    assert result["ok"] is True
    assert calls == [("http", "print(1)")]


@pytest.mark.asyncio
async def test_run_python_runner_posts_code_with_auth(monkeypatch) -> None:
    monkeypatch.setenv("TITAN_SANDBOX_RUNNER_URL", "http://sandbox:8081/")
    monkeypatch.setenv("TITAN_SANDBOX_TOKEN", "sandbox-token-32bytes-secur3")

    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "http://sandbox:8081/execute"
        assert request.headers["authorization"] == (
            "Bearer sandbox-token-32bytes-secur3"
        )
        assert json.loads(request.content) == {"code": "print(1)"}
        return httpx.Response(
            200, json={"exit_code": 0, "stdout": "1", "stderr": ""}
        )

    result = await _run_python_runner(
        "print(1)", transport=httpx.MockTransport(handler)
    )

    assert json.loads(result)["stdout"] == "1"


@pytest.mark.asyncio
async def test_run_safe_python_rejects_forbidden_code() -> None:
    registry = build_default_registry()

    result = await registry.execute(
        "run_safe_python", {"code": "import os\nprint(os.name)"}
    )

    assert result["ok"] is False
    assert "Import not allowed: os" in result["error"]


@pytest.mark.asyncio
async def test_tool_arguments_are_validated_against_json_schema() -> None:
    registry = ToolRegistry()

    @registry.register(
        "echo",
        "Echo an integer",
        parameters={
            "type": "object",
            "properties": {"value": {"type": "integer"}},
            "required": ["value"],
            "additionalProperties": False,
        },
    )
    async def echo(value: int) -> int:
        return value

    valid = await registry.execute("echo", {"value": 2})
    invalid_type = await registry.execute("echo", {"value": "2"})
    unknown_property = await registry.execute(
        "echo", {"value": 2, "extra": True}
    )

    assert valid == {"ok": True, "result": 2}
    assert invalid_type["error_type"] == "invalid_arguments"
    assert invalid_type["fatal"] is True
    assert unknown_property["error_type"] == "invalid_arguments"


@pytest.mark.asyncio
async def test_tool_permissions_and_approval_are_enforced() -> None:
    registry = ToolRegistry()

    @registry.register("danger", "Dangerous operation", requires_approval=True)
    async def danger() -> str:
        return "done"

    denied = await registry.execute(
        "danger", {}, allowed_tools=frozenset()
    )
    approval_required = await registry.execute(
        "danger", {}, allowed_tools=frozenset({"danger"})
    )
    approved = await registry.execute(
        "danger",
        {},
        allowed_tools=frozenset({"danger"}),
        approved_tools=frozenset({"danger"}),
    )

    assert denied["error_type"] == "permission_denied"
    assert approval_required["error_type"] == "approval_required"
    assert approved == {"ok": True, "result": "done"}


def test_docker_sandbox_disables_network_and_privileges() -> None:
    command = _docker_command("print(1)")

    assert command[command.index("--network") + 1] == "none"
    assert "--read-only" in command
    assert command[command.index("--cap-drop") + 1] == "ALL"
    assert command[command.index("--security-opt") + 1] == "no-new-privileges"
    assert "seccomp=unconfined" not in command
    assert "--init" in command
    assert command[command.index("--user") + 1] == "10001:10001"
    assert "--memory" in command
    assert "--cpus" in command
    assert "--pids-limit" in command
    assert "PYTHONDONTWRITEBYTECODE=1" in command
    assert "PYTHONNOUSERSITE=1" in command

    named = _docker_command("print(1)", "titan-test")
    assert named[named.index("--name") + 1] == "titan-test"
