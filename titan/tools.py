from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
from dataclasses import dataclass
from typing import Any, Awaitable, Callable
from uuid import uuid4

import httpx

from .governance import validate_python_ast

ToolFunc = Callable[..., Awaitable[Any]]


MAX_STRING_LENGTH = 10_000
MAX_ARRAY_ITEMS = 1_000
MAX_OBJECT_DEPTH = 10
MAX_OBJECT_PROPERTIES = 100


def _validate_json_schema(
    value: Any,
    schema: dict[str, Any],
    path: str = "arguments",
    depth: int = 0,
) -> None:
    if depth > MAX_OBJECT_DEPTH:
        raise ValueError(f"{path} exceeds maximum nesting depth of {MAX_OBJECT_DEPTH}")
    if "enum" in schema and value not in schema["enum"]:
        raise ValueError(f"{path} must be one of {schema['enum']}")
    expected = schema.get("type")
    if expected == "object":
        if not isinstance(value, dict):
            raise ValueError(f"{path} must be an object")
        if len(value) > MAX_OBJECT_PROPERTIES:
            raise ValueError(
                f"{path} has too many properties (max {MAX_OBJECT_PROPERTIES})"
            )
        properties = schema.get("properties", {})
        for name in schema.get("required", []):
            if name not in value:
                raise ValueError(f"{path}.{name} is required")
        if schema.get("additionalProperties") is False:
            unknown = set(value) - set(properties)
            if unknown:
                raise ValueError(
                    f"{path} has unknown properties: {sorted(unknown)}"
                )
        for name, item in value.items():
            if name in properties:
                _validate_json_schema(
                    item, properties[name], f"{path}.{name}", depth + 1
                )
    elif expected == "array":
        if not isinstance(value, list):
            raise ValueError(f"{path} must be an array")
        if len(value) > MAX_ARRAY_ITEMS:
            raise ValueError(
                f"{path} has too many items (max {MAX_ARRAY_ITEMS})"
            )
        if "items" in schema:
            for index, item in enumerate(value):
                _validate_json_schema(
                    item, schema["items"], f"{path}[{index}]", depth + 1
                )
    elif expected == "string":
        if not isinstance(value, str):
            raise ValueError(f"{path} must be a string")
        if len(value) > MAX_STRING_LENGTH:
            raise ValueError(
                f"{path} exceeds maximum length of {MAX_STRING_LENGTH}"
            )
        if "pattern" in schema:
            import re
            if not re.match(schema["pattern"], value):
                raise ValueError(
                    f"{path} does not match required pattern"
                )
    elif expected == "integer":
        if not isinstance(value, int) or isinstance(value, bool):
            raise ValueError(f"{path} must be an integer")
    elif expected == "number":
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise ValueError(f"{path} must be a number")
    elif expected == "boolean":
        if not isinstance(value, bool):
            raise ValueError(f"{path} must be a boolean")
    elif expected == "null":
        if value is not None:
            raise ValueError(f"{path} must be null")
    if "minimum" in schema and value < schema["minimum"]:
        raise ValueError(f"{path} must be at least {schema['minimum']}")
    if "maximum" in schema and value > schema["maximum"]:
        raise ValueError(f"{path} must be at most {schema['maximum']}")


def _fatal_tool_error(error_type: str, message: str) -> dict[str, Any]:
    return {
        "ok": False,
        "error": message,
        "error_type": error_type,
        "retryable": False,
        "fatal": True,
    }


@dataclass(slots=True)
class ToolSpec:
    name: str
    description: str
    handler: ToolFunc
    timeout_s: float = 15.0
    parameters: dict[str, Any] | None = None
    requires_approval: bool = False


class ToolRegistry:
    def __init__(self) -> None:
        self._tools: dict[str, ToolSpec] = {}

    def register(
        self,
        name: str,
        description: str,
        timeout_s: float = 15.0,
        parameters: dict[str, Any] | None = None,
        requires_approval: bool = False,
    ) -> Callable[[ToolFunc], ToolFunc]:
        def decorator(fn: ToolFunc) -> ToolFunc:
            self._tools[name] = ToolSpec(
                name=name,
                description=description,
                handler=fn,
                timeout_s=timeout_s,
                parameters=parameters,
                requires_approval=requires_approval,
            )
            return fn

        return decorator

    def list_schemas(self) -> list[dict[str, Any]]:
        return [
            {
                "name": tool.name,
                "description": tool.description,
                "parameters": tool.parameters or {"type": "object"},
                "requires_approval": tool.requires_approval,
            }
            for tool in self._tools.values()
        ]

    async def execute(
        self,
        name: str,
        arguments: dict[str, Any],
        *,
        allowed_tools: frozenset[str] | None = None,
        approved_tools: frozenset[str] = frozenset(),
    ) -> dict[str, Any]:
        spec = self._tools.get(name)
        if spec is None:
            return {"ok": False, "error": f"Unknown tool: {name}"}
        if allowed_tools is not None and name not in allowed_tools:
            return _fatal_tool_error(
                "permission_denied",
                f"Tool '{name}' is not allowed for this task",
            )
        if spec.requires_approval and name not in approved_tools:
            return _fatal_tool_error(
                "approval_required",
                f"Tool '{name}' requires explicit approval",
            )
        if spec.parameters is not None:
            try:
                _validate_json_schema(arguments, spec.parameters)
            except (TypeError, ValueError) as exc:
                return _fatal_tool_error("invalid_arguments", str(exc))
        try:
            result = await asyncio.wait_for(
                spec.handler(**arguments), timeout=spec.timeout_s
            )
            return {"ok": True, "result": result}
        except asyncio.TimeoutError:
            return {
                "ok": False,
                "error": f"Tool '{name}' timed out after {spec.timeout_s}s",
                "error_type": "timeout",
                "retryable": True,
            }
        except Exception as exc:
            return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


def _limit_python_resources() -> None:
    """Apply resource limits to the sandboxed subprocess.

    Note: start_new_session=True in create_subprocess_exec already
    creates a new process group, so we don't call setsid() here.
    """
    try:
        import resource
    except ImportError:
        return
    memory_bytes = 128 * 1024 * 1024  # 128 MB
    resource.setrlimit(resource.RLIMIT_CPU, (4, 4))
    resource.setrlimit(resource.RLIMIT_AS, (memory_bytes, memory_bytes))
    resource.setrlimit(resource.RLIMIT_FSIZE, (1024 * 1024, 1024 * 1024))
    resource.setrlimit(resource.RLIMIT_NPROC, (16, 16))
    resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64))


async def _run_python_subprocess(code: str) -> str:
    """Run Python code in an isolated subprocess.

    Security measures:
    - Runs in a temporary working directory (no access to repo files)
    - Minimal environment variables (no PATH, HOME, etc.)
    - New session/process group for clean termination
    - Resource limits on CPU, memory, file size, processes, file descriptors
    - Isolated Python mode (-I -S)
    """
    with tempfile.TemporaryDirectory(prefix="titan_sandbox_") as workdir:
        env = {
            "PYTHONNOUSERSITE": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONPATH": "",
            "PYTHONHOME": "",
        }
        process = await asyncio.create_subprocess_exec(
            sys.executable or "python3",
            "-I",
            "-S",
            "-c",
            code,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
            cwd=workdir,
            preexec_fn=_limit_python_resources if os.name == "posix" else None,
            start_new_session=True,
        )
        try:
            stdout, stderr = await asyncio.wait_for(
                process.communicate(), timeout=4.0
            )
        except asyncio.TimeoutError:
            if os.name == "posix":
                # Kill the entire process group
                try:
                    os.killpg(os.getpgid(process.pid), 9)
                except (ProcessLookupError, PermissionError):
                    process.kill()
            else:
                process.kill()
            await process.communicate()
            raise asyncio.TimeoutError from None
        return json.dumps(
            {
                "exit_code": process.returncode,
                "stdout": stdout.decode("utf-8", errors="replace").strip(),
                "stderr": stderr.decode("utf-8", errors="replace").strip(),
            }
        )


def _docker_command(
    code: str, container_name: str | None = None
) -> list[str]:
    name_args = ["--name", container_name] if container_name else []
    return [
        "docker",
        "run",
        "--rm",
        "--init",
        *name_args,
        "--network",
        "none",
        "--read-only",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--user",
        "10001:10001",
        "--memory",
        os.environ.get("TITAN_PYTHON_SANDBOX_MEMORY", "128m"),
        "--cpus",
        os.environ.get("TITAN_PYTHON_SANDBOX_CPUS", "0.5"),
        "--pids-limit",
        "32",
        "--tmpfs",
        "/tmp:rw,noexec,nosuid,size=16m",
        os.environ.get("TITAN_PYTHON_SANDBOX_IMAGE", "python:3.12-slim"),
        "-e",
        "PYTHONDONTWRITEBYTECODE=1",
        "-e",
        "PYTHONNOUSERSITE=1",
        "-e",
        "PYTHONPATH=",
        "-e",
        "PYTHONHOME=",
        "python",
        "-I",
        "-S",
        "-c",
        code,
    ]


async def _run_python_docker(code: str) -> str:
    container_name = f"titan-sandbox-{uuid4().hex}"
    process = await asyncio.create_subprocess_exec(
        *_docker_command(code, container_name),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env={
            "PATH": os.environ.get(
                "PATH", "/usr/local/bin:/usr/bin:/bin"
            ),
            "HOME": os.environ.get("HOME", ""),
        },
    )
    try:
        stdout, stderr = await asyncio.wait_for(
            process.communicate(), timeout=4.0
        )
    except asyncio.TimeoutError:
        process.kill()
        await process.communicate()
        try:
            cleanup = await asyncio.create_subprocess_exec(
                "docker",
                "rm",
                "-f",
                container_name,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            try:
                await asyncio.wait_for(cleanup.communicate(), timeout=2.0)
            except asyncio.TimeoutError:
                cleanup.kill()
                await cleanup.communicate()
        except Exception:
            pass
        raise asyncio.TimeoutError from None
    return json.dumps(
        {
            "exit_code": process.returncode,
            "stdout": stdout.decode("utf-8", errors="replace").strip(),
            "stderr": stderr.decode("utf-8", errors="replace").strip(),
        }
    )


async def _run_python_runner(
    code: str, transport: httpx.BaseTransport | None = None
) -> str:
    base_url = os.environ.get("TITAN_SANDBOX_RUNNER_URL", "").rstrip("/")
    token = os.environ.get("TITAN_SANDBOX_TOKEN", "")
    if not base_url or len(token) < 16:
        raise RuntimeError(
            "TITAN_SANDBOX_RUNNER_URL and a strong TITAN_SANDBOX_TOKEN are required"
        )
    async with httpx.AsyncClient(
        timeout=10.0, transport=transport
    ) as client:
        response = await client.post(
            f"{base_url}/execute",
            headers={"Authorization": f"Bearer {token}"},
            json={"code": code},
        )
        response.raise_for_status()
        payload = response.json()
    if not isinstance(payload, dict) or not isinstance(
        payload.get("exit_code"), int
    ):
        raise RuntimeError("Sandbox runner returned an invalid response")
    return json.dumps(payload, separators=(",", ":"))


def build_default_registry() -> ToolRegistry:
    registry = ToolRegistry()
    mode = os.environ.get("TITAN_PYTHON_SANDBOX", "docker").lower()
    if mode not in {"subprocess", "docker"}:
        raise ValueError("TITAN_PYTHON_SANDBOX must be subprocess or docker")
    if mode == "docker":
        runner = (
            _run_python_runner
            if os.environ.get("TITAN_SANDBOX_RUNNER_URL")
            else _run_python_docker
        )
    else:
        runner = _run_python_subprocess

    @registry.register(
        name="run_safe_python",
        description="Execute AST-validated pure Python computation in an isolated sandbox.",
        timeout_s=5.0,
        parameters={
            "type": "object",
            "properties": {"code": {"type": "string"}},
            "required": ["code"],
            "additionalProperties": False,
        },
    )
    async def run_safe_python(code: str) -> str:
        validate_python_ast(code)
        return await runner(code)

    return registry
