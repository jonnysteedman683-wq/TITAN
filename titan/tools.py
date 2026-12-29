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


class ToolFailed(Exception):
    """Raised by a tool handler that ran but did not succeed.

    The registry reports it as ``ok: False`` and keeps ``result`` so the
    caller can still see what the tool produced.
    """

    def __init__(
        self, message: str, *, error_type: str = "tool_failed", result: Any = None
    ) -> None:
        super().__init__(message)
        self.error_type = error_type
        self.result = result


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
        except ToolFailed as exc:
            return {
                "ok": False,
                "error": str(exc),
                "error_type": exc.error_type,
                "result": exc.result,
            }
        except asyncio.TimeoutError:
            return {
                "ok": False,
                "error": f"Tool '{name}' timed out after {spec.timeout_s}s",
                "error_type": "timeout",
                "retryable": True,
            }
        except Exception as exc:
            return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


SANDBOX_TIMEOUT_S = 4.0
# Each of stdout and stderr is capped; the child is killed once it writes more.
MAX_SANDBOX_OUTPUT_BYTES = int(
    os.environ.get("TITAN_PYTHON_SANDBOX_MAX_OUTPUT", str(64 * 1024))
)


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


class _OutputLimitExceeded(Exception):
    pass


async def _read_capped(stream: asyncio.StreamReader, limit: int) -> bytes:
    chunks: list[bytes] = []
    size = 0
    while True:
        chunk = await stream.read(65536)
        if not chunk:
            return b"".join(chunks)
        size += len(chunk)
        if size > limit:
            raise _OutputLimitExceeded
        chunks.append(chunk)


async def _communicate_bounded(
    process: asyncio.subprocess.Process,
    *,
    timeout_s: float,
    limit: int,
) -> tuple[bytes, bytes, bool]:
    """Collect output without buffering more than ``limit`` bytes per stream.

    Returns ``(stdout, stderr, truncated)``. Raises ``asyncio.TimeoutError``
    when the process outlives ``timeout_s``. The caller must kill the process
    on any exception, including cancellation.
    """
    assert process.stdout is not None and process.stderr is not None
    readers = asyncio.gather(
        _read_capped(process.stdout, limit),
        _read_capped(process.stderr, limit),
    )
    try:
        stdout, stderr = await asyncio.wait_for(readers, timeout=timeout_s)
    except _OutputLimitExceeded:
        return b"", b"", True
    await asyncio.wait_for(process.wait(), timeout=timeout_s)
    return stdout, stderr, False


async def _kill_and_reap(
    process: asyncio.subprocess.Process, *, process_group: bool = False
) -> None:
    if process.returncode is None:
        try:
            if process_group and os.name == "posix":
                os.killpg(os.getpgid(process.pid), 9)
            else:
                process.kill()
        except (ProcessLookupError, PermissionError):
            try:
                process.kill()
            except ProcessLookupError:
                pass
    try:
        await asyncio.wait_for(process.wait(), timeout=2.0)
    except asyncio.TimeoutError:
        pass


def _sandbox_payload(
    returncode: int | None, stdout: bytes, stderr: bytes, truncated: bool
) -> str:
    stderr_text = stderr.decode("utf-8", errors="replace").strip()
    if truncated:
        stderr_text = (
            f"Output exceeded {MAX_SANDBOX_OUTPUT_BYTES} bytes; process killed"
        )
    return json.dumps(
        {
            "exit_code": -9 if truncated else returncode,
            "stdout": stdout.decode("utf-8", errors="replace").strip(),
            "stderr": stderr_text,
        }
    )


async def _run_python_subprocess(code: str) -> str:
    """Run Python code in a subprocess on the host.

    This is NOT an isolation boundary: the code runs as the service account.
    It is only for local smoke tests and must be enabled explicitly with
    TITAN_ALLOW_UNSAFE_SUBPROCESS_SANDBOX=1.

    Measures:
    - Runs in a temporary working directory (no access to repo files)
    - Minimal environment variables (no PATH, HOME, etc.)
    - New session/process group for clean termination
    - Resource limits on CPU, memory, file size, processes, file descriptors
    - Capped output, and the child is killed on timeout or cancellation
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
            stdout, stderr, truncated = await _communicate_bounded(
                process,
                timeout_s=SANDBOX_TIMEOUT_S,
                limit=MAX_SANDBOX_OUTPUT_BYTES,
            )
        except BaseException:
            # Timeout, cancellation or any other error: never leave the
            # child running.
            await _kill_and_reap(process, process_group=True)
            raise
        if truncated:
            await _kill_and_reap(process, process_group=True)
        return _sandbox_payload(process.returncode, stdout, stderr, truncated)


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
        "--memory-swap",
        os.environ.get("TITAN_PYTHON_SANDBOX_MEMORY", "128m"),
        "--cpus",
        os.environ.get("TITAN_PYTHON_SANDBOX_CPUS", "0.5"),
        "--pids-limit",
        "32",
        "--ulimit",
        "fsize=1048576:1048576",
        "--tmpfs",
        "/tmp:rw,noexec,nosuid,size=16m",
        # Environment flags are options and must come before the image.
        # Placed after it, Docker treats "-e" as the container command.
        "-e",
        "PYTHONDONTWRITEBYTECODE=1",
        "-e",
        "PYTHONNOUSERSITE=1",
        "-e",
        "PYTHONPATH=",
        "-e",
        "PYTHONHOME=",
        os.environ.get("TITAN_PYTHON_SANDBOX_IMAGE", "python:3.12-slim"),
        "python",
        "-I",
        "-S",
        "-c",
        code,
    ]


async def _remove_container(container_name: str) -> None:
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
            await asyncio.wait_for(cleanup.wait(), timeout=2.0)
        except asyncio.TimeoutError:
            cleanup.kill()
            await cleanup.wait()
    except Exception:
        pass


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
        stdout, stderr, truncated = await _communicate_bounded(
            process,
            timeout_s=SANDBOX_TIMEOUT_S,
            limit=MAX_SANDBOX_OUTPUT_BYTES,
        )
    except BaseException:
        # Killing the docker client does not stop the container, so remove
        # it explicitly on timeout, cancellation or any other error.
        await _kill_and_reap(process)
        await asyncio.shield(_remove_container(container_name))
        raise
    if truncated:
        await _kill_and_reap(process)
        await _remove_container(container_name)
    return _sandbox_payload(process.returncode, stdout, stderr, truncated)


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
        if os.environ.get("TITAN_ALLOW_UNSAFE_SUBPROCESS_SANDBOX") != "1":
            raise ValueError(
                "TITAN_PYTHON_SANDBOX=subprocess runs code on the host without "
                "isolation; set TITAN_ALLOW_UNSAFE_SUBPROCESS_SANDBOX=1 to "
                "allow it for local smoke tests"
            )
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
        output = await runner(code)
        payload = json.loads(output)
        exit_code = payload.get("exit_code") if isinstance(payload, dict) else None
        if exit_code != 0:
            raise ToolFailed(
                f"Python exited with status {exit_code}",
                error_type="nonzero_exit",
                result=output,
            )
        return output

    return registry
