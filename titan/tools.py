from __future__ import annotations

import asyncio
import json
import sys
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from .governance import validate_python_ast

ToolFunc = Callable[..., Awaitable[Any]]


@dataclass(slots=True)
class ToolSpec:
    name: str
    description: str
    handler: ToolFunc
    timeout_s: float = 15.0


class ToolRegistry:
    def __init__(self) -> None:
        self._tools: dict[str, ToolSpec] = {}

    def register(
        self, name: str, description: str, timeout_s: float = 15.0
    ) -> Callable[[ToolFunc], ToolFunc]:
        def decorator(fn: ToolFunc) -> ToolFunc:
            self._tools[name] = ToolSpec(
                name=name,
                description=description,
                handler=fn,
                timeout_s=timeout_s,
            )
            return fn

        return decorator

    def list_schemas(self) -> list[dict[str, str]]:
        return [
            {"name": tool.name, "description": tool.description}
            for tool in self._tools.values()
        ]

    async def execute(
        self, name: str, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        spec = self._tools.get(name)
        if spec is None:
            return {"ok": False, "error": f"Unknown tool: {name}"}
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


def build_default_registry() -> ToolRegistry:
    registry = ToolRegistry()

    @registry.register(
        name="run_safe_python",
        description="Execute AST-validated pure Python computation in an isolated subprocess.",
        timeout_s=5.0,
    )
    async def run_safe_python(code: str) -> str:
        validate_python_ast(code)
        process = await asyncio.create_subprocess_exec(
            sys.executable or "python3",
            "-I",
            "-c",
            code,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(
                process.communicate(), timeout=4.0
            )
        except asyncio.TimeoutError:
            process.kill()
            await process.communicate()
            raise RuntimeError("Subprocess execution timed out.") from None
        return json.dumps(
            {
                "exit_code": process.returncode,
                "stdout": stdout.decode("utf-8", errors="replace").strip(),
                "stderr": stderr.decode("utf-8", errors="replace").strip(),
            }
        )

    return registry
