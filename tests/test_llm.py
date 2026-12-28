import pytest

from titan.llm import (
    FallbackLLMProvider,
    _extract_json_object,
    build_llm_provider,
)


def test_extract_json_object_accepts_fenced_nested_decision() -> None:
    raw = '```json\n{"action":"tool","name":"run_safe_python","args":{"code":"print(1)"}}\n```'

    decision = _extract_json_object(raw)

    assert decision["action"] == "tool"
    assert decision["args"]["code"] == "print(1)"


def test_extract_json_object_rejects_invalid_action() -> None:
    with pytest.raises(ValueError):
        _extract_json_object('{"action":"unknown"}')


async def test_fallback_provider_uses_secondary_after_failure() -> None:
    class Primary:
        async def decide(self, *args):
            raise RuntimeError("primary unavailable")

    class Secondary:
        async def decide(self, *args):
            return {"action": "final", "content": "fallback"}

    provider = FallbackLLMProvider(Primary(), Secondary())

    result = await provider.decide("system", [], [])

    assert result == {"action": "final", "content": "fallback"}


async def test_build_provider_uses_local_compatible_endpoint(monkeypatch) -> None:
    monkeypatch.setenv("TITAN_LLM_PROVIDER", "ollama")
    monkeypatch.setenv("TITAN_LLM_FALLBACK", "")
    monkeypatch.setenv("OPENAI_BASE_URL", "http://localhost:11434/v1")

    provider = build_llm_provider()
    await provider.aclose()

    assert provider.base_url == "http://localhost:11434/v1"
