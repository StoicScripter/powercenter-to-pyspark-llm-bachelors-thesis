"""Filter 2: PowerCenterMapping + Prompt -> LLM-Antwort.

Wrapper um anthropic-SDK mit Retry/Backoff. Speichert vollstaendige Request-
und Response-Payloads als JSON fuer Reproduzierbarkeit (Kapitel 5).
"""
from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import anthropic
from dotenv import load_dotenv

from src.parser.models import PowerCenterMapping

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LLMResponse:
    raw: str
    request: dict[str, Any]
    response: dict[str, Any]


@dataclass
class AnthropicClient:
    model: str = "claude-sonnet-4-5"
    temperature: float = 0.0
    max_tokens: int = 8192
    max_retries: int = 3
    backoff_base_seconds: float = 1.0
    api_key: str | None = None
    _client: anthropic.Anthropic = field(init=False)

    def __post_init__(self) -> None:
        load_dotenv()
        key = self.api_key or os.environ.get("ANTHROPIC_API_KEY")
        if not key:
            raise RuntimeError(
                "ANTHROPIC_API_KEY nicht gesetzt (siehe .env.example)."
            )
        self._client = anthropic.Anthropic(api_key=key)

    def generate(self, system_prompt: str, user_prompt: str) -> LLMResponse:
        request = {
            "model": self.model,
            "temperature": self.temperature,
            "max_tokens": self.max_tokens,
            "system": system_prompt,
            "messages": [{"role": "user", "content": user_prompt}],
        }
        response = self._call_with_retry(request)
        raw = "".join(
            block.text
            for block in response.content
            if getattr(block, "type", None) == "text"
        )
        return LLMResponse(
            raw=raw,
            request=request,
            response=response.model_dump(),
        )

    def _call_with_retry(self, request: dict[str, Any]) -> Any:
        last_exc: Exception | None = None
        for attempt in range(self.max_retries):
            try:
                return self._client.messages.create(**request)
            except (
                anthropic.RateLimitError,
                anthropic.APIConnectionError,
            ) as exc:
                last_exc = exc
                wait = self.backoff_base_seconds * (2 ** attempt)
                logger.warning(
                    "LLM call failed (attempt %d/%d): %s. Retry in %.1fs",
                    attempt + 1,
                    self.max_retries,
                    exc,
                    wait,
                )
                time.sleep(wait)
        assert last_exc is not None
        raise last_exc


def generate(
    mapping: PowerCenterMapping,
    system_prompt: str,
    migration_prompt_template: str,
    client: AnthropicClient,
) -> LLMResponse:
    """Convenience-Funktion: rendert den Prompt mit dem Mapping als JSON."""
    mapping_json = json.dumps(mapping.to_dict(), indent=2, default=str)
    user_prompt = migration_prompt_template.replace("{{MAPPING}}", mapping_json)
    return client.generate(system_prompt=system_prompt, user_prompt=user_prompt)


def persist_request_response(response: LLMResponse, report_dir: Path) -> None:
    report_dir.mkdir(parents=True, exist_ok=True)
    (report_dir / "request.json").write_text(
        json.dumps(response.request, indent=2, default=str), encoding="utf-8"
    )
    (report_dir / "response.json").write_text(
        json.dumps(response.response, indent=2, default=str), encoding="utf-8"
    )
