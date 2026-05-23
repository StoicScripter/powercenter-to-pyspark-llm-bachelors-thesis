#Filter 2: Metadaten + Prompt in LLM-Request einspeisen, um Code über Antwort zu generieren.
import json
import logging
import os
import time
from pathlib import Path

import anthropic
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

# Modellaufruf mit exponentiellem Backoff bei Rate Limits oder Verbindungsfehlern, um Robustheit zu erhöhen.
def _call_with_retry(client, request, max_retries, backoff_base_seconds):
    last_exc = None
    for attempt in range(max_retries):
        try:
            return client.messages.create(**request)
        except (anthropic.RateLimitError, anthropic.APIConnectionError) as exc:
            last_exc = exc
            wait = backoff_base_seconds * (2 ** attempt)
            logger.warning("LLM call failed (attempt %d/%d): %s. Retry in %.1fs",
                           attempt + 1, max_retries, exc, wait)
            time.sleep(wait)
    raise last_exc


def generate(
    mapping,
    system_prompt,
    migration_prompt_template,
    source_dir,
    target_dir,
    model="claude-opus-4-7",
    max_tokens=16384,
    max_retries=3,
    backoff_base_seconds=1.0,
    api_key=None,
):
    # Umgebungsvariable laden (API-Key für Anthropic-Client)
    load_dotenv()
    key = api_key or os.environ.get("ANTHROPIC_API_KEY")
    if not key:
        raise RuntimeError("ANTHROPIC_API_KEY nicht gesetzt (siehe .env.example).")

    # Prompt aus Template konstruieren
    client = anthropic.Anthropic(api_key=key)
    mapping_json = json.dumps(mapping, indent=2, default=str)
    user_prompt = (
        migration_prompt_template
        .replace("{{MAPPING}}", mapping_json)
        .replace("{{SOURCE_DIR}}", str(source_dir).replace("\\", "/"))
        .replace("{{TARGET_DIR}}", str(target_dir).replace("\\", "/"))
    )
    request = {
        "model": model,
        "max_tokens": max_tokens,
        "system": system_prompt,
        "messages": [{"role": "user", "content": user_prompt}],
    }

    response = _call_with_retry(client, request, max_retries, backoff_base_seconds)
    raw = "".join(
        block.text for block in response.content
        if getattr(block, "type", None) == "text"
    )
    return {
        "raw": raw,
        "request": request,
        "response": response.model_dump(),
    }


def save_request_response(response, report_dir):
    report_dir = Path(report_dir)
    report_dir.mkdir(parents=True, exist_ok=True)
    (report_dir / "request.json").write_text(
        json.dumps(response["request"], indent=2, default=str), encoding="utf-8"
    )
    (report_dir / "response.json").write_text(
        json.dumps(response["response"], indent=2, default=str), encoding="utf-8"
    )
