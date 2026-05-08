"""Filter 3: LLM-Antwort -> persistiertes .py-Skript.

Sucht den ersten ```python ...``` Codeblock in der Antwort. Faellt auf den
ersten generischen ```...```-Block zurueck, falls kein python-Tag vorhanden
ist. Existiert kein Fence, wird die gesamte Antwort persistiert (mit WARN).
"""
from __future__ import annotations

import logging
import re
from pathlib import Path

logger = logging.getLogger(__name__)

_PY_FENCE = re.compile(r"```python\s*\n(.*?)```", re.DOTALL)
_ANY_FENCE = re.compile(r"```[a-zA-Z0-9_-]*\s*\n(.*?)```", re.DOTALL)


def extract_python(raw: str) -> str:
    match = _PY_FENCE.search(raw)
    if match:
        return match.group(1).rstrip() + "\n"
    match = _ANY_FENCE.search(raw)
    if match:
        logger.warning("Kein ```python-Fence gefunden, nutze ersten generischen Fence.")
        return match.group(1).rstrip() + "\n"
    logger.warning("Keinen Codeblock gefunden, persistiere gesamte Antwort.")
    return raw.rstrip() + "\n"


def persist(scenario: str, code: str, out_dir: Path) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    target = out_dir / f"{scenario}.py"
    target.write_text(code, encoding="utf-8")
    logger.info("Codegen: geschrieben nach %s (%d Zeilen)", target, code.count("\n"))
    return target
