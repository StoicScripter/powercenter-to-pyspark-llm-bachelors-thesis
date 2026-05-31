"""
Filter 3: LLM-Antwort -> gespeichertes .py-Skript.
"""
import logging
import re
from pathlib import Path

logger = logging.getLogger(__name__)

# Regex um Python-Block zu finden, sonst Fallback auf ersten Code-Block
_PY_FENCE = re.compile(r"```python\s*\n(.*?)```", re.DOTALL)
_ANY_FENCE = re.compile(r"```[a-zA-Z0-9_-]*\s*\n(.*?)```", re.DOTALL)


def extract_python(raw):
    match = _PY_FENCE.search(raw)
    if match:
        return match.group(1).rstrip() + "\n"
    match = _ANY_FENCE.search(raw)
    if match:
        logger.warning("Kein ```python-Block gefunden, nutze erstbesten Codeblock.")
        return match.group(1).rstrip() + "\n"
    logger.warning("Keinen Codeblock gefunden, speichere gesamte Antwort.")
    return raw.rstrip() + "\n"


def save(scenario, code, out_dir):
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    target = out_dir / f"{scenario}.py"
    target.write_text(code, encoding="utf-8")
    logger.info("Codegen: geschrieben nach %s (%d Zeilen)", target, code.count("\n"))
    return target
