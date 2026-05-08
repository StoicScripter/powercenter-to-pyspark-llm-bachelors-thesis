"""Filter 4a: Generiertes Skript ausfuehren.

Subprocess-Aufruf des LLM-generierten .py-Skripts. Das Skript muss die
Konvention einhalten:
  - Liest Quelldaten aus $SOURCE_DIR (Parquet pro Tabelle)
  - Schreibt Zieldaten nach $OUTPUT_DIR (Parquet)
"""
from __future__ import annotations

import logging
import os
import subprocess
import sys
from pathlib import Path

logger = logging.getLogger(__name__)


def run_generated(
    script: Path,
    source_dir: Path,
    output_dir: Path,
    timeout_seconds: int = 600,
) -> Path:
    if not script.exists():
        raise FileNotFoundError(f"Generiertes Skript nicht gefunden: {script}")
    output_dir.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env["SOURCE_DIR"] = str(source_dir.resolve())
    env["OUTPUT_DIR"] = str(output_dir.resolve())
    env["PYSPARK_PYTHON"] = sys.executable

    logger.info("Runner: starte %s (SOURCE=%s, OUTPUT=%s)", script, source_dir, output_dir)
    result = subprocess.run(
        [sys.executable, str(script)],
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout_seconds,
    )
    if result.returncode != 0:
        logger.error("Runner: Skript-Fehler (rc=%d)\nSTDOUT:\n%s\nSTDERR:\n%s",
                     result.returncode, result.stdout, result.stderr)
        raise RuntimeError(
            f"Generiertes Skript gescheitert (rc={result.returncode})."
        )
    logger.info("Runner: erfolgreich, Output unter %s", output_dir)
    return output_dir
