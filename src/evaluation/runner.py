"""
Filter 4: Generiertes Skript via subprocess ausführen.
Überprüfung auf Laufzeitfehler und Timeouts.
Bereitstellung von SOURCE_DIR und OUTPUT_DIR als Umgebungsvariablen für das Skript.
"""
import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path

logger = logging.getLogger(__name__)

"""
Hadoop 3.4 (Spark 4.x) ruft Subject.getSubject(AccessController.getContext()), was ab Java 24 standardmässig UnsupportedOperationException wirft. 
reaktiviert das alte Verhalten für Spark-Launcher und gestartete JVMs.
"""
_JAVA_COMPAT_OPT = "-Djava.security.manager=allow"


def _inject_java_compat(env):
    # Nur JAVA_TOOL_OPTIONS setzen: SPARK_SUBMIT_OPTS bricht auf Windows
    # spark-submit2.cmd am '='-Zeichen (loest unbeabsichtigt den `at`-Befehl aus).
    current = env.get("JAVA_TOOL_OPTIONS", "")
    if _JAVA_COMPAT_OPT not in current:
        env["JAVA_TOOL_OPTIONS"] = f"{current} {_JAVA_COMPAT_OPT}".strip()
    return env


def seed_output_dir(initial_state, output_dir):
    """
    Kopiert einen vorbereiteten Anfangsstand nach output_dir.

    Wird vor dem Skript-Lauf aufgerufen, um den Lookup-Strang in SCD-Mappings
    (Szenario 3) deterministisch herzustellen. Akzeptiert sowohl ein Delta-
    Verzeichnis (`_delta_log/` vorhanden) als auch einen Parquet-Ordner; im
    Parquet-Fall wird via Spark in Delta konvertiert, da der generierte Code
    `DeltaTable.forPath` auf dem Pfad nutzt.
    """
    initial_state = Path(initial_state)
    output_dir = Path(output_dir)
    if not initial_state.exists():
        raise FileNotFoundError(f"initial_state nicht gefunden: {initial_state}")

    if output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.parent.mkdir(parents=True, exist_ok=True)

    if (initial_state / "_delta_log").is_dir():
        logger.info("Runner: kopiere Delta-Initialstand %s -> %s", initial_state, output_dir)
        shutil.copytree(initial_state, output_dir)
    else:
        logger.info("Runner: konvertiere Parquet-Initialstand %s -> Delta %s",
                    initial_state, output_dir)
        _convert_parquet_to_delta(initial_state, output_dir)


def run_generated(script, source_dir, output_dir, timeout_seconds=600):
    script = Path(script)
    source_dir = Path(source_dir)
    output_dir = Path(output_dir)

    if not script.exists():
        raise FileNotFoundError(f"Generiertes Skript nicht gefunden: {script}")
    output_dir.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env["SOURCE_DIR"] = str(source_dir.resolve())
    env["OUTPUT_DIR"] = str(output_dir.resolve())
    env["PYSPARK_PYTHON"] = sys.executable
    _inject_java_compat(env)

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
        raise RuntimeError(f"Generiertes Skript gescheitert (rc={result.returncode}).")
    logger.info("Runner: erfolgreich, Output unter %s", output_dir)
    return output_dir


def _convert_parquet_to_delta(parquet_dir, delta_dir):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    _inject_java_compat(os.environ)
    builder = (
        SparkSession.builder
        .master("local[*]")
        .appName("seed-initial-state")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        (spark.read.parquet(str(parquet_dir))
              .write.format("delta").mode("overwrite").save(str(delta_dir)))
    finally:
        spark.stop()
