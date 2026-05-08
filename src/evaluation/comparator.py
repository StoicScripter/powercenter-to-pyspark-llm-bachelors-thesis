"""Filter 4b: Vergleich Actual (PySpark-Output) gegen Ground Truth.

Normalisierungs-Pipeline (siehe CLAUDE.md):
  1. Whitelist-Spalten aus scenarios.yaml
  2. Sortierung nach business_key
  3. Numerische Spalten auf gemeinsame Praezision runden
  4. Strings trimmen (kein Casefold)

Vergleich: Zeilenanzahl + feldweise Gleichheit via df.subtract.
"""
from __future__ import annotations

import logging
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, DoubleType, FloatType, StringType

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class EvaluationResult:
    passed: bool
    row_count_actual: int
    row_count_expected: int
    mismatched_rows: list[dict[str, Any]] = field(default_factory=list)
    extra_in_actual: int = 0
    missing_in_actual: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def compare(
    actual_path: Path,
    expected_path: Path,
    scenario_cfg: dict[str, Any],
    spark: SparkSession | None = None,
) -> EvaluationResult:
    own_session = spark is None
    if spark is None:
        spark = (
            SparkSession.builder
            .master("local[*]")
            .appName("comparator")
            .getOrCreate()
        )
    try:
        whitelist: list[str] = list(scenario_cfg["whitelist"])
        business_key: list[str] = list(scenario_cfg["business_key"])
        precision: int = int(scenario_cfg.get("numeric_precision", 6))

        actual = _normalize(spark.read.parquet(str(actual_path)), whitelist, business_key, precision)
        expected = _normalize(spark.read.parquet(str(expected_path)), whitelist, business_key, precision)

        n_actual = actual.count()
        n_expected = expected.count()

        extra = actual.subtract(expected)
        missing = expected.subtract(actual)
        n_extra = extra.count()
        n_missing = missing.count()

        passed = n_actual == n_expected and n_extra == 0 and n_missing == 0

        mismatched: list[dict[str, Any]] = []
        if not passed:
            sample = extra.limit(20).collect() + missing.limit(20).collect()
            mismatched = [row.asDict(recursive=True) for row in sample[:20]]

        return EvaluationResult(
            passed=passed,
            row_count_actual=n_actual,
            row_count_expected=n_expected,
            mismatched_rows=mismatched,
            extra_in_actual=n_extra,
            missing_in_actual=n_missing,
        )
    finally:
        if own_session:
            spark.stop()


def _normalize(
    df: DataFrame, whitelist: list[str], business_key: list[str], precision: int
) -> DataFrame:
    missing = [c for c in whitelist if c not in df.columns]
    if missing:
        raise ValueError(f"Whitelist-Spalten fehlen im DataFrame: {missing}")
    df = df.select(*whitelist)
    for f_ in df.schema.fields:
        if isinstance(f_.dataType, (DoubleType, FloatType, DecimalType)):
            df = df.withColumn(f_.name, F.round(F.col(f_.name), precision))
        elif isinstance(f_.dataType, StringType):
            df = df.withColumn(f_.name, F.trim(F.col(f_.name)))
    return df.orderBy(*business_key)
