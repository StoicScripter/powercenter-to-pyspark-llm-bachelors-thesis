"""Filter 4b: Vergleich Actual (PySpark-Output) gegen Ground Truth.

Implementiert die Stufen 2 und 3 des dreistufigen Evaluationsmodells aus
Kapitel 3.3 der Bachelorthesis:

  Stufe 1 (Laufzeit):       runner.py (subprocess-Exit-Code != 0 -> Abbruch)
  Stufe 2 (Quantitativ):    Zeilenanzahl + SUM/MIN/MAX auf numerische Spalten
  Stufe 3 (Feldweise):      symmetrische Differenz via DataFrame.subtract()

Normalisierung vor dem Vergleich:
  - Whitelist-Spalten aus scenarios.yaml
  - Sortierung nach business_key (fachlicher Schluessel, nicht Surrogat)
  - Numerische Spalten auf gemeinsame Praezision gerundet (Default 6)
  - Strings: trim()
"""
import logging
import os
from pathlib import Path

from pyspark.sql import SparkSession

from src.evaluation.runner import _inject_java_compat
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    TimestampType,
)

logger = logging.getLogger(__name__)

_NUMERIC_TYPES = (DoubleType, FloatType, DecimalType, IntegerType, LongType, ShortType)


def compare(actual_path, expected_path, scenario_cfg, spark=None):
    own_session = spark is None
    if spark is None:
        spark = _build_spark()
    try:
        whitelist = list(scenario_cfg["whitelist"])
        business_key = list(scenario_cfg["business_key"])
        precision = int(scenario_cfg.get("numeric_precision", 6))

        actual = _normalize(_read(spark, actual_path), whitelist, business_key, precision)
        expected = _normalize(_read(spark, expected_path), whitelist, business_key, precision)

        # Stufe 2: Quantitativer Abgleich (Zeilenanzahl + Aggregate)
        n_actual = actual.count()
        n_expected = expected.count()
        aggregates = _aggregate_diff(actual, expected)
        aggregates_match = all(a["matches"] for a in aggregates.values())

        # Stufe 3: Feldweiser Abgleich via subtract
        extra_df = actual.subtract(expected)
        missing_df = expected.subtract(actual)
        n_extra = extra_df.count()
        n_missing = missing_df.count()

        passed = (
            n_actual == n_expected
            and aggregates_match
            and n_extra == 0
            and n_missing == 0
        )

        mismatched = []
        if not passed:
            # TimestampType-Spalten vor collect() in Strings casten:
            # PySpark deserialisiert Timestamps via datetime.fromtimestamp,
            # was auf Windows fuer Jahre jenseits ~3000 (SCD-Highdate
            # 9999-12-31) mit OSError abbricht.
            mismatched = (
                [{"diff": "extra_in_actual", **row.asDict(recursive=True)}
                 for row in _stringify_timestamps(extra_df).collect()]
                + [{"diff": "missing_in_actual", **row.asDict(recursive=True)}
                   for row in _stringify_timestamps(missing_df).collect()]
            )

        return {
            "passed": passed,
            "row_count_actual": n_actual,
            "row_count_expected": n_expected,
            "aggregates": aggregates,
            "extra_in_actual": n_extra,
            "missing_in_actual": n_missing,
            "mismatched_rows": mismatched,
        }
    finally:
        if own_session:
            spark.stop()


def _build_spark():
    from delta import configure_spark_with_delta_pip

    _inject_java_compat(os.environ)
    builder = (
        SparkSession.builder
        .master("local[*]")
        .appName("comparator")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def _read(spark, path):
    """Liest Delta-Tabelle, wenn `_delta_log/` vorhanden ist, sonst Parquet.

    Damit funktioniert der Vergleich sowohl gegen den vom LLM erzeugten
    Delta-Output (`output/results/<scenario>/`) als auch gegen Parquet-Ground-
    Truth aus PowerCenter (`data/ground_truth/<table>/`).
    """
    p = Path(str(path))
    if (p / "_delta_log").is_dir():
        logger.info("Comparator: lese Delta-Tabelle aus %s", p)
        return spark.read.format("delta").load(str(p))
    logger.info("Comparator: lese Parquet aus %s", p)
    return spark.read.parquet(str(p))


def _stringify_timestamps(df):
    for f_ in df.schema.fields:
        if isinstance(f_.dataType, TimestampType):
            df = df.withColumn(f_.name, F.col(f_.name).cast(StringType()))
    return df


def _normalize(df, whitelist, business_key, precision):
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


def _aggregate_diff(actual, expected):
    numeric_cols = [
        f_.name for f_ in actual.schema.fields
        if isinstance(f_.dataType, _NUMERIC_TYPES)
    ]
    result = {}
    if not numeric_cols:
        return result

    agg_exprs = []
    for col in numeric_cols:
        agg_exprs.extend([
            F.sum(col).alias(f"{col}__sum"),
            F.min(col).alias(f"{col}__min"),
            F.max(col).alias(f"{col}__max"),
        ])
    a_row = actual.agg(*agg_exprs).collect()[0].asDict()
    e_row = expected.agg(*agg_exprs).collect()[0].asDict()

    for col in numeric_cols:
        result[col] = {
            op: {
                "actual": a_row[f"{col}__{op}"],
                "expected": e_row[f"{col}__{op}"],
                "matches": a_row[f"{col}__{op}"] == e_row[f"{col}__{op}"],
            }
            for op in ("sum", "min", "max")
        }
        result[col]["matches"] = all(
            result[col][op]["matches"] for op in ("sum", "min", "max")
        )
    return result
