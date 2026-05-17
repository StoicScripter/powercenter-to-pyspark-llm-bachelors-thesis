"""Filter 4b: Vergleich Actual (PySpark-Output) gegen Ground Truth.

Normalisierung:
  1. Whitelist-Spalten aus scenarios.yaml
  2. Sortierung nach business_key
  3. Numerische Spalten runden
  4. Strings trimmen

Vergleich: Zeilenanzahl + feldweise Gleichheit via df.subtract.
Ergebnis als dict.
"""
import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, DoubleType, FloatType, StringType

logger = logging.getLogger(__name__)


def compare(actual_path, expected_path, scenario_cfg, spark=None):
    own_session = spark is None
    if spark is None:
        spark = (
            SparkSession.builder
            .master("local[*]")
            .appName("comparator")
            .getOrCreate()
        )
    try:
        whitelist = list(scenario_cfg["whitelist"])
        business_key = list(scenario_cfg["business_key"])
        precision = int(scenario_cfg.get("numeric_precision", 6))

        actual = _normalize(spark.read.parquet(str(actual_path)), whitelist, business_key, precision)
        expected = _normalize(spark.read.parquet(str(expected_path)), whitelist, business_key, precision)

        n_actual = actual.count()
        n_expected = expected.count()

        extra = actual.subtract(expected)
        missing = expected.subtract(actual)
        n_extra = extra.count()
        n_missing = missing.count()

        passed = n_actual == n_expected and n_extra == 0 and n_missing == 0

        mismatched = []
        if not passed:
            sample = extra.limit(20).collect() + missing.limit(20).collect()
            mismatched = [row.asDict(recursive=True) for row in sample[:20]]

        return {
            "passed": passed,
            "row_count_actual": n_actual,
            "row_count_expected": n_expected,
            "mismatched_rows": mismatched,
            "extra_in_actual": n_extra,
            "missing_in_actual": n_missing,
        }
    finally:
        if own_session:
            spark.stop()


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
