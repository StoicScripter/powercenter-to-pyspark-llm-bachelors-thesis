from __future__ import annotations

from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")

from src.evaluation.comparator import compare


SCENARIO_CFG = {
    "whitelist": ["CustomerAlternateKey", "FirstName", "Amount"],
    "business_key": ["CustomerAlternateKey"],
    "numeric_precision": 4,
}


def _write_parquet(spark, rows, path: Path) -> None:
    df = spark.createDataFrame(rows, schema=["CustomerAlternateKey", "FirstName", "Amount"])
    df.write.mode("overwrite").parquet(str(path))


def test_compare_passes_on_equal_data(spark, tmp_path: Path) -> None:
    rows = [("AW001", "Alice", 12.3456), ("AW002", "Bob", 99.0001)]
    _write_parquet(spark, rows, tmp_path / "actual")
    _write_parquet(spark, rows, tmp_path / "expected")

    result = compare(tmp_path / "actual", tmp_path / "expected", SCENARIO_CFG, spark=spark)
    assert result.passed
    assert result.row_count_actual == 2
    assert result.row_count_expected == 2
    assert result.mismatched_rows == []


def test_compare_detects_value_diff(spark, tmp_path: Path) -> None:
    actual = [("AW001", "Alice", 12.3456), ("AW002", "Robert", 99.0001)]
    expected = [("AW001", "Alice", 12.3456), ("AW002", "Bob", 99.0001)]
    _write_parquet(spark, actual, tmp_path / "actual")
    _write_parquet(spark, expected, tmp_path / "expected")

    result = compare(tmp_path / "actual", tmp_path / "expected", SCENARIO_CFG, spark=spark)
    assert not result.passed
    assert result.row_count_actual == result.row_count_expected == 2
    assert result.extra_in_actual == 1
    assert result.missing_in_actual == 1
    assert result.mismatched_rows


def test_compare_string_trim(spark, tmp_path: Path) -> None:
    actual = [("AW001", " Alice ", 1.0)]
    expected = [("AW001", "Alice", 1.0)]
    _write_parquet(spark, actual, tmp_path / "actual")
    _write_parquet(spark, expected, tmp_path / "expected")

    result = compare(tmp_path / "actual", tmp_path / "expected", SCENARIO_CFG, spark=spark)
    assert result.passed


def test_compare_numeric_rounding(spark, tmp_path: Path) -> None:
    actual = [("AW001", "Alice", 1.234567)]
    expected = [("AW001", "Alice", 1.234599)]  # diverges only past precision=4
    _write_parquet(spark, actual, tmp_path / "actual")
    _write_parquet(spark, expected, tmp_path / "expected")

    cfg = {**SCENARIO_CFG, "numeric_precision": 2}
    result = compare(tmp_path / "actual", tmp_path / "expected", cfg, spark=spark)
    assert result.passed
