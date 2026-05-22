"""Normalize SSMS-Export-Typabweichungen zu XML-deklarierten Typen.

Der SSMS "Save Results As"-Export hat zwei systematische Typabweichungen
gegenueber den DATATYPE-Deklarationen in den PowerCenter-XMLs verursacht:

1. money/decimal-Spalten als Komma-formatierte Strings ("10,00") unter
   deutscher Locale. Der generierte PySpark-Code castet (zu Recht) auf
   DECIMAL(19,4) und scheitert im ANSI-Modus an "10,00".
2. Integer-Surrogatschluessel (z.B. ProductKey) als double (float64),
   weil SSMS alles Numerische ohne expliziten Typ als float liefert.
   Der generierte Code deklariert das Zielschema mit IntegerType, beim
   Delta-Append schlaegt der Schema-Merge double vs. int32 fehl.

Dieses Skript konvertiert die betroffenen Spalten einmalig und
ueberschreibt die Parquet-Dateien. Idempotent: bereits konvertierte
Spalten werden uebersprungen.
"""

from __future__ import annotations

import logging
from decimal import Decimal, InvalidOperation
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

DECIMAL_COLUMNS: dict[str, list[str]] = {
    "data/source/Product.parquet": ["StandardCost", "ListPrice", "Weight"],
    "data/source/Product_original.parquet": ["StandardCost", "ListPrice", "Weight"],
    "data/source/SalesOrderDetail.parquet": ["UnitPrice", "UnitPriceDiscount"],
    "data/source/SalesOrderHeader.parquet": ["SubTotal", "TaxAmt", "Freight", "TotalDue"],
    "data/ground_truth/DimProduct.parquet": ["ListPrice"],
    "data/initial_state/DimProduct.parquet": ["ListPrice"],
}

INTEGER_COLUMNS: dict[str, list[str]] = {
    "data/ground_truth/DimProduct.parquet": ["ProductKey"],
    "data/initial_state/DimProduct.parquet": ["ProductKey"],
}

DECIMAL_TYPE = pa.decimal128(19, 4)
INTEGER_TYPE = pa.int32()
NULL_SENTINELS = {"", "NULL", "null"}


def _parse(value: object) -> Decimal | None:
    if value is None:
        return None
    s = str(value).strip()
    if s in NULL_SENTINELS:
        return None
    s = s.replace(",", ".")
    try:
        return Decimal(s)
    except InvalidOperation as exc:
        raise ValueError(f"cannot parse {value!r} as decimal") from exc


def _convert_to_decimal(arr: pa.Array) -> pa.Array:
    return pa.array([_parse(v) for v in arr.to_pylist()], type=DECIMAL_TYPE)


def _normalize_decimal(table: pa.Table, col: str, path_name: str) -> pa.Table | None:
    field = table.schema.field(col)
    if pa.types.is_decimal(field.type):
        logger.info("%s::%s already decimal — skipping", path_name, col)
        return None
    if not pa.types.is_string(field.type):
        logger.warning(
            "%s::%s is %s (not string) — skipping", path_name, col, field.type
        )
        return None
    idx = table.column_names.index(col)
    new_arr = _convert_to_decimal(table.column(col))
    logger.info("converted %s::%s string → decimal(19,4)", path_name, col)
    return table.set_column(idx, pa.field(col, DECIMAL_TYPE), new_arr)


def _normalize_integer(table: pa.Table, col: str, path_name: str) -> pa.Table | None:
    field = table.schema.field(col)
    if pa.types.is_integer(field.type):
        logger.info("%s::%s already integer — skipping", path_name, col)
        return None
    if not pa.types.is_floating(field.type):
        logger.warning(
            "%s::%s is %s (not float) — skipping", path_name, col, field.type
        )
        return None
    idx = table.column_names.index(col)
    new_arr = table.column(col).cast(INTEGER_TYPE)  # ganze Zahlen, kein Datenverlust
    logger.info("converted %s::%s %s → int32", path_name, col, field.type)
    return table.set_column(idx, pa.field(col, INTEGER_TYPE), new_arr)


def normalize_file(
    path: Path, decimal_cols: list[str], integer_cols: list[str]
) -> bool:
    table = pq.read_table(path)
    changed = False

    for col, normalize in [(c, _normalize_decimal) for c in decimal_cols] + \
                          [(c, _normalize_integer) for c in integer_cols]:
        if col not in table.column_names:
            logger.warning("column %s not in %s — skipping", col, path.name)
            continue
        new_table = normalize(table, col, path.name)
        if new_table is not None:
            table = new_table
            changed = True

    if changed:
        pq.write_table(table, path)
    return changed


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    root = Path(__file__).resolve().parents[1]
    all_paths = sorted(set(DECIMAL_COLUMNS) | set(INTEGER_COLUMNS))
    for rel in all_paths:
        path = root / rel
        if not path.exists():
            logger.warning("missing: %s — skipping", path)
            continue
        if not normalize_file(
            path,
            DECIMAL_COLUMNS.get(rel, []),
            INTEGER_COLUMNS.get(rel, []),
        ):
            logger.info("no changes: %s", rel)


if __name__ == "__main__":
    main()
