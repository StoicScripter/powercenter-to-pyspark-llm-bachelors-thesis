"""Normalize SSMS-exported money columns to proper decimal type.

Der SSMS "Save Results As"-Export hat unter deutscher Locale alle
money/decimal-Spalten als Komma-formatierte Strings ("10,00") geschrieben.
Das PowerCenter-XML deklariert dieselben Spalten als money/decimal(19,4),
weshalb der generierte PySpark-Code (zu Recht) auf DECIMAL(19,4) castet
und im ANSI-Modus an "10,00" scheitert.

Dieses Skript konvertiert die betroffenen String-Spalten einmalig in
echte decimal(19,4)-Spalten und ueberschreibt die Parquet-Dateien.
Idempotent: bereits konvertierte Spalten werden uebersprungen.
"""

from __future__ import annotations

import logging
from decimal import Decimal, InvalidOperation
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

FILES_TO_NORMALIZE: dict[str, list[str]] = {
    "data/source/Product.parquet": ["StandardCost", "ListPrice", "Weight"],
    "data/source/Product_original.parquet": ["StandardCost", "ListPrice", "Weight"],
    "data/source/SalesOrderDetail.parquet": ["UnitPrice", "UnitPriceDiscount"],
    "data/source/SalesOrderHeader.parquet": ["SubTotal", "TaxAmt", "Freight", "TotalDue"],
    "data/ground_truth/DimProduct.parquet": ["ListPrice"],
    "data/initial_state/DimProduct.parquet": ["ListPrice"],
}

DECIMAL_TYPE = pa.decimal128(19, 4)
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


def _convert_column(arr: pa.Array) -> pa.Array:
    return pa.array([_parse(v) for v in arr.to_pylist()], type=DECIMAL_TYPE)


def normalize_file(path: Path, columns: list[str]) -> bool:
    table = pq.read_table(path)
    changed = False
    for col in columns:
        if col not in table.column_names:
            logger.warning("column %s not in %s — skipping", col, path.name)
            continue
        field = table.schema.field(col)
        if pa.types.is_decimal(field.type):
            logger.info("%s::%s already decimal — skipping", path.name, col)
            continue
        if not pa.types.is_string(field.type):
            logger.warning(
                "%s::%s is %s (not string) — skipping", path.name, col, field.type
            )
            continue
        idx = table.column_names.index(col)
        new_arr = _convert_column(table.column(col))
        table = table.set_column(idx, pa.field(col, DECIMAL_TYPE), new_arr)
        changed = True
        logger.info("converted %s::%s string → decimal(19,4)", path.name, col)

    if changed:
        pq.write_table(table, path)
    return changed


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    root = Path(__file__).resolve().parents[1]
    for rel, cols in FILES_TO_NORMALIZE.items():
        path = root / rel
        if not path.exists():
            logger.warning("missing: %s — skipping", path)
            continue
        if not normalize_file(path, cols):
            logger.info("no changes: %s", rel)


if __name__ == "__main__":
    main()
