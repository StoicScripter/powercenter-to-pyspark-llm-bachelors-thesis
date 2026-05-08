from __future__ import annotations

from pathlib import Path

import pytest

from src.parser.parser import parse


def test_parse_minimal_mapping(fixtures_dir: Path) -> None:
    mapping = parse(fixtures_dir / "minimal_mapping.xml")

    assert mapping.name == "m_DimCustomer"
    assert len(mapping.sources) == 1
    assert mapping.sources[0].name == "Customer"
    assert {f.name for f in mapping.sources[0].fields} == {"CustomerID", "FirstName"}

    assert len(mapping.targets) == 1
    assert mapping.targets[0].name == "DimCustomer"

    assert len(mapping.transformations) == 1
    tr = mapping.transformations[0]
    assert tr.type == "Expression"
    assert "CustomerAlternateKey" in tr.expressions
    assert "LPAD" in tr.expressions["CustomerAlternateKey"]

    assert len(mapping.connectors) == 3
    assert any(
        c.from_instance == "Customer" and c.to_instance == "EXP_BuildKey"
        for c in mapping.connectors
    )


def test_parse_missing_file(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        parse(tmp_path / "does_not_exist.xml")


def test_to_dict_serializable(fixtures_dir: Path) -> None:
    import json

    mapping = parse(fixtures_dir / "minimal_mapping.xml")
    payload = json.dumps(mapping.to_dict(), default=str)
    assert "m_DimCustomer" in payload
