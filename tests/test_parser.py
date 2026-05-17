import json
from pathlib import Path

import pytest

from src.parser.parser import parse


def test_parse_minimal_mapping(fixtures_dir):
    mapping = parse(fixtures_dir / "minimal_mapping.xml")

    assert mapping["name"] == "m_DimCustomer"
    assert len(mapping["sources"]) == 1
    assert mapping["sources"][0]["name"] == "Customer"
    assert {f["name"] for f in mapping["sources"][0]["fields"]} == {"CustomerID", "FirstName"}

    assert len(mapping["targets"]) == 1
    assert mapping["targets"][0]["name"] == "DimCustomer"

    assert len(mapping["transformations"]) == 1
    tr = mapping["transformations"][0]
    assert tr["type"] == "Expression"
    assert "CustomerAlternateKey" in tr["expressions"]
    assert "LPAD" in tr["expressions"]["CustomerAlternateKey"]

    assert len(mapping["connectors"]) == 3
    assert any(
        c["from_instance"] == "Customer" and c["to_instance"] == "EXP_BuildKey"
        for c in mapping["connectors"]
    )


def test_parse_instances(fixtures_dir):
    mapping = parse(fixtures_dir / "minimal_mapping.xml")

    assert len(mapping["instances"]) == 3
    by_name = {i["name"]: i for i in mapping["instances"]}
    assert by_name["Customer"]["instance_type"] == "SOURCE"
    assert by_name["Customer"]["transformation_name"] == "Customer"
    assert by_name["EXP_BuildKey"]["instance_type"] == "TRANSFORMATION"
    assert by_name["EXP_BuildKey"]["transformation_type"] == "Expression"
    assert by_name["DimCustomer"]["instance_type"] == "TARGET"
    assert by_name["DimCustomer"]["transformation_type"] == "Target Definition"


def test_connector_has_instance_types(fixtures_dir):
    mapping = parse(fixtures_dir / "minimal_mapping.xml")

    connector = next(
        c for c in mapping["connectors"]
        if c["from_instance"] == "EXP_BuildKey" and c["to_instance"] == "DimCustomer"
    )
    assert connector["from_instance_type"] == "Expression"
    assert connector["to_instance_type"] == "Target Definition"


def test_parse_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        parse(tmp_path / "does_not_exist.xml")


def test_mapping_is_json_serializable(fixtures_dir):
    mapping = parse(fixtures_dir / "minimal_mapping.xml")
    payload = json.dumps(mapping, default=str)
    assert "m_DimCustomer" in payload
