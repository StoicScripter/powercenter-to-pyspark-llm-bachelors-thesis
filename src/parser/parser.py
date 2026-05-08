"""Filter 1: PowerCenter-XML -> PowerCenterMapping.

Standalone aufrufbar:  python -m src.parser.parser input/m_DimCustomer.xml

Das XML-Schema von PowerCenter ist proprietaer; dieser Parser deckt die
typischen Elemente <SOURCE>, <TARGET>, <TRANSFORMATION>, <CONNECTOR> ab.
Spezifische Transformations-Subtypen (Lookup, Aggregator, Joiner ...) werden
generisch ueber <TRANSFORMFIELD> + <TABLEATTRIBUTE> erfasst.
"""
from __future__ import annotations

import json
import logging
import sys
from pathlib import Path

from lxml import etree

from src.parser.models import (
    Connector,
    Field,
    PowerCenterMapping,
    Source,
    Target,
    Transformation,
)

logger = logging.getLogger(__name__)


def parse(xml_path: Path) -> PowerCenterMapping:
    """XML einlesen und in PowerCenterMapping ueberfuehren."""
    if not xml_path.exists():
        raise FileNotFoundError(f"XML nicht gefunden: {xml_path}")

    tree = etree.parse(str(xml_path))
    root = tree.getroot()
    mapping_el = root.find(".//MAPPING")
    if mapping_el is None:
        raise ValueError(f"Kein <MAPPING>-Element in {xml_path}.")

    name = mapping_el.get("NAME", xml_path.stem)
    folder_el = root.find(".//FOLDER")
    scope = folder_el if folder_el is not None else root

    sources = _parse_sources(scope)
    targets = _parse_targets(scope)
    transformations = _parse_transformations(mapping_el)
    connectors = _parse_connectors(mapping_el)

    logger.info(
        "Parser: mapping=%s sources=%d targets=%d transformations=%d connectors=%d",
        name,
        len(sources),
        len(targets),
        len(transformations),
        len(connectors),
    )
    return PowerCenterMapping(
        name=name,
        sources=tuple(sources),
        targets=tuple(targets),
        transformations=tuple(transformations),
        connectors=tuple(connectors),
    )


def _to_int(value: str | None) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except ValueError:
        return None


def _field_from_element(el: etree._Element, name_attr: str = "NAME") -> Field:
    return Field(
        name=el.get(name_attr, ""),
        datatype=el.get("DATATYPE", ""),
        precision=_to_int(el.get("PRECISION")),
        scale=_to_int(el.get("SCALE")),
        nullable=el.get("NULLABLE", "NULL").upper() != "NOTNULL",
    )


def _parse_sources(scope: etree._Element) -> list[Source]:
    sources: list[Source] = []
    for src_el in scope.findall(".//SOURCE"):
        fields = tuple(
            _field_from_element(f) for f in src_el.findall("./SOURCEFIELD")
        )
        sources.append(
            Source(
                name=src_el.get("NAME", ""),
                db_type=src_el.get("DATABASETYPE", ""),
                fields=fields,
            )
        )
    return sources


def _parse_targets(scope: etree._Element) -> list[Target]:
    targets: list[Target] = []
    for tgt_el in scope.findall(".//TARGET"):
        fields = tuple(
            _field_from_element(f) for f in tgt_el.findall("./TARGETFIELD")
        )
        targets.append(
            Target(
                name=tgt_el.get("NAME", ""),
                db_type=tgt_el.get("DATABASETYPE", ""),
                fields=fields,
            )
        )
    return targets


def _parse_transformations(mapping_el: etree._Element) -> list[Transformation]:
    transformations: list[Transformation] = []
    for tr_el in mapping_el.findall(".//TRANSFORMATION"):
        fields: list[Field] = []
        expressions: dict[str, str] = {}
        for f in tr_el.findall("./TRANSFORMFIELD"):
            fields.append(_field_from_element(f))
            expr = f.get("EXPRESSION")
            if expr:
                expressions[f.get("NAME", "")] = expr
        attributes = {
            a.get("NAME", ""): a.get("VALUE", "")
            for a in tr_el.findall("./TABLEATTRIBUTE")
            if a.get("NAME")
        }
        transformations.append(
            Transformation(
                name=tr_el.get("NAME", ""),
                type=tr_el.get("TYPE", ""),
                fields=tuple(fields),
                expressions=expressions,
                attributes=attributes,
            )
        )
    return transformations


def _parse_connectors(mapping_el: etree._Element) -> list[Connector]:
    return [
        Connector(
            from_instance=c.get("FROMINSTANCE", ""),
            from_field=c.get("FROMFIELD", ""),
            to_instance=c.get("TOINSTANCE", ""),
            to_field=c.get("TOFIELD", ""),
        )
        for c in mapping_el.findall(".//CONNECTOR")
    ]


def main(argv: list[str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    if len(argv) != 2:
        sys.stderr.write("Usage: python -m src.parser.parser <xml_path>\n")
        return 2
    mapping = parse(Path(argv[1]))
    sys.stdout.write(json.dumps(mapping.to_dict(), indent=2, default=str))
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
