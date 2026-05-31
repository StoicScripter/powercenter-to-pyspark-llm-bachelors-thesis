"""
Filter 1: PowerCenter-XML -> Mapping-Dict.
Umwandlung in Python-Dict, welches in JSON serialisiert wird.
Transformationslogik: Extraktion von Quellen, Zielen, Transformationen, Instanzen und Verbindern
aus der XML-Struktur über Hilfsfunktionen aus src.parser.models.py.

Standalone aufrufbar:  python -m src.parser.parser input/m_DimCustomer.xml
"""
import json
import logging
import sys
from pathlib import Path

from lxml import etree

from src.parser.models import (
    make_connector,
    make_field,
    make_instance,
    make_mapping,
    make_source,
    make_target,
    make_transformation,
)

logger = logging.getLogger(__name__)


def parse(xml_path):
    if not Path(xml_path).exists():
        raise FileNotFoundError(f"XML nicht gefunden: {xml_path}")

    tree = etree.parse(str(xml_path))
    root = tree.getroot()

    mappings = root.findall(".//MAPPING")
    if not mappings:
        raise ValueError(f"Kein <MAPPING>-Element in {xml_path}.")
    if len(mappings) > 1:
        logger.warning(
            "Mehrere <MAPPING>-Elemente gefunden (%d), nutze das erste: %s",
            len(mappings), mappings[0].get("NAME", "?"),
        )
    mapping_el = mappings[0]
    name = mapping_el.get("NAME", Path(xml_path).stem)

    folder_el = _find_enclosing_folder(mapping_el)
    if folder_el is None:
        raise ValueError(f"Kein umschliessendes <FOLDER>-Element fuer Mapping {name}.")

    sources = _parse_sources(folder_el)
    targets = _parse_targets(folder_el)
    transformations = _parse_transformations(mapping_el)
    instances = _parse_instances(mapping_el)
    connectors = _parse_connectors(mapping_el)

    logger.info(
        "Parser: mapping=%s sources=%d targets=%d transformations=%d instances=%d connectors=%d",
        name, len(sources), len(targets), len(transformations), len(instances), len(connectors),
    )
    return make_mapping(name, sources, targets, transformations, instances, connectors)


def _find_enclosing_folder(mapping_el):
    el = mapping_el.getparent()
    while el is not None:
        if el.tag == "FOLDER":
            return el
        el = el.getparent()
    return None


def _to_int(value):
    if value is None or value == "":
        return None
    try:
        return int(value)
    except ValueError:
        return None


def _field_from_element(el):
    return make_field(
        name=el.get("NAME", ""),
        datatype=el.get("DATATYPE", ""),
        precision=_to_int(el.get("PRECISION")),
        scale=_to_int(el.get("SCALE")),
        nullable=el.get("NULLABLE", "NULL").upper() != "NOTNULL",
    )


def _parse_sources(folder_el):
    sources = []
    for src_el in folder_el.findall("./SOURCE"):
        fields = [_field_from_element(f) for f in src_el.findall("./SOURCEFIELD")]
        sources.append(make_source(
            name=src_el.get("NAME", ""),
            db_type=src_el.get("DATABASETYPE", ""),
            fields=fields,
        ))
    return sources


def _parse_targets(folder_el):
    targets = []
    for tgt_el in folder_el.findall("./TARGET"):
        fields = [_field_from_element(f) for f in tgt_el.findall("./TARGETFIELD")]
        targets.append(make_target(
            name=tgt_el.get("NAME", ""),
            db_type=tgt_el.get("DATABASETYPE", ""),
            fields=fields,
        ))
    return targets


def _parse_transformations(mapping_el):
    transformations = []
    for tr_el in mapping_el.findall("./TRANSFORMATION"):
        fields = []
        expressions = {}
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
        transformations.append(make_transformation(
            name=tr_el.get("NAME", ""),
            type_=tr_el.get("TYPE", ""),
            fields=fields,
            expressions=expressions,
            attributes=attributes,
        ))
    return transformations


def _parse_instances(mapping_el):
    return [
        make_instance(
            name=i.get("NAME", ""),
            transformation_name=i.get("TRANSFORMATION_NAME", ""),
            transformation_type=i.get("TRANSFORMATION_TYPE", ""),
            instance_type=i.get("TYPE", ""),
        )
        for i in mapping_el.findall("./INSTANCE")
    ]


def _parse_connectors(mapping_el):
    return [
        make_connector(
            from_instance=c.get("FROMINSTANCE", ""),
            from_field=c.get("FROMFIELD", ""),
            to_instance=c.get("TOINSTANCE", ""),
            to_field=c.get("TOFIELD", ""),
            from_instance_type=c.get("FROMINSTANCETYPE", ""),
            to_instance_type=c.get("TOINSTANCETYPE", ""),
        )
        for c in mapping_el.findall("./CONNECTOR")
    ]


def main(argv):
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    if len(argv) != 2:
        sys.stderr.write("Usage: python -m src.parser.parser <xml_path>\n")
        return 2
    mapping = parse(Path(argv[1]))
    sys.stdout.write(json.dumps(mapping, indent=2, default=str))
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
