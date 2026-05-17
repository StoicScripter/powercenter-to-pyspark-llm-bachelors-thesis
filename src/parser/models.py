# Hilfsfunktionen zum Erzeugen der Mapping-Dicts.
# Statt dataclasses werden einfache dict-Builder verwendet, damit das Mapping
# direkt als JSON serialisiert und an das LLM uebergeben werden kann.


def make_field(name, datatype, precision=None, scale=None, nullable=True):
    return {
        "name": name,
        "datatype": datatype,
        "precision": precision,
        "scale": scale,
        "nullable": nullable,
    }


def make_source(name, db_type, fields):
    return {"name": name, "db_type": db_type, "fields": list(fields)}


def make_target(name, db_type, fields):
    return {"name": name, "db_type": db_type, "fields": list(fields)}


def make_transformation(name, type_, fields, expressions=None, attributes=None):
    return {
        "name": name,
        "type": type_,
        "fields": list(fields),
        "expressions": dict(expressions or {}),
        "attributes": dict(attributes or {}),
    }


def make_instance(name, transformation_name, transformation_type, instance_type):
    return {
        "name": name,
        "transformation_name": transformation_name,
        "transformation_type": transformation_type,
        "instance_type": instance_type,
    }


def make_connector(
    from_instance,
    from_field,
    to_instance,
    to_field,
    from_instance_type="",
    to_instance_type="",
):
    return {
        "from_instance": from_instance,
        "from_instance_type": from_instance_type,
        "from_field": from_field,
        "to_instance": to_instance,
        "to_instance_type": to_instance_type,
        "to_field": to_field,
    }


def make_mapping(name, sources, targets, transformations, instances, connectors):
    return {
        "name": name,
        "sources": list(sources),
        "targets": list(targets),
        "transformations": list(transformations),
        "instances": list(instances),
        "connectors": list(connectors),
    }
