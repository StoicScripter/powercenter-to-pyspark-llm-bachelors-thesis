from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class Field:
    name: str
    datatype: str
    precision: int | None = None
    scale: int | None = None
    nullable: bool = True


@dataclass(frozen=True)
class Source:
    name: str
    db_type: str
    fields: tuple[Field, ...]


@dataclass(frozen=True)
class Target:
    name: str
    db_type: str
    fields: tuple[Field, ...]


@dataclass(frozen=True)
class Transformation:
    name: str
    type: str
    fields: tuple[Field, ...]
    expressions: dict[str, str] = field(default_factory=dict)
    attributes: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Connector:
    from_instance: str
    from_field: str
    to_instance: str
    to_field: str


@dataclass(frozen=True)
class PowerCenterMapping:
    name: str
    sources: tuple[Source, ...]
    targets: tuple[Target, ...]
    transformations: tuple[Transformation, ...]
    connectors: tuple[Connector, ...]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
