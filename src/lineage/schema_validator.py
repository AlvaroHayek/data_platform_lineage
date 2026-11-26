"""
RNF-M08: validación del LineageEvent contra el JSON Schema definido en
docs/schemas/lineage_event_schema.json antes de escribir en S3.
"""
import json
import os
from importlib.resources import files
from typing import Union
from jsonschema import validate, ValidationError
from .models import LineageEvent

_schema: dict = {}


def _load_schema() -> dict:
    global _schema
    if not _schema:
        schema_text = files("lineage.schemas").joinpath("lineage_event_schema.json").read_text()
        _schema = json.loads(schema_text)
    return _schema


def validate_lineage_event(event: Union[LineageEvent, dict]) -> None:
    """
    Valida el LineageEvent contra el JSON Schema.
    Lanza SchemaValidationError si el evento no cumple el schema.
    RNF-M08: llamado por el LineageEmitter antes de escribir en S3.
    """
    schema = _load_schema()
    data = event.to_dict() if isinstance(event, LineageEvent) else event
    try:
        validate(instance=data, schema=schema)
    except ValidationError as e:
        raise SchemaValidationError(
            f"LineageEvent inválido: campo '{e.path}' — {e.message}"
        ) from e


class SchemaValidationError(Exception):
    """Lanzada cuando un LineageEvent no cumple el JSON Schema."""
    pass
