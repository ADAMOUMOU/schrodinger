from __future__ import annotations
import hashlib
import re
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Optional
import yaml
from dateutil.parser import parse as parse_date

NULL_VALUES_DEFAULT = {
    "", "null", "none", "n/a", "na", "nan",
    "NULL", "NONE", "N/A", "NA", "NaN", "-", "–",
}

TRANSFORMS = {
    "strip":      lambda v: v.strip() if isinstance(v, str) else v,
    "lower":      lambda v: v.lower() if isinstance(v, str) else v,
    "upper":      lambda v: v.upper() if isinstance(v, str) else v,
    "capitalize": lambda v: v.capitalize() if isinstance(v, str) else v,
    "lstrip":     lambda v: v.lstrip() if isinstance(v, str) else v,
    "rstrip":     lambda v: v.rstrip() if isinstance(v, str) else v,
}


@dataclass
class FieldConfig:
    source_name: str            # nom dans le fichier source (ou col_N)
    source_column: Optional[int]  # index si pas de header
    target: str                 # nom dans ES
    type: str                   # string | integer | float | date | boolean
    semantic: Optional[str]     # email | password | phone | username | name | address | ip | url
    es_type: str                # keyword | text | integer | ... (pour le mapping ES)
    required: bool
    skip: bool
    default: Any
    transforms: list[str]
    date_format: Optional[str]
    on_plaintext: str           # pour semantic=password
    default_region: str         # pour semantic=phone
    extra_nulls: set[str]
    pattern: Optional[str]      # regex custom pour username etc.


@dataclass
class Schema:
    dataset: str
    target_index: str
    dedup_fields: list[str]
    validation_enabled: bool
    validation_mode: str        # soft | hard
    has_header: bool
    delimiter: Optional[str]
    encoding: Optional[str]
    performance_mode: str       # file | chunk
    workers: int
    chunk_size: int
    null_values: set[str]
    fields: list[FieldConfig]
    raw: dict                   # YAML brut complet


def load_schema(path: Path, global_null_values: set[str] = None) -> Schema:
    with open(path, encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    _check_placeholders(raw, path)

    null_values = set(global_null_values or NULL_VALUES_DEFAULT)
    extra = raw.get("performance", {}).get("extra_nulls", [])
    null_values |= set(extra)

    fields = _parse_fields(raw, null_values)

    csv_opts = raw.get("csv_options", {})
    perf = raw.get("performance", {})
    validation = raw.get("validation", {})

    return Schema(
        dataset=raw["dataset"],
        target_index=raw["target_index"],
        dedup_fields=raw.get("dedup_fields", []),
        validation_enabled=validation.get("enabled", False),
        validation_mode=validation.get("mode", "soft"),
        has_header=csv_opts.get("has_header", True),
        delimiter=csv_opts.get("delimiter"),
        encoding=csv_opts.get("encoding"),
        performance_mode=perf.get("mode", "file"),
        workers=perf.get("workers", 4),
        chunk_size=perf.get("chunk_size", 8000),
        null_values=null_values,
        fields=fields,
        raw=raw,
    )


def _check_placeholders(raw: dict, path: Path) -> None:
    """Refuse de charger un YAML contenant des À_NOMMER."""
    text = yaml.dump(raw)
    if "À_NOMMER" in text:
        raise ValueError(
            f"Schema incomplet : des champs 'À_NOMMER' existent dans {path}\n"
            "Complète le YAML avant de lancer l'ingestion."
        )


def _parse_fields(raw: dict, null_values: set[str]) -> list[FieldConfig]:
    fields = []
    for source_name, cfg in raw.get("field_mapping", {}).items():
        if cfg is None:
            cfg = {}

        fields.append(FieldConfig(
            source_name=str(source_name),
            source_column=cfg.get("source_column"),
            target=cfg.get("target", source_name),
            type=cfg.get("type", "string"),
            semantic=cfg.get("semantic"),
            es_type=cfg.get("es_type", "keyword"),
            required=cfg.get("required", False),
            skip=cfg.get("skip", False),
            default=cfg.get("default"),
            transforms=cfg.get("transform", []),
            date_format=cfg.get("format"),
            on_plaintext=cfg.get("on_plaintext", "warn"),
            default_region=cfg.get("default_region", "FR"),
            extra_nulls=null_values,
            pattern=cfg.get("pattern"),
        ))
    return fields


# ── Transformation d'un record ────────────────────────────────────────────

class Mapper:

    def __init__(self, schema: Schema) -> None:
        self.schema = schema
        self._null = schema.null_values

    def transform(self, record: dict) -> Optional[dict]:
        """
        Transforme un record brut en doc ES-ready.
        Retourne None si un champ required est manquant.
        """
        result = {}
        line = record.get("_line")

        for fc in self.schema.fields:
            if fc.skip:
                continue

            value = self._get_value(record, fc)
            value = self._apply_null(value)

            if value is None:
                if fc.required:
                    return None   # record rejeté — champ obligatoire manquant
                value = fc.default

            if value is not None:
                value = self._apply_transforms(value, fc.transforms)
                value = self._cast(value, fc)

            result[fc.target] = value

        if line is not None:
            result["_line"] = line

        return result

    def _get_value(self, record: dict, fc: FieldConfig) -> Any:
        if fc.source_column is not None:
            # fichier sans header → accès par col_N
            key = f"col_{fc.source_column}"
            return record.get(key)
        return record.get(fc.source_name)

    def _apply_null(self, value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, str) and value.strip() in self._null:
            return None
        return value

    def _apply_transforms(self, value: Any, transforms: list[str]) -> Any:
        for t in transforms:
            fn = TRANSFORMS.get(t)
            if fn:
                value = fn(value)
        return value

    def _cast(self, value: Any, fc: FieldConfig) -> Any:
        if not isinstance(value, str):
            return value
        t = fc.type
        try:
            if t == "integer":
                return int(value.replace(" ", "").replace(",", ""))
            if t == "float":
                return float(value.replace(" ", "").replace(",", "."))
            if t == "boolean":
                return value.lower() in ("true", "1", "oui", "yes", "o")
            if t == "date":
                if fc.date_format:
                    return datetime.strptime(value, fc.date_format).isoformat()
                return parse_date(value, dayfirst=True).isoformat()
        except (ValueError, OverflowError):
            return value  # cast échoue → string brut, le validator s'en occupera
        return value


# ── Génération du mapping ES ──────────────────────────────────────────────

ES_TYPE_MAP = {
    "keyword":     {"type": "keyword"},
    "text":        {"type": "text"},
    "integer":     {"type": "integer"},
    "long":        {"type": "long"},
    "float":       {"type": "float"},
    "double":      {"type": "double"},
    "date":        {"type": "date"},
    "boolean":     {"type": "boolean"},
    "ip":          {"type": "ip"},
    "stored_only": {"type": "keyword", "index": False},
    # types sémantiques → mapping ES opinionné
    "email":    {"type": "keyword"},
    "phone":    {"type": "keyword"},
    "username": {"type": "keyword"},
    "password": {"type": "keyword", "index": False},
    "url":      {"type": "keyword", "index": False},
    "address":  {"type": "text", "analyzer": "standard"},
    "name":     {
        "type": "text",
        "fields": {"raw": {"type": "keyword"}},
    },
}


def build_es_mapping(schema: Schema) -> dict:
    properties = {
        "source_id":     {"type": "keyword"},
        "_ingested_at":  {"type": "date"},
    }
    if schema.validation_enabled:
        properties["_valid"] = {"type": "boolean"}

    for fc in schema.fields:
        if fc.skip:
            continue
        mapping = ES_TYPE_MAP.get(fc.es_type)
        if mapping is None:
            raise ValueError(
                f"es_type inconnu : '{fc.es_type}' sur le champ '{fc.source_name}'.\n"
                f"Valeurs acceptées : {sorted(ES_TYPE_MAP.keys())}"
            )
        properties[fc.target] = mapping

    return {"mappings": {"properties": properties}}
