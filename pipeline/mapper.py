from __future__ import annotations

import csv
import io
import re
from dataclasses import dataclass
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
    "strip": lambda v: v.strip() if isinstance(v, str) else v,
    "lower": lambda v: v.lower() if isinstance(v, str) else v,
    "upper": lambda v: v.upper() if isinstance(v, str) else v,
    "capitalize": lambda v: v.capitalize() if isinstance(v, str) else v,
    "lstrip": lambda v: v.lstrip() if isinstance(v, str) else v,
    "rstrip": lambda v: v.rstrip() if isinstance(v, str) else v,
}


@dataclass
class RawParserConfig:
    source_field: str
    mode: str                           # delimiter | regex | csv
    delimiter: Optional[str] = None
    max_splits: Optional[int] = None
    columns: Optional[list[str]] = None
    pattern: Optional[str] = None
    keep_original: bool = True
    target_original: str = "raw_line"
    quotechar: str = '"'
    compiled_pattern: Any = None


@dataclass
class FieldConfig:
    source_name: str
    source_column: Optional[int]
    target: str
    type: str
    semantic: Optional[str]
    es_type: str
    required: bool
    skip: bool
    default: Any
    transforms: list[str]
    date_format: Optional[str]
    on_plaintext: str
    default_region: str
    extra_nulls: set[str]
    pattern: Optional[str]

@dataclass
class Vec2:
    x: int
    y: int

@dataclass
class Schema:
    dataset: str
    target_index: str
    dedup_fields: list[str]
    validation_enabled: bool
    validation_mode: str
    has_header: bool
    delimiter: Optional[str]
    encoding: Optional[str]
    performance_mode: str
    workers: int
    chunk_size: int
    bulk_size: int
    null_values: set[str]
    fields: list[FieldConfig]
    raw_parser: Optional[RawParserConfig]
    raw: dict


def load_schema(path: Path, global_null_values: set[str] = None) -> Schema:
    with open(path, encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    _check_placeholders(raw, path)

    null_values = set(global_null_values or NULL_VALUES_DEFAULT)
    extra = raw.get("performance", {}).get("extra_nulls", [])
    null_values |= set(extra)

    raw_parser = _parse_raw_parser(raw)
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
        bulk_size=perf.get("bulk_size", 500),
        null_values=null_values,
        fields=fields,
        raw_parser=raw_parser,
        raw=raw,
    )


def _check_placeholders(raw: dict, path: Path) -> None:
    text = yaml.dump(raw, allow_unicode=True)
    if "TODO" in text:
        raise ValueError(
            f"incomplete schema : fields 'TODO' exists in {path}\n"
            "Complete the YAML before launching the ingestion."
        )


def _parse_raw_parser(raw: dict) -> Optional[RawParserConfig]:
    rp = raw.get("raw_parser")
    if not rp:
        return None

    cfg = RawParserConfig(
        source_field=rp.get("source_field", "line"),
        mode=rp["mode"],
        delimiter=rp.get("delimiter"),
        max_splits=rp.get("max_splits"),
        columns=rp.get("columns"),
        pattern=rp.get("pattern"),
        keep_original=rp.get("keep_original", True),
        target_original=rp.get("target_original", "raw_line"),
        quotechar=rp.get("quotechar", '"'),
    )

    if cfg.mode == "regex":
        if not cfg.pattern:
            raise ValueError("raw_parser.mode=regex requiert 'pattern'")
        cfg.compiled_pattern = re.compile(cfg.pattern)

    if cfg.mode in ("delimiter", "csv") and not cfg.delimiter:
        raise ValueError(f"raw_parser.mode={cfg.mode} requiert 'delimiter'")

    return cfg


def _parse_fields(raw: dict, null_values: set[str]) -> list[FieldConfig]:
    fields = []
    for source_name, cfg in raw.get("field_mapping", {}).items():
        if cfg is None:
            cfg = {}

        transforms = cfg.get("transform", [])
        if isinstance(transforms, str):
            transforms = [transforms]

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
            transforms=transforms,
            date_format=cfg.get("format"),
            on_plaintext=cfg.get("on_plaintext", "warn"),
            default_region=cfg.get("default_region", "FR"),
            extra_nulls=null_values,
            pattern=cfg.get("pattern"),
        ))
    return fields


class Mapper:

    def __init__(self, schema: Schema) -> None:
        self.schema = schema
        self._null = schema.null_values
        self.raw_parser = schema.raw_parser

    def transform(self, record: dict) -> Optional[dict]:
        working = dict(record)

        if self.raw_parser:
            working = self._apply_raw_parser(working)

        result = {}
        line = working.get("_line")

        for fc in self.schema.fields:
            if fc.skip:
                continue

            value = self._get_value(working, fc)
            value = self._apply_null(value)

            if value is None:
                if fc.required:
                    return None
                value = fc.default

            if value is not None:
                value = self._apply_transforms(value, fc.transforms)
                value = self._cast(value, fc)

            result[fc.target] = value

        if line is not None:
            result["_line"] = line

        return result

    def _apply_raw_parser(self, record: dict) -> dict:
        rp = self.raw_parser
        source_value = record.get(rp.source_field)

        if source_value is None:
            return record

        if not isinstance(source_value, str):
            source_value = str(source_value)

        parsed = {}

        if rp.mode == "delimiter":
            maxsplit = rp.max_splits if rp.max_splits is not None else -1
            parts = source_value.split(rp.delimiter, maxsplit)
            columns = rp.columns or [f"part_{i+1}" for i in range(len(parts))]

            if len(parts) < len(columns):
                parts += [""] * (len(columns) - len(parts))
            elif len(parts) > len(columns):
                head = parts[:len(columns) - 1]
                tail = rp.delimiter.join(parts[len(columns) - 1:])
                parts = head + [tail]

            for i, col in enumerate(columns):
                parsed[col] = parts[i] if i < len(parts) else ""

        elif rp.mode == "csv":
            reader = csv.reader(
                [source_value],
                delimiter=rp.delimiter,
                quotechar=rp.quotechar,
                skipinitialspace=False,
            )
            parts = next(reader, [])
            columns = rp.columns or [f"part_{i+1}" for i in range(len(parts))]

            if len(parts) < len(columns):
                parts += [""] * (len(columns) - len(parts))
            elif len(parts) > len(columns):
                head = parts[:len(columns) - 1]
                tail = rp.delimiter.join(parts[len(columns) - 1:])
                parts = head + [tail]

            for i, col in enumerate(columns):
                parsed[col] = parts[i] if i < len(parts) else ""

        elif rp.mode == "regex":
            match = rp.compiled_pattern.match(source_value)
            if match:
                parsed.update(match.groupdict())
            else:
                if rp.keep_original:
                    record[rp.target_original] = source_value
                return record

        if rp.keep_original:
            parsed[rp.target_original] = source_value

        record.update(parsed)
        return record

    def _get_value(self, record: dict, fc: FieldConfig) -> Any:
        if fc.source_column is not None:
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
            return value

        return value


ES_TYPE_MAP = {
    "keyword": {"type": "keyword"},
    "text": {"type": "text"},
    "integer": {"type": "integer"},
    "long": {"type": "long"},
    "float": {"type": "float"},
    "double": {"type": "double"},
    "date": {"type": "date"},
    "boolean": {"type": "boolean"},
    "ip": {"type": "ip"},
    "stored_only": {"type": "keyword", "index": False},
    "email": {"type": "keyword"},
    "phone": {"type": "keyword"},
    "username": {"type": "keyword"},
    "password": {"type": "keyword", "index": False},
    "url": {"type": "keyword", "index": False},
    "address": {"type": "text", "analyzer": "standard"},
    "name": {
        "type": "text",
        "fields": {"raw": {"type": "keyword"}},
    },
}


def build_es_mapping(schema: Schema) -> dict:
    properties = {
        "source_id": {"type": "keyword"},
        "_ingested_at": {"type": "date"},
    }

    if schema.validation_enabled:
        properties["_valid"] = {"type": "boolean"}

    for fc in schema.fields:
        if fc.skip:
            continue
        mapping = ES_TYPE_MAP.get(fc.es_type)
        if mapping is None:
            raise ValueError(
                f"es_type unknown : '{fc.es_type}' in the field '{fc.source_name}'.\n"
                f"accepted values : {sorted(ES_TYPE_MAP.keys())}"
            )
        properties[fc.target] = mapping

    return {"mappings": {"properties": properties}}
