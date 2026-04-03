from __future__ import annotations
import re
from typing import Any, Optional
from pydantic import BaseModel, create_model, field_validator, ValidationError
from pydantic import EmailStr
from pipeline.mapper import Schema, FieldConfig

try:
    from pydantic_extra_types.phone_numbers import PhoneNumber
    PHONE_TYPE_AVAILABLE = True
except ImportError:
    PHONE_TYPE_AVAILABLE = False

HASH_PATTERNS = {
    "bcrypt":  r"^\$2[aby]\$\d{2}\$.{53}$",
    "argon2":  r"^\$argon2(i|d|id)\$",
    "sha256":  r"^[a-f0-9]{64}$",
    "sha512":  r"^[a-f0-9]{128}$",
    "md5":     r"^[a-f0-9]{32}$",
}


def detect_hash(value: str) -> Optional[str]:
    for algo, pattern in HASH_PATTERNS.items():
        if re.match(pattern, value):
            return algo
    return None


class Validator:

    def __init__(self, schema: Schema) -> None:
        self.schema = schema
        self.mode = schema.validation_mode     # soft | hard
        self._model = _build_model(schema)
        self._password_fields = {
            fc.target: fc
            for fc in schema.fields
            if fc.semantic == "password" and not fc.skip
        }

    def validate_batch(
        self,
        records: list[dict],
        source_id: str,
    ) -> tuple[list[dict], list[dict]]:
        """
        Retourne (valid_records, error_records).
        error_records → stockés dans _errors par l'indexer.
        """
        valid = []
        errors = []

        for record in records:
            line = record.pop("_line", None)
            doc_id = record.pop("_id", None)

            # ── validation des passwords ───────────────────────────────
            pw_warnings, pw_reject = self._check_passwords(record, source_id)

            if pw_reject:
                errors.append(_make_error(
                    source_id=source_id,
                    stage="validation",
                    raw_record=record,
                    line_number=line,
                ))
                continue

            # ── validation Pydantic ────────────────────────────────────
            if self._model is not None:
                try:
                    self._model(**{k: v for k, v in record.items() if v is not None})
                except ValidationError as e:
                    err = _make_error(
                        source_id=source_id,
                        stage="validation",
                        raw_record=record,
                        line_number=line,
                    )
                    if self.mode == "hard":
                        errors.append(err)
                        continue
                    # soft → on indexe quand même mais on marque _valid=False
                    record["_valid"] = False
                else:
                    record["_valid"] = True

            # restaure les champs systèmes
            if line is not None:
                record["_line"] = line
            if doc_id is not None:
                record["_id"] = doc_id
            if pw_warnings:
                record["_security_warnings"] = pw_warnings

            valid.append(record)

        return valid, errors

    def _check_passwords(
        self, record: dict, source_id: str
    ) -> tuple[list[str], bool]:
        warnings = []
        should_reject = False

        for target_field, fc in self._password_fields.items():
            value = record.get(target_field)
            if not value or not isinstance(value, str):
                continue

            algo = detect_hash(value)
            if algo:
                continue  # hash reconnu → OK

            # plaintext détecté
            action = fc.on_plaintext

            if action == "reject":
                should_reject = True

            elif action == "warn":
                warnings.append(f"plaintext_password:{target_field}")

            elif action == "hash_sha256":
                import hashlib
                record[target_field] = hashlib.sha256(
                    value.encode()
                ).hexdigest()
                warnings.append(f"hashed_at_ingest:{target_field}")

            # action == "allow" → rien

        return warnings, should_reject


def _build_model(schema: Schema) -> Optional[type[BaseModel]]:
    """Construit dynamiquement un modèle Pydantic depuis le schema."""
    fields: dict[str, Any] = {}

    for fc in schema.fields:
        if fc.skip:
            continue

        py_type = _semantic_to_type(fc)

        # champ optionnel si pas required
        if not fc.required:
            from typing import Optional as Opt
            py_type = Opt[py_type]
            fields[fc.target] = (py_type, None)
        else:
            fields[fc.target] = (py_type, ...)

    if not fields:
        return None

    model = create_model(f"Schema_{schema.dataset}", **fields)

    # ajoute les validators regex custom
    for fc in schema.fields:
        if fc.pattern and not fc.skip:
            _attach_pattern_validator(model, fc.target, fc.pattern)

    return model


def _semantic_to_type(fc: FieldConfig) -> type:
    semantic = fc.semantic
    base_type = fc.type

    if semantic == "email":
        return EmailStr

    if semantic == "phone" and PHONE_TYPE_AVAILABLE:
        return PhoneNumber

    if semantic == "ip":
        from pydantic import IPvAnyAddress
        return IPvAnyAddress

    if semantic == "url":
        from pydantic import AnyUrl
        return AnyUrl

    # types primitifs
    type_map = {
        "integer": int,
        "float":   float,
        "boolean": bool,
        "date":    str,
        "string":  str,
    }
    return type_map.get(base_type, str)


def _attach_pattern_validator(model: type, field_name: str, pattern: str) -> None:
    """Ajoute un validator de regex sur un champ du modèle Pydantic."""
    compiled = re.compile(pattern)

    @field_validator(field_name, mode="before")
    @classmethod
    def check_pattern(cls, v):
        if v is not None and not compiled.match(str(v)):
            raise ValueError(f"'{v}' ne correspond pas au pattern {pattern}")
        return v

    model.__pydantic_validator__ = model.model_rebuild(force=True)


def _make_error(
    source_id: str,
    stage: str,
    raw_record: dict,
    line_number: Optional[int],
) -> dict:
    return {
        "source_id":   source_id,
        "stage":       stage,
        "raw_record":  raw_record,
        "line_number": line_number,
    }
