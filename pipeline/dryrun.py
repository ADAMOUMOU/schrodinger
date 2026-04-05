from __future__ import annotations

import csv
import io
import json
import re
from collections import defaultdict, Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Optional
import yaml

from pipeline.discovery import discover, FileEntry
from pipeline.detectors import detect, FileProfile


SAMPLE_ROWS = 5
INFER_ROWS = 200
RAW_PATTERN_SAMPLE = 300

SEMANTIC_HINTS = {
    "email": ["email", "mail", "courriel", "mél", "e-mail"],
    "phone": ["tel", "phone", "telephone", "mobile", "portable", "gsm"],
    "password": ["password", "mdp", "passwd", "pwd", "mot_de_passe", "hash", "pw"],
    "address": ["adresse", "address", "addr", "rue", "street", "voie"],
    "username": ["username", "login", "user", "pseudo", "identifiant", "handle", "id"],
    "ip": ["ip", "ip_address", "ipv4", "ipv6"],
    "url": ["url", "uri", "website", "site", "lien", "link"],
    "name": ["nom", "prenom", "name", "firstname", "lastname", "fullname"],
    "country": ["country", "pays", "nation"],
}

HASH_PATTERNS_QUICK = [
    (r"^\$2[aby]\$", "bcrypt"),
    (r"^\$argon2", "argon2"),
    (r"^[a-f0-9]{64}$", "sha256"),
    (r"^[a-f0-9]{128}$", "sha512"),
    (r"^[a-f0-9]{32}$", "md5"),
]


@dataclass
class ColumnInfo:
    name: str
    source_column: Optional[int]
    inferred_type: str
    inferred_semantic: Optional[str]
    semantic_confidence: float
    sample_values: list[str]
    has_nulls: bool
    is_divergent: bool = False


@dataclass
class FileAnalysis:
    entry: FileEntry
    profile: FileProfile
    columns: list[ColumnInfo]
    row_count_sample: int
    error: Optional[str] = None
    raw_preview_lines: list[str] = None
    detected_pattern: Optional[dict] = None


@dataclass
class DryRunResult:
    data_path: Path
    groups: list[list[FileAnalysis]]
    errors: list[tuple[FileEntry, str]]


def run(data_path: Path) -> DryRunResult:
    entries = list(discover(data_path))
    analyses: list[FileAnalysis] = []
    errors: list[tuple[FileEntry, str]] = []

    for entry in entries:
        try:
            analysis = _analyse_entry(entry, data_path=data_path)
            analyses.append(analysis)
        except Exception as e:
            errors.append((entry, str(e)))

    groups = _group_by_structure(analyses)
    return DryRunResult(data_path=data_path, groups=groups, errors=errors)


def generate_yaml(
    analyses: list[FileAnalysis],
    data_path: Path,
    output_path: Optional[Path] = None,
) -> Path:
    ref = analyses[0]
    schrod_dir = data_path / ".schrod"
    schrod_dir.mkdir(exist_ok=True)

    stem = Path(ref.entry.real_name).stem
    yaml_path = output_path or (schrod_dir / f"{stem}.yaml")

    existing_yaml = None
    if yaml_path.exists():
        with open(yaml_path, encoding="utf-8") as f:
            existing_yaml = yaml.safe_load(f) or {}

    content = _build_yaml_content(ref, analyses, existing_yaml=existing_yaml)

    with open(yaml_path, "w", encoding="utf-8") as f:
        f.write(content)

    return yaml_path


def _analyse_entry(entry: FileEntry, data_path: Optional[Path] = None) -> FileAnalysis:
    file_obj = None
    try:
        file_obj = entry.open()
        profile = detect(entry.path, file_obj)

        try:
            file_obj.close()
        except Exception:
            pass

        file_obj = entry.open()

        if profile.format == "txt":
            columns, row_count, raw_lines = _extract_txt_lite(file_obj, profile)
            existing_yaml = None
            if data_path:
                yaml_candidate = (data_path / ".schrod" / f"{Path(entry.real_name).stem}.yaml")
                if yaml_candidate.exists():
                    with open(yaml_candidate, encoding="utf-8") as f:
                        existing_yaml = yaml.safe_load(f) or {}

            parser = (existing_yaml or {}).get("raw_parser")
            pattern = _detect_or_apply_raw_pattern(raw_lines, parser)
            if pattern:
                parsed_columns = _build_columns_from_parsed_preview(pattern["parsed_rows"])
                columns = parsed_columns
            return FileAnalysis(
                entry=entry,
                profile=profile,
                columns=columns,
                row_count_sample=row_count,
                raw_preview_lines=raw_lines,
                detected_pattern=pattern,
            )

        columns, row_count = _extract_columns(file_obj, profile)

        return FileAnalysis(
            entry=entry,
            profile=profile,
            columns=columns,
            row_count_sample=row_count,
        )

    finally:
        if file_obj is not None:
            try:
                file_obj.close()
            except Exception:
                pass


def _extract_columns(file_obj, profile: FileProfile) -> tuple[list[ColumnInfo], int]:
    if profile.format == "csv":
        return _extract_csv(file_obj, profile)
    if profile.format in ("json", "ndjson"):
        return _extract_json(file_obj, profile)
    if profile.format == "txt":
        cols, count, _ = _extract_txt_lite(file_obj, profile)
        return cols, count
    return [], 0


def _extract_csv(file_obj, profile: FileProfile) -> tuple[list[ColumnInfo], int]:
    if isinstance(file_obj.read(0), bytes):
        file_obj = io.TextIOWrapper(file_obj, encoding=profile.encoding, errors="replace")

    delimiter = profile.delimiter or ","
    reader = csv.reader(file_obj, delimiter=delimiter)
    rows = []

    try:
        if profile.has_header:
            headers = [h.strip() for h in next(reader)]
            source_columns = [None] * len(headers)
        else:
            first_row = next(reader)
            headers = [f"col_{i}" for i in range(len(first_row))]
            source_columns = list(range(len(first_row)))
            rows.append(first_row)
    except StopIteration:
        return [], 0

    for row in reader:
        rows.append(row)
        if len(rows) >= INFER_ROWS:
            break

    columns = []
    for i, header in enumerate(headers):
        values = [row[i].strip() if i < len(row) else "" for row in rows]
        columns.append(_infer_column(header, source_columns[i], values))

    return columns, len(rows)


def _extract_json(file_obj, profile: FileProfile) -> tuple[list[ColumnInfo], int]:
    content = file_obj.read()
    if isinstance(content, bytes):
        content = content.decode(profile.encoding, errors="replace")

    try:
        if profile.format == "ndjson":
            rows = []
            for line in content.splitlines():
                line = line.strip()
                if not line:
                    continue
                rows.append(json.loads(line))
                if len(rows) >= INFER_ROWS:
                    break
        else:
            data = json.loads(content)
            rows = data[:INFER_ROWS] if isinstance(data, list) else [data]
    except Exception:
        return [], 0

    all_keys: dict[str, list[str]] = defaultdict(list)
    for row in rows:
        if isinstance(row, dict):
            for k, v in row.items():
                all_keys[k].append("" if v is None else str(v))

    columns = [_infer_column(k, None, v) for k, v in all_keys.items()]
    return columns, len(rows)


def _extract_txt_lite(file_obj, profile: FileProfile) -> tuple[list[ColumnInfo], int, list[str]]:
    if isinstance(file_obj.read(0), bytes):
        file_obj = io.TextIOWrapper(file_obj, encoding=profile.encoding, errors="replace")

    lines = []
    max_lines = RAW_PATTERN_SAMPLE
    max_chars = 4000

    for i, line in enumerate(file_obj):
        if i >= max_lines:
            break
        line = line.rstrip("\n\r")
        if not line:
            continue
        lines.append(line[:max_chars])

    col = _infer_column(name="line", source_column=None, values=lines)
    return [col], len(lines), lines


def _infer_column(name: str, source_column: Optional[int], values: list[str]) -> ColumnInfo:
    non_null = [v for v in values if v]
    has_nulls = len(non_null) < len(values)
    semantic, confidence = _infer_semantic(name, non_null)
    inferred_type = _infer_type(non_null)
    sample = [v for v in non_null[:SAMPLE_ROWS]]

    return ColumnInfo(
        name=name,
        source_column=source_column,
        inferred_type=inferred_type,
        inferred_semantic=semantic,
        semantic_confidence=confidence,
        sample_values=sample,
        has_nulls=has_nulls,
    )


def _infer_semantic(name: str, values: list[str]) -> tuple[Optional[str], float]:
    name_lower = name.lower()

    for semantic, hints in SEMANTIC_HINTS.items():
        if any(h in name_lower for h in hints):
            return semantic, 1.0

    if not values:
        return None, 0.0

    sample = values[:INFER_ROWS]
    n = len(sample)

    email_count = sum(1 for v in sample if re.match(r"[^@]+@[^@]+\.[^@]+", v))
    if email_count / n > 0.7:
        return "email", round(email_count / n, 2)

    hash_count = sum(1 for v in sample if any(re.match(p, v) for p, _ in HASH_PATTERNS_QUICK))
    if hash_count / n > 0.7:
        return "password", round(hash_count / n, 2)

    ip_count = sum(1 for v in sample if re.match(r"^\d{1,3}(\.\d{1,3}){3}$", v))
    if ip_count / n > 0.7:
        return "ip", round(ip_count / n, 2)

    url_count = sum(1 for v in sample if re.match(r"^https?://", v))
    if url_count / n > 0.7:
        return "url", round(url_count / n, 2)

    phone_count = sum(1 for v in sample if re.match(r"^\+?\d[\d\s().-]{6,}$", v))
    if phone_count / n > 0.7:
        return "phone", round(phone_count / n, 2)

    if n > 0:
        alpha_count = sum(1 for v in sample if re.search(r"[A-Za-zÀ-ÿ؀-ۿ]", v))
        if alpha_count / n > 0.7:
            return "name", round(alpha_count / n, 2)

    return None, 0.0


def _infer_type(values: list[str]) -> str:
    if not values:
        return "string"

    sample = values[:INFER_ROWS]
    int_count = float_count = date_count = bool_count = 0

    for v in sample:
        try:
            int(v.replace(" ", ""))
            int_count += 1
            continue
        except ValueError:
            pass

        try:
            float(v.replace(",", ".").replace(" ", ""))
            float_count += 1
            continue
        except ValueError:
            pass

        if v.lower() in ("true", "false", "oui", "non", "1", "0"):
            bool_count += 1
            continue

        if re.match(r"\d{1,4}[-/\.]\d{1,2}[-/\.]\d{2,4}", v):
            date_count += 1

    n = len(sample)
    if int_count / n > 0.8:
        return "integer"
    if float_count / n > 0.8:
        return "float"
    if bool_count / n > 0.8:
        return "boolean"
    if date_count / n > 0.7:
        return "date"
    return "string"


def _group_by_structure(analyses: list[FileAnalysis]) -> list[list[FileAnalysis]]:
    groups: dict[tuple, list[FileAnalysis]] = defaultdict(list)
    for a in analyses:
        key = tuple(c.name for c in a.columns)
        groups[key].append(a)
    return list(groups.values())


def _detect_or_apply_raw_pattern(lines: list[str], parser: Optional[dict]) -> Optional[dict]:
    if parser:
        return _apply_declared_parser(lines, parser)
    return _auto_detect_raw_pattern(lines)


def _apply_declared_parser(lines: list[str], parser: dict) -> Optional[dict]:
    mode = parser.get("mode")
    source_field = parser.get("source_field", "line")

    if mode == "delimiter":
        delimiter = parser.get("delimiter")
        columns = parser.get("columns") or []
        max_splits = parser.get("max_splits")
        parsed_rows = []

        for line in lines[:RAW_PATTERN_SAMPLE]:
            parts = line.split(delimiter, max_splits if max_splits is not None else -1)
            if len(parts) < len(columns):
                parts += [""] * (len(columns) - len(parts))
            elif len(parts) > len(columns):
                parts = parts[:len(columns)]
            parsed_rows.append(dict(zip(columns, parts)))

        return {
            "mode": "delimiter",
            "source_field": source_field,
            "delimiter": delimiter,
            "columns": columns,
            "parsed_rows": parsed_rows,
            "confidence": 1.0,
        }

    if mode == "regex":
        pattern = parser.get("pattern")
        compiled = re.compile(pattern)
        parsed_rows = []
        columns = []

        for line in lines[:RAW_PATTERN_SAMPLE]:
            m = compiled.match(line)
            if not m:
                continue
            row = m.groupdict()
            if row:
                parsed_rows.append(row)
                if not columns:
                    columns = list(row.keys())

        if not parsed_rows:
            return None

        return {
            "mode": "regex",
            "source_field": source_field,
            "pattern": pattern,
            "columns": columns,
            "parsed_rows": parsed_rows,
            "confidence": 1.0,
        }

    return None


def _auto_detect_raw_pattern(lines: list[str]) -> Optional[dict]:
    if not lines:
        return None

    candidates = [":", ";", "|", "\t", ","]
    best = None

    for delim in candidates:
        counts = [line.count(delim) for line in lines[:RAW_PATTERN_SAMPLE] if delim in line]
        if not counts:
            continue

        coverage = len(counts) / min(len(lines), RAW_PATTERN_SAMPLE)
        common = Counter(counts).most_common(1)
        if not common:
            continue

        most_common_count, most_common_freq = common[0]
        stability = most_common_freq / len(counts)

        if most_common_count < 1:
            continue

        columns_count = most_common_count + 1
        confidence = round((coverage * 0.5) + (stability * 0.5), 3)

        if coverage >= 0.85 and stability >= 0.85:
            parsed_rows = []
            columns = [f"part_{i+1}" for i in range(columns_count)]
            for line in lines[:RAW_PATTERN_SAMPLE]:
                parts = line.split(delim, most_common_count)
                if len(parts) < columns_count:
                    parts += [""] * (columns_count - len(parts))
                elif len(parts) > columns_count:
                    parts = parts[:columns_count]
                parsed_rows.append(dict(zip(columns, parts)))

            candidate = {
                "mode": "delimiter",
                "source_field": "line",
                "delimiter": delim,
                "columns": columns,
                "max_splits": most_common_count,
                "parsed_rows": parsed_rows,
                "confidence": confidence,
            }

            if best is None or candidate["confidence"] > best["confidence"]:
                best = candidate

    return best


def _build_columns_from_parsed_preview(parsed_rows: list[dict]) -> list[ColumnInfo]:
    values_by_col = defaultdict(list)
    for row in parsed_rows:
        for k, v in row.items():
            values_by_col[k].append(v)

    columns = []
    for k, values in values_by_col.items():
        columns.append(_infer_column(k, None, values))
    return columns


def _build_dense_preview(parsed_rows: list[dict], columns: list[str], max_rows: int = 3) -> list[list[str]]:
    non_empty_per_col = {col: [] for col in columns}

    for row in parsed_rows:
        for col in columns:
            val = row.get(col, "")
            if val not in ("", None) and val not in non_empty_per_col[col]:
                non_empty_per_col[col].append(str(val))

    result = []
    for i in range(max_rows):
        line = []
        has_value = False
        for col in columns:
            vals = non_empty_per_col[col]
            if i < len(vals):
                line.append(vals[i])
                has_value = True
            else:
                line.append("")
        if has_value:
            result.append(line)

    return result


def _build_yaml_content(ref: FileAnalysis, all_analyses: list[FileAnalysis], existing_yaml: Optional[dict] = None) -> str:
    sources_comment = "\n".join(f"# - {a.entry.display_path}" for a in all_analyses[:5])
    if len(all_analyses) > 5:
        sources_comment += f"\n# ... et {len(all_analyses) - 5} autres"

    lines = [
        "# ⚠ GÉNÉRÉ PAR DRY-RUN — À COMPLÉTER AVANT UTILISATION",
        f"# Fichiers analysés : {len(all_analyses)}",
        sources_comment,
        "",
        f"dataset: {(existing_yaml or {}).get('dataset', 'À_NOMMER')}",
        f"target_index: {(existing_yaml or {}).get('target_index', 'À_NOMMER')}",
        "",
        "performance:",
        f"  mode: {(existing_yaml or {}).get('performance', {}).get('mode', 'file')}            # file | chunk",
        f"  workers: {(existing_yaml or {}).get('performance', {}).get('workers', 4)}",
        f"  chunk_size: {(existing_yaml or {}).get('performance', {}).get('chunk_size', 8000)}",
        f"  bulk_size: {(existing_yaml or {}).get('performance', {}).get('bulk_size', 500)}",
        f"  extra_nulls: {(existing_yaml or {}).get('performance', {}).get('extra_nulls', [])}",
        "",
        f"dedup_fields: {(existing_yaml or {}).get('dedup_fields', [])}        # ✏ ex: [email, phone]",
        "",
        "validation:",
        f"  enabled: {(existing_yaml or {}).get('validation', {}).get('enabled', False)}",
        f"  mode: {(existing_yaml or {}).get('validation', {}).get('mode', 'soft')}            # soft | hard",
        "",
    ]

    if ref.profile.format == "csv":
        lines += [
            "csv_options:",
            f"  has_header: {'true' if ref.profile.has_header else 'false'}",
            f"  delimiter: \"{ref.profile.delimiter or ','}\"",
            f"  encoding: {ref.profile.encoding}",
            "",
        ]

    pattern = ref.detected_pattern
    existing_raw_parser = (existing_yaml or {}).get("raw_parser")

    if pattern or existing_raw_parser:
        active = pattern if pattern else _apply_declared_parser(ref.raw_preview_lines or [], existing_raw_parser)
        if active:
            columns = active["columns"]
            lines += ["raw_parser:"]
            lines += [f"  source_field: {(existing_raw_parser or {}).get('source_field', active.get('source_field', 'line'))}"]
            lines += [f"  mode: {active['mode']}"]

            if active["mode"] == "delimiter":
                lines += [f"  delimiter: \"{active['delimiter']}\""]
                lines += [f"  max_splits: {active.get('max_splits', len(columns)-1)}"]

            if active["mode"] == "regex":
                pattern_value = (existing_raw_parser or {}).get("pattern", active["pattern"])
                lines += [f"  pattern: '{pattern_value}'"]

            lines += ["  columns:"]
            for col in (existing_raw_parser or {}).get("columns", columns):
                lines += [f"    - {col}"]

            keep_original = (existing_raw_parser or {}).get("keep_original", True)
            target_original = (existing_raw_parser or {}).get("target_original", "raw_line")
            lines += [f"  keep_original: {str(keep_original).lower()}"]
            lines += [f"  target_original: {target_original}"]
            lines += [""]

            preview_columns = (existing_raw_parser or {}).get("columns", columns)
            parsed_rows = active["parsed_rows"]
            dense_preview = _build_dense_preview(parsed_rows, preview_columns, max_rows=3)

            lines += ["# Aperçu après parsing :"]
            header = " | ".join(preview_columns)
            lines += [f"# {header}"]
            for row in dense_preview:
                lines += [f"# {' | '.join(row)}"]
            lines += [""]

    lines += ["field_mapping:", ""]

    for col in ref.columns:
        lines += [f"  {col.name}:"]
        lines += [f"    target: {col.name}"]
        lines += [f"    type: {col.inferred_type}"]

        if col.inferred_semantic:
            lines += [f"    semantic: {col.inferred_semantic}    # inféré — {col.semantic_confidence:.0%}"]
        else:
            lines += ["    semantic: ~"]

        lines += [f"    es_type: {_default_es_type(col)}"]
        lines += ["    required: false"]

        if col.sample_values:
            lines += ["    # Exemples :"]
            for ex in col.sample_values[:3]:
                safe = str(ex).replace("\n", " ")[:80]
                lines += [f"    # - {safe}"]

        if col.has_nulls:
            lines += ["    # ⚠ valeurs vides observées"]

        lines += [""]

    return "\n".join(lines)


def _default_es_type(col: ColumnInfo) -> str:
    semantic_map = {
        "email": "keyword",
        "password": "password",
        "phone": "keyword",
        "username": "keyword",
        "name": "name",
        "address": "address",
        "ip": "ip",
        "url": "url",
        "country": "keyword",
    }

    if col.inferred_semantic in semantic_map:
        return semantic_map[col.inferred_semantic]

    type_map = {
        "integer": "integer",
        "float": "float",
        "boolean": "boolean",
        "date": "date",
        "string": "keyword",
    }
    return type_map.get(col.inferred_type, "keyword")
