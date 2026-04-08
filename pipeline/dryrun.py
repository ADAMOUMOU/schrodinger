from __future__ import annotations

import csv
import io
import json
import re
from collections import defaultdict, Counter
from dataclasses import dataclass
from pathlib import Path
from statistics import mean
from typing import Optional
import yaml
from rich.prompt import Confirm

from pipeline.discovery import discover, FileEntry
from pipeline.detectors import detect, FileProfile


SAMPLE_ROWS = 5
INFER_ROWS = 3000
RAW_PATTERN_SAMPLE = 500
CROSS_MATCH_SAMPLE = 500

SEMANTIC_HINTS = {
    "email": ["email", "mail", "courriel", "mél", "e-mail"],
    "phone": ["tel", "phone", "telephone", "mobile", "portable", "gsm"],
    "password": ["password", "mdp", "passwd", "pwd", "mot_de_passe", "hash", "pw"],
    "address": ["adresse", "address", "addr", "rue", "street", "voie"],
    "username": ["username", "login", "user", "pseudo", "identifiant", "handle"],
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

HEADER_HINTS = {
    "id", "phone", "email", "first_name", "last_name", "gender", "birthday",
    "locale", "hometown", "location", "link", "username", "name", "country",
    "city", "mobile", "tel", "mail"
}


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


def run(data_path: Path, interactive: bool = False) -> DryRunResult:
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
    result = DryRunResult(data_path=data_path, groups=groups, errors=errors)

    if interactive and Confirm.ask("start interactive configuration ?", default=True):
        from pipeline.configure import interactive_configure
        interactive_configure(result, data_path)

    return result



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
        first_row = next(reader)
    except StopIteration:
        return [], 0

    has_header = _looks_like_header(first_row)
    
    if has_header:
        headers = [h.strip() or f"col_{i}" for i, h in enumerate(first_row)]
        source_columns = [None] * len(headers)
    else:
        headers = [f"col_{i}" for i in range(len(first_row))]
        source_columns = list(range(len(first_row)))
        rows.append(first_row)

    for row in reader:
        rows.append(row)
        if len(rows) >= INFER_ROWS:
            break

    # CRITICAL FIX: Determine the ACTUAL column count
    # Use the MAXIMUM of header length and most common data row length
    # This handles cases where data rows have MORE columns than the header
    row_lengths = Counter(len(row) for row in rows)
    most_common_data_len, _ = row_lengths.most_common(1)[0] if row_lengths else (0, 0)
    
    header_len = len(headers) if has_header else 0
    actual_col_count = max(header_len, most_common_data_len)
    
    # If data rows consistently have MORE columns than header, extend headers
    if most_common_data_len > header_len and most_common_data_len >= len(rows) * 0.8:
        # Data has more columns - extend with generic names
        for i in range(header_len, most_common_data_len):
            headers.append(f"col_{i}")
            source_columns.append(None)
        actual_col_count = most_common_data_len

    # CRITICAL FIX: Validate column alignment
    # Check if ALL rows have consistent column count
    consistent_row_count = sum(1 for row in rows if len(row) == actual_col_count)
    consistency_ratio = consistent_row_count / len(rows) if rows else 0
    
    # If less than 70% of rows match the expected column count, data is misaligned
    if consistency_ratio < 0.70:
        # Fallback: treat as TXT (single column)
        file_obj.seek(0)
        lines = [line.rstrip("\n\r") for line in file_obj][:INFER_ROWS]
        col = _infer_column(name="line", source_column=None, values=lines)
        return [col], len(lines)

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
    max_chars = 6000

    for i, line in enumerate(file_obj):
        if i >= max_lines:
            break
        line = line.rstrip("\n\r")
        if not line:
            continue
        lines.append(line[:max_chars])

    # if no \n after header
    if len(lines) >= 2:
        import re
        
        best_delim = ","
        best_count = 0
        for delim in [",", ";", "\t", "|"]:
            c = lines[1].count(delim)
            if c > best_count:
                best_count = c
                best_delim = delim
                
        if best_count >= 2:
            for i in range(min(5, len(lines))):
                parts = lines[i].split(best_delim)
                glued_found = False
                
                for j, part in enumerate(parts[:25]):
                    m = re.match(r'^([a-zA-Z_*\s]+)([\d\+].*)$', part)
                    if m:
                        valid_headers = sum(1 for h in parts[:j] if h.replace('_', '').replace('-', '').replace(' ', '').strip().isalpha() or h.strip() == "")
                        
                        if j >= 3 and valid_headers / max(1, j) >= 0.7:
                            parts[j] = m.group(1).rstrip()
                            lines[i] = best_delim.join(parts[:j + 1])
                            lines.insert(i + 1, m.group(2) + best_delim + best_delim.join(parts[j + 1:]))
                            glued_found = True
                            break
                if glued_found:
                    break

    col = _infer_column(name="line", source_column=None, values=lines)
    return [col], len(lines), lines


def _infer_column(name: str, source_column: Optional[int], values: list[str]) -> ColumnInfo:
    def _is_null(v: str) -> bool:
        if v is None: return True
        s = str(v).strip().lower()
        return s in ("", "-", "null", "n/a", "na", "\\n", "nan")

    non_null = [v for v in values if not _is_null(v)]
    has_nulls = len(non_null) < len(values)
    semantic, confidence = _infer_semantic(name, non_null)
    inferred_type = _infer_type(non_null)
    sample = [v if v is not None else "" for v in values[:CROSS_MATCH_SAMPLE]]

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

    email_count = sum(1 for v in sample if re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", v))
    if email_count / n > 0.9:
        return "email", round(email_count / n, 2)

    url_count = sum(1 for v in sample if re.match(r"^https?://", v))
    if url_count / n > 0.9:
        return "url", round(url_count / n, 2)

    ip_count = sum(1 for v in sample if re.match(r"^\d{1,3}(\.\d{1,3}){3}$", v))
    if ip_count / n > 0.95:
        return "ip", round(ip_count / n, 2)

    phone_count = sum(1 for v in sample if _looks_like_phone(v))
    if phone_count / n > 0.9:
        return "phone", round(phone_count / n, 2)

    gender_count = sum(1 for v in sample if v.strip().lower() in {"male", "female", "m", "f"})
    if gender_count / n > 0.9:
        return "gender", round(gender_count / n, 2)

    status_count = sum(1 for v in sample if v.strip().lower() in {
        "single", "married", "engaged", "divorced", "widowed"
    })
    if status_count / n > 0.8:
        return "status", round(status_count / n, 2)

    country_count = sum(1 for v in sample if _looks_like_country_or_location(v))
    if country_count / n > 0.8:
        return "location", round(country_count / n, 2)

    hash_count = sum(1 for v in sample if any(re.match(p, v) for p, _ in HASH_PATTERNS_QUICK))
    if hash_count / n > 0.8:
        return "password", round(hash_count / n, 2)

    name_count = sum(1 for v in sample if _looks_like_name(v))
    if name_count / n > 0.8:
        return "name", round(name_count / n, 2)

    return None, 0.0


def _infer_type(values: list[str]) -> str:
    if not values:
        return "string"

    sample = values[:INFER_ROWS]
    int_count = float_count = date_count = bool_count = 0

    for v in sample:
        if _looks_like_phone(v):
            continue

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

        if _looks_like_date(v):
            date_count += 1

    n = len(sample)
    if int_count / n > 0.9:
        return "integer"
    if float_count / n > 0.9:
        return "float"
    if bool_count / n > 0.9:
        return "boolean"
    if date_count / n > 0.8:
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
    columns = parser.get("columns") or []

    if mode == "delimiter":
        delimiter = parser.get("delimiter")
        max_splits = parser.get("max_splits")
        parsed_rows = []

        for line in lines[:RAW_PATTERN_SAMPLE]:
            parts = line.split(delimiter, max_splits if max_splits is not None else -1)
            parts = _fit_parts(parts, columns, delimiter)
            parsed_rows.append(dict(zip(columns, parts)))

        return {
            "mode": "delimiter",
            "source_field": source_field,
            "delimiter": delimiter,
            "columns": columns,
            "parsed_rows": parsed_rows,
            "confidence": 1.0,
        }

    if mode == "csv":
        delimiter = parser.get("delimiter")
        quotechar = parser.get("quotechar", '"')
        parsed_rows = []

        for line in lines[:RAW_PATTERN_SAMPLE]:
            try:
                reader = csv.reader([line], delimiter=delimiter, quotechar=quotechar)
                parts = next(reader, [])
            except Exception:
                continue

            parts = _fit_parts(parts, columns, delimiter)
            parsed_rows.append(dict(zip(columns, parts)))

        return {
            "mode": "csv",
            "source_field": source_field,
            "delimiter": delimiter,
            "quotechar": quotechar,
            "columns": columns,
            "parsed_rows": parsed_rows,
            "confidence": 1.0,
        }

    if mode == "regex":
        pattern = parser.get("pattern")
        compiled = re.compile(pattern)
        parsed_rows = []
        inferred_columns = []

        for line in lines[:RAW_PATTERN_SAMPLE]:
            m = compiled.match(line)
            if not m:
                continue
            row = m.groupdict()
            if row:
                parsed_rows.append(row)
                if not inferred_columns:
                    inferred_columns = list(row.keys())

        if not parsed_rows:
            return None

        return {
            "mode": "regex",
            "source_field": source_field,
            "pattern": pattern,
            "columns": inferred_columns,
            "parsed_rows": parsed_rows,
            "confidence": 1.0,
        }

    return None


def _auto_detect_raw_pattern(lines: list[str]) -> Optional[dict]:
    if not lines:
        return None

    candidates = [",", "\t", ";", "|", ":"]
    best = None

    for delim in candidates:
        candidate_csv = _score_csv_candidate(lines, delim)
        candidate_delim = _score_delimiter_candidate(lines, delim)

        for candidate in (candidate_csv, candidate_delim):
            if candidate is None:
                continue
            if best is None or candidate["score"] > best["score"]:
                best = candidate

    if best and best["score"] >= 0.72:
        best.pop("score", None)
        return best
    return None


def _score_csv_candidate(lines: list[str], delim: str) -> Optional[dict]:
    parsed_rows = []
    lengths = []
    quote_lines = 0
    broken = 0
    starts_with_delim = []  # Track if rows start with the delimiter

    for line in lines[:RAW_PATTERN_SAMPLE]:
        if delim not in line:
            continue
        if '"' in line:
            quote_lines += 1
        
        # Track whether this line starts with the delimiter
        stripped_line = line.lstrip()
        starts_with_delim.append(stripped_line.startswith(delim))
        
        try:
            row = next(csv.reader([line], delimiter=delim, quotechar='"'))
        except Exception:
            broken += 1
            continue
        if len(row) <= 1:
            continue
        parsed_rows.append(row)
        lengths.append(len(row))

    if len(parsed_rows) < max(10, int(len(lines[:RAW_PATTERN_SAMPLE]) * 0.4)):
        return None

    # CRITICAL FIX: IMMEDIATE REJECTION if rows show alternating delimiter-start pattern
    # This is the signature of misaligned data (header rows vs data rows with different structure)
    if starts_with_delim:
        starts_count = sum(1 for x in starts_with_delim if x)
        total_checked = len(starts_with_delim)
        
        # Check if we have a mixed pattern (some start with delim, some don't)
        if 0 < starts_count < total_checked:
            mix_ratio = min(starts_count, total_checked - starts_count) / total_checked
            
            # If more than 5% of rows show mixed pattern, REJECT IMMEDIATELY
            if mix_ratio > 0.05:
                # Verify if it's an alternating pattern (strong misalignment signal)
                alternations = sum(1 for i in range(len(starts_with_delim)-1) 
                                 if starts_with_delim[i] != starts_with_delim[i+1])
                
                # If 30%+ of transitions are alternations, this is definitely misaligned
                if alternations >= len(starts_with_delim) * 0.3:
                    return None  # IMMEDIATE REJECTION

    # Apply penalty for remaining cases (less severe mixed patterns)
    misalignment_penalty = 0.0
    if starts_with_delim:
        starts_count = sum(1 for x in starts_with_delim if x)
        if 0 < starts_count < len(starts_with_delim):
            mix_ratio = min(starts_count, len(starts_with_delim) - starts_count) / len(starts_with_delim)
            if mix_ratio > 0.05:
                misalignment_penalty = 0.6 + (0.3 * mix_ratio)

    common_len, common_freq = Counter(lengths).most_common(1)[0]
    stability = common_freq / len(lengths)
    coverage = len(parsed_rows) / min(len(lines), RAW_PATTERN_SAMPLE)
    quote_bonus = 0.12 if quote_lines > 0 else 0.0
    break_penalty = 0.2 if broken > 0 else 0.0
    
    # Additional penalty: check if column positions have inconsistent content
    # (e.g., column 0 is sometimes empty, sometimes has "id")
    alignment_check_penalty = 0.0
    if parsed_rows and len(parsed_rows) >= 4:
        sample_rows = parsed_rows[:min(20, len(parsed_rows))]
        width = len(sample_rows[0])
        inconsistent_cols = 0
        
        for col_idx in range(width):
            col_values = [row[col_idx].strip() if col_idx < len(row) else "" for row in sample_rows]
            has_empty = any(v == "" for v in col_values)
            has_non_empty = any(v != "" for v in col_values)
            # If a column has BOTH empty and non-empty values in alternating pattern, it's misaligned
            if has_empty and has_non_empty:
                # Check for alternating pattern (empty, filled, empty, filled...)
                empty_positions = [i for i, v in enumerate(col_values) if v == ""]
                filled_positions = [i for i, v in enumerate(col_values) if v != ""]
                
                # If both lists are significant, this column is inconsistently aligned
                if len(empty_positions) >= 2 and len(filled_positions) >= 2:
                    # Check if it's an alternating pattern (strong misalignment signal)
                    sorted_positions = sorted(empty_positions + filled_positions)
                    alternations = sum(1 for i in range(len(sorted_positions)-1) 
                                     if (sorted_positions[i] in empty_positions) != (sorted_positions[i+1] in empty_positions))
                    if alternations >= len(sorted_positions) * 0.5:  # 50%+ alternations
                        inconsistent_cols += 1
        
        if inconsistent_cols >= 2:  # Multiple columns with alternating patterns
            alignment_check_penalty = 0.5 + (0.3 * inconsistent_cols / width)

    score = (coverage * 0.35) + (stability * 0.45) + quote_bonus - break_penalty - misalignment_penalty - alignment_check_penalty

    if common_len < 2 or stability < 0.75:
        return None

    filtered_rows = [r for r in parsed_rows if len(r) == common_len][:RAW_PATTERN_SAMPLE]
    if _looks_too_broken(filtered_rows):
        return None

    columns = filtered_rows[0]
    data_rows = filtered_rows[1:]

    if _looks_like_header(columns):
        header = [_sanitize_col_name(c, i) for i, c in enumerate(columns)]
        parsed_dicts = [dict(zip(header, r)) for r in data_rows if len(r) == len(header)]
        return {
            "mode": "csv",
            "source_field": "line",
            "delimiter": delim,
            "quotechar": '"',
            "columns": header,
            "parsed_rows": parsed_dicts,
            "score": score + 0.08,
            "confidence": round(min(score + 0.08, 0.99), 3),
        }

    header = [f"part_{i+1}" for i in range(common_len)]
    parsed_dicts = [dict(zip(header, r)) for r in filtered_rows if len(r) == len(header)]
    return {
        "mode": "csv",
        "source_field": "line",
        "delimiter": delim,
        "quotechar": '"',
        "columns": header,
        "parsed_rows": parsed_dicts,
        "score": score,
        "confidence": round(min(score, 0.99), 3),
    }


def _score_delimiter_candidate(lines: list[str], delim: str) -> Optional[dict]:
    matches = []
    counts = []
    starts_with_delim = []  # Track alignment consistency

    for line in lines[:RAW_PATTERN_SAMPLE]:
        test_line = line
        if delim == ":":
            test_line = test_line.replace("https://", "https//").replace("http://", "http//")

        if delim not in test_line:
            continue
        count = test_line.count(delim)
        if count < 1:
            continue
        
        # Track if line starts with delimiter (after stripping whitespace)
        stripped_test = test_line.lstrip()
        starts_with_delim.append(stripped_test.startswith(delim))
        
        counts.append(count)
        matches.append(line)

    if not matches:
        return None

    coverage = len(matches) / min(len(lines), RAW_PATTERN_SAMPLE)
    common = Counter(counts).most_common(1)
    if not common:
        return None

    common_count, common_freq = common[0]
    stability = common_freq / len(counts)
    columns_count = common_count + 1

    if coverage < 0.85 or stability < 0.85 or columns_count < 2:
        return None

    # Build parsed_rows first before checking alignment
    parsed_rows = []
    for line in lines[:RAW_PATTERN_SAMPLE]:
        test_line = line
        if delim == ":":
            test_line = test_line.replace("https://", "https//").replace("http://", "http//")
        parts = test_line.split(delim, common_count)

        # Restore the // to : for URLs if we split by colon and masked it
        if delim == ":":
            parts = [p.replace("https//", "https://").replace("http//", "http://") for p in parts]

        if len(parts) < columns_count:
            parts += [""] * (columns_count - len(parts))
        elif len(parts) > columns_count:
            head = parts[:columns_count - 1]
            tail = delim.join(parts[columns_count - 1:])
            parts = head + [tail]
        parsed_rows.append(parts)

    # CRITICAL FIX: IMMEDIATE REJECTION for alternating delimiter-start pattern
    if starts_with_delim:
        starts_count = sum(1 for x in starts_with_delim if x)
        total_checked = len(starts_with_delim)
        
        if 0 < starts_count < total_checked:
            mix_ratio = min(starts_count, total_checked - starts_count) / total_checked
            
            if mix_ratio > 0.05:
                alternations = sum(1 for i in range(len(starts_with_delim)-1) 
                                 if starts_with_delim[i] != starts_with_delim[i+1])
                
                if alternations >= len(starts_with_delim) * 0.3:
                    return None  # IMMEDIATE REJECTION

    # Apply penalties for remaining cases
    misalignment_penalty = 0.0
    if starts_with_delim:
        starts_count = sum(1 for x in starts_with_delim if x)
        mix_ratio = min(starts_count, len(starts_with_delim) - starts_count) / len(starts_with_delim)
        if mix_ratio > 0.05:
            misalignment_penalty = 0.6 + (0.3 * mix_ratio)

    # Additional penalty for alternating empty/filled pattern in columns
    alignment_check_penalty = 0.0
    if parsed_rows and len(parsed_rows) >= 4:
        sample_rows = parsed_rows[:min(20, len(parsed_rows))]
        width = len(sample_rows[0])
        inconsistent_cols = 0

        for col_idx in range(width):
            col_values = [row[col_idx].strip() if col_idx < len(row) else "" for row in sample_rows]
            has_empty = any(v == "" for v in col_values)
            has_non_empty = any(v != "" for v in col_values)
            if has_empty and has_non_empty:
                empty_positions = [i for i, v in enumerate(col_values) if v == ""]
                filled_positions = [i for i, v in enumerate(col_values) if v != ""]
                if len(empty_positions) >= 2 and len(filled_positions) >= 2:
                    sorted_positions = sorted(empty_positions + filled_positions)
                    alternations = sum(1 for i in range(len(sorted_positions)-1)
                                     if (sorted_positions[i] in empty_positions) != (sorted_positions[i+1] in empty_positions))
                    if alternations >= len(sorted_positions) * 0.5:
                        inconsistent_cols += 1

        if inconsistent_cols >= 2:
            alignment_check_penalty = 0.5 + (0.3 * inconsistent_cols / width)

    consistent_rows = [r for r in parsed_rows if len(r) == columns_count]
    if _looks_too_broken(consistent_rows):
        return None

    score = (coverage * 0.45) + (stability * 0.45) - (0.08 if _contains_probable_csv(lines[:30], delim) else 0.0) - misalignment_penalty - alignment_check_penalty

    columns = [f"part_{i+1}" for i in range(columns_count)]
    parsed_dicts = [dict(zip(columns, r)) for r in consistent_rows]
    return {
        "mode": "delimiter",
        "source_field": "line",
        "delimiter": delim,
        "columns": columns,
        "max_splits": common_count,
        "parsed_rows": parsed_dicts,
        "score": score,
        "confidence": round(min(score, 0.99), 3),
    }


def _fit_parts(parts: list[str], columns: list[str], delimiter: str) -> list[str]:
    if not columns:
        return parts

    if len(parts) < len(columns):
        parts += [""] * (len(columns) - len(parts))
    elif len(parts) > len(columns):
        head = parts[:len(columns) - 1]
        tail = delimiter.join(parts[len(columns) - 1:])
        parts = head + [tail]

    return parts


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
            if val not in ("", None):
                sval = str(val).strip()
                if sval and sval not in non_empty_per_col[col]:
                    non_empty_per_col[col].append(sval)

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
        "# GENERATED CONFIG - review and edit as needed",
        f"# files analyzed : {len(all_analyses)}",
        sources_comment,
        "",
        f"dataset: {(existing_yaml or {}).get('dataset', 'TODO')}",
        f"target_index: {(existing_yaml or {}).get('target_index', 'TODO')}",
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

            if active["mode"] in ("delimiter", "csv"):
                lines += [f"  delimiter: \"{active['delimiter']}\""]

            if active["mode"] == "delimiter":
                lines += [f"  max_splits: {active.get('max_splits', len(columns)-1)}"]

            if active["mode"] == "csv":
                lines += [f"  quotechar: '{active.get('quotechar', '\"')}'"]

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

            lines += [f"# auto detected pattern — confidence: {active.get('confidence', 0.0):.0%}"]
            lines += ["# preview after parsing :"]
            lines += [f"# {' | '.join(preview_columns)}"]
            for row in dense_preview:
                lines += [f"# {' | '.join(row)}"]
            lines += [""]

    lines += ["field_mapping:", ""]

    for col in ref.columns:
        lines += [f"  {col.name}:"]
        lines += [f"    target: {col.name}"]
        lines += [f"    type: {col.inferred_type}"]

        if col.inferred_semantic:
            lines += [f"    semantic: {col.inferred_semantic}    # inferred — {col.semantic_confidence:.0%}"]
        else:
            lines += ["    semantic: ~"]

        lines += [f"    es_type: {_default_es_type(col)}"]
        lines += ["    required: false"]

        if col.sample_values:
            lines += ["    # Exemples :"]
            for ex in col.sample_values[:SAMPLE_ROWS]:
                safe = str(ex).replace("\n", " ")[:100]
                lines += [f"    # - {safe}"]

        if col.has_nulls:
            lines += ["    # empty values detected in sample"]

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
        "location": "keyword",
        "gender": "keyword",
        "status": "keyword",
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


def _looks_like_phone(v: str) -> bool:
    s = v.strip()
    if not s:
        return False
    if re.search(r"[A-Za-z]", s):
        return False
    digits = re.sub(r"\D", "", s)
    if len(digits) < 7 or len(digits) > 15:
        return False
    if s.startswith("+"):
        return True
    if re.search(r"[()\s.-]", s):
        return True
    if s.startswith("0") and len(digits) >= 8:
        return True
    return False


def _looks_like_date(v: str) -> bool:
    s = v.strip()
    return bool(re.match(r"^\d{1,4}[-/\.]\d{1,2}[-/\.]\d{1,4}", s))


def _looks_like_name(v: str) -> bool:
    s = v.strip()
    if not s:
        return False
    if re.match(r"^https?://", s):
        return False
    if s.lower() in {"male", "female", "single", "married", "engaged", "divorced", "widowed"}:
        return False
    if re.match(r"^[a-z]{2}_[A-Z]{2}$", s):
        return False
    if re.match(r"^\d+$", s):
        return False
    return bool(re.search(r"[A-Za-zÀ-ÿ؀-ۿ]", s))


def _looks_like_country_or_location(v: str) -> bool:
    s = v.strip()
    if not s or len(s) > 50:
        return False
    if re.match(r"^https?://", s) or "//www." in s:
        return False
    if re.search(r"\d{3,}", s) or s.count(",") > 2:
        return False
    if "," in s:
        return True
    words = s.split()
    return 1 <= len(words) <= 4 and all(re.search(r"[A-Za-zÀ-ÿ؀-ۿ]", w) for w in words)


def _looks_like_header(row: list[str]) -> bool:
    normalized = []
    for cell in row:
        s = cell.strip().lower().replace(" ", "_")
        s = re.sub(r"[^a-z0-9_]+", "", s)
        if s:
            normalized.append(s)

    if not normalized:
        return False

    hint_hits = sum(1 for s in normalized if s in HEADER_HINTS)
    alpha_cells = sum(1 for s in normalized if re.match(r"^[a-z_][a-z0-9_]*$", s))
    return hint_hits >= 1 and alpha_cells >= max(2, len(normalized) // 2)


def _sanitize_col_name(value: str, idx: int) -> str:
    s = value.strip().lower().replace(" ", "_")
    s = re.sub(r"[^a-z0-9_]+", "", s)
    return s or f"part_{idx+1}"


def _contains_probable_csv(lines: list[str], delim: str) -> bool:
    if delim == ":":
        return False
    quote_lines = sum(1 for line in lines if '"' in line and delim in line)
    return quote_lines >= 2


def _looks_too_broken(rows: list[list[str]]) -> bool:
    if not rows:
        return True

    width = len(rows[0])
    if width <= 1:
        return True

    empty_ratios = []
    for i in range(width):
        col_vals = [r[i].strip() if i < len(r) else "" for r in rows]
        empty = sum(1 for v in col_vals if not v)
        empty_ratios.append(empty / len(col_vals))

    avg_empty = mean(empty_ratios)
    
    # CRITICAL FIX #1: Lowered threshold from 0.80 to 0.50
    # A ratio > 0.50 means too many empty cells, indicating misalignment
    if avg_empty > 0.50:
        return True
    
    # CRITICAL FIX #2: Detect alternating empty/filled pattern
    # This catches cases where header rows and data rows have different alignments
    if len(rows) >= 4:
        for col_idx in range(width):
            col_vals = [r[col_idx].strip() if col_idx < len(r) else "" for r in rows]
            is_empty = [v == "" for v in col_vals]
            
            # Count alternations: empty->filled or filled->empty
            alternations = sum(1 for i in range(len(is_empty)-1) if is_empty[i] != is_empty[i+1])
            
            # If more than 40% of transitions are alternations, it's a misalignment pattern
            if alternations >= len(is_empty) * 0.4:
                return True
    
    return False
