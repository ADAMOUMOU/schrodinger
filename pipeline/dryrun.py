from __future__ import annotations
import io
import csv
import json
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional
import yaml

from pipeline.discovery import discover, FileEntry
from pipeline.detectors import detect, FileProfile

SAMPLE_ROWS = 5
INFER_ROWS = 200   # lignes analysées pour inférer les types sémantiques

SEMANTIC_HINTS = {
    "email":    ["email", "mail", "courriel", "mél", "e-mail"],
    "phone":    ["tel", "phone", "telephone", "mobile", "portable", "gsm"],
    "password": ["password", "mdp", "passwd", "pwd", "mot_de_passe", "hash", "pw"],
    "address":  ["adresse", "address", "addr", "rue", "street", "voie"],
    "username": ["username", "login", "user", "pseudo", "identifiant", "handle"],
    "ip":       ["ip", "ip_address", "ipv4", "ipv6"],
    "url":      ["url", "uri", "website", "site", "lien", "link"],
    "name":     ["nom", "prenom", "name", "firstname", "lastname", "fullname"],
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
    name: str                          # col_0 si pas de header
    source_column: Optional[int]       # index si pas de header
    inferred_type: str                 # string | integer | float | date | boolean
    inferred_semantic: Optional[str]
    semantic_confidence: float         # 0.0 → 1.0
    sample_values: list[str]
    has_nulls: bool
    is_divergent: bool = False         # présent dans certains fichiers seulement


@dataclass
class FileAnalysis:
    entry: FileEntry
    profile: FileProfile
    columns: list[ColumnInfo]
    row_count_sample: int
    error: Optional[str] = None


@dataclass
class DryRunResult:
    data_path: Path
    groups: list[list[FileAnalysis]]   # fichiers groupés par structure identique
    errors: list[tuple[FileEntry, str]]


def run(data_path: Path) -> DryRunResult:
    entries = list(discover(data_path))
    analyses: list[FileAnalysis] = []
    errors: list[tuple[FileEntry, str]] = []

    for entry in entries:
        try:
            analysis = _analyse_entry(entry)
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
    """Génère un YAML pour un groupe de fichiers à structure identique."""
    ref = analyses[0]
    schrod_dir = data_path / ".schrod"
    schrod_dir.mkdir(exist_ok=True)

    stem = Path(ref.entry.real_name).stem
    yaml_path = output_path or (schrod_dir / f"{stem}.yaml")

    # évite d'écraser un YAML existant
    if yaml_path.exists():
        backup = yaml_path.with_suffix(".yaml.bak")
        yaml_path.rename(backup)

    content = _build_yaml_content(ref, analyses)

    with open(yaml_path, "w", encoding="utf-8") as f:
        f.write(content)

    return yaml_path


# ── Analyse d'un fichier ──────────────────────────────────────────────────

def _analyse_entry(entry: FileEntry) -> FileAnalysis:
    file_obj = entry.open()
    try:
        profile = detect(entry.path, file_obj)

        # ré-ouvre après detect (seek pas toujours possible sur streams)
        file_obj.close()
        file_obj = entry.open()

        columns, row_count = _extract_columns(file_obj, profile)
        return FileAnalysis(
            entry=entry,
            profile=profile,
            columns=columns,
            row_count_sample=row_count,
        )
    finally:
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
        return _extract_txt(file_obj, profile)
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
        values = [
            row[i].strip() if i < len(row) else ""
            for row in rows
        ]
        col = _infer_column(
            name=header,
            source_column=source_columns[i],
            values=values,
        )
        columns.append(col)

    return columns, len(rows)


def _extract_json(file_obj, profile: FileProfile) -> tuple[list[ColumnInfo], int]:
    content = file_obj.read()
    if isinstance(content, bytes):
        content = content.decode(profile.encoding, errors="replace")

    try:
        data = json.loads(content.strip().split("\n")[0]) if profile.format == "ndjson" else json.loads(content)
    except json.JSONDecodeError:
        return [], 0

    if isinstance(data, list):
        rows = data[:INFER_ROWS]
    elif isinstance(data, dict):
        rows = [data]
    else:
        return [], 0

    all_keys: dict[str, list[str]] = defaultdict(list)
    for row in rows:
        if isinstance(row, dict):
            for k, v in row.items():
                all_keys[k].append(str(v) if v is not None else "")

    columns = [
        _infer_column(name=k, source_column=None, values=v)
        for k, v in all_keys.items()
    ]
    return columns, len(rows)


def _extract_txt(file_obj, profile: FileProfile) -> tuple[list[ColumnInfo], int]:
    if isinstance(file_obj.read(0), bytes):
        file_obj = io.TextIOWrapper(file_obj, encoding=profile.encoding, errors="replace")

    lines = []
    for line in file_obj:
        lines.append(line.strip())
        if len(lines) >= INFER_ROWS:
            break

    col = _infer_column(name="line", source_column=None, values=lines)
    return [col], len(lines)


# ── Inférence ─────────────────────────────────────────────────────────────

def _infer_column(
    name: str,
    source_column: Optional[int],
    values: list[str],
) -> ColumnInfo:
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

    # hint par nom de colonne
    for semantic, hints in SEMANTIC_HINTS.items():
        if any(h in name_lower for h in hints):
            return semantic, 1.0

    if not values:
        return None, 0.0

    # détection par contenu
    sample = values[:INFER_ROWS]
    n = len(sample)

    # email
    import re
    email_count = sum(1 for v in sample if re.match(r"[^@]+@[^@]+\.[^@]+", v))
    if email_count / n > 0.7:
        return "email", round(email_count / n, 2)

    # hash (password)
    hash_count = sum(
        1 for v in sample
        if any(re.match(p, v) for p, _ in HASH_PATTERNS_QUICK)
    )
    if hash_count / n > 0.7:
        return "password", round(hash_count / n, 2)

    # ip
    ip_count = sum(1 for v in sample if re.match(r"^\d{1,3}(\.\d{1,3}){3}$", v))
    if ip_count / n > 0.7:
        return "ip", round(ip_count / n, 2)

    # url
    url_count = sum(1 for v in sample if re.match(r"^https?://", v))
    if url_count / n > 0.7:
        return "url", round(url_count / n, 2)

    return None, 0.0


def _infer_type(values: list[str]) -> str:
    if not values:
        return "string"
    sample = values[:INFER_ROWS]

    int_count = float_count = date_count = bool_count = 0
    import re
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
    if int_count / n > 0.8:   return "integer"
    if float_count / n > 0.8: return "float"
    if bool_count / n > 0.8:  return "boolean"
    if date_count / n > 0.7:  return "date"
    return "string"


# ── Groupement par structure ──────────────────────────────────────────────

def _group_by_structure(analyses: list[FileAnalysis]) -> list[list[FileAnalysis]]:
    """Groupe les fichiers ayant les mêmes colonnes."""
    groups: dict[tuple, list[FileAnalysis]] = defaultdict(list)
    for a in analyses:
        key = tuple(c.name for c in a.columns)
        groups[key].append(a)
    return list(groups.values())


# ── Génération du YAML ────────────────────────────────────────────────────

def _build_yaml_content(ref: FileAnalysis, all_analyses: list[FileAnalysis]) -> str:
    sources_comment = "\n".join(
        f"# - {a.entry.display_path}" for a in all_analyses[:5]
    )
    if len(all_analyses) > 5:
        sources_comment += f"\n# ... et {len(all_analyses) - 5} autres"

    has_header = ref.profile.has_header
    delimiter = ref.profile.delimiter
    encoding = ref.profile.encoding
    confidence = ref.profile.encoding_confidence

    encoding_comment = ""
    if ref.profile.fallback_encoding:
        encoding_comment = f"  # ⚠ confiance faible ({confidence:.0%}) — vérifier"

    # détecte les colonnes divergentes entre fichiers
    all_col_sets = [set(c.name for c in a.columns) for a in all_analyses]
    common_cols = set.intersection(*all_col_sets) if all_col_sets else set()
    all_cols = set.union(*all_col_sets) if all_col_sets else set()
    divergent = all_cols - common_cols
    for col in ref.columns:
        if col.name in divergent:
            col.is_divergent = True

    lines = [
        f"# ⚠ GÉNÉRÉ PAR DRY-RUN — À COMPLÉTER AVANT UTILISATION",
        f"# Fichiers analysés : {len(all_analyses)}",
        f"{sources_comment}",
        f"",
        f"dataset: À_NOMMER",
        f"target_index: À_NOMMER",
        f"",
        f"performance:",
        f"  mode: file            # file | chunk",
        f"  workers: 4",
        f"  chunk_size: 8000",
        f"  extra_nulls: []",
        f"",
        f"dedup_fields: []        # ✏ OBLIGATOIRE — ex: [email, phone]",
        f"",
        f"validation:",
        f"  enabled: false",
        f"  mode: soft            # soft | hard",
        f"",
    ]

    if ref.profile.format == "csv":
        lines += [
            f"csv_options:",
            f"  has_header: {'true' if has_header else 'false'}",
            f"  delimiter: \"{delimiter or ','}\"",
            f"  encoding: {encoding}{encoding_comment}",
            f"",
        ]

    lines += [
        f"field_mapping:",
        f"",
    ]

    for col in ref.columns:
        divergent_note = ""
        if col.is_divergent:
            present_in = [a.entry.display_path for a in all_analyses if any(c.name == col.name for c in a.columns)]
            divergent_note = f"  # ⚠ présent dans {len(present_in)}/{len(all_analyses)} fichiers"

        source_key = col.name
        lines.append(f"  {source_key}:{divergent_note}")

        if col.source_column is not None:
            lines.append(f"    source_column: {col.source_column}")

        lines.append(f"    target: À_NOMMER")
        lines.append(f"    type: {col.inferred_type}")

        if col.inferred_semantic:
            conf_str = f"  # inféré — {col.semantic_confidence:.0%} des valeurs"
            lines.append(f"    semantic: {col.inferred_semantic}{conf_str}")
        else:
            lines.append(f"    semantic: ~")

        # es_type par défaut selon semantic
        es_type = _default_es_type(col)
        lines.append(f"    es_type: {es_type}")

        if col.inferred_semantic == "password":
            lines.append(f"    on_plaintext: reject  # ✏ reject | warn | hash_sha256 | allow")

        if col.inferred_semantic == "phone":
            lines.append(f"    default_region: \"FR\"")

        lines.append(f"    required: false")

        if col.has_nulls:
            lines.append(f"    # ⚠ valeurs nulles détectées dans l'échantillon")

        if col.sample_values:
            samples = ", ".join(f'"{v[:30]}"' for v in col.sample_values[:3])
            lines.append(f"    # exemples : {samples}")

        lines.append(f"    # skip: true")
        lines.append(f"")

    return "\n".join(lines)


def _default_es_type(col: ColumnInfo) -> str:
    semantic_map = {
        "email":    "keyword",
        "password": "password",
        "phone":    "keyword",
        "username": "keyword",
        "name":     "name",
        "address":  "address",
        "ip":       "ip",
        "url":      "url",
    }
    if col.inferred_semantic in semantic_map:
        return semantic_map[col.inferred_semantic]

    type_map = {
        "integer": "integer",
        "float":   "float",
        "boolean": "boolean",
        "date":    "date",
        "string":  "keyword",
    }
    return type_map.get(col.inferred_type, "keyword")
