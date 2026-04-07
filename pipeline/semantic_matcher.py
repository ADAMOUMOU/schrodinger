from __future__ import annotations

import math
import re
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from pipeline.dryrun import FileAnalysis, ColumnInfo

AUTO_THRESHOLD  = 0.88
AMBIG_THRESHOLD = 0.58
FINGERPRINT_SAMPLE = 500

SEMANTICS = [
    "email", "phone", "password", "address", "username",
    "ip", "url", "name", "country", "gender", "status", "date",
]

_PATTERN_PROBES = [
    ("email",    re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")),
    ("url",      re.compile(r"^https?://")),
    ("ip",       re.compile(r"^\d{1,3}(\.\d{1,3}){3}$")),
    ("phone",    re.compile(r"^[\+\d][\d\s()\-\.]{5,}$")),
    ("hash_hex", re.compile(r"^[a-f0-9]{32,128}$")),
    ("bcrypt",   re.compile(r"^\$2[aby]\$")),
    ("date",     re.compile(r"^\d{1,4}[-/\.]\d{1,2}[-/\.]\d{1,4}")),
    ("integer",  re.compile(r"^\-?\d+$")),
    ("float",    re.compile(r"^\-?\d+[,\.]\d+$")),
    ("alpha",    re.compile(r"^[A-Za-zÀ-ÿ\s\-\']+$")),
    ("alnum",    re.compile(r"^[A-Za-z0-9\s\-\_\.]+$")),
]

_DIM = len(_PATTERN_PROBES) + len(SEMANTICS) + 6


@dataclass
class ColumnFingerprint:
    col_name:   str
    file_label: str
    vector:     list[float]
    sample:     list[str]
    semantic:   Optional[str] = None
    confidence: float = 0.0


@dataclass
class SemanticMatch:
    file_a:         str
    col_a:          str
    file_b:         str
    col_b:          str
    score:          float
    kind:           str
    suggested_name: str
    sample_a:       list[str] = field(default_factory=list)
    sample_b:       list[str] = field(default_factory=list)
    semantic_a:     Optional[str] = None
    semantic_b:     Optional[str] = None


@dataclass
class ColumnGroup:
    """A group of columns from different files that share the same semantic."""
    suggested_name: str
    kind: str                          # "auto" | "ambiguous"
    min_score: float
    members: list[ColumnFingerprint]   # all columns in this group


def build_fingerprint(
    col_name:   str,
    file_label: str,
    values:     list[str],
    semantic:   Optional[str] = None,
    sem_conf:   float = 0.0,
) -> Optional[ColumnFingerprint]:
    def _is_null(v: str) -> bool:
        if v is None: return True
        return str(v).strip().lower() in ("", "-", "null", "n/a", "na", "\\n", "nan")

    non_null = [v for v in values if not _is_null(v)]
    if len(non_null) < 5:
        return None
    
    n = len(non_null)
    vec: list[float] = []

    for _, pat in _PATTERN_PROBES:
        hits = sum(1 for v in non_null if pat.search(v))
        vec.append(hits / n)

    for sem in SEMANTICS:
        vec.append(sem_conf if sem == semantic and sem_conf > 0 else 0.0)

    lengths  = [len(v) for v in non_null]
    mean_len = sum(lengths) / n
    variance = sum((l - mean_len) ** 2 for l in lengths) / n
    vec.append(min(mean_len / 200.0, 1.0))
    vec.append(min(math.sqrt(variance) / 100.0, 1.0))

    vec.append(_normalised_entropy(non_null))
    vec.append(1.0 - (len(non_null) / (len(values) or 1)))
    vec.append(1.0 if any("@" in v for v in non_null[:100]) else 0.0)
    vec.append(1.0 if any(v.startswith("+") for v in non_null[:100]) else 0.0)

    seen: list[str] = []
    for v in non_null:
        sv = str(v).strip()[:60]
        if sv and sv not in seen:
            seen.append(sv)
        if len(seen) >= 8:
            break

    return ColumnFingerprint(
        col_name=col_name,
        file_label=file_label,
        vector=vec,
        sample=seen,
        semantic=semantic,
        confidence=sem_conf,
    )


def _normalised_entropy(values: list[str]) -> float:
    if not values:
        return 0.0
    freq: dict[str, int] = {}
    for v in values[:FINGERPRINT_SAMPLE]:
        freq[v] = freq.get(v, 0) + 1
    total = sum(freq.values())
    if total == 0:
        return 0.0
    entropy = -sum((c / total) * math.log2(c / total) for c in freq.values() if c > 0)
    max_e = math.log2(total) if total > 1 else 1.0
    return min(entropy / max_e, 1.0)


def compute_similarity(fp_a: ColumnFingerprint, fp_b: ColumnFingerprint) -> float:
    a, b = fp_a.vector, fp_b.vector
    weights = (
        [2.5] * len(_PATTERN_PROBES)
        + [3.0] * len(SEMANTICS)
        + [0.8, 0.6, 0.5, 0.3, 1.5, 1.2]
    )
    dot   = sum(w * ai * bi for w, ai, bi in zip(weights, a, b))
    mag_a = math.sqrt(sum(w * ai * ai for w, ai in zip(weights, a)))
    mag_b = math.sqrt(sum(w * bi * bi for w, bi in zip(weights, b)))
    if mag_a == 0 or mag_b == 0:
        return 0.0
    return min(dot / (mag_a * mag_b), 1.0)


def cross_match_analyses(analyses: "list[FileAnalysis]") -> list[SemanticMatch]:
    fps: list[ColumnFingerprint] = []
    for analysis in analyses:
        label = analysis.entry.display_path
        for col in analysis.columns:
            fp = build_fingerprint(
                col_name=col.name,
                file_label=label,
                values=col.sample_values,
                semantic=col.inferred_semantic,
                sem_conf=col.semantic_confidence,
            )
            if fp is not None:
                fps.append(fp)

    matches: list[SemanticMatch] = []
    seen: set[frozenset] = set()

    for i, fp_a in enumerate(fps):
        for j, fp_b in enumerate(fps):
            if j <= i or fp_a.file_label == fp_b.file_label:
                continue
            pair_key = frozenset({(fp_a.file_label, fp_a.col_name),
                                   (fp_b.file_label, fp_b.col_name)})
            if pair_key in seen:
                continue
            seen.add(pair_key)

            score = compute_similarity(fp_a, fp_b)
            if score < AMBIG_THRESHOLD:
                continue

            matches.append(SemanticMatch(
                file_a=fp_a.file_label,
                col_a=fp_a.col_name,
                file_b=fp_b.file_label,
                col_b=fp_b.col_name,
                score=score,
                kind="auto" if score >= AUTO_THRESHOLD else "ambiguous",
                suggested_name=_suggest_canonical_name(fp_a, fp_b),
                sample_a=fp_a.sample,
                sample_b=fp_b.sample,
                semantic_a=fp_a.semantic,
                semantic_b=fp_b.semantic,
            ))

    matches.sort(key=lambda m: m.score, reverse=True)
    return matches


def group_matches(
    matches: list[SemanticMatch],
    analyses: "list[FileAnalysis]",
) -> list[ColumnGroup]:
    """
    Merge pairwise matches into column groups via union-find.
    A group = all columns across files that represent the same field.
    """
    fps_by_key: dict[tuple[str, str], ColumnFingerprint] = {}
    for analysis in analyses:
        label = analysis.entry.display_path
        for col in analysis.columns:
            fp = build_fingerprint(
                col_name=col.name,
                file_label=label,
                values=col.sample_values,
                semantic=col.inferred_semantic,
                sem_conf=col.semantic_confidence,
            )
            if fp is not None:
                fps_by_key[(label, col.name)] = fp

    parent: dict[tuple[str, str], tuple[str, str]] = {}

    def find(k):
        while parent.get(k, k) != k:
            parent[k] = parent.get(parent[k], parent[k])
            k = parent[k]
        return k

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[ra] = rb

    for m in matches:
        union((m.file_a, m.col_a), (m.file_b, m.col_b))

    clusters: dict[tuple[str, str], list[tuple[str, str]]] = defaultdict(list)
    all_keys = set()
    for m in matches:
        all_keys.add((m.file_a, m.col_a))
        all_keys.add((m.file_b, m.col_b))
    for k in all_keys:
        clusters[find(k)].append(k)

    scores_by_pair: dict[frozenset, float] = {}
    kinds_by_pair: dict[frozenset, str] = {}
    for m in matches:
        pk = frozenset({(m.file_a, m.col_a), (m.file_b, m.col_b)})
        scores_by_pair[pk] = m.score
        kinds_by_pair[pk] = m.kind

    groups: list[ColumnGroup] = []
    for root, members_keys in clusters.items():
        members = [fps_by_key[k] for k in members_keys if k in fps_by_key]
        if len(members) < 2:
            continue

        relevant_scores = []
        has_ambiguous = False
        for mk in members_keys:
            for mk2 in members_keys:
                pk = frozenset({mk, mk2})
                if pk in scores_by_pair:
                    relevant_scores.append(scores_by_pair[pk])
                    if kinds_by_pair.get(pk) == "ambiguous":
                        has_ambiguous = True

        min_score = min(relevant_scores) if relevant_scores else 0
        kind = "ambiguous" if has_ambiguous else "auto"

        best_name = None
        for fp in members:
            if fp.semantic and fp.confidence >= 0.8:
                best_name = fp.semantic
                break
        if not best_name:
            def _name_score(n):
                return 0 if re.match(r"^(col_|part_|field_|_)\d+$", n.lower()) else len(n)
            best_name = max((fp.col_name for fp in members), key=_name_score)

        groups.append(ColumnGroup(
            suggested_name=best_name,
            kind=kind,
            min_score=min_score,
            members=members,
        ))

    groups.sort(key=lambda g: g.min_score, reverse=True)
    return groups


def _suggest_canonical_name(fp_a: ColumnFingerprint, fp_b: ColumnFingerprint) -> str:
    if fp_a.semantic and fp_a.confidence >= 0.8:
        return fp_a.semantic
    if fp_b.semantic and fp_b.confidence >= 0.8:
        return fp_b.semantic

    def _score(name: str) -> int:
        return 0 if re.match(r"^(col_|part_|field_|_)\d+$", name.lower()) else len(name)

    return fp_b.col_name if _score(fp_b.col_name) > _score(fp_a.col_name) else fp_a.col_name
