from __future__ import annotations
import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from elasticsearch import Elasticsearch, NotFoundError

INDEX = "schrodinger_sources"

MAPPING = {
    "mappings": {
        "properties": {
            "path":               {"type": "keyword"},
            "filename":           {"type": "keyword"},
            "format":             {"type": "keyword"},
            "encoding":           {"type": "keyword"},
            "encoding_confidence":{"type": "float"},
            "size_bytes":         {"type": "long"},
            "record_count":       {"type": "long"},
            "dataset":            {"type": "keyword"},
            "target_index":       {"type": "keyword"},
            "status":             {"type": "keyword"},
            "last_offset":        {"type": "long"},
            "archive_path":       {"type": "keyword"},
            "inner_path":         {"type": "keyword"},
            "ingested_at":        {"type": "date"},
            "security_warnings":  {"type": "keyword"},
        }
    }
}


@dataclass
class SourceRecord:
    source_id: str
    path: str
    filename: str
    format: str
    encoding: str
    encoding_confidence: float
    size_bytes: int
    dataset: str
    target_index: str
    status: str               # pending | partial | done | error
    last_offset: int          # dernière ligne traitée avec succès
    record_count: int
    archive_path: Optional[str]
    inner_path: Optional[str]
    ingested_at: Optional[str]
    security_warnings: list[str]


class SourceRegistry:

    def __init__(self, es: Elasticsearch) -> None:
        self.es = es
        self._ensure_index()

    def _ensure_index(self) -> None:
        if not self.es.indices.exists(index=INDEX):
            self.es.indices.create(index=INDEX, body=MAPPING)

    # ── source_id ─────────────────────────────────────────────────────────

    @staticmethod
    def compute_id(path: str, inner_path: Optional[str] = None) -> str:
        key = f"{path}::{inner_path or ''}"
        return hashlib.sha1(key.encode()).hexdigest()[:8]

    # ── register ──────────────────────────────────────────────────────────

    def register(
        self,
        *,
        path: str,
        filename: str,
        fmt: str,
        encoding: str,
        encoding_confidence: float,
        size_bytes: int,
        dataset: str,
        target_index: str,
        archive_path: Optional[str] = None,
        inner_path: Optional[str] = None,
    ) -> tuple[str, bool]:
        """
        Enregistre une source. Retourne (source_id, already_done).
        Si la source est déjà "done", retourne (source_id, True) sans modifier.
        """
        source_id = self.compute_id(path, inner_path)

        try:
            doc = self.es.get(index=INDEX, id=source_id)
            status = doc["_source"]["status"]
            if status == "done":
                return source_id, True
            # partial ou error → on repart de l'offset existant
            return source_id, False
        except NotFoundError:
            pass

        self.es.index(
            index=INDEX,
            id=source_id,
            body={
                "path":                path,
                "filename":            filename,
                "format":              fmt,
                "encoding":            encoding,
                "encoding_confidence": encoding_confidence,
                "size_bytes":          size_bytes,
                "record_count":        0,
                "dataset":             dataset,
                "target_index":        target_index,
                "status":              "pending",
                "last_offset":         0,
                "archive_path":        archive_path,
                "inner_path":          inner_path,
                "ingested_at":         _now(),
                "security_warnings":   [],
            },
        )
        return source_id, False

    # ── checkpoint ────────────────────────────────────────────────────────

    def checkpoint(self, source_id: str, offset: int, record_count: int) -> None:
        """Sauvegarde la progression (appelé après chaque chunk réussi)."""
        self.es.update(
            index=INDEX,
            id=source_id,
            body={"doc": {
                "status":       "partial",
                "last_offset":  offset,
                "record_count": record_count,
            }},
        )

    def get_offset(self, source_id: str) -> int:
        """Retourne le dernier offset sauvegardé (0 si jamais checkpointé)."""
        try:
            doc = self.es.get(index=INDEX, id=source_id)
            return doc["_source"].get("last_offset", 0)
        except NotFoundError:
            return 0

    # ── état final ────────────────────────────────────────────────────────

    def mark_done(self, source_id: str, record_count: int) -> None:
        self.es.update(
            index=INDEX,
            id=source_id,
            body={"doc": {
                "status":       "done",
                "last_offset":  0,
                "record_count": record_count,
                "ingested_at":  _now(),
            }},
        )

    def mark_error(self, source_id: str, message: str) -> None:
        self.es.update(
            index=INDEX,
            id=source_id,
            body={"doc": {
                "status":       "error",
                "ingested_at":  _now(),
            }},
        )
        print(f"[ERROR] source {source_id} : {message}")

    def add_security_warning(self, source_id: str, warning: str) -> None:
        self.es.update(
            index=INDEX,
            id=source_id,
            body={"script": {
                "source": "ctx._source.security_warnings.add(params.w)",
                "params": {"w": warning},
            }},
        )

    # ── lecture ───────────────────────────────────────────────────────────

    def get(self, source_id: str) -> Optional[SourceRecord]:
        try:
            doc = self.es.get(index=INDEX, id=source_id)
            s = doc["_source"]
            return SourceRecord(
                source_id=source_id,
                path=s["path"],
                filename=s["filename"],
                format=s["format"],
                encoding=s["encoding"],
                encoding_confidence=s["encoding_confidence"],
                size_bytes=s["size_bytes"],
                dataset=s["dataset"],
                target_index=s["target_index"],
                status=s["status"],
                last_offset=s.get("last_offset", 0),
                record_count=s.get("record_count", 0),
                archive_path=s.get("archive_path"),
                inner_path=s.get("inner_path"),
                ingested_at=s.get("ingested_at"),
                security_warnings=s.get("security_warnings", []),
            )
        except NotFoundError:
            return None


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()
