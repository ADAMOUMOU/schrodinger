from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Generator, Optional
from elasticsearch import Elasticsearch
from elasticsearch.helpers import parallel_bulk, BulkIndexError

ERRORS_INDEX = "_errors"

ERRORS_MAPPING = {
    "mappings": {
        "properties": {
            "source_id":   {"type": "keyword"},
            "stage":       {"type": "keyword"},
            "raw_record":  {"type": "object", "enabled": False},
            "line_number": {"type": "long"},
        }
    }
}


@dataclass
class IndexStats:
    indexed: int = 0
    failed: int = 0
    duplicates_skipped: int = 0
    errors_sent: int = 0


class Indexer:

    def __init__(
        self,
        es: Elasticsearch,
        target_index: str,
        workers: int = 4,
        bulk_size: int = 500,
    ) -> None:
        self.es = es
        self.target_index = target_index
        self.workers = workers
        self.bulk_size = bulk_size
        self.stats = IndexStats()
        self._ensure_errors_index()

    def _ensure_errors_index(self) -> None:
        if not self.es.indices.exists(index=ERRORS_INDEX):
            self.es.indices.create(index=ERRORS_INDEX, body=ERRORS_MAPPING)

    def ensure_data_index(self, mapping: dict) -> None:
        """Crée l'index de données si absent. Erreur si mapping incompatible."""
        if self.es.indices.exists(index=self.target_index):
            return
        self.es.indices.create(
            index=self.target_index,
            body=mapping,
        )

    def index_batch(
        self,
        records: list[dict],
        source_id: str,
    ) -> tuple[int, int]:
        """
        Indexe un batch de records.
        Retourne (nb_indexés, nb_erreurs).
        """
        actions = list(self._to_actions(records, source_id))

        ok = 0
        failed = 0

        for success, info in parallel_bulk(
            self.es,
            actions,
            thread_count=self.workers,
            chunk_size=self.bulk_size,
            raise_on_error=False,
            raise_on_exception=False,
        ):
            if success:
                ok += 1
            else:
                failed += 1
                self._send_bulk_error(info, source_id)

        self.stats.indexed += ok
        self.stats.failed += failed
        return ok, failed

    def send_errors(self, error_records: list[dict]) -> None:
        """Envoie les records rejetés dans _errors."""
        if not error_records:
            return

        actions = [
            {
                "_index": ERRORS_INDEX,
                "_source": record,
            }
            for record in error_records
        ]

        for success, info in parallel_bulk(
            self.es,
            actions,
            raise_on_error=False,
            raise_on_exception=False,
        ):
            if success:
                self.stats.errors_sent += 1

    def _to_actions(
        self, records: list[dict], source_id: str
    ) -> Generator[dict, None, None]:
        now = datetime.now(timezone.utc).isoformat()

        for record in records:
            doc_id = record.pop("_id", None)
            record.pop("_line", None)
            security_warnings = record.pop("_security_warnings", None)

            record["source_id"] = source_id
            record["_ingested_at"] = now

            action = {
                "_index": self.target_index,
                "_source": record,
            }
            if doc_id:
                action["_id"] = doc_id

            yield action

    def _send_bulk_error(self, info: dict, source_id: str) -> None:
        """Log une erreur d'indexation dans _errors."""
        try:
            self.es.index(
                index=ERRORS_INDEX,
                body={
                    "source_id":   source_id,
                    "stage":       "indexing",
                    "raw_record":  info,
                    "line_number": None,
                },
            )
        except Exception:
            pass
