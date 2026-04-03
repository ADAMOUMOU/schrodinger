from __future__ import annotations
import hashlib
from typing import Optional

try:
    from pybloom_live import ScalableBloomFilter
    BLOOM_AVAILABLE = True
except ImportError:
    BLOOM_AVAILABLE = False


class Deduplicator:
    """
    Deux niveaux :
    1. Bloom filter intra-fichier (mémoire) — élimine avant d'envoyer à ES
    2. _id déterministe — ES gère la dédup globale nativement
    """

    def __init__(self, dedup_fields: list[str]) -> None:
        self.dedup_fields = dedup_fields
        self._bloom = ScalableBloomFilter(
            initial_capacity=100_000,
            error_rate=0.001,
        ) if BLOOM_AVAILABLE else None

    def compute_id(self, record: dict) -> str:
        """
        Calcule le _id ES du record.
        Si dedup_fields est vide → UUID déterministe sur tous les champs (pas de dédup).
        """
        if not self.dedup_fields:
            # pas de dédup → _id basé sur tous les champs pour éviter les collisions
            key = str(sorted(record.items()))
        else:
            parts = [str(record.get(f, "")) for f in self.dedup_fields]
            key = "|".join(parts)

        return hashlib.sha1(key.encode()).hexdigest()

    def is_duplicate(self, doc_id: str) -> bool:
        """Vérifie si le _id a déjà été vu dans ce fichier (bloom filter)."""
        if self._bloom is None:
            return False
        if doc_id in self._bloom:
            return True
        self._bloom.add(doc_id)
        return False

    def process_batch(self, records: list[dict]) -> tuple[list[dict], int]:
        """
        Ajoute _id à chaque record et filtre les doublons intra-batch.
        Retourne (records_uniques, nb_doublons_éliminés).
        """
        unique = []
        dupes = 0

        for record in records:
            doc_id = self.compute_id(record)
            if self.is_duplicate(doc_id):
                dupes += 1
                continue
            record["_id"] = doc_id
            unique.append(record)

        return unique, dupes

    def reset(self) -> None:
        """Réinitialise le bloom filter entre deux fichiers."""
        if BLOOM_AVAILABLE:
            self._bloom = ScalableBloomFilter(
                initial_capacity=100_000,
                error_rate=0.001,
            )
