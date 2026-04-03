from __future__ import annotations
from abc import ABC, abstractmethod
from typing import Generator, IO


class BaseReader(ABC):
    """
    Interface commune à tous les readers.
    iter_chunks() produit des listes de dicts bruts (valeurs non castées).
    L'offset permet la reprise mid-fichier : skip les N premières lignes/records.
    """

    def __init__(self, chunk_size: int = 8000) -> None:
        self.chunk_size = chunk_size

    @abstractmethod
    def iter_chunks(
        self,
        file_obj: IO,
        offset: int = 0,
    ) -> Generator[list[dict], None, None]:
        """
        Lit file_obj par chunks de chunk_size records.
        offset : nombre de records à sauter (reprise mid-fichier).
        Yields : liste de dicts — clés = noms de colonnes (ou "col_N" si pas de header).
        """
        ...

    def _make_col_names(self, n: int) -> list[str]:
        """Génère des noms de colonnes génériques : col_0, col_1, ..."""
        return [f"col_{i}" for i in range(n)]

    def _skip(self, iterable, n: int):
        """Consomme et jette les n premiers éléments d'un itérable."""
        for _ in zip(range(n), iterable):
            pass
        return iterable
