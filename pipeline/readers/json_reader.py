from __future__ import annotations
import json
from typing import Generator, IO

from pipeline.detectors import FileProfile
from pipeline.readers.base import BaseReader

try:
    import ijson
    IJSON_AVAILABLE = True
except ImportError:
    IJSON_AVAILABLE = False


class JsonReader(BaseReader):
    """
    Supporte deux formats :
    - Array JSON   : [ {...}, {...}, ... ]   → parsing incrémental via ijson
    - Objet unique : { ... }                 → wrappé en liste d'un élément
    """

    def __init__(self, chunk_size: int = 8000, profile: FileProfile = None) -> None:
        super().__init__(chunk_size)
        self.profile = profile

    def iter_chunks(self, file_obj: IO, offset: int = 0) -> Generator[list[dict], None, None]:
        if IJSON_AVAILABLE:
            yield from self._iter_ijson(file_obj, offset)
        else:
            yield from self._iter_stdlib(file_obj, offset)

    def _iter_ijson(self, file_obj: IO, offset: int) -> Generator[list[dict], None, None]:
        # ijson attend un fichier binaire
        if hasattr(file_obj, "mode") and "b" not in getattr(file_obj, "mode", ""):
            import io
            file_obj = file_obj.buffer if hasattr(file_obj, "buffer") else io.BytesIO(
                file_obj.read().encode(self.profile.encoding, errors="replace")
            )

        items = ijson.items(file_obj, "item")

        if offset > 0:
            self._skip(items, offset)

        chunk: list[dict] = []
        index = offset

        for item in items:
            index += 1
            if isinstance(item, dict):
                item["_line"] = index
                chunk.append(item)

                if len(chunk) >= self.chunk_size:
                    yield chunk
                    chunk = []

        if chunk:
            yield chunk

    def _iter_stdlib(self, file_obj: IO, offset: int) -> Generator[list[dict], None, None]:
        """Fallback sans ijson — charge tout en mémoire (fichiers petits seulement)."""
        content = file_obj.read()
        if isinstance(content, bytes):
            content = content.decode(self.profile.encoding, errors="replace")

        data = json.loads(content)
        if isinstance(data, dict):
            data = [data]

        if offset > 0:
            data = data[offset:]

        for i in range(0, len(data), self.chunk_size):
            chunk = data[i : i + self.chunk_size]
            for j, record in enumerate(chunk):
                if isinstance(record, dict):
                    record["_line"] = offset + i + j + 1
            yield [r for r in chunk if isinstance(r, dict)]
