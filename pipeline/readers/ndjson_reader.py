from __future__ import annotations
import json
from typing import Generator, IO

from pipeline.detectors import FileProfile
from pipeline.readers.base import BaseReader


class NdjsonReader(BaseReader):
    """
    NDJSON / JSON Lines : une ligne = un objet JSON.
    Format le plus simple et le plus rapide à streamer.
    """

    def __init__(self, chunk_size: int = 8000, profile: FileProfile = None) -> None:
        super().__init__(chunk_size)
        self.profile = profile

    def iter_chunks(self, file_obj: IO, offset: int = 0) -> Generator[list[dict], None, None]:
        if isinstance(file_obj.read(0), bytes):
            import io
            file_obj = io.TextIOWrapper(
                file_obj,
                encoding=self.profile.encoding,
                errors="replace",
            )

        if offset > 0:
            self._skip(file_obj, offset)

        chunk: list[dict] = []
        line_number = offset

        for raw_line in file_obj:
            line_number += 1
            line = raw_line.strip()

            if not line:
                continue

            try:
                record = json.loads(line)
                if isinstance(record, dict):
                    record["_line"] = line_number
                    chunk.append(record)
            except json.JSONDecodeError:
                # ligne malformée → on la skippe silencieusement
                # sera capturé par le validator si activé
                continue

            if len(chunk) >= self.chunk_size:
                yield chunk
                chunk = []

        if chunk:
            yield chunk
