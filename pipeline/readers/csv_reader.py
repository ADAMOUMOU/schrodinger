from __future__ import annotations
import csv
import io
from typing import Generator, IO

from pipeline.detectors import FileProfile
from pipeline.readers.base import BaseReader


class CsvReader(BaseReader):

    def __init__(self, chunk_size: int = 8000, profile: FileProfile = None) -> None:
        super().__init__(chunk_size)
        self.profile = profile
        self.delimiter = profile.delimiter or ","
        self.has_header = profile.has_header if profile.has_header is not None else True

    def iter_chunks(self, file_obj: IO, offset: int = 0) -> Generator[list[dict], None, None]:
        # file_obj peut être un TextIOWrapper ou un stream binaire
        if isinstance(file_obj.read(0), bytes):
            file_obj = io.TextIOWrapper(
                file_obj,
                encoding=self.profile.encoding,
                errors="replace",
            )

        reader = csv.reader(file_obj, delimiter=self.delimiter)

        if self.has_header:
            try:
                headers = next(reader)
                headers = [h.strip() for h in headers]
            except StopIteration:
                return
        else:
            headers = None  # déterminé à la première ligne

        # skip pour reprise mid-fichier
        if offset > 0:
            self._skip(reader, offset)

        chunk: list[dict] = []
        line_number = offset

        for row in reader:
            line_number += 1

            if headers is None:
                # première ligne sans header → génère col_0, col_1...
                headers = self._make_col_names(len(row))

            # aligne les colonnes si la ligne est plus courte ou plus longue
            if len(row) < len(headers):
                row += [""] * (len(headers) - len(row))
            elif len(row) > len(headers):
                row = row[: len(headers)]

            record = {headers[i]: row[i] for i in range(len(headers))}
            record["_line"] = line_number  # numéro de ligne pour _errors
            chunk.append(record)

            if len(chunk) >= self.chunk_size:
                yield chunk
                chunk = []

        if chunk:
            yield chunk
