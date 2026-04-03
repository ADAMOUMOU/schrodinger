from __future__ import annotations
from pipeline.detectors import FileProfile
from pipeline.readers.base import BaseReader
from pipeline.readers.csv_reader import CsvReader
from pipeline.readers.json_reader import JsonReader
from pipeline.readers.ndjson_reader import NdjsonReader
from pipeline.readers.txt_reader import TxtReader


def get_reader(profile: FileProfile, chunk_size: int = 8000) -> BaseReader:
    """Factory — retourne le reader adapté au format détecté."""
    mapping = {
        "csv":    CsvReader,
        "json":   JsonReader,
        "ndjson": NdjsonReader,
        "txt":    TxtReader,
    }
    cls = mapping.get(profile.format)
    if cls is None:
        raise ValueError(f"Format non supporté : {profile.format}")
    return cls(
        chunk_size=chunk_size,
        profile=profile,
    )
