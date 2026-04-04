from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Optional

from charset_normalizer import from_bytes

try:
    import magic
    HAS_MAGIC = True
except Exception:
    HAS_MAGIC = False


SAMPLE_SIZE = 65536


@dataclass
class FileProfile:
    format: str
    encoding: str
    encoding_confidence: float
    delimiter: Optional[str] = None
    has_header: Optional[bool] = None
    fallback_encoding: bool = False


def detect(path: Path, file_obj: Optional[BinaryIO] = None) -> FileProfile:
    sample = _read_sample(path, file_obj)
    encoding, confidence, fallback = _detect_encoding(sample)
    fmt = _detect_format(path, sample, encoding)

    delimiter = None
    has_header = None

    if fmt == "csv":
        delimiter, has_header = _detect_csv(sample, encoding, path)

    return FileProfile(
        format=fmt,
        encoding=encoding,
        encoding_confidence=confidence,
        delimiter=delimiter,
        has_header=has_header,
        fallback_encoding=fallback,
    )


def _read_sample(path: Path, file_obj: Optional[BinaryIO]) -> bytes:
    if file_obj is not None:
        try:
            sample = file_obj.read(SAMPLE_SIZE)
            try:
                file_obj.seek(0)
            except Exception:
                pass
            if isinstance(sample, bytes):
                return sample
            return sample.encode("utf-8", errors="replace")
        except Exception:
            pass

    with open(path, "rb") as f:
        return f.read(SAMPLE_SIZE)


def _detect_encoding(sample: bytes) -> tuple[str, float, bool]:
    result = from_bytes(sample).best()
    if result is None:
        return "utf-8", 0.0, True

    encoding = (result.encoding or "utf-8").lower()
    confidence = round(1.0 - (result.chaos or 0.0), 3)
    fallback = confidence < 0.70

    aliases = {
        "utf_8": "utf-8",
        "utf8": "utf-8",
        "latin_1": "latin-1",
        "iso8859_1": "latin-1",
        "iso_8859_1": "latin-1",
        "windows_1252": "cp1252",
        "cp1252": "cp1252",
    }

    encoding = aliases.get(encoding.replace("-", "_"), encoding)
    return encoding, confidence, fallback


def _detect_format(path: Path, sample: bytes, encoding: str) -> str:
    suffixes = [s.lower() for s in path.suffixes]

    if ".ndjson" in suffixes or ".jsonl" in suffixes:
        return "ndjson"
    if ".csv" in suffixes or ".tsv" in suffixes:
        return "csv"
    if ".json" in suffixes:
        return "json"
    if ".txt" in suffixes:
        return "txt"

    if HAS_MAGIC:
        try:
            mime = magic.from_buffer(sample, mime=True)
            if mime == "application/json":
                return "json"
            if mime in ("text/csv", "application/csv"):
                return "csv"
            if mime and mime.startswith("text/"):
                return "txt"
        except Exception:
            pass

    try:
        text = sample.decode(encoding, errors="replace").lstrip()
        if text.startswith("{") or text.startswith("["):
            return "json"
        if "\n" in text:
            first = text.splitlines()[0].strip()
            if first.startswith("{") and first.endswith("}"):
                return "ndjson"
    except Exception:
        pass

    return "txt"


def _detect_csv(sample: bytes, encoding: str, path: Path) -> tuple[str, Optional[bool]]:
    text = sample.decode(encoding, errors="replace")
    default_delimiter = "\t" if path.suffix.lower() == ".tsv" else ","

    try:
        sniffer = csv.Sniffer()
        dialect = sniffer.sniff(text, delimiters=",;\t|")
        delimiter = dialect.delimiter
    except Exception:
        delimiter = default_delimiter

    try:
        has_header = csv.Sniffer().has_header(text)
    except Exception:
        has_header = None

    return delimiter, has_header
