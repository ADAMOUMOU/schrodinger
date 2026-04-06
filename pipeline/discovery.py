from __future__ import annotations
import gzip
import bz2
import lzma
import tarfile
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Generator, Optional, IO
import zstandard

try:
    import rarfile
    RAR_AVAILABLE = True
except ImportError:
    RAR_AVAILABLE = False

# Extensions qui indiquent une archive multi-fichiers
ARCHIVE_EXTENSIONS = {".tar", ".zip", ".rar"}
TARBALL_EXTENSIONS = {".gz", ".bz2", ".xz", ".zst"}  # uniquement si précédé de .tar

# Extensions de compression simple (un seul fichier compressé)
SINGLE_COMPRESSION = {
    ".gz":  "gz",
    ".bz2": "bz2",
    ".xz":  "xz",
    ".zst": "zst",
}

# Extensions de fichiers de données supportés
DATA_EXTENSIONS = {".csv", ".json", ".ndjson", ".jsonl", ".txt", ".tsv"}


@dataclass
class FileEntry:
    path: Path                          # chemin absolu du fichier source (archive ou fichier)
    inner_path: Optional[str]           # chemin interne si extrait d'une archive
    compression: Optional[str]          # gz | bz2 | xz | zst | None
    archive_path: Optional[Path]        # chemin de l'archive parente si applicable
    real_name: str                      # nom du fichier réel (sans extension de compression)

    @property
    def display_path(self) -> str:
        if self.inner_path:
            return f"{self.archive_path}/{self.inner_path}"
        return str(self.path)

    def open(self) -> IO:
        """Ouvre le fichier en lecture texte streaming, décompresse si nécessaire."""
        if self.inner_path:
            return _open_inner(self.archive_path, self.inner_path, self.compression)
        return _open_single(self.path, self.compression)


def discover(root: Path) -> Generator[FileEntry, None, None]:
    """
    Parcourt récursivement root et produit un FileEntry par fichier de données trouvé.
    Gère les archives imbriquées, les compressions simples, les fichiers plats.
    """
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        if _is_hidden(path):
            continue
        yield from _handle_path(path)


def _is_hidden(path: Path) -> bool:
    return any(part.startswith(".") for part in path.parts)


def _handle_path(path: Path) -> Generator[FileEntry, None, None]:
    suffixes = [s.lower() for s in path.suffixes]

    # ── Tarball : .tar.gz .tar.bz2 .tar.xz .tar.zst ──────────────────────
    if len(suffixes) >= 2 and suffixes[-2] == ".tar":
        yield from _iter_tarball(path)
        return

    # ── Archive .tar ──────────────────────────────────────────────────────
    if suffixes[-1] == ".tar":
        yield from _iter_tarball(path)
        return

    # ── Archive .zip ──────────────────────────────────────────────────────
    if suffixes[-1] == ".zip":
        yield from _iter_zip(path)
        return

    # ── Archive .rar ──────────────────────────────────────────────────────
    if suffixes[-1] == ".rar":
        yield from _iter_rar(path)
        return

    # ── Compression simple : fichier.csv.gz etc. ──────────────────────────
    if suffixes[-1] in SINGLE_COMPRESSION:
        real_name = Path(path.stem).name  # "dump.csv" depuis "dump.csv.gz"
        real_ext = Path(real_name).suffix.lower()
        if real_ext in DATA_EXTENSIONS:
            yield FileEntry(
                path=path,
                inner_path=None,
                compression=SINGLE_COMPRESSION[suffixes[-1]],
                archive_path=None,
                real_name=real_name,
            )
        return

    # ── Fichier de données plat ───────────────────────────────────────────
    if suffixes[-1] in DATA_EXTENSIONS:
        yield FileEntry(
            path=path,
            inner_path=None,
            compression=None,
            archive_path=None,
            real_name=path.name,
        )


def _iter_tarball(path: Path) -> Generator[FileEntry, None, None]:
    try:
        with tarfile.open(path, "r:*") as tar:
            for member in tar.getmembers():
                if not member.isfile():
                    continue
                inner = Path(member.name)
                suffixes = [s.lower() for s in inner.suffixes]

                # Fichier compressé dans le tar (.csv.gz)
                if suffixes[-1:] in ([".gz"], [".bz2"], [".xz"], [".zst"]):
                    real_name = Path(inner.stem).name
                    real_ext = Path(real_name).suffix.lower()
                    compression = SINGLE_COMPRESSION.get(suffixes[-1])
                else:
                    real_name = inner.name
                    real_ext = suffixes[-1] if suffixes else ""
                    compression = None

                if real_ext in DATA_EXTENSIONS:
                    yield FileEntry(
                        path=path,
                        inner_path=member.name,
                        compression=compression,
                        archive_path=path,
                        real_name=real_name,
                    )
    except tarfile.TarError as e:
        _warn_archive(path, e)


def _iter_zip(path: Path) -> Generator[FileEntry, None, None]:
    try:
        with zipfile.ZipFile(path, "r") as zf:
            for name in zf.namelist():
                inner = Path(name)
                if name.endswith("/"):
                    continue
                suffixes = [s.lower() for s in inner.suffixes]

                if suffixes[-1:] in ([".gz"], [".bz2"], [".xz"], [".zst"]):
                    real_name = Path(inner.stem).name
                    real_ext = Path(real_name).suffix.lower()
                    compression = SINGLE_COMPRESSION.get(suffixes[-1])
                else:
                    real_name = inner.name
                    real_ext = suffixes[-1] if suffixes else ""
                    compression = None

                if real_ext in DATA_EXTENSIONS:
                    yield FileEntry(
                        path=path,
                        inner_path=name,
                        compression=compression,
                        archive_path=path,
                        real_name=real_name,
                    )
    except zipfile.BadZipFile as e:
        _warn_archive(path, e)


def _iter_rar(path: Path) -> Generator[FileEntry, None, None]:
    if not RAR_AVAILABLE:
        print(f"[WARN] rarfile not installed - ignored : {path}")
        return
    try:
        with rarfile.RarFile(path, "r") as rf:
            for member in rf.infolist():
                if member.is_dir():
                    continue
                inner = Path(member.filename)
                real_ext = inner.suffix.lower()
                if real_ext in DATA_EXTENSIONS:
                    yield FileEntry(
                        path=path,
                        inner_path=member.filename,
                        compression=None,
                        archive_path=path,
                        real_name=inner.name,
                    )
    except Exception as e:
        _warn_archive(path, e)


def _open_single(path: Path, compression: Optional[str]) -> IO:
    if compression == "gz":
        return gzip.open(path, "rt", encoding="utf-8", errors="replace")
    if compression == "bz2":
        return bz2.open(path, "rt", encoding="utf-8", errors="replace")
    if compression == "xz":
        return lzma.open(path, "rt", encoding="utf-8", errors="replace")
    if compression == "zst":
        dctx = zstandard.ZstdDecompressor()
        return dctx.stream_reader(open(path, "rb"), closefd=True)
    return open(path, "r", encoding="utf-8", errors="replace")


def _open_inner(archive_path: Path, inner_path: str, compression: Optional[str]) -> IO:
    suffixes = [s.lower() for s in archive_path.suffixes]

    if ".zip" in suffixes:
        zf = zipfile.ZipFile(archive_path, "r")
        raw = zf.open(inner_path)
    else:
        tf = tarfile.open(archive_path, "r:*")
        raw = tf.extractfile(inner_path)

    if compression == "gz":
        return gzip.open(raw, "rt", encoding="utf-8", errors="replace")
    if compression == "bz2":
        return bz2.open(raw, "rt", encoding="utf-8", errors="replace")
    if compression == "xz":
        return lzma.open(raw, "rt", encoding="utf-8", errors="replace")
    if compression == "zst":
        dctx = zstandard.ZstdDecompressor()
        return dctx.stream_reader(raw, closefd=True)

    import io
    return io.TextIOWrapper(raw, encoding="utf-8", errors="replace")


def _warn_archive(path: Path, error: Exception) -> None:
    print(f"[WARN] destroyed archive, ignored : {path} — {error}")
