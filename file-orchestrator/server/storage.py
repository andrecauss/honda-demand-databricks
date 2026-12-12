"""Acesso às pastas dos processos.

- VolumeStorage: Unity Catalog Volumes via Files API (produção).
- LocalStorage: pasta local que espelha /Volumes/... (desenvolvimento e testes).
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import BinaryIO, Iterator


@dataclass
class FileInfo:
    name: str
    size_bytes: int
    modified_at: str | None  # ISO 8601 em UTC


def _iso_from_ms(ms: int | None) -> str | None:
    if not ms:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


class VolumeStorage:
    def __init__(self, client):
        from databricks.sdk import errors

        self._w = client
        self._errors = errors

    def list_files(self, directory: str) -> list[FileInfo]:
        try:
            entries = list(self._w.files.list_directory_contents(directory))
        except self._errors.NotFound:
            return []
        return [
            FileInfo(e.name, e.file_size or 0, _iso_from_ms(e.last_modified))
            for e in entries
            if not e.is_directory
        ]

    def exists(self, path: str) -> bool:
        try:
            self._w.files.get_metadata(path)
            return True
        except self._errors.NotFound:
            return False

    def upload(self, path: str, contents: BinaryIO, overwrite: bool) -> None:
        try:
            self._w.files.upload(path, contents, overwrite=overwrite)
        except self._errors.AlreadyExists as e:
            raise FileExistsError(path) from e

    def open(self, path: str) -> tuple[Iterator[bytes], int | None]:
        try:
            resp = self._w.files.download(path)
        except self._errors.NotFound as e:
            raise FileNotFoundError(path) from e
        stream = resp.contents

        def chunks():
            try:
                while chunk := stream.read(1024 * 1024):
                    yield chunk
            finally:
                stream.close()

        return chunks(), resp.content_length


class LocalStorage:
    def __init__(self, root: Path):
        self._root = root

    def _local(self, volume_path: str) -> Path:
        p = (self._root / volume_path.lstrip("/")).resolve()
        if self._root not in p.parents:
            raise ValueError("Caminho fora da raiz local")
        return p

    def list_files(self, directory: str) -> list[FileInfo]:
        d = self._local(directory)
        if not d.is_dir():
            return []
        out = []
        for f in d.iterdir():
            if f.is_file():
                st = f.stat()
                out.append(FileInfo(f.name, st.st_size, _iso_from_ms(int(st.st_mtime * 1000))))
        return out

    def exists(self, path: str) -> bool:
        return self._local(path).exists()

    def upload(self, path: str, contents: BinaryIO, overwrite: bool) -> None:
        target = self._local(path)
        if target.exists() and not overwrite:
            raise FileExistsError(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        with open(target, "wb") as out:
            while chunk := contents.read(1024 * 1024):
                out.write(chunk)

    def open(self, path: str) -> tuple[Iterator[bytes], int | None]:
        target = self._local(path)
        if not target.is_file():
            raise FileNotFoundError(path)

        def chunks():
            with open(target, "rb") as f:
                while chunk := f.read(1024 * 1024):
                    yield chunk

        return chunks(), target.stat().st_size
