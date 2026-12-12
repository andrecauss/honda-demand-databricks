"""Catálogo de processos: cada processo aponta para uma pasta de entrada e/ou de saída.

A fonte é o config/processes.yaml (versionado no git). O app não aceita caminho
vindo do usuário: o destino é sempre o da configuração do processo.
"""

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

_ID_RE = re.compile(r"^[a-z0-9_]+$")


@dataclass(frozen=True)
class Folder:
    path: str
    extensions: tuple[str, ...] = ()        # vazio = qualquer extensão
    filename_prefixes: tuple[str, ...] = ()  # vazio = qualquer nome

    def to_public(self) -> dict:
        return {
            "path": self.path,
            "extensions": list(self.extensions),
            "filename_prefixes": list(self.filename_prefixes),
        }


@dataclass(frozen=True)
class Process:
    id: str
    name: str
    area: str
    description: str
    owner: str | None = None
    upload: Folder | None = None
    download: Folder | None = None
    notes: tuple[str, ...] = field(default=())

    def to_public(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "area": self.area,
            "description": self.description,
            "owner": self.owner,
            "upload": self.upload.to_public() if self.upload else None,
            "download": self.download.to_public() if self.download else None,
        }


def _folder(raw: dict | None, ctx: str) -> Folder | None:
    if not raw:
        return None
    path = str(raw.get("path", "")).rstrip("/")
    if not path.startswith("/Volumes/") or ".." in path.split("/"):
        raise ValueError(f"{ctx}: 'path' deve ser um caminho /Volumes/... válido")
    exts = tuple(e.lower() if e.startswith(".") else f".{e.lower()}" for e in raw.get("extensions") or [])
    prefixes = tuple(str(p) for p in raw.get("filename_prefixes") or [])
    return Folder(path=path, extensions=exts, filename_prefixes=prefixes)


def load_processes(file: Path) -> dict[str, Process]:
    data = yaml.safe_load(Path(file).read_text(encoding="utf-8")) or {}
    result: dict[str, Process] = {}
    for raw in data.get("processes", []):
        pid = str(raw.get("id", ""))
        if not _ID_RE.fullmatch(pid):
            raise ValueError(f"Processo com id inválido: {pid!r} (use a-z, 0-9 e _)")
        if pid in result:
            raise ValueError(f"Processo duplicado: {pid}")
        if raw.get("active", True) is False:
            continue
        proc = Process(
            id=pid,
            name=str(raw["name"]),
            area=str(raw.get("area", "")),
            description=str(raw.get("description", "")).strip(),
            owner=raw.get("owner"),
            upload=_folder(raw.get("upload"), f"{pid}.upload"),
            download=_folder(raw.get("download"), f"{pid}.download"),
        )
        if not proc.upload and not proc.download:
            raise ValueError(f"Processo {pid} precisa de 'upload' e/ou 'download'")
        result[pid] = proc
    return result
