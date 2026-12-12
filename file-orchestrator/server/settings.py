"""Configuração do app lida de variáveis de ambiente (definidas no app.yaml)."""

import os
import re
from dataclasses import dataclass
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent.parent

_TABLE_RE = re.compile(r"^[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+$")


@dataclass(frozen=True)
class Settings:
    mode: str                 # "databricks" (padrão) ou "local" (desenvolvimento)
    processes_file: Path
    tracking_table: str       # catalog.schema.tabela (modo databricks)
    warehouse_id: str | None  # SQL Warehouse usado para gravar e ler o tracking
    local_dir: Path           # raiz que simula /Volumes no modo local
    max_upload_mb: int
    env_label: str            # rótulo exibido no topo (ex.: "sandbox")
    app_version: str

    @property
    def is_local(self) -> bool:
        return self.mode == "local"


def load_settings() -> Settings:
    mode = os.getenv("FO_MODE", "databricks").strip().lower()
    if mode not in ("databricks", "local"):
        raise ValueError(f"FO_MODE inválido: {mode!r} (use 'databricks' ou 'local')")

    table = os.getenv("FO_TRACKING_TABLE", "parts_hdbk_sandbox._file_orchestrator.file_events").strip()
    if not _TABLE_RE.fullmatch(table):
        raise ValueError(f"FO_TRACKING_TABLE inválida: {table!r} (formato catalog.schema.tabela)")

    return Settings(
        mode=mode,
        processes_file=Path(os.getenv("FO_PROCESSES_FILE", APP_DIR / "config" / "processes.yaml")),
        tracking_table=table,
        warehouse_id=os.getenv("DATABRICKS_WAREHOUSE_ID") or None,
        local_dir=Path(os.getenv("FO_LOCAL_DIR", APP_DIR / ".local-data")).resolve(),
        max_upload_mb=int(os.getenv("FO_MAX_UPLOAD_MB", "200")),
        env_label=os.getenv("FO_ENV_LABEL", "sandbox"),
        app_version=os.getenv("FO_APP_VERSION", "0.1.0"),
    )
