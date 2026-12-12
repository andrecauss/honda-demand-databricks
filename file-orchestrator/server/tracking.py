"""Tracking de eventos de arquivo (upload e download).

- SqlWarehouseTracker: grava/ler uma tabela Delta via Statement Execution API.
- SqliteTracker: equivalente local para desenvolvimento e testes.

Cada evento é uma linha imutável (append-only). DDL em sql/001_create_file_events.sql.
"""

import sqlite3
import threading
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

COLUMNS = [
    "event_id", "event_ts", "event_type", "status", "process_id", "file_name",
    "file_path", "size_bytes", "sha256", "overwritten", "user_email", "message", "app_version",
]


@dataclass
class FileEvent:
    event_type: str            # UPLOAD | DOWNLOAD
    status: str                # SUCCESS | FAILED | REJECTED
    process_id: str
    file_name: str | None
    file_path: str | None
    user_email: str
    app_version: str
    size_bytes: int | None = None
    sha256: str | None = None
    overwritten: bool | None = None
    message: str | None = None
    event_id: str = ""
    event_ts: str = ""

    def __post_init__(self):
        self.event_id = self.event_id or str(uuid.uuid4())
        self.event_ts = self.event_ts or datetime.now(timezone.utc).isoformat()


class SqlWarehouseTracker:
    _TYPES = {
        "event_id": "STRING", "event_ts": "STRING", "event_type": "STRING", "status": "STRING",
        "process_id": "STRING", "file_name": "STRING", "file_path": "STRING", "size_bytes": "BIGINT",
        "sha256": "STRING", "overwritten": "BOOLEAN", "user_email": "STRING", "message": "STRING",
        "app_version": "STRING",
    }

    def __init__(self, client, warehouse_id: str, table: str):
        self._w = client
        self._warehouse_id = warehouse_id
        self._table = ".".join(f"`{p}`" for p in table.split("."))

    def _run(self, statement: str, params: dict):
        from databricks.sdk.service.sql import StatementParameterListItem, StatementState

        items = [
            StatementParameterListItem(
                name=k,
                type=self._TYPES.get(k, "STRING"),
                value=None if v is None else (str(v).lower() if isinstance(v, bool) else str(v)),
            )
            for k, v in params.items()
        ]
        resp = self._w.statement_execution.execute_statement(
            statement=statement, warehouse_id=self._warehouse_id, parameters=items, wait_timeout="30s"
        )
        # Warehouse frio pode passar de 30 s: acompanha até 2 min.
        deadline = time.monotonic() + 120
        while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
            if time.monotonic() > deadline:
                self._w.statement_execution.cancel_execution(resp.statement_id)
                raise TimeoutError("SQL Warehouse não respondeu em 2 minutos")
            time.sleep(1.5)
            resp = self._w.statement_execution.get_statement(resp.statement_id)
        if resp.status.state != StatementState.SUCCEEDED:
            err = resp.status.error.message if resp.status.error else resp.status.state
            raise RuntimeError(f"Falha no SQL Warehouse: {err}")
        return resp

    def record(self, event: FileEvent) -> None:
        values = asdict(event)
        placeholders = ", ".join(
            "to_timestamp(:event_ts)" if c == "event_ts" else f":{c}" for c in COLUMNS
        )
        self._run(f"INSERT INTO {self._table} ({', '.join(COLUMNS)}) VALUES ({placeholders})", values)

    def history(self, process_id: str, event_type: str, limit: int = 25) -> list[dict]:
        limit = max(1, min(int(limit), 200))
        resp = self._run(
            f"SELECT {', '.join(COLUMNS)} FROM {self._table} "
            f"WHERE process_id = :process_id AND event_type = :event_type "
            f"ORDER BY event_ts DESC LIMIT {limit}",
            {"process_id": process_id, "event_type": event_type},
        )
        rows = (resp.result.data_array if resp.result else None) or []
        names = [c.name for c in resp.manifest.schema.columns]
        out = []
        for r in rows:
            d = dict(zip(names, r))
            d["size_bytes"] = int(d["size_bytes"]) if d.get("size_bytes") is not None else None
            d["overwritten"] = str(d.get("overwritten")).lower() == "true" if d.get("overwritten") is not None else None
            out.append(d)
        return out


class SqliteTracker:
    def __init__(self, db_file: Path):
        db_file.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(db_file, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._lock:
            self._conn.execute(
                f"CREATE TABLE IF NOT EXISTS file_events ({', '.join(COLUMNS)})"
            )

    def record(self, event: FileEvent) -> None:
        values = asdict(event)
        with self._lock:
            self._conn.execute(
                f"INSERT INTO file_events ({', '.join(COLUMNS)}) VALUES ({', '.join('?' for _ in COLUMNS)})",
                [values[c] for c in COLUMNS],
            )
            self._conn.commit()

    def history(self, process_id: str, event_type: str, limit: int = 25) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM file_events WHERE process_id = ? AND event_type = ? "
                "ORDER BY event_ts DESC LIMIT ?",
                (process_id, event_type, max(1, min(int(limit), 200))),
            ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["overwritten"] = bool(d["overwritten"]) if d["overwritten"] is not None else None
            out.append(d)
        return out
