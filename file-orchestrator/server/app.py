"""API do File Orchestrator e entrega do front-end estático."""

import hashlib
import logging
import re
import unicodedata
from urllib.parse import quote

from fastapi import FastAPI, File, Form, HTTPException, Query, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from .processes import Process, load_processes
from .settings import APP_DIR, Settings, load_settings
from .storage import LocalStorage, VolumeStorage
from .tracking import FileEvent, SqliteTracker, SqlWarehouseTracker

log = logging.getLogger("file_orchestrator")

_BAD_NAME_CHARS = re.compile(r'[\x00-\x1f\x7f/\\:*?"<>|]')


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()
    processes = load_processes(settings.processes_file)

    if settings.is_local:
        storage = LocalStorage(settings.local_dir)
        tracker = SqliteTracker(settings.local_dir / "_tracking.db")
    else:
        from databricks.sdk import WorkspaceClient

        client = WorkspaceClient()  # identidade do service principal do app
        storage = VolumeStorage(client)
        if not settings.warehouse_id:
            raise RuntimeError("DATABRICKS_WAREHOUSE_ID não definido: configure o recurso sql-warehouse do app")
        tracker = SqlWarehouseTracker(client, settings.warehouse_id, settings.tracking_table)

    app = FastAPI(title="File Orchestrator", docs_url=None, redoc_url=None)

    # ------------------------------------------------------------------ helpers
    def current_user(request: Request) -> str:
        # O proxy dos Databricks Apps repassa a identidade do usuário autenticado.
        h = request.headers
        user = h.get("x-forwarded-email") or h.get("x-forwarded-preferred-username")
        if user:
            return user
        return "dev@local" if settings.is_local else "desconhecido"

    def get_process(pid: str, kind: str) -> Process:
        proc = processes.get(pid)
        if not proc or not getattr(proc, kind):
            raise HTTPException(404, f"Processo '{pid}' não encontrado ou sem pasta de {kind}")
        return proc

    def safe_track(event: FileEvent) -> bool:
        try:
            tracker.record(event)
            return True
        except Exception:  # tracking não pode derrubar a operação do usuário
            log.exception("Falha ao gravar evento de tracking %s", event.event_id)
            return False

    def clean_filename(raw: str) -> str:
        name = unicodedata.normalize("NFC", raw.replace("\\", "/").split("/")[-1]).strip()
        if not name or name in (".", "..") or name.startswith("."):
            raise ValueError("Nome de arquivo inválido.")
        if _BAD_NAME_CHARS.search(name):
            raise ValueError('O nome contém caracteres não permitidos (/ \\ : * ? " < > |).')
        if len(name) > 200:
            raise ValueError("Nome de arquivo muito longo (máx. 200 caracteres).")
        return name

    # --------------------------------------------------------------------- API
    @app.get("/api/session")
    def session(request: Request):
        return {
            "user": current_user(request),
            "env_label": settings.env_label,
            "app_version": settings.app_version,
            "max_upload_mb": settings.max_upload_mb,
            "local_mode": settings.is_local,
        }

    @app.get("/api/processes")
    def list_processes():
        return [p.to_public() for p in processes.values()]

    @app.post("/api/processes/{pid}/upload")
    def upload(
        pid: str,
        request: Request,
        file: UploadFile = File(...),
        overwrite: bool = Form(False),
    ):
        proc = get_process(pid, "upload")
        folder = proc.upload
        user = current_user(request)

        def reject(status: int, code: str, message: str, name: str | None, path: str | None = None):
            safe_track(FileEvent("UPLOAD", "REJECTED", pid, name, path, user, settings.app_version, message=message))
            return JSONResponse({"code": code, "message": message}, status_code=status)

        try:
            name = clean_filename(file.filename or "")
        except ValueError as e:
            return reject(400, "invalid_name", str(e), file.filename)

        ext = ("." + name.rsplit(".", 1)[-1].lower()) if "." in name else ""
        if folder.extensions and ext not in folder.extensions:
            return reject(400, "invalid_extension",
                          f"Formato {ext or '(sem extensão)'} não aceito. Use: {', '.join(folder.extensions)}.", name)
        if folder.filename_prefixes and not name.startswith(folder.filename_prefixes):
            return reject(400, "invalid_prefix",
                          f"O nome deve começar com: {', '.join(folder.filename_prefixes)}.", name)

        # Tamanho e hash numa única leitura do arquivo temporário.
        sha, size = hashlib.sha256(), 0
        f = file.file
        while chunk := f.read(1024 * 1024):
            sha.update(chunk)
            size += len(chunk)
        f.seek(0)
        if size == 0:
            return reject(400, "empty_file", "O arquivo está vazio.", name)
        if size > settings.max_upload_mb * 1024 * 1024:
            return reject(413, "too_large", f"Arquivo acima do limite de {settings.max_upload_mb} MB.", name)

        path = f"{folder.path}/{name}"
        existed = storage.exists(path)
        if existed and not overwrite:
            # Não é erro: o usuário decide se substitui. Não gera evento.
            return JSONResponse(
                {"code": "exists", "message": "Já existe um arquivo com esse nome na pasta do processo."},
                status_code=409,
            )

        event = FileEvent("UPLOAD", "SUCCESS", pid, name, path, user, settings.app_version,
                          size_bytes=size, sha256=sha.hexdigest(), overwritten=existed)
        try:
            storage.upload(path, f, overwrite=overwrite)
        except FileExistsError:
            return JSONResponse(
                {"code": "exists", "message": "Já existe um arquivo com esse nome na pasta do processo."},
                status_code=409,
            )
        except Exception as e:
            log.exception("Falha no upload de %s", path)
            event.status, event.message = "FAILED", str(e)[:1000]
            safe_track(event)
            return JSONResponse({"code": "upload_failed", "message": "Não foi possível gravar o arquivo no volume. "
                                 "Tente novamente; se persistir, acione o responsável pelo processo."},
                                status_code=502)

        tracked = safe_track(event)
        return {
            "event_id": event.event_id,
            "file_name": name,
            "path": path,
            "size_bytes": size,
            "sha256": event.sha256,
            "overwritten": existed,
            "tracked": tracked,
        }

    @app.get("/api/processes/{pid}/history")
    def history(pid: str, kind: str = Query("upload", pattern="^(upload|download)$"), limit: int = 25):
        get_process(pid, kind)
        try:
            return tracker.history(pid, kind.upper(), limit)
        except Exception:
            log.exception("Falha ao ler histórico de %s", pid)
            raise HTTPException(503, "Histórico indisponível no momento.")

    @app.get("/api/processes/{pid}/files")
    def list_files(pid: str):
        proc = get_process(pid, "download")
        exts = proc.download.extensions
        files = [
            f for f in storage.list_files(proc.download.path)
            if not f.name.startswith((".", "_")) and (not exts or f.name.lower().endswith(exts))
        ]
        files.sort(key=lambda f: f.modified_at or "", reverse=True)
        return [f.__dict__ for f in files]

    @app.get("/api/processes/{pid}/files/{name}")
    def download(pid: str, name: str, request: Request):
        proc = get_process(pid, "download")
        try:
            name = clean_filename(name)
        except ValueError as e:
            raise HTTPException(400, str(e))
        if name.startswith("_"):
            raise HTTPException(404, "Arquivo não encontrado.")
        path = f"{proc.download.path}/{name}"
        user = current_user(request)
        try:
            chunks, length = storage.open(path)
        except FileNotFoundError:
            raise HTTPException(404, "Arquivo não encontrado. Ele pode ter sido movido ou removido.")
        safe_track(FileEvent("DOWNLOAD", "SUCCESS", pid, name, path, user, settings.app_version, size_bytes=length))
        headers = {"Content-Disposition": f"attachment; filename*=UTF-8''{quote(name)}"}
        if length is not None:
            headers["Content-Length"] = str(length)
        return StreamingResponse(chunks, media_type="application/octet-stream", headers=headers)

    # --------------------------------------------------------------- front-end
    static_dir = APP_DIR / "static"
    app.mount("/static", StaticFiles(directory=static_dir), name="static")

    @app.get("/", include_in_schema=False)
    def index():
        return FileResponse(static_dir / "index.html", headers={"Cache-Control": "no-cache"})

    return app
