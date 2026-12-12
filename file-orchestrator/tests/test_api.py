"""Testes da API em modo local (sem Databricks)."""

import dataclasses

import pytest
from fastapi.testclient import TestClient

from server.app import create_app
from server.settings import load_settings

OUT = "/Volumes/parts_hdbk_sandbox/_file_orchestrator/demand/01_apuracao_demanda/out"


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("FO_MODE", "local")
    monkeypatch.setenv("FO_LOCAL_DIR", str(tmp_path))
    settings = dataclasses.replace(load_settings(), max_upload_mb=1)
    out = tmp_path / OUT.lstrip("/")
    out.mkdir(parents=True)
    (out / "demanda_2026-11.xlsx").write_bytes(b"xlsx-content")
    (out / "_checkpoint.json").write_text("{}")
    return TestClient(create_app(settings), headers={"X-Forwarded-Email": "andre@example.com"})


def up(client, name, data=b"abc", overwrite=False, pid="apuracao_demanda"):
    return client.post(f"/api/processes/{pid}/upload", files={"file": (name, data)},
                       data={"overwrite": str(overwrite).lower()})


def test_session_uses_forwarded_user(client):
    assert client.get("/api/session").json()["user"] == "andre@example.com"


def test_upload_tracks_and_detects_conflict(client):
    r = up(client, "kna1_2026.xlsx")
    assert r.status_code == 200 and r.json()["tracked"] and not r.json()["overwritten"]
    assert up(client, "kna1_2026.xlsx").json()["code"] == "exists"
    r = up(client, "kna1_2026.xlsx", b"new", overwrite=True)
    assert r.status_code == 200 and r.json()["overwritten"]

    hist = client.get("/api/processes/apuracao_demanda/history?kind=upload").json()
    assert [h["status"] for h in hist] == ["SUCCESS", "SUCCESS"]
    assert hist[0]["overwritten"] is True and hist[0]["user_email"] == "andre@example.com"


@pytest.mark.parametrize("name,data,code", [
    ("dados.pdf", b"x", "invalid_extension"),
    ("vazio.xlsx", b"", "empty_file"),
    ("grande.xlsx", b"x" * (1024 * 1024 + 1), "too_large"),
    ("../../etc/passwd.xlsx", b"x", None),  # caminho é descartado, fica só o nome
])
def test_upload_validation(client, name, data, code):
    r = up(client, name, data)
    if code:
        assert r.json()["code"] == code
        hist = client.get("/api/processes/apuracao_demanda/history").json()
        assert hist[0]["status"] == "REJECTED"
    else:
        assert r.status_code == 200 and r.json()["path"].endswith("/in/passwd.xlsx")


def test_upload_to_download_only_process_is_404(client):
    assert up(client, "a.xlsx", pid="de_para_supersessao").status_code == 404


def test_download_lists_and_streams(client):
    files = client.get("/api/processes/apuracao_demanda/files").json()
    assert [f["name"] for f in files] == ["demanda_2026-11.xlsx"]  # oculta arquivos técnicos "_"
    r = client.get("/api/processes/apuracao_demanda/files/demanda_2026-11.xlsx")
    assert r.status_code == 200 and r.content == b"xlsx-content"
    assert "attachment" in r.headers["content-disposition"]
    hist = client.get("/api/processes/apuracao_demanda/history?kind=download").json()
    assert hist[0]["event_type"] == "DOWNLOAD"


def test_download_blocks_traversal_and_hidden(client):
    assert client.get("/api/processes/apuracao_demanda/files/..%2F..%2Fin%2Fx").status_code in (400, 404)
    assert client.get("/api/processes/apuracao_demanda/files/_checkpoint.json").status_code == 404
