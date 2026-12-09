import io
import re
from datetime import datetime

import pandas as pd
import streamlit as st
from databricks.sdk import WorkspaceClient

CATALOG = "parts_hdbk_sandbox"
SCHEMA = "_file_orchestrator"
VOLUMES = ["demand", "material"]

st.set_page_config(page_title="File Orchestrator - Upload", layout="wide")


@st.cache_resource
def get_client() -> WorkspaceClient:
    return WorkspaceClient()


w = get_client()


def clean_subfolder(value: str) -> str:
    """Normaliza a subpasta e bloqueia caminhos inválidos (ex.: '..')."""
    parts = [p.strip() for p in value.replace("\\", "/").split("/") if p.strip()]
    for p in parts:
        if p in (".", "..") or not re.fullmatch(r"[A-Za-z0-9_\-\.]+", p):
            raise ValueError(f"Nome de pasta inválido: '{p}'")
    return "/".join(parts)


def clean_filename(name: str) -> str:
    name = name.replace("\\", "/").split("/")[-1].strip()
    if not name or name in (".", ".."):
        raise ValueError("Nome de arquivo inválido")
    return name


def list_files(directory: str) -> pd.DataFrame:
    rows = []
    try:
        for entry in w.files.list_directory_contents(directory):
            rows.append(
                {
                    "nome": entry.name + ("/" if entry.is_directory else ""),
                    "tipo": "pasta" if entry.is_directory else "arquivo",
                    "tamanho_kb": round((entry.file_size or 0) / 1024, 1),
                    "modificado_em": datetime.fromtimestamp(entry.last_modified / 1000).strftime("%Y-%m-%d %H:%M:%S")
                    if entry.last_modified
                    else None,
                }
            )
    except Exception as e:  # pasta ainda não existe ou sem permissão
        st.info(f"Não foi possível listar {directory}: {e}")
    return pd.DataFrame(rows)


st.title("Upload de arquivos - File Orchestrator")
st.caption(f"Destino: Unity Catalog volumes em `{CATALOG}.{SCHEMA}`")

col1, col2 = st.columns(2)
with col1:
    volume = st.selectbox("Volume", VOLUMES)
with col2:
    subfolder_raw = st.text_input("Subpasta (opcional)", placeholder="ex.: incremental/2026-12")

try:
    subfolder = clean_subfolder(subfolder_raw)
except ValueError as e:
    st.error(str(e))
    st.stop()

target_dir = f"/Volumes/{CATALOG}/{SCHEMA}/{volume}" + (f"/{subfolder}" if subfolder else "")
st.markdown(f"**Pasta de destino:** `{target_dir}`")

uploaded = st.file_uploader("Selecione os arquivos", accept_multiple_files=True)
overwrite = st.checkbox("Sobrescrever arquivos existentes", value=False)

if st.button("Enviar", type="primary", disabled=not uploaded):
    if subfolder:
        try:
            w.files.create_directory(target_dir)
        except Exception as e:
            st.error(f"Erro ao criar a pasta {target_dir}: {e}")
            st.stop()

    progress = st.progress(0.0)
    results = []
    for i, f in enumerate(uploaded, start=1):
        try:
            fname = clean_filename(f.name)
            path = f"{target_dir}/{fname}"
            w.files.upload(path, io.BytesIO(f.getvalue()), overwrite=overwrite)
            results.append({"arquivo": fname, "status": "OK", "caminho": path})
        except Exception as e:
            msg = str(e)
            if "already exists" in msg.lower() or "ALREADY_EXISTS" in msg:
                msg = "Arquivo já existe (marque 'Sobrescrever' para substituir)"
            results.append({"arquivo": f.name, "status": "ERRO", "caminho": msg})
        progress.progress(i / len(uploaded))

    df = pd.DataFrame(results)
    ok = (df["status"] == "OK").sum()
    if ok == len(df):
        st.success(f"{ok} arquivo(s) enviado(s) com sucesso.")
    else:
        st.warning(f"{ok} de {len(df)} arquivo(s) enviado(s).")
    st.dataframe(df, use_container_width=True, hide_index=True)

st.divider()
st.subheader("Conteúdo da pasta de destino")
if st.button("Atualizar lista"):
    pass
files_df = list_files(target_dir)
if files_df.empty:
    st.write("Pasta vazia.")
else:
    st.dataframe(files_df.sort_values("nome"), use_container_width=True, hide_index=True)
