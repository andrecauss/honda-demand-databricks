# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Visão Geral
# MAGIC %md
# MAGIC # 3.1 — Exportação do Cadastrão Fechamento 4W para Excel
# MAGIC
# MAGIC - **Propósito:** Gerar os mesmos `.xlsx` da macro 01 do Access (nome, aba, colunas e ordem).
# MAGIC - **Entrada:** `pr_cad_fechamento.refined_cad_fechamento_base_4w` e `refined_cad_fechamento_custos_reais_4w`
# MAGIC - **Saída:** `Base Fechamento 4W yyyymmdd.xlsx` (aba `15-02`) e `Custos Reais 4W yyyymmdd.xlsx` (aba `06`) em `/Volumes/parts_hdbk_sandbox/_file_orchestrator/demand/02_cad_fechamento/out`
# MAGIC - **Chave:** um arquivo por `file` · **Carga:** Sob demanda, após o 2.1

# COMMAND ----------

# DBTITLE 1,Dependências
%pip install openpyxl -q
dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Imports
import os
import re
import tempfile
import datetime as dt

from databricks.sdk import WorkspaceClient
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Parâmetros
dbutils.widgets.text("mes_referencia", "", "1 Mês de referência (yyyy-MM)")
_mes = dbutils.widgets.get("mes_referencia").strip()
if not _mes:
    raise ValueError("Informe o widget mes_referencia (yyyy-MM).")
REFERENCE_DATE = dt.date.fromisoformat(f"{_mes}-01")

SCHEMA = "parts_hdbk_sandbox.pr_cad_fechamento"
VOLUME_PATH = "/Volumes/parts_hdbk_sandbox/_file_orchestrator/demand/02_cad_fechamento/out"

# Tabela -> colunas de ordenação. O Access não ordena; a ordem só ajuda a leitura.
EXPORTACOES = {
    f"{SCHEMA}.refined_cad_fechamento_base_4w": ["Material"],
    f"{SCHEMA}.refined_cad_fechamento_custos_reais_4w": ["Material", "ÁrAv", "Tp#aval#"],
}
# Colunas que não fazem parte do layout do Access
COLUNAS_FORA_DO_ARQUIVO = {"file", "sheet", "reference_date", "data_execucao",
                           "_ingested_at", "_ingested_by", "_load_id"}

# COMMAND ----------

# DBTITLE 1,Funções auxiliares
try:
    from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE as _CARACTERES_ILEGAIS
except ImportError:
    _CARACTERES_ILEGAIS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def escrever_xlsx(linhas, colunas: list, aba: str, destino_local: str) -> int:
    """
    Grava um .xlsx com cabeçalho na linha 1, como o TransferSpreadsheet do Access.

    Diferente do exportador do 01_demand, texto iniciado por = + - @ NÃO recebe
    apóstrofo: a célula é gravada como texto (data_type "s"), sem virar fórmula e
    sem alterar o conteúdo, o que preserva a paridade com o Access. Caracteres de
    controle inválidos no XML são removidos (o openpyxl não os aceita).

    Args:
        linhas: Iterável de sequências na ordem de `colunas`.
        colunas: Cabeçalho.
        aba: Nome da aba.
        destino_local: Caminho do arquivo temporário.

    Returns:
        int: Quantidade de linhas gravadas.
    """
    from openpyxl import Workbook
    from openpyxl.cell import WriteOnlyCell

    wb = Workbook(write_only=True)
    ws = wb.create_sheet(title=aba[:31])
    ws.append(list(colunas))
    n = 0
    for row in linhas:
        celulas = []
        for v in row:
            if isinstance(v, str):
                cell = WriteOnlyCell(ws, value=_CARACTERES_ILEGAIS.sub("", v))
                cell.data_type = "s"
                celulas.append(cell)
            elif isinstance(v, float) and v != v:  # NaN
                celulas.append(None)
            else:
                celulas.append(v)
        ws.append(celulas)
        n += 1
    wb.save(destino_local)
    return n

# COMMAND ----------

# DBTITLE 1,Exportação
# ==============================================================================
# EXPORTAÇÃO
# ==============================================================================
# Um arquivo por valor de `file` no mês; aba = `sheet`. Workbook montado em
# arquivo temporário e enviado ao volume pela Files API (mesmo mecanismo do 6.2).
# ==============================================================================

cliente = WorkspaceClient()
gerados = []
for tabela, ordem in EXPORTACOES.items():
    df_mes = spark.table(tabela).filter(F.col("reference_date") == F.lit(REFERENCE_DATE.isoformat()).cast("date"))
    controle = df_mes.select("file", "sheet").distinct().collect()
    if len(controle) != 1:
        raise ValueError(f"{tabela}: esperado 1 file/sheet para {REFERENCE_DATE}, encontrado {[r.asDict() for r in controle]}")
    arquivo, aba = controle[0]["file"], controle[0]["sheet"]
    if "/" in arquivo or ".." in arquivo:
        raise ValueError(f"nome de arquivo inválido: {arquivo!r}")

    colunas = [c for c in df_mes.columns if c not in COLUNAS_FORA_DO_ARQUIVO]
    df_arquivo = df_mes.select(*[F.col(f"`{c}`") for c in colunas]).orderBy(*[F.col(f"`{c}`") for c in ordem])

    descritor, temporario = tempfile.mkstemp(suffix=".xlsx")
    os.close(descritor)
    try:
        linhas = escrever_xlsx(df_arquivo.toLocalIterator(), colunas, aba, temporario)
        destino = f"{VOLUME_PATH}/{arquivo}.xlsx"
        with open(temporario, "rb") as f:
            cliente.files.upload(destino, f, overwrite=True)
    finally:
        if os.path.isfile(temporario):
            os.remove(temporario)
    gerados.append(f"{destino} ({linhas:,} linhas, aba {aba})")

# COMMAND ----------

# DBTITLE 1,Validação final
for g in gerados:
    print(f"[OK] {g}")
