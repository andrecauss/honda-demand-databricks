# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Visão Geral
# MAGIC %md
# MAGIC # 4.1 — Arquivamento das entradas do Cadastrão Fechamento 4W
# MAGIC
# MAGIC - **Propósito:** Mover as entradas processadas de `current/` para `archive/<yyyy-MM>/` depois que 1.1, 2.1 e 3.1 concluíram para o mês.
# MAGIC - **Entrada:** `/Volumes/parts_hdbk_sandbox/pr_cad_fechamento/bases_fechamento_4w/current/`
# MAGIC - **Saída:** `/Volumes/parts_hdbk_sandbox/pr_cad_fechamento/bases_fechamento_4w/archive/<yyyy-MM>/`
# MAGIC - **Carga:** Mensal, ao final do fluxo · **Modo:** Simulação ou execução

# COMMAND ----------

# DBTITLE 1,Utilitários de volume
# MAGIC %run ../99_utils_volume_file_ops

# COMMAND ----------

# DBTITLE 1,Parâmetros
import datetime as dt

from pyspark.sql import functions as F

dbutils.widgets.text("mes_referencia", "", "1 Mês de referência (yyyy-MM)")
dbutils.widgets.dropdown("modo_execucao", "testar", ["testar", "executar"], "2 Modo de Execução")

_mes = dbutils.widgets.get("mes_referencia").strip()
if not _mes:
    raise ValueError("Informe o widget mes_referencia (yyyy-MM).")
REFERENCE_DATE = dt.date.fromisoformat(f"{_mes}-01")
DRY_RUN = dbutils.widgets.get("modo_execucao") != "executar"

SCHEMA = "parts_hdbk_sandbox.pr_cad_fechamento"
BASE_PATH = "/Volumes/parts_hdbk_sandbox/pr_cad_fechamento/bases_fechamento_4w"
OUT_PATH = "/Volumes/parts_hdbk_sandbox/_file_orchestrator/demand/02_cad_fechamento/out"
EXTENSOES = [".xlsx", ".csv", ".parquet"]

# COMMAND ----------

# DBTITLE 1,Guarda de execução
# ==============================================================================
# GUARDA DE EXECUÇÃO
# ==============================================================================
# Só arquiva se as duas tabelas refined têm o mês e os dois .xlsx existem em
# out/. Caso contrário os arquivos ficam em current/ para reprocessamento.
# ==============================================================================

problemas = []
arquivos_out = set(list_volume_files(OUT_PATH, [".xlsx"]))
for tabela in ["refined_cad_fechamento_base_4w", "refined_cad_fechamento_custos_reais_4w"]:
    linhas = (spark.table(f"{SCHEMA}.{tabela}")
              .filter(F.col("reference_date") == F.lit(REFERENCE_DATE.isoformat()).cast("date"))
              .select("file").distinct().collect())
    if not linhas:
        problemas.append(f"{tabela} sem dados para {REFERENCE_DATE} (2.1 não rodou).")
    elif f"{linhas[0]['file']}.xlsx" not in arquivos_out:
        problemas.append(f"{linhas[0]['file']}.xlsx não está em out/ (3.1 não rodou).")

if problemas:
    raise RuntimeError("Arquivamento bloqueado; arquivos mantidos em current/:\n  - " + "\n  - ".join(problemas))

# COMMAND ----------

# DBTITLE 1,Arquivamento
resultado = move_volume_files(
    f"{BASE_PATH}/current/",
    f"{BASE_PATH}/archive/{REFERENCE_DATE:%Y-%m}/",
    extensions=EXTENSOES,
    dry_run=DRY_RUN,
)
