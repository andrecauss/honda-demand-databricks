# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Visão Geral
# MAGIC %md
# MAGIC # 3.1 — Arquivamento das entradas do Cadastrão Fechamento (2W e 4W)
# MAGIC
# MAGIC - **Propósito:** Mover as entradas processadas de `current/<empresa>/` para `archive/<yyyy-MM>/<empresa>/` depois que 1.1 e 2.1 (tabelas e `.xlsx`) concluíram para a empresa no mês.
# MAGIC - **Entrada:** `/Volumes/parts_hdbk_sandbox/pr_cad_fechamento/bases_fechamento/current/<empresa>/`
# MAGIC - **Saída:** `/Volumes/parts_hdbk_sandbox/pr_cad_fechamento/bases_fechamento/archive/<yyyy-MM>/<empresa>/`
# MAGIC - **Carga:** Mensal, ao final do fluxo · **Modo:** Simulação ou execução

# COMMAND ----------

# DBTITLE 1,Utilitários de volume
# MAGIC %run ../99_utils_volume_file_ops

# COMMAND ----------

# DBTITLE 1,Parâmetros
import datetime as dt

from pyspark.sql import functions as F

dbutils.widgets.text("mes_referencia", "", "1 Mês de referência (yyyy-MM)")
dbutils.widgets.dropdown("empresa", "ambas", ["ambas", "0200", "0500"], "2 Empresa")
dbutils.widgets.dropdown("modo_execucao", "testar", ["testar", "executar"], "3 Modo de Execução")

_mes = dbutils.widgets.get("mes_referencia").strip()
if not _mes:
    raise ValueError("Informe o widget mes_referencia (yyyy-MM).")
REFERENCE_DATE = dt.date.fromisoformat(f"{_mes}-01")
_empresa = dbutils.widgets.get("empresa")
EMPRESAS_EXEC = ["0200", "0500"] if _empresa == "ambas" else [_empresa]
DRY_RUN = dbutils.widgets.get("modo_execucao") != "executar"

SCHEMA = "parts_hdbk_sandbox.pr_cad_fechamento"
BASE_PATH = "/Volumes/parts_hdbk_sandbox/pr_cad_fechamento/bases_fechamento"
OUT_PATH = "/Volumes/parts_hdbk_sandbox/_file_orchestrator/demand/02_cad_fechamento/out"
EXTENSOES = [".xlsx", ".csv", ".parquet"]

# COMMAND ----------

# DBTITLE 1,Guarda de execução
# ==============================================================================
# GUARDA DE EXECUÇÃO
# ==============================================================================
# Arquiva uma empresa só se as duas tabelas refined têm o mês e os dois .xlsx
# dela existem em out/. Caso contrário os arquivos ficam em current/.
# ==============================================================================

problemas = []
arquivos_out = set(list_volume_files(OUT_PATH, [".xlsx"]))
filtro_mes = F.col("reference_date") == F.lit(REFERENCE_DATE.isoformat()).cast("date")
for empresa in EMPRESAS_EXEC:
    for tabela in ["refined_cad_fechamento_base", "refined_cad_fechamento_custos_reais"]:
        linhas = (spark.table(f"{SCHEMA}.{tabela}").filter(filtro_mes & (F.col("empresa") == empresa))
                  .select("file").distinct().collect())
        if not linhas:
            problemas.append(f"{empresa}: {tabela} sem dados para {REFERENCE_DATE} (2.1 não rodou).")
        elif f"{linhas[0]['file']}.xlsx" not in arquivos_out:
            problemas.append(f"{empresa}: {linhas[0]['file']}.xlsx não está em out/ (exportação do 2.1 não concluiu).")

if problemas:
    raise RuntimeError("Arquivamento bloqueado; arquivos mantidos em current/:\n  - " + "\n  - ".join(problemas))

# COMMAND ----------

# DBTITLE 1,Arquivamento
for empresa in EMPRESAS_EXEC:
    move_volume_files(
        f"{BASE_PATH}/current/{empresa}/",
        f"{BASE_PATH}/archive/{REFERENCE_DATE:%Y-%m}/{empresa}/",
        extensions=EXTENSOES,
        dry_run=DRY_RUN,
    )
