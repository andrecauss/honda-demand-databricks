# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Visão Geral
# MAGIC %md
# MAGIC # 2.1 — Cadastrão Fechamento 4W (paridade com o Access)
# MAGIC
# MAGIC - **Propósito:** Reproduzir as consultas `00-01` a `15-02` do Access `Cadastrao_Fechamento_4W` com saída idêntica. Achados mapeados, não corrigidos (ver `README.md` do domínio).
# MAGIC - **Entrada:** `pr_cad_fechamento.raw_*` (gerados pelo 1.1)
# MAGIC - **Saídas:** `pr_cad_fechamento.refined_cad_fechamento_base_4w` (consulta 15-02), `pr_cad_fechamento.refined_cad_fechamento_custos_reais_4w` (consulta 06) e `_agents_databases.cad_fechamento_base_4w` (view)
# MAGIC - **Chave:** sem chave única (a 15-02 repete linhas, ACH-01) · grão: linha da consulta + `reference_date` · **Carga:** Mensal, substituição por `reference_date`

# COMMAND ----------

# DBTITLE 1,Utilitários do domínio
# MAGIC %run ./99_utils_cad_fechamento_pipeline

# COMMAND ----------

# DBTITLE 1,Imports
import uuid
import datetime as dt
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Parâmetros
# ==============================================================================
# PARÂMETROS
# ==============================================================================
# data_execucao substitui o Date() do Access: define o ciclo de vida (I/A/D) e
# a data no nome do arquivo. Para reproduzir uma rodada do Access, use a data
# que aparece no nome do arquivo que ele gerou. Vazio = hoje (America/Sao_Paulo).
# ==============================================================================

dbutils.widgets.text("mes_referencia", "", "1 Mês de referência (yyyy-MM)")
dbutils.widgets.text("data_execucao", "", "2 Data de execução = Date() do Access (yyyy-MM-dd)")

_mes = dbutils.widgets.get("mes_referencia").strip()
if not _mes:
    raise ValueError("Informe o widget mes_referencia (yyyy-MM).")
REFERENCE_DATE = dt.date.fromisoformat(f"{_mes}-01")
_data = dbutils.widgets.get("data_execucao").strip()
DATA_EXECUCAO = dt.date.fromisoformat(_data) if _data else dt.datetime.now(ZoneInfo("America/Sao_Paulo")).date()

BASE_TABLE = f"{CATALOG}.{SCHEMA}.refined_cad_fechamento_base_4w"
CUSTOS_TABLE = f"{CATALOG}.{SCHEMA}.refined_cad_fechamento_custos_reais_4w"
AGENTS_VIEW = f"{CATALOG}._agents_databases.cad_fechamento_base_4w"

# Nome dos arquivos e das abas idênticos aos gerados pela macro 01 do Access
ARQUIVO_BASE = f"Base Fechamento 4W {DATA_EXECUCAO:%Y%m%d}"
ARQUIVO_CUSTOS = f"Custos Reais 4W {DATA_EXECUCAO:%Y%m%d}"

LOAD_ID = str(uuid.uuid4())
CURRENT_USER = spark.sql("SELECT current_user()").first()[0]
LOAD_TS = spark.sql("SELECT from_utc_timestamp(current_timestamp(), 'America/Sao_Paulo') AS ts").first()["ts"]

print(f"reference_date: {REFERENCE_DATE} · data_execucao (Date() do Access): {DATA_EXECUCAO}")

# COMMAND ----------

# DBTITLE 1,Leitura das entradas raw
# Falha se alguma das 9 entradas não tiver snapshot para o mês
entradas = carregar_entradas_raw(REFERENCE_DATE)

# COMMAND ----------

# DBTITLE 1,Transformação (consultas 00-01 a 15-02)
# ==============================================================================
# TRANSFORMAÇÃO
# ==============================================================================
# Toda a lógica está em executar_pipeline (99_utils), uma etapa por consulta do
# Access, com os achados marcados como ⚠ ACH-xx no ponto onde acontecem.
# Saídas com os nomes e a ordem de colunas do Access.
# ==============================================================================

resultado = executar_pipeline(entradas, DATA_EXECUCAO)

COLUNAS_TECNICAS = {
    "reference_date": F.lit(REFERENCE_DATE).cast("date"),
    "data_execucao": F.lit(DATA_EXECUCAO).cast("date"),
    "_ingested_at": F.lit(LOAD_TS),
    "_ingested_by": F.lit(CURRENT_USER),
    "_load_id": F.lit(LOAD_ID),
}


def _com_controle(df, arquivo: str, aba: str):
    """
    Acrescenta file/sheet (padrão de exportação do repo) e colunas técnicas.

    Args:
        df: Saída com colunas do Access.
        arquivo: Nome do .xlsx sem extensão.
        aba: Nome da aba (nome da consulta no Access).

    Returns:
        DataFrame: file, sheet, colunas do Access e colunas técnicas, nesta ordem.
    """
    return (df.withColumns({"file": F.lit(arquivo), "sheet": F.lit(aba), **COLUNAS_TECNICAS})
              .select("file", "sheet", *df.columns, *COLUNAS_TECNICAS.keys()))


df_base = _com_controle(resultado["saida_15_02"], ARQUIVO_BASE, "15-02")
df_custos = _com_controle(resultado["saida_06"], ARQUIVO_CUSTOS, "06")

# COMMAND ----------

# DBTITLE 1,Persistência
# ==============================================================================
# PERSISTÊNCIA
# ==============================================================================
# Colunas com espaço, "#" e parênteses exigem column mapping (mesmo padrão do
# _append do 01_demand/3.1). replaceWhere substitui só o mês de referência.
# ==============================================================================

def _gravar_snapshot(df, tabela: str) -> None:
    """
    Cria a tabela com column mapping ou substitui o snapshot da reference_date.

    Args:
        df: DataFrame com colunas de negócio e técnicas.
        tabela: Nome completo da tabela Delta.

    Side Effects:
        Cria ou sobrescreve parcialmente a tabela Delta.
    """
    if not spark.catalog.tableExists(tabela):
        df.createOrReplaceTempView("_tmp_cad_fechamento_write")
        spark.sql(f"""
            CREATE TABLE {tabela}
            TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
            AS SELECT * FROM _tmp_cad_fechamento_write
        """)
    else:
        (df.write.format("delta").mode("overwrite")
           .option("replaceWhere", f"reference_date = DATE'{REFERENCE_DATE.isoformat()}'")
           .option("mergeSchema", "true")
           .saveAsTable(tabela))


_gravar_snapshot(df_base, BASE_TABLE)
_gravar_snapshot(df_custos, CUSTOS_TABLE)

# COMMAND ----------

# DBTITLE 1,View para _agents_databases (sem auditoria)
# ------------------------------------------------------------------------------
# VIEW PARA _AGENTS_DATABASES
# ------------------------------------------------------------------------------
# Expõe a base final sem file/sheet e sem auditoria. Comentários de coluna são
# herdados da tabela base.
# ------------------------------------------------------------------------------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}._agents_databases "
          "COMMENT 'Schema para views acessadas por agentes de IA'")

colunas_view = ", ".join(f"`{n}`" for n, _ in SAIDA_15_02)
spark.sql(f"""
    CREATE OR REPLACE VIEW {AGENTS_VIEW}
    COMMENT 'Base do Cadastrão Fechamento 4W (consulta 15-02 do Access) para agentes de IA. Fonte: {BASE_TABLE}'
    AS SELECT {colunas_view}, reference_date, data_execucao FROM {BASE_TABLE}
""")

# COMMAND ----------

# DBTITLE 1,Metadados das tabelas refined
# ==============================================================================
# METADADOS DAS TABELAS REFINED
# ==============================================================================
# Comentários descrevem a regra do Access por trás de cada coluna calculada.
# ==============================================================================

METADATA_VERSION = "1"

COMENTARIOS_CONTROLE = {
    "file": "Nome do arquivo de exportação, igual ao gerado pela macro 01 do Access (data = data_execucao).",
    "sheet": "Aba de exportação (nome da consulta no Access).",
    "reference_date": "Primeiro dia do mês de fechamento.",
    "data_execucao": "Data usada no lugar do Date() do Access (ciclo de vida e nome do arquivo).",
    "_ingested_at": "Data e hora da carga (America/Sao_Paulo).",
    "_ingested_by": "Usuário responsável pela carga.",
    "_load_id": "Identificador único da execução (UUID).",
}

COMENTARIOS_BASE = {
    "Material": "Item principal de cadeia do CAD0500_SOMADO. Repete uma vez por membro da cadeia (ACH-01).",
    "Grupo": "Classificação por prioridade: grupo especial > Acessório (Grp Mat 2 = AC) > Recall (status X) > Manual (modelo PUB) > Ferramenta (modelo FER ou material 07*) > Componente (Y* ou ZRO1) > CPN / Acabado (componente em lista técnica) > 0.",
    "Material similar": "Número Material Antigo do CAD0500_SOMADO.",
    "Cutin": "Cut-In Material convertido de DD.MM.AAAA; 00.00.0000 vira Null.",
    "Cutoff": "Cut-Off Material convertido de DD.MM.AAAA; 00.00.0000 vira Null.",
    "Cutin HUB": "Cut-In Material HUB convertido de DD.MM.AAAA; 00.00.0000 vira Null.",
    "Cutoff HUB": "Cut-Off Material HUB convertido de DD.MM.AAAA; 00.00.0000 vira Null.",
    "Modelo Adotado": "Modelo Comercial (Principal); se vazio, o modelo HUB.",
    "Cutin Adotado": "Cut-in mais antigo entre modelo e HUB (ver ACH-04).",
    "Cutoff Adotado": "Cut-off mais recente entre modelo e HUB; Null em um dos lados significa ainda ativo.",
    "Ciclo de Vida": "Falta cadastro | I (cut-in < 365 dias) | I >= 12 (< 730) | A | D <= 3 (cut-off < 1095 dias) | D <=10 (< 3652) | D, contados a partir de data_execucao.",
    "Origem final": "Origem, com 4 convertido em 2. A base só inclui 1, 3 e 5.",
    "LI": "Coluna vazia mantida do layout do Access.",
    "STK Total": "Soma de estoque livre, bloqueado, em trânsito, em poder de terceiros, em controle de qualidade e devoluções.",
    "Dem Med 12M ou 24M": "Demanda média: soma N-01..N-12 ÷ 12 se positiva; senão soma N-01..N-24 ÷ 24 (ACH-17).",
    "Custo Unit FINAL": "Custo real da MBEW por item principal (> 0); senão TEMP2 (> 0,03); senão o primeiro Preço Médio 1..8 > 0,03; senão Preço Médio 9.",
    "Valor do Estoque": "Custo Unit FINAL × STK Total.",
    "Custo Unit TEMP1": "Valor do Estoque do CAD0500_SOMADO ÷ STK Total (0 se algum for zero).",
    "Custo Unit TEMP2": "TEMP1 se > 0; senão preço médio por origem: 1/5 → PM4, PM1, PM2, PM3; 3 → PM6, PM4, PM1, PM2 (primeiro > 0,03).",
    "Dem Linha 6M": "Soma N-01..N-06 da Demanda Linha.",
    "Custo Dem Média": "Dem Med 12M ou 24M × Custo Unit FINAL (nulos como 0).",
}
COMENTARIOS_BASE.update({f"N-{i:02d}": f"Demanda do mês N-{i:02d} (Demanda Geral, aba Total)." for i in range(1, 25)})

COMENTARIOS_CUSTOS = {
    "Material": "Material da MBEW (código original, com sufixo).",
    "Item Principal Cadeia": "Item principal de cadeia do material sem sufixo N/G/C (CodigoCabeca_tmp).",
    "Valor STK": "Valor total quando Prç = V (média móvel); senão Val./preço PMM.",
    "Custo Unit": "Valor STK ÷ Estoque total; Null quando o estoque é zero (ACH-11).",
}


def _aplicar_metadados(tabela: str, comentario: str, comentarios: dict, prop_versao: str) -> None:
    """
    Aplica comentários, tags e propriedades se a versão de metadados mudou.

    Args:
        tabela: Nome completo da tabela.
        comentario: Comentário da tabela.
        comentarios: Coluna -> comentário (colunas sem entrada recebem a origem no CAD0500/MBEW).
        prop_versao: Nome da TBLPROPERTY de versão.

    Side Effects:
        Executa DDL de governança no Unity Catalog.
    """
    props = spark.sql(f"DESCRIBE DETAIL {tabela}").select("properties").first()["properties"] or {}
    if props.get(prop_versao) == METADATA_VERSION:
        print(f"Metadados v{METADATA_VERSION} já aplicados: {tabela}")
        return
    spark.sql(f"COMMENT ON TABLE {tabela} IS '{comentario.replace(chr(39), chr(39) * 2)}'")
    for col in spark.table(tabela).columns:
        txt = {**COMENTARIOS_CONTROLE, **comentarios}.get(col, "Campo repassado da entrada do Access sem transformação.")
        spark.sql(f"COMMENT ON COLUMN {tabela}.`{col}` IS '{txt.replace(chr(39), chr(39) * 2)}'")
    spark.sql(f"""
        ALTER TABLE {tabela} SET TAGS (
            'domain' = 'demand', 'layer' = 'refined', 'source' = 'sap',
            'history_model' = 'monthly_snapshot', 'data_classification' = 'internal'
        )
    """)
    spark.sql(f"""
        ALTER TABLE {tabela} SET TBLPROPERTIES (
            'business_owner' = 'Demand Planning',
            'technical_owner' = 'Andre Causs',
            'data_domain' = 'Cadastrao Fechamento 4W',
            'source_system' = 'SAP / Access Cadastrao_Fechamento_4W',
            'refresh_frequency' = 'monthly_replace',
            'natural_key' = 'sem chave unica (paridade com o Access); grao: linha + reference_date',
            '{prop_versao}' = '{METADATA_VERSION}'
        )
    """)
    print(f"Metadados v{METADATA_VERSION} aplicados: {tabela}")


_aplicar_metadados(
    BASE_TABLE,
    "Base do Cadastrão Fechamento 4W: reprodução da consulta 15-02 do Access Cadastrao_Fechamento_4W.\n"
    "Modelo: snapshot mensal por reference_date. Sem chave única: o item principal repete por membro da cadeia (ACH-01).\n"
    "Fonte: pr_cad_fechamento.raw_* · Exportação: 3.1 (Base Fechamento 4W yyyymmdd.xlsx, aba 15-02)",
    COMENTARIOS_BASE, "cad_fechamento_base_metadata_version")
_aplicar_metadados(
    CUSTOS_TABLE,
    "Custos reais do Cadastrão Fechamento 4W: reprodução da consulta 06 do Access (MBEW por item principal de cadeia).\n"
    "Modelo: snapshot mensal por reference_date. Grão: linha da MBEW com material presente no CAD0503.\n"
    "Fonte: pr_cad_fechamento.raw_sap_mbew · Exportação: 3.1 (Custos Reais 4W yyyymmdd.xlsx, aba 06)",
    COMENTARIOS_CUSTOS, "cad_fechamento_custos_metadata_version")

spark.sql(f"""
    ALTER VIEW {AGENTS_VIEW} SET TBLPROPERTIES (
        'business_owner' = 'Demand Planning', 'technical_owner' = 'Andre Causs',
        'data_domain' = 'Cadastrao Fechamento 4W', 'source_system' = 'SAP',
        'view_of' = '{BASE_TABLE}'
    )
""")

# COMMAND ----------

# DBTITLE 1,Validação final
filtro = F.col("reference_date") == F.lit(REFERENCE_DATE.isoformat()).cast("date")
resumo_base = (spark.table(BASE_TABLE).filter(filtro)
               .agg(F.count(F.lit(1)).alias("linhas"), F.countDistinct("Material").alias("materiais")).first())
linhas_custos = spark.table(CUSTOS_TABLE).filter(filtro).count()
print(f"{BASE_TABLE}: {resumo_base['linhas']:,} linhas · {resumo_base['materiais']:,} materiais distintos")
print(f"{CUSTOS_TABLE}: {linhas_custos:,} linhas")
