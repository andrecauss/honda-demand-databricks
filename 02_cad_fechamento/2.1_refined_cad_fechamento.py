# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Visão Geral
# MAGIC %md
# MAGIC # 2.1 — Cadastrão Fechamento 2W e 4W (paridade com o Access)
# MAGIC
# MAGIC - **Propósito:** Reproduzir as consultas `00-01` a `15-02` dos Access `Cadastrao_Fechamento_2W` (0200) e `_4W` (0500). Cadeia com a regra de sufixos do Demand Planning (`regra_sufixo = negocio`) ou do Access (`access`, para paridade); demais achados mapeados, não corrigidos (ver `README.md` do domínio).
# MAGIC - **Entrada:** `pr_cad_fechamento.raw_*` (gerados pelo 1.1)
# MAGIC - **Saídas:** `pr_cad_fechamento.refined_cad_fechamento_base` (consulta 15-02), `pr_cad_fechamento.refined_cad_fechamento_custos_reais` (consulta 06), `_agents_databases.cad_fechamento_base` (view) e os `.xlsx` da macro (`Base Fechamento 2W|4W yyyymmdd`, `Custos Reais 2W|4W yyyymmdd`) em `_file_orchestrator/demand/02_cad_fechamento/out`
# MAGIC - **Chave:** sem chave única (no 4W a 15-02 repete linhas, ACH-01) · grão: linha da consulta + `empresa` + `reference_date` · **Carga:** Mensal, substituição por empresa e `reference_date`

# COMMAND ----------

# DBTITLE 1,Dependências
%pip install openpyxl -q
dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Utilitários do domínio
# MAGIC %run ./99_utils_cad_fechamento_pipeline

# COMMAND ----------

# DBTITLE 1,Imports
import os
import re
import tempfile
import uuid
import datetime as dt
from zoneinfo import ZoneInfo

from databricks.sdk import WorkspaceClient
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Parâmetros
# ==============================================================================
# PARÂMETROS
# ==============================================================================
# data_execucao substitui o Date() do Access: define o ciclo de vida (I/A/D) e
# a data no nome do arquivo. Para reproduzir uma rodada do Access, use a data
# que aparece no nome do arquivo que ele gerou. Vazio = hoje (America/Sao_Paulo).
# Se 2W e 4W rodaram em dias diferentes no Access, execute uma empresa por vez.
# regra_sufixo: "negocio" (padrão) aplica a regra C/G/NP do Demand Planning na
# cadeia (igual ao 00_cadastrao/1.4); "access" reproduz os Access para a
# validação de paridade do 99.
# ==============================================================================

dbutils.widgets.text("mes_referencia", "", "1 Mês de referência (yyyy-MM)")
dbutils.widgets.dropdown("empresa", "ambas", ["ambas", "0200", "0500"], "2 Empresa")
dbutils.widgets.text("data_execucao", "", "3 Data de execução = Date() do Access (yyyy-MM-dd)")
dbutils.widgets.dropdown("regra_sufixo", "negocio", list(REGRAS_SUFIXO), "4 Regra de sufixo da cadeia")

_mes = dbutils.widgets.get("mes_referencia").strip()
if not _mes:
    raise ValueError("Informe o widget mes_referencia (yyyy-MM).")
REFERENCE_DATE = dt.date.fromisoformat(f"{_mes}-01")
EMPRESAS_EXEC = empresas_do_widget(dbutils.widgets.get("empresa"))
_data = dbutils.widgets.get("data_execucao").strip()
DATA_EXECUCAO = dt.date.fromisoformat(_data) if _data else dt.datetime.now(ZoneInfo("America/Sao_Paulo")).date()
REGRA_SUFIXO = dbutils.widgets.get("regra_sufixo")

BASE_TABLE = f"{CATALOG}.{SCHEMA}.refined_cad_fechamento_base"
CUSTOS_TABLE = f"{CATALOG}.{SCHEMA}.refined_cad_fechamento_custos_reais"
AGENTS_VIEW = f"{CATALOG}._agents_databases.cad_fechamento_base"
VOLUME_OUT = f"/Volumes/{CATALOG}/_file_orchestrator/demand/02_cad_fechamento/out"

# Tabela -> colunas de ordenação do .xlsx. O Access não ordena; a ordem só ajuda a leitura.
EXPORTACOES = {BASE_TABLE: ["Material"], CUSTOS_TABLE: ["Material", "ÁrAv", "Tp#aval#"]}

LOAD_ID = str(uuid.uuid4())
CURRENT_USER = spark.sql("SELECT current_user()").first()[0]
LOAD_TS = spark.sql("SELECT from_utc_timestamp(current_timestamp(), 'America/Sao_Paulo') AS ts").first()["ts"]

print(f"reference_date: {REFERENCE_DATE} · empresas: {EMPRESAS_EXEC} · data_execucao (Date() do Access): {DATA_EXECUCAO} "
      f"· regra_sufixo: {REGRA_SUFIXO}")

# COMMAND ----------

# DBTITLE 1,Funções auxiliares
def _com_controle(df, empresa: str, arquivo: str, aba: str):
    """
    Acrescenta file/sheet (padrão de exportação do repo), empresa e colunas técnicas.

    Args:
        df: Saída com colunas do Access.
        empresa: "0200" ou "0500".
        arquivo: Nome do .xlsx sem extensão (igual ao da macro do Access).
        aba: Nome da aba (nome da consulta no Access).

    Returns:
        DataFrame: file, sheet, empresa, colunas do Access e colunas técnicas, nesta ordem.
    """
    tecnicas = {
        "reference_date": F.lit(REFERENCE_DATE).cast("date"),
        "data_execucao": F.lit(DATA_EXECUCAO).cast("date"),
        "regra_sufixo": F.lit(REGRA_SUFIXO),
        "_ingested_at": F.lit(LOAD_TS),
        "_ingested_by": F.lit(CURRENT_USER),
        "_load_id": F.lit(LOAD_ID),
    }
    controle = {"file": F.lit(arquivo), "sheet": F.lit(aba), "empresa": F.lit(empresa)}
    return (df.withColumns({**controle, **tecnicas})
              .select(*controle.keys(), *df.columns, *tecnicas.keys()))


def _gravar_snapshot(df, tabela: str, empresa: str) -> None:
    """
    Cria a tabela com column mapping ou substitui o snapshot da empresa no mês.

    Colunas com espaço, "#" e parênteses exigem column mapping (mesmo padrão do
    _append do 01_demand/3.1).

    Args:
        df: DataFrame com colunas de negócio e técnicas.
        tabela: Nome completo da tabela Delta.
        empresa: Empresa do snapshot.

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
           .option("replaceWhere", f"empresa = '{empresa}' AND reference_date = DATE'{REFERENCE_DATE.isoformat()}'")
           .option("mergeSchema", "true")
           .saveAsTable(tabela))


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

# DBTITLE 1,Transformação e persistência por empresa
# ==============================================================================
# TRANSFORMAÇÃO E PERSISTÊNCIA POR EMPRESA
# ==============================================================================
# Toda a lógica está em executar_pipeline (99_utils), uma etapa por consulta do
# Access, com os achados marcados como ⚠ ACH-xx. As diferenças entre 2W e 4W
# estão em EMPRESAS (99_utils). Nome do arquivo igual ao da macro do Access.
# ==============================================================================

for empresa in EMPRESAS_EXEC:
    regra = EMPRESAS[empresa]
    entradas = carregar_entradas_raw(REFERENCE_DATE, empresa)
    resultado = executar_pipeline(entradas, DATA_EXECUCAO, empresa, REGRA_SUFIXO)
    _gravar_snapshot(
        _com_controle(resultado["saida_15_02"], empresa, f"{regra['arquivo_base']} {DATA_EXECUCAO:%Y%m%d}", "15-02"),
        BASE_TABLE, empresa)
    _gravar_snapshot(
        _com_controle(resultado["saida_06"], empresa, f"{regra['arquivo_custos']} {DATA_EXECUCAO:%Y%m%d}", "06"),
        CUSTOS_TABLE, empresa)
    print(f"{empresa} ({regra['segmento']}) gravada.")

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
    COMMENT 'Base do Cadastrão Fechamento 2W/4W (consulta 15-02 do Access) para agentes de IA. Fonte: {BASE_TABLE}'
    AS SELECT empresa, {colunas_view}, reference_date, data_execucao FROM {BASE_TABLE}
""")

# COMMAND ----------

# DBTITLE 1,Metadados das tabelas refined
# ==============================================================================
# METADADOS DAS TABELAS REFINED
# ==============================================================================
# Comentários descrevem a regra do Access por trás de cada coluna calculada.
# ==============================================================================

METADATA_VERSION = "3"

COMENTARIOS_CONTROLE = {
    "file": "Nome do arquivo de exportação, igual ao gerado pela macro do Access (data = data_execucao).",
    "sheet": "Aba de exportação (nome da consulta no Access).",
    "empresa": "Empresa SAP (0200 = 2W, Access Cadastrao_Fechamento_2W; 0500 = 4W, Access Cadastrao_Fechamento_4W).",
    "reference_date": "Primeiro dia do mês de fechamento.",
    "data_execucao": "Data usada no lugar do Date() do Access (ciclo de vida e nome do arquivo).",
    "regra_sufixo": "Regra de sufixo da cadeia usada na carga: negocio (C e NP sempre unificam; G unifica exceto grupo 040 na 0200) ou access (paridade com os Access).",
    "_ingested_at": "Data e hora da carga (America/Sao_Paulo).",
    "_ingested_by": "Usuário responsável pela carga.",
    "_load_id": "Identificador único da execução (UUID).",
}

COMENTARIOS_BASE = {
    "Material": "Item principal de cadeia do cadastro SOMADO. No 4W repete uma vez por membro da cadeia (ACH-01); no 2W a saída é DISTINCT.",
    "Grupo": "Classificação por prioridade: grupo especial > Acessório (Grp Mat 2 = AC) > Recall (status X) > Manual (modelo PUB) > Ferramenta (modelo FER ou material 07*) > Componente (Y* ou ZRO1) > CPN / Acabado (componente em lista técnica) > 0.",
    "Material similar": "Número Material Antigo do cadastro SOMADO.",
    "Cutin": "Cut-In Material convertido de DD.MM.AAAA; 00.00.0000 vira Null.",
    "Cutoff": "Cut-Off Material convertido de DD.MM.AAAA; 00.00.0000 vira Null.",
    "Cutin HUB": "Cut-In Material HUB convertido de DD.MM.AAAA; 00.00.0000 vira Null.",
    "Cutoff HUB": "Cut-Off Material HUB convertido de DD.MM.AAAA; 00.00.0000 vira Null.",
    "Modelo Adotado": "Modelo Comercial (Principal); se vazio, o modelo HUB.",
    "Cutin Adotado": "Cut-in mais antigo entre modelo e HUB (ver ACH-04).",
    "Cutoff Adotado": "Cut-off mais recente entre modelo e HUB; Null em um dos lados significa ainda ativo.",
    "Ciclo de Vida": "Falta cadastro | I (cut-in < 365 dias) | I >= 12 (< 730) | A | D <= 3 (cut-off < 1095 dias) | D <=10 (< 3652) | D, contados a partir de data_execucao.",
    "Origem final": "Origem, com 4 convertido em 2. 4W inclui 1, 3 e 5; 2W inclui 1, 2 e 3.",
    "LI": "Coluna vazia mantida do layout do Access.",
    "STK Total": "Soma de estoque livre, bloqueado, em trânsito, em poder de terceiros, em controle de qualidade e devoluções.",
    "Dem Med 12M ou 24M": "Demanda média: soma N-01..N-12 ÷ 12 se positiva; senão soma N-01..N-24 ÷ 24 (ACH-17).",
    "Custo Unit FINAL": "Custo real da MBEW por item principal (> 0); senão TEMP2 (> 0,03); senão o primeiro Preço Médio 1..8 > 0,03; senão Preço Médio 9.",
    "Valor do Estoque": "Custo Unit FINAL × STK Total.",
    "Custo Unit TEMP1": "Valor do Estoque do cadastro SOMADO ÷ STK Total (0 se algum for zero).",
    "Custo Unit TEMP2": "TEMP1 se > 0; senão preço médio por origem (primeiro > 0,03): 1 (4W: 1 e 5) → PM4, PM1, PM2, PM3; 2 → PM5, PM4, PM6, PM1; 3 → PM6, PM4, PM1, PM2.",
    "Dem Linha 6M": "Soma N-01..N-06 da Demanda Linha.",
    "Custo Dem Média": "Dem Med 12M ou 24M × Custo Unit FINAL (nulos como 0).",
}
COMENTARIOS_BASE.update({f"N-{i:02d}": f"Demanda do mês N-{i:02d} (Demanda Geral, aba Total)." for i in range(1, 25)})

COMENTARIOS_CUSTOS = {
    "Material": "Material da MBEW (código original, com sufixo).",
    "Item Principal Cadeia": "Item principal de cadeia do material ajustado (CodigoCabeca_tmp). 4W retira sufixo N/G/C; 2W só N (ACH-21).",
    "Valor STK": "Valor total quando Prç = V (média móvel); senão Val./preço PMM.",
    "Custo Unit": "Valor STK ÷ Estoque total; Null quando o estoque é zero (ACH-11).",
}


def _aplicar_metadados(tabela: str, comentario: str, comentarios: dict, prop_versao: str) -> None:
    """
    Aplica comentários, tags e propriedades se a versão de metadados mudou.

    Args:
        tabela: Nome completo da tabela.
        comentario: Comentário da tabela.
        comentarios: Coluna -> comentário (colunas sem entrada recebem a origem no cadastro/MBEW).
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
            'data_domain' = 'Cadastrao Fechamento',
            'source_system' = 'SAP / Access Cadastrao_Fechamento_2W e _4W',
            'refresh_frequency' = 'monthly_replace',
            'natural_key' = 'sem chave unica (paridade com o Access); grao: linha + empresa + reference_date',
            '{prop_versao}' = '{METADATA_VERSION}'
        )
    """)
    print(f"Metadados v{METADATA_VERSION} aplicados: {tabela}")


_aplicar_metadados(
    BASE_TABLE,
    "Base do Cadastrão Fechamento: reprodução da consulta 15-02 dos Access Cadastrao_Fechamento_2W (0200) e _4W (0500).\n"
    "Modelo: snapshot mensal por empresa e reference_date. Sem chave única: no 4W o item principal repete por membro da cadeia (ACH-01); no 2W a saída é DISTINCT.\n"
    "Fonte: pr_cad_fechamento.raw_* · Exportação: 3.1 (Base Fechamento 2W/4W yyyymmdd.xlsx, aba 15-02)",
    COMENTARIOS_BASE, "cad_fechamento_base_metadata_version")
_aplicar_metadados(
    CUSTOS_TABLE,
    "Custos reais do Cadastrão Fechamento: reprodução da consulta 06 dos Access 2W e 4W (MBEW por item principal de cadeia).\n"
    "Modelo: snapshot mensal por empresa e reference_date. Grão: linha da MBEW com material presente no cadastro do centro.\n"
    "Fonte: pr_cad_fechamento.raw_sap_mbew · Exportação: 3.1 (Custos Reais 2W/4W yyyymmdd.xlsx, aba 06)",
    COMENTARIOS_CUSTOS, "cad_fechamento_custos_metadata_version")

spark.sql(f"""
    ALTER VIEW {AGENTS_VIEW} SET TBLPROPERTIES (
        'business_owner' = 'Demand Planning', 'technical_owner' = 'Andre Causs',
        'data_domain' = 'Cadastrao Fechamento', 'source_system' = 'SAP',
        'view_of' = '{BASE_TABLE}'
    )
""")

# COMMAND ----------

# DBTITLE 1,Exportação para Excel
# ==============================================================================
# EXPORTAÇÃO PARA EXCEL
# ==============================================================================
# Lê de volta o snapshot gravado (o arquivo reflete exatamente a tabela) e gera
# um .xlsx por empresa e tabela: nome = `file`, aba = `sheet`, só as colunas do
# Access. Workbook montado em arquivo temporário e enviado ao volume pela Files
# API (mesmo mecanismo do 01_demand/3.1).
# ==============================================================================

COLUNAS_FORA_DO_ARQUIVO = {"file", "sheet", "empresa", "reference_date", "data_execucao", "regra_sufixo",
                           "_ingested_at", "_ingested_by", "_load_id"}
cliente = WorkspaceClient()
gerados = []
for tabela, ordem in EXPORTACOES.items():
    for empresa in EMPRESAS_EXEC:
        df_mes = spark.table(tabela).filter(
            (F.col("reference_date") == F.lit(REFERENCE_DATE.isoformat()).cast("date")) & (F.col("empresa") == empresa))
        arquivo, aba = [(x["file"], x["sheet"]) for x in df_mes.select("file", "sheet").distinct().collect()][0]
        colunas = [c for c in df_mes.columns if c not in COLUNAS_FORA_DO_ARQUIVO]
        df_arquivo = df_mes.select(*[F.col(f"`{c}`") for c in colunas]).orderBy(*[F.col(f"`{c}`") for c in ordem])

        descritor, temporario = tempfile.mkstemp(suffix=".xlsx")
        os.close(descritor)
        try:
            linhas = escrever_xlsx(df_arquivo.toLocalIterator(), colunas, aba, temporario)
            destino = f"{VOLUME_OUT}/{arquivo}.xlsx"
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

filtro = (F.col("reference_date") == F.lit(REFERENCE_DATE.isoformat()).cast("date")) & F.col("empresa").isin(EMPRESAS_EXEC)
for tabela in [BASE_TABLE, CUSTOS_TABLE]:
    resumo = (spark.table(tabela).filter(filtro).groupBy("empresa", "file")
              .agg(F.count(F.lit(1)).alias("linhas"), F.countDistinct("Material").alias("materiais"))
              .orderBy("empresa").collect())
    for r in resumo:
        print(f"{tabela} · {r['empresa']} · {r['file']}: {r['linhas']:,} linhas · {r['materiais']:,} materiais distintos")
