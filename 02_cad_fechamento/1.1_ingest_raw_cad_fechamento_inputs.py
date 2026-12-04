# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Visão Geral
# MAGIC %md
# MAGIC # 1.1 — Entradas do Cadastrão Fechamento (2W e 4W)
# MAGIC
# MAGIC - **Propósito:** Ingerir as 9 entradas de cada Access de fechamento (`Cadastrao_Fechamento_2W` e `_4W`) como snapshot mensal, lendo cada célula como o vínculo do Access lê.
# MAGIC - **Entrada:** `/Volumes/parts_hdbk_sandbox/pr_cad_fechamento/bases_fechamento/current/<empresa>/` (7 `.xlsx` de bases + cadastro do centro e SOMADO exportados do `CADASTRAO 2W/4W.mdb`)
# MAGIC - **Saídas:** `pr_cad_fechamento.raw_*` (9 tabelas, colunas texto em snake_case)
# MAGIC - **Chave:** linha do arquivo + `empresa` + `reference_date` · **Carga:** Mensal, substituição por empresa e `reference_date`

# COMMAND ----------

# DBTITLE 1,Dependências
%pip install openpyxl -q
dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Utilitários do domínio
# MAGIC %run ./99_utils_cad_fechamento_pipeline

# COMMAND ----------

# DBTITLE 1,Imports
import math
import os
import uuid
import datetime as dt
from decimal import Decimal

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T

# COMMAND ----------

# DBTITLE 1,Parâmetros
# ==============================================================================
# PARÂMETROS
# ==============================================================================
# mes_referencia identifica o fechamento (ex: 2026-11 para o S&OP de novembro).
# Os arquivos de bases não trazem a data no nome, por isso ela é obrigatória.
# Cada empresa tem sua subpasta em current/ (os nomes dos arquivos se repetem).
# ==============================================================================

dbutils.widgets.text("mes_referencia", "", "1 Mês de referência (yyyy-MM)")
dbutils.widgets.dropdown("empresa", "ambas", ["ambas", "0200", "0500"], "2 Empresa")

_mes = dbutils.widgets.get("mes_referencia").strip()
if not _mes:
    raise ValueError("Informe o widget mes_referencia (yyyy-MM).")
REFERENCE_DATE = dt.date.fromisoformat(f"{_mes}-01")
EMPRESAS_EXEC = empresas_do_widget(dbutils.widgets.get("empresa"))

VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/bases_fechamento/current"
EXTENSOES = (".xlsx", ".csv", ".parquet")

LOAD_MODE = "monthly_replace"
LOAD_ID = str(uuid.uuid4())
CURRENT_USER = spark.sql("SELECT current_user()").first()[0]
LOAD_TS = spark.sql("SELECT from_utc_timestamp(current_timestamp(), 'America/Sao_Paulo') AS ts").first()["ts"]

print(f"reference_date: {REFERENCE_DATE} · empresas: {EMPRESAS_EXEC} · load_id: {LOAD_ID}")

# COMMAND ----------

# DBTITLE 1,Funções auxiliares
def _texto_como_access(v):
    """
    Converte uma célula para o texto que o Access mostra no vínculo Excel.

    Número inteiro vira "12345" (sem ".0"); data vira dd/mm/aaaa; vazio vira Null.

    Args:
        v: Valor lido pelo openpyxl/pandas.

    Returns:
        str | None: Texto da célula.
    """
    if v is None:
        return None
    if isinstance(v, float):
        if math.isnan(v):
            return None
        return str(int(v)) if v.is_integer() else repr(v)
    if isinstance(v, bool):
        return "-1" if v else "0"  # Verdadeiro no Access é -1
    if isinstance(v, (int, Decimal)):
        return str(v)
    if isinstance(v, dt.datetime):
        return v.strftime("%d/%m/%Y") if v.time() == dt.time(0) else v.strftime("%d/%m/%Y %H:%M:%S")
    if isinstance(v, dt.date):
        return v.strftime("%d/%m/%Y")
    s = str(v)
    return None if s == "" else s


def _nomes_sanitizados(colunas) -> list:
    """
    Sanitiza cabeçalhos como o 00_cadastrao/1.1, com sufixo para nomes repetidos.

    Args:
        colunas: Cabeçalhos originais (pandas nomeia vazios como "Unnamed: n").

    Returns:
        list: Nomes em snake_case, únicos.
    """
    nomes, vistos = [], {}
    for i, c in enumerate(colunas):
        bruto = None if (c is None or str(c).startswith("Unnamed:")) else c
        nome = sanitize_col_name(bruto) if bruto is not None else f"col_{i}"
        if nome in vistos:
            vistos[nome] += 1
            nome = f"{nome}_{vistos[nome]}"
        else:
            vistos[nome] = 0
        nomes.append(nome)
    return nomes


def ler_excel_como_access(caminho: str, aba):
    """
    Lê um .xlsx célula a célula (openpyxl) e devolve texto como o vínculo do Access.

    O leitor nativo do Spark não expõe o tipo de cada célula; o Access trata número
    em coluna de texto (ex.: material 12345) de forma diferente de texto puro, e a
    paridade depende disso. Por isso a leitura é feita no driver com openpyxl.

    Args:
        caminho: Arquivo .xlsx.
        aba: Nome da aba (None = primeira aba).

    Returns:
        tuple: (colunas sanitizadas, cabeçalhos originais, linhas como listas de texto,
        dict coluna -> qtde de células numéricas em coluna majoritariamente texto).
    """
    pdf = pd.read_excel(caminho, sheet_name=aba if aba is not None else 0, dtype=object, engine="openpyxl")
    pdf = pdf.dropna(how="all")  # linhas vazias dentro da área usada não alteram nenhum JOIN
    originais = [str(c) for c in pdf.columns]
    colunas = _nomes_sanitizados(pdf.columns)
    linhas = [[_texto_como_access(v) for v in row] for row in pdf.itertuples(index=False, name=None)]

    numericas_em_texto = {}
    for i, c in enumerate(colunas):
        vals = [v for v in pdf.iloc[:, i].tolist() if v is not None and not (isinstance(v, float) and math.isnan(v))]
        n_num = sum(isinstance(v, (int, float)) and not isinstance(v, bool) for v in vals)
        if 0 < n_num < len(vals):
            numericas_em_texto[c] = n_num
    return colunas, originais, linhas, numericas_em_texto


def ler_arquivo(caminho: str, aba):
    """
    Lê uma entrada (.xlsx, .csv ou .parquet) e devolve um DataFrame só de texto.

    Args:
        caminho: Arquivo no volume.
        aba: Aba do .xlsx (ignorada para csv/parquet).

    Returns:
        tuple: (DataFrame com colunas sanitizadas em STRING, cabeçalhos originais, perfil ACH-15).
    """
    ext = os.path.splitext(caminho)[1].lower()
    if ext == ".xlsx":
        colunas, originais, linhas, perfil = ler_excel_como_access(caminho, aba)
        schema = T.StructType([T.StructField(c, T.StringType(), True) for c in colunas])
        return spark.createDataFrame(linhas, schema), originais, perfil
    reader = spark.read.option("header", True) if ext == ".csv" else spark.read
    df = reader.csv(caminho) if ext == ".csv" else reader.parquet(caminho)
    originais = df.columns
    df = df.toDF(*_nomes_sanitizados(originais))
    return df.select(*[F.col(c).cast("string") for c in df.columns]), originais, {}


def localizar_arquivo(arquivos: list, prefixo: str) -> str:
    """
    Encontra o único arquivo de uma entrada pelo prefixo do nome.

    Args:
        arquivos: Nomes de arquivo em current/<empresa>/.
        prefixo: Prefixo esperado (sem diferenciar maiúsculas).

    Returns:
        str: Nome do arquivo.

    Raises:
        ValueError: Se não houver exatamente um arquivo para o prefixo.
    """
    candidatos = [a for a in arquivos if a.lower().startswith(prefixo.lower())]
    if len(candidatos) != 1:
        raise ValueError(f"Esperado 1 arquivo iniciando com '{prefixo}', encontrado: {candidatos}")
    return candidatos[0]

# COMMAND ----------

# DBTITLE 1,Validação de entrada
ARQUIVOS = {}
for empresa in EMPRESAS_EXEC:
    pasta = f"{VOLUME_PATH}/{empresa}"
    if not os.path.isdir(pasta):
        raise ValueError(f"Pasta da empresa {empresa} não encontrada: {pasta}")
    arquivos = sorted(f for f in os.listdir(pasta) if f.lower().endswith(EXTENSOES))
    ARQUIVOS[empresa] = {
        chave: localizar_arquivo(arquivos, f["prefixo_arquivo"][empresa]) for chave, f in FONTES.items()
    }
    sobras = sorted(set(arquivos) - set(ARQUIVOS[empresa].values()))
    if sobras:
        print(f"Aviso {empresa}: arquivos que não pertencem a nenhuma entrada: {sobras}")
print(f"Entradas localizadas para {EMPRESAS_EXEC}.")

# COMMAND ----------

# DBTITLE 1,Leitura e contrato das colunas
# ==============================================================================
# LEITURA E CONTRATO DAS COLUNAS
# ==============================================================================
# Cada arquivo é lido como texto e validado contra o contrato em FONTES
# (colunas usadas pelas consultas do Access). Colunas extras são mantidas.
# ==============================================================================

LEITURAS = {}
erros_contrato = []
for empresa in EMPRESAS_EXEC:
    for chave, fonte in FONTES.items():
        arquivo = ARQUIVOS[empresa][chave]
        df_lido, originais, perfil = ler_arquivo(f"{VOLUME_PATH}/{empresa}/{arquivo}", fonte["aba"])
        faltando = [c for c in fonte["texto"] + fonte["numero"] if c not in df_lido.columns]
        if faltando:
            erros_contrato.append(f"{empresa}/{arquivo}: faltam {faltando}")
        # ⚠ ACH-15: o Access pode ler como Null a célula numérica numa coluna de texto
        alertas = {c: n for c, n in perfil.items() if c in fonte["texto"]}
        if alertas:
            print(f"Aviso ACH-15 · {empresa}/{arquivo}: células numéricas em coluna de texto {alertas}")
        LEITURAS[(empresa, chave)] = dict(df=df_lido, arquivo=arquivo,
                                          originais=dict(zip(df_lido.columns, originais)))

if erros_contrato:
    raise ValueError("Contrato das entradas violado:\n  - " + "\n  - ".join(erros_contrato))

# COMMAND ----------

# DBTITLE 1,Persistência das tabelas raw
# ==============================================================================
# PERSISTÊNCIA DAS TABELAS RAW
# ==============================================================================
# Snapshot mensal por empresa: replaceWhere por empresa + reference_date
# substitui só o que foi carregado e preserva o restante, o que permite
# reprocessar um fechamento antigo (no Access, as bases eram sempre as vivas — ACH-08).
# ==============================================================================

for empresa in EMPRESAS_EXEC:
    for chave, fonte in FONTES.items():
        tabela = f"{CATALOG}.{SCHEMA}.{fonte['tabela']}"
        leitura = LEITURAS[(empresa, chave)]
        df_raw = leitura["df"].withColumns({
            "empresa": F.lit(empresa),
            "reference_date": F.lit(REFERENCE_DATE).cast("date"),
            "_ingested_at": F.lit(LOAD_TS),
            "_ingested_by": F.lit(CURRENT_USER),
            "_load_type": F.lit(LOAD_MODE),
            "_load_id": F.lit(LOAD_ID),
            "_source_file_name": F.lit(leitura["arquivo"]),
            "_source_file_path": F.lit(f"{VOLUME_PATH}/{empresa}"),
        })
        if not spark.catalog.tableExists(tabela):
            df_raw.write.format("delta").saveAsTable(tabela)
        else:
            (df_raw.write.format("delta").mode("overwrite")
                .option("replaceWhere",
                        f"empresa = '{empresa}' AND reference_date = DATE'{REFERENCE_DATE.isoformat()}'")
                .option("mergeSchema", "true")
                .saveAsTable(tabela))

print(f"{len(FONTES)} tabelas raw gravadas para {EMPRESAS_EXEC} em {REFERENCE_DATE}.")

# COMMAND ----------

# DBTITLE 1,Metadados das tabelas raw
# ==============================================================================
# METADADOS DAS TABELAS RAW
# ==============================================================================
# Comentário de tabela, comentário das colunas (com o cabeçalho original do
# arquivo), tags e propriedades. Reaplicado só quando METADATA_VERSION muda.
# ==============================================================================

METADATA_VERSION = "2"
AUDIT_COMMENTS = {
    "empresa": "Empresa SAP do fechamento (0200 = 2W, 0500 = 4W).",
    "reference_date": "Primeiro dia do mês de fechamento (widget mes_referencia do 1.1).",
    "_ingested_at": "Data e hora da ingestão (America/Sao_Paulo).",
    "_ingested_by": "Usuário responsável pela carga.",
    "_load_type": "Tipo de carga (monthly_replace).",
    "_load_id": "Identificador único da execução da carga (UUID).",
    "_source_file_name": "Arquivo de origem em current/<empresa>/.",
    "_source_file_path": "Diretório do volume de origem.",
}

for chave, fonte in FONTES.items():
    tabela = f"{CATALOG}.{SCHEMA}.{fonte['tabela']}"
    props = spark.sql(f"DESCRIBE DETAIL {tabela}").select("properties").first()["properties"] or {}
    if props.get("cad_fechamento_raw_metadata_version") == METADATA_VERSION:
        continue

    nomes_access = " / ".join(f"{e}: {n}" for e, n in fonte["nome_access"].items())
    prefixos = " / ".join(f"{e}: {p}*" for e, p in fonte["prefixo_arquivo"].items())
    comentario = (
        f"Entrada do Cadastrão Fechamento (tabela vinculada no Access {nomes_access}), em snapshot mensal por empresa.\n"
        f"Arquivo: {prefixos} (aba {fonte['aba'] or 'primeira'}). Colunas em texto, como o vínculo do Access lê.\n"
        f"Colunas usadas pelo 2.1: {', '.join(fonte['texto'] + fonte['numero'])}.\n"
        "Chave: linha do arquivo + empresa + reference_date"
    )
    spark.sql(f"COMMENT ON TABLE {tabela} IS '{comentario.replace(chr(39), chr(39) * 2)}'")

    originais = {}
    for empresa in EMPRESAS_EXEC:
        originais.update(LEITURAS[(empresa, chave)]["originais"])
    for col, original in originais.items():
        uso = "numérica no 2.1" if col in fonte["numero"] else ("texto usado no 2.1" if col in fonte["texto"] else "não usada")
        txt = f"Cabeçalho original: {original}. Coluna {uso}.".replace("'", "''")
        spark.sql(f"COMMENT ON COLUMN {tabela}.`{col}` IS '{txt}'")
    for col, txt in AUDIT_COMMENTS.items():
        spark.sql(f"COMMENT ON COLUMN {tabela}.{col} IS '{txt}'")

    spark.sql(f"""
        ALTER TABLE {tabela} SET TAGS (
            'domain' = '{fonte['dominio']}', 'layer' = 'raw', 'source' = 'sap',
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
            'natural_key' = 'linha do arquivo + empresa + reference_date',
            'cad_fechamento_raw_metadata_version' = '{METADATA_VERSION}'
        )
    """)
    print(f"Metadados v{METADATA_VERSION} aplicados: {tabela}")

# COMMAND ----------

# DBTITLE 1,Validação final
filtro = (F.col("reference_date") == F.lit(REFERENCE_DATE.isoformat()).cast("date")) & F.col("empresa").isin(EMPRESAS_EXEC)
for chave, fonte in FONTES.items():
    contagem = (spark.table(f"{CATALOG}.{SCHEMA}.{fonte['tabela']}").filter(filtro)
                .groupBy("empresa").count().orderBy("empresa").collect())
    print(f"{fonte['tabela']}: " + " · ".join(f"{r['empresa']}={r['count']:,}" for r in contagem))
