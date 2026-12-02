# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Visão Geral
# MAGIC %md
# MAGIC # 99 — Paridade com o Access e diagnóstico dos achados
# MAGIC
# MAGIC - **Propósito:** Comparar as saídas do 2.1 com os `.xlsx` gerados pelo Access e medir o impacto de cada achado (ACH-xx) sem alterar a saída.
# MAGIC - **Entradas:** `pr_cad_fechamento.refined_cad_fechamento_*`, `pr_cad_fechamento.raw_*` e os `.xlsx` do Access em `pasta_access`
# MAGIC - **Saída:** Relatórios na tela (uso interativo)
# MAGIC - **Carga:** Sob demanda, durante a migração

# COMMAND ----------

# DBTITLE 1,Dependências
%pip install openpyxl -q
dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Utilitários do domínio
# MAGIC %run ./99_utils_cad_fechamento_pipeline

# COMMAND ----------

# DBTITLE 1,Imports
import json
import math
import datetime as dt
from collections import Counter
from decimal import Decimal

import pandas as pd
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Parâmetros
dbutils.widgets.text("mes_referencia", "", "1 Mês de referência (yyyy-MM)")
dbutils.widgets.text("pasta_access", "/Volumes/parts_hdbk_sandbox/pr_cad_fechamento/bases_fechamento_4w/validacao_access",
                     "2 Pasta com os .xlsx gerados pelo Access")

_mes = dbutils.widgets.get("mes_referencia").strip()
if not _mes:
    raise ValueError("Informe o widget mes_referencia (yyyy-MM).")
REFERENCE_DATE = dt.date.fromisoformat(f"{_mes}-01")
PASTA_ACCESS = dbutils.widgets.get("pasta_access").rstrip("/")

BASE_TABLE = f"{CATALOG}.{SCHEMA}.refined_cad_fechamento_base_4w"
CUSTOS_TABLE = f"{CATALOG}.{SCHEMA}.refined_cad_fechamento_custos_reais_4w"
FILTRO_MES = F.col("reference_date") == F.lit(REFERENCE_DATE.isoformat()).cast("date")

# COMMAND ----------

# DBTITLE 1,Funções auxiliares
def _eh_numero(v) -> bool:
    return isinstance(v, (int, float, Decimal)) and not isinstance(v, bool)


def _para_float(v):
    if v is None:
        return None
    if _eh_numero(v):
        f = float(v)
        return None if math.isnan(f) else f
    try:
        return float(str(v).strip())
    except ValueError:
        return None


def _normalizar(v, numerica: bool):
    """Normaliza uma célula para comparação (Null = vazio, datas sem hora, números com 10 dígitos)."""
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    if isinstance(v, dt.datetime):
        return v.date() if v.time() == dt.time(0) else v.replace(microsecond=0)
    if isinstance(v, dt.date):
        return v
    if numerica:
        f = _para_float(v)
        return None if f is None else float(f"{f:.10g}")
    s = str(int(v)) if isinstance(v, float) and v.is_integer() else str(v)
    return None if s == "" else s


def validar_paridade(df, caminho_access: str, aba: str, chaves: list, max_exemplos: int = 20) -> dict:
    """
    Compara uma saída do Databricks com o .xlsx gerado pelo Access, ignorando a ordem das linhas.

    Coluna numérica em qualquer um dos lados é comparada como número; as linhas
    são comparadas como multiconjunto (a 15-02 tem linhas repetidas, ACH-01).

    Args:
        df: DataFrame com as colunas do Access.
        caminho_access: .xlsx gerado pelo Access.
        aba: Aba a comparar.
        chaves: Colunas para localizar diferenças célula a célula.
        max_exemplos: Limite de exemplos no relatório.

    Returns:
        dict: identico, contagens, colunas divergentes e exemplos.
    """
    acc = pd.read_excel(caminho_access, sheet_name=aba, dtype=object, engine="openpyxl")
    cols = [c for c in df.columns if c in acc.columns]
    rel = {"arquivo": caminho_access, "colunas_ok": list(acc.columns) == list(df.columns)}
    if not rel["colunas_ok"]:
        rel["so_no_access"] = [c for c in acc.columns if c not in df.columns]
        rel["so_no_databricks"] = [c for c in df.columns if c not in acc.columns]
    a_rows = [list(r) for r in acc[cols].itertuples(index=False, name=None)]
    d_rows = [list(r) for r in df.select(*[F.col(f"`{c}`") for c in cols]).toLocalIterator()]

    def _col_numerica(rows, i):
        vals = [r[i] for r in rows if r[i] is not None and not (isinstance(r[i], float) and math.isnan(r[i]))]
        return bool(vals) and sum(_eh_numero(v) for v in vals) / len(vals) >= 0.95

    numericas = [_col_numerica(a_rows, i) or _col_numerica(d_rows, i) for i in range(len(cols))]
    A = [tuple(_normalizar(v, numericas[i]) for i, v in enumerate(r)) for r in a_rows]
    D = [tuple(_normalizar(v, numericas[i]) for i, v in enumerate(r)) for r in d_rows]
    ca, cd = Counter(A), Counter(D)
    so_a, so_d = ca - cd, cd - ca
    rel.update(linhas_access=len(A), linhas_databricks=len(D), linhas_identicas=sum((ca & cd).values()),
               linhas_so_access=sum(so_a.values()), linhas_so_databricks=sum(so_d.values()))
    rel["identico"] = rel["colunas_ok"] and rel["linhas_so_access"] == 0 and rel["linhas_so_databricks"] == 0

    ix = [cols.index(k) for k in chaves]
    def _agrupar(rows):
        g = {}
        for r in rows:
            g.setdefault(tuple(r[i] for i in ix), []).append(r)
        return g
    ga, gd = _agrupar(list(so_a.elements())), _agrupar(list(so_d.elements()))
    difs, exemplos = Counter(), []
    for k in set(ga) & set(gd):
        if len(ga[k]) == 1 and len(gd[k]) == 1:
            for i, nome in enumerate(cols):
                va, vd = ga[k][0][i], gd[k][0][i]
                if va != vd and not (isinstance(va, float) and isinstance(vd, float)
                                     and math.isclose(va, vd, rel_tol=1e-9, abs_tol=1e-6)):
                    difs[nome] += 1
                    if len(exemplos) < max_exemplos:
                        exemplos.append(dict(chave=k, coluna=nome, access=va, databricks=vd))
    rel.update(chaves_so_access=len(set(ga) - set(gd)), chaves_so_databricks=len(set(gd) - set(ga)),
               diferencas_por_coluna=dict(difs.most_common()), exemplos=exemplos)
    return rel


def diagnosticar_achados(entradas: dict, r: dict) -> list:
    """
    Mede o impacto de cada achado nos dados do mês, sem alterar a saída.

    Args:
        entradas: Saída de carregar_entradas_raw.
        r: Saída de executar_pipeline.

    Returns:
        list[dict]: achado, métrica, valor.
    """
    out = []
    def add(achado, metrica, valor):
        out.append(dict(achado=achado, metrica=metrica, valor=str(valor)))

    s = r["q_15_02"]
    agg = s.agg(F.count(F.lit(1)).alias("linhas"), F.countDistinct(F.upper("material")).alias("materiais"),
                F.sum("calc_stk_total").alias("stk")).first()
    stk_dedup = s.dropDuplicates(["material"]).agg(F.sum("calc_stk_total")).first()[0] or 0.0
    add("ACH-01", "linhas na 15-02 / materiais distintos", f"{agg['linhas']:,} / {agg['materiais']:,}")
    add("ACH-01", "STK Total somado com duplicação − sem duplicação", round((agg["stk"] or 0.0) - stk_dedup, 2))

    add("ACH-02", "materiais com descrição HGPEC/CATALOG/SUPL/MANUAL* que não ficaram como 'Manual'",
        s.where("""calc_grupo IN ('Ferramenta', 'Componente', 'CPN / Acabado', '0') AND (
                   upper(descricao_curta_portugues) LIKE '%HGPEC%' OR upper(descricao_curta_portugues) LIKE '%CATALOG%'
                   OR upper(descricao_curta_portugues) LIKE '%SUPL%' OR upper(descricao_curta_portugues) LIKE 'MANUAL%')""")
         .select("material").distinct().count())

    spark.sql(sql_q11(True)).unionByName(spark.sql(sql_q12(True))).distinct().createOrReplaceTempView("v_diag_q13")
    novos = (spark.sql(sql_q14("v_diag_q13")).select(F.upper("item_principal_cadeia").alias("k"))
             .subtract(r["cpn_acabado_tmp"].select(F.upper("item_principal_cadeia").alias("k"))))
    add("ACH-03", "linhas de lista técnica perdidas por Status Compra nulo",
        spark.table("v_diag_q13").count() - r["q_13"].count())
    add("ACH-03", "linhas da 15-02 com Grupo '0' que iriam para 'CPN / Acabado'",
        s.where("calc_grupo = '0'").join(novos, F.upper("material") == F.col("k")).count())

    add("ACH-04", "linhas 'Falta cadastro' com Cutin preenchido e Cutin HUB vazio",
        s.where("""calc_ciclo_de_vida = 'Falta cadastro' AND modelo_comercial_principal IS NOT NULL
                   AND modelo_comercial_principal_hub IS NOT NULL AND calc_cutin IS NOT NULL
                   AND calc_cutin_hub IS NULL""").count())

    cc = r["codigo_cabeca_tmp"]
    add("ACH-05", "materiais cuja cabeça ainda aponta para outra cabeça após a 00-06",
        cc.alias("c").join(cc.alias("h"), F.upper("c.item_principal_cadeia") == F.upper("h.material"))
          .where(F.upper(F.col("h.item_principal_cadeia")) != F.upper(F.col("h.material"))).count())
    add("ACH-06", "materiais em Filhotes de Cadeia com mais de uma cabeça (Access não determinístico)",
        r["filhotes_de_cadeia"].groupBy(F.upper("material"))
         .agg(F.countDistinct(F.upper("item_principal_cadeia")).alias("n")).where("n > 1").count())

    mats = s.select(F.upper("material").alias("k")).distinct()
    cad = entradas["CAD0500_SOMADO"].join(mats, F.upper("material") == F.col("k"), "left_semi")
    for col in ["cut_in_material", "cut_off_material", "cut_in_material_hub", "cut_off_material_hub"]:
        vazios = cad.where(f"{col} IS NULL OR {col} = ''").count()
        invalidos = cad.where(f"{col} <> '' AND {col} <> '00.00.0000' AND {dateserial_ddmmyyyy(col)} IS NULL").count()
        add("ACH-09", f"{col}: vazio / inválido (#Error no Access, Null aqui)", f"{vazios} / {invalidos}")

    add("ACH-10", "linhas MBEW com sufixo ' N' (somadas no código base)",
        entradas["MBEW"].where("upper(right(material, 2)) = ' N'").count())
    add("ACH-10", "materiais CAD0503 com sufixo ' N' (não tratados na cadeia)",
        entradas["CAD0503"].where("upper(right(material, 2)) = ' N'").count())
    add("ACH-11", "linhas da 06 com Custo Unit nulo", r["q_06"].where("custo_unit IS NULL").count())
    add("ACH-12", "linhas da 15-02 com Grupo = '0'", s.where("calc_grupo = '0'").count())

    for nome, fonte in FONTES.items():
        if not fonte["numero"]:
            continue
        bruto = spark.table(f"{CATALOG}.{SCHEMA}.{fonte['tabela']}").filter(FILTRO_MES)
        cond = " OR ".join(f"({c} IS NOT NULL AND {c} <> '' AND try_cast({c} AS DOUBLE) IS NULL)" for c in fonte["numero"])
        add("ACH-15", f"{fonte['tabela']}: linhas com texto não numérico em coluna numérica (viram Null)",
            bruto.where(cond).count())

    for nome, chave in [("Demanda Geral", "item_principal_cadeia"), ("Demanda Linha", "item_principal_cadeia"),
                        ("Materiais com Grupos Especiais", "material"), ("CAD0500_SOMADO", "material"),
                        ("CAD0503", "material")]:
        add("ACH-16", f"chaves repetidas em {nome}.{chave}",
            entradas[nome].groupBy(F.upper(chave)).count().where("count > 1").count())

    s12 = " + ".join(f"coalesce(n_{i:02d}, 0)" for i in range(1, 13))
    s24 = " + ".join(f"coalesce(n_{i:02d}, 0)" for i in range(13, 25))
    add("ACH-17", "itens com demanda média pela regra 24M (12M = 0 e 13–24M > 0)",
        entradas["Demanda Geral"].where(f"({s12}) = 0 AND ({s24}) > 0").count())
    return out

# COMMAND ----------

# DBTITLE 1,Paridade com os arquivos do Access
# ==============================================================================
# PARIDADE COM OS ARQUIVOS DO ACCESS
# ==============================================================================
# Coloque em pasta_access os dois .xlsx gerados pela macro 01 para o mesmo mês,
# com os nomes originais. A data do nome deve ser igual à data_execucao do 2.1.
# ==============================================================================

df_base = spark.table(BASE_TABLE).filter(FILTRO_MES)
controle = df_base.select("file", "data_execucao").distinct().collect()
if len(controle) != 1:
    raise ValueError(f"{BASE_TABLE}: esperado 1 execução para {REFERENCE_DATE}, encontrado {[r.asDict() for r in controle]}")
DATA_EXECUCAO = controle[0]["data_execucao"]

for tabela, aba, layout, chaves in [
    (BASE_TABLE, "15-02", SAIDA_15_02, ["Material"]),
    (CUSTOS_TABLE, "06", SAIDA_06, ["Material", "ÁrAv", "Tp#aval#"]),
]:
    df_mes = spark.table(tabela).filter(FILTRO_MES)
    arquivo = df_mes.select("file").first()["file"]
    df_layout = df_mes.select(*[F.col(f"`{n}`") for n, _ in layout])
    rel = validar_paridade(df_layout, f"{PASTA_ACCESS}/{arquivo}.xlsx", aba, chaves)
    print(("IDÊNTICO  " if rel["identico"] else "DIFERENTE ") + f"{arquivo}.xlsx")
    print(json.dumps({k: v for k, v in rel.items() if k != "exemplos"}, ensure_ascii=False, indent=2, default=str))
    if rel["exemplos"]:
        display(spark.createDataFrame([{k: str(v) for k, v in e.items()} for e in rel["exemplos"]]))

# COMMAND ----------

# DBTITLE 1,Diagnóstico dos achados
# Recalcula as etapas intermediárias (as tabelas _tmp do Access não são persistidas)
entradas = carregar_entradas_raw(REFERENCE_DATE)
resultado = executar_pipeline(entradas, DATA_EXECUCAO)
display(spark.createDataFrame(diagnosticar_achados(entradas, resultado)))

# COMMAND ----------

# DBTITLE 1,Hipótese: CAD0503 e CAD0500_SOMADO a partir de material_cadastrao
# ------------------------------------------------------------------------------
# HIPÓTESE A VALIDAR (não usada no 2.1)
# ------------------------------------------------------------------------------
# material_cadastrao é montada dos arquivos SAP CAD{centro}_{yyyy}.{MM}. Se
# CAD0503 e CAD0500_SOMADO do .mdb vierem desses mesmos arquivos, o 1.1 deixa
# de depender do Access. Compara só os conjuntos de materiais.
# ------------------------------------------------------------------------------

cadastrao = spark.table("parts_hdbk_sandbox.pr_cadastrao.material_cadastrao")
print("reference_date em material_cadastrao:",
      [r[0] for r in cadastrao.select("reference_date").distinct().collect()])
for nome, filtro in [("CAD0503", F.col("centro") == "0503"), ("CAD0500_SOMADO", F.col("empresa") == "0500")]:
    a = entradas[nome].select(F.upper("material").alias("m")).distinct()
    b = cadastrao.filter(filtro).select(F.upper("material").alias("m")).distinct()
    print(f"{nome}: {a.count():,} materiais · só no Access: {a.subtract(b).count():,} · "
          f"só em material_cadastrao ({filtro}): {b.subtract(a).count():,}")
