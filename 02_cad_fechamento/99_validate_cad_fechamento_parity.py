# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Visão Geral
# MAGIC %md
# MAGIC # 99 — Paridade com os Access e diagnóstico dos achados
# MAGIC
# MAGIC - **Propósito:** Comparar as saídas do 2.1 com os `.xlsx` gerados pelos Access 2W e 4W e medir o impacto de cada achado (ACH-xx) sem alterar a saída.
# MAGIC - **Entradas:** `pr_cad_fechamento.refined_cad_fechamento_*`, `pr_cad_fechamento.raw_*` e os `.xlsx` dos Access em `pasta_access`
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
dbutils.widgets.dropdown("empresa", "ambas", ["ambas", "0200", "0500"], "2 Empresa")
dbutils.widgets.text("pasta_access", "/Volumes/parts_hdbk_sandbox/pr_cad_fechamento/bases_fechamento/validacao_access",
                     "3 Pasta com os .xlsx gerados pelos Access")

_mes = dbutils.widgets.get("mes_referencia").strip()
if not _mes:
    raise ValueError("Informe o widget mes_referencia (yyyy-MM).")
REFERENCE_DATE = dt.date.fromisoformat(f"{_mes}-01")
EMPRESAS_EXEC = empresas_do_widget(dbutils.widgets.get("empresa"))
PASTA_ACCESS = dbutils.widgets.get("pasta_access").rstrip("/")

BASE_TABLE = f"{CATALOG}.{SCHEMA}.refined_cad_fechamento_base"
CUSTOS_TABLE = f"{CATALOG}.{SCHEMA}.refined_cad_fechamento_custos_reais"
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
    são comparadas como multiconjunto (no 4W a 15-02 tem linhas repetidas, ACH-01).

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


def diagnosticar_achados(entradas: dict, r: dict, empresa: str) -> list:
    """
    Mede o impacto de cada achado nos dados da empresa no mês, sem alterar a saída.

    Args:
        entradas: Saída de carregar_entradas_raw.
        r: Saída de executar_pipeline com regra_sufixo = "negocio".
        empresa: "0200" ou "0500".

    Returns:
        list[dict]: empresa, achado, métrica, valor.
    """
    out = []
    def add(achado, metrica, valor):
        out.append(dict(empresa=empresa, achado=achado, metrica=metrica, valor=str(valor)))

    s = r["q_15_02"]
    agg = s.agg(F.count(F.lit(1)).alias("linhas"), F.countDistinct(F.upper("material")).alias("materiais"),
                F.sum("calc_stk_total").alias("stk")).first()
    stk_dedup = s.dropDuplicates(["material"]).agg(F.sum("calc_stk_total")).first()[0] or 0.0
    add("ACH-01", "linhas geradas pelo JOIN / materiais distintos", f"{agg['linhas']:,} / {agg['materiais']:,}")
    add("ACH-01", "linhas na saída exportada", f"{r['saida_15_02'].count():,}"
        + (" (DISTINCT remove a repetição)" if EMPRESAS[empresa]["distinct_15_02"] else ""))
    add("ACH-01", "STK Total somado com repetição − sem repetição", round((agg["stk"] or 0.0) - stk_dedup, 2))

    add("ACH-02", "materiais com descrição HGPEC/CATALOG/SUPL/MANUAL* que não ficaram como 'Manual'",
        s.where("""calc_grupo IN ('Ferramenta', 'Componente', 'CPN / Acabado', '0') AND (
                   upper(descricao_curta_portugues) LIKE '%HGPEC%' OR upper(descricao_curta_portugues) LIKE '%CATALOG%'
                   OR upper(descricao_curta_portugues) LIKE '%SUPL%' OR upper(descricao_curta_portugues) LIKE 'MANUAL%')""")
         .select("material").distinct().count())

    q13_alt = (spark.sql(com_sufixo(sql_q11(empresa, True), empresa))
               .unionByName(spark.sql(com_sufixo(sql_q12(empresa, True), empresa))).distinct())
    q13_alt.createOrReplaceTempView(f"v_diag_q13_{empresa}")
    novos = (spark.sql(com_sufixo(sql_q14("v_diag_q13"), empresa)).select(F.upper("item_principal_cadeia").alias("k"))
             .subtract(r["cpn_acabado_tmp"].select(F.upper("item_principal_cadeia").alias("k"))))
    add("ACH-03", "linhas de lista técnica perdidas por Status Compra nulo", q13_alt.count() - r["q_13"].count())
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
    cad = entradas["cad_somado"].join(mats, F.upper("material") == F.col("k"), "left_semi")
    for col in ["cut_in_material", "cut_off_material", "cut_in_material_hub", "cut_off_material_hub"]:
        vazios = cad.where(f"{col} IS NULL OR {col} = ''").count()
        invalidos = cad.where(f"{col} <> '' AND {col} <> '00.00.0000' AND {dateserial_ddmmyyyy(col)} IS NULL").count()
        add("ACH-09", f"{col}: vazio / inválido (#Error no Access, Null aqui)", f"{vazios} / {invalidos}")

    add("ACH-10", "materiais do cadastro do centro com sufixo ' N' (não tratados na cadeia)",
        entradas["cad_centro"].where("upper(right(material, 2)) = ' N'").count())
    add("ACH-11", "linhas da 06 com Custo Unit nulo", r["q_06"].where("custo_unit IS NULL").count())
    add("ACH-12", "linhas da 15-02 com Grupo = '0'", s.where("calc_grupo = '0'").count())

    for chave, fonte in FONTES.items():
        if not fonte["numero"]:
            continue
        bruto = spark.table(f"{CATALOG}.{SCHEMA}.{fonte['tabela']}").filter(FILTRO_MES & (F.col("empresa") == empresa))
        cond = " OR ".join(f"({c} IS NOT NULL AND {c} <> '' AND try_cast({c} AS DOUBLE) IS NULL)" for c in fonte["numero"])
        add("ACH-15", f"{fonte['tabela']}: linhas com texto não numérico em coluna numérica (viram Null)",
            bruto.where(cond).count())

    for chave, coluna in [("demanda_geral", "item_principal_cadeia"), ("demanda_linha", "item_principal_cadeia"),
                          ("materiais_grupos_especiais", "material"), ("cad_somado", "material"),
                          ("cad_centro", "material")]:
        add("ACH-16", f"chaves repetidas em {chave}.{coluna}",
            entradas[chave].groupBy(F.upper(coluna)).count().where("count > 1").count())

    s12 = " + ".join(f"coalesce(n_{i:02d}, 0)" for i in range(1, 13))
    s24 = " + ".join(f"coalesce(n_{i:02d}, 0)" for i in range(13, 25))
    add("ACH-17", "itens com demanda média pela regra 24M (12M = 0 e 13–24M > 0)",
        entradas["demanda_geral"].where(f"({s12}) = 0 AND ({s24}) > 0").count())

    r_access = executar_pipeline(entradas, DATAS_EXECUCAO[empresa], empresa, "access")
    ipc = lambda res, nome: res["codigo_cabeca_tmp"].select("material", F.col("item_principal_cadeia").alias(nome))
    mudam = ipc(r_access, "ipc_access").join(ipc(r, "ipc_negocio"), "material") \
        .where(~F.col("ipc_access").eqNullSafe(F.col("ipc_negocio")))
    add("ACH-23", "materiais cujo item principal muda da regra do Access para a de negócio", mudam.count())
    add("ACH-23", "linhas da 15-02: regra do Access / regra de negócio",
        f"{r_access['saida_15_02'].count():,} / {r['saida_15_02'].count():,}")

    if empresa == "0200":
        add("ACH-21", "linhas MBEW com sufixo ' G'/' C' que a 05 não retira (resolvidas pela cadeia)",
            entradas["mbew"].where("upper(right(material, 2)) IN (' G', ' C')").count())
        add("ACH-22", "materiais com sufixo ' C'/' G' e grupo de compradores nulo (sufixo mantido)",
            entradas["cad_centro"].where("upper(right(material, 2)) IN (' C', ' G') AND grupo_de_compradores IS NULL").count())
    return out

# COMMAND ----------

# DBTITLE 1,Paridade com os arquivos dos Access
# ==============================================================================
# PARIDADE COM OS ARQUIVOS DOS ACCESS
# ==============================================================================
# Coloque em pasta_access os .xlsx gerados pelas macros para o mesmo mês, com os
# nomes originais (Base/Custos Reais 2W|4W yyyymmdd). A data do nome deve ser
# igual à data_execucao gravada pelo 2.1 para a empresa. A paridade exata exige
# o 2.1 rodado com regra_sufixo = access; com negocio, as diferenças ficam nos
# materiais com sufixo C/G/NP afetados pela regra (medidos no ACH-23 abaixo).
# ==============================================================================

DATAS_EXECUCAO = {}
for empresa in EMPRESAS_EXEC:
    for tabela, aba, layout, chaves in [
        (BASE_TABLE, "15-02", SAIDA_15_02, ["Material"]),
        (CUSTOS_TABLE, "06", SAIDA_06, ["Material", "ÁrAv", "Tp#aval#"]),
    ]:
        df_mes = spark.table(tabela).filter(FILTRO_MES & (F.col("empresa") == empresa))
        controle = df_mes.select("file", "data_execucao", "regra_sufixo").distinct().collect()
        if len(controle) != 1:
            raise ValueError(f"{tabela}: esperado 1 execução de {empresa} em {REFERENCE_DATE}, "
                             f"encontrado {[x.asDict() for x in controle]}")
        arquivo = controle[0]["file"]
        DATAS_EXECUCAO[empresa] = controle[0]["data_execucao"]
        if controle[0]["regra_sufixo"] != "access":
            print(f"Aviso {empresa}: snapshot gerado com regra_sufixo = {controle[0]['regra_sufixo']}; "
                  "para paridade exata, rode o 2.1 com regra_sufixo = access.")
        df_layout = df_mes.select(*[F.col(f"`{n}`") for n, _ in layout])
        rel = validar_paridade(df_layout, f"{PASTA_ACCESS}/{arquivo}.xlsx", aba, chaves)
        print(("IDÊNTICO  " if rel["identico"] else "DIFERENTE ") + f"{arquivo}.xlsx")
        print(json.dumps({k: v for k, v in rel.items() if k != "exemplos"}, ensure_ascii=False, indent=2, default=str))
        if rel["exemplos"]:
            display(spark.createDataFrame([{k: str(v) for k, v in e.items()} for e in rel["exemplos"]]))

# COMMAND ----------

# DBTITLE 1,Diagnóstico dos achados
# Recalcula as etapas intermediárias (as tabelas _tmp do Access não são persistidas)
diagnostico = []
for empresa in EMPRESAS_EXEC:
    entradas = carregar_entradas_raw(REFERENCE_DATE, empresa)
    resultado = executar_pipeline(entradas, DATAS_EXECUCAO[empresa], empresa, "negocio")
    diagnostico += diagnosticar_achados(entradas, resultado, empresa)
display(spark.createDataFrame(diagnostico))

# COMMAND ----------

# DBTITLE 1,Hipótese: cadastro do centro e SOMADO a partir de material_cadastrao
# ------------------------------------------------------------------------------
# HIPÓTESE A VALIDAR (não usada no 2.1)
# ------------------------------------------------------------------------------
# material_cadastrao é montada dos arquivos SAP CAD{centro}_{yyyy}.{MM}. Se os
# cadastros dos .mdb vierem desses mesmos arquivos, o 1.1 deixa de depender dos
# Access. Compara só os conjuntos de materiais.
# ------------------------------------------------------------------------------

cadastrao = spark.table("parts_hdbk_sandbox.pr_cadastrao.material_cadastrao")
print("reference_date em material_cadastrao:",
      [x[0] for x in cadastrao.select("reference_date").distinct().collect()])
CENTRO_PRINCIPAL = {"0500": "0503", "0200": "0203"}
for empresa in EMPRESAS_EXEC:
    entradas = carregar_entradas_raw(REFERENCE_DATE, empresa)
    for chave, filtro in [("cad_centro", F.col("centro") == CENTRO_PRINCIPAL[empresa]),
                          ("cad_somado", F.col("empresa") == empresa)]:
        a = entradas[chave].select(F.upper("material").alias("m")).distinct()
        b = cadastrao.filter(filtro).select(F.upper("material").alias("m")).distinct()
        print(f"{empresa} {FONTES[chave]['nome_access'][empresa]}: {a.count():,} materiais · "
              f"só no Access: {a.subtract(b).count():,} · só em material_cadastrao ({filtro}): {b.subtract(a).count():,}")
