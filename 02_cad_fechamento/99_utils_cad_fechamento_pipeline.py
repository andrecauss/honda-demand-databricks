# Databricks notebook source
# DBTITLE 1,Visão Geral
# MAGIC %md
# MAGIC # 99 — Utilitários do Cadastrão Fechamento 4W
# MAGIC
# MAGIC - **Propósito:** Contrato das entradas e pipeline de paridade com o Access `Cadastrao_Fechamento_4W` (consultas `00-01` a `15-02`).
# MAGIC - **Uso:** `%run ./99_utils_cad_fechamento_pipeline` a partir de `1.1`, `2.1` e `99_validate_cad_fechamento_parity`.
# MAGIC - **Funções disponíveis:** `sanitize_col_name`, `executar_pipeline`, `sql_q11`, `sql_q12`, `sql_q14`, `dateserial_ddmmyyyy`

# COMMAND ----------

# DBTITLE 1,Imports
import re
import unicodedata
from datetime import date
from typing import Dict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Contrato das entradas
# ==============================================================================
# CONTRATO DAS ENTRADAS
# ==============================================================================
# Uma entrada por tabela vinculada do Access. Os nomes de coluna seguem a mesma
# sanitização do notebook 00_cadastrao/1.1, o que deixa CAD0503 e
# CAD0500_SOMADO com o layout de pr_cadastrao.material_cadastrao.
#   prefixo_arquivo : início do nome do arquivo em current/ (sem diferenciar maiúsculas)
#   aba             : aba lida no .xlsx (a mesma do vínculo no Access)
#   texto / numero  : colunas usadas pelas consultas; numero recebe try_cast DOUBLE no 2.1
# ==============================================================================

CATALOG = "parts_hdbk_sandbox"
SCHEMA = "pr_cad_fechamento"

N24 = [f"n_{i:02d}" for i in range(1, 25)]
N06 = [f"n_{i:02d}" for i in range(1, 7)]

ESTOQUES = [
    "estoque_livre_no_centro", "estoque_disponivel_para_venda", "estoque_bloqueado",
    "estoque_em_transito", "estoque_em_poder_de_terceiros", "estoque_em_controle_qualidade",
    "estoque_devolucoes",
]
PRECOS_MEDIOS = [f"preco_medio_{i}" for i in range(1, 10)]

FONTES = {
    "CAD0503": dict(
        tabela="raw_cadastrao_cad0503", prefixo_arquivo="CAD0503", aba=None, dominio="materials",
        texto=["material", "item_principal_cadeia", "grupo_de_compradores", "fornecedor", "status_compra"],
        numero=["origem"],
    ),
    "CAD0500_SOMADO": dict(
        tabela="raw_cadastrao_cad0500_somado", prefixo_arquivo="CAD0500_SOMADO", aba=None, dominio="materials",
        texto=[
            "material", "numero_material_antigo", "cadeia", "descricao_curta_portugues", "status_compra",
            "status_material", "tipo_de_material", "modelo_comercial_principal", "modelo_comercial_principal_hub",
            "cut_in_material", "cut_off_material", "cut_in_material_hub", "cut_off_material_hub", "grp_mat_2",
            "segmento_principal", "pais_de_origem", "grupo_de_compradores", "fornecedor",
            "descricao_do_fornecedor", "status_venda_mi", "status_venda_me", "material_codigo_de_fabrica",
            "codigo_de_ncm",
        ],
        numero=["origem", "prazo_entrega_prevista_lead_time_firme", *ESTOQUES, "valor_do_estoque", *PRECOS_MEDIOS],
    ),
    "MBEW": dict(
        tabela="raw_sap_mbew", prefixo_arquivo="MBEW", aba="Sheet1", dominio="materials",
        texto=["material", "arav", "tp_aval", "prc", "clav"],
        numero=["estoque_total", "valor_total", "pmm", "prc_standard", "por", "val_preco_pmm", "esttotalperpre"],
    ),
    "Demanda Geral": dict(
        tabela="raw_demanda_geral", prefixo_arquivo="Demanda Geral", aba="Total", dominio="demand",
        texto=["item_principal_cadeia"], numero=N24,
    ),
    "Demanda Linha": dict(
        tabela="raw_demanda_linha", prefixo_arquivo="Demanda Linha", aba="Total", dominio="demand",
        texto=["item_principal_cadeia"], numero=N06,
    ),
    "Grupo de Compradores": dict(
        tabela="raw_grupo_compradores", prefixo_arquivo="Grupos de Compradores", aba="Planilha1", dominio="materials",
        texto=["grupo_de_compradores"], numero=[],
    ),
    "Lista Tecnica Centro de Recebimento": dict(
        tabela="raw_lista_tecnica_0503", prefixo_arquivo="Lista Tecnica 0503", aba="Sheet1", dominio="materials",
        texto=["material", "componente"], numero=[],
    ),
    "Lista Tecnica Centro Produtivo": dict(
        tabela="raw_lista_tecnica_0517", prefixo_arquivo="Lista Tecnica 0517", aba="Sheet1", dominio="materials",
        texto=["material", "componente"], numero=[],
    ),
    "Materiais com Grupos Especiais": dict(
        tabela="raw_materiais_grupos_especiais", prefixo_arquivo="Materiais com Grupos Especiais", aba="Planilha1",
        dominio="materials", texto=["material", "grupo_especial"], numero=[],
    ),
}

AUDIT_COLUMNS = ["reference_date", "_ingested_at", "_ingested_by", "_load_type", "_load_id",
                 "_source_file_name", "_source_file_path"]

# COMMAND ----------

# DBTITLE 1,Funções auxiliares
def sanitize_col_name(name) -> str:
    """
    Sanitiza o nome de coluna com a mesma regra do notebook 00_cadastrao/1.1.

    Args:
        name: Nome original do cabeçalho do arquivo.

    Returns:
        str: Nome sem acentos, em minúsculas e com `_` no lugar de caracteres inválidos.
    """
    if not name:
        return "col_unknown"
    ascii_name = unicodedata.normalize("NFKD", str(name)).encode("ASCII", "ignore").decode("ASCII")
    clean = re.sub(r"[^a-zA-Z0-9_]", "_", ascii_name)
    return re.sub(r"_+", "_", clean).strip("_").lower()


def carregar_entradas_raw(reference_date: date) -> Dict[str, DataFrame]:
    """
    Lê o snapshot raw de cada entrada e aplica a tipagem do contrato.

    As tabelas raw guardam texto (como o Access enxerga a célula); aqui as
    colunas de `numero` recebem try_cast DOUBLE. Texto que não é número vira
    Null, como acontece num vínculo Excel do Access em coluna numérica.

    Args:
        reference_date: Primeiro dia do mês de fechamento.

    Returns:
        Dict[str, DataFrame]: Uma entrada por nome Access (chaves de FONTES), sem colunas de auditoria.

    Raises:
        ValueError: Se alguma tabela raw não tiver linhas para a reference_date.
    """
    spark = SparkSession.getActiveSession()
    entradas, vazias = {}, []
    for nome, fonte in FONTES.items():
        df = (
            spark.table(f"{CATALOG}.{SCHEMA}.{fonte['tabela']}")
            .filter(F.col("reference_date") == F.lit(reference_date.isoformat()).cast("date"))
        )
        df = df.drop(*[c for c in AUDIT_COLUMNS if c in df.columns])
        df = df.withColumns({c: F.expr(f"try_cast({c} AS DOUBLE)") for c in fonte["numero"]})
        if not df.limit(1).collect():
            vazias.append(fonte["tabela"])
        entradas[nome] = df
    if vazias:
        raise ValueError(
            f"Sem dados para reference_date {reference_date.isoformat()} em: {vazias}. "
            "Execute o 1.1 para este mês antes do 2.1.")
    return entradas


def dateserial_ddmmyyyy(col: str) -> str:
    """
    Expressão SQL equivalente ao DateSerial(Right(s,4), Mid(s,4,2), Left(s,2)) do Access.

    O DateSerial "rola" mês e dia fora do intervalo (mês 13 vira janeiro do ano
    seguinte); a composição add_months/date_add reproduz esse comportamento.

    Args:
        col: Coluna texto no formato DD.MM.AAAA.

    Returns:
        str: Expressão Spark SQL do tipo DATE (Null quando o texto não é numérico).
    """
    ano = f"try_cast(right({col}, 4) AS INT)"
    mes = f"try_cast(substr({col}, 4, 2) AS INT)"
    dia = f"try_cast(left({col}, 2) AS INT)"
    return f"date_add(add_months(make_date({ano}, 1, 1), {mes} - 1), {dia} - 1)"


def _status_compra_ok(alias: str, status_nulo_passa: bool = False) -> str:
    """Condição de Status Compra das consultas 11 e 12 (status_nulo_passa só no diagnóstico ACH-03)."""
    col = f"upper({alias}.status_compra)"
    cond = f"{col} <> 'C' AND {col} <> 'D' AND {col} <> 'E' AND {col} <> 'H'"
    if status_nulo_passa:
        return f"({alias}.status_compra IS NULL OR ({cond}))"
    # ⚠ ACH-03: com Status Compra nulo a condição fica Null e a linha é descartada
    return cond


def sql_q11(status_nulo_passa: bool = False) -> str:
    """
    Consulta 11: componentes da lista técnica do centro produtivo (0517).

    Args:
        status_nulo_passa: Aceita Status Compra nulo (somente para o diagnóstico ACH-03).

    Returns:
        str: SQL sobre as views v_cad0503 e v_lt_0517.
    """
    status = _status_compra_ok("b", status_nulo_passa)
    fornecedor = "(upper(b.fornecedor) = '0019900009' OR b.fornecedor IS NULL)"
    # ⚠ ACH-18: grupos, fornecedor e status fixos no SQL, como no Access
    return f"""
        SELECT b.origem, b.grupo_de_compradores, b.fornecedor, l.material, l.componente, b.status_compra
        FROM v_cad0503 b
        INNER JOIN v_lt_0517 l ON upper(b.material) = upper(l.material)
        WHERE ((b.origem = 1 OR b.origem = 5)
               AND upper(b.grupo_de_compradores) IN ('051', '052', '054', '060')
               AND {fornecedor} AND {status})
           OR ((b.origem = 3)
               AND upper(b.grupo_de_compradores) IN ('054', '059')
               AND {fornecedor} AND {status})
    """


def sql_q12(status_nulo_passa: bool = False) -> str:
    """
    Consulta 12: componentes da lista técnica do centro de recebimento (0503).

    Args:
        status_nulo_passa: Aceita Status Compra nulo (somente para o diagnóstico ACH-03).

    Returns:
        str: SQL sobre as views v_cad0503 e v_lt_0503.
    """
    status = _status_compra_ok("b", status_nulo_passa)
    return f"""
        SELECT b.origem, b.grupo_de_compradores, b.fornecedor, l.material, l.componente, b.status_compra
        FROM v_cad0503 b
        INNER JOIN v_lt_0503 l ON upper(b.material) = upper(l.material)
        WHERE (b.origem = 1 OR b.origem = 5)
          AND upper(b.grupo_de_compradores) = '060'
          AND upper(b.fornecedor) <> '0019900009' AND b.fornecedor IS NOT NULL
          AND {status}
    """


def sql_q14(view_q13: str) -> str:
    """
    Consulta 14: itens principais de cadeia que aparecem como componente (CPNAcabado_tmp).

    Args:
        view_q13: View com a união das consultas 11 e 12.

    Returns:
        str: SQL agrupado por item principal de cadeia.
    """
    # ⚠ ACH-13: o join com CAD0503 só filtra (exige o componente no cadastro)
    return f"""
        SELECT min(c.item_principal_cadeia) AS item_principal_cadeia
        FROM {view_q13} t
        INNER JOIN v_cad0503 b ON upper(t.componente) = upper(b.material)
        INNER JOIN v_codigo_cabeca_tmp c ON upper(t.componente) = upper(c.material)
        WHERE t.componente IS NOT NULL
        GROUP BY upper(c.item_principal_cadeia)
    """

# COMMAND ----------

# DBTITLE 1,Layout das saídas (nomes e ordem do Access)
# ==============================================================================
# LAYOUT DAS SAÍDAS
# ==============================================================================
# Nome e ordem das colunas exatamente como as consultas 06 e 15-02 do Access
# (conferidos contra a MSysQueries do .accdb). Formato: (nome Access, expressão).
# ==============================================================================

SAIDA_06 = [
    ("Material", "material"), ("Item Principal Cadeia", "item_principal_cadeia"), ("ÁrAv", "arav"),
    ("Tp#aval#", "tp_aval"), ("Valor STK", "valor_stk"), ("Custo Unit", "custo_unit"),
    ("Estoque total", "estoque_total"), ("Valor total", "valor_total"), ("Prç", "prc"), ("PMM", "pmm"),
    ("Prç#standard", "prc_standard"), ("por", "por"), ("ClAv#", "clav"),
    ("Val#/preço PMM", "val_preco_pmm"), ("EstTotalPerPre#", "esttotalperpre"),
]

SAIDA_15_02 = (
    [("Material", "material"), ("Grupo", "calc_grupo"), ("Material similar", "numero_material_antigo"),
     ("Cadeia", "cadeia"), ("Descrição Curta Português", "descricao_curta_portugues"),
     ("Status Compra", "status_compra"), ("Tipo de Material", "tipo_de_material"),
     ("Modelo Comercial (Principal)", "modelo_comercial_principal"),
     ("Cutin", "calc_cutin"), ("Cutoff", "calc_cutoff"),
     ("Modelo Comercial (Principal) HUB", "modelo_comercial_principal_hub"),
     ("Cutin HUB", "calc_cutin_hub"), ("Cutoff HUB", "calc_cutoff_hub"),
     ("Modelo Adotado", "calc_modelo_adotado"), ("Cutin Adotado", "calc_cutin_adotado"),
     ("Cutoff Adotado", "calc_cutoff_adotado"), ("Ciclo de Vida", "calc_ciclo_de_vida"),
     ("Origem", "origem"), ("Origem final", "calc_origem_final"),
     ("Grp Mat 2", "grp_mat_2"), ("Segmento Principal", "segmento_principal"),
     ("País de Origem", "pais_de_origem"), ("Grupo de Compradores", "grupo_de_compradores"),
     ("Fornecedor", "fornecedor"), ("Descrição do Fornecedor", "descricao_do_fornecedor"),
     ("Status Material", "status_material"), ("Status Venda MI", "status_venda_mi"),
     ("Status Venda ME", "status_venda_me"), ("Material (Código de Fábrica)", "material_codigo_de_fabrica"),
     ("Código de NCM", "codigo_de_ncm"), ("LI", "''"),
     ("Prazo Entrega Prevista (Lead Time Firme)", "prazo_entrega_prevista_lead_time_firme"),
     ("Estoque Livre no Centro", "estoque_livre_no_centro"),
     ("Estoque Disponível para Venda", "estoque_disponivel_para_venda"),
     ("Estoque Bloqueado", "estoque_bloqueado"), ("Estoque em Trânsito", "estoque_em_transito"),
     ("Estoque em Poder de Terceiros", "estoque_em_poder_de_terceiros"),
     ("Estoque em Controle Qualidade", "estoque_em_controle_qualidade"),
     ("Estoque Devoluções", "estoque_devolucoes"), ("STK Total", "calc_stk_total")]
    + [(f"N-{i:02d}", f"x_dg_n_{i:02d}") for i in range(24, 0, -1)]
    + [("Dem Med 12M ou 24M", "x_dem_med"), ("Custo Unit FINAL", "calc_custo_unit_final"),
       ("Valor do Estoque", "calc_valor_do_estoque"), ("Custo Unit TEMP1", "calc_custo_unit_temp1"),
       ("Custo Unit TEMP2", "calc_custo_unit_temp2"), ("Dem Linha 6M", "x_dem_linha_6m"),
       ("Custo Dem Média", "calc_custo_dem_media")]
)

# COMMAND ----------

# DBTITLE 1,Pipeline de paridade (00-01 a 15-02)
def executar_pipeline(entradas: Dict[str, DataFrame], data_execucao: date) -> Dict[str, DataFrame]:
    """
    Reproduz as consultas 00-01 a 15-02 da macro 01 do Access.

    Semântica replicada do Access (premissas validadas no 99_validate):
      - texto comparado sem diferenciar maiúsculas (=, <>, In, JOIN, GROUP BY);
        GROUP BY usa upper() e devolve min() do valor original;
      - IIf com condição Null segue o ramo falso (CASE WHEN tem a mesma lógica);
      - divisão por zero vira Null (Access com SetWarnings desligado);
      - Date() é substituído por data_execucao.

    Args:
        entradas: DataFrames tipados por nome Access (chaves de FONTES), em snake_case.
        data_execucao: Data que substitui o Date() do Access (ciclo de vida e nome do arquivo).

    Returns:
        Dict[str, DataFrame]: Etapas intermediárias (snake_case) e as saídas
        `saida_15_02` e `saida_06` com nomes e ordem de colunas do Access.

    Side Effects:
        Cria temp views v_* na sessão Spark.
    """
    spark = SparkSession.getActiveSession()
    views = {
        "CAD0503": "v_cad0503", "CAD0500_SOMADO": "v_cad0500", "MBEW": "v_mbew",
        "Demanda Geral": "v_demanda_geral", "Demanda Linha": "v_demanda_linha",
        "Grupo de Compradores": "v_grupo_compradores", "Lista Tecnica Centro de Recebimento": "v_lt_0503",
        "Lista Tecnica Centro Produtivo": "v_lt_0517", "Materiais com Grupos Especiais": "v_mge",
    }
    for nome, view in views.items():
        entradas[nome].createOrReplaceTempView(view)

    r: Dict[str, DataFrame] = {}

    def etapa(nome: str, sql: str) -> DataFrame:
        df = spark.sql(sql)
        df.createOrReplaceTempView(f"v_{nome}")
        r[nome] = df
        return df

    # --------------------------------------------------------------------------
    # 00-01 a 00-06 — CodigoCabeca_tmp (item principal de cadeia por material)
    # --------------------------------------------------------------------------
    etapa("cc_00_01", "SELECT material, item_principal_cadeia FROM v_cad0503")

    # 00-02: vazio ou "sim" significa que o material é o próprio item principal
    etapa("cc_00_02", """
        SELECT material,
               CASE WHEN item_principal_cadeia IS NULL OR upper(item_principal_cadeia) = 'SIM'
                    THEN material ELSE item_principal_cadeia END AS item_principal_cadeia
        FROM v_cc_00_01
    """)

    # 00-03: código com sufixo " C"/" G" aponta para o código base
    # ⚠ ACH-10: o sufixo " N" não é tratado aqui (a MBEW, na 05, trata)
    etapa("cc_00_03", """
        SELECT material,
               CASE WHEN upper(right(material, 2)) IN (' C', ' G')
                    THEN trim(left(material, length(material) - 1))
                    ELSE item_principal_cadeia END AS item_principal_cadeia
        FROM v_cc_00_02
    """)

    etapa("q_00_04", """
        SELECT min(item_principal_cadeia) AS item_principal_cadeia
        FROM v_cc_00_03 GROUP BY upper(item_principal_cadeia)
    """)

    # 00-05 (Filhotes de Cadeia): é item principal de alguém, mas aponta para outro
    etapa("filhotes_de_cadeia", """
        SELECT c.material, c.item_principal_cadeia
        FROM v_cc_00_03 c
        INNER JOIN v_q_00_04 q ON upper(c.material) = upper(q.item_principal_cadeia)
        WHERE upper(c.material) <> upper(c.item_principal_cadeia)
    """)

    # 00-06: sobe UM nível de cadeia
    # ⚠ ACH-05: cadeias com mais níveis ficam parciais
    # ⚠ ACH-06: com mais de uma correspondência o Access não é determinístico; aqui min()
    etapa("codigo_cabeca_tmp", """
        WITH f AS (
            SELECT upper(material) AS k, min(item_principal_cadeia) AS ipc_novo
            FROM v_filhotes_de_cadeia GROUP BY upper(material)
        )
        SELECT c.material,
               CASE WHEN f.k IS NOT NULL THEN f.ipc_novo ELSE c.item_principal_cadeia END AS item_principal_cadeia
        FROM v_cc_00_03 c LEFT JOIN f ON upper(c.item_principal_cadeia) = f.k
    """)

    # --------------------------------------------------------------------------
    # 05 a 08 — custo real ponderado por item principal (CustosReais_tmp)
    # --------------------------------------------------------------------------
    etapa("q_05", """
        SELECT CASE WHEN upper(right(material, 2)) IN (' N', ' G', ' C')
                    THEN trim(left(material, length(material) - 1))
                    ELSE material END AS material_ajustado,
               material, arav, tp_aval, estoque_total, valor_total, prc, pmm,
               prc_standard, por, clav, val_preco_pmm, esttotalperpre
        FROM v_mbew
    """)

    # Preço V (média móvel) usa o valor total; os demais usam o valor ao PMM
    # ⚠ ACH-14: no Access a 06 lê [MBEW]! sem a MBEW no FROM (mesmos valores da 05)
    # ⚠ ACH-11: estoque zero → custo Null   ⚠ ACH-13: join com CAD0503 só filtra
    etapa("q_06", """
        SELECT a.material, c.item_principal_cadeia, a.arav, a.tp_aval,
               CASE WHEN upper(a.prc) = 'V' THEN a.valor_total ELSE a.val_preco_pmm END AS valor_stk,
               CASE WHEN upper(a.prc) = 'V' THEN try_divide(a.valor_total, a.estoque_total)
                    ELSE try_divide(a.val_preco_pmm, a.estoque_total) END AS custo_unit,
               a.estoque_total, a.valor_total, a.prc, a.pmm, a.prc_standard, a.por, a.clav,
               a.val_preco_pmm, a.esttotalperpre
        FROM v_q_05 a
        INNER JOIN v_cad0503 b ON upper(a.material_ajustado) = upper(b.material)
        INNER JOIN v_codigo_cabeca_tmp c ON upper(a.material_ajustado) = upper(c.material)
    """)

    etapa("q_07", """
        SELECT min(item_principal_cadeia) AS item_principal_cadeia,
               sum(valor_stk) AS soma_valor_stk, sum(estoque_total) AS soma_estoque_total
        FROM v_q_06 GROUP BY upper(item_principal_cadeia)
    """)

    etapa("custos_reais_tmp", """
        SELECT item_principal_cadeia, soma_valor_stk AS valor_stk, soma_estoque_total AS qtde_stk,
               try_divide(soma_valor_stk, soma_estoque_total) AS custo_unit
        FROM v_q_07
    """)

    # --------------------------------------------------------------------------
    # 11 a 14 — itens que são componentes nas listas técnicas (CPNAcabado_tmp)
    # --------------------------------------------------------------------------
    etapa("q_11", sql_q11())
    etapa("q_12", sql_q12())
    etapa("q_13", "SELECT * FROM v_q_11 UNION SELECT * FROM v_q_12")
    etapa("cpn_acabado_tmp", sql_q14("v_q_13"))

    # --------------------------------------------------------------------------
    # 15-01 — demanda média: 12M se houver venda no último ano, senão 24M
    # ⚠ ACH-17: regra de negócio a revisar (dilui itens novos)
    # --------------------------------------------------------------------------
    s12 = " + ".join(f"coalesce(n_{i:02d}, 0)" for i in range(1, 13))
    s24 = " + ".join(f"coalesce(n_{i:02d}, 0)" for i in range(1, 25))
    etapa("q_15_01", f"""
        SELECT item_principal_cadeia,
               CASE WHEN ({s12}) > 0 THEN ({s12}) / 12 ELSE ({s24}) / 24 END AS dem_med_12m_ou_24m
        FROM v_demanda_geral
    """)

    # --------------------------------------------------------------------------
    # 15-02 — base final (exportada como Base Fechamento 4W)
    # --------------------------------------------------------------------------
    dg_cols = ",\n               ".join(f"dg.n_{i:02d} AS x_dg_n_{i:02d}" for i in range(1, 25))
    dem_linha_6m = " + ".join(f"coalesce(dl.n_{i:02d}, 0)" for i in range(6, 0, -1))
    # ⚠ ACH-01: o INNER JOIN com CodigoCabeca_tmp repete a linha uma vez por membro da cadeia
    # ⚠ ACH-16: chave repetida em Demanda Geral multiplica k² (entra direto e via 15-01)
    df_j = spark.sql(f"""
        SELECT s.*,
               m.material AS x_mge_material, m.grupo_especial AS x_mge_grupo_especial,
               cr.custo_unit AS x_cr_custo_unit,
               cpn.item_principal_cadeia AS x_cpn_item_principal_cadeia,
               q1501.dem_med_12m_ou_24m AS x_dem_med,
               {dg_cols},
               ({dem_linha_6m}) AS x_dem_linha_6m
        FROM v_cad0500 s
        LEFT JOIN v_demanda_geral dg       ON upper(s.material) = upper(dg.item_principal_cadeia)
        LEFT JOIN v_mge m                  ON upper(s.material) = upper(m.material)
        LEFT JOIN v_custos_reais_tmp cr    ON upper(s.material) = upper(cr.item_principal_cadeia)
        LEFT JOIN v_cpn_acabado_tmp cpn    ON upper(s.material) = upper(cpn.item_principal_cadeia)
        LEFT JOIN v_q_15_01 q1501          ON upper(s.material) = upper(q1501.item_principal_cadeia)
        LEFT JOIN v_demanda_linha dl       ON upper(s.material) = upper(dl.item_principal_cadeia)
        INNER JOIN v_codigo_cabeca_tmp cc  ON upper(cc.item_principal_cadeia) = upper(s.material)
        WHERE upper(s.tipo_de_material) IN ('ZHAW', 'ZFER', 'ZRO1')
          AND (CASE WHEN s.origem = 4 THEN 2 ELSE s.origem END) IN (1, 3, 5)
          AND upper(s.grupo_de_compradores) IN (SELECT upper(grupo_de_compradores) FROM v_grupo_compradores)
    """)

    dref = f"DATE'{data_execucao.isoformat()}'"
    datas = {
        "calc_cutin": "cut_in_material", "calc_cutoff": "cut_off_material",
        "calc_cutin_hub": "cut_in_material_hub", "calc_cutoff_hub": "cut_off_material_hub",
    }
    stk_total = " + ".join(f"coalesce({c}, 0)" for c in [
        "estoque_livre_no_centro", "estoque_bloqueado", "estoque_em_transito",
        "estoque_em_poder_de_terceiros", "estoque_em_controle_qualidade", "estoque_devolucoes"])

    # Cada withColumns depende só de colunas criadas nos blocos anteriores
    df_calc = (
        df_j
        .withColumns({
            # Ordem de prioridade da classificação de grupo (primeiro critério atendido vence)
            # ⚠ ACH-02: In com curinga compara texto literal  ⚠ ACH-12: padrão '0'
            "calc_grupo": F.expr("""
                CASE WHEN x_mge_material IS NOT NULL THEN x_mge_grupo_especial
                     WHEN upper(grp_mat_2) = 'AC' THEN 'Acessório'
                     WHEN upper(status_material) = 'X' OR upper(status_compra) = 'X' THEN 'Recall'
                     WHEN upper(left(modelo_comercial_principal, 3)) = 'PUB'
                          OR upper(descricao_curta_portugues) IN ('*HGPEC*', '*CATALOG*', '*SUPL*', 'MANUAL*') THEN 'Manual'
                     WHEN upper(left(modelo_comercial_principal, 3)) = 'FER' OR left(material, 2) = '07' THEN 'Ferramenta'
                     WHEN upper(left(material, 1)) = 'Y' OR upper(tipo_de_material) = 'ZRO1' THEN 'Componente'
                     WHEN x_cpn_item_principal_cadeia IS NOT NULL THEN 'CPN / Acabado'
                     ELSE '0' END"""),
            # ⚠ ACH-09: só "00.00.0000" é tratado; vazio ou inválido vira Null (no Access, #Error)
            **{alvo: F.expr(f"CASE WHEN {orig} = '00.00.0000' THEN NULL ELSE {dateserial_ddmmyyyy(orig)} END")
               for alvo, orig in datas.items()},
            "calc_modelo_adotado": F.expr(
                "CASE WHEN modelo_comercial_principal IS NULL THEN modelo_comercial_principal_hub "
                "ELSE modelo_comercial_principal END"),
            "calc_origem_final": F.expr("CASE WHEN origem = 4 THEN 2 ELSE origem END"),
            "calc_stk_total": F.expr(stk_total),
        })
        .withColumns({
            # Cut-in adotado = o mais antigo entre modelo e HUB
            # ⚠ ACH-04: Cutin HUB nulo com os dois modelos preenchidos → Null; 3º ramo inalcançável
            "calc_cutin_adotado": F.expr("""
                CASE WHEN modelo_comercial_principal_hub IS NULL THEN calc_cutin
                     WHEN modelo_comercial_principal IS NULL THEN calc_cutin_hub
                     WHEN modelo_comercial_principal IS NULL OR modelo_comercial_principal_hub IS NULL THEN NULL
                     WHEN calc_cutin <= calc_cutin_hub THEN calc_cutin
                     ELSE calc_cutin_hub END"""),
            # Cut-off adotado = o mais recente; Null em um dos lados significa "ainda ativo"
            "calc_cutoff_adotado": F.expr("""
                CASE WHEN modelo_comercial_principal_hub IS NULL THEN calc_cutoff
                     WHEN modelo_comercial_principal IS NULL THEN calc_cutoff_hub
                     WHEN calc_cutoff IS NULL OR calc_cutoff_hub IS NULL THEN NULL
                     WHEN calc_cutoff >= calc_cutoff_hub THEN calc_cutoff
                     ELSE calc_cutoff_hub END"""),
            # ⚠ ACH-20 (hipótese): valor do CAD0500 ÷ soma de todos os tipos de estoque
            "calc_custo_unit_temp1": F.expr("""
                CASE WHEN valor_do_estoque = 0 OR calc_stk_total = 0 THEN CAST(0 AS DOUBLE)
                     ELSE try_divide(valor_do_estoque, calc_stk_total) END"""),
        })
        .withColumns({
            # I = lançamento (< 12 meses), A = ativo, D = descontinuado por faixa de anos
            # ⚠ ACH-07: Date() do Access → data_execucao
            "calc_ciclo_de_vida": F.expr(f"""
                CASE WHEN calc_cutin_adotado IS NULL THEN 'Falta cadastro'
                     WHEN calc_cutoff_adotado IS NULL OR calc_cutoff_adotado > {dref} THEN
                          CASE WHEN calc_cutin_adotado >= date_sub({dref}, 365) THEN 'I'
                               WHEN calc_cutin_adotado >= date_sub({dref}, 730) THEN 'I >= 12'
                               ELSE 'A' END
                     ELSE CASE WHEN calc_cutoff_adotado >= date_sub({dref}, 1095) THEN 'D <= 3'
                               WHEN calc_cutoff_adotado >= date_sub({dref}, 3652) THEN 'D <=10'
                               ELSE 'D' END
                END"""),
            # Preço médio por origem, ignorando valores ≤ 0,03 (resíduo de cadastro)
            # ⚠ ACH-13: ramo Origem 2 inalcançável (o filtro aceita 1/3/5); último IIf com 2 argumentos → Null
            "calc_custo_unit_temp2": F.expr("""
                CASE WHEN calc_custo_unit_temp1 > 0 THEN calc_custo_unit_temp1
                     WHEN calc_origem_final = 1 OR calc_origem_final = 5 THEN
                          CASE WHEN preco_medio_4 > 0.03 THEN preco_medio_4
                               WHEN preco_medio_1 > 0.03 THEN preco_medio_1
                               WHEN preco_medio_2 > 0.03 THEN preco_medio_2
                               ELSE preco_medio_3 END
                     WHEN calc_origem_final = 2 THEN
                          CASE WHEN preco_medio_5 > 0.03 THEN preco_medio_5
                               WHEN preco_medio_4 > 0.03 THEN preco_medio_4
                               WHEN preco_medio_6 > 0.03 THEN preco_medio_6
                               ELSE preco_medio_1 END
                     WHEN calc_origem_final = 3 THEN
                          CASE WHEN preco_medio_6 > 0.03 THEN preco_medio_6
                               WHEN preco_medio_4 > 0.03 THEN preco_medio_4
                               WHEN preco_medio_1 > 0.03 THEN preco_medio_1
                               ELSE preco_medio_2 END
                     ELSE NULL END"""),
        })
        .withColumns({
            # Custo final: custo real da MBEW > TEMP2 > primeiro preço médio > 0,03
            "calc_custo_unit_final": F.expr("""
                CASE WHEN x_cr_custo_unit > 0 THEN x_cr_custo_unit
                     WHEN calc_custo_unit_temp2 > 0.03 THEN calc_custo_unit_temp2
                     WHEN preco_medio_1 > 0.03 THEN preco_medio_1
                     WHEN preco_medio_2 > 0.03 THEN preco_medio_2
                     WHEN preco_medio_3 > 0.03 THEN preco_medio_3
                     WHEN preco_medio_4 > 0.03 THEN preco_medio_4
                     WHEN preco_medio_5 > 0.03 THEN preco_medio_5
                     WHEN preco_medio_6 > 0.03 THEN preco_medio_6
                     WHEN preco_medio_7 > 0.03 THEN preco_medio_7
                     WHEN preco_medio_8 > 0.03 THEN preco_medio_8
                     ELSE preco_medio_9 END"""),
        })
        .withColumns({
            "calc_valor_do_estoque": F.expr("calc_custo_unit_final * calc_stk_total"),
            "calc_custo_dem_media": F.expr("coalesce(x_dem_med, 0) * coalesce(calc_custo_unit_final, 0)"),
        })
    )
    r["q_15_02"] = df_calc
    r["saida_15_02"] = df_calc.select(*[F.expr(e).alias(n) for n, e in SAIDA_15_02])
    r["saida_06"] = r["q_06"].select(*[F.col(e).alias(n) for n, e in SAIDA_06])
    return r
