# 02 — Cadastrão Fechamento 4W

Migração do Access `Cadastrao_Fechamento_4W - SandOP` (macro `01`, 16 consultas) para o
Databricks, com **saída idêntica**: mesmos arquivos, abas, colunas, ordem de colunas e valores.

Princípio: paridade antes de melhoria. Os achados da avaliação do Access estão **mapeados e não
corrigidos** (seção 6). Cada um está marcado no código como `⚠ ACH-xx`, e o
`99_validate_cad_fechamento_parity` mede o impacto deles nos dados do mês.

## 1. Ordem de execução

```text
1.1_ingest_raw_cad_fechamento_inputs     # mes_referencia
2.1_refined_cad_fechamento_4w            # mes_referencia, data_execucao
3.1_export_cad_fechamento_to_xlsx        # mes_referencia
99_validate_cad_fechamento_parity        # durante a migração (interativo)
4.1_move_cad_fechamento_files_to_archive # mes_referencia, modo_execucao
```

| Parâmetro | Uso |
| --- | --- |
| `mes_referencia` (`yyyy-MM`) | Mês do fechamento; chave dos snapshots (`reference_date`). Obrigatório. |
| `data_execucao` (`yyyy-MM-dd`) | Substitui o `Date()` do Access: ciclo de vida e data no nome do arquivo. Vazio = hoje. Para reproduzir uma rodada do Access, use a data do nome do arquivo gerado por ele. |

## 2. Objetos

| Tipo | Objeto | Conteúdo |
| --- | --- | --- |
| Volume | `pr_cad_fechamento.bases_fechamento_4w` (`current/`, `archive/<yyyy-MM>/`) | 9 arquivos de entrada do mês |
| Tabela | `pr_cad_fechamento.raw_*` (9) | Entradas em texto, snake_case, snapshot por `reference_date` |
| Tabela | `pr_cad_fechamento.refined_cad_fechamento_base_4w` | Consulta `15-02` (71 colunas do Access + `file`/`sheet` + técnicas) |
| Tabela | `pr_cad_fechamento.refined_cad_fechamento_custos_reais_4w` | Consulta `06` (15 colunas do Access + `file`/`sheet` + técnicas) |
| View | `_agents_databases.cad_fechamento_base_4w` | Base final sem `file`/`sheet` e sem auditoria |
| Volume | `_file_orchestrator/demand/02_cad_fechamento/out` | `Base Fechamento 4W yyyymmdd.xlsx` e `Custos Reais 4W yyyymmdd.xlsx` |

Antes da primeira execução: criar o schema `pr_cad_fechamento`, o volume `bases_fechamento_4w` e a
pasta `02_cad_fechamento/out` no volume do orquestrador.

## 3. Mapa de entradas

O Access não guarda o schema das tabelas vinculadas; o contrato (`FONTES`, no `99_utils`) lista as
colunas que as consultas usam. A ingestão falha se faltar alguma. Os nomes seguem a sanitização do
`00_cadastrao/1.1`, por isso CAD0503 e CAD0500_SOMADO têm o mesmo layout de `material_cadastrao`.

| Nome no Access | Arquivo em `current/` (prefixo) | Aba | Tabela raw | Colunas usadas |
| --- | --- | --- | --- | --- |
| `CAD0503` | `CAD0503*` (.xlsx/.csv/.parquet exportado do `CADASTRAO 4W.mdb`) | 1ª | `raw_cadastrao_cad0503` | material, item_principal_cadeia, grupo_de_compradores, fornecedor, status_compra, origem |
| `CAD0500_SOMADO` | `CAD0500_SOMADO*` (idem) | 1ª | `raw_cadastrao_cad0500_somado` | 23 texto + origem, prazo, 7 estoques, valor_do_estoque, preco_medio_1..9 |
| `MBEW` | `MBEW*` | `Sheet1` | `raw_sap_mbew` | material, arav, tp_aval, prc, clav + 7 numéricas |
| `Demanda Geral` | `Demanda Geral*` | `Total` | `raw_demanda_geral` | item_principal_cadeia, n_01..n_24 |
| `Demanda Linha` | `Demanda Linha*` | `Total` | `raw_demanda_linha` | item_principal_cadeia, n_01..n_06 |
| `Grupo de Compradores` | `Grupos de Compradores*` | `Planilha1` | `raw_grupo_compradores` | grupo_de_compradores |
| `Lista Tecnica Centro de Recebimento` | `Lista Tecnica 0503*` | `Sheet1` | `raw_lista_tecnica_0503` | material, componente |
| `Lista Tecnica Centro Produtivo` | `Lista Tecnica 0517*` | `Sheet1` | `raw_lista_tecnica_0517` | material, componente |
| `Materiais com Grupos Especiais` | `Materiais com Grupos Especiais*` | `Planilha1` | `raw_materiais_grupos_especiais` | material, grupo_especial |

Constantes fixas no SQL (também são entradas): grupos `051/052/054/059/060`, fornecedor
`0019900009`, status `c/d/e/h`, tipos `ZHAW/ZFER/ZRO1`, origens `1/3/5` (4 → 2), limite de preço
`0,03`, cortes do ciclo de vida `365/730/1095/3652` dias.

## 4. Consultas do Access → etapas

| Access | Tipo | Etapa (`executar_pipeline`) |
| --- | --- | --- |
| `00-01` … `00-06` | criar tabela / atualização | `cc_00_01` → `cc_00_02` → `cc_00_03` → `q_00_04` → `filhotes_de_cadeia` → `codigo_cabeca_tmp` |
| `05` → `06` → `07` → `08` | seleção / criar tabela | `q_05` → `q_06` → `q_07` → `custos_reais_tmp` |
| `11` ∪ `12` = `13` → `14` | seleção / união / criar tabela | `q_11`, `q_12`, `q_13` → `cpn_acabado_tmp` |
| `15-01` → `15-02` | seleção | `q_15_01` → `q_15_02` → `saida_15_02` |
| `06` (exportada) | seleção | `saida_06` |

## 5. Semântica Access → Spark

| Regra | Access (Jet/ACE) | Aqui |
| --- | --- | --- |
| S1 | Texto comparado sem diferenciar maiúsculas (`=`, `<>`, `In`, JOIN, GROUP BY) | `upper()` dos dois lados; GROUP BY por `upper()` devolvendo `min()` |
| S2 | `IIf` com condição Null segue o ramo falso | `CASE WHEN` (mesma lógica de três valores) |
| S3 | `Nz(x, 0)` | `coalesce(x, 0)` |
| S4 | `Trim/Left/Right/Mid/Len` | `trim/left/right/substr/length` |
| S5 | Divisão por zero vira Null (SetWarnings desligado) | `try_divide` |
| S6 | `DateSerial` "rola" mês e dia fora do intervalo | `date_add(add_months(make_date(a,1,1), m-1), d-1)` |
| S7 | `Date()` | `data_execucao` |
| S8 | Espaço no fim do texto conta na comparação | sem `rtrim` (premissa) |
| S9 | Célula numérica em coluna de texto aparece como `12345`; texto em coluna numérica vira Null | raw em texto como o Access mostra; `try_cast` no 2.1 |
| S10 | Ordem das linhas não garantida | export ordenado; validação ignora a ordem |

## 6. Registro de achados (mapeados, não corrigidos)

Classe: **Fato** = comprovado pelo SQL · **Provável** = depende dos dados (o 99 mede) ·
**Regra** = decisão de negócio para revisar · **Hipótese** = a confirmar.

| ID | Onde | Classe | Achado |
| --- | --- | --- | --- |
| ACH-01 | 15-02 | Fato | `INNER JOIN CodigoCabeca_tmp` usado como filtro "é cabeça": a cabeça repete uma vez por membro da cadeia; estoque e valor somam N vezes |
| ACH-02 | 15-02 `Grupo` | Fato | `In ("*HGPEC*", …)` compara texto literal; "Manual" só sai pelo prefixo `PUB` |
| ACH-03 | 11, 12 | Provável | `Status Compra <> "c" And …` descarta status nulo → menos "CPN / Acabado" |
| ACH-04 | 15-02 `Cutin Adotado` | Fato | Cutin HUB nulo com os dois modelos preenchidos → Null → "Falta cadastro"; 3º `IIf` inalcançável |
| ACH-05 | 00-06 | Provável | Sobe só 1 nível de cadeia (A→B→C→D fica parcial) |
| ACH-06 | 00-06 | Provável | Material repetido em Filhotes com cabeças diferentes: Access não determinístico; aqui `min()` |
| ACH-07 | 15-02, macro | Fato | `Date()` no ciclo de vida e no nome do arquivo; aqui `data_execucao` |
| ACH-08 | vínculos | Fato | Caminhos fixos no OneDrive pessoal e bases vivas: mês antigo não era reproduzível; aqui snapshot por `reference_date` |
| ACH-09 | 15-02 datas | Fato | Só `00.00.0000` é tratado; vazio ou inválido vira `#Error` no Access e Null aqui |
| ACH-10 | 05 × 00-03 | Provável | MBEW remove " N"/" G"/" C"; a cadeia só trata " C"/" G" |
| ACH-11 | 06, 08 | Fato | Divisão por zero no custo → Null |
| ACH-12 | 15-02 `Grupo` | Fato | Valor padrão `0` numa coluna de texto |
| ACH-13 | 15-02, 06, 14 | Fato | Código morto (ramo Origem 2 do TEMP2, 3º `IIf` do Cutin, `IIf` de 2 argumentos) e joins com CAD0503 que só filtram |
| ACH-14 | 06 | Fato | Usa `[MBEW]!campo` sem a MBEW no `FROM` |
| ACH-15 | vínculos Excel | Provável | O Access infere o tipo pelas primeiras linhas; códigos numéricos em coluna texto podem virar Null ou não casar |
| ACH-16 | 15-01, 15-02 | Provável | Chave repetida em Demanda Geral/Linha/Grupos Especiais/CAD0500 multiplica linhas (Demanda Geral: k²) |
| ACH-17 | 15-01 | Regra | 12M > 0 → ÷ 12; senão 24M ÷ 24 (dilui itens novos) |
| ACH-18 | 11, 12 | Regra | Grupos, fornecedor e status fixos no SQL |
| ACH-19 | macro | Fato | `SetWarnings` desligado: erros viram Null em silêncio |
| ACH-20 | 15-02 `TEMP1` | Hipótese | `Valor do Estoque` do CAD0500 ÷ soma de todos os tipos de estoque (escopos podem diferir) |

## 7. Validação da paridade

1. Rode a macro 01 do Access e o fluxo 1.1 → 2.1 com as mesmas bases e com `data_execucao` igual à
   data do nome do arquivo do Access.
2. Copie os dois `.xlsx` do Access para `bases_fechamento_4w/validacao_access/`.
3. Rode o `99_validate_cad_fechamento_parity`: ele compara linha a linha (multiconjunto) e lista as
   colunas divergentes com exemplos.

Diferenças esperadas e explicadas: células `#Error` do Access (aqui vazias, ACH-09/ACH-11) e o
resultado não determinístico do ACH-06.

## 8. Próximo passo em avaliação

CAD0503 e CAD0500_SOMADO hoje chegam como export manual do `CADASTRAO 4W.mdb`. Se forem os mesmos
arquivos SAP `CAD{centro}_{yyyy}.{MM}` que alimentam `pr_cadastrao.material_cadastrao`, o 1.1 pode
ler dessa tabela e o Access sai do fluxo. A última célula do 99 compara os conjuntos de materiais.
