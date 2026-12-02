# 02 — Cadastrão Fechamento (2W e 4W)

Migração dos Access `Cadastrao_Fechamento_2W - SandOP` (empresa `0200`) e
`Cadastrao_Fechamento_4W - SandOP` (empresa `0500`) para o Databricks, com **saída idêntica**:
mesmos arquivos, abas, colunas, ordem de colunas e valores.

Os dois Access têm as mesmas 16 consultas e o mesmo layout de saída; as diferenças são constantes e
três regras (seção 4), concentradas em `EMPRESAS` no `99_utils_cad_fechamento_pipeline`. Um único
pipeline atende as duas empresas.

Princípio: paridade antes de melhoria. Os achados da avaliação estão **mapeados e não corrigidos**
(seção 8), com uma exceção decidida pelo Demand Planning: a regra de sufixos da cadeia (seção 5). Cada um está marcado no código como `⚠ ACH-xx`, e o `99_validate_cad_fechamento_parity`
mede o impacto deles nos dados do mês, por empresa.

## 1. Ordem de execução

```text
1.1_ingest_raw_cad_fechamento_inputs     # mes_referencia, empresa
2.1_refined_cad_fechamento               # mes_referencia, empresa, data_execucao, regra_sufixo (tabelas + .xlsx)
99_validate_cad_fechamento_parity        # durante a migração (interativo)
3.1_move_cad_fechamento_files_to_archive # mes_referencia, empresa, modo_execucao
```

| Parâmetro | Uso |
| --- | --- |
| `mes_referencia` (`yyyy-MM`) | Mês do fechamento; chave dos snapshots (`reference_date`). Obrigatório. |
| `empresa` (`ambas`, `0200`, `0500`) | Empresas processadas na execução. Cada uma substitui só o próprio snapshot. |
| `regra_sufixo` (`negocio`, `access`) | Regra de sufixo da cadeia (seção 5). `negocio` é o padrão; `access` reproduz os Access para provar a paridade. |
| `data_execucao` (`yyyy-MM-dd`) | Substitui o `Date()` do Access: ciclo de vida e data no nome do arquivo. Vazio = hoje. Para reproduzir uma rodada do Access, use a data do nome do arquivo gerado por ele; se 2W e 4W rodaram em dias diferentes, execute uma empresa por vez. |

## 2. Objetos

| Tipo | Objeto | Conteúdo |
| --- | --- | --- |
| Volume | `pr_cad_fechamento.bases_fechamento` (`current/<empresa>/`, `archive/<yyyy-MM>/<empresa>/`) | 9 arquivos de entrada por empresa |
| Tabela | `pr_cad_fechamento.raw_*` (9) | Entradas em texto, snake_case, snapshot por `empresa` + `reference_date` |
| Tabela | `pr_cad_fechamento.refined_cad_fechamento_base` | Consulta `15-02` (71 colunas do Access + `file`/`sheet`/`empresa` + técnicas) |
| Tabela | `pr_cad_fechamento.refined_cad_fechamento_custos_reais` | Consulta `06` (15 colunas do Access + `file`/`sheet`/`empresa` + técnicas) |
| View | `_agents_databases.cad_fechamento_base` | Base final sem `file`/`sheet` e sem auditoria |
| Volume | `_file_orchestrator/demand/02_cad_fechamento/out` | `Base Fechamento 2W|4W yyyymmdd.xlsx` e `Custos Reais 2W|4W yyyymmdd.xlsx`, gerados no fim do 2.1 a partir das tabelas refined |

Tabela única com coluna `empresa` (como `material_cadastrao`), em vez de tabelas `_hda`/`_hab`: cada
empresa é um snapshot independente substituído por `replaceWhere`, e metadados e view não duplicam.

Antes da primeira execução: criar o schema `pr_cad_fechamento`, o volume `bases_fechamento` com
`current/0200/` e `current/0500/`, e a pasta `02_cad_fechamento/out` no volume do orquestrador.

## 3. Mapa de entradas

O Access não guarda o schema das tabelas vinculadas; o contrato (`FONTES`, no `99_utils`) lista as
colunas que as consultas usam. A ingestão falha se faltar alguma. Os nomes seguem a sanitização do
`00_cadastrao/1.1`, por isso os cadastros têm o mesmo layout de `material_cadastrao`.

| Chave | Nome no Access 4W / 2W | Arquivo em `current/<empresa>/` (prefixo) 4W / 2W | Aba | Tabela raw |
| --- | --- | --- | --- | --- |
| `cad_centro` | `CAD0503` / `CAD0203` | `CAD0503*` / `CAD0203*` (export do `CADASTRAO 4W/2W.mdb`) | 1ª | `raw_cadastrao_centro` |
| `cad_somado` | `CAD0500_SOMADO` / `CAD0200_SOMADO` | `CAD0500_SOMADO*` / `CAD0200_SOMADO*` (idem) | 1ª | `raw_cadastrao_somado` |
| `mbew` | `MBEW` | `MBEW*` | `Sheet1` | `raw_sap_mbew` |
| `demanda_geral` | `Demanda Geral` | `Demanda Geral*` | `Total` | `raw_demanda_geral` |
| `demanda_linha` | `Demanda Linha` | `Demanda Linha*` | `Total` | `raw_demanda_linha` |
| `grupo_compradores` | `Grupo de Compradores` | `Grupos de Compradores*` | `Planilha1` | `raw_grupo_compradores` |
| `lista_tecnica_recebimento` | `Lista Tecnica Centro de Recebimento` | `Lista Tecnica 0503*` / `Lista Tecnica 0203*` | `Sheet1` | `raw_lista_tecnica_recebimento` |
| `lista_tecnica_produtivo` | `Lista Tecnica Centro Produtivo` | `Lista Tecnica 0517*` / `Lista Tecnica 0217*` | `Sheet1` | `raw_lista_tecnica_produtivo` |
| `materiais_grupos_especiais` | `Materiais com Grupos Especiais` | `Materiais com Grupos Especiais*` | `Planilha1` | `raw_materiais_grupos_especiais` |

O módulo VBA `remap_files` do Access 2W (executado pela `autoexec`) só refaz os vínculos com as
pastas ao abrir o arquivo; no Databricks esse papel é do volume e não há equivalente no pipeline.

## 4. Diferenças entre 2W e 4W

| Consulta | 4W (0500) | 2W (0200) |
| --- | --- | --- |
| `00-01` | Material, Item Principal Cadeia | + Grupo de Compradores (usado na 00-03) |
| `00-03` | Sufixo `" C"`/`" G"` → código base | Idem, **exceto grupo 040** (processo especial); grupo nulo também mantém o sufixo (ACH-22) |
| `05` | Retira `" N"`, `" G"`, `" C"` da MBEW | Só `" N"`: os literais de G e C têm dois espaços e nunca casam (ACH-21) |
| `11` | Origem 1/5 + grupos 051/052/054/060; origem 3 + grupos 054/059; fornecedor `0019900009` | Origem 1 + grupos 040/043; origem 3 + grupo 047; fornecedor `0019900008` |
| `12` | Origem 1/5 + grupo 060; fornecedor ≠ `0019900009` | Origem 1 + grupos 042/043; fornecedor ≠ `0019900008` |
| `15-02` filtro | Origem final 1, 3, 5 | Origem final 1, 2, 3 |
| `15-02` TEMP2 | 1º ramo: origem 1 ou 5 | 1º ramo: origem 1 |
| `15-02` saída | Sem `DISTINCT` (linhas repetidas, ACH-01) | `SELECT DISTINCT` |
| Cadastros | `CAD0503`, `CAD0500_SOMADO` | `CAD0203`, `CAD0200_SOMADO` |
| Listas técnicas | 0503 (recebimento), 0517 (produtivo) | 0203 (recebimento), 0217 (produtivo) |
| Arquivos | `Base Fechamento 4W`, `Custos Reais 4W` | `Base Fechamento 2W`, `Custos Reais 2W` |

Iguais nos dois: `00-02`, `00-04`, `00-05`, `00-06`, `07`, `08`, `13`, `15-01`, todas as colunas
calculadas da `15-02` e o layout das saídas `06` e `15-02`.

## 5. Regra de sufixo da cadeia (consulta 00-03)

O Demand Planning definiu a regra de unificação para demanda histórica e forecast, que vale também
para o fechamento e é a mesma do `00_cadastrao/1.4` (`material_cadeia`):

| Sufixo | Grupo de compradores | 2W (0200) | 4W (0500) |
| --- | --- | --- | --- |
| `" C"` | — | Unificar no item sem sufixo | Unificar no item sem sufixo |
| `" G"` | = 040 | Manter no original | Unificar no item sem sufixo |
| `" G"` | ≠ 040 (inclui nulo) | Unificar no item sem sufixo | Unificar no item sem sufixo |
| `" NP"` | — | Unificar no item sem sufixo | Unificar no item sem sufixo |

Os Access divergem dela (ACH-22, ACH-23): o 2W mantém `" C"` com grupo 040 e sufixo com grupo nulo, e
nenhum dos dois trata `" NP"`. O 2.1 usa a regra de negócio por padrão (`regra_sufixo = negocio`) e
grava a regra usada na coluna `regra_sufixo`. Para provar a paridade do port, rode com `access`.

O sufixo `" N"` (sem embalagem) segue tratado só na MBEW (consulta 05), como nos Access.

## 6. Consultas do Access → etapas

| Access | Tipo | Etapa (`executar_pipeline`) |
| --- | --- | --- |
| `00-01` … `00-06` | criar tabela / atualização | `cc_00_01` → `cc_00_02` → `cc_00_03` → `q_00_04` → `filhotes_de_cadeia` → `codigo_cabeca_tmp` |
| `05` → `06` → `07` → `08` | seleção / criar tabela | `q_05` → `q_06` → `q_07` → `custos_reais_tmp` |
| `11` ∪ `12` = `13` → `14` | seleção / união / criar tabela | `q_11`, `q_12`, `q_13` → `cpn_acabado_tmp` |
| `15-01` → `15-02` | seleção | `q_15_01` → `q_15_02` → `saida_15_02` |
| `06` (exportada) | seleção | `saida_06` |

## 7. Semântica Access → Spark

| Regra | Access (Jet/ACE) | Aqui |
| --- | --- | --- |
| S1 | Texto comparado sem diferenciar maiúsculas (`=`, `<>`, `In`, JOIN, GROUP BY, DISTINCT) | `upper()` dos dois lados; GROUP BY por `upper()` devolvendo `min()`; DISTINCT exato (linhas repetidas pelo JOIN são idênticas) |
| S2 | `IIf` com condição Null segue o ramo falso | `CASE WHEN` (mesma lógica de três valores) |
| S3 | `Nz(x, 0)` | `coalesce(x, 0)` |
| S4 | `Trim/Left/Right/Mid/Len` | `trim/left/right/substr/length` |
| S5 | Divisão por zero vira Null (SetWarnings desligado) | `try_divide` |
| S6 | `DateSerial` "rola" mês e dia fora do intervalo | `date_add(add_months(make_date(a,1,1), m-1), d-1)` |
| S7 | `Date()` | `data_execucao` |
| S8 | Espaço no fim do texto conta na comparação | sem `rtrim` (premissa) |
| S9 | Célula numérica em coluna de texto aparece como `12345`; texto em coluna numérica vira Null | raw em texto como o Access mostra; `try_cast` no 2.1 |
| S10 | Ordem das linhas não garantida | export ordenado; validação ignora a ordem |

## 8. Registro de achados (mapeados, não corrigidos)

Classe: **Fato** = comprovado pelo SQL · **Provável** = depende dos dados (o 99 mede) ·
**Regra** = decisão de negócio para revisar · **Hipótese** = a confirmar.
Medições com dados reais vêm das tabelas temporárias que ficaram gravadas no Access 2W (nov/2026).

| ID | Onde | Empresa | Classe | Achado |
| --- | --- | --- | --- | --- |
| ACH-01 | 15-02 | 4W | Fato | `INNER JOIN CodigoCabeca_tmp` usado como filtro "é cabeça": a cabeça repete uma vez por membro da cadeia; estoque e valor somam N vezes. No 2W o `DISTINCT` elimina a repetição — com os dados do 2W, seriam 23.664 linhas extras, o que indica volume parecido no 4W |
| ACH-02 | 15-02 `Grupo` | 2W, 4W | Fato | `In ("*HGPEC*", …)` compara texto literal; "Manual" só sai pelo prefixo `PUB` |
| ACH-03 | 11, 12 | 2W, 4W | Provável | `Status Compra <> "c" And …` descarta status nulo → menos "CPN / Acabado" |
| ACH-04 | 15-02 `Cutin Adotado` | 2W, 4W | Fato | Cutin HUB nulo com os dois modelos preenchidos → Null → "Falta cadastro"; 3º `IIf` inalcançável |
| ACH-05 | 00-06 | 2W, 4W | Provável | Sobe só 1 nível de cadeia. No 2W (nov/2026): 0 casos pendentes |
| ACH-06 | 00-06 | 2W, 4W | Provável | Material repetido em Filhotes com cabeças diferentes: Access não determinístico; aqui `min()`. No 2W (nov/2026): 0 casos |
| ACH-07 | 15-02, macro | 2W, 4W | Fato | `Date()` no ciclo de vida e no nome do arquivo; aqui `data_execucao` |
| ACH-08 | vínculos | 2W, 4W | Fato | Bases vivas: mês antigo não era reproduzível (o 2W ganhou revínculo relativo por VBA, mas segue lendo a base atual); aqui snapshot por `empresa` + `reference_date` |
| ACH-09 | 15-02 datas | 2W, 4W | Fato | Só `00.00.0000` é tratado; vazio ou inválido vira `#Error` no Access e Null aqui |
| ACH-10 | 05 × 00-03 | 4W | Provável | MBEW remove " N"/" G"/" C"; a cadeia só trata " C"/" G" |
| ACH-11 | 06, 08 | 2W, 4W | Fato | Divisão por zero no custo → Null. No 2W (nov/2026): 0 casos na CustosReais_tmp |
| ACH-12 | 15-02 `Grupo` | 2W, 4W | Fato | Valor padrão `0` numa coluna de texto |
| ACH-13 | 15-02, 06, 14 | 2W, 4W | Fato | Código morto (4W: ramo Origem 2 do TEMP2; ambos: 3º `IIf` do Cutin, `IIf` de 2 argumentos) e joins com o cadastro do centro que só filtram |
| ACH-14 | 06 | 2W, 4W | Fato | Usa `[MBEW]!campo` sem a MBEW no `FROM` |
| ACH-15 | vínculos Excel | 2W, 4W | Provável | O Access infere o tipo pelas primeiras linhas; códigos numéricos em coluna texto podem virar Null ou não casar |
| ACH-16 | 15-01, 15-02 | 2W, 4W | Provável | Chave repetida em Demanda Geral/Linha/Grupos Especiais/SOMADO multiplica linhas (Demanda Geral: k²); no 2W o `DISTINCT` absorve repetições idênticas |
| ACH-17 | 15-01 | 2W, 4W | Regra | 12M > 0 → ÷ 12; senão 24M ÷ 24 (dilui itens novos) |
| ACH-18 | 11, 12 | 2W, 4W | Regra | Grupos, fornecedor e status fixos no SQL |
| ACH-19 | macro | 2W, 4W | Fato | `SetWarnings` desligado: erros viram Null em silêncio |
| ACH-20 | 15-02 `TEMP1` | 2W, 4W | Hipótese | `Valor do Estoque` do SOMADO ÷ soma de todos os tipos de estoque (escopos podem diferir) |
| ACH-21 | 05 | 2W | Fato | Literais `"  G"`/`"  C"` com dois espaços nunca casam com `Right(…,2)`: só " N" sai da MBEW. Efeito provavelmente intencional: o sufixo é resolvido pela cadeia (00-03), respeitando o grupo 040 |
| ACH-22 | 00-03 | 2W | Fato | Grupo de compradores nulo mantém o sufixo C/G (`Null <> "040"` não é verdadeiro). No 2W (nov/2026): 2 materiais. **Corrigido na regra de negócio** (seção 5); mantido com `regra_sufixo = access` |
| ACH-23 | 00-03 | 2W, 4W | Fato | Regra de sufixo dos Access diverge da regra de negócio: o 2W mantém `" C"` com grupo 040 e nenhum dos dois trata `" NP"`. **Corrigido na regra de negócio** (seção 5); o 99 mede quantos materiais mudam de item principal |

## 9. Validação da paridade

1. Rode a macro de cada Access e o fluxo 1.1 → 2.1 com as mesmas bases, com `data_execucao` igual à
   data do nome do arquivo gerado pelo Access e com `regra_sufixo = access`.
2. Copie os `.xlsx` dos Access para `bases_fechamento/validacao_access/`.
3. Rode o `99_validate_cad_fechamento_parity`: ele compara linha a linha (multiconjunto) e lista as
   colunas divergentes com exemplos, por empresa.

Diferenças esperadas e explicadas: células `#Error` do Access (aqui vazias, ACH-09/ACH-11) e o
resultado não determinístico do ACH-06. Depois da validação, rode o 2.1 de novo com
`regra_sufixo = negocio`, que é a regra de produção.

## 10. Próximo passo em avaliação

Os cadastros do centro e SOMADO hoje chegam como export manual dos `CADASTRAO 2W/4W.mdb`. Se forem os
mesmos arquivos SAP `CAD{centro}_{yyyy}.{MM}` que alimentam `pr_cadastrao.material_cadastrao`, o 1.1
pode ler dessa tabela e os Access saem do fluxo. A última célula do 99 compara os conjuntos de
materiais por empresa.
