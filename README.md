# Honda Demand Analytics — Databricks

Pipeline de dados para ingestão, enriquecimento, apuração e exportação da
demanda e do forecast de peças da Honda no Azure Databricks.

- **Área responsável:** Demand Planning — Honda Parts Division
- **Plataforma:** Azure Databricks
- **Armazenamento:** Delta Lake e Unity Catalog
- **Catálogo atual:** `parts_hdbk_sandbox`

## Objetivo

O projeto consolida ordens de venda do SAP com cadastros de materiais e
clientes para produzir bases históricas de demanda destinadas ao planejamento,
e compara essa demanda com o forecast enriquecido.

O fluxo cobre:

- ingestão incremental de ordens de venda;
- tratamento, snapshot de estoque e histórico SCD2 do cadastro de materiais;
- arquivamento controlado dos arquivos do cadastrão;
- enriquecimento com cadeia de substituição e dados de clientes;
- tabela DE-PARA de supersessão (material original → código acabado);
- apuração da demanda por segmento, mercado e centro de distribuição;
- ingestão versionada e dinamização do forecast enriquecido;
- forecast N-1, acuracidade e exportação do forecast por lag;
- views de consumo para agentes de IA;
- exportação para CSV, Excel e ZIP.

## Arquitetura

As camadas lógicas seguem o fluxo Raw → Trusted → Refined. Os nomes físicos dos
schemas são preservados conforme a estrutura existente do workspace.

```mermaid
flowchart TD
    A["Arquivos SAP"] --> B["Raw: ordens de venda"]
    A --> C["Trusted: materiais e clientes"]
    A --> F["Raw: forecast enriquecido"]
    C --> S["DE-PARA de supersessão"]
    B --> D["Refined: apuração da demanda"]
    C --> D
    F --> G["Refined: forecast dinamizado"]
    C --> G
    D --> H["Forecast N-1, acuracidade e lag"]
    G --> H
    D --> E["Excel, CSV, ZIP e base analítica"]
    H --> E
```

### Principais objetos

| Camada lógica | Schema ou objeto | Conteúdo |
| --- | --- | --- |
| Raw | `dt_sales_orders.raw_sales_order` | Ordens de venda do SAP |
| Raw | `pr_cadastrao.raw_material_cadastrao` | Cadastro atual de materiais |
| Trusted | `pr_cadastrao.trusted_material_inventory_history` | Snapshots mensais de estoque |
| Trusted | `pr_cadastrao.trusted_material_spec_changes` | Histórico SCD2 dos campos técnicos por empresa e material |
| Trusted | `pr_cadastrao.trusted_material_cadeia` | Item principal da cadeia de materiais |
| Trusted | `pr_cadastrao.trusted_material_de_para` | DE-PARA material original → item principal de cadeia acabado |
| Trusted | `dm_customers.trusted_knvv_sap` | Atributos comerciais dos clientes |
| Trusted | `dm_customers.trusted_kna1_sap` | Dados gerais dos clientes |
| Raw | `pr_forecast.raw_forecast_enriched` | Forecast enriquecido dos Excel, versionado (`version`, `is_current`) |
| Refined | `pr_forecast.refined_forecast_enriched` | Forecast dinamizado por lag (0–11), com item principal da cadeia |
| Refined | `pr_demand.refined_demand_*` | Visões consolidadas de demanda, incluindo `refined_demand_linha_abc_hda` |
| Public | `_public_databases.vw_demand_analytical_base` | Base analítica por item da ordem |
| Public | `_public_databases.vw_*` | Views sem colunas de auditoria para agentes de IA (`vw_material_cadastrao`, `vw_material_inventory_history`, `vw_material_spec_changes`, `vw_forecast_enriched`, `vw_demand_analytical_base`) |
| Suporte | `_utils.dim_calendario` | Calendário com feriados nacionais e ano fiscal KI |

O inventário completo do catálogo, com dicionário de colunas, está em
[`catalog_parts_hdbk_sandbox.md`](catalog_parts_hdbk_sandbox.md).

## Estrutura do repositório

```text
Honda_Demand_Databricks/
├── 00_cadastrao/                  # Cadastro de materiais, estoque, SCD2 e cadeia
├── 01_demand/                     # Ordens de venda, clientes, apuração e exportação
│   ├── _OLD/                      # Exportadores Excel anteriores (legado)
│   ├── migrations/                # Migrações únicas de schema
│   └── notebook_architecture_standards.md
├── 02_cad-fechamento/             # Planejado, sem implementação
├── 03_baseline/                   # Planejado, sem implementação
├── 04_forecast/                   # Forecast enriquecido, N-1, acuracidade e lag
├── 05_supersession/               # DE-PARA de supersessão
│   └── README.md                  # Especificação do algoritmo DE-PARA
├── skills/
│   └── arquiteto-de-dados/        # Instruções de arquitetura do projeto
├── 99_utils_calendar_management   # Manutenção de _utils.dim_calendario
├── 99_utils_volume_file_ops       # Funções de movimentação de arquivos em volumes
├── catalog_parts_hdbk_sandbox.md  # Inventário do catálogo
└── README.md
```

Na raiz também ficam artefatos de análise ad hoc (dashboards `Demanda + Forecast`
e `refined_forecast_enriched`, consultas como `Ajuste de Demanda por Centro` e
`qry_Estoque_Bloqueado_1stDay`, e o notebook `Exportar Base Testes Abnormal`),
que não fazem parte do fluxo recorrente.

Os domínios `02_cad-fechamento` e `03_baseline` fazem parte da evolução
planejada, mas ainda não possuem implementação.

## Notebooks

### `00_cadastrao` — Materiais

| Notebook | Função | Saída principal |
| --- | --- | --- |
| `1.1_ingest_raw_material_cadastrao` | Sanitiza e consolida o cadastrão SAP de `sap_cadastraorefinado/current`; grava `reference_date` (1º dia do mês do nome do arquivo) | `raw_material_cadastrao` + `vw_material_cadastrao` |
| `1.2_ingest_refined_material_stock_snapshot` | Registra o snapshot mensal de estoque e preço, com substituição atômica por centro | `trusted_material_inventory_history` + `vw_material_inventory_history` |
| `1.3_ingest_refined_material_historical` | Mantém o SCD Type 2 dos campos técnicos, incluindo `lead_time` | `trusted_material_spec_changes` + `vw_material_spec_changes` |
| `1.4_ingest_refined_material_cadeia` | Define o item principal da cadeia | `trusted_material_cadeia` |
| `1.5_move_material_files_to_history` | Move os arquivos de `current/` para `history/` somente se 1.1 a 1.4 gravaram após a carga do 1.1 | Arquivos em `history/` |

### `01_demand` — Ordens de venda, clientes e demanda

| Notebook | Função | Modo |
| --- | --- | --- |
| `1.0_receive_and_move_files` | Direciona arquivos recebidos conforme o prefixo (`MAPPING`) | Sob demanda |
| `1.1_ingest_raw_sales_order` | Mantém `raw_sales_order` via Auto Loader e MERGE | Incremental |
| `2.1_ingest_customer_knvv_sap` | Consolida atributos comerciais de clientes | Completa |
| `2.2_ingest_customer_kna1_sap` | Consolida dados gerais de clientes | Completa |
| `3.1_refined_demanda_fechamento` | Produz as tabelas `refined_demand_*` | Completa, mensal |
| `99_demand_analytical_base_views` | Cria a view `_public_databases.vw_demand_analytical_base` | Opcional |
| `4.1_export_demand_to_csv` | Exporta tabelas para CSV | Alternativo |
| `4.2_export_demand_to_xlsx` | Gera workbooks Excel com múltiplas abas | Recomendado |
| `7.1_zip_exported_demand_files` | Compacta os arquivos em `historical_demand_YYYY-MM-DD.zip` | Opcional |
| `99_ingest_raw_sales_order_historical` | Inicializa a RAW a partir do histórico Parquet | Bootstrap excepcional |
| `99_nb_sales_order_support_functions` | Remove manualmente um período para reprocessamento | Manutenção ad hoc |
| `migrations/001_migrate_inventory_price_float_to_decimal` | Converte o preço de estoque de `FLOAT` para `DECIMAL(18,2)` | Migração única |
| `_OLD/6.2_export_demand_to_xlsx*` | Exportadores Excel anteriores | Legado |

### `04_forecast` — Forecast

| Notebook | Função | Saída principal |
| --- | --- | --- |
| `1.0_ingest_forecast_enriched_raw` | Ingere os Excel de `pr_forecast/forecast_enriched/current` com versionamento: chave nova entra com `version = 0`; valores alterados geram `version + 1` e `is_current = true`; linhas idênticas são ignoradas | `raw_forecast_enriched` |
| `1.1_transform_forecast_unpivot` | Dinamiza `n+0`…`n+35` em linhas, limita a 12 meses (lag 0–11), remove Enrich com quantidade 0, lê só `is_current = true` e faz MERGE incremental por `_load_id` | `refined_forecast_enriched` |
| `2.1_previous_forecast` | Forecast N-1 do último ciclo (ou `forecast_cycle` informado), 35 meses (`n+1`..`n+35`), por segmento, canal e item principal; 6 XLSX e 2 ZIPs (HDA/HAB) | Arquivos em `01_apuracao_demanda/out` |
| `3.1_forecast_accuracy` | Compara o forecast de três meses com a demanda realizada | Base comparativa |
| `3.1_forecast_accuracy_v2` | Calcula métricas de acuracidade do forecast frente à demanda realizada | Análise de acuracidade |
| `4.1_export_forecast_lag_to_xlsx` | Exporta o forecast dos últimos `N_MESES` meses-alvo usando, por item, o lag do lead time firme, com a demanda fechada TTL dos mesmos meses | Um XLSX (HDA + HAB) em `01_apuracao_demanda/out` |

Regra do lag no 4.1: `origem = 2` → `prazo_tratado = 120` (prioridade); nos
demais, `prazo_tratado` é o lead time SAP arredondado ao múltiplo de 30 mais
próximo (0 vira 30); itens sem cadastro ou prazo usam 30; `Lag = prazo_tratado / 30`.

### `05_supersession` — DE-PARA

| Notebook | Função | Saída principal |
| --- | --- | --- |
| `5.1_material_de_para_supersession` | Relaciona cada material ao código acabado em item principal de cadeia, usando a lista técnica 1:1 (`dm_materials/sap/bom_production_center`) e o tratamento dos sufixos ` C`, ` G`, ` N` e ` NP` | `trusted_material_de_para` |

A especificação do algoritmo está em
[`05_supersession/README.md`](05_supersession/README.md).

### Utilitários

| Notebook | Função |
| --- | --- |
| `99_utils_calendar_management` | Cria e mantém `_utils.dim_calendario` com feriados nacionais |
| `99_utils_volume_file_ops` | Funções `move_volume_files`, `list_volume_files` e `validate_directory_empty`, usadas via `%run` |

## Ordem de execução

### Primeira implantação

Execute uma única vez para criar a tabela histórica de ordens de venda:

```text
99_ingest_raw_sales_order_historical
```

Depois utilize o fluxo recorrente.

### Migração do preço de estoque

Em ambientes nos quais `trusted_material_inventory_history` já existe com o preço em
`FLOAT` ou `DOUBLE`, execute uma única vez, antes da nova versão do notebook
`00_cadastrao/1.2`:

```text
migrations/001_migrate_inventory_price_float_to_decimal
```

A migração bloqueia valores incompatíveis com duas casas decimais, reescreve a
tabela como `DECIMAL(18,2)` e restaura a versão Delta anterior se a validação
final falhar. Durante essa execução, não pode haver escrita concorrente na tabela.

### Fluxo recorrente

```text
# Cadastro de materiais (mensal)
00_cadastrao/1.1_ingest_raw_material_cadastrao
00_cadastrao/1.2_ingest_refined_material_stock_snapshot
00_cadastrao/1.3_ingest_refined_material_historical   # Executar após 1.2
00_cadastrao/1.4_ingest_refined_material_cadeia
00_cadastrao/1.5_move_material_files_to_history       # Por último; bloqueia se 1.1–1.4 falharem
05_supersession/5.1_material_de_para_supersession     # Quando houver nova lista técnica

# Demanda
01_demand/1.0_receive_and_move_files                  # Quando houver arquivos no orquestrador
01_demand/1.1_ingest_raw_sales_order                  # Ordens de venda incrementais
01_demand/2.1_ingest_customer_knvv_sap
01_demand/2.2_ingest_customer_kna1_sap
01_demand/3.1_refined_demanda_fechamento              # Após 00_cadastrao/1.4
01_demand/99_demand_analytical_base_views             # Opcional
01_demand/4.2_export_demand_to_xlsx                   # Exportação recomendada
01_demand/7.1_zip_exported_demand_files               # Opcional

# Forecast (a cada novo ciclo)
04_forecast/1.0_ingest_forecast_enriched_raw
04_forecast/1.1_transform_forecast_unpivot            # Após 00_cadastrao/1.4
04_forecast/2.1_previous_forecast                     # Sob demanda
04_forecast/3.1_forecast_accuracy_v2                  # Sob demanda
04_forecast/4.1_export_forecast_lag_to_xlsx           # Após 01_demand/3.1
```

Em um job automatizado, as dependências devem impedir a execução das etapas de
processamento quando uma carga anterior falhar.

## Configurações principais

As configurações estão declaradas como variáveis Python nos próprios notebooks.

```python
JANELA_MESES = 60            # 01_demand/3.1
JANELA_MESES_ZPUG_CLI = 12   # 01_demand/3.1
N_MESES = 6                  # 04_forecast/4.1
```

No `04_forecast/2.1`, o parâmetro `forecast_cycle` (`YYYY-MM-DD`) vazio usa o
ciclo mais recente de `raw_forecast_enriched`.

| Código | Significado |
| --- | --- |
| Organização `0200` | HDA — 2W |
| Organização `0500` | HAB — 4W |
| Canal `01` | Mercado interno |
| Canal `02` | Mercado externo |

### Centros de distribuição

| Segmento | Centros |
| --- | --- |
| HDA — 2W | `0203`, `0209`, `0232` |
| HAB — 4W | `0503`, `0505` |
| Consolidado | `TTL` |

## Visões de demanda

| Visão | Definição resumida |
| --- | --- |
| Fechada | Quantidade agrupada pelo item principal da cadeia |
| Fechada sem ZESP | Demanda fechada excluindo pedidos `ZESP` |
| Aberta | Quantidade preservada no material original |
| Linha | Contagem de linhas pelo item principal da cadeia |
| MI | Demanda do canal de mercado interno |
| ME | Demanda do canal de mercado externo |
| ME sem ZESP | Mercado externo excluindo pedidos `ZESP` |
| ZPUG | Pedidos urgentes de garantia |
| ZPUG por cliente | Pedidos ZPUG detalhados pelo emissor da ordem |
| Linha ABC | Curva ABC da demanda de linha (HDA) |
| Distribuição | Demanda por centro e canal de vendas |

## Padrão dos notebooks

Cada notebook começa com uma célula Markdown curta contendo:

- propósito;
- entradas;
- saídas;
- chave ou granularidade;
- modo ou frequência da carga.

O cabeçalho é estático: não importa módulos, não imprime documentação e não
interfere na execução. Regras detalhadas permanecem próximas ao código que as
implementa.

Consulte o documento
[`01_demand/notebook_architecture_standards.md`](01_demand/notebook_architecture_standards.md)
para o padrão completo e o checklist.

## Uso de recursos

Para reduzir consumo e esforço operacional:

- evite `display()` em jobs automáticos;
- não repita `count()` sobre o mesmo DataFrame sem necessidade;
- limite operações que coletam dados no driver, como `toPandas()`;
- prefira logs curtos de início, resultado e falha;
- instale dependências antes de criar estado no notebook;
- mantenha parâmetros operacionais agrupados;
- use `01_demand/4.2_export_demand_to_xlsx` para o fluxo atual.

## Pré-requisitos

- workspace Azure Databricks com Unity Catalog;
- acesso ao catálogo `parts_hdbk_sandbox`;
- leitura nos schemas de origem;
- criação e modificação nas tabelas de destino;
- acesso aos volumes usados pelas ingestões e exportações.

## Manutenção

O Git é a fonte oficial do histórico de alterações. O README descreve o estado
atual do pipeline e não mantém um changelog duplicado.

- **Responsável:** André Causs — Demand Planning
- **Uso:** Interno — Honda Parts Division
