# File Orchestrator

Databricks App para gerenciar os arquivos dos processos de planejamento. O usuário escolhe um **processo**, e o app já sabe a pasta de entrada (upload) ou de saída (download) no Unity Catalog. Ninguém digita caminho.

| Aba | Status | O que faz |
| --- | --- | --- |
| Upload | ✅ | Seleciona o processo, arrasta os arquivos, valida formato/tamanho/nome, envia para a pasta de entrada e registra o tracking |
| Processamento | 🔜 | Disparar e acompanhar o job do processo (próxima versão) |
| Download | ✅ | Seleciona o processo e baixa os arquivos da pasta de saída |

![Upload](docs/upload.png)
![Download](docs/download.png)

## Arquitetura

```
Navegador (HTML/CSS/JS, sem build e sem CDN)
   │  fetch / XHR (progresso de upload)
   ▼
FastAPI (server/app.py)  ── identidade do usuário: header X-Forwarded-Email
   ├── config/processes.yaml   catálogo de processos (versionado no git)
   ├── storage.py              Files API → /Volumes/...   (streaming nos dois sentidos)
   └── tracking.py             Statement Execution API → tabela Delta file_events
```

Por que FastAPI e não Streamlit: download sob demanda em streaming (o `st.download_button` carrega o arquivo na memória antes do clique), progresso real por arquivo no upload e controle total do visual.

## Tracking

Cada evento vira uma linha em `parts_hdbk_sandbox._file_orchestrator.file_events` (append-only):

- `UPLOAD` com status `SUCCESS`, `FAILED` ou `REJECTED` (formato, tamanho, nome)
- `DOWNLOAD` com status `SUCCESS`
- usuário, tamanho, `sha256` do conteúdo, se substituiu arquivo existente e mensagem de erro

Conflito de nome (arquivo já existe) **não** gera evento: é uma pergunta ao usuário, que escolhe *Substituir*. Se o tracking falhar, o upload não é desfeito; o app avisa na linha do arquivo e registra o erro no log.

## Configurar um processo

Edite `config/processes.yaml`:

```yaml
- id: forecast_enriquecido          # estável: vai para o tracking
  name: Forecast enriquecido
  area: Demand Planning
  description: Planilhas de forecast enriquecido do ciclo.
  upload:
    path: /Volumes/parts_hdbk_sandbox/pr_forecast/forecast_enriched/current
    extensions: [.xlsx]
    filename_prefixes: []           # opcional: ex. [kna1, KNA1]
  download:                         # opcional
    path: /Volumes/.../out
```

Os caminhos do YAML atual foram inferidos dos notebooks do repositório: **valide cada um com o dono do processo** antes de liberar o app.

## Deploy no Databricks

1. Crie a tabela de tracking: `sql/001_create_file_events.sql`.
2. Crie o app (Compute → Apps → Custom) apontando para esta pasta.
3. Em **Resources**, adicione um **SQL warehouse** com a chave `sql-warehouse` e permissão *Can use* (o `app.yaml` lê o ID dele em `DATABRICKS_WAREHOUSE_ID`).
4. Dê ao service principal do app os grants do final do SQL: `USE CATALOG`/`USE SCHEMA`, `SELECT, MODIFY` na tabela e `READ VOLUME, WRITE VOLUME` em cada volume usado no YAML.
5. Deploy. Usuários precisam de *Can use* no app.

Variáveis (`app.yaml`): `FO_TRACKING_TABLE`, `FO_ENV_LABEL`, `FO_MAX_UPLOAD_MB`, `FO_PROCESSES_FILE`.

> **Identidade:** as gravações nos volumes são feitas pelo service principal do app; o usuário real fica registrado no tracking. Para o Unity Catalog aplicar a permissão de cada usuário, o próximo passo é a autorização *on-behalf-of-user* dos Databricks Apps.

## Rodar localmente

```bash
pip install -r requirements.txt
FO_MODE=local FO_LOCAL_DIR=./.local-data python main.py   # http://localhost:8000
python -m pytest -q tests
```

No modo local, `/Volumes/...` é espelhado em `FO_LOCAL_DIR` e o tracking vai para um SQLite.
