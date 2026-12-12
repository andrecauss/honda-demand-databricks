-- Tabela de tracking do File Orchestrator (append-only: uma linha por evento).
-- Rodar uma vez num SQL Warehouse ou notebook com permissão no schema.

CREATE TABLE IF NOT EXISTS parts_hdbk_sandbox._file_orchestrator.file_events (
  event_id     STRING    NOT NULL COMMENT 'UUID do evento',
  event_ts     TIMESTAMP NOT NULL COMMENT 'Momento do evento (UTC)',
  event_type   STRING    NOT NULL COMMENT 'UPLOAD | DOWNLOAD',
  status       STRING    NOT NULL COMMENT 'SUCCESS | FAILED | REJECTED',
  process_id   STRING    NOT NULL COMMENT 'id do processo em config/processes.yaml',
  file_name    STRING             COMMENT 'Nome do arquivo',
  file_path    STRING             COMMENT 'Caminho completo no volume',
  size_bytes   BIGINT             COMMENT 'Tamanho em bytes',
  sha256       STRING             COMMENT 'Hash do conteúdo (upload): detecta reenvio do mesmo arquivo',
  overwritten  BOOLEAN            COMMENT 'true quando o upload substituiu um arquivo existente',
  user_email   STRING             COMMENT 'Usuário autenticado no app (X-Forwarded-Email)',
  message      STRING             COMMENT 'Motivo da recusa ou erro',
  app_version  STRING             COMMENT 'Versão do app que gravou o evento'
)
COMMENT 'Tracking de upload e download de arquivos do File Orchestrator'
CLUSTER BY (process_id, event_ts);

-- Permissões do service principal do app (substitua pelo application ID do SP):
-- GRANT USE CATALOG ON CATALOG parts_hdbk_sandbox TO `<sp-application-id>`;
-- GRANT USE SCHEMA ON SCHEMA parts_hdbk_sandbox._file_orchestrator TO `<sp-application-id>`;
-- GRANT SELECT, MODIFY ON TABLE parts_hdbk_sandbox._file_orchestrator.file_events TO `<sp-application-id>`;
-- Para cada volume usado em config/processes.yaml (USE SCHEMA no schema de cada um também):
-- GRANT READ VOLUME, WRITE VOLUME ON VOLUME parts_hdbk_sandbox._file_orchestrator.demand TO `<sp-application-id>`;
