-- =====================================================================================
-- Trabalho Final · Enriquecimento da Silver (contrato C1) e Views Analíticas/Qualidade
--
-- 1) Adiciona em silver.player_stats_stream as 6 colunas novas (C1):
--      entity_key, content_key, predicted_score, model_version, scored_at, score_status
-- 2) Cria a view gold.ranking_tempo_real (E4/E5): último score de cada jogador em andamento
-- 3) Cria a view gold.qualidade_streaming (C6): 1 linha e 3 booleanos para o DAG saude_servicos
--
-- Rodar com:  source infra/00_config.sh && run_sql sql/09_enriquecimento.sql
--   (ou: bq --location US query --use_legacy_sql=false < sql/09_enriquecimento.sql)
-- =====================================================================================

-- 1) Evolução de schema em projetos já existentes (idempotente) ---------------------
ALTER TABLE `silver.player_stats_stream`
  ADD COLUMN IF NOT EXISTS entity_key      STRING    OPTIONS (description = 'Hash de temporada + liga + clube + player_key (F1)'),
  ADD COLUMN IF NOT EXISTS content_key     STRING    OPTIONS (description = 'Hash de entity_key + estatísticas + idade, sem data da coleta (F1)'),
  ADD COLUMN IF NOT EXISTS predicted_score FLOAT64   OPTIONS (description = 'Score Ballon d Or previsto pela API no Cloud Run (E2/E3)'),
  ADD COLUMN IF NOT EXISTS model_version   STRING    OPTIONS (description = 'Versão do modelo no Vertex AI que gerou o score'),
  ADD COLUMN IF NOT EXISTS scored_at       TIMESTAMP OPTIONS (description = 'Momento em que a inferência foi anexada ao evento'),
  ADD COLUMN IF NOT EXISTS score_status    STRING    OPTIONS (description = 'ok | erro_api | sem_api');

-- Garante o schema gold antes das views em projetos criados do zero
CREATE SCHEMA IF NOT EXISTS gold OPTIONS (location = 'US');

-- 2) Ranking em tempo real (E4/E5): última predição por jogador da temporada atual ----
-- O QUALIFY seleciona 1 evento mais recente por jogador ANTES de calcular o RANK()
CREATE OR REPLACE VIEW `gold.ranking_tempo_real`
OPTIONS (description = 'Ranking em tempo real da temporada em andamento: último score anexado no streaming (Dataflow -> Cloud Run) por jogador.')
AS
WITH ultimo_score AS (
  SELECT
    season,
    season_label,
    player_key,
    player,
    team,
    league,
    SPLIT(COALESCE(pos_raw, 'NA'), ',')[OFFSET(0)] AS pos_primary,
    minutes,
    goals,
    assists,
    ROUND(SAFE_DIVIDE(goals, minutes / 90), 4) AS goals_per90,
    ROUND(SAFE_DIVIDE(assists, minutes / 90), 4) AS assists_per90,
    predicted_score,
    model_version,
    scored_at,
    ingest_ts,
    score_status
  FROM `silver.player_stats_stream`
  WHERE predicted_score IS NOT NULL
    AND season = (
      SELECT MAX(season)
      FROM `silver.player_stats_stream`
      WHERE predicted_score IS NOT NULL
    )
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY player_key
    ORDER BY scored_at DESC, ingest_ts DESC
  ) = 1
)
SELECT
  RANK() OVER (ORDER BY predicted_score DESC) AS posicao,
  season,
  season_label,
  player_key,
  player,
  team,
  league,
  pos_primary,
  minutes,
  goals,
  assists,
  goals_per90,
  assists_per90,
  ROUND(predicted_score, 4) AS predicted_score,
  model_version,
  scored_at,
  score_status
FROM ultimo_score;

-- 3) View de qualidade do streaming (contrato C6, consumida pelo DAG saude_servicos) --
-- Retorna sempre 1 linha e 3 booleanos: sem_duplicatas, rejeitados_ok, dados_recentes.
-- Nota: sem_duplicatas restringe à partição de hoje (DATE(ingest_ts) = CURRENT_DATE()),
-- pois um novo job do Dataflow após drain inicia com estado vazio e reprocessa o snapshot.
CREATE OR REPLACE VIEW `gold.qualidade_streaming`
OPTIONS (description = 'Qualidade do streaming (C6): 1 linha e 3 booleanos lidos pelo BigQueryCheckOperator no DAG saude_servicos.')
AS
WITH
dup_hoje AS (
  SELECT COUNT(*) AS qtd_duplicatas
  FROM (
    SELECT content_key
    FROM `silver.player_stats_stream`
    WHERE DATE(ingest_ts) = CURRENT_DATE()
      AND content_key IS NOT NULL
    GROUP BY content_key
    HAVING COUNT(*) > 1
  )
),
funil_hoje AS (
  SELECT
    (SELECT COUNT(*) FROM `bronze.player_stats_stream_raw`    WHERE DATE(ingest_ts) = CURRENT_DATE()) AS brutos,
    (SELECT COUNT(*) FROM `bronze.player_stats_stream_errors` WHERE DATE(ingest_ts) = CURRENT_DATE()) AS rejeitados
),
frescor AS (
  SELECT
    COUNT(*) AS total_linhas,
    MAX(ingest_ts) AS ultimo_ingest_ts
  FROM `silver.player_stats_stream`
)
SELECT
  dup_hoje.qtd_duplicatas = 0 AS sem_duplicatas,
  IF(
    funil_hoje.brutos = 0,
    funil_hoje.rejeitados = 0,
    SAFE_DIVIDE(funil_hoje.rejeitados, funil_hoje.brutos) < 0.05
  ) AS rejeitados_ok,
  IF(
    frescor.total_linhas = 0,
    TRUE,
    frescor.ultimo_ingest_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 26 HOUR)
  ) AS dados_recentes
FROM dup_hoje
CROSS JOIN funil_hoje
CROSS JOIN frescor;
