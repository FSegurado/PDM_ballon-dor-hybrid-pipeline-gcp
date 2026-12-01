-- =====================================================================================
-- Trabalho 2 · Parte 3: exporta o modelo BQML para o Vertex AI
--
-- Gera em gs://futdados/models/ballon_dor_btree/v1/:
--   model/          XGBoost + assets do BQML (registrado no Vertex AI por infra/05_deploy_partes_3_4.sh)
--   preprocessing/  média e desvio por temporada (z-score da Gold) e amostra de referência do ML.PREDICT,
--                   usados pela API (api/main.py) e pela validação (api/validate.py). Quem gera é a
--                   procedure gold.sp_ranking_parcial_2027 (sql/06), a cada CALL, para não envelhecer.
--
-- Rodar com:  source infra/00_config.sh && run_sql sql/08_export_modelo.sql
--   (usa o projeto ativo e troca gs://futdados/ pelo DATA_BUCKET; com o bucket padrão,
--    bq query --use_legacy_sql=false < sql/08_export_modelo.sql também funciona)
-- =====================================================================================

EXPORT MODEL `gold.model_btree_ballon_dor` OPTIONS (URI = 'gs://futdados/models/ballon_dor_btree/v1/model/');

-- estatísticas e amostra de referência com os dados de agora
CALL `gold.sp_ranking_parcial_2027`();
