-- Cópia experimental do modelo de ordenação. Só cria objetos no dataset `experimento`.
CREATE OR REPLACE MODEL `experimento.modelo_ordenacao_v2`
OPTIONS (model_type = 'XGBOOST', model_path = 'gs://futdados/experimento/modelo_v2/modelo.json');

CREATE OR REPLACE TABLE `experimento.top30_2026_v2`
OPTIONS (description = 'Experimento: top 30 de 2026 do modelo de ordenacao (openfootball e Wikipedia). Nao e o modelo oficial.')
AS
SELECT RANK() OVER (ORDER BY predicted_label DESC) AS posicao_prevista,
       player, club_main, league, rank_real, predicted_label AS nota_ordenacao
FROM ML.PREDICT(MODEL `experimento.modelo_ordenacao_v2`,
                (SELECT * FROM `experimento.atributos_v2` WHERE season = 2526))
QUALIFY posicao_prevista <= 30;

SELECT COUNTIF(posicao_prevista <= 10 AND rank_real <= 10) AS acertos_top10,
       COUNTIF(rank_real IS NOT NULL) AS acertos_top30
FROM `experimento.top30_2026_v2`;
