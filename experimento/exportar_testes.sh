#!/usr/bin/env bash
# somente leitura
set -euo pipefail
d=~/exp/testes && mkdir -p "$d" && cd "$d"
q() { bq query --use_legacy_sql=false --format=csv --max_rows=100000 --quiet "$2" > "$1"; echo "$1 $(wc -l < "$1")"; }
q paridade.csv 'SELECT season, player_key, predicted_label FROM ML.PREDICT(MODEL `experimento.modelo_ordenacao_v2`, (SELECT * FROM `experimento.atributos_v2`))'
q oficial_2526.csv 'SELECT posicao_prevista, player, club_main FROM `gold.predictions_2526` ORDER BY posicao_prevista LIMIT 200'
q oficial_2627.csv 'SELECT * FROM `gold.ranking_parcial_2027` ORDER BY posicao_prevista LIMIT 200'
q gold_2627.csv 'SELECT * FROM `gold.player_season_features` WHERE season = 2627'
bq ls --format=sparse experimento
tar -czf ~/exp/testes.tar.gz -C "$d" .
