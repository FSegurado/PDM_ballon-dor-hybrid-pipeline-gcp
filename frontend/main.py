"""Frontend do ranking parcial Ballon d'Or 2027 (temporada 2026-27) — Cloud Run, privado (IAM).

GET /                 -> a página (index.html)
GET /ranking?fonte=   -> JSON do ranking, lido do BigQuery:
    parcial     gold.ranking_parcial_2027  (ML.PREDICT do BQML, refeito pelo CALL do DAG ingestao_e_gold)
    tempo_real  gold.ranking_tempo_real    (último score que o Dataflow pegou da API, por jogador)
As duas consultas devolvem as mesmas colunas, para a página não precisar saber qual é qual.
"""
from __future__ import annotations

import os
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from google.cloud import bigquery

LIMITE_MAX = 500
CONSULTAS = {
    "parcial": """
        SELECT posicao_prevista AS posicao, player, club_main AS clube, league, pos_primary AS pos,
               minutes, goals_per90, assists_per90, score_previsto AS score,
               rodadas_jogadas, rodadas_total, gerado_em AS atualizado_em
        FROM `gold.ranking_parcial_2027`
        ORDER BY posicao LIMIT @limite""",
    "tempo_real": """
        SELECT posicao, player, team AS clube, league, pos_primary AS pos,
               minutes, goals_per90, assists_per90, ROUND(predicted_score, 2) AS score,
               NULL AS rodadas_jogadas, NULL AS rodadas_total, scored_at AS atualizado_em
        FROM `gold.ranking_tempo_real`
        ORDER BY posicao LIMIT @limite""",
}

app = FastAPI(title="Ranking parcial Ballon d'Or 2027")
_INDEX = (Path(__file__).parent / "index.html").read_text(encoding="utf-8")
_client: bigquery.Client | None = None


def _bq() -> bigquery.Client:
    global _client
    if _client is None:
        _client = bigquery.Client(project=os.environ.get("GOOGLE_CLOUD_PROJECT"))
    return _client


def buscar_ranking(fonte: str, limite: int, client) -> list[dict]:
    if fonte not in CONSULTAS:
        raise HTTPException(400, f"fonte deve ser uma de {sorted(CONSULTAS)}")
    limite = max(1, min(limite, LIMITE_MAX))  # trust boundary: o limite vem da URL
    cfg = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("limite", "INT64", limite)])
    linhas = client.query(CONSULTAS[fonte], job_config=cfg).result()
    return [{k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in dict(r).items()} for r in linhas]


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    return _INDEX


@app.get("/ranking")
def ranking(fonte: str = "parcial", limite: int = 100) -> dict:
    jogadores = buscar_ranking(fonte, limite, _bq())
    return {"fonte": fonte, "jogadores": jogadores}


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}
