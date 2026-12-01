"""
Passo 5 do pipeline: inferência na API do Cloud Run (contrato C2).

ESQUELETO da Tarefa 0 (dono: Pessoa 2). `build_instance` já é real; `ScoreWithApi` ainda não
chama a API: só repassa cada linha com score nulo e score_status = 'sem_api'. A Pessoa 2 troca
pela versão real (token, POST /predict por lote, novas tentativas) sem mudar a interface.
"""
from __future__ import annotations

import apache_beam as beam


def build_instance(row: dict) -> dict:
    """Linha da Silver de streaming -> item de `instances` do POST /predict."""
    minutes = row.get("minutes")

    def per90(value):
        return None if value is None or not minutes else value / minutes * 90

    pos = row.get("pos_raw")
    return {
        "season": row["season"],
        "league": row.get("league"),
        "pos_primary": pos.split(",")[0].strip() if pos else None,
        "minutes": minutes,
        "age": row.get("age"),
        "goals_per90": per90(row.get("goals")),
        "assists_per90": per90(row.get("assists")),
        "npg_per90": per90(row.get("npg")),
    }


class ScoreWithApi(beam.DoFn):
    """Recebe um lote (saída do BatchElements) e devolve cada linha com as 4 colunas de score."""

    def __init__(self, api_url: str | None, post_fn=None):
        self.api_url = api_url
        self.post_fn = post_fn

    def process(self, batch):
        for row in batch:
            yield {**row, "predicted_score": None, "model_version": None, "scored_at": None,
                   "score_status": "sem_api"}
