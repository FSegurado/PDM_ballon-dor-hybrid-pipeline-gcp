"""Testes do frontend do ranking 2027 (sem GCP: o cliente do BigQuery é falso)."""
from __future__ import annotations

import datetime as dt
import re

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("google.cloud.bigquery")
from fastapi import HTTPException  # noqa: E402

from frontend import main  # noqa: E402


class _FakeBQ:
    def __init__(self, linhas):
        self.linhas, self.chamadas = linhas, []

    def query(self, sql, job_config):
        self.chamadas.append((sql, job_config.query_parameters[0].value))
        return self

    def result(self):
        return self.linhas


def test_ranking_parcial_le_a_gold_e_serializa_datas():
    bq = _FakeBQ([{"posicao": 1, "player": "Fulano", "atualizado_em": dt.datetime(2026, 12, 4, 12, 0)}])
    out = main.buscar_ranking("parcial", 100, bq)
    assert "gold.ranking_parcial_2027" in bq.chamadas[0][0]
    assert out == [{"posicao": 1, "player": "Fulano", "atualizado_em": "2026-12-04T12:00:00"}]


def test_limite_vem_da_url_e_e_contido():
    bq = _FakeBQ([])
    main.buscar_ranking("tempo_real", 10_000, bq)
    main.buscar_ranking("tempo_real", -5, bq)
    assert [c[1] for c in bq.chamadas] == [main.LIMITE_MAX, 1]
    assert "gold.ranking_tempo_real" in bq.chamadas[0][0]


def test_fonte_desconhecida_da_400():
    with pytest.raises(HTTPException) as e:
        main.buscar_ranking("drop table", 10, _FakeBQ([]))
    assert e.value.status_code == 400


def test_as_duas_consultas_devolvem_as_colunas_que_a_pagina_usa():
    usadas = ["posicao", "player", "clube", "league", "pos", "minutes", "goals_per90", "assists_per90",
              "score", "rodadas_jogadas", "rodadas_total", "atualizado_em"]
    for fonte, sql in main.CONSULTAS.items():
        select = sql.split("FROM")[0]
        faltam = [c for c in usadas if not re.search(rf"(\bAS {c}\b|\b{c},)", select)]
        assert not faltam, (fonte, faltam)
