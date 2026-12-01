"""Testes do passo de inferência no streaming (pipeline/scoring.py — contratos C1, C2, C3 e C4)."""
from __future__ import annotations

from unittest.mock import MagicMock, patch

import apache_beam as beam
import pytest
import requests
from apache_beam.metrics.metric import MetricsFilter
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from pipeline import scoring
from pipeline.scoring import ScoreWithApi, build_instance


def _sample_row(player: str = "Lamine Yamal", goals: float = 9.0, assists: float = 6.0,
                npg: float = 8.0, minutes: float = 900.0, pos_raw: str | None = "FW,MF") -> dict:
    return {
        "season": 2627,
        "league": "ESP-La Liga",
        "team": "Barcelona",
        "player": player,
        "pos_raw": pos_raw,
        "minutes": minutes,
        "age": 19.0,
        "goals": goals,
        "assists": assists,
        "npg": npg,
    }


def test_build_instance_calcula_por90_e_posicao_primaria():
    inst = build_instance(_sample_row(goals=9.0, assists=4.5, npg=9.0, minutes=900.0, pos_raw="FW,MF"))
    assert inst == {
        "season": 2627,
        "league": "ESP-La Liga",
        "pos_primary": "FW",
        "minutes": 900.0,
        "age": 19.0,
        "goals_per90": pytest.approx(0.9),
        "assists_per90": pytest.approx(0.45),
        "npg_per90": pytest.approx(0.9),
    }


def test_build_instance_trata_nulos_e_minutos_zero():
    inst = build_instance({"season": "2627", "league": "ESP-La Liga", "minutes": 0, "pos_raw": "  "})
    assert inst["season"] == 2627
    assert inst["pos_primary"] is None
    assert inst["goals_per90"] is None
    assert inst["assists_per90"] is None
    assert inst["npg_per90"] is None


def test_score_with_api_sem_url_repassa_sem_api():
    chamadas = []

    def fake_post(url, payload, timeout):
        chamadas.append(url)
        return {}

    dofn = ScoreWithApi(None, post_fn=fake_post)
    out = list(dofn.process([_sample_row("Lamine Yamal"), _sample_row("Raphinha")]))
    assert chamadas == []
    assert len(out) == 2
    for row in out:
        assert row["predicted_score"] is None
        assert row["model_version"] is None
        assert row["scored_at"] is None
        assert row["score_status"] == "sem_api"


def test_score_with_api_ok_em_lote_e_contadores():
    chamadas = []

    def fake_post(url, payload, timeout):
        chamadas.append((url, payload, timeout))
        return {
            "modelo": {"vertex": "projects/p/locations/us-central1/models/1", "versao": "1"},
            "predicoes": [
                {"season": 2627, "score": 0.8123, "predicted_ballon_dor_score": 0.8123},
                {"season": 2627, "score": 0.4567, "predicted_ballon_dor_score": 0.4567},
            ],
        }

    entrada = [_sample_row("Lamine Yamal"), _sample_row("Raphinha", goals=4.0)]

    # valida 1 POST por lote, URL, payload e timeout diretamente no DoFn
    dofn = ScoreWithApi("https://api.exemplo.run.app/", post_fn=fake_post, backoff_base=0)
    out = list(dofn.process(entrada))
    assert len(chamadas) == 1
    url, payload, timeout = chamadas[0]
    assert url == "https://api.exemplo.run.app/predict"
    assert timeout == scoring.DEFAULT_TIMEOUT_SECONDS
    assert len(payload["instances"]) == 2
    assert [(r["player"], r["predicted_score"], r["model_version"], r["score_status"]) for r in out] == [
        ("Lamine Yamal", 0.8123, "1", "ok"),
        ("Raphinha", 0.4567, "1", "ok"),
    ]
    assert all(r["scored_at"] is not None for r in out)

    # valida no grafo do Beam (BatchElements + ParDo + contadores C4)
    with TestPipeline() as p:
        scored = (
            p
            | beam.Create(entrada)
            | beam.BatchElements(min_batch_size=2, max_batch_size=50)
            | beam.ParDo(ScoreWithApi("https://api.exemplo.run.app/", post_fn=fake_post, backoff_base=0))
        )
        assert_that(
            scored | beam.Map(lambda r: (r["player"], r["predicted_score"], r["model_version"], r["score_status"])),
            equal_to([
                ("Lamine Yamal", 0.8123, "1", "ok"),
                ("Raphinha", 0.4567, "1", "ok"),
            ]),
        )

    res = p.result
    ok_counters = res.metrics().query(MetricsFilter().with_name("predicoes_ok"))["counters"]
    err_counters = res.metrics().query(MetricsFilter().with_name("falhas_api"))["counters"]
    assert sum(c.committed for c in ok_counters) == 2
    assert sum(c.committed for c in err_counters) == 0


def test_score_with_api_erro_faz_3_tentativas_e_nao_perde_linha():
    tentativas = []
    esperas = []

    def fake_post(url, payload, timeout):
        tentativas.append(url)
        raise requests.HTTPError("503 Service Unavailable")

    entrada = [_sample_row("Lamine Yamal"), _sample_row("Pedri")]

    # valida as 3 tentativas e espera crescente diretamente no DoFn
    with patch.object(scoring.time, "sleep", side_effect=esperas.append):
        dofn = ScoreWithApi("https://api.exemplo.run.app", post_fn=fake_post)
        out = list(dofn.process(entrada))

    assert len(tentativas) == 3
    assert esperas == [1.0, 2.0]  # espera crescente entre tentativas 1->2 e 2->3
    assert [(r["player"], r["predicted_score"], r["score_status"]) for r in out] == [
        ("Lamine Yamal", None, "erro_api"),
        ("Pedri", None, "erro_api"),
    ]

    # valida contadores e não-perda de linha no grafo do Beam
    with TestPipeline() as p:
        scored = (
            p
            | beam.Create(entrada)
            | beam.BatchElements(min_batch_size=2, max_batch_size=50)
            | beam.ParDo(ScoreWithApi("https://api.exemplo.run.app", post_fn=fake_post, backoff_base=0))
        )
        assert_that(
            scored | beam.Map(lambda r: (r["player"], r["predicted_score"], r["score_status"])),
            equal_to([
                ("Lamine Yamal", None, "erro_api"),
                ("Pedri", None, "erro_api"),
            ]),
        )

    err_counters = p.result.metrics().query(MetricsFilter().with_name("falhas_api"))["counters"]
    assert sum(c.committed for c in err_counters) == 2


def test_score_with_api_timeout_segue_com_erro_api():
    tentativas = 0

    def fake_timeout(url, payload, timeout):
        nonlocal tentativas
        tentativas += 1
        raise requests.Timeout("timed out after 10s")

    dofn = ScoreWithApi("https://api.exemplo.run.app", post_fn=fake_timeout, backoff_base=0)
    out = list(dofn.process([_sample_row("Lamine Yamal")]))
    assert tentativas == 3
    assert len(out) == 1
    assert out[0]["predicted_score"] is None
    assert out[0]["model_version"] is None
    assert out[0]["scored_at"] is None
    assert out[0]["score_status"] == "erro_api"


def test_score_with_api_recupera_na_segunda_tentativa():
    tentativas = 0

    def flaky_post(url, payload, timeout):
        nonlocal tentativas
        tentativas += 1
        if tentativas == 1:
            raise requests.Timeout("timeout transitório")
        return {
            "modelo": {"versao": "2"},
            "predicoes": [{"season": 2627, "score": 0.77}],
        }

    dofn = ScoreWithApi("https://api.exemplo.run.app", post_fn=flaky_post, backoff_base=0)
    out = list(dofn.process([_sample_row("Lamine Yamal")]))
    assert tentativas == 2
    assert len(out) == 1
    assert out[0]["predicted_score"] == 0.77
    assert out[0]["model_version"] == "2"
    assert out[0]["scored_at"] is not None
    assert out[0]["score_status"] == "ok"


def test_score_with_api_tamanho_incompativel_gera_erro_api():
    def bad_post(url, payload, timeout):
        return {"modelo": {"versao": "1"}, "predicoes": [{"season": 2627, "score": 0.5}]}

    dofn = ScoreWithApi("https://api.exemplo.run.app", post_fn=bad_post, backoff_base=0)
    out = list(dofn.process([_sample_row("A"), _sample_row("B")]))
    assert [r["score_status"] for r in out] == ["erro_api", "erro_api"]


def test_score_with_api_renova_token_apos_50_minutos():
    dofn = ScoreWithApi("https://api.exemplo.run.app")
    dofn._auth_request = object()
    fake_fetch = MagicMock(side_effect=["tok-1", "tok-2"])

    with patch("google.oauth2.id_token.fetch_id_token", fake_fetch):
        with patch.object(scoring.time, "monotonic", side_effect=[1000.0, 1000.0 + 1800.0, 1000.0 + 3001.0, 1000.0 + 3001.0]):
            assert dofn._get_token() == "tok-1"
            assert dofn._get_token() == "tok-1"  # 30 min depois: ainda válido
            assert dofn._get_token() == "tok-2"  # >50 min depois: renovado

    assert fake_fetch.call_count == 2
    fake_fetch.assert_called_with(dofn._auth_request, "https://api.exemplo.run.app")
