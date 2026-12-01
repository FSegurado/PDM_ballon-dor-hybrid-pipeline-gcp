"""Testes dos endpoints da API REST com TestClient (A8, A11 e contrato C3).

Roda sem GCP. Pula automaticamente se as dependências exclusivas da API (fastapi, xgboost, httpx)
não estiverem instaladas no ambiente atual (mantendo o CI do pipeline verde).
"""
from __future__ import annotations

import os
from unittest.mock import patch

import pytest


class _FakeModel:
    """Substitui xgb.Booster nos testes de contrato HTTP sem depender de arquivo .bst."""

    def predict(self, dmatrix):
        import numpy as np

        n = dmatrix.num_row()
        # devolve valores distintos por posição para provar que a ordem é preservada
        return np.array([0.85 - 0.1 * i for i in range(n)], dtype=float)


@pytest.fixture
def api_client():
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    pytest.importorskip("xgboost")
    pytest.importorskip("google.cloud.storage")
    from fastapi.testclient import TestClient
    from api import main

    main.STATE.clear()
    main.STATE.update(
        model=_FakeModel(),
        feature_names=["goals_per90_z", "ga_per90_z", "minutes_z", "is_gk", "pos_primary", "league"],
        label_col="ballon_dor_score",
        label_vocab={
            4: ["_null_filler", "DF", "FW", "GK", "MF"],
            5: ["_null_filler", "ENG-Premier League", "ESP-La Liga"],
        },
        stats={
            2526: {"goals_per90": (0.2, 0.1), "ga_per90": (0.3, 0.15), "minutes": (2000.0, 500.0)},
            2627: {"goals_per90": (0.25, 0.1), "ga_per90": (0.4, 0.2), "minutes": (1000.0, 400.0)},
        },
        registry={
            "name": "projects/p/locations/us-central1/models/123",
            "display_name": "ballon-dor-btree",
            "version_id": "1",
            "artifact_uri": "gs://bucket/models/ballon_dor_btree/v1/model/",
        },
        feature_means={"goals_per90_z": 0.0, "ga_per90_z": 0.0, "minutes_z": 0.05, "is_gk": 0.07},
    )
    return TestClient(main.app), main


def test_health_ok(api_client):
    client, _ = api_client
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_model_info_retorna_metadados(api_client):
    client, _ = api_client
    resp = client.get("/model")
    assert resp.status_code == 200
    body = resp.json()
    assert body["label"] == "ballon_dor_score"
    assert body["temporadas_com_estatisticas"] == [2526, 2627]


def test_predict_formato_com_score_e_ordem_preservada(api_client):
    client, _ = api_client
    payload = {
        "instances": [
            {
                "season": 2627,
                "league": "ESP-La Liga",
                "pos_primary": "FW",
                "minutes": 1200,
                "age": 19,
                "goals_per90": 0.8,
                "assists_per90": 0.4,
            },
            {
                "season": 2526,
                "league": "ENG-Premier League",
                "pos_primary": "GK",
                "minutes": 2500,
                "age": 28,
                "goals_per90": 0.0,
                "assists_per90": 0.0,
            },
        ]
    }
    resp = client.post("/predict", json=payload)
    assert resp.status_code == 200
    body = resp.json()
    assert body["modelo"] == {
        "vertex": "projects/p/locations/us-central1/models/123",
        "versao": "1",
    }
    assert len(body["predicoes"]) == 2
    assert body["predicoes"][0] == {
        "season": 2627,
        "score": 0.85,
        "predicted_ballon_dor_score": 0.85,
    }
    assert body["predicoes"][1] == {
        "season": 2526,
        "score": 0.75,
        "predicted_ballon_dor_score": 0.75,
    }


def test_predict_temporada_inexistente_retorna_422(api_client):
    client, _ = api_client
    resp = client.post("/predict", json={"instances": [{"season": 9999, "league": "ESP-La Liga"}]})
    assert resp.status_code == 422
    assert "9999" in resp.json()["detail"]


def test_predict_payload_invalido_retorna_422(api_client):
    client, _ = api_client
    resp = client.post("/predict", json={"jogadores": []})
    assert resp.status_code == 422


def test_predict_lote_vazio(api_client):
    client, _ = api_client
    resp = client.post("/predict", json={"instances": []})
    assert resp.status_code == 200
    assert resp.json()["predicoes"] == []


def test_a11_recarrega_estatisticas_apos_uma_hora(api_client):
    client, main = api_client
    main.STATE["prep_uri"] = "gs://bucket/models/ballon_dor_btree/v1/preprocessing/"
    main.STATE["stats_loaded_at"] = 100.0

    novas_stats = {
        2627: {"goals_per90": (0.5, 0.2), "ga_per90": (0.8, 0.3), "minutes": (1500.0, 300.0)},
    }

    with patch.object(main, "_load_stats", return_value=novas_stats) as mock_load:
        # 30 minutos depois: não recarrega
        with patch.object(main.time, "monotonic", return_value=100.0 + 1800.0):
            r1 = client.post("/predict", json={"instances": [{"season": 2627}]})
            assert r1.status_code == 200
            assert mock_load.call_count == 0

        # mais de 1 hora depois: recarrega do GCS
        with patch.object(main.time, "monotonic", return_value=100.0 + main.STATS_TTL_SECONDS + 10.0):
            r2 = client.post("/predict", json={"instances": [{"season": 2627}]})
            assert r2.status_code == 200
            assert mock_load.call_count == 1
            assert main.STATE["stats"][2627]["goals_per90"] == (0.5, 0.2)


def test_a11_load_model_falha_se_faltar_temporada_atual():
    pytest.importorskip("fastapi")
    pytest.importorskip("xgboost")
    pytest.importorskip("google.cloud.storage")
    from api import main

    fake_info = {
        "name": "projects/p/locations/us-central1/models/123",
        "display_name": "ballon-dor-btree",
        "version_id": "1",
        "artifact_uri": "gs://bucket/models/ballon_dor_btree/v1/model/",
    }
    with patch.dict(os.environ, {"GOOGLE_CLOUD_PROJECT": "proj-teste", "CURRENT_SEASON": "2627"}):
        with patch.object(main, "_registry_lookup", return_value=fake_info):
            with patch.object(main, "_gcs_download_prefix", return_value=[]):
                with patch.object(main, "_load_stats", return_value={2526: {"minutes": (1000.0, 200.0)}}):
                    with pytest.raises(RuntimeError, match="2627"):
                        main.load_model()

