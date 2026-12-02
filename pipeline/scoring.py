"""
Passo 5 do pipeline: inferência na API do Cloud Run (contratos C1, C2, C3 e C4).

Recebe lotes de linhas da Silver (saída do BatchElements), envia 1 POST /predict por lote
com token de identidade (sem chave JSON, renovado a cada ~50 min), timeout de 10 s e até
3 tentativas com espera crescente. Em caso de falha da API, a linha segue para a Silver com
score nulo e score_status = 'erro_api', sem perder dados.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from typing import Any, Callable

import apache_beam as beam
from apache_beam.metrics import Metrics

TOKEN_TTL_SECONDS = 50 * 60
DEFAULT_TIMEOUT_SECONDS = 10.0
DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_BASE = 1.0


def build_instance(row: dict) -> dict:
    """Linha da Silver de streaming -> item de `instances` do POST /predict."""
    minutes = row.get("minutes")

    def per90(value):
        return None if value is None or not minutes else value / minutes * 90

    pos = row.get("pos_raw")
    pos_primary = pos.split(",")[0].strip() if pos else None
    return {
        "season": int(row["season"]),
        "league": row.get("league"),
        "pos_primary": pos_primary or None,
        "minutes": minutes,
        "age": row.get("age"),
        "goals_per90": per90(row.get("goals")),
        "assists_per90": per90(row.get("assists")),
        "npg_per90": per90(row.get("npg")),
    }


def _extract_score(item: Any) -> float:
    """Lê o campo estável `score` (contrato C3), com fallback para `predicted_<label>`."""
    if not isinstance(item, dict):
        raise ValueError(f"item de predição inválido: {item!r}")
    if item.get("score") is not None:
        return float(item["score"])
    for key, val in item.items():
        if key.startswith("predicted_") and val is not None:
            return float(val)
    raise ValueError(f"item de predição sem campo 'score': {item!r}")


class ScoreWithApi(beam.DoFn):
    """Recebe um lote (saída do BatchElements) e devolve cada linha com as 4 colunas de score.

    Parâmetros:
        api_url: URL base do serviço Cloud Run (ex.: https://ballon-dor-api-xxx.a.run.app).
            Quando None/vazio (teste local com --input_file), repassa com score_status='sem_api'.
        post_fn: opcional, injetado em testes. Assinatura:
            post_fn(url: str, payload: dict, timeout: float) -> dict
    """

    def __init__(
        self,
        api_url: str | None,
        post_fn: Callable[[str, dict, float], dict] | None = None,
        *,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_MAX_RETRIES,
        backoff_base: float = DEFAULT_BACKOFF_BASE,
    ):
        self.api_url = api_url.rstrip("/") if api_url else None
        self.post_fn = post_fn
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.predicoes_ok = Metrics.counter("inferencia", "predicoes_ok")
        self.falhas_api = Metrics.counter("inferencia", "falhas_api")
        self._session = None
        self._auth_request = None
        self._token: str | None = None
        self._token_fetched_at: float = 0.0

    def setup(self) -> None:
        if not self.api_url or self.post_fn is not None:
            return
        import google.auth.transport.requests as google_requests
        import requests

        self._session = requests.Session()
        self._auth_request = google_requests.Request()
        try:
            self._refresh_token()
        except Exception as exc:  # noqa: BLE001
            logging.warning(
                "Falha ao obter token inicial no setup (tentará novamente no process): %s", exc
            )

    def teardown(self) -> None:
        if self._session is not None:
            self._session.close()
            self._session = None

    def _refresh_token(self) -> str:
        from google.oauth2 import id_token

        if self._auth_request is None:
            import google.auth.transport.requests as google_requests

            self._auth_request = google_requests.Request()
        token = id_token.fetch_id_token(self._auth_request, self.api_url)
        self._token = token
        self._token_fetched_at = time.monotonic()
        return token

    def _get_token(self) -> str:
        if self._token is None or (time.monotonic() - self._token_fetched_at) >= TOKEN_TTL_SECONDS:
            return self._refresh_token()
        return self._token

    def _post_batch(self, payload: dict) -> dict:
        predict_url = f"{self.api_url}/predict"
        if self.post_fn is not None:
            return self.post_fn(predict_url, payload, self.timeout)

        if self._session is None:
            import requests

            self._session = requests.Session()

        token = self._get_token()
        resp = self._session.post(
            predict_url,
            json=payload,
            headers={"Authorization": f"Bearer {token}"},
            timeout=self.timeout,
        )
        if resp.status_code == 401:
            self._token = None
        resp.raise_for_status()
        return resp.json()

    def process(self, batch):
        rows = list(batch)
        if not rows:
            pass
        elif not self.api_url:
            for row in rows:
                yield {
                    **row,
                    "predicted_score": None,
                    "model_version": None,
                    "scored_at": None,
                    "score_status": "sem_api",
                }
        else:
            payload = {"instances": [build_instance(row) for row in rows]}
            last_exc: Exception | None = None
            scored_rows: list[dict] | None = None

            for attempt in range(1, self.max_retries + 1):
                try:
                    body = self._post_batch(payload)
                    if not isinstance(body, dict) or not isinstance(body.get("predicoes"), list):
                        raise ValueError(f"resposta sem lista 'predicoes': {body!r}")
                    preds = body["predicoes"]
                    if len(preds) != len(rows):
                        raise ValueError(
                            f"quantidade de predições ({len(preds)}) difere do lote ({len(rows)})"
                        )
                    scores = [_extract_score(item) for item in preds]
                    modelo = body.get("modelo") if isinstance(body.get("modelo"), dict) else {}
                    raw_version = modelo.get("versao")
                    model_version = None if raw_version is None else str(raw_version)
                    scored_at = datetime.now(timezone.utc).isoformat()
                    scored_rows = [
                        {
                            **row,
                            "predicted_score": score,
                            "model_version": model_version,
                            "scored_at": scored_at,
                            "score_status": "ok",
                        }
                        for row, score in zip(rows, scores)
                    ]
                    break
                except Exception as exc:  # noqa: BLE001
                    last_exc = exc
                    logging.warning(
                        "Tentativa %d/%d de inferência falhou (lote=%d): %s",
                        attempt,
                        self.max_retries,
                        len(rows),
                        exc,
                    )
                    if attempt < self.max_retries and self.backoff_base > 0:
                        time.sleep(self.backoff_base * (2 ** (attempt - 1)))

            if scored_rows is not None:
                for out_row in scored_rows:
                    self.predicoes_ok.inc()
                    yield out_row
            else:
                logging.error(
                    "Inferência falhou após %d tentativas (lote=%d); gravando com score_status='erro_api': %s",
                    self.max_retries,
                    len(rows),
                    last_exc,
                )
                for row in rows:
                    self.falhas_api.inc()
                    yield {
                        **row,
                        "predicted_score": None,
                        "model_version": None,
                        "scored_at": None,
                        "score_status": "erro_api",
                    }
