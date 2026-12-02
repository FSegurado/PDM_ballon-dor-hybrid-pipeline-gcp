"""
DAG de monitoramento de saúde dos serviços e qualidade dos dados (E8, C6, C7, C9).

Roda a cada 15 minutos e verifica em paralelo:
  1. api_health:      GET /health autenticado (token OIDC) na API ballon-dor-api no Cloud Run
  2. job_producer:    última execução do Cloud Run Job producer-fbref sem falha
  3. dataflow:        verifica se ballon-dor-streaming está ativo (apenas aviso no log fora da demo, D5)
  4. qualidade_dados: BigQueryCheckOperator na view gold.qualidade_streaming (C6), só depois
                      do passo 3 e só com o Dataflow ligado (desligado = skipped, sem alerta)

Qualquer falha dispara alerta por e-mail via default_args de dags/comum.py (contrato C9).
"""
from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timezone

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from comum import default_args  # noqa: E402

REGION = "us-central1"
BQ_LOCATION = "US"
API_NAME = "ballon-dor-api"
JOB_NAME = "producer-fbref"
DATAFLOW_JOB_NAME = "ballon-dor-streaming"

log = logging.getLogger(__name__)


def checar_api_health() -> None:
    """Descobre a URL do Cloud Run, obtém token de identidade e valida GET /health == {'status': 'ok'}."""
    import requests
    from google.auth.transport.requests import Request
    from google.cloud import run_v2
    from google.oauth2 import id_token

    project_id = Variable.get("project_id")
    api_url = Variable.get("api_url", default_var=None)
    if not api_url:
        client = run_v2.ServicesClient()
        service_name = f"projects/{project_id}/locations/{REGION}/services/{API_NAME}"
        api_url = client.get_service(name=service_name).uri

    api_url = api_url.rstrip("/")
    token = id_token.fetch_id_token(Request(), audience=api_url)
    resp = requests.get(
        f"{api_url}/health",
        headers={"Authorization": f"Bearer {token}"},
        timeout=30,
    )
    resp.raise_for_status()
    payload = resp.json()
    if payload != {"status": "ok"}:
        raise RuntimeError(f"API {API_NAME} retornou /health inesperado: {payload!r}")
    log.info("API %s saudável (%s/health -> %s)", API_NAME, api_url, payload)


def checar_job_producer() -> None:
    """Falha se a execução mais recente do Cloud Run Job producer-fbref tiver falhado."""
    from google.cloud import run_v2

    project_id = Variable.get("project_id")
    client = run_v2.ExecutionsClient()
    parent = f"projects/{project_id}/locations/{REGION}/jobs/{JOB_NAME}"
    executions = list(client.list_executions(parent=parent))

    if not executions:
        log.warning("Nenhuma execução encontrada para o Cloud Run Job %s.", JOB_NAME)
        return

    executions.sort(
        key=lambda ex: ex.create_time.timestamp() if ex.create_time else 0.0,
        reverse=True,
    )
    latest = executions[0]
    completed_cond = next((c for c in latest.conditions if c.type_ == "Completed"), None)
    cond_state = getattr(completed_cond.state, "name", str(completed_cond.state)) if completed_cond else ""

    if latest.failed_count > 0 or cond_state == "CONDITION_FAILED":
        msg = completed_cond.message if completed_cond else ""
        raise RuntimeError(
            f"Última execução do job {JOB_NAME} falhou: {latest.name} "
            f"(failed_count={latest.failed_count}, state={cond_state}, msg={msg})"
        )

    log.info(
        "Job %s OK: última execução %s (succeeded=%s, running=%s, state=%s)",
        JOB_NAME,
        latest.name,
        latest.succeeded_count,
        latest.running_count,
        cond_state,
    )


def checar_dataflow() -> bool:
    """Verifica o status do Dataflow ballon-dor-streaming; fora da demo registra apenas aviso (D5).

    Devolve True só com o job em JOB_STATE_RUNNING. Com False, o ShortCircuitOperator pula a
    qualidade_dados: com o Dataflow desligado, dados_recentes ficaria falso e o DAG mandaria
    e-mail de alerta a cada 15 min sem haver problema.
    """
    # cliente REST direto (o mesmo do DataflowHook.get_conn): o DataflowHook exige o provider
    # apache-beam, que a VM não instala (infra/06_airflow_vm_setup.sh usa só [google,postgres])
    from googleapiclient.discovery import build

    project_id = Variable.get("project_id")
    service = build("dataflow", "v1b3", cache_discovery=False)
    resp = (
        service.projects()
        .locations()
        .jobs()
        .list(projectId=project_id, location=REGION, filter="ACTIVE")
        .execute()
    )
    jobs = [j for j in resp.get("jobs", []) if j.get("name") == DATAFLOW_JOB_NAME]
    running = [j for j in jobs if j.get("currentState") == "JOB_STATE_RUNNING"]

    if running:
        log.info("Dataflow %s ativo (JOB_STATE_RUNNING, id=%s).", DATAFLOW_JOB_NAME, running[0].get("id"))
        return True
    if jobs:
        log.warning(
            "Dataflow %s ativo em estado intermediário: %s.",
            DATAFLOW_JOB_NAME,
            jobs[0].get("currentState"),
        )
    else:
        log.warning(
            "Dataflow %s está desligado (nenhum job ativo). Fora da demo isso é esperado (decisão D5).",
            DATAFLOW_JOB_NAME,
        )
    return False


with DAG(
    dag_id="saude_servicos",
    default_args=default_args,
    description="Monitora saúde da API Cloud Run, Cloud Run Job producer-fbref, Dataflow e qualidade no BigQuery.",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["saude", "monitoramento"],
) as dag:
    api_health = PythonOperator(
        task_id="api_health",
        python_callable=checar_api_health,
    )

    job_producer = PythonOperator(
        task_id="job_producer",
        python_callable=checar_job_producer,
    )

    # Dataflow desligado não é falha (D5): o ShortCircuit marca a qualidade_dados como skipped
    dataflow = ShortCircuitOperator(
        task_id="dataflow",
        python_callable=checar_dataflow,
    )

    qualidade_dados = BigQueryCheckOperator(
        task_id="qualidade_dados",
        sql=(
            "SELECT sem_duplicatas, rejeitados_ok, dados_recentes "
            "FROM `{{ var.value.project_id }}.gold.qualidade_streaming`"
        ),
        use_legacy_sql=False,
        location=BQ_LOCATION,
    )

    dataflow >> qualidade_dados
