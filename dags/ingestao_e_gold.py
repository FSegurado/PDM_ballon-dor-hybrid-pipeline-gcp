"""DAG ingestao_e_gold: snapshot novo no bucket -> job producer-fbref -> espera -> CALL da Gold.

Fluxo (plano de ação 2.4; F2 e F3):
  snapshot_novo -> job_producer_fbref -> espera_dataflow -> gold_call -> marca_snapshot

- `snapshot_novo` compara o `generation` do CSV do crawler com a Variable `ultimo_snapshot`.
  Igual = nada novo: as tarefas seguintes ficam "skipped" (isso não é erro).
- `job_producer_fbref` executa o Cloud Run Job e só termina quando a execução termina; falha se o job falhar.
  No Trigger com config dá para passar `limite` e `delay` (viram LIMIT e DELAY do job só nessa execução).
- `espera_dataflow` dá 3 min para o Dataflow esvaziar a subscription.
- `gold_call` refaz a Gold (`CALL gold.sp_ranking_parcial_2027()`).
- `marca_snapshot` grava o `generation` na Variable. Só roda se tudo antes deu certo; se algo falhar, o
  mesmo snapshot é tentado de novo no próximo ciclo.

Projeto e bucket vêm das Airflow Variables `project_id` e `data_bucket` (contrato C7). O alerta de falha vem
do `default_args` de comum.py (contrato C9). Autenticação: conta da VM (airflow-orquestrador), sem chave.
"""
from __future__ import annotations

import time

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.exceptions import AirflowFailException
from airflow.models import Variable
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from comum import default_args

REGION = "us-central1"                 # C5
JOB_NAME = "producer-fbref"            # C5
BQ_LOCATION = "US"
OBJETO_SNAPSHOT = "cache/players_stats_2627.csv"   # C5: gs://<data_bucket>/cache/players_stats_2627.csv
ESPERA_DATAFLOW_SEGUNDOS = 180


def _generation_atual() -> str:
    bucket = Variable.get("data_bucket")
    blob = GCSHook().get_conn().bucket(bucket).get_blob(OBJETO_SNAPSHOT)  # get_blob lê os metadados
    if blob is None:
        raise AirflowFailException(f"gs://{bucket}/{OBJETO_SNAPSHOT} não existe: o crawler ainda não subiu o snapshot")
    return str(blob.generation)


def snapshot_novo(ti) -> bool:
    """True se o CSV mudou desde o último ciclo concluído (generation diferente da Variable)."""
    atual = _generation_atual()
    ultimo = Variable.get("ultimo_snapshot", default_var="")
    ti.xcom_push(key="generation", value=atual)
    novo = atual != ultimo
    print(f"generation atual={atual} ultimo_snapshot={ultimo or '(vazio)'} -> {'NOVO' if novo else 'sem novidade, pulando'}")
    return novo


def espera_dataflow() -> None:
    # shortcut: espera fixa de 3 min para o Dataflow esvaziar a subscription. O ideal é checar o backlog da
    # subscription (métrica num_undelivered_messages = 0) e só então seguir para o CALL.
    print(f"esperando {ESPERA_DATAFLOW_SEGUNDOS}s para o Dataflow processar as mensagens")
    time.sleep(ESPERA_DATAFLOW_SEGUNDOS)


def marca_snapshot(ti) -> None:
    generation = ti.xcom_pull(task_ids="snapshot_novo", key="generation")
    if not generation:
        raise AirflowFailException("sem generation no XCom de snapshot_novo")
    Variable.set("ultimo_snapshot", generation)
    print(f"ultimo_snapshot = {generation}")


with DAG(
    dag_id="ingestao_e_gold",
    description="Snapshot novo no GCS -> job producer-fbref -> CALL da Gold",
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    # Parâmetros do botão "Trigger DAG w/ config" (para a demo caber nos 10 min). Padrão = snapshot completo,
    # que leva ~20 min (cerca de 2 mil eventos a 0,5 s cada). Ex. da demo: limite=300, delay=0.1.
    params={
        "limite": Param("", type="string", description="Máximo de eventos que o job publica (vazio = todos)"),
        "delay": Param("0.5", type="string", description="Segundos entre eventos (padrão do job: 0.5)"),
    },
    render_template_as_native_obj=False,
    tags=["ingestao", "gold"],
) as dag:
    t_snapshot = ShortCircuitOperator(task_id="snapshot_novo", python_callable=snapshot_novo)

    t_job = CloudRunExecuteJobOperator(
        task_id="job_producer_fbref",
        project_id="{{ var.value.project_id }}",
        region=REGION,
        job_name=JOB_NAME,
        timeout_seconds=3600,          # o job tem task-timeout de 3600 s
        # só LIMIT e DELAY mudam, e só para esta execução; LIMIT vazio = sem limite (o job trata assim)
        overrides={"container_overrides": [{"env": [
            {"name": "LIMIT", "value": "{{ params.limite }}"},
            {"name": "DELAY", "value": "{{ params.delay }}"},
        ]}]},
    )

    t_espera = PythonOperator(task_id="espera_dataflow", python_callable=espera_dataflow)

    t_gold = BigQueryInsertJobOperator(
        task_id="gold_call",
        project_id="{{ var.value.project_id }}",
        location=BQ_LOCATION,
        configuration={
            "query": {
                "query": "CALL `{{ var.value.project_id }}.gold.sp_ranking_parcial_2027`()",
                "useLegacySql": False,
            }
        },
    )

    t_marca = PythonOperator(task_id="marca_snapshot", python_callable=marca_snapshot)

    t_snapshot >> t_job >> t_espera >> t_gold >> t_marca
