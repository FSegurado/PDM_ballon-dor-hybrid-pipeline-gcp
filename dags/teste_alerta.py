"""DAG de teste do alerta por e-mail: uma tarefa que falha de propósito (manual, sem agenda).

Uso: no Airflow, Trigger do DAG `teste_alerta`. A tarefa falha, tenta mais 1 vez (retries=1 do comum.py) e,
na falha final, o Airflow manda o e-mail para a Variable `alerta_email`. Serve para o print do e-mail e
para a demo ("se algo quebra, avisa"). Não mexe em nenhum recurso do GCP.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from comum import default_args


def falha_de_proposito() -> None:
    raise RuntimeError("Falha de propósito do DAG teste_alerta: se este e-mail chegou, o alerta funciona.")


with DAG(
    dag_id="teste_alerta",
    description="Falha de propósito para validar o alerta por e-mail",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    # mesmo alerta do comum.py (C9); só a espera entre as tentativas é menor, para a demo não demorar
    default_args={**default_args, "retry_delay": timedelta(seconds=15)},
    tags=["teste", "alerta"],
) as dag:
    PythonOperator(task_id="falha_de_proposito", python_callable=falha_de_proposito)
