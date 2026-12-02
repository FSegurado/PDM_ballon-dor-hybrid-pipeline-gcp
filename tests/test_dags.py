"""Testes dos DAGs do Airflow (dags/).

Rodam no `.venv-airflow` (Airflow com constraints oficial) ou na VM. O CI do projeto não tem Airflow
(ele briga com o Apache Beam nas dependências), então sem Airflow o arquivo inteiro é pulado e o CI fica verde.
"""
import os
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))  # o Airflow faz o mesmo na VM, por isso `from comum import ...` funciona

# Variable lida do ambiente (AIRFLOW_VAR_*): o teste não precisa de banco do Airflow
os.environ["AIRFLOW_VAR_ALERTA_EMAIL"] = "alerta@exemplo.com"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_dagbag_carrega_sem_erro_de_import(dagbag):
    assert dagbag.import_errors == {}, dagbag.import_errors


def test_ingestao_e_gold_estrutura(dagbag):
    dag = dagbag.dags["ingestao_e_gold"]  # get_dag consultaria o banco do Airflow
    assert str(dag.schedule_interval) == "*/15 * * * *"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert [t.task_id for t in dag.topological_sort()] == [
        "snapshot_novo", "job_producer_fbref", "espera_dataflow", "gold_call", "marca_snapshot",
    ]


def test_ingestao_e_gold_usa_job_e_call_corretos(dagbag):
    dag = dagbag.dags["ingestao_e_gold"]
    job = dag.get_task("job_producer_fbref")
    assert job.job_name == "producer-fbref" and job.region == "us-central1"
    assert job.project_id == "{{ var.value.project_id }}"  # nada fixo no código (C7)
    envs = {e["name"]: e["value"] for e in job.overrides["container_overrides"][0]["env"]}
    assert envs == {"LIMIT": "{{ params.limite }}", "DELAY": "{{ params.delay }}"}
    assert dag.params["limite"] == "" and dag.params["delay"] == "0.5"  # padrão = snapshot completo
    sql = dag.get_task("gold_call").configuration["query"]["query"]
    assert "gold.sp_ranking_parcial_2027" in sql and sql.lstrip().upper().startswith("CALL")
    assert "trabalho-pdm" not in sql and "futdados" not in sql


def test_teste_alerta_falha_de_proposito(dagbag):
    dag = dagbag.dags["teste_alerta"]
    assert dag.schedule_interval is None  # só roda por Trigger manual
    with pytest.raises(RuntimeError, match="de propósito"):
        dag.get_task("falha_de_proposito").python_callable()


def test_todos_os_dags_usam_o_default_args_da_comum(dagbag):  # contrato C9
    assert dagbag.dags
    for dag_id, dag in dagbag.dags.items():
        for task in dag.tasks:
            assert task.retries == 1, (dag_id, task.task_id)
            assert task.email_on_failure is True, (dag_id, task.task_id)
            assert task.email == ["alerta@exemplo.com"], (dag_id, task.task_id)


def test_comum_sem_variable_nao_quebra(monkeypatch):
    import comum

    monkeypatch.setattr(comum.Variable, "get", MagicMock(return_value=None))
    assert comum._destinatarios() is None
    monkeypatch.setattr(comum.Variable, "get", MagicMock(side_effect=RuntimeError("banco fora")))
    assert comum._destinatarios() is None
    monkeypatch.setattr(comum.Variable, "get", MagicMock(return_value=" a@x.com , b@y.com "))
    assert comum._destinatarios() == ["a@x.com", "b@y.com"]


def test_comum_exporta_o_contrato_c9():
    import comum

    assert comum.default_args["retries"] == 1
    assert comum.default_args["email_on_failure"] is True
    assert comum.default_args["email"] == ["alerta@exemplo.com"]


@pytest.mark.parametrize("generation_gcs, ultimo, esperado", [
    ("111", "", True),        # primeira execução: tudo é novo
    ("222", "111", True),     # o crawler subiu outro snapshot
    ("111", "111", False),    # mesmo snapshot: pula (skipped, não é erro)
])
def test_snapshot_novo_compara_generation(monkeypatch, generation_gcs, ultimo, esperado):
    import ingestao_e_gold as dag_mod

    monkeypatch.setattr(dag_mod, "_generation_atual", lambda: generation_gcs)
    monkeypatch.setattr(dag_mod.Variable, "get", MagicMock(return_value=ultimo))
    ti = MagicMock()
    assert dag_mod.snapshot_novo(ti) is esperado
    ti.xcom_push.assert_called_once_with(key="generation", value=generation_gcs)


def test_marca_snapshot_grava_a_variable(monkeypatch):
    import ingestao_e_gold as dag_mod

    set_mock = MagicMock()
    monkeypatch.setattr(dag_mod.Variable, "set", set_mock)
    ti = MagicMock()
    ti.xcom_pull.return_value = "333"
    dag_mod.marca_snapshot(ti)
    set_mock.assert_called_once_with("ultimo_snapshot", "333")


def test_saude_servicos_so_checa_qualidade_com_o_dataflow_ligado(dagbag):
    dag = dagbag.dags["saude_servicos"]
    assert dag.get_task("qualidade_dados").upstream_task_ids == {"dataflow"}
    assert type(dag.get_task("dataflow")).__name__ == "ShortCircuitOperator"


@pytest.mark.parametrize("jobs, esperado", [
    ([{"name": "ballon-dor-streaming", "currentState": "JOB_STATE_RUNNING", "id": "1"}], True),
    ([{"name": "ballon-dor-streaming", "currentState": "JOB_STATE_PENDING", "id": "1"}], False),
    ([], False),  # desligado fora da demo (D5): pula a qualidade em vez de mandar alerta
])
def test_checar_dataflow_devolve_se_esta_rodando(monkeypatch, jobs, esperado):
    import googleapiclient.discovery
    import saude_servicos

    build = MagicMock()
    build.return_value.projects.return_value.locations.return_value \
        .jobs.return_value.list.return_value.execute.return_value = {"jobs": jobs}
    monkeypatch.setattr(googleapiclient.discovery, "build", build)
    monkeypatch.setattr(saude_servicos.Variable, "get", MagicMock(return_value="projeto-teste"))
    assert saude_servicos.checar_dataflow() is esperado
