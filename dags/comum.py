"""Base comum dos DAGs (contrato C9 de docs/contratos.md).

Todo DAG do projeto importa daqui e nenhum define o próprio alerta:

    from comum import default_args

    with DAG("meu_dag", default_args=default_args, ...):
        ...

O que `default_args` entrega:
  - retries=1 (uma nova tentativa depois de 2 min);
  - email_on_failure=True: quando a tentativa final falha, o Airflow manda e-mail;
  - email: lido da Airflow Variable `alerta_email` (um endereço, ou vários separados por vírgula).

O envio em si usa o SMTP configurado na VM por variáveis AIRFLOW__SMTP__* (infra/06_airflow.sh).
Nada de endereço, senha ou segredo fica neste arquivo.
"""
from __future__ import annotations

import logging
from datetime import timedelta

from airflow.models import Variable

log = logging.getLogger(__name__)

VARIABLE_ALERTA_EMAIL = "alerta_email"


def _destinatarios() -> list[str] | None:
    """Lê a Variable `alerta_email`. Devolve None se ela não existir ou o banco não responder.

    Sem destinatário o DAG continua carregando (o parse não pode quebrar por causa do alerta),
    mas a falha de uma tarefa não gera e-mail. Por isso o aviso fica no log.
    """
    try:
        valor = Variable.get(VARIABLE_ALERTA_EMAIL, default_var=None)
    except Exception:  # banco de metadados indisponível (ex.: pytest sem `airflow db migrate`)
        log.warning("Não consegui ler a Variable %s", VARIABLE_ALERTA_EMAIL, exc_info=True)
        return None
    enderecos = [e.strip() for e in (valor or "").split(",") if e.strip()]
    if not enderecos:
        log.warning("Variable %s vazia ou ausente: falhas não vão gerar e-mail", VARIABLE_ALERTA_EMAIL)
        return None
    return enderecos


default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "email": _destinatarios(),
    "email_on_failure": True,
    "email_on_retry": False,
}
