#!/usr/bin/env bash
# Roda DENTRO da VM `airflow`, como root, a cada boot (é o startup-script do infra/06_airflow.sh).
# Idempotente: o que já está instalado é mantido; o git pull e as Variables são atualizados a cada boot.
# Log: /var/log/airflow-setup.log na VM, ou gcloud compute instances get-serial-port-output airflow | grep startup-script
# Parâmetros (não secretos) vêm dos metadados da VM. A senha do SMTP NÃO passa por aqui:
# ela fica só em /etc/airflow/smtp.env (criado por `bash infra/06_airflow.sh smtp`).
set -euo pipefail
exec > >(tee -a /var/log/airflow-setup.log) 2>&1

md() { curl -fs -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1" || true; }
PROJECT_ID="$(md project-id)"
DATA_BUCKET="$(md data-bucket)"
ALERTA_EMAIL="$(md alerta-email)"
SMTP_USER="$(md smtp-user)"
REPO_URL="$(md repo-url)"
REPO_BRANCH="$(md repo-branch)"
AIRFLOW_VERSION="$(md airflow-version)"
AF=/opt/airflow
VENV="${AF}/.venv-airflow"      # venv só do Airflow: ele e o Apache Beam brigam nas dependências
REPO_DIR="${AF}/repo"
echo "inicio: projeto=${PROJECT_ID} bucket=${DATA_BUCKET} airflow=${AIRFLOW_VERSION} branch=${REPO_BRANCH}"

# --- 1. pacotes do sistema, usuário e banco -----------------------------------------------------------
export DEBIAN_FRONTEND=noninteractive
if ! command -v psql >/dev/null || ! python3 -m venv --help >/dev/null 2>&1; then
  apt-get update -qq
  apt-get install -y -qq python3-venv python3-dev build-essential git postgresql >/dev/null
fi
id airflow >/dev/null 2>&1 || useradd --system --create-home --home-dir "${AF}" --shell /bin/bash airflow
systemctl enable --now postgresql >/dev/null
# Postgres local (socket, sem senha): com SQLite o Airflow só roda 1 tarefa por vez, e o job do producer leva minutos
sudo -u postgres psql -tAc "SELECT 1 FROM pg_roles WHERE rolname='airflow'" | grep 1 >/dev/null \
  || sudo -u postgres createuser airflow
sudo -u postgres psql -tAc "SELECT 1 FROM pg_database WHERE datname='airflow'" | grep 1 >/dev/null \
  || sudo -u postgres createdb -O airflow airflow

# --- 2. Airflow em venv próprio, com versão fixa e o arquivo de constraints oficial ----------------------
PYVER="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINTS="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYVER}.txt"
if [[ ! -x "${VENV}/bin/airflow" ]] || [[ "$("${VENV}/bin/airflow" version 2>/dev/null | tail -1)" != "${AIRFLOW_VERSION}" ]]; then
  echo "instalando apache-airflow ${AIRFLOW_VERSION} (python ${PYVER})"
  sudo -u airflow python3 -m venv "${VENV}"
  sudo -u airflow "${VENV}/bin/pip" install --quiet --upgrade pip
  sudo -u airflow "${VENV}/bin/pip" install --quiet "apache-airflow[google,postgres]==${AIRFLOW_VERSION}" --constraint "${CONSTRAINTS}"
fi

# --- 3. DAGs: clone do repositório (público) e git pull ---------------------------------------------------
if [[ ! -d "${REPO_DIR}/.git" ]]; then
  sudo -u airflow git clone --quiet --branch "${REPO_BRANCH}" "${REPO_URL}" "${REPO_DIR}"
fi
sudo -u airflow git -C "${REPO_DIR}" fetch --quiet origin "${REPO_BRANCH}"
sudo -u airflow git -C "${REPO_DIR}" checkout --quiet "${REPO_BRANCH}"
sudo -u airflow git -C "${REPO_DIR}" pull --quiet --ff-only origin "${REPO_BRANCH}" || echo "AVISO: git pull falhou"

# --- 4. configuração (nada secreto; a senha do SMTP fica em /etc/airflow/smtp.env) ------------------------
install -d -m 755 /etc/airflow
cat > /etc/airflow/airflow.env <<EOF
AIRFLOW_HOME=${AF}/home
AIRFLOW__CORE__DAGS_FOLDER=${REPO_DIR}/dags
AIRFLOW__CORE__LOAD_EXAMPLES=False
AIRFLOW__CORE__EXECUTOR=LocalExecutor
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow@/airflow?host=/var/run/postgresql
AIRFLOW__WEBSERVER__WEB_SERVER_HOST=127.0.0.1
AIRFLOW__WEBSERVER__WORKERS=2
AIRFLOW__WEBSERVER__DEFAULT_UI_TIMEZONE=America/Sao_Paulo
AIRFLOW__WEBSERVER__EXPOSE_CONFIG=False
AIRFLOW__CORE__PARALLELISM=8
# google-auth 2.49 (do constraints) quebra em google.auth.default() na VM ('Request' sem 'session') quando o
# servidor de metadados oferece mTLS; desligar o mTLS do metadados resolve e não afeta o acesso às APIs
GCE_METADATA_MTLS_MODE=none
AIRFLOW__SMTP__SMTP_HOST=smtp.gmail.com
AIRFLOW__SMTP__SMTP_PORT=587
AIRFLOW__SMTP__SMTP_STARTTLS=True
AIRFLOW__SMTP__SMTP_SSL=False
AIRFLOW__SMTP__SMTP_USER=${SMTP_USER}
AIRFLOW__SMTP__SMTP_MAIL_FROM=${SMTP_USER}
EOF
chmod 644 /etc/airflow/airflow.env
install -d -o airflow -g airflow "${AF}/home"

# comando do Airflow com o mesmo ambiente do serviço
af() { sudo -u airflow bash -c "set -a; source /etc/airflow/airflow.env; set +a; export PATH=${VENV}/bin:\$PATH; exec ${VENV}/bin/airflow \"\$@\"" _ "$@"; }

af db migrate >/dev/null
af variables set project_id "${PROJECT_ID}" >/dev/null
af variables set data_bucket "${DATA_BUCKET}" >/dev/null
[[ -z "${ALERTA_EMAIL}" ]] || af variables set alerta_email "${ALERTA_EMAIL}" >/dev/null
af variables get alerta_email >/dev/null 2>&1 || af variables set alerta_email "" >/dev/null
af variables get ultimo_snapshot >/dev/null 2>&1 || af variables set ultimo_snapshot "" >/dev/null

# --- 5. systemd: Airflow volta sozinho depois de reboot ou de uma parada da VM -----------------------------
cat > /etc/systemd/system/airflow.service <<EOF
[Unit]
Description=Apache Airflow (standalone)
After=network-online.target postgresql.service
Wants=network-online.target

[Service]
User=airflow
WorkingDirectory=${AF}
# o standalone chama `airflow` pelo PATH para subir scheduler, webserver e triggerer
Environment=PATH=${VENV}/bin:/usr/local/bin:/usr/bin:/bin
EnvironmentFile=/etc/airflow/airflow.env
EnvironmentFile=-/etc/airflow/smtp.env
ExecStart=${VENV}/bin/airflow standalone
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF
# git pull a cada 5 min: o DAG novo que entrar na branch chega sozinho
cat > /etc/systemd/system/airflow-git-pull.service <<EOF
[Unit]
Description=git pull dos DAGs do Airflow

[Service]
Type=oneshot
User=airflow
ExecStart=/usr/bin/git -C ${REPO_DIR} pull --ff-only origin ${REPO_BRANCH}
EOF
cat > /etc/systemd/system/airflow-git-pull.timer <<EOF
[Unit]
Description=git pull dos DAGs a cada 5 min

[Timer]
OnBootSec=2min
OnUnitActiveSec=5min

[Install]
WantedBy=timers.target
EOF
systemctl daemon-reload
systemctl enable airflow.service airflow-git-pull.timer >/dev/null
systemctl restart airflow.service
systemctl start airflow-git-pull.timer
echo "fim: airflow ativo=$(systemctl is-active airflow)"
