#!/usr/bin/env bash
# Parte 5 (orquestração): Airflow numa VM do Compute Engine, sem IP público, acesso só por túnel IAP.
# Cria a conta de serviço `airflow-orquestrador`, o Cloud NAT (a VM precisa baixar pacotes e falar com o
# Gmail), a VM `airflow` (e2-medium) e deixa o Airflow rodando como serviço systemd.
# Pode rodar mais de uma vez: o que já existe é mantido.
#
# Uso (no Cloud Shell, na raiz do repositório):
#   ALERTA_EMAIL=quem-recebe@exemplo.com SMTP_USER=quem-envia@gmail.com bash infra/06_airflow.sh
#   bash infra/06_airflow.sh smtp      # grava a senha de app do Gmail na VM (pede no terminal, sem eco)
#   bash infra/06_airflow.sh ligar     # liga a VM antes de testar ou de apresentar
#   bash infra/06_airflow.sh parar     # PARA a VM (parada, só o disco cobra). Faça isso ao terminar de testar
#   bash infra/06_airflow.sh status    # estado da VM e do serviço
#   bash infra/06_airflow.sh af dags list   # roda o CLI do Airflow dentro da VM (ex.: af dags trigger ingestao_e_gold)
#   bash infra/06_airflow.sh logs ingestao_e_gold snapshot_novo   # log da última tentativa da tarefa
#   bash infra/06_airflow.sh tunel     # abre a interface em http://localhost:8080 (Ctrl+C fecha)
#
# Variáveis opcionais: ZONE, REPO_URL, REPO_BRANCH (padrão main), ALERTA_EMAIL, SMTP_USER.
# Nenhuma senha passa por este script, pelo repositório ou pelos metadados da VM.
set -euo pipefail
cd "$(dirname "$0")/.."
source infra/00_config.sh

AIRFLOW_VERSION="2.11.2"          # versão fixa; o arquivo de constraints oficial é o dessa versão
VM="airflow"
ZONE="${ZONE:-${REGION}-a}"
AF_SA_NAME="airflow-orquestrador"
AF_SA="${AF_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
REPO_URL="${REPO_URL:-https://github.com/FSegurado/PDM_ballon-dor-hybrid-pipeline-gcp.git}"
REPO_BRANCH="${REPO_BRANCH:-main}"
API_NAME="ballon-dor-api"
ALERTA_EMAIL="${ALERTA_EMAIL:-}"
SMTP_USER="${SMTP_USER:-}"
ROUTER="airflow-router"
NAT="airflow-nat"

ssh_vm() { gcloud compute ssh "${VM}" --zone "${ZONE}" --tunnel-through-iap --project "${PROJECT_ID}" "$@"; }

case "${1:-criar}" in
  ligar)  gcloud compute instances start "${VM}" --zone "${ZONE}" --project "${PROJECT_ID}"; exit 0 ;;
  parar)  gcloud compute instances stop  "${VM}" --zone "${ZONE}" --project "${PROJECT_ID}"; exit 0 ;;
  status)
    gcloud compute instances describe "${VM}" --zone "${ZONE}" --project "${PROJECT_ID}" --format 'value(status)'
    ssh_vm --command 'systemctl is-active airflow postgresql; sudo journalctl -u airflow -n 5 --no-pager'
    exit 0 ;;
  af)
    shift   # o que vem depois de `af` vai para o CLI do Airflow na VM, com o mesmo ambiente do serviço
    # cada argumento viaja em base64 (com um "_" na frente, para o argumento vazio não sumir):
    # aceita JSON, espaços e valor vazio sem brigar com as aspas do ssh
    B64=""; for a in "$@"; do B64+="$(printf '_%s' "$a" | base64 -w0) "; done
    REMOTE='set -a; source /etc/airflow/airflow.env; set +a; A=(); for b in $B64; do s="$(echo $b | base64 -d)"; A+=("${s#_}"); done; exec /opt/airflow/.venv-airflow/bin/airflow "${A[@]}"'
    ssh_vm --command "sudo -u airflow B64='${B64}' bash -c '${REMOTE}'"
    exit 0 ;;
  logs)   # bash infra/06_airflow.sh logs <dag_id> <task_id>: últimas linhas do log mais recente da tarefa
    ssh_vm --command "sudo bash -c 'tail -n 40 \$(ls -t /opt/airflow/home/logs/dag_id=${2:?dag_id}/run_id=*/task_id=${3:?task_id}/*.log | head -1)'"
    exit 0 ;;
  tunel)
    echo "Interface em http://localhost:8080 (no Cloud Shell: Visualização na Web, porta 8080). Usuário: admin."
    echo "Senha: gcloud compute ssh ... --command 'sudo cat /opt/airflow/home/standalone_admin_password.txt'"
    ssh_vm -- -L 8080:localhost:8080
    exit 0 ;;
  smtp)
    # a senha de app do Gmail vai só para /etc/airflow/smtp.env na VM (modo 600, dono root)
    read -r -s -p "Senha de app do Gmail (não aparece na tela): " SENHA; echo
    SENHA="$(printf '%s' "${SENHA}" | LC_ALL=C tr -cd 'A-Za-z0-9')"   # o Google mostra a senha em blocos com espaços
    [[ -n "${SENHA}" ]] || { echo "ERRO: senha vazia" >&2; exit 1; }
    echo "recebida: ${#SENHA} caracteres (a senha de app do Gmail tem 16)"
    printf 'AIRFLOW__SMTP__SMTP_PASSWORD=%s\n' "${SENHA}" \
      | ssh_vm --command 'sudo install -d -m 755 /etc/airflow && sudo sh -c "umask 077 && cat > /etc/airflow/smtp.env" && sudo systemctl restart airflow'
    unset SENHA
    echo "Senha gravada em /etc/airflow/smtp.env na VM e Airflow reiniciado."
    exit 0 ;;
  criar) ;;
  *) echo "Uso: bash infra/06_airflow.sh [criar|smtp|ligar|parar|status|tunel|logs|af ...]" >&2; exit 1 ;;
esac

[[ -n "${ALERTA_EMAIL}" ]] || echo "AVISO: ALERTA_EMAIL vazio; a Variable alerta_email ficará vazia e falhas não mandarão e-mail."
[[ -n "${SMTP_USER}" ]]    || echo "AVISO: SMTP_USER vazio; o envio por SMTP não vai funcionar até você definir o remetente."

echo "== 1/6 APIs"
gcloud services enable compute.googleapis.com iap.googleapis.com run.googleapis.com \
  bigquery.googleapis.com dataflow.googleapis.com storage.googleapis.com --project "${PROJECT_ID}"

echo "== 2/6 Conta de serviço ${AF_SA_NAME} e permissões (sem chave JSON: a VM usa a conta dela)"
gcloud iam service-accounts describe "${AF_SA}" --project "${PROJECT_ID}" >/dev/null 2>&1 \
  || gcloud iam service-accounts create "${AF_SA_NAME}" --project "${PROJECT_ID}" \
       --display-name "Airflow orquestrador (VM airflow)"
bind() { gcloud projects add-iam-policy-binding "${PROJECT_ID}" --member "serviceAccount:${AF_SA}" \
  --role "$1" --condition None --quiet >/dev/null; echo "   projeto: $1"; }
bind roles/run.developer        # executar o job producer-fbref e ler as execuções
bind roles/bigquery.jobUser     # rodar o CALL
bind roles/dataflow.viewer      # o DAG de saúde olha o job do Dataflow
# C8: run.invoker só no serviço da API, nunca no projeto
gcloud run services add-iam-policy-binding "${API_NAME}" --region "${REGION}" --project "${PROJECT_ID}" \
  --member "serviceAccount:${AF_SA}" --role roles/run.invoker --quiet >/dev/null
echo "   serviço ${API_NAME}: roles/run.invoker"
# BigQuery por dataset (GRANT é idempotente). O CALL de gold.sp_ranking_parcial_2027 refaz tabelas da Gold
# e lê a Silver (silver.player_season_hybrid e as views por trás dela), por isso a leitura na Silver.
bq --location "${BQ_LOCATION}" --project_id "${PROJECT_ID}" query --use_legacy_sql=false --quiet \
  "GRANT \`roles/bigquery.dataEditor\`, \`roles/bigquery.dataViewer\` ON SCHEMA \`${PROJECT_ID}.gold\` TO 'serviceAccount:${AF_SA}'" >/dev/null
bq --location "${BQ_LOCATION}" --project_id "${PROJECT_ID}" query --use_legacy_sql=false --quiet \
  "GRANT \`roles/bigquery.dataViewer\` ON SCHEMA \`${PROJECT_ID}.silver\` TO 'serviceAccount:${AF_SA}'" >/dev/null
# a view gold.qualidade_streaming (qualidade_dados do saude_servicos) conta brutos e rejeitados na Bronze
bq --location "${BQ_LOCATION}" --project_id "${PROJECT_ID}" query --use_legacy_sql=false --quiet \
  "GRANT \`roles/bigquery.dataViewer\` ON SCHEMA \`${PROJECT_ID}.bronze\` TO 'serviceAccount:${AF_SA}'" >/dev/null
echo "   dataset gold: dataEditor + dataViewer; datasets silver e bronze: dataViewer"
# bucket de dados: o DAG lê o snapshot (generation) e o CALL regrava as estatísticas da API em
# models/ballon_dor_btree/ com EXPORT DATA ... overwrite=true, o que exige apagar objetos (objectAdmin).
gcloud storage buckets add-iam-policy-binding "gs://${DATA_BUCKET}" --member "serviceAccount:${AF_SA}" \
  --role roles/storage.objectAdmin --quiet >/dev/null
echo "   bucket gs://${DATA_BUCKET}: roles/storage.objectAdmin"

echo "== 3/6 Rede: regra do túnel IAP e Cloud NAT (a VM não tem IP público)"
gcloud compute firewall-rules describe airflow-allow-iap-ssh --project "${PROJECT_ID}" >/dev/null 2>&1 \
  || gcloud compute firewall-rules create airflow-allow-iap-ssh --project "${PROJECT_ID}" --network default \
       --direction INGRESS --allow tcp:22 --source-ranges 35.235.240.0/20 --target-tags airflow
gcloud compute routers describe "${ROUTER}" --region "${REGION}" --project "${PROJECT_ID}" >/dev/null 2>&1 \
  || gcloud compute routers create "${ROUTER}" --region "${REGION}" --network default --project "${PROJECT_ID}"
gcloud compute routers nats describe "${NAT}" --router "${ROUTER}" --region "${REGION}" --project "${PROJECT_ID}" >/dev/null 2>&1 \
  || gcloud compute routers nats create "${NAT}" --router "${ROUTER}" --region "${REGION}" --project "${PROJECT_ID}" \
       --auto-allocate-nat-external-ips --nat-all-subnet-ip-ranges

echo "== 4/6 VM ${VM} (e2-medium, sem IP público, disco de 30 GB)"
if gcloud compute instances describe "${VM}" --zone "${ZONE}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
  echo "   a VM ${VM} já existe: só atualizo o script de instalação e os metadados (REPO_BRANCH, e-mails)"
  gcloud compute instances add-metadata "${VM}" --zone "${ZONE}" --project "${PROJECT_ID}"     --metadata "^|^repo-branch=${REPO_BRANCH}" --metadata-from-file startup-script=infra/06_airflow_vm_setup.sh
  echo "   para aplicar agora: gcloud compute ssh ${VM} --zone ${ZONE} --tunnel-through-iap --command 'sudo google_metadata_script_runner startup'"
else
  gcloud compute instances create "${VM}" --project "${PROJECT_ID}" --zone "${ZONE}" \
    --machine-type e2-medium --no-address --network default --tags airflow \
    --image-family debian-12 --image-project debian-cloud --boot-disk-size 30GB --boot-disk-type pd-balanced \
    --service-account "${AF_SA}" --scopes cloud-platform \
    --shielded-secure-boot --shielded-vtpm --shielded-integrity-monitoring \
    --metadata "^|^project-id=${PROJECT_ID}|data-bucket=${DATA_BUCKET}|alerta-email=${ALERTA_EMAIL}|smtp-user=${SMTP_USER}|repo-url=${REPO_URL}|repo-branch=${REPO_BRANCH}|airflow-version=${AIRFLOW_VERSION}|region=${REGION}" \
    --metadata-from-file startup-script=infra/06_airflow_vm_setup.sh
fi

echo "== 5/6 Instalação na VM (10 a 15 min na primeira vez)"
echo "   acompanhe com: gcloud compute instances get-serial-port-output ${VM} --zone ${ZONE} | grep startup-script | tail"
echo "== 6/6 Próximos passos"
cat <<EOF
   1) Senha de app do Gmail (nunca no repositório):  bash infra/06_airflow.sh smtp
   2) Interface do Airflow:                          bash infra/06_airflow.sh tunel
      (equivale a: gcloud compute ssh ${VM} --zone ${ZONE} --tunnel-through-iap -- -L 8080:localhost:8080)
   3) Senha do usuário admin: gcloud compute ssh ${VM} --zone ${ZONE} --tunnel-through-iap --command 'sudo cat /opt/airflow/home/standalone_admin_password.txt'
   4) CUSTO: ao terminar de testar, pare a VM:      bash infra/06_airflow.sh parar
EOF
