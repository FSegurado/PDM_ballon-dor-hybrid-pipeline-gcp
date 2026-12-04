#!/usr/bin/env bash
# Frontend do ranking parcial Ballon d'Or 2027 (temporada 2026-27) no Cloud Run, privado (IAM).
# Uso (no Cloud Shell, na raiz do repositório):
#   bash infra/07_frontend.sh          # build + deploy (pode rodar mais de uma vez)
#   bash infra/07_frontend.sh abrir    # abre um proxy autenticado na porta 8081:
#                                      # Visualização na Web -> Mudar a porta -> 8081
set -euo pipefail
cd "$(dirname "$0")/.."
source infra/00_config.sh

FRONT_NAME="ballon-dor-front"
FRONT_PORT="${FRONT_PORT:-8081}"

if [[ "${1:-}" == "abrir" ]]; then
  echo "Proxy em http://localhost:${FRONT_PORT} (Ctrl + C para fechar)"
  exec gcloud run services proxy "${FRONT_NAME}" --region "${REGION}" --port "${FRONT_PORT}"
fi

AR_REPO="ballon-dor"
FRONT_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/${FRONT_NAME}:$(date +%Y%m%d-%H%M%S)"
SA_FRONT="ballon-dor-front@${PROJECT_ID}.iam.gserviceaccount.com"

echo "== 1/3 Conta de serviço: só lê a Gold"
gcloud iam service-accounts describe "${SA_FRONT}" >/dev/null 2>&1 \
  || gcloud iam service-accounts create ballon-dor-front --display-name "Frontend ranking 2027 (Cloud Run)"
gcloud projects add-iam-policy-binding "${PROJECT_ID}" --member "serviceAccount:${SA_FRONT}" \
  --role roles/bigquery.jobUser --condition None --quiet >/dev/null
# a view gold.ranking_tempo_real lê a silver: autorizada pelo dataViewer na gold + silver
for ds in gold silver; do
  bq --location "${BQ_LOCATION}" --project_id "${PROJECT_ID}" query --use_legacy_sql=false \
    "GRANT \`roles/bigquery.dataViewer\` ON SCHEMA \`${PROJECT_ID}.${ds}\` TO 'serviceAccount:${SA_FRONT}'" >/dev/null
  echo "   ${ds}: roles/bigquery.dataViewer"
done

echo "== 2/3 Imagem (Cloud Build)"
gcloud builds submit --config frontend/cloudbuild.yaml --substitutions "_IMAGE=${FRONT_IMAGE}" .

echo "== 3/3 Cloud Run (privado)"
gcloud run deploy "${FRONT_NAME}" --region "${REGION}" --image "${FRONT_IMAGE}" \
  --service-account "${SA_FRONT}" --no-allow-unauthenticated --memory 512Mi --min-instances 0 --max-instances 1 \
  --set-env-vars "GOOGLE_CLOUD_PROJECT=${PROJECT_ID}"

echo
echo "Pronto. Para abrir: bash infra/07_frontend.sh abrir  ->  Visualização na Web -> porta ${FRONT_PORT}"
