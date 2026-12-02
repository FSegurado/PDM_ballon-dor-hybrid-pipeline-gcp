#!/usr/bin/env bash
# Partes 3 e 4: produtor no Cloud Run Job, modelo no Vertex AI Model Registry,
# procedure da Gold híbrida e API REST privada no Cloud Run.
# Pode rodar mais de uma vez (o que já existe é atualizado).
# A orquestração (disparo do job e CALL gold.sp_ranking_parcial_2027) fica no Airflow (DAG ingestao_e_gold).
# Uso (no Cloud Shell, na raiz do repositório):  bash infra/05_deploy_partes_3_4.sh
set -euo pipefail
cd "$(dirname "$0")/.."
source infra/00_config.sh

AR_REPO="ballon-dor"
TAG="$(date +%Y%m%d-%H%M%S)"
JOB_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/producer-job:${TAG}"
API_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/ballon-dor-api:${TAG}"
JOB_NAME_RUN="producer-fbref"
API_NAME="ballon-dor-api"
MODEL_NAME="ballon-dor-btree"
MODEL_GCS="gs://${DATA_BUCKET}/models/ballon_dor_btree/v1"
SA_JOB="producer-job@${PROJECT_ID}.iam.gserviceaccount.com"
SA_API="ballon-dor-api@${PROJECT_ID}.iam.gserviceaccount.com"

echo "== 1/6 APIs"
gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com \
  aiplatform.googleapis.com --project "${PROJECT_ID}"

echo "== 2/6 Artifact Registry"
gcloud artifacts repositories describe "${AR_REPO}" --location "${REGION}" >/dev/null 2>&1 \
  || gcloud artifacts repositories create "${AR_REPO}" --location "${REGION}" --repository-format docker

echo "== 3/6 Contas de serviço (mínimo necessário)"
mk_sa() { gcloud iam service-accounts describe "$1@${PROJECT_ID}.iam.gserviceaccount.com" >/dev/null 2>&1 \
  || gcloud iam service-accounts create "$1" --display-name "$2"; }
mk_sa producer-job "Produtor FBref (Cloud Run Job)"
mk_sa ballon-dor-api "API Ballon d'Or (Cloud Run)"
bind() { gcloud projects add-iam-policy-binding "${PROJECT_ID}" --member "serviceAccount:$1" \
  --role "$2" --condition None --quiet >/dev/null; echo "   $1 -> $2"; }
bind "${SA_JOB}" roles/pubsub.publisher
bind "${SA_JOB}" roles/storage.objectViewer
bind "${SA_API}" roles/aiplatform.viewer
bind "${SA_API}" roles/storage.objectViewer

echo "== 4/6 Gold híbrida e Vertex AI Model Registry (sem endpoint: não cobra por hora)"
# recria a procedure com o bucket deste projeto e roda o CALL: renova a Gold e as estatísticas
# da API (média/desvio por temporada), que a nova revisão da API lê na subida
run_sql sql/06_gold_hibrida.sql
if ! gcloud storage ls "${MODEL_GCS}/model/model.bst" >/dev/null 2>&1; then
  echo "   exportando o modelo do BigQuery (sql/08_export_modelo.sql)"
  run_sql sql/08_export_modelo.sql
fi
if [[ -z "$(gcloud ai models list --region "${REGION}" --filter "displayName=${MODEL_NAME}" --format 'value(name)' 2>/dev/null)" ]]; then
  gcloud ai models upload --region "${REGION}" --display-name "${MODEL_NAME}" \
    --artifact-uri "${MODEL_GCS}/model/" \
    --container-image-uri "us-docker.pkg.dev/vertex-ai/prediction/xgboost-cpu.1-7:latest" \
    --description "BQML BOOSTED_TREE_REGRESSOR gold.model_btree_ballon_dor exportado (treinado so no historico)." \
    --labels origem=bqml,trabalho=pdm
else
  echo "   modelo ${MODEL_NAME} já registrado"
fi

echo "== 5/6 Imagens (Cloud Build) e Cloud Run Job"
gcloud builds submit --config job/cloudbuild.yaml --substitutions "_IMAGE=${JOB_IMAGE}" .
gcloud builds submit --config api/cloudbuild.yaml --substitutions "_IMAGE=${API_IMAGE}" .

gcloud run jobs deploy "${JOB_NAME_RUN}" --region "${REGION}" --image "${JOB_IMAGE}" \
  --service-account "${SA_JOB}" --task-timeout 3600 --max-retries 1 --memory 1Gi \
  --set-env-vars "GOOGLE_CLOUD_PROJECT=${PROJECT_ID},CACHE_BUCKET=${DATA_BUCKET},CACHE_PREFIX=cache/,SEASON=2627,TOPIC=${TOPIC},DELAY=0.5"

# F3: o disparo agora é só do Airflow. Apaga os agendamentos das versões antigas, se ainda existirem,
# para o job e o CALL da Gold não rodarem duas vezes.
gcloud scheduler jobs delete producer-fbref-diario --location "${REGION}" --project "${PROJECT_ID}" --quiet \
  >/dev/null 2>&1 && echo "   Cloud Scheduler producer-fbref-diario apagado" || true
GOLD_CFG="$(bq ls --transfer_config --transfer_location "${BQ_LOCATION}" --project_id "${PROJECT_ID}" \
  --format json 2>/dev/null | python3 -c 'import json, sys
print(next((c["name"] for c in json.load(sys.stdin) if c.get("displayName") == "gold-hibrida-diaria"), ""))' \
  2>/dev/null || true)"
if [[ -n "${GOLD_CFG}" ]]; then
  bq rm -f --transfer_config "${GOLD_CFG}" && echo "   scheduled query gold-hibrida-diaria apagada"
fi

echo "== 6/6 API REST privada (Cloud Run)"
gcloud run deploy "${API_NAME}" --region "${REGION}" --image "${API_IMAGE}" \
  --service-account "${SA_API}" --no-allow-unauthenticated --memory 1Gi --min-instances 0 --max-instances 2 \
  --set-env-vars "GOOGLE_CLOUD_PROJECT=${PROJECT_ID},VERTEX_REGION=${REGION},VERTEX_MODEL=${MODEL_NAME}"

URL="$(gcloud run services describe "${API_NAME}" --region "${REGION}" --format 'value(status.url)')"
echo
echo "Pronto."
echo "  Job:        gcloud run jobs execute ${JOB_NAME_RUN} --region ${REGION}"
echo "  Orquestração: DAG ingestao_e_gold no Airflow (infra/06_airflow.sh)"
echo "  API:        curl -H \"Authorization: Bearer \$(gcloud auth print-identity-token)\" ${URL}/health"
