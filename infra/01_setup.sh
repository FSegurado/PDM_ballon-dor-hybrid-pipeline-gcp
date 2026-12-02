#!/usr/bin/env bash
# Cria tudo o que a parte 2 precisa. Pode rodar mais de uma vez: o que já existe é mantido.
# Uso (no Cloud Shell, na raiz do repositório):  bash infra/01_setup.sh
set -euo pipefail
cd "$(dirname "$0")/.."
source infra/00_config.sh

echo "== 1/6 Ativando APIs"
gcloud services enable dataflow.googleapis.com compute.googleapis.com pubsub.googleapis.com \
  bigquery.googleapis.com storage.googleapis.com --project "${PROJECT_ID}"

echo "== 2/6 Tópico e subscription do Pub/Sub"
gcloud pubsub topics describe "${TOPIC}" --project "${PROJECT_ID}" >/dev/null 2>&1 \
  || gcloud pubsub topics create "${TOPIC}" --project "${PROJECT_ID}"
# a subscription precisa existir ANTES do produtor publicar: mensagens anteriores a ela se perdem
gcloud pubsub subscriptions describe "${SUBSCRIPTION}" --project "${PROJECT_ID}" >/dev/null 2>&1 \
  || gcloud pubsub subscriptions create "${SUBSCRIPTION}" --project "${PROJECT_ID}" \
       --topic "${TOPIC}" --ack-deadline 60 --message-retention-duration 1d

echo "== 3/6 Bucket temporário do Dataflow"
gcloud storage buckets describe "${BUCKET}" >/dev/null 2>&1 \
  || gcloud storage buckets create "${BUCKET}" --project "${PROJECT_ID}" --location "${REGION}" \
       --uniform-bucket-level-access

echo "== 4/6 Conta de serviço do job e permissões"
gcloud iam service-accounts describe "${SA_EMAIL}" --project "${PROJECT_ID}" >/dev/null 2>&1 \
  || gcloud iam service-accounts create "${SA_NAME}" --project "${PROJECT_ID}" \
       --display-name "Dataflow streaming Ballon d'Or"
for role in roles/dataflow.worker roles/pubsub.subscriber roles/pubsub.viewer \
            roles/bigquery.dataEditor; do
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" --member "serviceAccount:${SA_EMAIL}" \
    --role "${role}" --condition None --quiet >/dev/null
  echo "   ${role}"
done
# A4: remove acesso amplo ao Storage no nível do projeto (se existir de versões anteriores)
gcloud projects remove-iam-policy-binding "${PROJECT_ID}" --member "serviceAccount:${SA_EMAIL}" \
  --role roles/storage.objectAdmin --quiet >/dev/null 2>&1 || true
# A4: storage.objectAdmin apenas no bucket temporário do Dataflow
gcloud storage buckets add-iam-policy-binding "${BUCKET}" --member "serviceAccount:${SA_EMAIL}" \
  --role roles/storage.objectAdmin --quiet >/dev/null
echo "   roles/storage.objectAdmin (só em ${BUCKET})"
# A4 / C8: run.invoker apenas no serviço ballon-dor-api (para a inferência no streaming)
API_NAME="${API_NAME:-ballon-dor-api}"
if gcloud run services describe "${API_NAME}" --region "${REGION}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud run services add-iam-policy-binding "${API_NAME}" --region "${REGION}" --project "${PROJECT_ID}" \
    --member "serviceAccount:${SA_EMAIL}" --role roles/run.invoker --quiet >/dev/null
  echo "   roles/run.invoker (só no serviço ${API_NAME})"
else
  echo "   AVISO: serviço ${API_NAME} ainda não existe; rode bash infra/01_setup.sh de novo após publicar a API."
fi

echo "== 5/6 Tabelas e views do streaming no BigQuery"
run_sql sql/01_tables.sql
run_sql sql/02_views.sql

echo "== 6/6 View híbrida batch + streaming"
if bq --project_id "${PROJECT_ID}" show silver.player_season >/dev/null 2>&1; then
  run_sql sql/04_hybrid_view.sql
else
  echo "   silver.player_season (Silver batch do T1) ainda não existe neste projeto."
  echo "   Rode os notebooks do T1 e depois: bq query --use_legacy_sql=false < sql/04_hybrid_view.sql"
fi

echo
echo "Pronto. Próximo passo: bash infra/02_run_pipeline.sh"
