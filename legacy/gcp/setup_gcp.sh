#!/usr/bin/env bash
# Bootstrap Pub/Sub topic and deploy the ingestion Cloud Run service.
set -euo pipefail

: "${GCP_PROJECT_ID:?Set GCP_PROJECT_ID}"
: "${GCP_REGION:=us-central1}"

SERVICE_NAME="${SERVICE_NAME:-opensky-ingestion}"
TOPIC_ID="${PUBSUB_TOPIC_ID:-opensky-states}"
IMAGE="gcr.io/${GCP_PROJECT_ID}/${SERVICE_NAME}"

echo "Creating Pub/Sub topic: ${TOPIC_ID}"
gcloud pubsub topics create "${TOPIC_ID}" --project="${GCP_PROJECT_ID}" 2>/dev/null || true

echo "Building container image..."
gcloud builds submit ingestion \
  --tag "${IMAGE}" \
  --project="${GCP_PROJECT_ID}"

echo "Deploying Cloud Run service..."
gcloud run deploy "${SERVICE_NAME}" \
  --image "${IMAGE}" \
  --region "${GCP_REGION}" \
  --project="${GCP_PROJECT_ID}" \
  --platform managed \
  --no-allow-unauthenticated \
  --set-env-vars "GCP_PROJECT_ID=${GCP_PROJECT_ID},PUBSUB_TOPIC_ID=${TOPIC_ID}" \
  --memory 512Mi \
  --timeout 60s \
  --min-instances 0 \
  --max-instances 3

SA="$(gcloud run services describe "${SERVICE_NAME}" \
  --region "${GCP_REGION}" \
  --project "${GCP_PROJECT_ID}" \
  --format 'value(spec.template.spec.serviceAccountName)')"

echo "Granting Pub/Sub publisher to service account: ${SA}"
gcloud pubsub topics add-iam-policy-binding "${TOPIC_ID}" \
  --project="${GCP_PROJECT_ID}" \
  --member="serviceAccount:${SA}" \
  --role="roles/pubsub.publisher"

SERVICE_URL="$(gcloud run services describe "${SERVICE_NAME}" \
  --region "${GCP_REGION}" \
  --project "${GCP_PROJECT_ID}" \
  --format 'value(status.url)')"

echo ""
echo "Deployed: ${SERVICE_URL}"
echo "Schedule ingestion (every 10s for anonymous OpenSky; use 30s+ in production):"
echo "  gcloud scheduler jobs create http opensky-ingest \\"
echo "    --location=${GCP_REGION} \\"
echo "    --schedule='*/1 * * * *' \\"
echo "    --uri='${SERVICE_URL}/ingest' \\"
echo "    --http-method=POST \\"
echo "    --oidc-service-account-email=${SA} \\"
echo "    --oidc-token-audience=${SERVICE_URL}"
