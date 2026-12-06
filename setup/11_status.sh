#!/usr/bin/env bash
# Progress of the full-history workflow. Safe to run any time.
REGION=${REGION:-us-central1}
echo "=== Jobs (newest first) ==="
gcloud dataproc jobs list --region "$REGION" --limit 12 \
  --format="table(reference.jobId.slice(0:28).join(''), placement.clusterName, status.state, status.stateStartTime.date('%m-%d %H:%M'))"
echo; echo "=== Cluster ==="
gcloud dataproc clusters list --region "$REGION" --format="table(clusterName, status.state)" || true
if [ -n "${BUCKET:-}" ]; then
  echo; echo "=== Data in the bucket ==="
  echo "raw months: $(gsutil ls "gs://$BUCKET/raw/fhvhv/" 2>/dev/null | wc -l)"
  gsutil du -sh "gs://$BUCKET/raw/fhvhv" "gs://$BUCKET/lake/fact_trip" "gs://$BUCKET/lake/agg_zone_hour" 2>/dev/null
  echo "fact years done: $(gsutil ls "gs://$BUCKET/lake/fact_trip/" 2>/dev/null | grep -o 'year=[0-9]*' | tr '\n' ' ')"
fi
echo; echo "A failed step? See its log:  gcloud dataproc jobs describe <JOB_ID> --region $REGION   (driverOutputResourceUri)"
