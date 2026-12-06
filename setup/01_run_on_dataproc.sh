#!/usr/bin/env bash
# Run in Cloud Shell from the project folder (upload the zip, unzip, cd into it):
#   export BUCKET=...  REGION=us-central1
#   bash setup/01_run_on_dataproc.sh
#
# Creates a small cluster that DELETES ITSELF after 30 idle minutes (protects your credits),
# runs both Spark jobs, and copies the small gold tables back for DuckDB.
set -euo pipefail
: "${BUCKET:?export BUCKET first}"
REGION=${REGION:-us-central1}
CLUSTER=${CLUSTER:-rideshare}
MONTHS=${MONTHS:-"2023-12,2024-01,2024-12,2025-01"}

if ! gcloud dataproc clusters describe "$CLUSTER" --region "$REGION" >/dev/null 2>&1; then
  gcloud dataproc clusters create "$CLUSTER" --region "$REGION" \
    --image-version 2.2-debian12 \
    --master-machine-type n2-standard-4 --master-boot-disk-size 100 \
    --num-workers 2 --worker-machine-type n2-standard-4 --worker-boot-disk-size 100 \
    --max-idle 30m
fi
# If you hit a CPU-quota error, use a single-node cluster instead:
#   gcloud dataproc clusters create $CLUSTER --region $REGION --single-node \
#     --master-machine-type n2-standard-8 --image-version 2.2-debian12 --max-idle 30m

time gcloud dataproc jobs submit pyspark spark/build_fact_trip.py --cluster "$CLUSTER" --region "$REGION" \
  -- --raw "gs://$BUCKET/raw/fhvhv" --zones "gs://$BUCKET/raw/ref/taxi_zone_lookup.csv" \
     --out "gs://$BUCKET/lake" --months "$MONTHS"

time gcloud dataproc jobs submit pyspark spark/build_agg.py --cluster "$CLUSTER" --region "$REGION" \
  -- --lake "gs://$BUCKET/lake"

gsutil du -sh "gs://$BUCKET/lake/*"
echo "Screenshot the two job pages in the Dataproc console (run time, stages) for your slides."
