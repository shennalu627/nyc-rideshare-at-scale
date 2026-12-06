#!/usr/bin/env bash
# Run this in Google Cloud Shell (console.cloud.google.com → the >_ icon). Cloud Shell has internet
# and gsutil already logged in. It streams each TLC file straight into your bucket, so nothing
# lands on your laptop.
#
#   bash setup/00_get_data_to_gcs.sh
#
set -euo pipefail

PROJECT=$(gcloud config get-value project)
BUCKET=${BUCKET:-"${PROJECT}-nyc-rideshare"}     # change if you already have a course bucket
REGION=${REGION:-us-central1}
# Check-in slice: Dec+Jan around the toll, and the same months a year earlier (placebo).
MONTHS=${MONTHS:-"2023-12 2024-01 2024-12 2025-01"}
TLC=https://d37ci6vzurychx.cloudfront.net

echo "Project: $PROJECT   Bucket: gs://$BUCKET   Region: $REGION"
gsutil ls -b "gs://$BUCKET" >/dev/null 2>&1 || gsutil mb -l "$REGION" "gs://$BUCKET"

for m in $MONTHS; do
  f="fhvhv_tripdata_${m}.parquet"
  if gsutil -q stat "gs://$BUCKET/raw/fhvhv/$f"; then echo "skip $f (already there)"; continue; fi
  echo "downloading $f ..."
  curl -sSfL -A "Mozilla/5.0" "$TLC/trip-data/$f" | gsutil -q cp - "gs://$BUCKET/raw/fhvhv/$f"
done

curl -sSfL -A "Mozilla/5.0" "$TLC/misc/taxi_zone_lookup.csv" | gsutil -q cp - "gs://$BUCKET/raw/ref/taxi_zone_lookup.csv"

# Optional for the check-in, needed for the final: NOAA daily weather, Central Park station.
curl -sSfL "https://www.ncei.noaa.gov/access/services/data/v1?dataset=daily-summaries&stations=USW00094728&startDate=2019-01-01&endDate=2026-08-31&dataTypes=PRCP,SNOW,TMAX,TMIN&format=csv&units=standard" \
  | gsutil -q cp - "gs://$BUCKET/raw/ref/noaa_central_park_daily.csv" || echo "weather download failed — fine for now"

echo; gsutil du -sh "gs://$BUCKET/raw"; gsutil ls -l "gs://$BUCKET/raw/fhvhv/"
echo "export BUCKET=$BUCKET REGION=$REGION   # paste this before the next script"
