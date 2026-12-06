#!/usr/bin/env bash
# Run in Cloud Shell (or on your laptop with gcloud installed) after 01_run_on_dataproc.sh.
# Copies the small gold tables down, runs DuckDB EDA, and zips the results for your slides.
set -euo pipefail
: "${BUCKET:?export BUCKET first}"
pip install --user -q duckdb pandas matplotlib pyarrow

mkdir -p data/lake results
gsutil -m -q cp -r "gs://$BUCKET/lake/agg_zone_hour" "gs://$BUCKET/lake/dim_zone" "gs://$BUCKET/lake/cleaning_log" \
  "gs://$BUCKET/lake/profile_nulls" "gs://$BUCKET/lake/profile_dist" data/lake/
python3 eda/checkin_eda.py --lake data/lake --out results | tee results/console_output.txt

zip -qr results.zip results
echo "Done. In Cloud Shell run:  cloudshell download results.zip"
