#!/usr/bin/env bash
# Final analysis in Cloud Shell: copy the small gold layer down (about 1.8 GB), run DuckDB, zip the results.
#   export BUCKET=... ; bash setup/20_run_analysis.sh      (about 10-20 minutes)
set -euo pipefail
: "${BUCKET:?export BUCKET first}"
cd "$(dirname "$0")/.."
free_gb() { df -Pk "$1" | awk 'NR==2 {print int($4/1048576)}'; }
D=/tmp/finaldata; [ "$(free_gb /tmp)" -ge 4 ] || D=$HOME/finaldata
echo "=== 1/3 Python packages ==="
pip install --user -q duckdb pandas matplotlib pyarrow 2>&1 | grep -v "already satisfied" || true
echo "=== 2/3 Copy gold layer and reference files to $D ==="
mkdir -p "$D/lake" "$D/ref"
for t in agg_zone_hour dim_zone cleaning_log profile_nulls profile_dist; do
  mkdir -p "$D/lake/$t"; gsutil -m -q rsync -r "gs://$BUCKET/lake/$t" "$D/lake/$t"
done
gsutil -q cp "gs://$BUCKET/raw/ref/noaa_central_park_daily.csv" "$D/ref/"
du -sh "$D/lake"
echo "=== 3/3 Analysis ==="
mkdir -p results_final
python3 analysis/final_analysis.py --lake "$D/lake" --ref "$D/ref" --out results_final 2>&1 | tee results_final/console_output.txt
gsutil -m -q rsync -r results_final "gs://$BUCKET/results_final"
rm -f results_final.zip && zip -qr results_final.zip results_final
echo; echo "Done. Download:  cloudshell download ~/nyc-rideshare-at-scale/results_final.zip"
