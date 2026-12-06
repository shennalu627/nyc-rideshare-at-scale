#!/usr/bin/env bash
# Launch the FULL pipeline as one Dataproc workflow that runs entirely on Google's side:
#   ingest every month -> clean/model 2025, 2024, 2026, 2023, 2022 -> gold tables
#   -> clean/model 2021, 2020, 2019 -> gold tables again (full history)
# The workflow creates its own cluster and DELETES it when it finishes or fails.
# This script returns in about a minute; you can close Cloud Shell afterwards.
#
#   export BUCKET=<your bucket> REGION=us-central1
#   bash setup/10_launch_full_history.sh
#   bash setup/11_status.sh            # any time later, to see progress
set -euo pipefail
: "${BUCKET:?export BUCKET first}"
REGION=${REGION:-us-central1}
ZONE=${ZONE:-us-central1-c}
START=${START:-2019-02}
END=${END:-$(date +%Y-%m)}
MASTER_TYPE=${MASTER_TYPE:-n2-standard-4}
WORKER_TYPE=${WORKER_TYPE:-n2-standard-8}
WORKERS=${WORKERS:-3}
CLUSTER=rideshare-full
cd "$(dirname "$0")/.."

echo "=== 1/4 Quota check (free trial: 4 external IPs, 32 CPUs) ==="
running=$(gcloud dataproc clusters list --region "$REGION" --format="value(clusterName)" 2>/dev/null || true)
if [ -n "$running" ]; then
  echo "A cluster is still running and uses quota: $running"
  echo "Delete it first:  gcloud dataproc clusters delete $running --region $REGION --quiet"; exit 1
fi
cpu_per() { case "$1" in *-standard-2) echo 2;; *-standard-4) echo 4;; *-standard-8) echo 8;; *-standard-16) echo 16;; *) echo 8;; esac; }
NEED_CPU=$(( $(cpu_per "$MASTER_TYPE") + WORKERS * $(cpu_per "$WORKER_TYPE") ))
NEED_IP=$(( 1 + WORKERS ))
gcloud compute regions describe "$REGION" --format=json > /tmp/region.json
gcloud compute project-info describe --format=json > /tmp/project.json
NEED_CPU=$NEED_CPU NEED_IP=$NEED_IP FAMILY=$(echo "$WORKER_TYPE" | cut -d- -f1 | tr a-z A-Z) python3 - <<'EOF'
import json, os, sys
q = {x["metric"]: x for x in json.load(open("/tmp/region.json"))["quotas"]}
q.update({x["metric"]: x for x in json.load(open("/tmp/project.json"))["quotas"] if x["metric"] == "CPUS_ALL_REGIONS"})
need = {"CPUS": int(os.environ["NEED_CPU"]), "CPUS_ALL_REGIONS": int(os.environ["NEED_CPU"]),
        f'{os.environ["FAMILY"]}_CPUS': int(os.environ["NEED_CPU"]), "IN_USE_ADDRESSES": int(os.environ["NEED_IP"])}
ok = True
for m, n in need.items():
    if m not in q: continue
    free = q[m]["limit"] - q[m]["usage"]
    print(f"  {m:18s} need {n:3d}  free {free:5.0f}  {'ok' if free >= n else 'NOT ENOUGH'}")
    ok &= free >= n
if not ok:
    print("Not enough quota. Try:  WORKERS=2 bash setup/10_launch_full_history.sh   or   WORKER_TYPE=e2-standard-8 ...")
    sys.exit(1)
EOF

echo "=== 2/4 Upload code to gs://$BUCKET/code/ ==="
gsutil -q cp spark/ingest.py spark/build_fact_trip.py spark/build_agg.py "gs://$BUCKET/code/"

# The check-in wrote these small tables in an older single-file layout; clear them so the new
# per-month layout is clean (the trip files in raw/ are kept and reused).
for t in cleaning_log profile_nulls profile_dist dim_zone agg_zone_hour; do
  gsutil -m -q rm -r "gs://$BUCKET/lake/$t" 2>/dev/null || true
done

echo "=== 3/4 Write the workflow ==="
B=$BUCKET
fact() { # year, prerequisite step
cat <<EOF
- stepId: fact-$1
  prerequisiteStepIds: [$2]
  pysparkJob:
    mainPythonFileUri: gs://$B/code/build_fact_trip.py
    args: [--raw, gs://$B/raw/fhvhv, --zones, gs://$B/raw/ref/taxi_zone_lookup.csv, --out, gs://$B/lake, --year, '$1']
EOF
}
agg() { # stepId, prerequisite
cat <<EOF
- stepId: $1
  prerequisiteStepIds: [$2]
  pysparkJob:
    mainPythonFileUri: gs://$B/code/build_agg.py
    args: [--lake, gs://$B/lake]
EOF
}
{
cat <<EOF
jobs:
- stepId: ingest
  pysparkJob:
    mainPythonFileUri: gs://$B/code/ingest.py
    args: [--bucket, $B, --start, '$START', --end, '$END']
EOF
fact 2025 ingest
fact 2024 fact-2025
fact 2026 fact-2024
fact 2023 fact-2026
fact 2022 fact-2023
agg agg-2022-onward fact-2022
fact 2021 agg-2022-onward
fact 2020 fact-2021
fact 2019 fact-2020
agg agg-full-history fact-2019
cat <<EOF
placement:
  managedCluster:
    clusterName: $CLUSTER
    config:
      gceClusterConfig:
        zoneUri: $ZONE
        internalIpOnly: false     # image 2.2 defaults to internal-only, which blocks downloading from TLC
      masterConfig:
        numInstances: 1
        machineTypeUri: $MASTER_TYPE
        diskConfig:
          bootDiskSizeGb: 100
      workerConfig:
        numInstances: $WORKERS
        machineTypeUri: $WORKER_TYPE
        diskConfig:
          bootDiskSizeGb: 300
      softwareConfig:
        imageVersion: 2.2-debian12
EOF
} > /tmp/workflow.yaml
cp /tmp/workflow.yaml setup/workflow_generated.yaml
echo "  wrote setup/workflow_generated.yaml ($(grep -c stepId /tmp/workflow.yaml) steps, $START to $END, $WORKERS x $WORKER_TYPE)"

echo "=== 4/4 Start it (asynchronous) ==="
gcloud dataproc workflow-templates instantiate-from-file --file /tmp/workflow.yaml --region "$REGION" --async
echo
echo "Started. It runs for several hours on Google's side and deletes its cluster at the end."
echo "Check progress any time:  bash setup/11_status.sh"
