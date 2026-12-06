#!/usr/bin/env bash
# MongoDB Atlas step, in Cloud Shell (about 5 minutes):
#   1) load the 261 zone documents, synonyms, effects and the SQL check into Atlas
#   2) create the Atlas Search index (zone names, nicknames, typos)
#   3) answer the "ask it twice" question in MQL and compare it with SQL
#   4) run the search demo and write the AI-check answer key (mcp/ai_check_key.md)
#
#   export MONGODB_URI='mongodb+srv://...'   <- type it in the shell only; never put it in a file
#   export BUCKET=...                        <- only needed if results_final/ is not here
#   bash setup/30_mongo.sh
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -z "${MONGODB_URI:-}" ]; then
  echo "MONGODB_URI is not set. Run:  export MONGODB_URI='mongodb+srv://USER:PASSWORD@cluster0....mongodb.net/'"; exit 1
fi
RES=${RES:-results_final}

echo "=== 1/6 Python packages ==="
pip install --user -q pymongo streamlit pydeck altair pandas pyshp pyproj shapely 2>&1 | grep -v -i "already satisfied\|warning" || true

echo "=== 2/6 Results files ==="
if [ ! -f "$RES/zone_docs.jsonl" ]; then
  : "${BUCKET:?results_final/ is missing here; export BUCKET so it can be copied from GCS}"
  mkdir -p "$RES"; gsutil -m -q rsync -r "gs://$BUCKET/results_final" "$RES"
fi
python3 analysis/event_study.py --results "$RES" > /dev/null   # refresh the drift-adjusted effects + charts
echo "zone docs: $(wc -l < "$RES/zone_docs.jsonl"); effects: $(($(wc -l < "$RES/headline_effects.csv") - 1)) rows"

echo "=== 3/6 Taxi-zone outlines for the map (TLC shapefile) ==="
SHP=/tmp/taxi_zones.zip
[ -s "$SHP" ] || curl -sSfL --retry 3 -o "$SHP" https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip \
  || { echo "could not download the shapefile; the app will show a ranked chart instead of the map"; SHP=""; }

echo "=== 4/6 Load into MongoDB Atlas + Atlas Search index ==="
python3 mongo/load_to_atlas.py --results "$RES" ${SHP:+--shapes "$SHP"}

echo "=== 5/6 Ask it twice (SQL vs MQL) ==="
python3 mongo/ask_it_twice.py --results "$RES"

echo "=== 6/6 Atlas Search demo + AI-check answer key ==="
python3 mongo/search_demo.py
python3 mcp/ai_check.py
echo
echo "Next: start the app with"
echo "  python3 -m streamlit run app/streamlit_app.py --server.port 8080 --server.headless true --server.enableCORS false --server.enableXsrfProtection false"
echo "then Web Preview (top right of Cloud Shell) > Preview on port 8080."
