# NYC Rideshare at Scale: who paid Manhattan’s $1.50?

ADSP 32030 Scalable Data Systems and AI Pipelines · final project · Xunan (Shenna) Lu

## The problem

Since January 5, 2025, every Uber or Lyft trip that touches Manhattan below 60th Street carries a
$1.50 congestion toll. **Did that toll land on riders, on drivers or on the platforms?**

**Who needs the answer:** NYC Taxi and Limousine Commission (TLC) and MTA policy staff. TLC sets the
minimum pay formula for drivers. The MTA runs congestion pricing and raises the car toll again in 2028.
Official dashboards count vehicles entering the zone; they do not say who pays for a rideshare trip.
Every TLC trip record does: what the rider paid, what the driver got and, from 2025, the toll.

**What a good answer changes:** if drivers absorb the toll, TLC needs a pass-through rule in its pay
formula. If riders pay it, the toll works as designed: a price on driving into the zone.

## Answer (2025, per toll-zone trip, after removing the normal yearly drift of 2023–24)

| | Uber | Lyft |
|---|---|---|
| Toll charged | +$1.44 | +$1.42 |
| Rider pays (excl. tip) | **+$2.71 (beyond noise)** | +$1.14 |
| Base fare | +$1.19 | −$0.18 |
| Driver pay per trip | +$0.88 | −$0.67 |
| Driver pay per hour on a trip | **+$3.55 (beyond noise)** | +$1.61 |
| Platform keeps (fare − driver pay) | +$0.31 | +$0.49; take rate **+2.8 pts (beyond noise)** |
| Trip speed | +0.48 mph (just under 2 sd) | **+0.33 mph (beyond noise)** |
| Toll-zone trips | −0.6% | −7% |

“Beyond noise” = more than 2 standard deviations of the same change in the 24 no-toll months
(2023–2024). Unmarked rows are within normal noise. Each number is the 2025 average of the monthly
year-over-year change in the toll-zone-minus-rest-of-city gap, minus the 2023–24 average of the same
(the `effects` collection in MongoDB holds the raw change, drift, effect and noise for every metric).

**Riders paid the toll.** For Uber, the $1.27 above the $1.44 toll is only 1.5 sd, so “riders paid more than the toll” is not supported; Claude flagged this when its answers were checked (`mcp/ai_check.md`). **Drivers did not lose:** pay
per trip did not move beyond noise, and because toll-zone trips got faster right after the toll, Uber
drivers earn more per hour on a trip. **The platforms’ cut did not move beyond noise,** except Lyft’s
take rate. Trip volume held. In 2026 Uber returns to its normal trend (a one-time step); Lyft’s
toll-zone trips fall about 25% with higher fares, a Lyft-specific change rather than the toll, which
was in place in both years.

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    T[TLC high-volume FHV trips<br/>92 monthly Parquet files]
    Z[TLC taxi zones<br/>lookup + shapefile]
    W[NOAA daily weather<br/>Central Park]
  end
  subgraph Spark["Spark on Dataproc (workflow, cluster auto-deleted)"]
    I[ingest.py<br/>parallel download]
    F[build_fact_trip.py<br/>pinned schema, 8 rules, de-dup]
    A[build_agg.py<br/>sums at zone-hour grain]
  end
  subgraph GCS["Google Cloud Storage · Parquet lake"]
    R[(raw / bronze<br/>39 GiB)]
    FT[(fact_trip / silver<br/>70 GiB, 1.58B rows)]
    G[(agg_zone_hour / gold<br/>48.8M rows, 1.7 GiB)]
  end
  D[DuckDB in Cloud Shell<br/>checks, EDA, event study,<br/>SQL side of ask-it-twice]
  M[(MongoDB Atlas<br/>261 zone documents<br/>+ Atlas Search, MQL side)]
  S[Streamlit app<br/>charts, map, zone search]
  C[Claude Desktop<br/>MongoDB MCP server, read-only]
  T & Z & W --> I --> R --> F --> FT --> A --> G --> D --> M
  M --> S
  M --> C
```

| Stage | Tool (class tools in bold) | Job, and why this tool |
|---|---|---|
| Ingest | **Spark** on Dataproc | Downloads 92 months in parallel straight into GCS |
| Clean + model | **Spark** on Dataproc | 1.67B rows, 70 GiB clean table: too big for one machine, so scale out over 3 workers |
| Aggregate | **Spark** | Sums to date × hour × pickup zone × platform × toll-zone flag; sums only, so every ratio is computed at the end and rolls up correctly |
| Store (lake) | Parquet on GCS | Columnar, partitioned by year and month: Spark and DuckDB read only the columns and months they need |
| Analyze | **DuckDB** | SQL directly on the gold Parquet, no server: joins, window functions, the event study |
| Serve | **MongoDB Atlas + Atlas Search** | One document per zone (facts, monthly history, outline); the app and Claude read one zone at a time; nicknames and typos find the right zone |
| Show | Streamlit | Who-paid chart, trends, change map, zone search, live SQL vs MQL check |
| AI step | **Claude + MongoDB MCP server** | Plain-English questions answered by querying MongoDB; every answer checked against the database |

## Data sources

| Source | Size | How it is obtained | Rights |
|---|---|---|---|
| [TLC High Volume For-Hire Vehicle trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | 92 monthly Parquet files, Feb 2019 – Sep 2026; 1,669,677,414 rows; 39 GiB | `spark/ingest.py` downloads each month from TLC’s CloudFront host into GCS | NYC Open Data, public |
| TLC taxi zone lookup and shapefile | 265 zones (263 outlines) | same ingest job; `setup/30_mongo.sh` downloads the shapefile for the map | NYC Open Data, public |
| NOAA daily summaries, Central Park (USW00094728) | 2,799 days: rain, snow, temperature | same ingest job, NOAA daily-summaries API | Public domain |
| TLC monthly report (`data_reports_monthly.csv`) | trips per day by month, 90 months compared | downloaded by `analysis/final_analysis.py`, used only as a check | Public |

**No data is in this repo or its zip.** Everything is re-downloaded from the sources above by the
pipeline.

**Hard parts and how they are handled**
- *Schema drift:* column types change between monthly files; the toll column exists only from 2025 and
  the airport fee only from 2021. Each month is read on its own and cast onto one pinned schema before
  the union; missing toll = $0.
- *Size:* 39 GiB raw becomes a 70 GiB trip table. The first write took 83 minutes for 4 months because
  only one task wrote each month; bucketing each month into 16 parts of the trip key cut a full year to
  9–16 minutes.
- *Other platforms:* Juno and Via were 7% of 2019 trips; they are dropped by design.
- *Missing driver arrival time:* missing on 28% of trips through 2024, exactly Lyft’s share (Lyft did
  not report it before 2025); wait time is averaged only over trips that have it.

## Checks (results checked against the source)

- 1,669,677,414 raw rows → 1,577,531,267 clean trips (94.48% kept); every rule logged per month.
- All 92 months reconcile to 0: raw = kept + dropped, and kept − duplicates = gold.
- 0 duplicate keys at the gold grain.
- Against TLC’s published trips per day: median ratio 0.957, equal to the kept share; 2019 is 0.887
  because Juno and Via are dropped.
- **Ask it twice:** Uber trips touching the toll zone in 2025 and average rider total per trip.
  DuckDB SQL on the gold Parquet: **54,056,590 trips, $44.7225**. MongoDB aggregation on the zone
  documents: **54,056,590 trips, $44.7225**. MATCH (`mongo/ask_it_twice.py`, also live in the app).
- Robustness: dropping rain and snow days moves the 2025 estimates by less than $0.25.
- AI answers: `mcp/ai_check.py` computes each answer from MongoDB; `mcp/ai_check.md` records Claude’s:
  5 of 5 right, and on question 5 Claude showed the Uber “more than the toll” claim was within noise.

## Method (event study with drift removal)

For each month and platform: *gap* = metric on toll-zone trips − metric on all other trips (log ratio for
trip counts). *Yearly change* = gap this month − gap in the same month a year earlier. The 24 no-toll
months of 2023–2024 give the *normal yearly drift* (their mean) and the *noise* (their standard
deviation). *Effect* in 2025 = mean yearly change in 2025 − drift; it counts if it is more than 2 sd
from zero. 2020–2022 are not used as comparison years (COVID). A first version compared 2025 with 2024
only and reported a $3.08 Uber base-fare rise; toll-zone fares were already rising about $1.89 a year
faster, so the effect is $1.19, within noise. Code: `analysis/event_study.py`.

## How to run it

Everything runs in Google Cloud Shell (Python 3, gcloud and gsutil are already there). Free trial
credits are enough; do not upgrade to a billing account.

```bash
# 0. Get the code
unzip nyc-rideshare-at-scale.zip && cd nyc-rideshare-at-scale     # or: git clone <this repo>
export BUCKET=<your GCS bucket> REGION=us-central1

# 1. Full pipeline on Dataproc: ingest -> fact_trip per year -> gold (about 2.5 hours, runs on Google's side)
bash setup/10_launch_full_history.sh
bash setup/11_status.sh                  # check progress any time; the cluster deletes itself at the end

# 2. Analysis with DuckDB in Cloud Shell (10-20 minutes): checks, EDA, event study, figures
bash setup/20_run_analysis.sh            # writes results_final/ and results_final.zip

# 3. MongoDB Atlas: load zone documents, Atlas Search index, ask-it-twice check, AI answer key
export MONGODB_URI='mongodb+srv://USER:PASSWORD@<cluster host>/'   # type it in the shell only
bash setup/30_mongo.sh

# 4. The app (Cloud Shell: Web Preview -> port 8080)
python3 -m streamlit run app/streamlit_app.py --server.port 8080 --server.headless true \
    --server.enableCORS false --server.enableXsrfProtection false
```

5. Claude with the MongoDB MCP server: see [`mcp/README.md`](mcp/README.md).

**Smoke test without the cloud** (fake data, needs Java and `pip install pyspark duckdb pandas matplotlib pyarrow`):

```bash
python3 tests/make_fake_data.py --out data/fake/raw
spark-submit spark/build_fact_trip.py --raw data/fake/raw/fhvhv --zones data/fake/raw/ref/taxi_zone_lookup.csv \
    --out data/fake/lake --months 2023-12,2024-01,2024-12,2025-01
spark-submit spark/build_agg.py --lake data/fake/lake
python3 eda/checkin_eda.py --lake data/fake/lake --out data/fake/results
```
The fake data charges $1.50 on toll-zone trips after Jan 5, 2025, so the toll effect should come out at $1.50.

## Repository

| Path | What it is |
|---|---|
| `spark/ingest.py` | Parallel download of trips, zones and weather into GCS |
| `spark/build_fact_trip.py` | Schema pinning, cleaning rules with one reason each, de-dup, bucketed `fact_trip`, `dim_zone`, profiles |
| `spark/build_agg.py` | Gold table `agg_zone_hour` (sums only) |
| `setup/10_launch_full_history.sh`, `setup/11_status.sh` | Dataproc workflow for the full history, and progress |
| `analysis/final_analysis.py` | DuckDB: reconciliation, TLC comparison, EDA, weather join, window queries, zone documents, SQL answer |
| `analysis/event_study.py` | Drift-adjusted event study, headline effects, figures 2–4 |
| `mongo/` | Atlas loader, search index and synonyms, ask-it-twice MQL, search demo |
| `app/streamlit_app.py` | The app; reads only MongoDB |
| `mcp/` | Claude Desktop + MongoDB MCP setup, AI answer check |
| `setup/00–02_*.sh`, `eda/checkin_eda.py` | Week 8 check-in version (4-month slice) |
| `tests/make_fake_data.py` | Fake TLC data for the smoke test |
| `docs/` | Final slides (PDF) |

## Security

No keys, passwords, tokens or connection strings are in this repo, the zip, the slides or the
recording. The MongoDB connection string is only ever typed into the shell as `MONGODB_URI`, or into
Claude Desktop’s local config on the laptop. `.gitignore` blocks `.env` files, `claude_desktop_config.json`,
results and data. Claude connects as a separate read-only Atlas user, with the MCP server in read-only mode.

## Limits

- Two clean no-toll years (2023–24) set the normal trend; 2020–22 are distorted by COVID.
- Trips that only pass through the zone (pickup and drop-off outside) are counted as outside, though
  some are charged.
- One toll level so far, so nothing yet about the 2028 increase.
