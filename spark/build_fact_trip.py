"""
build_fact_trip.py  —  RAW (bronze)  ->  dim_zone + fact_trip (silver) + cleaning_log

Reads TLC High Volume FHV monthly Parquet files one month at a time, forces every
month onto ONE target schema (fixes schema drift), applies cleaning rules, tags each
trip as touching the Congestion Relief Zone (CRZ) or not, de-duplicates, and writes:

  <out>/dim_zone/        265 rows, one per TLC taxi zone, with in_crz flag
  <out>/fact_trip/       one row per clean Uber/Lyft trip, partitioned by year/month
  <out>/cleaning_log/    rows kept / dropped per month and reason (partitioned by source_month)
  <out>/profile_nulls/   share of missing values per column per month (EDA)
  <out>/profile_dist/    percentiles of miles, minutes, fare, driver pay, wait — raw vs kept (EDA)

Works on Dataproc (gs:// paths) and on a laptop (local paths):

  # Dataproc
  gcloud dataproc jobs submit pyspark spark/build_fact_trip.py --cluster=$CLUSTER --region=$REGION \
      -- --raw gs://$BUCKET/raw/fhvhv --zones gs://$BUCKET/raw/ref/taxi_zone_lookup.csv \
         --out gs://$BUCKET/lake --year 2025        (or --months 2024-12,2025-01)

  # Laptop
  spark-submit --driver-memory 8g spark/build_fact_trip.py --raw data/raw/fhvhv \
      --zones data/raw/ref/taxi_zone_lookup.csv --out data/lake --months 2024-12,2025-01
"""
import argparse

from pyspark.sql import SparkSession, DataFrame, functions as F, types as T

# ---------------------------------------------------------------------------
# 1. Reference facts
# ---------------------------------------------------------------------------
# Taxi zones in Manhattan south of 60th Street = the Congestion Relief Zone.
# This list comes from geography. It is CHECKED against the data in the EDA step:
# after Jan 5 2025, nearly every trip touching these zones should carry
# cbd_congestion_fee > 0. Edge zones are flagged so you can test sensitivity.
CRZ_ZONES = [
    4, 12, 13, 45, 48, 50, 68, 79, 87, 88, 90, 100, 107, 113, 114, 125, 137, 144,
    148, 158, 161, 162, 163, 164, 170, 186, 209, 211, 224, 229, 230, 231, 232, 233,
    234, 246, 249, 261,
]
# Zones whose boundary sits near 60th St — candidates to drop in a robustness check.
EDGE_ZONES = [48, 50, 142, 143, 140, 141, 237, 163, 162, 229]

PLATFORMS = {"HV0003": "Uber", "HV0005": "Lyft"}  # HV0002 Juno / HV0004 Via are dropped
TOLL_START = "2025-01-05"

# The ONE schema every month is cast to. Columns missing from older files become null.
TARGET_SCHEMA = [
    ("hvfhs_license_num", T.StringType()),
    ("dispatching_base_num", T.StringType()),
    ("request_datetime", T.TimestampType()),
    ("on_scene_datetime", T.TimestampType()),
    ("pickup_datetime", T.TimestampType()),
    ("dropoff_datetime", T.TimestampType()),
    ("PULocationID", T.IntegerType()),
    ("DOLocationID", T.IntegerType()),
    ("trip_miles", T.DoubleType()),
    ("trip_time", T.LongType()),             # seconds
    ("base_passenger_fare", T.DoubleType()),
    ("tolls", T.DoubleType()),
    ("bcf", T.DoubleType()),                  # Black Car Fund fee
    ("sales_tax", T.DoubleType()),
    ("congestion_surcharge", T.DoubleType()), # the older (2019) NY State surcharge
    ("airport_fee", T.DoubleType()),
    ("tips", T.DoubleType()),
    ("driver_pay", T.DoubleType()),
    ("shared_request_flag", T.StringType()),
    ("cbd_congestion_fee", T.DoubleType()),   # NEW from Jan 2025 — the toll we study
]


def read_month(spark: SparkSession, raw: str, ym: str) -> DataFrame:
    """Read one month and cast it onto TARGET_SCHEMA (the schema-drift fix)."""
    path = f"{raw}/fhvhv_tripdata_{ym}.parquet"
    df = spark.read.parquet(path)
    cols = []
    for name, typ in TARGET_SCHEMA:
        if name in df.columns:
            cols.append(F.col(name).cast(typ).alias(name))
        else:
            cols.append(F.lit(None).cast(typ).alias(name))
    return df.select(*cols).withColumn("source_month", F.lit(ym))


def build_dim_zone(spark: SparkSession, zones_csv: str) -> DataFrame:
    z = (spark.read.option("header", True).csv(zones_csv)
         .select(F.col("LocationID").cast("int").alias("zone_id"),
                 F.col("Borough").alias("borough"),
                 F.col("Zone").alias("zone_name"),
                 F.col("service_zone")))
    return (z.withColumn("in_crz", F.col("zone_id").isin(CRZ_ZONES))
             .withColumn("is_edge_zone", F.col("zone_id").isin(EDGE_ZONES)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True, help="folder holding fhvhv_tripdata_YYYY-MM.parquet")
    ap.add_argument("--zones", required=True, help="taxi_zone_lookup.csv")
    ap.add_argument("--out", required=True, help="lake root (gs:// or local)")
    ap.add_argument("--months", help="comma list, e.g. 2024-12,2025-01")
    ap.add_argument("--year", type=int, help="process every month of this year that exists in --raw")
    ap.add_argument("--fact-files-per-month", type=int, default=16)
    args = ap.parse_args()
    if not (args.months or args.year):
        ap.error("give --months or --year")

    spark = (SparkSession.builder.appName("nyc-rideshare-fact-trip")
             # TLC timestamps are NYC wall-clock with no zone. Keeping the session in UTC
             # means hour() returns exactly the stored wall-clock hour, never shifted.
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())

    # ---- dim_zone ---------------------------------------------------------
    dim_zone = build_dim_zone(spark, args.zones)
    dim_zone.coalesce(1).write.mode("overwrite").parquet(f"{args.out}/dim_zone")
    crz = F.broadcast(dim_zone.select("zone_id", "in_crz"))

    if args.year:
        cand = [f"{args.year}-{m:02d}" for m in range(1, 13)]
    else:
        cand = [m.strip() for m in args.months.split(",") if m.strip()]
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    def exists(path):
        p = jvm.org.apache.hadoop.fs.Path(path)
        return p.getFileSystem(conf).exists(p)
    months = [m for m in cand if exists(f"{args.raw}/fhvhv_tripdata_{m}.parquet")]
    print(f"months found: {months}  (missing: {sorted(set(cand) - set(months))})")
    if not months:
        print("nothing to do"); spark.stop(); return
    raw = None
    for ym in months:
        m = read_month(spark, args.raw, ym)
        raw = m if raw is None else raw.unionByName(m)

    # ---- derived columns ----------------------------------------------------
    t = (raw
         .withColumn("platform", F.col("hvfhs_license_num"))
         .withColumn("pickup_date", F.to_date("pickup_datetime"))
         .withColumn("pickup_hour", F.hour("pickup_datetime"))
         .withColumn("trip_minutes", F.col("trip_time") / 60.0)
         .withColumn("wait_minutes",
                     (F.unix_timestamp("pickup_datetime") - F.unix_timestamp("request_datetime")) / 60.0)
         .withColumn("cbd_fee", F.coalesce("cbd_congestion_fee", F.lit(0.0)))
         .withColumn("rider_total",   # everything the rider pays except the tip
                     F.col("base_passenger_fare")
                     + F.coalesce("tolls", F.lit(0.0)) + F.coalesce("bcf", F.lit(0.0))
                     + F.coalesce("sales_tax", F.lit(0.0))
                     + F.coalesce("congestion_surcharge", F.lit(0.0))
                     + F.coalesce("airport_fee", F.lit(0.0)) + F.col("cbd_fee")))

    # ---- cleaning rules: first failing rule wins, so every dropped row has ONE reason
    ym_col = F.date_format("pickup_datetime", "yyyy-MM")
    reason = (F.when(~F.col("platform").isin(list(PLATFORMS)), "other_platform")
              .when(F.col("pickup_datetime").isNull() | F.col("dropoff_datetime").isNull(), "missing_time")
              .when(ym_col != F.col("source_month"), "date_outside_file_month")
              .when(~F.col("PULocationID").between(1, 263) | ~F.col("DOLocationID").between(1, 263), "unknown_zone")
              .when((F.col("trip_miles") <= 0) | (F.col("trip_miles") > 100), "bad_miles")
              .when((F.col("trip_time") < 60) | (F.col("trip_time") > 4 * 3600), "bad_duration")
              .when((F.col("base_passenger_fare") <= 0) | (F.col("base_passenger_fare") > 500), "bad_fare")
              .when(F.col("driver_pay").isNull() | (F.col("driver_pay") < 0), "bad_driver_pay")
              .otherwise("kept"))
    t = t.withColumn("clean_reason", reason)

    # Wait time is only trusted inside 0–60 min; outside that it is set to null (row kept).
    t = t.withColumn("raw_wait_minutes", F.col("wait_minutes"))
    t = t.withColumn("wait_minutes",
                     F.when(F.col("wait_minutes").between(0, 60), F.col("wait_minutes")))

    # ---- surrogate key + de-duplication -------------------------------------
    # HVFHV has no trip id, so we hash the fields that identify a trip.
    t = t.withColumn("trip_key", F.xxhash64(
        "platform", "dispatching_base_num", "request_datetime", "pickup_datetime",
        "dropoff_datetime", "PULocationID", "DOLocationID", "trip_miles", "base_passenger_fare"))

    # No .cache(): at a billion rows the cache spills to disk anyway; reading Parquet twice is cheaper.
    kept = t.filter(F.col("clean_reason") == "kept")
    deduped = kept.dropDuplicates(["trip_key"])

    # ---- cleaning log (small table: how much each rule removed) --------------
    log = (t.groupBy("source_month", "clean_reason").count()
           .withColumnRenamed("count", "rows"))
    n_kept = kept.groupBy("source_month").count().withColumnRenamed("count", "kept_rows")
    n_dedup = deduped.groupBy("source_month").count().withColumnRenamed("count", "final_rows")
    dup_rows = (n_kept.join(n_dedup, "source_month")
                .select("source_month", F.lit("duplicate").alias("clean_reason"),
                        (F.col("kept_rows") - F.col("final_rows")).alias("rows")))
    (log.unionByName(dup_rows).repartition("source_month")
        .write.mode("overwrite").partitionBy("source_month").parquet(f"{args.out}/cleaning_log"))

    # ---- EDA profile (computed here, at full scale, so DuckDB never needs the trip table)
    # 1. Missing values: share of NULLs per column per month, on the RAW rows.
    null_cols = [name for name, _ in TARGET_SCHEMA]
    (t.groupBy("source_month")
      .agg(F.count("*").alias("raw_rows"),
           *[F.avg(F.col(c).isNull().cast("double")).alias(c) for c in null_cols])
      .repartition("source_month").write.mode("overwrite").partitionBy("source_month")
      .parquet(f"{args.out}/profile_nulls"))
    # 2. Distributions: percentiles on the raw rows (shows the outliers the rules remove)
    #    and on the kept rows (what the analysis uses).
    dist_cols = {"trip_miles": "trip_miles", "trip_minutes": "trip_minutes",
                 "base_fare": "base_passenger_fare", "driver_pay": "driver_pay",
                 "wait_minutes": "raw_wait_minutes"}
    probs = [0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0]
    parts = []
    for stage, df_ in [("raw", t), ("kept", kept)]:
        for label, col in dist_cols.items():
            parts.append(df_.groupBy("source_month").agg(
                F.lit(stage).alias("stage"), F.lit(label).alias("metric"),
                F.percentile_approx(col, probs, 1000).alias("q"),
                F.avg(col).alias("mean")))
    dist = parts[0]
    for d in parts[1:]:
        dist = dist.unionByName(d)
    dist = dist.select("source_month", "stage", "metric",
                       *[F.col("q")[i].alias(n) for i, n in enumerate(["min", "p01", "p25", "p50", "p75", "p99", "max"])],
                       "mean")
    dist.repartition("source_month").write.mode("overwrite").partitionBy("source_month").parquet(f"{args.out}/profile_dist")

    # ---- CRZ flags + final fact columns -------------------------------------
    pu = crz.withColumnRenamed("zone_id", "PULocationID").withColumnRenamed("in_crz", "pu_in_crz")
    do = crz.withColumnRenamed("zone_id", "DOLocationID").withColumnRenamed("in_crz", "do_in_crz")
    fact = (deduped.join(pu, "PULocationID", "left").join(do, "DOLocationID", "left")
            .withColumn("crz_touch", (F.col("pu_in_crz") | F.col("do_in_crz")).cast("int"))
            .withColumn("post_toll", (F.col("pickup_datetime") >= F.lit(TOLL_START).cast("timestamp")).cast("int"))
            .withColumn("year", F.year("pickup_date"))
            .withColumn("month", F.month("pickup_date"))
            .select("trip_key", "platform", "request_datetime", "pickup_datetime", "dropoff_datetime",
                    "pickup_date", "pickup_hour",
                    F.col("PULocationID").alias("pu_zone_id"), F.col("DOLocationID").alias("do_zone_id"),
                    "pu_in_crz", "do_in_crz", "crz_touch", "post_toll",
                    "trip_miles", "trip_minutes", "wait_minutes",
                    F.col("base_passenger_fare").alias("base_fare"), "rider_total", "driver_pay",
                    "tips", "cbd_fee", "year", "month"))

    # Performance fix: the check-in version repartitioned by (year, month) only, so ONE task wrote each
    # month (4 tasks for 80M rows, 83 minutes). A hash bucket spreads each month over N tasks and N files.
    n = args.fact_files_per_month
    (fact.withColumn("_bucket", F.pmod(F.col("trip_key"), F.lit(n)))
         .repartition("year", "month", "_bucket").drop("_bucket")
         .write.mode("overwrite").partitionBy("year", "month")
         .parquet(f"{args.out}/fact_trip"))

    spark.stop()


if __name__ == "__main__":
    main()
