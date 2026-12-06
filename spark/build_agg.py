"""
build_agg.py  —  fact_trip (silver)  ->  agg_zone_hour (gold)

Grain (one row per):  pickup_date x pickup_hour x pu_zone_id x platform x crz_touch
Key:                  (pickup_date, pickup_hour, pu_zone_id, platform, crz_touch)

Only ADDITIVE measures are stored (counts and sums). Every ratio — price per mile,
driver pay per hour, take rate, average wait — is computed later as a ratio of sums,
so you can roll this table up to any level (month, borough, platform) without
averaging averages.

  gcloud dataproc jobs submit pyspark spark/build_agg.py --cluster=$CLUSTER --region=$REGION \
      -- --lake gs://$BUCKET/lake
  spark-submit spark/build_agg.py --lake data/lake
"""
import argparse

from pyspark.sql import SparkSession, functions as F


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("nyc-rideshare-agg")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())

    fact = spark.read.parquet(f"{args.lake}/fact_trip")

    agg = (fact.groupBy("pickup_date", "pickup_hour", "pu_zone_id", "platform", "crz_touch")
           .agg(F.count("*").alias("trips"),
                F.sum("trip_miles").alias("sum_miles"),
                F.sum("trip_minutes").alias("sum_trip_minutes"),
                F.sum("base_fare").alias("sum_base_fare"),
                F.sum("rider_total").alias("sum_rider_total"),
                F.sum("driver_pay").alias("sum_driver_pay"),
                F.sum("tips").alias("sum_tips"),
                F.sum("cbd_fee").alias("sum_cbd_fee"),
                F.sum((F.col("cbd_fee") > 0).cast("int")).alias("trips_fee_charged"),
                F.sum("wait_minutes").alias("sum_wait_minutes"),
                F.count("wait_minutes").alias("trips_with_wait"),
                F.max("post_toll").alias("post_toll"))
           .withColumn("year", F.year("pickup_date")))

    (agg.repartition("year").write.mode("overwrite").partitionBy("year")
        .parquet(f"{args.lake}/agg_zone_hour"))

    # Quick row-count check printed to the job log — copy it onto your slide.
    print("fact_trip rows:", fact.count())
    print("agg_zone_hour rows:", spark.read.parquet(f"{args.lake}/agg_zone_hour").count())
    spark.stop()


if __name__ == "__main__":
    main()
