"""
ingest.py  —  copy every TLC High Volume FHV month (plus zones and weather) into GCS, in parallel, on the cluster.

Runs as the first step of the Dataproc workflow, so nothing depends on a Cloud Shell connection.
Each Spark task downloads one month to the worker's local disk, then copies it to GCS. Months that
are already in the bucket are skipped, and months TLC has not published yet are reported as missing.

  gcloud dataproc jobs submit pyspark spark/ingest.py --cluster=... --region=... \
      -- --bucket my-bucket --start 2019-02 --end 2026-12
"""
import argparse
import datetime as dt
import os
import subprocess
import tempfile

from pyspark.sql import SparkSession

TLC = "https://d37ci6vzurychx.cloudfront.net"
NOAA = ("https://www.ncei.noaa.gov/access/services/data/v1?dataset=daily-summaries&stations=USW00094728"
        "&startDate=2019-01-01&endDate={end}&dataTypes=PRCP,SNOW,SNWD,TMAX,TMIN&format=csv&units=standard")


def month_range(start, end):
    y, m = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    while (y, m) <= (ey, em):
        yield f"{y}-{m:02d}"
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def sh(cmd):
    # Spark tasks run as a user whose home folder is read-only; give gsutil a writable config folder.
    cfg = f"/tmp/gcloud-config-{os.getuid()}"
    os.makedirs(cfg, exist_ok=True)
    env = dict(os.environ, CLOUDSDK_CONFIG=cfg, HOME="/tmp")
    return subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, env=env)


def fetch(url, dest, ua=True):
    """Download url to a local temp file, then copy to dest (gs://). Returns (status, bytes)."""
    if sh(f"gsutil -q stat '{dest}'").returncode == 0:
        size = sh(f"gsutil du '{dest}' | cut -f1 -d' '").stdout.strip()
        return "already there", int(size or 0)
    with tempfile.TemporaryDirectory(dir="/tmp") as d:
        local = os.path.join(d, "f")
        agent = "-A 'Mozilla/5.0'" if ua else ""
        r = sh(f"curl -sS -f -L --connect-timeout 20 --retry 4 --retry-delay 5 {agent} -o '{local}' '{url}'")
        if r.returncode != 0 or not os.path.exists(local) or os.path.getsize(local) == 0:
            return "missing (not published?)", 0
        size = os.path.getsize(local)
        c = sh(f"gsutil -q cp '{local}' '{dest}'")
        return ("copied" if c.returncode == 0 else "copy failed: " + c.stderr[-200:]), size


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--start", default="2019-02")
    ap.add_argument("--end", default=dt.date.today().strftime("%Y-%m"))
    a = ap.parse_args()

    spark = SparkSession.builder.appName("nyc-rideshare-ingest").getOrCreate()
    sc = spark.sparkContext
    months = list(month_range(a.start, a.end))
    raw = f"gs://{a.bucket}/raw"

    def task(ym):
        f = f"fhvhv_tripdata_{ym}.parquet"
        status, size = fetch(f"{TLC}/trip-data/{f}", f"{raw}/fhvhv/{f}")
        return ym, status, size

    probe = sh(f"curl -sS -o /dev/null -w '%{{http_code}}' --connect-timeout 20 -A 'Mozilla/5.0' -r 0-0 "
               f"'{TLC}/misc/taxi_zone_lookup.csv'")
    if probe.returncode != 0:
        raise SystemExit("No internet from the cluster (cannot reach TLC). Relaunch with internalIpOnly: false. "
                         + probe.stderr[-200:])
    results = sorted(sc.parallelize(months, len(months)).map(task).collect())

    # Small reference files, from the driver.
    zone = fetch(f"{TLC}/misc/taxi_zone_lookup.csv", f"{raw}/ref/taxi_zone_lookup.csv")
    # NOAA asks for no special agent; replace the file each run so the end date stays current.
    sh(f"gsutil -q rm '{raw}/ref/noaa_central_park_daily.csv'")
    weather = fetch(NOAA.format(end=dt.date.today().isoformat()), f"{raw}/ref/noaa_central_park_daily.csv", ua=False)

    got = [r for r in results if r[1] in ("copied", "already there")]
    print("\n==== INGEST SUMMARY ====")
    for ym, status, size in results:
        print(f"{ym}  {status:28s} {size / 1e6:9.1f} MB")
    print(f"zones: {zone[0]}   weather: {weather[0]}")
    print(f"months in bucket: {len(got)} of {len(months)}  "
          f"({got[0][0] if got else '-'} to {got[-1][0] if got else '-'}), "
          f"total {sum(r[2] for r in got) / 1e9:.1f} GB")
    bad = [r for r in results if r[1].startswith("copy failed")]
    if bad:
        raise SystemExit(f"{len(bad)} months failed to copy: {[b[0] for b in bad]}")
    spark.stop()


if __name__ == "__main__":
    main()
