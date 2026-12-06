"""
make_fake_data.py — writes small FAKE fhvhv_tripdata_YYYY-MM.parquet files that mimic the real
TLC files (including schema drift, dirty rows and duplicates) so you can smoke-test the whole
pipeline on a laptop in a minute before touching the real 2 GB of data.

The fake world has a known answer: after Jan 5 2025, CRZ trips pay a $1.50 fee, Uber raises its
base fare by $0.40 and Lyft cuts driver pay by $0.30 on CRZ trips. The EDA should recover those.

    python tests/make_fake_data.py --out data/fake/raw --rows 40000
"""
import argparse
import os

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

CRZ = [4, 12, 13, 45, 48, 50, 68, 79, 87, 88, 90, 100, 107, 113, 114, 125, 137, 144, 148, 158, 161,
       162, 163, 164, 170, 186, 209, 211, 224, 229, 230, 231, 232, 233, 234, 246, 249, 261]


def month(ym, n, rng):
    y, m = map(int, ym.split("-"))
    start = pd.Timestamp(y, m, 1)
    days = start.days_in_month
    pickup = start + pd.to_timedelta(rng.uniform(0, days * 86400, n), unit="s")
    wait = rng.gamma(2, 2.5, n) * 60
    request = pickup - pd.to_timedelta(wait, unit="s")
    trip_time = rng.gamma(3, 400, n).astype("int64")
    miles = np.round(trip_time / 3600 * rng.uniform(8, 20, n), 2)
    pu = rng.integers(1, 264, n)
    do = rng.integers(1, 264, n)
    plat = rng.choice(["HV0003", "HV0005", "HV0004"], n, p=[0.72, 0.26, 0.02])
    crz = np.isin(pu, CRZ) | np.isin(do, CRZ)
    post = pickup >= pd.Timestamp("2025-01-05")
    season = 1.0 + 0.15 * (pickup.month == 12)  # holiday bump
    base = np.round((2.5 + 1.6 * miles + 0.45 * trip_time / 60) * season, 2)
    base = base + np.where(post & crz & (plat == "HV0003"), 0.40, 0)
    pay = np.round(base * 0.72, 2) - np.where(post & crz & (plat == "HV0005"), 0.30, 0)
    df = pd.DataFrame({
        "hvfhs_license_num": plat, "dispatching_base_num": "B03404", "originating_base_num": "B03404",
        "request_datetime": request, "on_scene_datetime": pd.NaT, "pickup_datetime": pickup,
        "dropoff_datetime": pickup + pd.to_timedelta(trip_time, unit="s"),
        "PULocationID": pu, "DOLocationID": do, "trip_miles": miles, "trip_time": trip_time,
        "base_passenger_fare": base, "tolls": 0.0, "bcf": np.round(base * 0.025, 2),
        "sales_tax": np.round(base * 0.08875, 2), "congestion_surcharge": np.where(crz, 2.75, 0.0),
        "airport_fee": 0.0, "tips": np.round(rng.exponential(1.2, n), 2), "driver_pay": pay,
        "shared_request_flag": "N", "shared_match_flag": "N", "access_a_ride_flag": " ",
        "wav_request_flag": "N", "wav_match_flag": "N",
    })
    if ym >= "2025-01":
        df["cbd_congestion_fee"] = np.where(post & crz, 1.50, 0.0)
    # dirty rows
    k = n // 50
    df.loc[df.index[:k], "trip_miles"] = 0
    df.loc[df.index[k:2 * k], "base_passenger_fare"] = -5
    df.loc[df.index[2 * k:2 * k + 20], "PULocationID"] = 264
    df.loc[df.index[2 * k + 20:2 * k + 30], "pickup_datetime"] = pd.Timestamp("2002-01-01")
    df = pd.concat([df, df.sample(n // 100, random_state=1)])  # duplicates
    # schema drift: older months store ids as int64 + driver_pay as float32; newer as int32
    if ym < "2024-06":
        df["PULocationID"] = df.PULocationID.astype("int64")
        df["driver_pay"] = df.driver_pay.astype("float32")
    else:
        df["PULocationID"] = df.PULocationID.astype("int32")
        df["DOLocationID"] = df.DOLocationID.astype("int32")
    tbl = pa.Table.from_pandas(df, preserve_index=False)
    tbl = tbl.cast(pa.schema([f.with_type(pa.timestamp("us")) if pa.types.is_timestamp(f.type) else f
                              for f in tbl.schema]), safe=False)
    return tbl


def zones(path):
    import csv
    names = {161: "Midtown Center", 230: "Times Sq/Theatre District", 132: "JFK Airport", 138: "LaGuardia Airport"}
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["LocationID", "Borough", "Zone", "service_zone"])
        for i in range(1, 266):
            boro = "Manhattan" if i in CRZ else ("Queens" if i % 3 else "Brooklyn")
            w.writerow([i, boro, names.get(i, f"Zone {i}"), "Yellow Zone" if i in CRZ else "Boro Zone"])


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/fake/raw")
    ap.add_argument("--rows", type=int, default=40000)
    ap.add_argument("--months", default="2023-12,2024-01,2024-12,2025-01")
    a = ap.parse_args()
    os.makedirs(f"{a.out}/fhvhv", exist_ok=True)
    os.makedirs(f"{a.out}/ref", exist_ok=True)
    rng = np.random.default_rng(7)
    for ym in a.months.split(","):
        pq.write_table(month(ym, a.rows, rng), f"{a.out}/fhvhv/fhvhv_tripdata_{ym}.parquet")
    zones(f"{a.out}/ref/taxi_zone_lookup.csv")
    print("fake data written to", a.out)
