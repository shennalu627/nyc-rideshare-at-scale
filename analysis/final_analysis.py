"""
final_analysis.py — every number and chart for the final report, from the gold layer, with DuckDB.

Inputs (copied down from GCS by setup/20_run_analysis.sh):
  <lake>/agg_zone_hour/   gold: date x hour x pickup zone x platform x crz_touch, sums only
  <lake>/dim_zone/        265 zones with in_crz / is_edge_zone
  <lake>/cleaning_log/    rows per month per cleaning rule (partitioned by source_month)
  <lake>/profile_nulls/   missing-value share per column per month
  <lake>/profile_dist/    percentiles per metric per month, raw vs kept
  <ref>/noaa_central_park_daily.csv   daily weather

Design of the estimate (event study with placebo years)
  gap(m)     = metric for trips touching the toll zone  minus  metric for all other trips, in month m
  effect(m)  = gap(m) - gap(same calendar month of 2024)          for every month m from Jan 2025 on
  placebo(m) = gap(m) - gap(same calendar month one year earlier)  for every month of 2023 and 2024
Same-calendar-month comparisons remove seasonality (holidays, summer); placebo months, when no toll
existed, show how big a "change" is just noise. An effect counts only if it is larger than 2 standard
deviations of the 24 placebo months.

  python analysis/final_analysis.py --lake data/lake --ref data/ref --out results_final
"""
import argparse
import json
import os
import urllib.request

import duckdb
import matplotlib

import event_study
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402

BLUE, ORANGE, GRAY, INK, INK2, RULE = "#2a78d6", "#eb6834", "#9a9890", "#0b0b0b", "#52514e", "#ebe9e3"
PNAME = {"HV0003": "Uber", "HV0005": "Lyft"}
TOLL_MONTH = "2025-01"

M = {  # metric -> SQL (ratio of sums at any grouping)
    "trips_per_day": "SUM(trips) / COUNT(DISTINCT pickup_date)",
    "rider_total_per_trip": "SUM(sum_rider_total) / SUM(trips)",
    "base_fare_per_trip": "SUM(sum_base_fare) / SUM(trips)",
    "driver_pay_per_trip": "SUM(sum_driver_pay) / SUM(trips)",
    "toll_per_trip": "SUM(sum_cbd_fee) / SUM(trips)",
    "tips_per_trip": "SUM(sum_tips) / SUM(trips)",
    "minutes_per_trip": "SUM(sum_trip_minutes) / SUM(trips)",
    "miles_per_trip": "SUM(sum_miles) / SUM(trips)",
    "mph": "SUM(sum_miles) / (SUM(sum_trip_minutes) / 60)",
    "base_fare_per_mile": "SUM(sum_base_fare) / SUM(sum_miles)",
    "driver_pay_per_hour": "SUM(sum_driver_pay) / (SUM(sum_trip_minutes) / 60)",
    "take_rate": "1 - SUM(sum_driver_pay) / SUM(sum_base_fare)",
    "wait_minutes": "SUM(sum_wait_minutes) / NULLIF(SUM(trips_with_wait), 0)",
    "platform_margin_per_trip": "(SUM(sum_base_fare) - SUM(sum_driver_pay)) / SUM(trips)",
}
DOLLAR = ["rider_total_per_trip", "base_fare_per_trip", "driver_pay_per_trip", "toll_per_trip",
          "platform_margin_per_trip", "tips_per_trip"]


def year_ticks(ax):
    ax.xaxis.set_major_locator(mdates.YearLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))


def style(ax, grid="y"):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color("#cfcdc6")
    ax.tick_params(colors=INK2, labelsize=8)
    ax.grid(axis=grid, color=RULE, linewidth=0.8)
    ax.set_axisbelow(True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--ref", required=True)
    ap.add_argument("--out", default="results_final")
    ap.add_argument("--threads", type=int, default=0)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    O = lambda f: os.path.join(a.out, f)  # noqa: E731
    res = {}

    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute("SET temp_directory='/tmp/duck_spill'")
    if a.threads:
        con.execute(f"SET threads={a.threads}")
    rp = lambda t: f"read_parquet('{a.lake}/{t}/**/*.parquet', hive_partitioning=true)"  # noqa: E731
    # Daily table: the gold layer summed over hours (date x zone x platform x crz). Much smaller, same answers.
    con.execute(f"""
        CREATE TABLE daily AS
        SELECT pickup_date, strftime(pickup_date, '%Y-%m') AS month, pu_zone_id, platform, crz_touch,
               SUM(trips) trips, SUM(sum_miles) sum_miles, SUM(sum_trip_minutes) sum_trip_minutes,
               SUM(sum_base_fare) sum_base_fare, SUM(sum_rider_total) sum_rider_total,
               SUM(sum_driver_pay) sum_driver_pay, SUM(sum_tips) sum_tips, SUM(sum_cbd_fee) sum_cbd_fee,
               SUM(trips_fee_charged) trips_fee_charged, SUM(sum_wait_minutes) sum_wait_minutes,
               SUM(trips_with_wait) trips_with_wait
        FROM {rp('agg_zone_hour')} GROUP BY ALL""")
    con.execute(f"CREATE TABLE zone AS SELECT * FROM read_parquet('{a.lake}/dim_zone/*.parquet')")
    con.execute(f"CREATE VIEW clog AS SELECT * FROM {rp('cleaning_log')}")
    con.execute(f"CREATE VIEW pnull AS SELECT * FROM {rp('profile_nulls')}")
    con.execute(f"CREATE VIEW pdist AS SELECT * FROM {rp('profile_dist')}")
    msql = ", ".join(f"{v} AS {k}" for k, v in M.items())

    # ================================================================ 1. SHAPE + CHECKS
    shape = con.execute("""SELECT MIN(month) first_month, MAX(month) last_month, COUNT(DISTINCT month) AS n_months,
                                  SUM(trips) clean_trips, COUNT(*) daily_rows FROM daily""").df().iloc[0]
    res["shape"] = {k: (v.item() if hasattr(v, "item") else v) for k, v in shape.items()}
    res["gold_rows"] = int(con.execute(f"SELECT COUNT(*) FROM {rp('agg_zone_hour')}").fetchone()[0])
    # Key check on the 2025 partition (a full-table check groups ~50M rows; too heavy for Cloud Shell's small VM).
    res["gold_duplicate_keys_2025"] = int(con.execute(f"""SELECT COUNT(*) FROM (SELECT 1 FROM {rp('agg_zone_hour')}
        WHERE year = 2025 GROUP BY pickup_date, pickup_hour, pu_zone_id, platform, crz_touch HAVING COUNT(*) > 1)""").fetchone()[0])

    # Check 1: every month reconciles: raw rows = kept + dropped by each rule; kept - duplicates = gold trips.
    rec = con.execute("""
        WITH c AS (SELECT source_month AS month,
                     SUM(rows) FILTER (WHERE clean_reason <> 'duplicate') raw_rows,
                     SUM(rows) FILTER (WHERE clean_reason = 'kept') kept,
                     SUM(rows) FILTER (WHERE clean_reason = 'duplicate') dups FROM clog GROUP BY 1),
             g AS (SELECT month, SUM(trips) gold_trips FROM daily GROUP BY 1)
        SELECT c.month, raw_rows, kept, dups, gold_trips, kept - dups - gold_trips AS difference,
               ROUND(100.0 * gold_trips / raw_rows, 2) AS pct_kept
        FROM c LEFT JOIN g USING (month) ORDER BY month""").df()
    rec.to_csv(O("check_reconciliation_by_month.csv"), index=False)
    res["raw_rows_total"] = int(rec.raw_rows.sum())
    res["pct_kept_total"] = round(100 * rec.gold_trips.sum() / rec.raw_rows.sum(), 2)
    res["months_not_reconciling"] = int((rec.difference.fillna(1) != 0).sum())
    # Note: a trip near midnight on the last day of a month is counted under its pickup date, so a handful of
    # trips can move across a month boundary; the check therefore also reports the overall difference.
    res["reconciliation_total_difference"] = int(rec.difference.fillna(0).sum())

    reasons = con.execute("""SELECT LEFT(source_month, 4) AS year, clean_reason, SUM(rows) rows
                             FROM clog GROUP BY ALL ORDER BY year, rows DESC""").df()
    piv = reasons.pivot_table(index="year", columns="clean_reason", values="rows", aggfunc="sum").fillna(0)
    rawy = piv.drop(columns=["duplicate"], errors="ignore").sum(axis=1)
    (piv.div(rawy, axis=0) * 100).round(3).to_csv(O("eda_cleaning_rules_pct_by_year.csv"))

    # Check 2: against TLC's own published numbers (trips per day, High Volume FHV), when reachable.
    try:
        url = "https://www.nyc.gov/assets/tlc/downloads/csv/data_reports_monthly.csv"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        tlc = pd.read_csv(urllib.request.urlopen(req, timeout=30), thousands=",")
        mcol = next(c for c in tlc.columns if "month" in c.lower())
        lcol = next(c for c in tlc.columns if "license" in c.lower())
        tcol = next(c for c in tlc.columns if "trips per day" in c.lower())
        tlc = tlc[tlc[lcol].astype(str).str.contains("High Volume", case=False)]
        tlc["month"] = pd.to_datetime(tlc[mcol]).dt.strftime("%Y-%m")
        tlc = tlc.groupby("month")[tcol].sum().rename("tlc_trips_per_day").reset_index()
        ours = con.execute("""SELECT month, SUM(trips) / COUNT(DISTINCT pickup_date) AS our_clean_trips_per_day
                              FROM daily GROUP BY 1""").df()
        cmp_ = ours.merge(tlc, on="month")
        cmp_["ratio"] = (cmp_.our_clean_trips_per_day / cmp_.tlc_trips_per_day).round(4)
        cmp_.to_csv(O("check_vs_tlc_published.csv"), index=False)
        res["vs_tlc_published"] = {"months_compared": len(cmp_), "median_ratio": float(cmp_.ratio.median()),
                                   "min_ratio": float(cmp_.ratio.min()), "max_ratio": float(cmp_.ratio.max())}
    except Exception as e:  # noqa: BLE001
        res["vs_tlc_published"] = f"skipped: {type(e).__name__}: {str(e)[:120]}"

    # ================================================================ 2. EDA
    monthly_p = con.execute(f"""SELECT month, platform, {M['trips_per_day']} trips_per_day,
                                       {M['base_fare_per_trip']} base_fare_per_trip, {M['take_rate']} take_rate,
                                       {M['mph']} mph
                                FROM daily GROUP BY ALL ORDER BY ALL""").df()
    monthly_p["platform"] = monthly_p.platform.map(PNAME)
    monthly_p.round(4).to_csv(O("eda_monthly_by_platform.csv"), index=False)
    share = monthly_p.pivot(index="month", columns="platform", values="trips_per_day")
    share["lyft_share"] = share["Lyft"] / (share["Lyft"] + share["Uber"])
    res["lyft_share"] = {m: round(float(share.loc[m, "lyft_share"]), 3)
                         for m in [share.index.min(), "2022-01", "2024-01", share.index.max()] if m in share.index}

    fig, axes = plt.subplots(1, 2, figsize=(11, 3.4), dpi=200)
    x = pd.to_datetime(share.index)
    for p, c in [("Uber", BLUE), ("Lyft", ORANGE)]:
        axes[0].plot(x, share[p] / 1000, color=c, lw=2, label=p)
    axes[0].set_title("Trips per day (thousands)", loc="left", fontsize=10, color=INK)
    axes[0].legend(frameon=False, fontsize=8)
    bf = monthly_p.pivot(index="month", columns="platform", values="base_fare_per_trip")
    for p, c in [("Uber", BLUE), ("Lyft", ORANGE)]:
        axes[1].plot(pd.to_datetime(bf.index), bf[p], color=c, lw=2, label=p)
    axes[1].set_title("Base fare per trip ($)", loc="left", fontsize=10, color=INK)
    for ax in axes:
        ax.axvline(pd.Timestamp("2025-01-05"), color=INK2, ls="--", lw=1)
        ax.text(pd.Timestamp("2025-02-01"), ax.get_ylim()[1], "toll", fontsize=8, color=INK2, va="top")
        style(ax)
    fig.suptitle("NYC Uber and Lyft, Feb 2019 to latest month", x=0.01, ha="left", fontsize=11, color=INK)
    fig.tight_layout()
    fig.savefig(O("fig1_eda_trends.png"))
    plt.close(fig)

    nulls = con.execute("SELECT * FROM pnull").df()
    long = nulls.melt(id_vars=["source_month", "raw_rows"], var_name="column", value_name="null_share")
    long["year"] = long.source_month.str[:4]
    ny = long.groupby(["column", "year"]).apply(
        lambda g: np.average(g.null_share, weights=g.raw_rows), include_groups=False).unstack().round(4)
    ny = ny[(ny > 0).any(axis=1)]
    ny.to_csv(O("eda_missing_share_by_year.csv"))
    res["missing_columns"] = {c: {y: float(v) for y, v in ny.loc[c].items()} for c in ny.index}

    dist = con.execute("""SELECT LEFT(source_month, 4) AS year, stage, metric,
                                 MEDIAN(p50) median_of_monthly_p50, MEDIAN(p99) median_of_monthly_p99,
                                 MIN("min") overall_min, MAX("max") overall_max
                          FROM pdist GROUP BY ALL ORDER BY metric, stage, year""").df()
    dist.round(2).to_csv(O("eda_distributions_by_year.csv"), index=False)

    # ================================================================ 3. EVENT STUDY (analysis/event_study.py)
    mm = con.execute(f"SELECT month, platform, crz_touch, {msql} FROM daily GROUP BY ALL").df()
    mm["platform"] = mm.platform.map(PNAME)
    mm.round(5).to_csv(O("monthly_metrics_by_group.csv"), index=False)
    _, head = event_study.run(mm, a.out)
    res["headline_drift_adjusted"] = {f"{r.platform}|{r.comparison}|{r.metric}": {
        "effect": round(r.effect, 4), "noise_sd": round(r.noise_sd, 4), "beyond_2sd": r.beyond_2sd}
        for r in head.itertuples()}
    raw25 = head[head.comparison == "2025 vs 2024"].set_index(["platform", "metric"])["raw_change"]

    # ================================================================ 4. HOUR OF DAY (2025 vs 2024)
    hr = con.execute(f"""SELECT pickup_hour, crz_touch, LEFT(CAST(pickup_date AS VARCHAR), 4) AS yr, SUM(trips) trips
                         FROM {rp('agg_zone_hour')} WHERE pickup_date BETWEEN DATE '2024-01-01' AND DATE '2025-12-31'
                         GROUP BY ALL""").df()
    hp = hr.pivot_table(index=["pickup_hour", "crz_touch"], columns="yr", values="trips").reset_index()
    if {"2024", "2025"} <= set(hp.columns):
        hp["pct_change"] = (hp["2025"] / hp["2024"] - 1) * 100
        hp.round(3).to_csv(O("hour_of_day_change_2025_vs_2024.csv"), index=False)
        fig, ax = plt.subplots(figsize=(8, 3.2), dpi=200)
        for flag, c, lab in [(1, BLUE, "trips touching the toll zone"), (0, GRAY, "all other trips")]:
            d = hp[hp.crz_touch == flag]
            ax.plot(d["pickup_hour"], d["pct_change"], color=c, lw=2, marker="o", ms=3, label=lab)
        ax.axhline(0, color="#cfcdc6", lw=1)
        ax.set_xticks(range(0, 24, 3))
        ax.set_xlabel("Pickup hour", fontsize=8, color=INK2)
        ax.set_title("Change in trips, 2025 vs 2024, by hour of day (%)", loc="left", fontsize=10, color=INK)
        ax.legend(frameon=False, fontsize=8)
        style(ax)
        fig.tight_layout()
        fig.savefig(O("fig5_hour_of_day.png"))
        plt.close(fig)

    # ================================================================ 5. ZONES (window functions)
    zr = con.execute("""
        WITH t AS (SELECT pu_zone_id, LEFT(month, 4) yr, SUM(trips) / COUNT(DISTINCT pickup_date) tpd
                   FROM daily WHERE month BETWEEN '2024-01' AND '2025-12' GROUP BY ALL),
             w AS (SELECT pu_zone_id, MAX(tpd) FILTER (WHERE yr = '2024') t24, MAX(tpd) FILTER (WHERE yr = '2025') t25
                   FROM t GROUP BY 1)
        SELECT z.zone_id, z.zone_name, z.borough, z.in_crz, ROUND(t24, 1) trips_per_day_2024, ROUND(t25, 1) trips_per_day_2025,
               ROUND(100 * (t25 / t24 - 1), 2) pct_change,
               RANK() OVER (PARTITION BY z.in_crz ORDER BY t25 / t24) AS rank_biggest_drop,
               ROUND(100 * (t25 / t24 - 1) - AVG(100 * (t25 / t24 - 1)) OVER (PARTITION BY z.borough), 2) AS vs_borough_avg
        FROM w JOIN zone z ON z.zone_id = w.pu_zone_id WHERE t24 >= 50
        ORDER BY z.in_crz DESC, rank_biggest_drop""").df()
    zr.to_csv(O("zone_change_2025_vs_2024.csv"), index=False)
    res["crz_zones_biggest_drop_2025"] = zr[zr.in_crz].head(5)[["zone_name", "pct_change"]].to_dict("records")

    # ================================================================ 6. WEATHER (robustness + EDA)
    try:
        w = pd.read_csv(os.path.join(a.ref, "noaa_central_park_daily.csv"))
        w["pickup_date"] = pd.to_datetime(w["DATE"]).dt.date
        for c in ["PRCP", "SNOW"]:
            w[c] = pd.to_numeric(w.get(c), errors="coerce").fillna(0)
        con.register("weather_df", w[["pickup_date", "PRCP", "SNOW"]])
        con.execute("CREATE TABLE weather AS SELECT CAST(pickup_date AS DATE) pickup_date, PRCP, SNOW FROM weather_df")
        wx = con.execute("""
            WITH d AS (SELECT pickup_date, SUM(trips) trips FROM daily GROUP BY 1)
            SELECT CASE WHEN SNOW > 0 THEN 'snow' WHEN PRCP >= 0.5 THEN 'heavy rain (0.5in+)'
                        WHEN PRCP > 0 THEN 'light rain' ELSE 'dry' END AS weather,
                   COUNT(*) AS n_days, ROUND(AVG(trips)) AS avg_trips_per_day
            FROM d JOIN weather USING (pickup_date) GROUP BY 1 ORDER BY avg_trips_per_day DESC""").df()
        wx.to_csv(O("eda_trips_by_weather.csv"), index=False)
        res["trips_by_weather"] = wx.to_dict("records")
        # Robustness: the 2025 who-paid numbers using dry days only
        dry = con.execute(f"""
            SELECT LEFT(month, 4) yr, SUBSTR(month, 6, 2) mon, platform, crz_touch, {msql}
            FROM daily JOIN weather USING (pickup_date)
            WHERE PRCP = 0 AND SNOW = 0 AND month BETWEEN '2024-01' AND '2025-12' GROUP BY ALL""").df()
        dry["platform"] = dry.platform.map(PNAME)
        out = []
        for p in ["Uber", "Lyft"]:
            for k in ["rider_total_per_trip", "base_fare_per_trip", "driver_pay_per_trip", "toll_per_trip"]:
                vals = []
                for mon in dry.mon.unique():
                    s = dry[(dry.platform == p) & (dry.mon == mon)].set_index(["yr", "crz_touch"])[k]
                    if all(i in s.index for i in [("2024", 1), ("2024", 0), ("2025", 1), ("2025", 0)]):
                        vals.append((s[("2025", 1)] - s[("2025", 0)]) - (s[("2024", 1)] - s[("2024", 0)]))
                allv = raw25.get((p, k), np.nan)
                out.append({"platform": p, "metric": k, "raw_change_2025_dry_days": np.mean(vals) if vals else np.nan,
                            "raw_change_2025_all_days": allv})
        rob = pd.DataFrame(out)
        rob.round(4).to_csv(O("robustness_dry_days.csv"), index=False)
        res["robustness_dry_days"] = rob.round(3).to_dict("records")
    except Exception as e:  # noqa: BLE001
        res["weather"] = f"skipped: {type(e).__name__}: {str(e)[:150]}"

    # ================================================================ 7. MONGODB DOCUMENTS (one per zone)
    zm = con.execute("""
        SELECT pu_zone_id, month, platform, crz_touch, SUM(trips) AS trips, ROUND(SUM(sum_rider_total), 2) AS rider_total,
               ROUND(SUM(sum_base_fare), 2) AS base_fare, ROUND(SUM(sum_driver_pay), 2) AS driver_pay,
               ROUND(SUM(sum_cbd_fee), 2) AS toll, ROUND(SUM(sum_miles), 1) AS miles,
               ROUND(SUM(sum_trip_minutes), 1) AS "minutes", COUNT(DISTINCT pickup_date) AS "days"
        FROM daily GROUP BY ALL ORDER BY ALL""").df()
    zm["platform"] = zm.platform.map(PNAME)
    zinfo = con.execute("SELECT * FROM zone").df().set_index("zone_id")
    zchg = zr.set_index("zone_id")
    n_docs = 0
    with open(O("zone_docs.jsonl"), "w") as f:
        for zid, g in zm.groupby("pu_zone_id"):
            if zid not in zinfo.index:
                continue
            zi = zinfo.loc[zid]
            doc = {"_id": int(zid), "zone_name": zi.zone_name, "borough": zi.borough, "service_zone": zi.service_zone,
                   "in_crz": bool(zi.in_crz), "is_edge_zone": bool(zi.is_edge_zone),
                   "trips_per_day_2024": float(zchg.loc[zid, "trips_per_day_2024"]) if zid in zchg.index else None,
                   "trips_per_day_2025": float(zchg.loc[zid, "trips_per_day_2025"]) if zid in zchg.index else None,
                   "pct_change_2025_vs_2024": float(zchg.loc[zid, "pct_change"]) if zid in zchg.index else None,
                   "monthly": [{"month": r.month, "platform": r.platform, "crz_touch": int(r.crz_touch),
                                "trips": int(r.trips), "rider_total": float(r.rider_total), "base_fare": float(r.base_fare),
                                "driver_pay": float(r.driver_pay), "toll": float(r.toll), "miles": float(r.miles),
                                "minutes": float(r.minutes), "days": int(r.days)} for r in g.itertuples()]}
            f.write(json.dumps(doc) + "\n")
            n_docs += 1
    res["zone_docs"] = n_docs

    # "Ask it twice", number 1 of 2 (the second comes from MQL in MongoDB):
    a1 = con.execute("""SELECT SUM(trips) trips, ROUND(SUM(sum_rider_total) / SUM(trips), 4) rider_total_per_trip
                        FROM daily WHERE platform = 'HV0003' AND crz_touch = 1 AND month LIKE '2025-%'""").df().iloc[0]
    res["ask_it_twice_sql"] = {"question": "Uber trips touching the toll zone in 2025, and average rider total per trip",
                               "trips": int(a1.trips), "rider_total_per_trip": float(a1.rider_total_per_trip)}

    with open(O("summary.json"), "w") as f:
        json.dump(res, f, indent=2, default=str)

    # ================================================================ console summary
    print(f"\nData: {res['shape']['first_month']} to {res['shape']['last_month']} ({res['shape']['n_months']} months), "
          f"{res['raw_rows_total']:,} raw rows -> {int(res['shape']['clean_trips']):,} clean trips ({res['pct_kept_total']}% kept)")
    print(f"Gold rows: {res['gold_rows']:,}; duplicate keys at the grain (2025): {res['gold_duplicate_keys_2025']}")
    print(f"Reconciliation: {res['months_not_reconciling']} months off; total difference {res['reconciliation_total_difference']}")
    print(f"vs TLC published: {res['vs_tlc_published']}")
    print(f"Lyft share of trips: {res['lyft_share']}")
    print("\nMissing values (share of raw rows, by year):"); print(ny.to_string())
    show = ["toll_per_trip", "rider_total_per_trip", "base_fare_per_trip", "driver_pay_per_trip",
            "platform_margin_per_trip", "trips_per_day", "mph", "driver_pay_per_hour", "take_rate"]
    print("\nEffects beyond the normal yearly drift (noise = sd of 24 no-toll months):")
    print(head[head.metric.isin(show)][["platform", "comparison", "metric", "raw_change", "normal_yearly_drift",
                                        "effect", "noise_sd", "beyond_2sd"]].round(3).to_string(index=False))
    print("\nBiggest 2025 drops among toll-zone pickup zones:"); print(zr[zr.in_crz].head(5).to_string(index=False))
    print(f"\nWeather: {res.get('trips_by_weather', res.get('weather'))}")
    print(f"Robustness, dry days only: {res.get('robustness_dry_days')}")
    print(f"\nAsk it twice (SQL side): {res['ask_it_twice_sql']}")
    print(f"zone_docs.jsonl: {n_docs} documents")


if __name__ == "__main__":
    main()
