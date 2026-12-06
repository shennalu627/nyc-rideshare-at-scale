"""
checkin_eda.py  —  DuckDB EDA + first results on the gold tables.

Run on your laptop after copying the (small) gold tables down from GCS:
    gsutil -m cp -r gs://$BUCKET/lake/agg_zone_hour gs://$BUCKET/lake/dim_zone \
                    gs://$BUCKET/lake/cleaning_log  data/lake/
    python eda/checkin_eda.py --lake data/lake --out results

Writes into --out:
    results.json             every headline number for the slides
    missing_values.csv       share of NULLs per column per month (raw rows)
    distributions.csv        percentiles of miles, minutes, fare, driver pay, wait; raw vs kept
    zone_rank.csv            zones ranked by trip change net of placebo (window function)
    cleaning_summary.csv     rows dropped per rule per month
    fee_validation_zones.csv zones whose data disagrees with the in_crz flag
    did_table.csv            pre/post x CRZ/non-CRZ x platform metrics + DiD + DDD
    zone_doc_example.json    what one MongoDB zone document will look like
    fig1_daily_trips.png  fig2_fee_validation.png  fig3_did.png

Design of the first result
--------------------------
Toll start: Sun Jan 5 2025. Window "2024/25": pre = Dec 1 – Jan 4, post = Jan 6 – Jan 31.
Placebo "2023/24": the same calendar dates one year earlier, when no toll existed.
  DiD  = (CRZ post − CRZ pre) − (non-CRZ post − non-CRZ pre)       per season
  DDD  = DiD(2024/25) − DiD(2023/24)
The placebo removes the Christmas → January swing that hits CRZ and non-CRZ trips differently.
"""
import argparse
import json
import os

import duckdb
import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

BLUE, ORANGE, GRAY = "#2a78d6", "#eb6834", "#9a9890"
INK, INK2 = "#0b0b0b", "#52514e"
PLATFORM_NAME = {"HV0003": "Uber", "HV0005": "Lyft"}

SEASONS = {
    "2024/25 (toll)":   {"pre": ("2024-12-01", "2025-01-04"), "post": ("2025-01-06", "2025-01-31")},
    "2023/24 (placebo)": {"pre": ("2023-12-01", "2024-01-04"), "post": ("2024-01-06", "2024-01-31")},
}

METRICS = {   # name -> SQL ratio of sums (never an average of averages)
    "trips_per_day":         "SUM(trips) / COUNT(DISTINCT pickup_date)",
    "rider_total_per_trip":  "SUM(sum_rider_total) / SUM(trips)",
    "base_fare_per_trip":    "SUM(sum_base_fare) / SUM(trips)",
    "driver_pay_per_trip":   "SUM(sum_driver_pay) / SUM(trips)",
    "cbd_fee_per_trip":      "SUM(sum_cbd_fee) / SUM(trips)",
    "base_fare_per_mile":    "SUM(sum_base_fare) / SUM(sum_miles)",
    "driver_pay_per_hour":   "SUM(sum_driver_pay) / (SUM(sum_trip_minutes) / 60)",
    "take_rate":             "1 - SUM(sum_driver_pay) / SUM(sum_base_fare)",
    "wait_minutes":          "SUM(sum_wait_minutes) / NULLIF(SUM(trips_with_wait), 0)",
    "miles_per_trip":        "SUM(sum_miles) / SUM(trips)",
}


def style(ax):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color("#cfcdc6")
    ax.tick_params(colors=INK2, labelsize=9)
    ax.grid(axis="y", color="#ebe9e3", linewidth=0.8)
    ax.set_axisbelow(True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--out", default="results")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute(f"CREATE VIEW agg  AS SELECT * FROM read_parquet('{a.lake}/agg_zone_hour/**/*.parquet', hive_partitioning=true)")
    con.execute(f"CREATE VIEW zone AS SELECT * FROM read_parquet('{a.lake}/dim_zone/*.parquet')")
    con.execute(f"CREATE VIEW clog AS SELECT * FROM read_parquet('{a.lake}/cleaning_log/*.parquet')")
    con.execute(f"CREATE VIEW pnull AS SELECT * FROM read_parquet('{a.lake}/profile_nulls/*.parquet')")
    con.execute(f"CREATE VIEW pdist AS SELECT * FROM read_parquet('{a.lake}/profile_dist/*.parquet')")
    res = {}

    # ---------------------------------------------------------------- 0. shape: missing values + distributions
    nulls = con.execute("SELECT * FROM pnull ORDER BY source_month").df()
    long = nulls.melt(id_vars=["source_month", "raw_rows"], var_name="column", value_name="null_share")
    long.to_csv(f"{a.out}/missing_values.csv", index=False)
    miss = long[long.null_share > 0].sort_values(["column", "source_month"])
    res["columns_with_missing"] = {f"{r.column}|{r.source_month}": round(r.null_share, 4) for r in miss.itertuples()}
    dist = con.execute("SELECT * FROM pdist ORDER BY metric, stage DESC, source_month").df()
    dist.round(2).to_csv(f"{a.out}/distributions.csv", index=False)

    # ---------------------------------------------------------------- 1. data checks
    clean = con.execute("""
        SELECT source_month, clean_reason, rows,
               rows * 1.0 / SUM(rows) FILTER (WHERE clean_reason <> 'duplicate')
                    OVER (PARTITION BY source_month) AS share_of_raw
        FROM clog ORDER BY source_month, rows DESC""").df()
    clean.to_csv(f"{a.out}/cleaning_summary.csv", index=False)
    raw_rows = int(clean.loc[clean.clean_reason != "duplicate", "rows"].sum())
    kept = int(con.execute("SELECT SUM(trips) FROM agg").fetchone()[0])
    res["raw_rows_read"] = raw_rows
    res["clean_trips"] = kept
    res["share_kept"] = kept / raw_rows
    res["agg_rows"] = int(con.execute("SELECT COUNT(*) FROM agg").fetchone()[0])
    res["months"] = sorted(clean.source_month.unique().tolist())
    # Key check: the grain really is unique
    res["grain_duplicates"] = int(con.execute("""
        SELECT COUNT(*) FROM (SELECT pickup_date, pickup_hour, pu_zone_id, platform, crz_touch, COUNT(*) c
                              FROM agg GROUP BY ALL HAVING c > 1)""").fetchone()[0])
    res["zones_in_crz_flag"] = int(con.execute("SELECT COUNT(*) FROM zone WHERE in_crz").fetchone()[0])

    # ---------------------------------------------------------------- 2. validate the CRZ flag with the fee
    fv = con.execute("""
        SELECT crz_touch, platform, SUM(trips_fee_charged) * 1.0 / SUM(trips) AS fee_rate, SUM(trips) AS trips
        FROM agg WHERE post_toll = 1 GROUP BY ALL ORDER BY ALL""").df()
    res["fee_rate_post"] = {f"{PLATFORM_NAME.get(r.platform, r.platform)}_crz{int(r.crz_touch)}": round(r.fee_rate, 4)
                            for r in fv.itertuples()}
    z = con.execute("""
        SELECT z.zone_id, z.zone_name, z.borough, z.in_crz, z.is_edge_zone,
               SUM(a.trips_fee_charged) FILTER (WHERE a.crz_touch = 1) * 1.0
                 / NULLIF(SUM(a.trips) FILTER (WHERE a.crz_touch = 1), 0) AS fee_rate_touching,
               SUM(a.trips_fee_charged) FILTER (WHERE a.crz_touch = 0) * 1.0
                 / NULLIF(SUM(a.trips) FILTER (WHERE a.crz_touch = 0), 0) AS fee_rate_not_touching,
               SUM(a.trips) AS trips
        FROM agg a JOIN zone z ON a.pu_zone_id = z.zone_id
        WHERE a.post_toll = 1 GROUP BY ALL""").df()
    # A pickup zone's own fee rate: CRZ zones -> touching trips; other zones -> trips that never touch the CRZ.
    z["fee_rate_own"] = z.apply(lambda r: r.fee_rate_touching if r.in_crz else r.fee_rate_not_touching, axis=1)
    bad = z[(z.in_crz & (z.fee_rate_own < 0.90)) | (~z.in_crz & (z.fee_rate_own > 0.20))]
    bad.sort_values("trips", ascending=False).to_csv(f"{a.out}/fee_validation_zones.csv", index=False)
    res["zones_disagreeing_with_flag"] = bad[["zone_id", "zone_name", "in_crz", "fee_rate_own"]].round(3).to_dict("records")

    fig, ax = plt.subplots(figsize=(8, 3.2), dpi=200)
    for i, (flag, label, col) in enumerate([(True, "Zones flagged in CRZ", BLUE), (False, "Zones outside CRZ", ORANGE)]):
        d = z[z.in_crz == flag].dropna(subset=["fee_rate_own"])
        jitter = (d.zone_id % 7 - 3) * 0.04
        ax.scatter(d.fee_rate_own * 100, [i + j for j in jitter], s=22, color=col, edgecolor="white", linewidth=0.8)
    ax.set_yticks([0, 1], ["Flagged in CRZ\n(trips touching CRZ)", "Outside CRZ\n(trips not touching CRZ)"])
    ax.set_xlim(-3, 103)
    ax.set_xlabel("Share of post-toll trips charged cbd_congestion_fee (%) — one dot per pickup zone", color=INK2, fontsize=9)
    ax.set_title("The zone flag agrees with who actually paid the toll", loc="left", color=INK, fontsize=11)
    style(ax)
    ax.grid(axis="x", color="#ebe9e3", linewidth=0.8)
    fig.tight_layout()
    fig.savefig(f"{a.out}/fig2_fee_validation.png")
    plt.close(fig)

    # ---------------------------------------------------------------- 3. daily trips, indexed
    daily = con.execute("""
        SELECT pickup_date, crz_touch, SUM(trips) AS trips FROM agg GROUP BY ALL ORDER BY ALL""").df()
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.4), dpi=200, sharey=True)
    for ax, flag, title in [(axes[0], 1, "Trips touching the CRZ"), (axes[1], 0, "Trips not touching the CRZ")]:
        for season, col in [("2024/25 (toll)", BLUE), ("2023/24 (placebo)", GRAY)]:
            lo, hi = SEASONS[season]["pre"][0], SEASONS[season]["post"][1]
            d = daily[(daily.crz_touch == flag) & (daily.pickup_date.astype(str) >= lo) & (daily.pickup_date.astype(str) <= hi)].copy()
            if d.empty:
                continue
            base = d[d.pickup_date.astype(str) <= SEASONS[season]["pre"][1]].trips.mean()
            d["day"] = (d.pickup_date - d.pickup_date.min()).dt.days
            ax.plot(d.day, d.trips / base * 100, color=col, linewidth=2, label=season)
        ax.axvline(35, color=INK2, linewidth=1, linestyle="--")
        ax.text(35.5, ax.get_ylim()[1] if ax.lines else 100, " Jan 5", color=INK2, fontsize=8, va="top")
        ax.set_title(title, loc="left", color=INK, fontsize=10)
        ax.set_xlabel("Days since Dec 1", color=INK2, fontsize=9)
        style(ax)
    axes[0].set_ylabel("Daily trips (Dec 1 – Jan 4 avg = 100)", color=INK2, fontsize=9)
    axes[1].legend(frameon=False, fontsize=8, loc="lower right")
    fig.tight_layout()
    fig.savefig(f"{a.out}/fig1_daily_trips.png")
    plt.close(fig)

    # ---------------------------------------------------------------- 4. DiD and DDD
    rows = []
    msql = ",\n".join(f"{v} AS {k}" for k, v in METRICS.items())
    for season, w in SEASONS.items():
        for period, (lo, hi) in w.items():
            df = con.execute(f"""
                SELECT platform, crz_touch, {msql}
                FROM agg WHERE pickup_date BETWEEN DATE '{lo}' AND DATE '{hi}'
                GROUP BY ALL""").df()
            df["season"], df["period"] = season, period
            rows.append(df)
    m = pd.concat(rows)
    out = []
    for (season, plat), g in m.groupby(["season", "platform"]):
        def val(flag, period, metric):
            s = g[(g.crz_touch == flag) & (g.period == period)][metric]
            return float(s.iloc[0]) if len(s) else float("nan")
        for metric in METRICS:
            r = {"season": season, "platform": PLATFORM_NAME.get(plat, plat), "metric": metric,
                 "crz_pre": val(1, "pre", metric), "crz_post": val(1, "post", metric),
                 "non_pre": val(0, "pre", metric), "non_post": val(0, "post", metric)}
            r["did"] = (r["crz_post"] - r["crz_pre"]) - (r["non_post"] - r["non_pre"])
            out.append(r)
    did = pd.DataFrame(out)
    ddd = (did.pivot_table(index=["platform", "metric"], columns="season", values="did").reset_index())
    if "2024/25 (toll)" in ddd and "2023/24 (placebo)" in ddd:
        ddd["ddd"] = ddd["2024/25 (toll)"] - ddd["2023/24 (placebo)"]
    did = did.merge(ddd[["platform", "metric"] + (["ddd"] if "ddd" in ddd else [])], on=["platform", "metric"], how="left")
    did.round(4).to_csv(f"{a.out}/did_table.csv", index=False)
    res["did"] = {f"{r.platform}|{r.metric}|{r.season}": round(r.did, 4) for r in did.itertuples()}
    if "ddd" in did:
        res["ddd"] = {f"{r.platform}|{r.metric}": round(r.ddd, 4) for r in did.drop_duplicates(["platform", "metric"]).itertuples()}

    # Figure 3: per-trip dollars — where did the $1.50 go?
    show = ["cbd_fee_per_trip", "rider_total_per_trip", "base_fare_per_trip", "driver_pay_per_trip"]
    labels = ["Toll charged", "Rider total (excl. tip)", "Base fare", "Driver pay"]
    col = "ddd" if "ddd" in did else "did"
    d = did.drop_duplicates(["platform", "metric"])
    fig, ax = plt.subplots(figsize=(8, 3.6), dpi=200)
    for k, (plat, c) in enumerate([("Uber", BLUE), ("Lyft", ORANGE)]):
        vals = [float(d[(d.platform == plat) & (d.metric == mt)][col].iloc[0]) if len(d[(d.platform == plat) & (d.metric == mt)]) else 0 for mt in show]
        ys = [i + (k - 0.5) * 0.36 for i in range(len(show))]
        ax.barh(ys, vals, height=0.34, color=c, label=plat)
        for y, v in zip(ys, vals):
            ax.text(v + (0.03 if v >= 0 else -0.03), y, (f"+${v:.2f}" if v >= 0 else f"−${-v:.2f}"), va="center",
                    ha="left" if v >= 0 else "right", fontsize=8, color=INK)
    lo_x, hi_x = ax.get_xlim()
    ax.set_xlim(lo_x - 0.35 if lo_x < 0 else lo_x, hi_x + 0.3)
    ax.axvline(0, color="#cfcdc6", linewidth=1)
    ax.axvline(1.5, color=INK2, linewidth=1, linestyle="--")
    ax.set_yticks(range(len(show)), labels)
    ax.invert_yaxis()
    ax.text(1.5, -0.62, " $1.50 toll", color=INK2, fontsize=8, va="bottom")
    ax.set_xlabel("Change per trip, CRZ vs non-CRZ, net of last year's placebo ($)", color=INK2, fontsize=9)
    ax.set_title("First read: who absorbed the $1.50 per trip?", loc="left", color=INK, fontsize=11)
    ax.legend(frameon=False, fontsize=8, loc="lower right")
    style(ax)
    ax.grid(axis="x", color="#ebe9e3", linewidth=0.8)
    ax.grid(axis="y", visible=False)
    fig.tight_layout()
    fig.savefig(f"{a.out}/fig3_did.png")
    plt.close(fig)

    # ---------------------------------------------------------------- 4b. window query: which CRZ zones lost most trips?
    # Per pickup zone: % change in trips/day post vs pre, minus the same change in the placebo year,
    # then RANK() OVER the CRZ zones. (A window function, one of the course's "complex query" items.)
    t, p = SEASONS["2024/25 (toll)"], SEASONS["2023/24 (placebo)"]
    zr = con.execute(f"""
        WITH per_zone AS (
          SELECT pu_zone_id,
            SUM(trips) FILTER (WHERE pickup_date BETWEEN DATE '{t['pre'][0]}' AND DATE '{t['pre'][1]}')  / {(pd.Timestamp(t['pre'][1]) - pd.Timestamp(t['pre'][0])).days + 1}  AS t_pre,
            SUM(trips) FILTER (WHERE pickup_date BETWEEN DATE '{t['post'][0]}' AND DATE '{t['post'][1]}') / {(pd.Timestamp(t['post'][1]) - pd.Timestamp(t['post'][0])).days + 1} AS t_post,
            SUM(trips) FILTER (WHERE pickup_date BETWEEN DATE '{p['pre'][0]}' AND DATE '{p['pre'][1]}')  / {(pd.Timestamp(p['pre'][1]) - pd.Timestamp(p['pre'][0])).days + 1}  AS p_pre,
            SUM(trips) FILTER (WHERE pickup_date BETWEEN DATE '{p['post'][0]}' AND DATE '{p['post'][1]}') / {(pd.Timestamp(p['post'][1]) - pd.Timestamp(p['post'][0])).days + 1} AS p_post
          FROM agg GROUP BY pu_zone_id)
        SELECT z.zone_id, z.zone_name, z.in_crz,
               ROUND(t_pre, 1) AS trips_per_day_pre,
               ROUND(100 * (t_post / t_pre - p_post / p_pre), 2) AS pct_change_net_of_placebo,
               RANK() OVER (PARTITION BY z.in_crz ORDER BY (t_post / t_pre - p_post / p_pre)) AS rank_biggest_drop
        FROM per_zone JOIN zone z ON z.zone_id = per_zone.pu_zone_id
        WHERE t_pre > 0 AND p_pre > 0 AND p_post > 0
        ORDER BY z.in_crz DESC, rank_biggest_drop""").df()
    zr.to_csv(f"{a.out}/zone_rank.csv", index=False)
    res["crz_zones_biggest_drop"] = zr[zr.in_crz].head(5)[["zone_name", "pct_change_net_of_placebo"]].to_dict("records")

    # ---------------------------------------------------------------- 5. one MongoDB zone document (preview)
    zid = 161  # Midtown Center
    zinfo = con.execute(f"SELECT * FROM zone WHERE zone_id = {zid}").df().iloc[0]
    monthly = con.execute(f"""
        SELECT strftime(pickup_date, '%Y-%m') AS month, platform,
               SUM(trips) AS trips,
               ROUND({METRICS['base_fare_per_mile']}, 3) AS base_fare_per_mile,
               ROUND({METRICS['driver_pay_per_hour']}, 2) AS driver_pay_per_hour,
               ROUND({METRICS['take_rate']}, 4) AS take_rate,
               ROUND({METRICS['wait_minutes']}, 2) AS wait_minutes
        FROM agg WHERE pu_zone_id = {zid} GROUP BY ALL ORDER BY ALL""").df()
    doc = {"_id": int(zid), "zone_name": zinfo.zone_name, "borough": zinfo.borough,
           "in_crz": bool(zinfo.in_crz),
           "monthly": [{**r, "platform": PLATFORM_NAME.get(r["platform"], r["platform"]), "trips": int(r["trips"])}
                       for r in monthly.to_dict("records")]}
    with open(f"{a.out}/zone_doc_example.json", "w") as f:
        json.dump(doc, f, indent=2, default=float)

    with open(f"{a.out}/results.json", "w") as f:
        json.dump(res, f, indent=2, default=str)

    # ---------------------------------------------------------------- print what goes on the slides
    print(f"\nMonths: {res['months']}")
    print(f"Raw rows read: {raw_rows:,}   clean Uber+Lyft trips: {kept:,}  ({res['share_kept']:.1%} kept)")
    print(f"agg_zone_hour rows: {res['agg_rows']:,}   duplicate keys at the grain: {res['grain_duplicates']}")
    print(f"Post-toll fee rate by group: {res['fee_rate_post']}")
    print(f"Zones disagreeing with the CRZ flag: {len(bad)}")
    print("\nColumns with missing values (share of raw rows):")
    print(miss[["source_month", "column", "null_share"]].round(4).to_string(index=False) if len(miss) else "  none")
    print("\nDistributions, kept rows (percentiles):")
    print(dist[dist.stage == "kept"].drop(columns="stage").round(2).to_string(index=False))
    print("\nDistributions, raw rows — max shows the outliers the cleaning rules remove:")
    print(dist[dist.stage == "raw"][["source_month", "metric", "min", "p99", "max"]].round(2).to_string(index=False))
    print("\nCRZ pickup zones with the biggest drop in trips/day, net of placebo (window RANK):")
    print(zr[zr.in_crz].head(5)[["zone_name", "trips_per_day_pre", "pct_change_net_of_placebo", "rank_biggest_drop"]].to_string(index=False))
    print("\nDiD table (per trip $, per mile $, per hour $, take rate, minutes):")
    print(did[did.metric.isin(show + ['driver_pay_per_hour', 'take_rate', 'wait_minutes', 'trips_per_day'])]
          [["season", "platform", "metric", "crz_pre", "crz_post", "non_pre", "non_post", "did"] + (["ddd"] if "ddd" in did else [])]
          .round(3).to_string(index=False))


if __name__ == "__main__":
    main()
