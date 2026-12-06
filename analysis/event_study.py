"""
event_study.py — the main estimate: did the toll change the gap between toll-zone trips and all other trips
by more than a normal year does?

  gap(m)    = metric for trips touching the toll zone  minus  the same metric for all other trips, month m
              (for trip counts: the log of the ratio, reported as % change)
  yoy(m)    = gap(m) - gap(same month a year earlier)         year-over-year change, so seasons cancel
  trend     = average yoy over the 24 months of 2023 and 2024 (no toll anywhere: the normal yearly drift)
  noise     = standard deviation of those 24 placebo months
  effect    = average yoy in 2025 (first toll year)  minus  trend
  year two  = average yoy in 2026 (toll in both years) minus trend; near 0 means a one-time step, not a growing effect

An effect counts when it is larger than 2 x noise. 2020-2022 are not used as placebo years because COVID
reshaped Manhattan travel in those years.

Run on its own from a results folder (no DuckDB needed):
  python analysis/event_study.py --results results_final
"""
import argparse
import json
import os

import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402

BLUE, ORANGE, GRAY, INK, INK2, RULE = "#2a78d6", "#eb6834", "#9a9890", "#0b0b0b", "#52514e", "#ebe9e3"
COLOR = {"Uber": BLUE, "Lyft": ORANGE}
PLACEBO_YEARS, TOLL_YEAR, YEAR_TWO = (2023, 2024), 2025, 2026
METRICS = ["trips_per_day", "rider_total_per_trip", "base_fare_per_trip", "driver_pay_per_trip", "toll_per_trip",
           "platform_margin_per_trip", "tips_per_trip", "minutes_per_trip", "miles_per_trip", "mph",
           "base_fare_per_mile", "driver_pay_per_hour", "take_rate", "wait_minutes"]


def style(ax, grid="y"):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color("#cfcdc6")
    ax.tick_params(colors=INK2, labelsize=8)
    ax.grid(axis=grid, color=RULE, linewidth=0.8)
    ax.set_axisbelow(True)


def yoy_table(mm):
    """mm: month, platform, crz_touch, metric columns (platform already Uber/Lyft)."""
    rows = []
    for (p, mo), g in mm.groupby(["platform", "month"]):
        if set(g.crz_touch) != {0, 1}:
            continue
        a1, a0 = g[g.crz_touch == 1].iloc[0], g[g.crz_touch == 0].iloc[0]
        r = {"platform": p, "month": mo}
        for k in METRICS:
            if k in a1:
                r[k] = np.log(a1[k] / a0[k]) if k == "trips_per_day" else a1[k] - a0[k]
        rows.append(r)
    gap = pd.DataFrame(rows)
    gap["year"], gap["mon"] = gap.month.str[:4].astype(int), gap.month.str[5:]
    prev = gap.assign(year=gap.year + 1)
    y = gap.merge(prev, on=["platform", "year", "mon"], suffixes=("", "_prev"))
    out = y[["platform", "month", "year"]].copy()
    for k in METRICS:
        if k in y:
            out[k] = y[k] - y[k + "_prev"]
    out["kind"] = np.select([out.year.isin(PLACEBO_YEARS), out.year == TOLL_YEAR, out.year == YEAR_TWO],
                            ["placebo (no toll)", "toll year 2025", "year two 2026"], "other")
    return out.sort_values(["platform", "month"])


def headline(yoy):
    rows = []
    for p in ["Uber", "Lyft"]:
        d = yoy[yoy.platform == p]
        pl = d[d.kind == "placebo (no toll)"]
        for k in METRICS:
            if k not in d:
                continue
            trend, sd = pl[k].mean(), pl[k].std(ddof=1)
            for label, kind in [("2025 vs 2024", "toll year 2025"), ("2026 vs 2025", "year two 2026")]:
                sel = d[d.kind == kind][k]
                if sel.empty:
                    continue
                raw = sel.mean()
                adj = raw - trend
                r = {"platform": p, "metric": k, "comparison": label, "months": len(sel),
                     "raw_change": raw, "normal_yearly_drift": trend, "effect": adj, "noise_sd": sd,
                     "beyond_2sd": bool(abs(adj) > 2 * sd) if sd > 0 else bool(abs(adj) > 0)}
                if k == "trips_per_day":  # log units -> %
                    for c in ["raw_change", "normal_yearly_drift", "effect", "noise_sd"]:
                        r[c] = 100 * (np.exp(r[c]) - 1) if c != "noise_sd" else 100 * r[c]
                rows.append(r)
    return pd.DataFrame(rows)


def charts(yoy, head, out):
    O = lambda f: os.path.join(out, f)  # noqa: E731
    # Figure: event study, year-over-year change with the normal-drift band
    panels = [("rider_total_per_trip", "Rider pays (excl. tip)"), ("base_fare_per_trip", "Base fare"),
              ("driver_pay_per_trip", "Driver pay")]
    fig, axes = plt.subplots(2, 3, figsize=(12, 5.6), dpi=200, sharex=True)
    for i, p in enumerate(["Uber", "Lyft"]):
        d = yoy[(yoy.platform == p) & (yoy.kind != "other")]
        pl = d[d.kind == "placebo (no toll)"]
        for j, (k, t) in enumerate(panels):
            ax = axes[i, j]
            x = pd.to_datetime(d.month)
            trend, sd = pl[k].mean(), pl[k].std(ddof=1)
            ax.axhspan(trend - 2 * sd, trend + 2 * sd, color=GRAY, alpha=0.15, lw=0)
            ax.axhline(trend, color=GRAY, lw=1)
            if k == "rider_total_per_trip":
                ax.axhline(trend + 1.5, color=INK2, ls="--", lw=0.8)
                ax.text(x.min(), trend + 1.5, " normal drift + $1.50", fontsize=7, color=INK2, va="bottom")
            for kind, c, lab in [("placebo (no toll)", GRAY, "2023-24: no toll"),
                                 ("toll year 2025", COLOR[p], "2025: first toll year"),
                                 ("year two 2026", COLOR[p], "2026: toll both years")]:
                s = d[d.kind == kind]
                ax.scatter(pd.to_datetime(s.month), s[k], s=16, color=c, label=lab,
                           alpha=1 if kind != "year two 2026" else 0.45, edgecolor="white", linewidth=0.5)
            ax.axvline(pd.Timestamp("2025-01-01"), color=INK2, ls=":", lw=0.8)
            ax.set_title(f"{p}: {t}", loc="left", fontsize=9, color=INK)
            ax.xaxis.set_major_locator(mdates.YearLocator())
            ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
            style(ax)
    axes[0, 0].legend(frameon=False, fontsize=7, loc="upper left")
    fig.supylabel("Year-over-year change in the zone-minus-rest gap ($ per trip)", fontsize=8, color=INK2)
    fig.suptitle("Toll-zone prices vs the rest of the city, change from the same month a year earlier "
                 "(grey band = normal yearly drift ± 2 sd)", x=0.01, ha="left", fontsize=10.5, color=INK)
    fig.tight_layout()
    fig.savefig(O("fig2_event_study.png"))
    plt.close(fig)

    # Figure: who paid, 2025, drift-adjusted
    comp = [("toll_per_trip", "Toll charged"), ("rider_total_per_trip", "Rider pays (excl. tip)"),
            ("base_fare_per_trip", "Base fare"), ("driver_pay_per_trip", "Driver pay"),
            ("platform_margin_per_trip", "Platform keeps (fare − pay)")]
    h = head[head.comparison == "2025 vs 2024"].set_index(["platform", "metric"])
    fig, ax = plt.subplots(figsize=(8.8, 3.9), dpi=200)
    for kidx, p in enumerate(["Uber", "Lyft"]):
        ys = [i + (kidx - 0.5) * 0.36 for i in range(len(comp))]
        vals = [h.loc[(p, k), "effect"] for k, _ in comp]
        errs = [2 * h.loc[(p, k), "noise_sd"] for k, _ in comp]
        ax.barh(ys, vals, height=0.34, color=COLOR[p], label=p, xerr=errs,
                error_kw={"ecolor": INK2, "lw": 0.8, "capsize": 2})
        for y, v, e in zip(ys, vals, errs):
            xpos = max(v, 0) + e + 0.08 if v >= 0 else min(v, 0) - e - 0.08
            ax.text(xpos, y, (f"+${v:.2f}" if v >= 0 else f"−${-v:.2f}"), va="center",
                    ha="left" if v >= 0 else "right", fontsize=7.5, color=INK)
    ax.set_yticks(range(len(comp)), [t for _, t in comp])
    ax.invert_yaxis()
    lo, hi = ax.get_xlim()
    ax.set_xlim(lo - 0.5, hi + 0.6)
    ax.axvline(0, color="#cfcdc6", lw=1)
    ax.axvline(1.5, color=INK2, ls="--", lw=0.8)
    ax.text(1.5, -0.62, " $1.50", fontsize=7.5, color=INK2, va="bottom")
    ax.set_xlabel("2025 change per toll-zone trip beyond the normal yearly drift ($); whiskers = 2 sd of no-toll months",
                  fontsize=8, color=INK2)
    ax.set_title("Who paid the $1.50 in 2025", loc="left", fontsize=11, color=INK)
    ax.legend(frameon=False, fontsize=8, loc="lower right")
    style(ax, "x")
    fig.tight_layout()
    fig.savefig(O("fig3_who_paid.png"))
    plt.close(fig)

    # Figure: trips and speed (drift-adjusted, monthly)
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.3), dpi=200)
    for ax, (k, t, pct) in zip(axes, [("trips_per_day", "Toll-zone trips vs the rest, beyond normal drift (%)", True),
                                      ("mph", "Toll-zone trip speed vs the rest, beyond normal drift (mph)", False)]):
        for p in ["Uber", "Lyft"]:
            d = yoy[(yoy.platform == p) & (yoy.kind != "other")]
            pl = d[d.kind == "placebo (no toll)"]
            v = d[k] - pl[k].mean()
            if pct:
                v = 100 * (np.exp(v) - 1)
            ax.plot(pd.to_datetime(d.month), v, color=COLOR[p], lw=1.6, label=p, marker="o", ms=2.5)
        ax.axhline(0, color="#cfcdc6", lw=1)
        ax.axvline(pd.Timestamp("2025-01-01"), color=INK2, ls=":", lw=0.8)
        ax.set_title(t, loc="left", fontsize=9, color=INK)
        ax.xaxis.set_major_locator(mdates.YearLocator())
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
        style(ax)
    axes[0].legend(frameon=False, fontsize=8)
    fig.tight_layout()
    fig.savefig(O("fig4_trips_and_speed.png"))
    plt.close(fig)


def run(mm, out):
    yoy = yoy_table(mm)
    yoy.round(5).to_csv(os.path.join(out, "event_study_yoy_by_month.csv"), index=False)
    head = headline(yoy)
    head.round(4).to_csv(os.path.join(out, "headline_effects.csv"), index=False)
    charts(yoy, head, out)
    return yoy, head


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results_final")
    a = ap.parse_args()
    mm = pd.read_csv(os.path.join(a.results, "monthly_metrics_by_group.csv"))
    _, head = run(mm, a.results)
    show = ["toll_per_trip", "rider_total_per_trip", "base_fare_per_trip", "driver_pay_per_trip",
            "platform_margin_per_trip", "trips_per_day", "mph", "minutes_per_trip", "miles_per_trip",
            "driver_pay_per_hour", "take_rate", "wait_minutes"]
    print(head[head.metric.isin(show)][["platform", "comparison", "metric", "raw_change", "normal_yearly_drift",
                                        "effect", "noise_sd", "beyond_2sd"]].round(3).to_string(index=False))
    s = os.path.join(a.results, "summary.json")
    if os.path.exists(s):
        res = json.load(open(s))
        res["headline_drift_adjusted"] = {f"{r.platform}|{r.comparison}|{r.metric}": {
            "effect": round(r.effect, 4), "noise_sd": round(r.noise_sd, 4), "beyond_2sd": r.beyond_2sd}
            for r in head.itertuples()}
        json.dump(res, open(s, "w"), indent=2, default=str)
