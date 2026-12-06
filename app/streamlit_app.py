"""NYC Rideshare at Scale: who paid Manhattan's $1.50?  Streamlit app that reads MongoDB Atlas.

Run (Cloud Shell):  export MONGODB_URI='...'   (shell only)
                    streamlit run app/streamlit_app.py --server.port 8080 --server.headless true \
                        --server.enableCORS false --server.enableXsrfProtection false
then Web Preview > Preview on port 8080.
"""
import os
import sys

import altair as alt
import pandas as pd
import streamlit as st

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "mongo"))
from common import ASK_IT_TWICE_MQL, SEARCH_INDEX, SYNONYMS  # noqa: E402

UBER, LYFT = "#2a78d6", "#eb6834"          # categorical slots 1 and 2
DROP, RISE, MID = (227, 73, 72), (42, 120, 214), (240, 239, 236)   # diverging red <-> blue, gray midpoint
PLATFORM_SCALE = alt.Scale(domain=["Uber", "Lyft"], range=[UBER, LYFT])
TOLL_START = "2025-01"

st.set_page_config(page_title="Who paid Manhattan's $1.50?", layout="wide")


@st.cache_resource
def db():
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "mongo"))
    from common import get_db
    return get_db()


@st.cache_data(ttl=600)
def zones_summary():
    cur = db().zones.find({}, {"monthly": 0})
    return list(cur)


@st.cache_data(ttl=600)
def effects():
    return pd.DataFrame(list(db().effects.find({}, {"_id": 0})))


@st.cache_data(ttl=600)
def zone_monthly(zone_id):
    d = db().zones.find_one({"_id": zone_id}, {"monthly": 1, "zone_name": 1})
    return pd.DataFrame(d["monthly"]) if d else pd.DataFrame()


@st.cache_data(ttl=600)
def toll_zone_monthly():
    rows = db().zones.aggregate([
        {"$unwind": "$monthly"}, {"$match": {"monthly.crz_touch": 1}},
        {"$group": {"_id": {"month": "$monthly.month", "platform": "$monthly.platform"},
                    "trips": {"$sum": "$monthly.trips"}, "rider_total": {"$sum": "$monthly.rider_total"},
                    "driver_pay": {"$sum": "$monthly.driver_pay"}, "toll": {"$sum": "$monthly.toll"},
                    "base_fare": {"$sum": "$monthly.base_fare"}, "days": {"$max": "$monthly.days"}}}])
    df = pd.DataFrame([{**r["_id"], **{k: v for k, v in r.items() if k != "_id"}} for r in rows])
    return df.sort_values("month")


def search_zones(q):
    pipe = [{"$search": {"index": SEARCH_INDEX, "compound": {"should": [
                {"text": {"query": q, "path": "zone_name", "synonyms": SYNONYMS, "score": {"boost": {"value": 3}}}},
                {"autocomplete": {"query": q, "path": "zone_name", "fuzzy": {"maxEdits": 1, "prefixLength": 1}}}]}}},
            {"$limit": 8}, {"$project": {"zone_name": 1, "borough": 1}}]
    try:
        return list(db().zones.aggregate(pipe)), True
    except Exception:  # noqa: BLE001 - index missing or still building
        hits = db().zones.find({"zone_name": {"$regex": q, "$options": "i"}}, {"zone_name": 1, "borough": 1}).limit(8)
        return list(hits), False


def money(v):
    return f"{'+' if v >= 0 else '−'}${abs(v):.2f}"


# ---------------------------------------------------------------- header
st.title("Who paid Manhattan's $1.50?")
st.caption("Uber and Lyft trips in New York City, Feb 2019 – Sep 2026 (1.58 billion cleaned trips). "
           "The congestion toll on rideshare trips into Manhattan below 60th St started on Jan 5, 2025. "
           "Everything on this page is read live from MongoDB Atlas.")

eff = effects()
e25 = eff[eff.comparison == "2025 vs 2024"].set_index(["platform", "metric"]) if not eff.empty else None

if e25 is not None:
    c = st.columns(4)
    for col, (plat, met, label, fmt) in zip(c, [
            ("Uber", "toll_per_trip", "Toll charged per trip (Uber)", money),
            ("Uber", "rider_total_per_trip", "Rider pays, beyond normal drift (Uber)", money),
            ("Uber", "driver_pay_per_hour", "Driver pay per hour, beyond drift (Uber)", money),
            ("Uber", "platform_margin_per_trip", "Platform keeps, beyond drift (Uber)", money)]):
        r = e25.loc[(plat, met)]
        col.metric(label, fmt(r.effect))
        col.caption("✓ beyond normal noise" if r.beyond_2sd else "within normal noise")

# ---------------------------------------------------------------- who paid
st.subheader("1. Who paid the toll in 2025?")
st.write("Change per toll-zone trip in 2025, after removing the normal yearly drift seen in 2023–2024. "
         "Whiskers show ±2 standard deviations of the 24 no-toll months; a bar whose whisker crosses zero "
         "is within normal noise.")
if e25 is not None:
    order = ["toll_per_trip", "rider_total_per_trip", "base_fare_per_trip", "driver_pay_per_trip",
             "platform_margin_per_trip"]
    names = {"toll_per_trip": "Toll charged", "rider_total_per_trip": "Rider pays (excl. tip)",
             "base_fare_per_trip": "Base fare", "driver_pay_per_trip": "Driver pay",
             "platform_margin_per_trip": "Platform keeps"}
    w = eff[(eff.comparison == "2025 vs 2024") & eff.metric.isin(order)].copy()
    w["what"] = w.metric.map(names)
    w["lo"], w["hi"] = w.effect - 2 * w.noise_sd, w.effect + 2 * w.noise_sd
    w["significance"] = w.beyond_2sd.map({True: "beyond normal noise", False: "within normal noise"})
    y = alt.Y("what:N", sort=[names[m] for m in order], title=None, axis=alt.Axis(labelLimit=220))
    yo = alt.YOffset("platform:N", sort=["Uber", "Lyft"])
    tip = [alt.Tooltip("platform:N"), alt.Tooltip("what:N", title="metric"),
           alt.Tooltip("effect:Q", title="effect ($/trip)", format="+.2f"),
           alt.Tooltip("noise_sd:Q", title="noise sd", format=".2f"), alt.Tooltip("significance:N")]
    bars = alt.Chart(w).mark_bar(cornerRadiusEnd=4, height=14).encode(
        x=alt.X("effect:Q", title="$ per toll-zone trip, beyond normal yearly drift"), y=y, yOffset=yo,
        color=alt.Color("platform:N", scale=PLATFORM_SCALE, title=None), tooltip=tip)
    whisk = alt.Chart(w).mark_rule(strokeWidth=1.5, color="#52514e").encode(x="lo:Q", x2="hi:Q", y=y, yOffset=yo,
                                                                           tooltip=tip)
    zero = alt.Chart(pd.DataFrame({"x": [0]})).mark_rule(color="#8a8984").encode(x="x:Q")
    st.altair_chart((bars + whisk + zero).properties(height=320), width="stretch")
    with st.expander("Table view"):
        st.dataframe(w[["platform", "what", "raw_change", "normal_yearly_drift", "effect", "noise_sd", "significance"]]
                     .round(3), hide_index=True, width="stretch")

# ---------------------------------------------------------------- over time
st.subheader("2. Toll-zone trips over time")
metric = st.radio("Show", ["Rider pays per trip", "Driver pay per trip", "Toll per trip", "Trips per day"],
                  horizontal=True)
tm = toll_zone_monthly()
col = {"Rider pays per trip": "rider_total", "Driver pay per trip": "driver_pay", "Toll per trip": "toll"}
tm["value"] = tm["trips"] / tm["days"] if metric == "Trips per day" else tm[col[metric]] / tm["trips"]
tm["date"] = pd.to_datetime(tm.month + "-01")
line = alt.Chart(tm).mark_line(strokeWidth=2).encode(
    x=alt.X("date:T", title=None), y=alt.Y("value:Q", title=metric),
    color=alt.Color("platform:N", scale=PLATFORM_SCALE, title=None),
    tooltip=[alt.Tooltip("month:N"), alt.Tooltip("platform:N"), alt.Tooltip("value:Q", format=",.2f", title=metric)])
rule = alt.Chart(pd.DataFrame({"date": [pd.Timestamp(TOLL_START + "-05")]})).mark_rule(
    strokeDash=[4, 4], color="#52514e").encode(x="date:T")
label = alt.Chart(pd.DataFrame({"date": [pd.Timestamp(TOLL_START + "-05")], "t": ["toll starts"]})).mark_text(
    align="left", dx=4, dy=-120, color="#52514e").encode(x="date:T", text="t:N")
st.altair_chart((line + rule + label).properties(height=300), width="stretch")
st.caption("Trips that start or end in the toll zone. 2020–2021 show the COVID collapse; "
           "they are not used as comparison years.")

# ---------------------------------------------------------------- map
st.subheader("3. Where did pickups change? 2025 vs 2024")
zs = pd.DataFrame(zones_summary())
has_geo = "geometry" in zs.columns and zs["geometry"].notna().any()
if has_geo:
    def _area(ring):  # shoelace; > 0 means counter-clockwise in lon/lat
        return sum(x1 * y2 - x2 * y1 for (x1, y1, *_), (x2, y2, *_) in zip(ring, ring[1:]))

    def d3_polygon(rings):
        """Keep NYC-area points and orient rings the way d3/Vega expects (outer ring clockwise, holes
        counter-clockwise); a wrongly wound ring would otherwise be drawn as 'the whole world minus the zone'."""
        out = []
        for i, ring in enumerate(rings):
            ring = [[float(x), float(y)] for x, y, *_ in ring if -74.3 < x < -73.6 and 40.45 < y < 40.95]
            if len(ring) < 4:
                if i == 0:
                    return None
                continue
            if ring[0] != ring[-1]:
                ring.append(ring[0])
            ccw = _area(ring) > 0
            if (i == 0 and ccw) or (i > 0 and not ccw):
                ring = ring[::-1]
            out.append(ring)
        return out

    feats = []
    for z in zs[zs.geometry.notna()].itertuples():
        g = z.geometry
        polys = [g["coordinates"]] if g["type"] == "Polygon" else g["coordinates"]
        polys = [q for q in (d3_polygon(p_) for p_ in polys) if q]
        if not polys:
            continue
        p = z.pct_change_2025_vs_2024
        feats.append({"type": "Feature", "geometry": {"type": "MultiPolygon", "coordinates": polys},
                      "properties": {"name": z.zone_name, "borough": z.borough, "in_crz": bool(z.in_crz),
                                     "pct": None if p is None or pd.isna(p) else round(float(p), 1)}})
    tip = [alt.Tooltip("properties.name:N", title="zone"), alt.Tooltip("properties.borough:N", title="borough"),
           alt.Tooltip("properties.pct:Q", title="% change in pickups/day", format="+.1f")]
    base = alt.Chart(alt.Data(values=feats)).mark_geoshape(fill="#e4e3df", stroke="white", strokeWidth=0.4)
    colored = alt.Chart(alt.Data(values=feats)).transform_filter("isValid(datum.properties.pct)").mark_geoshape(
        stroke="white", strokeWidth=0.4).encode(
        color=alt.Color("properties.pct:Q", title="% change",
                        scale=alt.Scale(domain=[-15, 0, 15], range=["#e34948", "#f0efec", "#2a78d6"], clamp=True,
                                        interpolate="rgb")),
        tooltip=tip)
    toll = alt.Chart(alt.Data(values=feats)).transform_filter("datum.properties.in_crz").mark_geoshape(
        filled=False, stroke="#1a1a19", strokeWidth=1.6)
    st.altair_chart((base + colored + toll).project(type="mercator").properties(height=620), width="stretch")
    st.caption("Pickups per day by zone, 2025 vs 2024. Red = fewer, blue = more, light gray = about the same "
               "(±15% or more is full color); darker gray = no 2024/2025 data. Black outlines mark the toll zone. "
               "Hover a zone for its number.")
else:
    st.info("Zone outlines are not loaded (run the loader with --shapes), so this shows a ranked chart instead.")
crz = zs[zs.in_crz & zs.pct_change_2025_vs_2024.notna()].sort_values("pct_change_2025_vs_2024")
bar = alt.Chart(crz).mark_bar(cornerRadiusEnd=4, height=10, color="#e34948").encode(
    x=alt.X("pct_change_2025_vs_2024:Q", title="change in pickups per day, 2025 vs 2024 (%)"),
    y=alt.Y("zone_name:N", sort=None, title=None),
    tooltip=["zone_name", alt.Tooltip("pct_change_2025_vs_2024:Q", format="+.1f", title="% change"),
             alt.Tooltip("trips_per_day_2024:Q", format=",.0f"), alt.Tooltip("trips_per_day_2025:Q", format=",.0f")])
with st.expander("Toll-zone pickup zones, ranked", expanded=not has_geo):
    st.altair_chart(bar.properties(height=max(300, 14 * len(crz))), width="stretch")

# ---------------------------------------------------------------- search
st.subheader("4. Look up a neighborhood (Atlas Search)")
q = st.text_input("Try a nickname or a typo: hells kitchen, fidi, times square, stuyvesant town, williamsbrug",
                  value="hells kitchen")
if q.strip():
    hits, used_search = search_zones(q.strip())
    if not used_search:
        st.caption("Atlas Search index not ready, so this is a plain text match.")
    if not hits:
        st.write("No zone found.")
    else:
        pick = st.selectbox("Zones found", hits, format_func=lambda h: f"{h['zone_name']} ({h['borough']})")
        z = next(r for r in zones_summary() if r["_id"] == pick["_id"])
        a, b, c = st.columns(3)
        a.metric("Pickups per day, 2024", f"{z['trips_per_day_2024']:,.0f}" if z.get("trips_per_day_2024") else "n/a")
        b.metric("Pickups per day, 2025", f"{z['trips_per_day_2025']:,.0f}" if z.get("trips_per_day_2025") else "n/a")
        c.metric("Change", f"{z['pct_change_2025_vs_2024']:+.1f}%" if z.get("pct_change_2025_vs_2024") is not None
                 else "n/a")
        st.caption(("Inside" if z["in_crz"] else "Outside") + " the toll zone"
                   + (" (edge zone near 60th St)" if z.get("is_edge_zone") else "") + ".")
        m = zone_monthly(pick["_id"])
        if not m.empty:
            g = m.groupby(["month", "platform"], as_index=False)[["trips", "rider_total"]].sum()
            g["rider_per_trip"] = g.rider_total / g.trips
            g["date"] = pd.to_datetime(g.month + "-01")
            zl = alt.Chart(g).mark_line(strokeWidth=2).encode(
                x=alt.X("date:T", title=None), y=alt.Y("rider_per_trip:Q", title="rider pays per trip ($)"),
                color=alt.Color("platform:N", scale=PLATFORM_SCALE, title=None),
                tooltip=["month", "platform", alt.Tooltip("rider_per_trip:Q", format="$.2f"),
                         alt.Tooltip("trips:Q", format=",")])
            st.altair_chart((zl + rule).properties(height=260), width="stretch")

# ---------------------------------------------------------------- ask it twice
st.subheader("5. Ask it twice: SQL and MQL agree")
mql = list(db().zones.aggregate(ASK_IT_TWICE_MQL))[0]
sql = db().checks.find_one({"_id": "ask_it_twice_sql"}) or {}
x, y_, z_ = st.columns(3)
x.metric("SQL (DuckDB, gold Parquet)", f"{sql.get('trips', 0):,} trips")
x.caption(f"${sql.get('rider_total_per_trip', 0):.4f} average rider total per trip")
y_.metric("MQL (MongoDB, live)", f"{mql['trips']:,} trips")
y_.caption(f"${mql['rider_total_per_trip']:.4f} average rider total per trip")
same = sql and mql["trips"] == sql.get("trips") and abs(mql["rider_total_per_trip"] - sql["rider_total_per_trip"]) < 5e-4
z_.metric("Result", "✓ match" if same else "✗ mismatch")
with st.expander("MQL pipeline"):
    st.json(ASK_IT_TWICE_MQL)

st.caption("Data: NYC TLC High Volume For-Hire Vehicle trip records; NOAA Central Park daily weather. "
           "Pipeline: Spark on Dataproc → Parquet on GCS → DuckDB → MongoDB Atlas.")
