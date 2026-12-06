"""Load the analysis results into MongoDB Atlas and create the Atlas Search index.

Collections written to the nyc_rideshare database:
  zones          one document per pickup zone (261): zone facts, 2024 vs 2025 change, a `monthly` array
                 (month x platform x toll-zone flag, with sums) and, when the TLC shapefile is given,
                 a simplified GeoJSON outline + centroid for the map (2dsphere index on the centroid)
  zone_synonyms  synonym mappings used by Atlas Search ("hells kitchen" finds Clinton East/West)
  effects        the drift-adjusted "who paid" effects (headline_effects.csv)
  checks         the SQL side of "ask it twice", so the app can show SQL and MQL next to each other

Why MongoDB for this layer: each zone is naturally one nested document (facts + its own monthly history +
shape), the app reads one zone at a time, and Atlas Search gives typo- and nickname-tolerant zone lookup.
The heavy lifting (1.6 billion trips) stays in Spark/Parquet; MongoDB only serves the small gold output.

Run:  export MONGODB_URI='...'   (in the shell only)
      python3 mongo/load_to_atlas.py --results results_final --shapes /tmp/taxi_zones.zip
"""
import argparse
import csv
import glob
import json
import os
import sys
import tempfile
import time
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import DB_NAME, SEARCH_INDEX, SYNONYMS, get_db  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))


def load_shapes(path, tolerance_ft=40):
    """TLC taxi-zone shapefile (zip or folder) -> {zone_id: (geojson geometry in WGS84, [lon, lat] centroid)}."""
    import shapefile  # pyshp
    import numpy as np
    import shapely
    from pyproj import CRS, Transformer
    from shapely.geometry import mapping, shape
    from shapely.ops import unary_union

    folder = path
    if path.endswith(".zip"):
        folder = tempfile.mkdtemp(prefix="taxi_zones_")
        with zipfile.ZipFile(path) as z:
            z.extractall(folder)
    shp = sorted(glob.glob(os.path.join(folder, "**", "*.shp"), recursive=True))
    if not shp:
        raise FileNotFoundError(f"no .shp file in {path}")
    prj = shp[0][:-4] + ".prj"
    src = CRS.from_wkt(open(prj).read()) if os.path.exists(prj) else CRS.from_epsg(2263)
    to_wgs84 = Transformer.from_crs(src, CRS.from_epsg(4326), always_xy=True).transform

    r = shapefile.Reader(shp[0])
    names = [f[0].lower() for f in r.fields[1:]]
    key = "locationid" if "locationid" in names else "objectid"
    parts = {}
    for rec, shp_ in zip(r.records(), r.shapes()):
        zid = int(rec[names.index(key)])
        parts.setdefault(zid, []).append(shape(shp_.__geo_interface__).buffer(0))
    out = {}
    for zid, geoms in parts.items():
        g = unary_union(geoms).simplify(tolerance_ft, preserve_topology=True)
        g = shapely.transform(g, lambda xy: np.column_stack(to_wgs84(xy[:, 0], xy[:, 1])))
        c = g.representative_point()
        geo = mapping(g)
        geo = json.loads(json.dumps(geo))  # tuples -> lists
        out[zid] = (geo, [round(c.x, 6), round(c.y, 6)])
    return out


def read_csv(path):
    rows = []
    with open(path) as f:
        for r in csv.DictReader(f):
            for k, v in list(r.items()):
                if v in ("True", "False"):
                    r[k] = v == "True"
                else:
                    try:
                        r[k] = float(v) if any(ch in v for ch in ".eE") else int(v)
                    except (TypeError, ValueError):
                        pass
            rows.append(r)
    return rows


def ensure_search_index(coll, definition, wait_s=240):
    from pymongo.errors import OperationFailure
    from pymongo.operations import SearchIndexModel

    try:
        existing = {i["name"]: i for i in coll.list_search_indexes()}
    except OperationFailure as e:
        print(f"  ! could not list search indexes ({str(e)[:120]}). Create it in the Atlas UI instead:\n"
              f"    Atlas > Search & Vector Search > Create Search Index > JSON editor > database {DB_NAME}, "
              f"collection zones, name {SEARCH_INDEX}, paste mongo/search_index.json")
        return False
    try:
        if SEARCH_INDEX in existing:
            coll.update_search_index(SEARCH_INDEX, definition)
            print(f"  search index '{SEARCH_INDEX}' updated")
        else:
            coll.create_search_index(SearchIndexModel(definition=definition, name=SEARCH_INDEX))
            print(f"  search index '{SEARCH_INDEX}' created")
    except OperationFailure as e:
        print(f"  ! search index call failed ({str(e)[:160]}). Create it in the Atlas UI (see README).")
        return False
    t0 = time.time()
    while time.time() - t0 < wait_s:
        idx = next((i for i in coll.list_search_indexes(SEARCH_INDEX)), None)
        if idx and idx.get("queryable"):
            print(f"  search index ready after {time.time() - t0:.0f}s")
            return True
        time.sleep(10)
        print(f"  ... waiting for search index (status {idx.get('status') if idx else 'unknown'})")
    print("  search index still building; it usually finishes within a few minutes. The demo scripts will retry.")
    return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results_final")
    ap.add_argument("--shapes", default=None, help="taxi_zones.zip (optional, for the map)")
    ap.add_argument("--no-search-index", action="store_true")
    a = ap.parse_args()
    from pymongo import ReplaceOne

    R = lambda f: os.path.join(a.results, f)  # noqa: E731
    docs = [json.loads(line) for line in open(R("zone_docs.jsonl"))]
    print(f"read {len(docs)} zone documents from {R('zone_docs.jsonl')}")

    shapes = {}
    if a.shapes and os.path.exists(a.shapes):
        shapes = load_shapes(a.shapes)
        print(f"read {len(shapes)} zone outlines from {a.shapes}")
    else:
        print("no shapefile given: zones load without outlines (the app shows a ranked chart instead of a map)")
    for d in docs:
        if d["_id"] in shapes:
            d["geometry"], lonlat = shapes[d["_id"]]
            d["centroid"] = {"type": "Point", "coordinates": lonlat}

    db = get_db()
    print(f"connected to database '{db.name}'")

    # zones: upsert (not drop) so the search index on the collection survives reloads
    res = db.zones.bulk_write([ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs], ordered=False)
    gone = db.zones.delete_many({"_id": {"$nin": [d["_id"] for d in docs]}}).deleted_count
    print(f"zones: {res.upserted_count} inserted, {res.modified_count} updated, {gone} removed; "
          f"now {db.zones.count_documents({})} documents")
    db.zones.create_index("in_crz")
    db.zones.create_index("borough")
    if shapes:
        db.zones.create_index([("centroid", "2dsphere")])

    syn = json.load(open(os.path.join(HERE, "synonyms.json")))
    db[SYNONYMS].delete_many({})
    db[SYNONYMS].insert_many(syn)
    print(f"{SYNONYMS}: {len(syn)} mappings")

    eff_path = R("headline_effects.csv")
    if os.path.exists(eff_path):
        eff = read_csv(eff_path)
        if eff and "normal_yearly_drift" not in eff[0]:
            sys.exit("headline_effects.csv is the old (not drift-adjusted) version. "
                     "Run: python3 analysis/event_study.py --results " + a.results)
        db.effects.delete_many({})
        db.effects.insert_many(eff)
        print(f"effects: {len(eff)} rows (drift-adjusted)")

    summ = json.load(open(R("summary.json")))
    sql = summ.get("ask_it_twice_sql")
    if sql:
        db.checks.replace_one({"_id": "ask_it_twice_sql"}, {"_id": "ask_it_twice_sql", **sql}, upsert=True)
        print(f"checks: SQL answer stored ({sql['trips']:,} trips, ${sql['rider_total_per_trip']:.4f})")

    if not a.no_search_index:
        ensure_search_index(db.zones, json.load(open(os.path.join(HERE, "search_index.json"))))
    print("done")


if __name__ == "__main__":
    main()
