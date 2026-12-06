"""Ask it twice, MQL side: the same question the DuckDB SQL answered, run as an aggregation in MongoDB.
Question: how many Uber trips touched the toll zone in 2025, and what did riders pay per trip on average?
Prints both answers and MATCH / MISMATCH, and saves the evidence to results_final/ask_it_twice.json."""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import ASK_IT_TWICE_MQL, get_db  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results_final")
    a = ap.parse_args()
    db = get_db()
    mql = list(db.zones.aggregate(ASK_IT_TWICE_MQL))[0]
    sql = json.load(open(os.path.join(a.results, "summary.json")))["ask_it_twice_sql"]
    same_trips = int(mql["trips"]) == int(sql["trips"])
    same_fare = abs(float(mql["rider_total_per_trip"]) - float(sql["rider_total_per_trip"])) < 0.0005
    ok = same_trips and same_fare
    print("Question: Uber trips touching the toll zone in 2025, and average rider total per trip (excl. tip)")
    print(f"  SQL (DuckDB on the gold Parquet):   {int(sql['trips']):>12,} trips   ${float(sql['rider_total_per_trip']):.4f}")
    print(f"  MQL (MongoDB aggregation on zones): {int(mql['trips']):>12,} trips   ${float(mql['rider_total_per_trip']):.4f}")
    print("  MATCH" if ok else "  MISMATCH - investigate before presenting")
    print("\nMQL pipeline (paste into Atlas > Data Explorer > zones > Aggregations to show it live):")
    print(json.dumps(ASK_IT_TWICE_MQL, indent=1))
    out = {"question": sql.get("question"), "sql": sql, "mql": mql, "match": ok, "mql_pipeline": ASK_IT_TWICE_MQL}
    with open(os.path.join(a.results, "ask_it_twice.json"), "w") as f:
        json.dump(out, f, indent=2)
    db.checks.replace_one({"_id": "ask_it_twice_mql"}, {"_id": "ask_it_twice_mql", **mql, "match": ok}, upsert=True)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
