"""Shared MongoDB helpers. The connection string comes only from the MONGODB_URI environment variable;
it is never printed, logged or written to a file."""
import os
import sys

DB_NAME = os.environ.get("MONGODB_DB", "nyc_rideshare")
SEARCH_INDEX = "zone_search"
SYNONYMS = "zone_synonyms"

# "Ask it twice": the same question answered by DuckDB SQL (analysis/final_analysis.py) and by this MQL pipeline.
ASK_IT_TWICE_MQL = [
    {"$unwind": "$monthly"},
    {"$match": {"monthly.platform": "Uber", "monthly.crz_touch": 1,
                "monthly.month": {"$gte": "2025-01", "$lt": "2026"}}},
    {"$group": {"_id": None, "trips": {"$sum": "$monthly.trips"}, "rider_total": {"$sum": "$monthly.rider_total"}}},
    {"$project": {"_id": 0, "trips": 1,
                  "rider_total_per_trip": {"$round": [{"$divide": ["$rider_total", "$trips"]}, 4]}}},
]


def get_db(uri=None, timeout_ms=15000):
    from pymongo import MongoClient
    from pymongo.errors import PyMongoError

    uri = uri or os.environ.get("MONGODB_URI")
    if not uri:
        sys.exit("MONGODB_URI is not set. In the shell only (never in a file):  export MONGODB_URI='mongodb+srv://...'")
    client = MongoClient(uri, appname="nyc-rideshare-at-scale", serverSelectionTimeoutMS=timeout_ms)
    try:
        client.admin.command("ping")
    except PyMongoError as e:
        msg = str(e).split(",")[0][:200]
        sys.exit("Could not reach MongoDB Atlas (" + type(e).__name__ + ": " + msg + ").\n"
                 "Check: 1) the cluster is not paused, 2) this machine's IP is in Atlas > Network Access,\n"
                 "3) the user name and password in MONGODB_URI are right.")
    return client[DB_NAME]
