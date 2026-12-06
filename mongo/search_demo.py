"""Atlas Search demo: nicknames, typos and partial words all find the right taxi zone.
Synonyms come from the zone_synonyms collection; typos are handled by fuzzy autocomplete."""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import SEARCH_INDEX, SYNONYMS, get_db  # noqa: E402

QUERIES = ["hells kitchen", "times square", "fidi", "stuyvesant town", "williamsbrug", "lga", "soh"]


def search_pipeline(q, limit=5):
    return [
        {"$search": {"index": SEARCH_INDEX, "compound": {"should": [
            {"text": {"query": q, "path": "zone_name", "synonyms": SYNONYMS, "score": {"boost": {"value": 3}}}},
            {"autocomplete": {"query": q, "path": "zone_name", "fuzzy": {"maxEdits": 1, "prefixLength": 1}}},
        ]}}},
        {"$limit": limit},
        {"$project": {"zone_name": 1, "borough": 1, "in_crz": 1, "pct_change_2025_vs_2024": 1,
                      "score": {"$meta": "searchScore"}}},
    ]


def main():
    db = get_db()
    for attempt in range(12):
        try:
            list(db.zones.aggregate(search_pipeline("soho", 1)))
            break
        except Exception as e:  # noqa: BLE001 - index may still be building
            if attempt == 11:
                sys.exit(f"Atlas Search not ready: {str(e)[:200]}")
            print("  search index not queryable yet, waiting 15s ...")
            time.sleep(15)
    for q in QUERIES:
        hits = list(db.zones.aggregate(search_pipeline(q, 3)))
        shown = "; ".join(f"{h['zone_name']} ({h['borough']}{', toll zone' if h.get('in_crz') else ''})" for h in hits)
        print(f"{q!r:>20} -> {shown or 'no match'}")


if __name__ == "__main__":
    main()
