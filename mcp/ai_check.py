"""AI step, checked: the questions to ask Claude (through the MongoDB MCP server) and the answers the
database itself gives. Run this, ask Claude the same questions, paste Claude's answers into mcp/ai_check.md."""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "mongo"))
from common import ASK_IT_TWICE_MQL, get_db  # noqa: E402


def ratio(db, platform, year):
    r = list(db.zones.aggregate([
        {"$unwind": "$monthly"},
        {"$match": {"monthly.platform": platform, "monthly.crz_touch": 1,
                    "monthly.month": {"$gte": f"{year}-01", "$lt": f"{year + 1}"}}},
        {"$group": {"_id": None, "trips": {"$sum": "$monthly.trips"}, "toll": {"$sum": "$monthly.toll"}}}]))[0]
    return r["toll"] / r["trips"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "ai_check_key.md"))
    a = ap.parse_args()
    db = get_db()
    q1 = list(db.zones.aggregate(ASK_IT_TWICE_MQL))[0]
    worst = list(db.zones.find({"in_crz": True, "pct_change_2025_vs_2024": {"$ne": None}},
                               {"zone_name": 1, "pct_change_2025_vs_2024": 1})
                 .sort("pct_change_2025_vs_2024", 1).limit(3))
    n_crz = db.zones.count_documents({"in_crz": True})
    n_edge = db.zones.count_documents({"in_crz": True, "is_edge_zone": True})
    lyft_toll = ratio(db, "Lyft", 2025)
    eff = db.effects.find_one({"platform": "Uber", "metric": "rider_total_per_trip", "comparison": "2025 vs 2024"})

    pct = lambda v: f"{v:+.1f}%"  # noqa: E731 - stored in percent
    qa = [
        ("In the nyc_rideshare database, how many Uber trips touched the toll zone in 2025, and what was the "
         "average rider total per trip?",
         f"{q1['trips']:,} trips; ${q1['rider_total_per_trip']:.2f} per trip"),
        ("Which pickup zone inside the toll zone had the biggest percentage drop in trips per day from 2024 "
         "to 2025? Name the top three.",
         "; ".join(f"{w['zone_name']} {pct(w['pct_change_2025_vs_2024'])}" for w in worst)),
        ("How many pickup zones are inside the congestion relief zone, and how many of those are edge zones "
         "near 60th Street?", f"{n_crz} zones, {n_edge} edge zones"),
        ("For Lyft trips touching the toll zone in 2025, what was the average congestion toll charged per trip?",
         f"${lyft_toll:.2f} per trip"),
        ("Did Uber riders on toll-zone trips pay more than the toll in 2025? Use the effects collection.",
         (f"Rider pays +${eff['effect']:.2f} per trip beyond the normal yearly drift "
          f"(raw change +${eff['raw_change']:.2f}, drift +${eff['normal_yearly_drift']:.2f}, noise sd ${eff['noise_sd']:.2f}): "
          f"riders paid the toll. The ${eff['effect'] - 1.44:.2f} above the ~$1.44 toll is "
          f"{(eff['effect'] - 1.44) / eff['noise_sd']:.1f} sd, so not clearly more than the toll.") if eff else "effects not loaded"),
    ]
    lines = ["# AI step, checked", "",
             "Claude (Claude Desktop + MongoDB MCP server, read-only) was asked each question in plain English.",
             "The 'Database answer' column was computed by `mcp/ai_check.py` directly from MongoDB.", "",
             "| # | Question | Database answer | Claude's answer | Correct? |", "|---|---|---|---|---|"]
    for i, (q, t) in enumerate(qa, 1):
        print(f"Q{i}. {q}\n    database answer: {t}\n")
        lines.append(f"| {i} | {q} | {t} |  |  |")
    lines += ["", "Notes on any mismatch (what Claude did wrong, how it was caught):", "", "- "]
    with open(a.out, "w") as f:
        f.write("\n".join(lines) + "\n")
    print(f"wrote {a.out}: fill in Claude's answers after asking it the same questions")


if __name__ == "__main__":
    main()
