# AI step, checked

Claude Desktop, connected to the `nyc_rideshare` database through MongoDB's MCP server
(`mongodb-mcp-server --readOnly`, as the read-only Atlas user `claude_reader`), was asked each question
in plain English on Dec 5, 2026. The "Database answer" column was computed by `mcp/ai_check.py`
directly from MongoDB.

| # | Question | Database answer | Claude's answer | Correct? |
|---|---|---|---|---|
| 1 | In the nyc_rideshare database, how many Uber trips touched the toll zone in 2025, and what was the average rider total per trip? | 54,056,590 trips; $44.72 per trip | 54,056,590 trips; $44.72 (total rider spend $2,417,545,468.71 ÷ trips, a true per-trip average). Also gave 2024: 59.3M trips at $39.52 | ✓ (2024 figures verified: 59,321,574 trips, $39.525) |
| 2 | Which pickup zone inside the toll zone had the biggest percentage drop in trips per day from 2024 to 2025? Name the top three. | Stuy Town/Peter Cooper Village −10.0%; Alphabet City −10.0%; East Village −9.3% | Stuy Town −10.04%, Alphabet City −10.00%, East Village −9.26%, with trips per day; noted the top two are 0.04 points apart | ✓ |
| 3 | How many pickup zones are inside the congestion relief zone, and how many of those are edge zones near 60th Street? | 38 zones, 5 edge zones | 38 zones, 5 edge zones, named (Clinton East/West, Midtown East/North, Sutton Place/Turtle Bay North); also found the 5 edge zones just north of 60th St | ✓ |
| 4 | For Lyft trips touching the toll zone in 2025, what was the average congestion toll charged per trip? | $1.46 per trip | $1.46 ($31,632,384 ÷ 21,658,650 trips); noted Jan 1–4 explains about 2 cents of the gap to $1.50 and about $1.7M of toll sits on trips not flagged as touching the zone | ✓ |
| 5 | Did Uber riders on toll-zone trips pay more than the toll in 2025? Use the effects collection. | Rider pays +$2.71 beyond drift (raw +$5.00, drift +$2.29, sd $0.87) | "Probably yes, but not clearly": rider-total effect +$2.71 passes the 2-sd test, but the $1.27 above the $1.44 toll is only about 1.5 sd | ✓, and better than the original deck |

Notes on mismatches and what they changed:

- **Question 5 changed the conclusion.** The first draft of the slides said Uber riders paid *more* than
  the toll. Claude used the drift-adjusted `effects` collection correctly and then tested the part above
  the toll against the same 2-sd rule: $1.27 / $0.87 = 1.46 sd. Re-computed from `headline_effects.csv`:
  confirmed. The conclusion is now "riders paid the toll"; the extra is within noise.
- **Question 1 extra comparison.** Claude's 2025 vs 2024 comparison (−9% trips, +13% per trip) is
  arithmetically right but is the raw before-after change that the method deliberately avoids, because
  toll-zone prices were already rising faster every year.
- **Question 5, last paragraph.** Claude noted that the `effects` collection does not say which trips it
  covers ($5.00 raw change there vs $5.20 from pooling toll-zone trips). The difference is that `effects`
  measures the change in the toll-zone-minus-rest-of-city gap, averaged over the 12 months; this is now
  stated in the README.
- **Question 4.** Claude found about $1.7M of Lyft tolls on trips not flagged as touching the zone: the
  pass-through trips listed under Limits in the README.
