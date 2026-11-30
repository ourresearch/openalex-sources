"""DOAJ fee fill for fully-OA journals outside the ScholCommLab dataset that have no fee on record (oxjob #1855;
RULINGS APC row, 26 Nov 2026: use DOAJ's fee for journals outside the dataset, after a spot-check). Written
2026-11-26; RUN ON DESK, on the night #1642's shepherd assigns (rider
1855-doaj-fee-fill; needs a Guardrails pre-clear, see the rider).

What: 3,309 sources from #188's 15 Nov DOAJ fee list (doaj.org/csv, matched by ISSN; work/doaj_apc_fill_2026-11-15.csv in
done/fix-diamond-oa-null-apc), minus 6 in the ScholCommLab dataset, 4 priced since 15 Nov, and 5 the spot-check found
authors don't pay. Fee = DOAJ's amount (USD at ECB 13 Nov, as #188), except 11 spot-checked journals whose own page shows
a newer amount (USD at open.er-api 26 Nov). Effect: ~1,315,500 works diamond -> gold (all years: one current price per
journal until #1855's year rule ships; some fees began recently, so some older works were really free).
Spot-check (work/spotcheck_2026-11-26/, 50 random journals, seed 20261126): authors pay DOAJ's fee now at 45 of 50 (96%
of the sample's works); DOAJ's amount is current at 31, stale at 13 (mostly older lower rates), unknown at 6.

Input: handoff/oxjob1855-doaj-fee-fill-2026-11-26.csv (copy of #1855 work/oxjob1855-doaj-fee-fill-2026-11-26.csv).
Each row is written only where the source still has no fee (apc_usd NULL and apc_prices NULL or []).

Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob1855-doaj-fee-fill-2026-11-26.py and the
CSV beside it):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-doaj-fee-fill-2026-11-26.py [--execute]
Expect: dry run "fee fill: 3309 of 3309 written; skipped 0" (fewer if fees were filled meanwhile); a re-run after
--execute writes 0.
Timing: after the pre-clear is filed for the night, before ~22:30 CT that night.
Revert: per filled row in the receipt: UPDATE sources SET apc_usd = NULL, apc_prices = <apc_prices_before> WHERE id = <id>;
Gotcha: when jobs/doaj.py learns to read DOAJ's fee columns, it takes over keeping these current; it must not overwrite
the hand-checked values of oxjob1855-apc-edge-fill-2026-11-26.
"""
import csv
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402
from sources_lib import recompute_is_oa  # noqa: E402

EXECUTE = "--execute" in sys.argv
CSV = os.path.join(HERE, "oxjob1855-doaj-fee-fill-2026-11-26.csv")
receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": "oxjob #1855 DOAJ fee fill 26 Nov",
           "filled": [], "skipped": []}

with engine.begin() as conn:
    assert recompute_is_oa(conn) == 0, "is_oa out of step before this batch: stop and look"
    rows = list(csv.DictReader(open(CSV)))
    assert len(rows) == 3309, len(rows)
    for r in rows:
        sid, fee = int(r["source"].lstrip("S")), int(r["new_apc_usd"])
        before = int(r["expect_apc_usd_before"]) if r["expect_apc_usd_before"] else None
        prices = json.loads(r["new_apc_prices"])
        assert 0 <= fee < 10000 and all(set(p) == {"price", "currency"} and isinstance(p["price"], int) for p in prices), r
        old = conn.execute(text("SELECT apc_usd, apc_prices FROM sources WHERE id = :id FOR UPDATE"),
                           {"id": sid}).fetchone()
        guard = ("apc_usd IS NULL AND (apc_prices IS NULL OR apc_prices = '[]'::jsonb)" if before is None
                 else "apc_usd = :before")
        n = conn.execute(text(
            "UPDATE sources SET apc_usd = :u, apc_prices = CAST(:p AS JSONB), updated_date = now() "
            f"WHERE id = :id AND {guard}"),
            {"u": fee, "p": json.dumps(prices), "id": sid, **({} if before is None else {"before": before})}).rowcount
        (receipt["filled"] if n == 1 else receipt["skipped"]).append(
            {"id": sid, "name": r["name"], "fee": fee, "prices": prices, "why": r["why"],
             "page": r["apc_page"], "apc_usd_before": old[0] if old else "missing",
             "apc_prices_before": old[1] if old else "missing"})
    print(f"fee fill: {len(receipt['filled'])} of {len(rows)} written; skipped {len(receipt['skipped'])}")
    assert recompute_is_oa(conn) == 0, "an APC write must not change is_oa"
    print("RECEIPT")
    print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))
    if not EXECUTE:
        raise RuntimeError("dry run: rolled back (pass --execute to write)")

out = os.path.join(HERE, f"oxjob1855-doaj-fee-fill-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%MZ}.json")
json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
print("receipt written:", out)
