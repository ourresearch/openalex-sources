"""Springer Nature 2026 list prices for 455 fully-OA journals whose current price is still the ScholCommLab 2025 value
(oxjob #1855; ZD 28578: the current APC field may still reflect the prior year's list price). Written off desk 2026-11-30 (lane #2263); RUN ON DESK (sources-registry rows,
lanes_registry route, #1831), in the same sitting as oxjob1855-doaj-fee-fill-2026-11-26.py.

Why: apc_usd / apc_prices claim to describe today's list price (jobs/butler_apc.py), but the ScholCommLab dataset's only
release (Dataverse doi:10.7910/DVN/AZ985C v1.0, 14 Aug 2026) ends at 2025, so for dataset journals "current" is the 2025
list price. Springer Nature publishes its 2026 fully-OA list ("APCs correct as of April 2026",
https://www.springernature.com/gp/open-science/journals-books/journals -> "2026 Springer Nature fully open access
journals", cms-resources .../content/27820860/data/v3, fetched 30 Nov 2026). Of its 656 priced journals, 649 match a
source by eISSN: our price = the 2026 USD price for 125, differs for 481, none/0 for 43.
Policy choice: follows the RULINGS APC row (26 Nov): the dataset's observed years stand (apc_usd_by_year /
apc_prices_by_year are NOT touched), and the current price is the fee the journal charges now, from the journal's own
statement (as the edge fill set the found current fee on 48 dataset journals, "with the dataset's year rows kept").

Rows (455, conservative): eISSN match; the source's apc_usd equals its ScholCommLab 2025 value (so the current price
is just last year's list price, not a hand fix); the 2026 USD price is within 15% of it; apc_prices holds exactly USD,
EUR and GBP. Each currency's price is replaced by the 2026 list's, keeping the array's order (USD first, so apc_list's
exact-year currency match is unchanged). Left out for a reviewed follow-up: 13 with a >25% jump (renamed or transferred
journals, e.g. eISSN 1432-0983: 'Discover Genetics and Evolution' at USD 2,090 on SN's list, 'Current Genetics' at
4,390 here), journals whose current
price is not the dataset's 2025 value, the 43 with no fee or 0 (diamond -> gold needs the sponsor-paid check), hybrid
journals (SN's 2026 hybrid list), other publishers (SAGE, Wiley, ...), and SN's 2027 lists (from January).

Effect (walden CreateWorksBase): oa_status unchanged (every row already has a fee and stays priced); apc_list (and
apc_paid for gold/hybrid) moves to the 2026 price on works with no exact ScholCommLab year: ~799,710 works (of 1,558,789
in these journals; 184,468 of them 2026 works). Spot check: 10 random rows (seed 20261130) equal the list's PDF text.

Input: handoff/oxjob1855-sn2026-prices-2026-11-30.csv (copy of #1855 work/oxjob1855-sn2026-prices-2026-11-30.csv).
Guard per row: apc_usd and apc_prices must still equal the CSV's expect_* values (else skipped and listed).
Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob1855-sn2026-prices-2026-11-30.py and the
CSV beside it):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-sn2026-prices-2026-11-30.py [--execute]
Expect: dry run "sn 2026 prices: 455 of 455 written; skipped 0"; a re-run after --execute writes 0.
Timing: after night 2026-11-30 published, before 17:00 CT (19:30 CT at the latest). The Guardrails pre-clear
for night 2026-12-01 is filed.
Revert: per written row in the receipt: UPDATE sources SET apc_usd = <apc_usd_before>,
        apc_prices = '<apc_prices_before>'::jsonb WHERE id = <id>;
Gotcha: a jobs.butler_apc rerun puts the 2025 prices back (these journals' rows end 2025, inside the recency window).
"""
import csv
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
CSV = os.path.join(HERE, "oxjob1855-sn2026-prices-2026-11-30.csv")
N_ROWS = 455


def canon(prices):
    v = json.loads(prices) if isinstance(prices, str) else prices
    return None if v is None else [(int(round(float(p["price"]))), p["currency"].upper()) for p in v]


def main():
    from sqlalchemy import text
    from db import engine
    from sources_lib import recompute_is_oa

    execute = "--execute" in sys.argv
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": execute,
               "job": "oxjob #1855 Springer Nature 2026 prices (ZD 28578)", "written": [], "skipped": []}
    rows = list(csv.DictReader(open(CSV)))
    assert len(rows) == N_ROWS, len(rows)
    with engine.begin() as conn:
        assert recompute_is_oa(conn) == 0, "is_oa out of step before this batch: stop and look"
        for r in rows:
            sid = int(r["source"].lstrip("S"))
            before_usd, new_usd = int(r["expect_apc_usd_before"]), int(r["new_apc_usd"])
            before_p, new_p = json.loads(r["expect_apc_prices_before"]), json.loads(r["new_apc_prices"])
            assert 0 < new_usd < 10000 and new_p[0] == {"price": new_usd, "currency": "USD"}, r
            assert [p["currency"] for p in new_p] == [p["currency"] for p in before_p], r
            assert abs(new_usd - before_usd) <= 0.15 * before_usd, r
            old = conn.execute(text("SELECT apc_usd, apc_prices FROM sources WHERE id = :id FOR UPDATE"),
                               {"id": sid}).fetchone()
            ok = old is not None and old[0] == before_usd and canon(old[1]) == canon(before_p)
            entry = {"id": sid, "name": r["name"], "eissn": r["eissn"], "apc_usd_before": old[0] if old else "missing",
                     "apc_prices_before": old[1] if old else "missing", "apc_usd": new_usd, "apc_prices": new_p}
            if ok:
                n = conn.execute(text("UPDATE sources SET apc_usd = :u, apc_prices = CAST(:p AS JSONB), "
                                      "updated_date = now() WHERE id = :id AND apc_usd = :b"),
                                 {"u": new_usd, "p": json.dumps(new_p), "id": sid, "b": before_usd}).rowcount
                assert n == 1, (sid, n)
                receipt["written"].append(entry)
            else:
                receipt["skipped"].append(entry)
        print(f"sn 2026 prices: {len(receipt['written'])} of {len(rows)} written; skipped {len(receipt['skipped'])}")
        assert recompute_is_oa(conn) == 0, "an APC write must not change is_oa"
        print("RECEIPT")
        print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))
        if not execute:
            raise RuntimeError("dry run: rolled back (pass --execute to write)")

    out = os.path.join(HERE, f"oxjob1855-sn2026-prices-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%MZ}.json")
    json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
    print("receipt written:", out)


if __name__ == "__main__":
    main()
