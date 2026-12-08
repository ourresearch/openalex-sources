"""Publisher 2026 list prices as the current APC, PART 1 of 2 (oxjob #1855; ZD 28578, premium, Springer Nature's
own analyst: "the OpenAlex current APC field may still reflect the prior year's publisher value for many journals,
especially for Springer Nature, SAGE and Wiley"; her table also covers Elsevier). Written off desk 2026-12-08 (lane
#2263, problem worker run-2de9e25f74704030); RUN ON DESK (sources-registry rows, lanes_registry route, #1831).

Part 1: Springer Nature hybrid journals (1,587; "Springer Nature Hybrid Journals List 2026, APCs correct as of April
2026", cms-resources .../content/27820862/data/v3, parsed 30 Nov, 10/10 random rows re-read from the PDF 8 Dec) and Wiley
(428 fully OA from "Wiley Open Access Journals Licensing and APCs" and 1,012 hybrid from "Wiley Article Publication
Charges for Hybrid Open Access Journals", both "Updated: 12 October 2026", authorservices.wiley.com/asset/
Wiley-Journal-APCs-Open-Access.xlsx and Wiley-Journal-APCs-OnlineOpen.xlsx, fetched 8 Dec). 3,027 sources (EFSA Journal
S2738498342 taken out 8 Dec ~08:35 CT by run-ec7042f44a0b4c46: its owner pays Wiley and no author ever pays, ZD 29413; it
gets no APC from oxjob1855-efsa-no-apc-2026-12-08.py instead).

Why: apc_usd / apc_prices claim to be today's list price (jobs/butler_apc.py), but the ScholCommLab dataset's only
release (Dataverse doi:10.7910/DVN/AZ985C v1.0, 14 Aug 2026) ends at 2025, so for dataset journals "current" is the 2025
list price. Same fix as oxjob1855-sn2026-prices-2026-11-30.py (455 SN fully-OA journals, live since night 2026-12-01).
Policy choice: follows the RULINGS APC row (26 Nov, Kyle): the dataset's observed years stand (apc_usd_by_year /
apc_prices_by_year are NOT touched), and the current price is the fee the journal charges now, from the publisher's own
statement (its current price list).

Rows (conservative; built from the registry mirror openalex.sources.sources v674, 13:05 UTC 8 Dec 2026): the list row's
eISSN/ISSN matches exactly one source and its title matches ours (similarity >= 0.8 after dropping imprint words); the
source's apc_usd equals its ScholCommLab 2025 value (so the current price is just last year's list price, not a hand
fix); the list's USD price is within 40% of it; every currency in the source's apc_prices is on the list, USD first.
Each currency's price is replaced by the list's, keeping the array's order (so apc_list's exact-year currency match is
unchanged). Held for review (work/pricelists2026_held_for_review_2026-12-08.csv): title differs (renamed or transferred
titles, and SN list eISSN errors, e.g. 1432-0584 listed for 'Die Psychotherapie' but Annals of Hematology's), a move
over 40%, currencies not on the list, is_oa true on a hybrid list, journals priced none/0 here, and current prices that
are not the dataset's 2025 value. SAGE is not in either part (its site refuses this host; desk browser step).

Effect (walden CreateWorksBase): oa_status unchanged (every row already has a fee and stays priced); apc_list (and
apc_paid for gold/hybrid works without OpenAPC) moves to the 2026 price on works with no exact ScholCommLab year:
~4.13M works in the SN hybrid journals + ~5.55M in Wiley = ~9.68M (259K + 255K of them 2026 works) (sized on openalex.works.openalex_works 8 Dec; work/pricelists2026_sizing_2026-12-08.tsv). Most are
pre-2019 works, which already carry the journal's current price by the same fallback.

Input: handoff/oxjob1855-pricelists2026-part1-2026-12-08.csv (copy of #1855 work/oxjob1855-pricelists2026-part1-2026-12-08.csv).
Guard per row: apc_usd and apc_prices must still equal the CSV's expect_* values (else skipped and listed); is_oa must
be in step before and unchanged after.
Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob1855-pricelists2026-part1-2026-12-08.py and the CSV beside it):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-pricelists2026-part1-2026-12-08.py [--execute]
Expect: dry run "pricelists 2026 part 1: 3027 of 3027 written; skipped 0" (a few skipped if a row moved since 8 Dec); a re-run after
--execute writes 0.
Timing: before 17:00 CT so the 23:00 UTC mirror copy carries it to that night (19:30 CT at the latest); pre-clear: recorded off desk 8 Dec as `oxpreclear --add 11.6M` for the next run (night 2026-12-09); if this write misses 17:00 CT 8 Dec, take that headroom back and pre-clear the night it rides instead (preclear_e2e.py --raise --add 11.6M --night <that night> --by jason).
Revert: per written row in the receipt: UPDATE sources SET apc_usd = <apc_usd_before>,
        apc_prices = '<apc_prices_before>'::jsonb, updated_date = now() WHERE id = <id>;
Gotcha: a jobs.butler_apc rerun puts the 2025 prices back (these journals' rows end 2025, inside the recency window).
From 1 Jan 2027 the 2027 lists apply (SN already published its 2027 lists): roll forward with the year rule.
"""
import csv
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
CSV = os.path.join(HERE, "oxjob1855-pricelists2026-part1-2026-12-08.csv")
N_ROWS = 3027
TAG = "pricelists 2026 part 1"


def canon(prices):
    v = json.loads(prices) if isinstance(prices, str) else prices
    return None if v is None else [(int(round(float(p["price"]))), p["currency"].upper()) for p in v]


def check_row(r):
    """Static checks on one CSV row; returns (sid, before_usd, new_usd, before_p, new_p)."""
    sid = int(r["source"].lstrip("S"))
    before_usd, new_usd = int(r["expect_apc_usd_before"]), int(r["new_apc_usd"])
    before_p, new_p = json.loads(r["expect_apc_prices_before"]), json.loads(r["new_apc_prices"])
    assert 0 < new_usd < 15000 and new_p[0] == {"price": new_usd, "currency": "USD"}, r
    assert [p["currency"] for p in new_p] == [p["currency"] for p in before_p], r
    assert all(isinstance(p["price"], int) and p["price"] > 0 for p in new_p), r
    assert abs(new_usd - before_usd) <= 0.40 * before_usd, r
    return sid, before_usd, new_usd, before_p, new_p


def run(conn, rows, execute, recompute_is_oa, text=lambda s: s):
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": execute,
               "job": f"oxjob #1855 publisher 2026 list prices, {TAG} (ZD 28578)", "written": [], "skipped": []}
    assert len({r["source"] for r in rows}) == len(rows), "duplicate source in the CSV"
    assert recompute_is_oa(conn) == 0, "is_oa out of step before this batch: stop and look"
    for r in rows:
        sid, before_usd, new_usd, before_p, new_p = check_row(r)
        old = conn.execute(text("SELECT apc_usd, apc_prices FROM sources WHERE id = :id FOR UPDATE"),
                           {"id": sid}).fetchone()
        ok = old is not None and old[0] == before_usd and canon(old[1]) == canon(before_p)
        entry = {"id": sid, "name": r["name"], "list": r["list"], "apc_usd_before": old[0] if old else "missing",
                 "apc_prices_before": old[1] if old else "missing", "apc_usd": new_usd, "apc_prices": new_p}
        if ok:
            n = conn.execute(text("UPDATE sources SET apc_usd = :u, apc_prices = CAST(:p AS JSONB), "
                                  "updated_date = now() WHERE id = :id AND apc_usd = :b"),
                             {"u": new_usd, "p": json.dumps(new_p), "id": sid, "b": before_usd}).rowcount
            assert n == 1, (sid, n)
            receipt["written"].append(entry)
        else:
            receipt["skipped"].append(entry)
    print(f"{TAG}: {len(receipt['written'])} of {len(rows)} written; skipped {len(receipt['skipped'])}")
    assert recompute_is_oa(conn) == 0, "an APC write must not change is_oa"
    return receipt


def main():
    from sqlalchemy import text
    from db import engine
    from sources_lib import recompute_is_oa

    execute = "--execute" in sys.argv
    rows = list(csv.DictReader(open(CSV, encoding="utf-8")))
    assert len(rows) == N_ROWS, len(rows)
    with engine.begin() as conn:
        receipt = run(conn, rows, execute, recompute_is_oa, text)
        print("RECEIPT (first 5 written)")
        print(json.dumps(receipt["written"][:5], indent=1, ensure_ascii=False, default=str))
        print("SKIPPED", json.dumps(receipt["skipped"], ensure_ascii=False, default=str)[:4000])
        if not execute:
            raise RuntimeError("dry run: rolled back (pass --execute to write)")

    out = os.path.join(HERE, f"oxjob1855-pricelists2026-part1-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%MZ}.json")
    json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
    print("receipt written:", out)


if __name__ == "__main__":
    main()
