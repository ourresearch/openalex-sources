"""Publisher 2026 list prices as the current APC, PART 3: SAGE (oxjob #1855; ZD 28578, premium, Springer Nature's own
analyst: "the OpenAlex current APC field may still reflect the prior year's publisher value for many journals,
especially for Springer Nature, SAGE and Wiley"). Written off desk 2026-12-15 (lane #2263, problem worker
run-c7ad42656ecd435f); RUN ON DESK (sources-registry rows, lanes_registry route, #1831). Same rules and code as part 1
(oxjob1855-pricelists2026-part1-2026-12-08.py, live since night 2026-12-09), with two widenings named below.

Lists (SAGE's own, both found 15 Dec through the Wayback Machine because sagepub.com answers 403 off desk):
- "Hybrid Open Access (Sage Choice) APCs 2026" (sheet "2026 Price List": title, code, ISSN, EISSN, "2026 OA APC ($)",
  "2026 OA APC (GBP)"), linked from www.sagepub.com/journals/information-for-authors/publishing-options/hybrid-open-access-sage-choice
  (captured 7 Dec 2026): web.archive.org/web/20261013015534/https://www.sagepub.com/docs/default-source/rp-pages/
  info-for-authors/hybrid-oa-sage-choice/sage-choice-price-list-2026---external.xlsx?sfvrsn=4e6e819b_8 (1,197 journals).
- "Gold OA Pricing List" ("List Price 2026", "Current Price 2026", currency; titles, no ISSNs):
  web.archive.org/web/20261012170802/https://www.sagepub.com/docs/default-source/rp-pages/info-for-authors/
  sage-gold-oa-apcs-2026.xlsx?sfvrsn=5f7181ea_6 (237 journals).
  Parsed rows: #1855 work/sage_2026_list.csv.

Rows (built from the registry mirror openalex.sources.sources as of 15 Dec 2026 11:46 UTC, after the ScholCommLab 2.0
load of 11 Dec): Sage Choice rows match by ISSN/eISSN to exactly one source, which sits on one list row only; gold rows
match by exact title (similarity >= 0.95) among sources whose publisher is SAGE, and only where list price = current
price (14 discounted rows held); the source's apc_usd is the dataset's last observed price (2025 for Sage Choice, as part 1;
widening 1: the gold journals' series end in 2024, so for 87 gold rows "current" = the series' last year >= 2023); move
<= 40%; every currency in apc_prices on the list (Sage Choice: USD + GBP; gold: one currency), USD first; is_oa false
for Sage Choice rows and true for gold rows; none of the sources hand-set by an earlier #1855 write. Widening 2: 72 Sage
Choice rows whose title differs only by a subtitle (our title = the list title plus or minus a subtitle) or by a rename
checked by eye (title_note column says which; ISSN unique in every case) are in. Each currency's price is replaced by
the list's (GBP rounded to the pound), keeping the array's order. Result: 1,128 sources (Sage Choice 1,041, gold 87);
Sage Choice moves are SAGE's flat ~7% step (3650 -> 3910, 4150 -> 4440, 3400 -> 3640, 3900 -> 4170, 4400 -> 4710).
Held (work/pricelists2026_part3_sage_held_2026-12-15.csv, 303 rows): no price here (160: adding a fee is not a
refresh), moves over 40% (29: AERA and HFES society journals 2500/1500 -> 3640, gold 2650 -> list), gold titles with no
exact match, discounted gold rows, list price 0 (a no-fee question), is_oa against the list, two-row duplicates.

Effect (walden CreateWorksBase): oa_status unchanged (every row keeps a fee > 0); apc_list (and apc_paid for gold/hybrid
works without OpenAPC) moves to the 2026 price on works with no exact dataset year: ~2.24M of 2.65M works in these
journals (Sage Choice 2.15M, gold 94K; 79K are 2026 works, 2.05M pre-2019) (sized 15 Dec on openalex.works.openalex_works).
Pre-clear: 2.24M x1.2 = 2.7M.

Input: handoff/oxjob1855-pricelists2026-part3-sage-2026-12-15.csv (copy of #1855 work/oxjob1855-pricelists2026-part3-sage-2026-12-15.csv).
Guard per row: apc_usd and apc_prices must still equal the CSV's expect_* values (else skipped and listed); is_oa must
be in step before and unchanged after.
Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob1855-pricelists2026-part3-sage-2026-12-15.py and the CSV beside it):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-pricelists2026-part3-sage-2026-12-15.py [--execute]
Expect: dry run "pricelists 2026 part 3 (SAGE): 1128 of 1128 written; skipped 0"; a re-run after --execute writes 0.
Timing: before 17:00 CT so the 23:00 UTC mirror copy carries it to that night (19:30 CT at the latest); pre-clear the
night it rides (preclear_e2e.py --raise --add 2.7M --night <that night> --by jason); it can ride with part 2 (Elsevier).
Revert: per written row in the receipt: UPDATE sources SET apc_usd = <apc_usd_before>,
        apc_prices = '<apc_prices_before>'::jsonb, updated_date = now() WHERE id = <id> AND apc_usd = <apc_usd>;
        (guarded on the written value: a row changed since is left alone and reported)
Gotcha: a jobs.butler_apc rerun puts the dataset prices back. From 1 Jan 2027 the 2027 lists apply: write 2026 into the
by-year series first (PLAN Handoff gotcha, 15 Dec), then roll the current price forward."""
import csv
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
CSV = os.path.join(HERE, "oxjob1855-pricelists2026-part3-sage-2026-12-15.csv")
N_ROWS = 1128
TAG = "pricelists 2026 part 3 (SAGE)"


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
        # Receipt on disk BEFORE the commit, never overwriting one (outside review, desk apply 17 Dec 2026): if the
        # file can't be written, the exception rolls the transaction back.
        out = os.path.join(HERE, f"oxjob1855-pricelists2026-part3-sage-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json")
        with open(out, "x", encoding="utf-8") as fh:
            json.dump(receipt, fh, indent=1, ensure_ascii=False, default=str)
            fh.flush()
            os.fsync(fh.fileno())
        print("receipt written (commit follows):", out)
    print("committed")


if __name__ == "__main__":
    main()
