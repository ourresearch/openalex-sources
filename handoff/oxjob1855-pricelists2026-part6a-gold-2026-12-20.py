"""PART 6a (desk apply lane, 20 Dec 2026 ~17:15 CT): ONLY Molecular Imaging (SAGE Gold OA list, DOAJ has_apc) is written.
The 14 hybrid-list rows of part 6 are HELD: GPT's outside review (FIX FIRST) and a live check (Qualitative Research
S136099329 is_oa true, 85/85 of its 2025 works read gold, yet it is a SAGE subscription journal with Sage Choice) show
that raising their price raises apc_paid on works whose gold status is itself wrong; #1224's is_oa fix comes first.

Publisher 2026 list prices as the current APC, PART 6: ZD 28578's 39 held rows, re-checked (oxjob #1855; ZD 28578,
premium, Springer Nature's own analyst). Written off desk 2026-12-20 (lane #2263, problem worker run-38a980a4a2cb4b85);
RUN ON DESK (sources-registry rows, lanes_registry route, #1831). Same rules and code as parts 1-5 (live since nights
2026-12-09, 2026-12-18 and 2026-12-20), with one widening named below.

What: part 5 (live night 2026-12-20) held 39 of ZD 28578's 386 stale list rows (#1855
work/pricelists2026_part5_held_2026-12-18.csv). The ticket worker's step of 20 Dec (event 108016): "once each held title's
list row is confirmed as that journal's, write its own 2026 list price as current apc_usd / apc_prices, leaving
apc_usd_by_year untouched". Re-checked 20 Dec, every held row read live on OpenAlex, Crossref (2026 deposits: publisher,
licences) and DOAJ (#1855 work/held39_live_2026-12-20.json; verdicts work/recheck_2026-12-20.md): 15 confirmed and
written here; 24 stay held, none with a list price owed now (9 already right, 5 list rows that are another journal's,
10 waiting on the year rule or an OA/flip check).

The 15 (#1855 work/oxjob1855-pricelists2026-part6-2026-12-20.csv, column why_confirmed):
- SAGE, 9: on SAGE's own hybrid list "Sage Choice APCs 2026" (Wayback 20261013015534 of sagepub.com/.../sage-choice-price-
  list-2026---external.xlsx) and NOT on SAGE's "Gold OA Pricing List" 2026 (Wayback 20261012170802 of .../sage-gold-oa-
  apcs-2026.xlsx; 237 journals, only 6 also on the Choice list): title and ISSN exact, SAGE deposits their 2026 works,
  and our price is the Choice 2025 tier (e.g. Qualitative Research 3650 -> 3910, CMI: Arthritis and Musculoskeletal
  Disorders 4150 -> 4440; Indian Journal of Clinical Medicine 3400 -> 4170 is SAGE's tier change, as in part 3).
- SAGE, 1: Molecular Imaging (gold; also on the Choice list at 4440): its own row is the Gold OA list's, List and Current
  Price 2026 USD 2250; DOAJ has_apc USD 2175 = ours today: 2175 -> 2250.
- Springer Nature, 4: SN "Hybrid Journals List 2026" PDF (cms-resources .../content/27820862/data/v3, re-read 20 Dec),
  title and eISSN exact: Acta Universitatis Sapientiae Film and Media Studies 3290 -> 3390, Informatica 3190 -> 3290,
  Mathematica 3390 -> 3490; Research on Biomedical Engineering 3190 -> 3290. SN deposits their 2026 works, most without a
  CC licence.
- Wiley, 1: Vietnam Journal of Chemistry, Wiley hybrid workbook "Updated: 17 December 2026" sheet 1 (the sheet parts 1
  and 5 wrote): USD 3750 / EUR 3130 / GBP 2520 (was 3400 / 2840 / 2290). Wiley deposits its 2026 works, 2 of 69 CC.

Widening over part 5: is_oa is true here on all 15 although 14 sit on a hybrid list (part 5 held every such row, and
the 19 Dec outside reviews asked that none be written). They are written now because the list row is confirmed the
journal's (publisher's own list + its 2026 Crossref deposits), and the write cannot move oa_status: each source already
holds a fee > 0, so its works are gold today and stay gold; only the amount changes. Whether is_oa should be false (the
journal is hybrid) is #1224's question (OA/flip check), sent there as an FYI; it does not depend on this write.
apc_usd_by_year / apc_prices_by_year are NOT touched (Policy choice: follows the RULINGS APC row, 26 Nov, Kyle).

Effect (walden CreateWorksBase): oa_status unchanged (every row keeps a fee > 0, is_oa unchanged); apc_list (and
apc_paid for gold works without OpenAPC) moves to the 2026 price on works with no exact dataset year: 6,200 works on the
15 sources (507 of them 2026 works), counted 20 Dec on the live API (#1855 work/part6_sizing_2026-12-20.json).
Pre-clear: 6,200 x1.2 = 7.5K.

Input: handoff/oxjob1855-pricelists2026-part6-2026-12-20.csv (copy of #1855 work/oxjob1855-pricelists2026-part6-2026-12-20.csv).
Guard per row: apc_usd and apc_prices must still equal the CSV's expect_* values (else skipped and listed); is_oa must
be in step before and unchanged after.
Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob1855-pricelists2026-part6-2026-12-20.py and the CSV beside it):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-pricelists2026-part6-2026-12-20.py [--execute]
Expect: dry run "pricelists 2026 part 6 (28578 held rows): 15 of 15 written; skipped 0"; a re-run after --execute writes 0.
Timing: before 17:00 CT so the 23:00 UTC mirror copy carries it to that night; pre-clear NOT recorded off desk (the
night it rides is not known): desk runs `preclear_e2e.py --raise --add 7.5K --night <the night it rides> --by jason
--reason "oxjob #1855 part 6 2026 list prices, 15 journals, ~6.2K works apc_list (x1.2)"` before the write.
Revert: per written row in the receipt: UPDATE sources SET apc_usd = <apc_usd_before>,
        apc_prices = '<apc_prices_before>'::jsonb, updated_date = now() WHERE id = <id> AND apc_usd = <apc_usd>
        AND apc_prices = '<apc_prices>'::jsonb;   (guarded on both written values: a row changed since is left alone)
Gotcha: a jobs.butler_apc rerun puts the dataset prices back. From 1 Jan 2027 the 2027 lists apply: roll forward with
the year rule (write 2026 into the by-year series first).
"""
import csv
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
CSV = os.path.join(HERE, "oxjob1855-pricelists2026-part6a-gold-2026-12-20.csv")
N_ROWS = 1
TAG = "pricelists 2026 part 6a gold (28578 held rows)"


def canon(prices):
    v = json.loads(prices) if isinstance(prices, str) else prices
    return None if v is None else [(int(round(float(p["price"]))), p["currency"].upper()) for p in v]


def check_row(r):
    """Static checks on one CSV row; returns (sid, before_usd, new_usd, before_p, new_p)."""
    sid = int(r["source"].lstrip("S"))
    before_usd, new_usd = int(r["expect_apc_usd_before"]), int(r["new_apc_usd"])
    before_p, new_p = json.loads(r["expect_apc_prices_before"]), json.loads(r["new_apc_prices"])
    assert before_usd > 0, r  # never turns a no-fee record into a fee
    assert 0 < new_usd < 15000 and [p for p in new_p if p["currency"] == "USD"] == [{"price": new_usd, "currency": "USD"}], r
    assert all(isinstance(p["price"], int) and p["price"] > 0 for p in new_p), r
    assert len({p["currency"] for p in new_p}) == len(new_p) and {p["currency"] for p in new_p} <= {"USD", "EUR", "GBP", "JPY"}, r
    assert [p["currency"] for p in new_p] == [p["currency"] for p in before_p], r  # same currencies, same order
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
        # Receipt on disk BEFORE the commit, never overwriting one: if the file can't be written, the exception rolls
        # the transaction back.
        out = os.path.join(HERE, f"oxjob1855-pricelists2026-part6a-gold-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json")
        with open(out, "x", encoding="utf-8") as fh:
            json.dump(receipt, fh, indent=1, ensure_ascii=False, default=str)
            fh.flush()
            os.fsync(fh.fileno())
        print("receipt written (commit follows):", out)
    print("committed")


if __name__ == "__main__":
    main()
