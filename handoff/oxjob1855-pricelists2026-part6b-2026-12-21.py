"""Publisher 2026 list prices as the current APC, PART 6b: 4 of ZD 28578's 14 held hybrid-list rows, now that #1224 has
set their is_oa false (oxjob #1855). Written off desk 2026-12-21
(lane #2263, problem worker run-a79ef0fc224e47f9); RUN ON DESK (sources-registry rows, lanes_registry route, #1831).
Same rows, prices and route as part 6 (#1855 work/oxjob1855-pricelists2026-part6-2026-12-20.py.txt, whose 15th row,
Molecular Imaging, is live since night 2026-12-21 as part 6a), with the outside reviews' FIX FIRST points met.

Why these 4 now: on 20 Dec Gemini and GPT both said FIX FIRST on part 6's 14 hybrid-list rows (#1855
work/review_part6_{gemini,gpt}_2026-12-20.md): they read is_oa true, so every work on them reads gold and a higher list
price raises apc_paid on works that are not gold. #1224 checked the 14 (21 Dec, run-1e2ee5cb91d04f97, its
work/recheck_2026-12-21/peryear_14_2026-12-21.tsv) and posted is_oa 'false' curations on 4 subscription journals that
read open only through the registry's high-OA-rate list (not in DOAJ, one publisher for every Crossref deposit, CC on
13% / 0.4% / 1.4% / 0.7%, on their publisher's 2026 hybrid list only, never fully OA by licence):
  Qualitative Research S136099329 (cur-GtfeAUdHBiFc)        SAGE Choice 2026   3650 -> 3910 USD, GBP 2676 -> 2867
  Vietnam Journal of Chemistry S2764732480 (cur-6XWfWtU6C9kP) Wiley hybrid       3400 -> 3750 USD, EUR 2840 -> 3130, GBP 2290 -> 2520
  Chinese Public Administration Review S4210231999 (cur-5HsWr6gGf76R) SAGE Choice 3650 -> 3910 USD, GBP 2676 -> 2867
  Nursing & Midwifery Research Journal S4210185568 (cur-Rq2jH93ny3TL) SAGE Choice 3900 -> 4170 USD, GBP 2859 -> 3058
The live source records read is_oa false on all 4 at 21:35 CT 21 Dec (the registry was not read from off desk: the
dry run's per-row guard confirms it); their works re-stamp in night 2026-12-22 (#1224's pre-clear). The other 10 hybrid-list rows were fully OA first and turned
hybrid: #1224 filed a card (an OA end year), so they stay held here.

How the reviews' points are met:
- Payment (GPT BLOCKER, Gemini): this write runs only on rows whose registry is_oa is FALSE (guard per row, in the
  SELECT and in the UPDATE's WHERE). With is_oa false the works stop reading gold: #1224's estimate from each work's own
  locations, all years, the 3,837 works on the 4 (3,322 read gold today) read hybrid 353, bronze 1,323, green 177,
  closed 1,984. apc_paid is then set only on the hybrid ones (an author chose OA in a hybrid journal: the hybrid list
  price is the fee). Upper bound of the apc_paid change: 353 works x the step (QR 327 x 260, VJC 8 x 350, NMRJ 9 x 270,
  CPAR 9 x 260) = USD 92,590; #1224's fix itself removes apc_paid from about 2,970 works (3,322 gold -> 353 hybrid).
- Applicability (GPT, Gemini on the SAGE Choice rows): the 3 SAGE rows are on SAGE's hybrid Choice list and not on its
  Gold OA list, and #1224 found each a subscription journal by its Crossref licences (CC 13%, 1.4%, 0.7%) and DOAJ
  (absent): the Choice price is the fee an author pays to open an article there.
- Exact before guard (GPT): apc_prices is compared to the expected JSONB in Postgres (order and every field), not
  rounded in Python; the UPDATE repeats both comparisons.
- Asserts (GPT, Gemini): every safety check raises Refused, so `python -O` cannot strip it; bools and extra keys are
  refused; a no-op row is refused; the CSV is read in a `with`; is_oa goes into the receipt.

apc_usd_by_year / apc_prices_by_year are NOT touched (Policy choice: follows the RULINGS APC row, 26 Nov, Kyle).

Effect (walden CreateWorksBase), on the night after the write: apc_list moves to the 2026 price on the works with no
exact dataset year: 2,177 works (QR 1,204, NMRJ 523, VJC 232, CPAR 218; counted 20 Dec, #1855
work/part6_sizing_2026-12-20.json); apc_paid on the hybrid ones among them (<= 353). oa_status: this write changes none
(is_oa unchanged; every row keeps a fee > 0); the gold -> hybrid/bronze/green/closed move is #1224's curation.
Pre-clear: 2,177 x1.2 = 2.7K.

Input: handoff/oxjob1855-pricelists2026-part6b-2026-12-21.csv (copy of #1855 work/oxjob1855-pricelists2026-part6b-2026-12-21.csv).
Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob1855-pricelists2026-part6b-2026-12-21.py
and the CSV beside it):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-pricelists2026-part6b-2026-12-21.py [--execute]
Expect: dry run "pricelists 2026 part 6b (28578 hybrid rows, is_oa false): 4 of 4 written; skipped 0"; a re-run after
--execute writes 0. A row skipped with is_oa true means #1224's curation is not applied in the registry: stop, look.
Timing: before 17:00 CT so the 23:00 UTC mirror copy carries it to that night (written 22 Dec by 17:00 CT -> night
2026-12-23, the night after #1224's is_oa change rides). Pre-clear before the write: `preclear_e2e.py --raise --add 2.7K
--night <the night it rides> --by jason --reason "oxjob #1855 part 6b 2026 list prices, 4 hybrid journals, ~2.2K works
apc_list (x1.2)"`.
Revert: per written row in the receipt: UPDATE sources SET apc_usd = <apc_usd_before>,
        apc_prices = '<apc_prices_before>'::jsonb, updated_date = now() WHERE id = <id> AND apc_usd = <apc_usd>
        AND apc_prices = '<apc_prices>'::jsonb;   (guarded on both written values: a row changed since is left alone)
Gotcha: a jobs.butler_apc rerun puts the dataset prices back. From 1 Jan 2027 the 2027 lists apply: roll forward with
the year rule (write 2026 into the by-year series first). Wiley's 17 Dec workbook has a second sheet "(2)" with
Vietnam Journal of Chemistry at 3570 / GBP 2400 / EUR 2980; parts 1 and 5 wrote sheet 1 (the 12 Oct prices) for every
Wiley journal and the 18 Dec reply on 28578 says so, so this row follows sheet 1 (3750).
"""
import csv
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
CSV = os.path.join(HERE, "oxjob1855-pricelists2026-part6b-2026-12-21.csv")
N_ROWS = 4
TAG = "pricelists 2026 part 6b (28578 hybrid rows, is_oa false)"
CURRENCIES = {"USD", "EUR", "GBP", "JPY"}


class Refused(Exception):
    """A safety check failed: nothing is written (the transaction rolls back)."""


def need(cond, what):
    if not cond:
        raise Refused(what)


def _price_list(v, what):
    need(isinstance(v, list) and v, f"{what}: not a non-empty list: {v!r}")
    for p in v:
        need(isinstance(p, dict) and set(p) == {"price", "currency"}, f"{what}: keys must be price, currency: {p!r}")
        need(isinstance(p["price"], int) and not isinstance(p["price"], bool) and p["price"] > 0,
             f"{what}: price must be a positive int: {p!r}")
        need(p["currency"] in CURRENCIES, f"{what}: currency {p['currency']!r}")
    need(len({p["currency"] for p in v}) == len(v), f"{what}: a currency twice: {v!r}")
    return v


def check_row(r):
    """Static checks on one CSV row; returns (sid, before_usd, new_usd, before_p, new_p)."""
    need(r["source"].startswith("S") and r["source"][1:].isdigit(), f"source id {r['source']!r}")
    sid = int(r["source"][1:])
    need(r["expect_is_oa"] == "False", f"{r['source']}: part 6b writes only rows #1224 set is_oa false")
    before_usd, new_usd = int(r["expect_apc_usd_before"]), int(r["new_apc_usd"])
    before_p = _price_list(json.loads(r["expect_apc_prices_before"]), f"{r['source']} before")
    new_p = _price_list(json.loads(r["new_apc_prices"]), f"{r['source']} new")
    need(before_usd > 0, f"{r['source']}: before 0 (never turns a no-fee record into a fee)")
    need(0 < new_usd < 15000, f"{r['source']}: new USD {new_usd}")
    need([p for p in new_p if p["currency"] == "USD"] == [{"price": new_usd, "currency": "USD"}],
         f"{r['source']}: apc_usd must equal the USD entry")
    need([p for p in before_p if p["currency"] == "USD"] == [{"price": before_usd, "currency": "USD"}],
         f"{r['source']}: before apc_usd must equal the before USD entry")
    need([p["currency"] for p in new_p] == [p["currency"] for p in before_p], f"{r['source']}: same currencies, same order")
    need(new_p != before_p and new_usd != before_usd, f"{r['source']}: no-op row")
    need(abs(new_usd - before_usd) <= 0.40 * before_usd, f"{r['source']}: moves more than 40%")
    return sid, before_usd, new_usd, before_p, new_p


SELECT = ("SELECT apc_usd, apc_prices, is_oa, (apc_prices = CAST(:bp AS JSONB)) AS prices_match "
          "FROM sources WHERE id = :id FOR UPDATE")
UPDATE = ("UPDATE sources SET apc_usd = :u, apc_prices = CAST(:p AS JSONB), updated_date = now() "
          "WHERE id = :id AND apc_usd = :b AND apc_prices = CAST(:bp AS JSONB) AND is_oa IS FALSE")


def run(conn, rows, execute, recompute_is_oa, text=lambda s: s):
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": execute,
               "job": f"oxjob #1855 publisher 2026 list prices, {TAG} (ZD 28578)", "written": [], "skipped": []}
    need(len({r["source"] for r in rows}) == len(rows), "duplicate source in the CSV")
    checked = [check_row(r) for r in rows]  # every row passes its static checks before any SQL
    need(recompute_is_oa(conn) == 0, "is_oa out of step before this batch: stop and look")
    for r, (sid, before_usd, new_usd, before_p, new_p) in zip(rows, checked):
        bp = json.dumps(before_p)
        old = conn.execute(text(SELECT), {"id": sid, "bp": bp}).fetchone()
        entry = {"id": sid, "name": r["name"], "list": r["list"],
                 "apc_usd_before": old[0] if old else "missing", "apc_prices_before": old[1] if old else "missing",
                 "is_oa": old[2] if old else "missing", "apc_usd": new_usd, "apc_prices": new_p}
        if old is None or old[0] != before_usd or old[3] is not True:
            entry["why"] = "row missing or its price moved since 20 Dec"
        elif old[2] is not False:
            entry["why"] = "is_oa is not false in the registry: #1224's curation not applied"
        else:
            n = conn.execute(text(UPDATE), {"u": new_usd, "p": json.dumps(new_p), "id": sid,
                                            "b": before_usd, "bp": bp}).rowcount
            need(n == 1, f"S{sid}: UPDATE touched {n} rows")
            receipt["written"].append(entry)
            continue
        receipt["skipped"].append(entry)
    print(f"{TAG}: {len(receipt['written'])} of {len(rows)} written; skipped {len(receipt['skipped'])}")
    need(recompute_is_oa(conn) == 0, "an APC write must not change is_oa")
    return receipt


def main():
    from sqlalchemy import text
    from db import engine
    from sources_lib import recompute_is_oa

    execute = "--execute" in sys.argv
    with open(CSV, encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    need(len(rows) == N_ROWS, f"CSV has {len(rows)} rows, expected {N_ROWS}")
    with engine.begin() as conn:
        receipt = run(conn, rows, execute, recompute_is_oa, text)
        print("RECEIPT (written)")
        print(json.dumps(receipt["written"], indent=1, ensure_ascii=False, default=str))
        print("SKIPPED", json.dumps(receipt["skipped"], ensure_ascii=False, default=str)[:4000])
        if not execute:
            raise RuntimeError("dry run: rolled back (pass --execute to write)")
        # Receipt on disk BEFORE the commit, never overwriting one: if the file can't be written, the exception rolls
        # the transaction back.
        out = os.path.join(HERE, f"oxjob1855-pricelists2026-part6b-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json")
        with open(out, "x", encoding="utf-8") as fh:
            json.dump(receipt, fh, indent=1, ensure_ascii=False, default=str)
            fh.flush()
            os.fsync(fh.fileno())
        print("receipt written (commit follows):", out)
    print("committed")


if __name__ == "__main__":
    main()
