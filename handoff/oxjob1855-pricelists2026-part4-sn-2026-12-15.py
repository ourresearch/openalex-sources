"""Publisher 2026 list prices as the current APC, PART 4: Springer Nature titles held from parts 1 and the 30 Nov
fully-OA write (oxjob #1855; ZD 28578, premium, Springer Nature's own analyst; the support system's step of 15 Dec asks
for "the renamed/transferred SN titles"). Written off desk 2026-12-15 (lane #2263, problem worker run-c7ad42656ecd435f);
RUN ON DESK (sources-registry rows, lanes_registry route, #1831). Same code as part 1 (live since night 2026-12-09)
except check_row: USD need not be the first price (the order is kept, as in part 1).

Lists: "Springer Nature Hybrid Journals List 2026, APCs correct as of April 2026" (resource-cms.springernature.com/
springer-cms/rest/v1/content/27820862/data/v3) and "2026 Springer Nature fully open access journals" (.../27820860/
data/v3), parsed 30 Nov (#1855 work/sn_hyb2026_parsed_2026-11-30.csv, work/sn2026_fully_oa_list_parsed_2026-11-30.csv);
SN's 2027 lists (.../53793606, .../53793608; work/sn_*2027_parsed_2026-11-30.csv) as a cross-check.

Why these were held and why they pass now (registry mirror openalex.sources.sources as of 15 Dec 2026 11:46 UTC):
- 209 hybrid rows held 8 Dec for a >40% move: the ScholCommLab 2.0 load (11 Dec, #3308) corrected their 2025 price, so
  the move is now 2-6% (e.g. The Indian Journal of Pediatrics 3790 -> 3890; it read 2490 on 8 Dec).
- 54 titles that differ from the list row: 38 co-published journals whose title the 30 Nov parse left blank (Science
  China, Akademiai Kiado, Zhejiang, Tsinghua, Higher Education Press: the PDF wraps the imprint and puts the eISSN and
  prices on the next line; the title line above names our journal in all 38), 7 subtitle/alternate-title differences and
  9 renames checked by eye (title_note column: e.g. Metamedicine -> Theoretical Medicine and Bioethics, Die
  Naturwissenschaften -> The Science of Nature, Oriental Pharmacy and Experimental Medicine -> Advances in Traditional
  Medicine). Every one of the 54 has a 2027 list row for the same eISSN whose price is within [2026, +25%].
- 11 fully-OA rows with a 15-40% move (the 30 Nov write stopped at 15%): Discover Mental Health / Social Science and
  Health / Sustainability 1490/1390 -> 1790, the EURASIP journals 1790 -> 2090/2190, Molecular Biomedicine 2590 -> 2990 ...
Rules (as part 1): the eISSN matches exactly one source, on one list row; the source's apc_usd is the dataset's last
observed price (year >= 2024); move <= 40%; every currency in apc_prices on the list; is_oa false on the hybrid list,
true on the fully-OA list; not hand-set by an earlier #1855 write; where a 2027 row exists its price is within
[2026, +25%] of the 2026 price. 273 sources (hybrid 262, fully OA 11). Every row re-read from the PDF text 15 Dec: 273 of
273 prices equal, each eISSN on exactly one PDF row (work/pricelists2026_part4_sn_pdfcheck_2026-12-15.json).
Held (work/pricelists2026_part4_sn_held_2026-12-15.csv, 108): no price here (53), list eISSN errors or parse shifts
(e.g. 1432-1386 is listed twice in the PDF, for Journal of Evolutionary Economics 3290 and Rechtsmedizin 3490; 1432-1440
for Der Nervenarzt and Die Radiologie, our Journal of Molecular Medicine), titles without a 2027 row, 2027 prices that
disagree, moves over 40% (Diabetologia 3490 -> 4990, Nano-Micro Letters 1690 -> 2690, EURASIP J Information Security,
J International Humanitarian Action), is_oa against the list, prices that are not the dataset's.

Effect (walden CreateWorksBase): oa_status unchanged (every row keeps a fee > 0); apc_list (and apc_paid for gold/hybrid
works without OpenAPC) moves to the 2026 price on works with no exact dataset year: ~832K of 1.12M works in these
journals (52K 2026 works, 775K pre-2019) (sized 15 Dec on openalex.works.openalex_works). Pre-clear: 832K x1.2 = 1.0M.

Input: handoff/oxjob1855-pricelists2026-part4-sn-2026-12-15.csv (copy of #1855 work/oxjob1855-pricelists2026-part4-sn-2026-12-15.csv).
Guard per row: apc_usd and apc_prices must still equal the CSV's expect_* values (else skipped and listed); is_oa must
be in step before and unchanged after.
Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob1855-pricelists2026-part4-sn-2026-12-15.py and the CSV beside it):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-pricelists2026-part4-sn-2026-12-15.py [--execute]
Expect: dry run "pricelists 2026 part 4 (SN held titles): 273 of 273 written; skipped 0"; a re-run after --execute writes 0.
Timing: before 17:00 CT so the 23:00 UTC mirror copy carries it to that night (19:30 CT at the latest); pre-clear the
night it rides (preclear_e2e.py --raise --add 1.0M --night <that night> --by jason); it can ride with parts 2 and 3.
Revert: per written row in the receipt: UPDATE sources SET apc_usd = <apc_usd_before>,
        apc_prices = '<apc_prices_before>'::jsonb, updated_date = now() WHERE id = <id> AND apc_usd = <apc_usd>;
        (guarded on the written value: a row changed since is left alone and reported)
Gotcha: a jobs.butler_apc rerun puts the dataset prices back. From 1 Jan 2027 the 2027 lists apply: write 2026 into the
by-year series first (PLAN Handoff gotcha, 15 Dec), then roll the current price forward.
"""
import csv
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
CSV = os.path.join(HERE, "oxjob1855-pricelists2026-part4-sn-2026-12-15.csv")
N_ROWS = 273
TAG = "pricelists 2026 part 4 (SN held titles)"


def canon(prices):
    v = json.loads(prices) if isinstance(prices, str) else prices
    return None if v is None else [(int(round(float(p["price"]))), p["currency"].upper()) for p in v]


def check_row(r):
    """Static checks on one CSV row; returns (sid, before_usd, new_usd, before_p, new_p)."""
    sid = int(r["source"].lstrip("S"))
    before_usd, new_usd = int(r["expect_apc_usd_before"]), int(r["new_apc_usd"])
    before_p, new_p = json.loads(r["expect_apc_prices_before"]), json.loads(r["new_apc_prices"])
    assert 0 < new_usd < 15000 and [p for p in new_p if p["currency"] == "USD"] == [{"price": new_usd, "currency": "USD"}], r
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
        out = os.path.join(HERE, f"oxjob1855-pricelists2026-part4-sn-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json")
        with open(out, "x", encoding="utf-8") as fh:
            json.dump(receipt, fh, indent=1, ensure_ascii=False, default=str)
            fh.flush()
            os.fsync(fh.fileno())
        print("receipt written (commit follows):", out)
    print("committed")


if __name__ == "__main__":
    main()
