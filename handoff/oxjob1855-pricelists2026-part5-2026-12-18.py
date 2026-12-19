"""Publisher 2026 list prices as the current APC, PART 5: ZD 28578's residual (oxjob #1855; ZD 28578, premium, Springer
Nature's own analyst). Written off desk 2026-12-18 (lane #2263, problem worker run-829025a705174ff4); RUN ON DESK
(sources-registry rows, lanes_registry route, #1831). Same rules and code as parts 1-4 (live since nights 2026-12-09 and
2026-12-18), with the widenings named below.

What: after parts 1-4, the requester's own comparison (re-run 18 Dec, #1855 work/requester_comparison_residual_2026-12-18.json)
left 386 list rows (382 sources) whose live apc_usd is still an older ScholCommLab dataset value: SN 52, SAGE 32, Wiley 46,
Elsevier 256. Each was checked by hand (#1855 work/recheck_2026-12-18b.md) that its list row is that journal's; 343 are
written here, 39 held (#1855 work/pricelists2026_part5_held_2026-12-18.csv, one reason each).

Lists (the publishers' own, the same files as parts 1-4): Elsevier "Prices as of date: 02-Dec-2026"
(legacyfileshare.elsevier.com/els_com_pricing/article-publishing-charge.xlsx, fetched 18 Dec; 242 of the 254 rows also
equal Elsevier's 06-Aug-2026 list, Wayback 9 Aug); Wiley hybrid and fully OA workbooks "Updated: 17 December 2026",
sheet 1 (= the 12 Oct 2026 prices part 1 wrote); SN "Hybrid Journals List 2026" and "Fully OA Journals List 2026"
PDFs (content/27820862 and 27820860), every SN price re-read from the PDF row whose title is the journal's; SAGE
"Sage Choice APCs 2026" (#1855 work/sage_2026_list.csv, Wayback Oct 2026).

Rows: the list row's ISSN is one of the source's and matches exactly one source; the title matches (similarity >= 0.8) or
was confirmed by hand (title_note: subtitle or short form, an old name, or a publisher move checked on Crossref:
Arthroscopy's eISSN 1526-3231 is Wiley's since 2026); apc_usd > 0 (a 0 here is the dataset's observed no-fee year:
never turned into a fee by a list); the journal is not on two lists with different prices; is_oa is not true on a
hybrid list (18 held: e.g. Fundamenta Informaticae, a DDH journal now on Episciences, still sits on SAGE's list).
Widenings over parts 1-4: (1) moves over 40% are in when the journal's identity is confirmed (column
move_over_40_checked = yes; 165 rows, 139 of them Elsevier, whose 2026 list raised many fully OA journals, e.g. Results
in Optics 1470 -> 2350; Diabetologia 3490 -> 4990 restores its pre-2025 level, its dataset 2025 value is the outlier;
iMeta 1320 -> 4960 and IJU Case Reports 4960 -> 1450 undo a swap in the dataset's 2025 values). (2) series that end
before 2025 (apc_usd = the series' last value). (3) SN rows whose list eISSN is shared by other titles: the PDF row with
the journal's own title (Journal of Molecular Medicine 4590, not 'Monatsschrift Kinderheilkunde' 3490 on the same
eISSN). (4) currency_change (27 rows): 24 Elsevier and 2 Wiley/SN rows whose apc_prices hold no USD (labels shifted by
one: USD price stored as EUR, EUR as GBP, GBP as JPY, and apc_usd converted from the mislabeled 'EUR', e.g. Women's
Health Issues apc_usd 3969 from 'EUR 3220' while Elsevier lists USD 3220) take the list's whole array, USD first;
Arthroscopy and Arthroscopy Techniques (now Wiley) drop JPY, which Wiley does not list. Other rows keep the array's
order and currencies and replace each price (apc_list's exact-year currency match unchanged).
apc_usd_by_year / apc_prices_by_year are NOT touched (Policy choice: follows the RULINGS APC row, 26 Nov, Kyle).

Effect (walden CreateWorksBase): oa_status unchanged (every row keeps a fee > 0); apc_list (and apc_paid for gold/hybrid
works without OpenAPC) moves to the 2026 price on works with no exact dataset year, and on the 27 currency_change
sources' exact-year works to the USD tuple: ~1.20M of 1.54M works on these 343 sources (Elsevier 861K, Wiley 156K, SN
137K, SAGE 43K; 87K are 2026 works) (sized 18 Dec on openalex.works.openalex_works). Pre-clear: 1.2M x1.2 = 1.5M.

Input: handoff/oxjob1855-pricelists2026-part5-2026-12-18.csv (copy of #1855 work/oxjob1855-pricelists2026-part5-2026-12-18.csv).
Guard per row: apc_usd and apc_prices must still equal the CSV's expect_* values (else skipped and listed); is_oa must
be in step before and unchanged after.
Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob1855-pricelists2026-part5-2026-12-18.py and the CSV beside it):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-pricelists2026-part5-2026-12-18.py [--execute]
Expect: dry run "pricelists 2026 part 5 (28578 residual): 343 of 343 written; skipped 0" (a few skipped if a row moved
since the 18 Dec mirror, sources v729); a re-run after --execute writes 0.
Timing: before 17:00 CT so the 23:00 UTC mirror copy carries it to that night; pre-clear NOT recorded off desk (the
night it rides is not known): desk runs `preclear_e2e.py --raise --add 1.5M --night <the night it rides> --by jason
--reason "oxjob #1855 part 5 2026 list prices, 343 journals, ~1.2M works apc_list (x1.2)"` before the write.
Revert: per written row in the receipt: UPDATE sources SET apc_usd = <apc_usd_before>,
        apc_prices = '<apc_prices_before>'::jsonb, updated_date = now() WHERE id = <id> AND apc_usd = <apc_usd>;
        (guarded on the written value: a row changed since is left alone and reported)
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
CSV = os.path.join(HERE, "oxjob1855-pricelists2026-part5-2026-12-18.csv")
N_ROWS = 343
TAG = "pricelists 2026 part 5 (28578 residual)"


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
    if r["currency_change"]:
        assert new_p[0]["currency"] == "USD" or "drop" in r["currency_change"], r
    else:
        assert [p["currency"] for p in new_p] == [p["currency"] for p in before_p], r
    if r["move_over_40_checked"] != "yes":
        assert abs(new_usd - before_usd) <= 0.40 * before_usd, r
    assert 0.25 * before_usd <= new_usd <= 4 * before_usd, r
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
        out = os.path.join(HERE, f"oxjob1855-pricelists2026-part5-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json")
        with open(out, "x", encoding="utf-8") as fh:
            json.dump(receipt, fh, indent=1, ensure_ascii=False, default=str)
            fh.flush()
            os.fsync(fh.fileno())
        print("receipt written (commit follows):", out)
    print("committed")


if __name__ == "__main__":
    main()
