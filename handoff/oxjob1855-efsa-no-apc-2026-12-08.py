"""Registry fix for ZD 29413 (oxjob #1855, support factory #2254): EFSA Journal S2738498342 carries Wiley's nominal list
price (USD 2,400 / EUR 2,200 / GBP 1,600, ScholCommLab 2019-2025), though no author has ever paid an APC: the journal
publishes only EFSA's own scientific outputs and EFSA (EU budget) funds it. Written off desk 2026-12-08 (lane #2263,
problem worker run-ec7042f44a0b4c46); RUN ON DESK (sources-registry rows, lanes_registry route, #1831).

What and why (the journal's own statements; Policy choice: follows the RULINGS APC row, 26 Nov, Kyle: right = what
authors pay; only research funders' per-article platforms (Wellcome Open Research, Open Research Europe, HRB Open
Research) keep a fee; a journal whose owner pays its publisher reads no fee, as Kyle's 26 Nov per-journal actions did,
e.g. Stosunki Miedzynarodowe S4220651221, owner faculty pays the listed F1000 APC -> $0; and as ZD 27823's IHES write
zeroed Springer's list-price years, 18-20 Nov):
  - The journal's editor (ZD 29413, efsa.europa.eu address): the journal charges no APC; it is funded from the
    central EU budget.
  - https://efsa.onlinelibrary.wiley.com/hub/journal/18314732/aims-and-scope/read-full-aims-and-scope (Wayback
    20251014173533; live page 403 from the lane host): "The EFSA Journal is an open access, online journal which
    publishes the scientific outputs of the European Food Safety Authority (EFSA). It neither accepts nor commissions
    third party content." "The EFSA Journal is published by John Wiley & Sons on behalf of the European Food Safety
    Authority." So there is no outside author to charge, in any year.
  - DOAJ 1831-4732 (API 8 Dec 2026, last_updated 2026-09-17): apc.has_apc false, other_charges false, institution
    European Food Safety Authority, oa_start 2003.
  - Wiley's own list (Wiley-Journal-APCs-Open-Access.xlsx, "Updated: 12 October 2026") still lists EFSA Journal at
    USD 2,640 / GBP 1,760 / EUR 2,420: a price EFSA settles with its publisher, not one any author pays. This is the
    sponsor-paid list-price trap this job's PLAN names ("zero sponsor-paid years in the registry first (as IHES)").

  S2738498342 apc_usd 2400 -> 0; apc_prices [USD 2400, EUR 2200, GBP 1600] -> [{"price": 0, "currency": "USD"}]
              (#188 / edge-fill explicit-zero convention);
              apc_usd_by_year {2019..2025: 2400} -> {2019..2025: 0};
              apc_prices_by_year each 2019..2025 [USD 2400, EUR 2200, GBP 1600] -> [{"price": 0, "currency": "USD"}]
              (butler_apc's own convention: "Exact-zero years use a single USD 0 entry: zero means no fee").
  Also accepted as 'before': the same row after oxjob1855-pricelists2026-part1 wrote Wiley's 2026 list price
  (apc_usd 2640, apc_prices [USD 2640, EUR 2420, GBP 1760], by-year series unchanged), in case a desk copy of part 1
  made before this lane's save (8 Dec ~08:40 CT; it still listed EFSA Journal) runs first. The current part 1 CSV leaves EFSA out.

Effect (walden CreateWorksBase: diamond test reads ZEROIFNULL(s.apc_usd) = 0; apc_list takes the exact year from
apc_usd_by_year, else apc_usd): live 8 Dec, 9,279 of the journal's 9,284 works read gold with apc_list and apc_paid USD
2,400 (5 closed). After: those 9,279 read diamond, apc_list / apc_paid USD 0 on every year, as the journal says.
~9.3K works re-stamped. is_oa unchanged (stays true).

Guards: the source must hold one of the BEFORE states below (else nothing is written and the drift is printed);
already at AFTER is reported "already done"; is_oa must be in step before and recompute to no change after.

Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob1855-efsa-no-apc-2026-12-08.py):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-efsa-no-apc-2026-12-08.py [--execute]
Dry run by default (ONE transaction, rolled back); prints the RECEIPT. Expect "written 1 of 1; is_oa unchanged";
a re-run after --execute prints "written 0 of 1 (already done)". --execute writes
handoff/oxjob1855-efsa-no-apc-receipt-<UTC>.json.
Timing: with part 1, before 17:00 CT so the 23:00 UTC mirror copy carries it to the next night (19:30 CT at the latest).
Revert (from the receipt's before values):
    UPDATE sources SET apc_usd = <before>, apc_prices = '<before>'::jsonb, apc_usd_by_year = '<before>'::jsonb,
           apc_prices_by_year = '<before>'::jsonb, updated_date = now() WHERE id = 2738498342;
Gotcha: jobs.butler_apc (manual reruns only) rewrites apc_usd_by_year / apc_prices_by_year for every journal its dataset
covers and, with rows ending 2025 (inside its recency window), apc_usd / apc_prices too: a rerun puts Wiley's 2,400 back.
Re-apply after any butler_apc rerun until #1855 ships a guard (as for IHES and RuR).
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

SID = 2738498342
NOTE = ("ZD 29413 EFSA Journal: no author APC in any year (Aims and Scope: publishes only EFSA's own outputs, 'neither "
        "accepts nor commissions third party content'; editor: funded from the EU budget; DOAJ has_apc false)")
YEARS = [str(y) for y in range(2019, 2026)]


def prices(*pairs):
    return [{"price": p, "currency": c} for p, c in pairs]


WILEY_SCL = prices((2400, "USD"), (2200, "EUR"), (1600, "GBP"))
WILEY_2026 = prices((2640, "USD"), (2420, "EUR"), (1760, "GBP"))
SCL_YEARS = {"apc_usd_by_year": {y: 2400 for y in YEARS}, "apc_prices_by_year": {y: WILEY_SCL for y in YEARS}}
BEFORE_STATES = {
    "registry 8 Dec (mirror v674)": dict(apc_usd=2400, apc_prices=WILEY_SCL, **SCL_YEARS),
    "after an old copy of pricelists2026 part 1": dict(apc_usd=2640, apc_prices=WILEY_2026, **SCL_YEARS),
}
AFTER = {"apc_usd": 0, "apc_prices": prices((0, "USD")),
         "apc_usd_by_year": {y: 0 for y in YEARS},
         "apc_prices_by_year": {y: prices((0, "USD")) for y in YEARS}}
KEYS = ["apc_usd", "apc_prices", "apc_usd_by_year", "apc_prices_by_year"]
COLS = ["id", "display_name", "is_oa", "is_in_doaj"] + KEYS


def _load(v):
    return json.loads(v) if isinstance(v, str) else v


def norm(k, v):
    """Comparable form of one column value (JSONB arrives as dict/list, or str through some drivers)."""
    v = _load(v)
    if v is None:
        return None
    if k == "apc_usd":
        return int(round(float(v)))
    if k == "apc_usd_by_year":
        return sorted((str(y), int(round(float(p)))) for y, p in v.items()) or None
    if k == "apc_prices_by_year":
        return sorted((str(y), sorted((int(round(float(p["price"]))), p["currency"].upper()) for p in ps))
                      for y, ps in v.items()) or None
    if k == "apc_prices":
        return sorted((int(round(float(p["price"]))), p["currency"].upper()) for p in v) or None
    return v


def same(state, want):
    return all(norm(k, state[k]) == norm(k, want[k]) for k in KEYS)


def decide(r):
    """'done' | 'write: <which before>' | 'drift: ...' (never raises on drift: nothing is written)."""
    if r is None:
        return "drift: not in sources (merged or deleted)"
    if r["is_oa"] is not True:
        return f"drift: is_oa is {r['is_oa']}"
    if same(r, AFTER):
        return "done"
    for name, before in BEFORE_STATES.items():
        if same(r, before):
            return f"write: {name}"
    return "drift: " + json.dumps({k: _load(r[k]) for k in KEYS}, default=str)


def run(conn, row, recompute_is_oa, text=lambda s: s):
    """One transaction's work; returns the receipt. Raises (caller rolls back) on an is_oa problem."""
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "job": "oxjob #1855, ZD 29413",
               "id": SID, "note": NOTE, "decision": None, "before": None, "after": None}
    stray = recompute_is_oa(conn)
    assert stray == 0, f"is_oa out of step on {stray} sources before this batch: stop and look"
    r = row(conn)
    receipt["before"] = r
    what = decide(r)
    receipt["decision"] = what
    written = 0
    if what.startswith("write"):
        n = conn.execute(text(
            "UPDATE sources SET apc_usd = :u, apc_prices = CAST(:p AS JSONB), "
            "apc_usd_by_year = CAST(:uy AS JSONB), apc_prices_by_year = CAST(:py AS JSONB), "
            "updated_date = now() WHERE id = :id"),
            {"u": AFTER["apc_usd"], "p": json.dumps(AFTER["apc_prices"]),
             "uy": json.dumps(AFTER["apc_usd_by_year"]), "py": json.dumps(AFTER["apc_prices_by_year"]),
             "id": SID}).rowcount
        assert n == 1, n
        receipt["after"] = row(conn)
        assert decide(receipt["after"]) == "done", "after-state check failed"
        written = 1
    print(f"S{SID}: {what}  ({NOTE})", flush=True)
    changed = recompute_is_oa(conn)
    assert changed == 0, f"an APC write must not change is_oa (changed {changed})"
    if what == "done":
        print("written 0 of 1 (already done); is_oa unchanged")
    elif what.startswith("drift"):
        print("written 0 of 1 (DRIFT: the row is in neither expected state; stop and look); is_oa unchanged")
    else:
        print(f"written {written} of 1; is_oa unchanged")
    return receipt


def main():
    from sqlalchemy import text
    from db import engine
    from sources_lib import recompute_is_oa

    execute = "--execute" in sys.argv

    def row(conn):
        r = conn.execute(text(f"SELECT {', '.join(COLS)} FROM sources WHERE id = :id FOR UPDATE"),
                         {"id": SID}).mappings().fetchone()
        return None if r is None else {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in dict(r).items()}

    with engine.begin() as conn:
        receipt = run(conn, row, recompute_is_oa, text)
        receipt["execute"] = execute
        print("RECEIPT")
        print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))
        if not execute:
            raise RuntimeError("dry run: rolled back (pass --execute to write)")

    out = os.path.join(HERE, f"oxjob1855-efsa-no-apc-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%MZ}.json")
    json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
    print("receipt written:", out)


if __name__ == "__main__":
    main()
