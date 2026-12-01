"""Registry fix for ZD 28416 (oxjob #1855, support factory #2254; re-pointed from #1899 30 Nov 21:22 CT): Stacks
Journal S4404660718 charges a submission fee, so its articles are gold, not diamond. Written off desk 2026-12-01 05:45 CT
(lane #2263); RUN ON DESK (sources-registry rows, lanes_registry route, #1831).

What and why (the journal's own page; RULINGS APC row 26 Nov: the journal's own page decides; RULINGS OA evidence D32
22 Nov: diamond = fully OA with no fee on record, a fee we can source makes it gold; APC is not a users-api curation
property, so registry rows as #188 / #1855 IHES / BRAIN did):

  S4404660718 Stacks Journal (ISSN 2836-4856; publisher P4404685484 Stacks Journal; ZD 28416, the founder and EIC).
  The record holds no fee (apc_usd NULL, apc_prices NULL), so its 40 articles read diamond.
    - https://stacksjournal.org/editorial-policies/ (HTTP 200, read 30 Nov 21:10 CT by #1899 and 1 Dec 05:40 CT by
      #1855): "Single article submission: $399"; memberships $499 / $1000 a year; "Stacks Journal operates under a
      gold Open Access model, funded through Article Submission Fees, Memberships ..."; waivers on request.
    - The requester's own words (ZD 28416, 30 Nov): "We charge authors a submission fee ($399 for a single submission,
      or a membership), with waivers on request."
    apc_usd NULL -> 399; apc_prices NULL -> [{"price": 399, "currency": "USD"}]; by-year series untouched (NULL).
    Effect, today's walden rule (oa_status reads the current apc_usd): 40 works diamond -> gold; apc_list USD 399.
    ~40 works re-stamped (no pre-clear needed).

Guards: the source must still hold the BEFORE values below (else skipped and reported, nothing written); already at
AFTER is reported "already done"; is_oa recomputes to no change.

Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob1855-stacks-fee-2026-12-01.py):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-stacks-fee-2026-12-01.py [--execute]
Dry run by default (ONE transaction, rolled back); prints the RECEIPT. Expect "written 1 of 1; is_oa unchanged".
--execute writes handoff/oxjob1855-stacks-fee-receipt-<UTC>.json.
Timing: before 17:00 CT Tue 1 Dec (the 23:00 UTC mirror sync carries it; the 03:00 UTC sync at the run's start also
would) so night 2026-12-02 carries it; never after 19:30 CT.
Revert (from the receipt's before values):
    UPDATE sources SET apc_usd = NULL, apc_prices = NULL, updated_date = now() WHERE id = 4404660718;
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))


def prices(*pairs):
    return [{"price": p, "currency": c} for p, c in pairs]


FIXES = {
    4404660718: {
        "note": "ZD 28416 Stacks Journal: single article submission fee USD 399 (stacksjournal.org/editorial-policies/, "
                "'gold Open Access model, funded through Article Submission Fees'); D32: a sourced fee makes it gold",
        "before": {"apc_usd": None, "apc_prices": None, "apc_usd_by_year": None, "apc_prices_by_year": None},
        "after": {"apc_usd": 399, "apc_prices": prices((399, "USD")), "apc_usd_by_year": None,
                  "apc_prices_by_year": None},
    },
}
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
        return int(v)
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


def decide(sid, r):
    """'done' | 'write' | 'drift: ...' for one source (never raises on drift: that source is skipped)."""
    if r is None:
        return "drift: not in sources (merged or deleted)"
    if r["is_oa"] is not True:
        return f"drift: is_oa is {r['is_oa']}"
    fix = FIXES[sid]
    if same(r, fix["after"]):
        return "done"
    if same(r, fix["before"]):
        return "write"
    return "drift: " + json.dumps({k: _load(r[k]) for k in KEYS if norm(k, r[k]) != norm(k, fix["before"][k])},
                                  default=str)


def main():
    from sqlalchemy import text
    from db import engine
    from sources_lib import recompute_is_oa

    execute = "--execute" in sys.argv
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": execute,
               "job": "oxjob #1855, ZD 28416 Stacks Journal fee", "sources": []}

    def row(conn, sid):
        r = conn.execute(text(f"SELECT {', '.join(COLS)} FROM sources WHERE id = :id FOR UPDATE"),
                         {"id": sid}).mappings().fetchone()
        return None if r is None else {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in dict(r).items()}

    written = 0
    with engine.begin() as conn:
        stray = recompute_is_oa(conn)
        assert stray == 0, f"is_oa out of step on {stray} sources before this batch: stop and look"
        for sid, fix in FIXES.items():
            r = row(conn, sid)
            what = decide(sid, r)
            entry = {"id": sid, "note": fix["note"], "decision": what, "before": r, "after": None}
            if what == "write":
                a = fix["after"]
                n = conn.execute(text(
                    "UPDATE sources SET apc_usd = :u, apc_prices = CAST(:p AS JSONB), "
                    "apc_usd_by_year = CAST(:uy AS JSONB), apc_prices_by_year = CAST(:py AS JSONB), "
                    "updated_date = now() WHERE id = :id"),
                    {"u": a["apc_usd"], "p": json.dumps(a["apc_prices"]),
                     "uy": None if a["apc_usd_by_year"] is None else json.dumps(a["apc_usd_by_year"]),
                     "py": None if a["apc_prices_by_year"] is None else json.dumps(a["apc_prices_by_year"]),
                     "id": sid}).rowcount
                assert n == 1, n
                entry["after"] = row(conn, sid)
                assert decide(sid, entry["after"]) == "done", f"S{sid} after-state check failed"
                written += 1
            print(f"S{sid}: {what}  ({fix['note']})", flush=True)
            receipt["sources"].append(entry)
        changed = recompute_is_oa(conn)
        assert changed == 0, f"an APC write must not change is_oa (changed {changed})"
        print(f"written {written} of {len(FIXES)}; is_oa unchanged")
        print("RECEIPT")
        print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))
        if not execute:
            raise RuntimeError("dry run: rolled back (pass --execute to write)")

    out = os.path.join(HERE, f"oxjob1855-stacks-fee-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%MZ}.json")
    json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
    print("receipt written:", out)


if __name__ == "__main__":
    main()
