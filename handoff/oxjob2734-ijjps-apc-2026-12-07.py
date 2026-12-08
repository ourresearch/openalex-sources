"""Registry APC for ZD 28024 (oxjob #2734, support factory #2254 / #2363), written off desk 2026-12-07 18:10 CT by problem
worker run-28689bdba12144de; RUN ON DESK (sources-registry rows, lanes_registry route, #1831). Template: #188's
handoff/oxjob188-apc-tickets-2026-11-17.py (same guards, same receipt).

  S7407155085 International Journal of Justice and Police Sciences (ISSN 3108-0804): none -> USD 450.
  The journal's own fees page (https://www.justicepolicejournal.com/fees.html, read 7 Dec 2026; receipt in #2734
  work/witness_fees_and_issue_2026-12-07.md) charges an APC on acceptance, tiered by the author's country: low-income
  USD 75, South Asia USD 200, middle-income USD 300, high-income USD 450, waivers on request. The list price kept is the
  full (high-income) fee, as DOAJ records the highest fee and #188 kept Energy Demand's list price over its member price.
  The journal's first volume is 2025 and its 2025 site already had an Author Fees page, so one fee for every year (no
  by-year rows). The editor asks for gold on ZD 28024; ruling D32 (#188, 22 Nov 2026): diamond = "no fee on record",
  fees we can source move works to gold; 26 Nov APC line: outside the ScholCommLab set and DOAJ, the journal's own page.

Why the APC sets the colour: walden CreateWorksBase calls an OA source's work diamond when ZEROIFNULL(apc_usd) = 0, else
gold. 22 works get a new stamp (15 Vol. 1 diamond -> gold; the 7 Vol. 2 No. 1 works, green today, read gold once #2734's
14 version curations of 7 Dec ride too). Far under any guardrail.

Guards: the source must still hold the 'before' values below (else it stops, nothing written; already at 'after' is
reported "already done" and skipped); is_oa recomputes to no change before and after.

Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob2734-ijjps-apc-2026-12-07.py):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob2734-ijjps-apc-2026-12-07.py [--execute]
Dry run by default (ONE transaction, rolled back); prints the RECEIPT; --execute writes
handoff/oxjob2734-ijjps-apc-receipt-<UTC>.json.
Revert: UPDATE sources SET apc_usd = NULL, apc_prices = NULL WHERE id = 7407155085;
"""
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


def usd(p):
    return [{"price": p, "currency": "USD"}]


NONE = "none"  # apc_prices NULL or [] (both mean none)
# id: (expected before, after, note)
FIXES = {
    7407155085: (dict(apc_usd=None, apc_prices=NONE),
                 dict(apc_usd=450, apc_prices=usd(450)),
                 "ZD 28024 IJJPS: APC USD 75-450 by author country, list price USD 450 (justicepolicejournal.com/fees.html)"),
}
COLS = ["id", "display_name", "apc_usd", "apc_prices", "is_oa", "is_in_doaj", "publisher_id", "institution_id"]

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "before": {}, "after": {},
           "actions": []}


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def norm(k, v):
    if k == "apc_prices":
        if v is None or v == [] or v == NONE:
            return NONE
        v = json.loads(v) if isinstance(v, str) else v
        return sorted((int(p["price"]), p["currency"].upper()) for p in v)
    return None if v is None else int(v)


def same(k, a, b):
    return norm(k, a) == norm(k, b)


def row(conn, sid):
    r = conn.execute(text(f"SELECT {', '.join(COLS)} FROM sources WHERE id = :id FOR UPDATE"),
                     {"id": sid}).mappings().fetchone()
    assert r is not None, f"S{sid} not in sources (merged or deleted): stop and look"
    return {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in dict(r).items()}


with engine.begin() as conn:
    stray = recompute_is_oa(conn)
    assert stray == 0, f"is_oa out of step on {stray} sources before this batch: stop and look"
    written = 0
    for sid, (expect, new, note) in FIXES.items():
        r = row(conn, sid)
        receipt["before"][str(sid)] = r
        if all(same(k, r[k], v) for k, v in new.items()):
            log(f"S{sid}: already done ({note})")
            continue
        drift = {k: (r[k], v) for k, v in expect.items() if not same(k, r[k], v)}
        assert not drift, f"S{sid} drifted from what this script expects: {drift}; nothing written"
        assert r["is_oa"] is True, (sid, "not OA: the APC would not change its colour; stop and look")
        n = conn.execute(text("UPDATE sources SET apc_usd = :u, apc_prices = CAST(:p AS JSONB), updated_date = now() "
                              "WHERE id = :id"),
                         {"u": new["apc_usd"], "p": json.dumps(new["apc_prices"]), "id": sid}).rowcount
        assert n == 1, (sid, n)
        written += 1
        log(f"UPDATE sources {sid}: apc_usd {r['apc_usd']} -> {new['apc_usd']}, apc_prices {r['apc_prices']} -> "
            f"{new['apc_prices']}  ({note})")
    changed = recompute_is_oa(conn)
    assert changed == 0, f"an APC write must not change is_oa (changed {changed})"
    for sid in FIXES:
        receipt["after"][str(sid)] = row(conn, sid)
    log(f"written {written} of {len(FIXES)}; is_oa unchanged")
    print("RECEIPT")
    print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))
    if not EXECUTE:
        raise RuntimeError("dry run: rolled back (pass --execute to write)")

out = os.path.join(HERE, f"oxjob2734-ijjps-apc-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%MZ}.json")
json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
print("receipt written:", out)
