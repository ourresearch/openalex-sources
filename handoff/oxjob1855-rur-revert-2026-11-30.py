"""Put S63591620 (Raumforschung und Raumordnung) back to its APC values from before
oxjob1855-ticket-apc-fixes-2026-11-30.py (oxjob #1855, 30 Nov 2026).

Why: the ticket's handling on 30 Nov chose no registry write for this journal until the per-year APC rule ships. Today
oa_status reads the single current apc_usd, so 0 would make its 2021-2025 articles (EUR 250 APC) read diamond as well as
the 2026 ones. The journal stays a test case for the year rule (#1855). Written 20:30 UTC 30 Nov; reverted before the
23:00 UTC registry mirror sync, so no night read the change. BRAIN (S4210169493) from the same script stays.

Guard: the row must still hold exactly the script's AFTER values (else nothing is written).
Run from the openalex-sources checkout:
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-rur-revert-2026-11-30.py [--execute]
"""
import importlib.util
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
spec = importlib.util.spec_from_file_location("fixes", os.path.join(HERE, "oxjob1855-ticket-apc-fixes-2026-11-30.py"))
fixes = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixes)
SID = 63591620
FIX = fixes.FIXES[SID]


def main():
    from sqlalchemy import text
    from db import engine
    from sources_lib import recompute_is_oa

    execute = "--execute" in sys.argv
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": execute,
               "job": "oxjob #1855 RuR S63591620 revert", "before": None, "after": None}
    with engine.begin() as conn:
        def row():
            r = conn.execute(text(f"SELECT {', '.join(fixes.COLS)} FROM sources WHERE id = :id FOR UPDATE"),
                             {"id": SID}).mappings().fetchone()
            return None if r is None else dict(r)
        r = row()
        receipt["before"] = r
        assert r is not None and fixes.same(r, FIX["after"]), f"S{SID} no longer holds the AFTER values: stop and look"
        b = FIX["before"]
        n = conn.execute(text(
            "UPDATE sources SET apc_usd = :u, apc_prices = CAST(:p AS JSONB), apc_usd_by_year = CAST(:uy AS JSONB), "
            "apc_prices_by_year = CAST(:py AS JSONB), updated_date = now() WHERE id = :id"),
            {"u": b["apc_usd"], "p": json.dumps(b["apc_prices"]), "uy": json.dumps(b["apc_usd_by_year"]),
             "py": json.dumps(b["apc_prices_by_year"]), "id": SID}).rowcount
        assert n == 1, n
        after = row()
        receipt["after"] = after
        assert fixes.same(after, b), "after-state check failed"
        assert recompute_is_oa(conn) == 0, "an APC write must not change is_oa"
        print(f"S{SID}: reverted to the BEFORE values; is_oa unchanged")
        print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))
        if not execute:
            raise RuntimeError("dry run: rolled back (pass --execute to write)")

    out = os.path.join(HERE, f"oxjob1855-rur-revert-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%MZ}.json")
    json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
    print("receipt written:", out)


if __name__ == "__main__":
    main()
