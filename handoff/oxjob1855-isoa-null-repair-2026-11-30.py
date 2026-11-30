"""Bring sources.is_oa back in step before oxjob #1855's APC writes (support factory desk apply lane, 30 Nov 2026).

Why: every #1855 APC script asserts recompute_is_oa() == 0 before it writes. At 14:30 CT 30 Nov one row was out of step:
S7407155374 "Mimar Sinan Fine Arts University Institutional Repository" (type repository), minted 18:42 UTC 30 Nov with
is_oa NULL and every OA signal NULL. recompute_is_oa() (the single writer of is_oa) sets it to FALSE, as it does at the
end of any feed run and as 7,380 other repository sources read. Nothing else may change.

Run from the openalex-sources checkout:
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-isoa-null-repair-2026-11-30.py [--execute]
Revert: UPDATE sources SET is_oa = NULL WHERE id = 7407155374;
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

EXPECT = {7407155374}
DRIFT = """SELECT id, display_name, type, is_oa FROM sources WHERE is_oa IS DISTINCT FROM
    (COALESCE(is_in_doaj, FALSE) OR COALESCE(is_fully_open_in_jstage, FALSE)
     OR COALESCE(is_in_scielo, FALSE) OR COALESCE(is_oa_high_oa_rate, FALSE))"""
execute = "--execute" in sys.argv
receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": execute,
           "job": "oxjob #1855 is_oa NULL repair before the APC writes"}
with engine.begin() as conn:
    before = [dict(r) for r in conn.execute(text(DRIFT)).mappings()]
    receipt["before"] = before
    assert {r["id"] for r in before} == EXPECT and all(r["is_oa"] is None for r in before), before
    n = recompute_is_oa(conn)
    assert n == len(EXPECT), n
    after = conn.execute(text("SELECT id, is_oa FROM sources WHERE id = ANY(:ids)"),
                         {"ids": list(EXPECT)}).mappings().all()
    receipt["after"] = [dict(r) for r in after]
    assert all(r["is_oa"] is False for r in after), after
    assert conn.execute(text(DRIFT)).fetchone() is None
    print(f"is_oa repair: {n} row(s) NULL -> FALSE")
    print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))
    if not execute:
        raise RuntimeError("dry run: rolled back (pass --execute to write)")

out = os.path.join(HERE, f"oxjob1855-isoa-null-repair-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%MZ}.json")
json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
print("receipt written:", out)
