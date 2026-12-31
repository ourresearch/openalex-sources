"""Record a fee of 0 for journals DOAJ says charge authors nothing (oxjob #4196, 30 Dec 2026).

Why: until October 2025 our journals without a fee said 0. The rebuild of November 2025 lost that, so 5.8M diamond
articles show no fee at all, as if we didn't know. DOAJ does know. Ruling: RULINGS APC row, 26 Nov 2026 (Kyle): DOAJ's
"no APC" wins for a journal outside the ScholCommLab dataset.

What: 14,031 sources in DOAJ (doaj.org/csv, 30 Dec) with APC = No and other fees = No, that hold no apc_usd, no apc_prices
and no fee years. Each gets apc_usd = 0 and apc_prices = [{"price": 0, "currency": "USD"}], the form of the ~670 zeros we
already hold. No oa_status moves: walden's diamond test reads NULL and 0 alike; apc_list goes from null to 0 on ~7.2M works.
Spot-check (60 random journals, their own pages): 55 of 57 decided charge nothing, 94% by works; the 2 that charge are left out.

Run from this checkout, dry run first:
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob4196-doaj-zero-fees-2026-12-30.py [--execute]
Expect "zero fees: 14031 of 14031 written; skipped 0". A second run after --execute stops and writes nothing.
Revert (only rows whose fee is still as written here; back to what the receipt says they held):
    ... handoff/oxjob4196-doaj-zero-fees-2026-12-30.py --revert <receipt.json> [--execute]
"""
import csv
import hashlib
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
REVERT = sys.argv[sys.argv.index("--revert") + 1] if "--revert" in sys.argv else None
CSV = os.path.join(HERE, "oxjob4196-doaj-zero-fees-2026-12-30.csv")
CSV_SHA256 = "4d83938c6a4424bd0dc6d2de32ffdcb0b2bccdee3292e0dc596a2e097961a863"
EXPECT = 14031
CHARGE = {4210187938, 2764521490}  # their own pages ask authors to pay
ZERO = json.dumps([{"price": 0, "currency": "USD"}])
STAMP = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
RECEIPT = os.path.join(HERE, f"oxjob4196-doaj-zero-fees-receipt-{STAMP}.json")


def need(ok, why):
    if not ok:
        raise RuntimeError(f"stopped, nothing written: {why}")


conn = engine.connect()
tx = conn.begin()
try:
    need(recompute_is_oa(conn) == 0, "is_oa was out of step before this batch")
    if REVERT:
        rows = json.load(open(REVERT))["filled"]
        done = conn.execute(text(
            "UPDATE sources s SET apc_usd = NULL, apc_prices = r.apc_prices_before, updated_date = now() "
            "FROM jsonb_to_recordset(CAST(:rows AS JSONB)) AS r(id BIGINT, apc_prices_before JSONB) "
            "WHERE s.id = r.id AND s.apc_usd = 0 AND s.apc_prices = CAST(:z AS JSONB) AND s.apc_usd_by_year IS NULL "
            "RETURNING s.id"), {"rows": json.dumps(rows), "z": ZERO}).fetchall()
        kept = sorted({r["id"] for r in rows} - {i for i, in done})
        print(f"revert: {len(done)} of {len(rows)} put back; {len(kept)} left alone (fee changed since) {kept[:20]}")
    else:
        need(hashlib.sha256(open(CSV, "rb").read()).hexdigest() == CSV_SHA256, "the CSV is not the reviewed one")
        ids = [int(r["source"].lstrip("S")) for r in csv.DictReader(open(CSV))]
        need(len(ids) == len(set(ids)) == EXPECT and not CHARGE & set(ids), "wrong list")
        done = conn.execute(text(
            "WITH old AS (SELECT id, apc_prices FROM sources WHERE id = ANY(:ids) AND is_in_doaj AND apc_usd IS NULL "
            "  AND (apc_prices IS NULL OR apc_prices = '[]'::jsonb) AND apc_usd_by_year IS NULL ORDER BY id FOR UPDATE) "
            "UPDATE sources s SET apc_usd = 0, apc_prices = CAST(:z AS JSONB), updated_date = now() FROM old "
            "WHERE s.id = old.id RETURNING s.id, old.apc_prices"), {"ids": ids, "z": ZERO}).fetchall()
        filled = [{"id": i, "apc_prices_before": p} for i, p in done]
        skipped = sorted(set(ids) - {i for i, _ in done})
        print(f"zero fees: {len(filled)} of {len(ids)} written; skipped {len(skipped)} {skipped[:20]}")
        need(len(filled) == EXPECT, "some rows changed since the list was made (or it already ran)")
        if EXECUTE:  # the undo record is on disk before the commit
            with open(RECEIPT, "w") as f:
                json.dump({"run_at": STAMP, "job": "oxjob #4196 DOAJ zero fees", "filled": filled}, f)
                f.flush()
                os.fsync(f.fileno())
            print("receipt written:", RECEIPT)
    need(recompute_is_oa(conn) == 0, "an APC write must not change is_oa")
    if EXECUTE:
        tx.commit()
        print("committed")
    else:
        tx.rollback()
        print("dry run: rolled back (pass --execute to write)")
except BaseException:
    if tx.is_active:
        tx.rollback()
    raise
finally:
    conn.close()
