"""USD value for journal fees held only in a local currency (oxjob #2752, data-bugs charter; written 2026-11-30 CT).

Why: 251 registry sources hold their fee in apc_prices in a currency nobody converted (UAH, IRR, IQD, PKR, KZT, EGP, RSD,
XAF, NGN ...) with apc_usd NULL. Walden's diamond test is ZEROIFNULL(s.apc_usd) = 0, so ~159K works of these journals
read diamond (no fee) while their own apc_list shows the fee. A fee in any currency is a fee: they are gold.

What (input: oxjob2752-local-currency-usd-2026-11-30.csv beside this file, one row per source; built by oxjob #2752
work/final_select.py):
  - Written only where two independent readers of the journal's OWN pages found a fee charged now (the second could
    not say no; an unreadable site needs live or Dec 2025+ archived evidence from the first). DOAJ says no APC,
    placeholder fees, optional fast-track fees, future fees and fees worth under USD 0.50: not written.
  - apc_prices: a page-supported price where the readers found one (column price_support: two_readers = the second
    reader's per-article domestic fee matched DOAJ's, the registry's or the first reader's amount; page_match = DOAJ's
    first price is on the page); otherwise the registry's own apc_prices stay as they are (registry_kept: amount not
    verified, flagged in the receipt).
  - apc_usd = the FIRST price converted (so apc_list's value, currency and value_usd describe one fee): USD as is; ECB
    reference rate of 30 Nov 2026 where the ECB publishes the currency (EUR, IDR, KRW); else exchangerate-api.com
    (open.er-api.com/v6/latest/USD, 30 Nov 2026 00:02 UTC; the source #1855 used on 26 Nov). A real fee converts to at
    least USD 1, so walden's ZEROIFNULL test never reads a fee as free.
Each row is written only while the source still has no USD value and its apc_prices are what the plan read
(apc_usd IS NULL AND apc_prices = expect_apc_prices_before). is_oa must not move.

Run on desk from the openalex-sources checkout (copy this file and the CSV to handoff/):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob2752-local-currency-usd-2026-11-30.py [--execute]
Expect: dry run "fill: N of N written; skipped 0"; a re-run after --execute writes 0.
Timing: before 20:30 CT on a night's evening (the End 2 End reads the registry at its 21:00 CT start, Sources_Snapshot).
Revert (guarded on the after-image; a row changed since is reported, not overwritten):
    python3 .../run_registry.py handoff/oxjob2752-local-currency-usd-2026-11-30.py --revert <receipt.json> [--execute]
= per filled row: UPDATE sources SET apc_usd = NULL, apc_prices = <apc_prices_before>
  WHERE id = <id> AND apc_usd = <fee> AND apc_prices = <prices written>;  (works return to diamond the next nightly)
"""
import csv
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
CSV = os.path.join(HERE, "oxjob2752-local-currency-usd-2026-11-30.csv")
receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "job": "oxjob #2752 local-currency fees to USD 30 Nov", "filled": [], "skipped": []}

if REVERT:
    rec = json.load(open(REVERT))
    out = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "reverted": [], "conflicts": []}
    with engine.begin() as conn:
        for f in rec["filled"]:
            n = conn.execute(text(
                "UPDATE sources SET apc_usd = NULL, apc_prices = CAST(:b AS JSONB), updated_date = now() "
                "WHERE id = :id AND apc_usd = :u AND apc_prices = CAST(:p AS JSONB)"),
                {"b": json.dumps(f["apc_prices_before"]), "id": f["id"], "u": f["fee"],
                 "p": json.dumps(f["prices"])}).rowcount
            (out["reverted"] if n == 1 else out["conflicts"]).append(f["id"])
        print(f"revert: {len(out['reverted'])} rows; conflicts (changed since, left alone) {out['conflicts']}")
        assert recompute_is_oa(conn) == 0, "a revert must not change is_oa"
        if not EXECUTE:
            raise RuntimeError("dry run: rolled back (pass --execute to revert)")
    json.dump(out, open(REVERT.replace(".json", "-reverted.json"), "w"), indent=1)
    sys.exit(0)

with engine.begin() as conn:
    assert recompute_is_oa(conn) == 0, "is_oa out of step before this batch: stop and look"
    rows = list(csv.DictReader(open(CSV, encoding="utf-8")))
    EXPECT_ROWS = int(os.environ.get("EXPECT_ROWS", "0")) or len(rows)
    assert len(rows) == EXPECT_ROWS, (len(rows), EXPECT_ROWS)
    for r in rows:
        sid, fee = int(r["source"].lstrip("S")), int(r["new_apc_usd"])
        prices = json.loads(r["new_apc_prices"])
        before = json.loads(r["expect_apc_prices_before"])
        assert 1 <= fee < 10000 and prices and all(
            set(p) == {"price", "currency"} and isinstance(p["price"], int) and p["price"] > 1
            and len(p["currency"]) == 3 for p in prices), r
        old = conn.execute(text("SELECT apc_usd, apc_prices FROM sources WHERE id = :id FOR UPDATE"),
                           {"id": sid}).fetchone()
        n = conn.execute(text(
            "UPDATE sources SET apc_usd = :u, apc_prices = CAST(:p AS JSONB), updated_date = now() "
            "WHERE id = :id AND apc_usd IS NULL AND apc_prices = CAST(:b AS JSONB)"),
            {"u": fee, "p": json.dumps(prices), "b": json.dumps(before), "id": sid}).rowcount
        (receipt["filled"] if n == 1 else receipt["skipped"]).append(
            {"id": sid, "name": r["name"], "fee": fee, "prices": prices, "usd_from": r["usd_from"],
             "basis": r["basis"], "price_support": r["price_support"], "evidence": r["evidence"],
             "apc_usd_before": old[0] if old else "missing", "apc_prices_before": old[1] if old else "missing"})
    print(f"fill: {len(receipt['filled'])} of {len(rows)} written; skipped {len(receipt['skipped'])}")
    # every planned row must apply (a guard miss means the registry moved since the plan read it: rebuild the plan)
    assert not (EXECUTE and receipt["skipped"]), f"guard missed on {[x['id'] for x in receipt['skipped']]}: nothing written"
    assert recompute_is_oa(conn) == 0, "an APC write must not change is_oa"
    print("RECEIPT")
    print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))
    if not EXECUTE:
        raise RuntimeError("dry run: rolled back (pass --execute to write)")

out = os.path.join(HERE, f"oxjob2752-local-currency-usd-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%MZ}.json")
json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
print("receipt written:", out)
