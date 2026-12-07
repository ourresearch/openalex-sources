"""Host organization for 348 society conference series (oxjob #2808 wave 1, 2026-12-07; Casey's go 7 Dec).

MAG-era meeting series came in as conference sources with no publisher_id and no institution_id, so their works serve
host_organization null (AGU Fall Meeting Abstracts, 日本物理学会講演概要集, 대한전자공학회 학술대회 ...). Each series in
handoff/oxjob2808-society-meeting-hosts-2026-12-07.csv (= oxjob #2808 work/manifest_w1.csv) is ONE society's meeting,
named by its own title or its papers' publisher strings, and the target is that society's existing record: 295 series ->
162 publishers (publisher_id), 53 series -> 45 ROR institutions (institution_id). Nothing is created. Method, hand check
(40/40) and what was left out (multi-sponsor, unclear, medium, deposit disagreement): oxjob #2808 EXPLORE.md.

WORKS RE-STAMP: ~2.59M works with a location on these series get the host embedded (host_organization only). Rider on
the End 2 End that follows the write (changes.yaml), pre-cleared by #2808.

Guard per row, re-checked inside the UPDATE: publisher_id AND institution_id are both NULL (never overwrites).

    python handoff/oxjob2808-society-meeting-hosts-2026-12-07.py              # dry run, rolled back
    python handoff/oxjob2808-society-meeting-hosts-2026-12-07.py --execute    # write + print the receipt
    python handoff/oxjob2808-society-meeting-hosts-2026-12-07.py --revert <receipt.json> [--execute]

Revert sets the column back to NULL on each receipt row only if it still carries the id this run wrote.
On the mini run it through oxjob #1899's work/run_registry.py.
"""
import csv
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sqlalchemy import text

from db import engine

HERE = os.path.dirname(os.path.abspath(__file__))
CSV = os.path.join(HERE, "oxjob2808-society-meeting-hosts-2026-12-07.csv")
EXECUTE = "--execute" in sys.argv
REVERT = sys.argv[sys.argv.index("--revert") + 1] if "--revert" in sys.argv else None
COUNTS = ("SELECT COUNT(*) FILTER (WHERE publisher_id IS NULL AND institution_id IS NULL), "
          "COUNT(*) FILTER (WHERE publisher_id IS NOT NULL), COUNT(*) FILTER (WHERE institution_id IS NOT NULL) FROM sources")
PREFIX = {"publisher_id": "P", "institution_id": "I"}


class DryRun(Exception):
    pass


def fill(conn, receipt):
    rows = list(csv.DictReader(open(CSV, encoding="utf-8")))
    ids = [int(r["source_id"]) for r in rows]
    assert len(set(ids)) == len(ids), "duplicate source ids in the manifest"
    assert all(r["column"] in PREFIX and r["target"][:1] == PREFIX[r["column"]] for r in rows), "bad column/target"
    receipt["manifest_rows"] = len(rows)
    receipt["changed"], receipt["skipped"] = {}, {}
    for col in PREFIX:
        part = [r for r in rows if r["column"] == col]
        done = {r.id for r in conn.execute(text(f"""
            UPDATE sources s SET {col} = v.tid, updated_date = now()
            FROM unnest(CAST(:ids AS bigint[]), CAST(:tids AS bigint[])) AS v(id, tid)
            WHERE s.id = v.id AND s.publisher_id IS NULL AND s.institution_id IS NULL
            RETURNING s.id
        """), {"ids": [int(r["source_id"]) for r in part], "tids": [int(r["target"][1:]) for r in part]})}
        for r in part:
            if int(r["source_id"]) in done:
                receipt["changed"][r["source_id"]] = [col, None, int(r["target"][1:])]
            else:
                receipt["skipped"][r["source_id"]] = "missing or already hosted"
        print(f"{col}: filled {len(done)} of {len(part)}", flush=True)
    print(f"skipped {len(receipt['skipped'])}", flush=True)
    print("top targets:", Counter(r["target_name"] for r in rows if r["source_id"] in receipt["changed"]).most_common(8),
          flush=True)


def revert(conn, receipt):
    prior = json.load(open(REVERT, encoding="utf-8"))
    receipt["skipped"], receipt["reverted"] = {}, 0
    for col in PREFIX:
        wrote = {int(sid): tid for sid, (c, _, tid) in prior["changed"].items() if c == col}
        if not wrote:
            continue
        done = {r.id for r in conn.execute(text(f"""
            UPDATE sources s SET {col} = NULL, updated_date = now()
            FROM unnest(CAST(:ids AS bigint[]), CAST(:tids AS bigint[])) AS v(id, tid)
            WHERE s.id = v.id AND s.{col} = v.tid
            RETURNING s.id
        """), {"ids": list(wrote), "tids": list(wrote.values())})}
        receipt["skipped"].update({str(sid): f"{col} no longer {tid}" for sid, tid in wrote.items() if sid not in done})
        receipt["reverted"] += len(done)
    print(f"reverted {receipt['reverted']}; skipped {len(receipt['skipped'])} (edited since)", flush=True)


def main():
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "revert_of": REVERT, "job": 2808,
               "approved": "Casey go 2026-12-07 (fix-confidence 2026-12-02-2808-attach-the-society-each-mag-era-conferen)"}
    try:
        with engine.begin() as conn:
            receipt["before"] = list(conn.execute(text(COUNTS)).fetchone())
            (revert if REVERT else fill)(conn, receipt)
            receipt["after"] = list(conn.execute(text(COUNTS)).fetchone())
            print(f"sources with no host {receipt['before'][0]} -> {receipt['after'][0]}; with a publisher_id "
                  f"{receipt['before'][1]} -> {receipt['after'][1]}; with an institution_id {receipt['before'][2]} -> "
                  f"{receipt['after'][2]}", flush=True)
            if not EXECUTE:
                raise DryRun()
        print("COMMITTED")
    except DryRun:
        print("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False))


if __name__ == "__main__":
    main()
