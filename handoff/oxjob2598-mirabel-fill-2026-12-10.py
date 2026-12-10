"""One-time fill of empty journal fields from Mir@bel (oxjob #2598, Casey's go 2026-12-10: "Let's do a one-time
improvement of our data with this, high-confidence only"). Manifest: handoff/oxjob2598-mirabel-fill-2026-12-10.json.

Mir@bel (https://reseau-mirabel.info, Licence Ouverte: credit Mir@bel) curates ~27K journals. For journals tied by ISSN
to exactly one current Mir@bel title, the manifest holds values for fields we have EMPTY:
  - wikidata_id   from Mir@bel's Wikidata link (98.4% agree with ours where both exist)
  - homepage_url  Mir@bel's journal URL, kept only if it answered when checked on 2026-12-10
  - country_code  the one country of the journal's ISSN records (Mir@bel's ISSN data; ZZ skipped; 98.5% agree)
  - publisher     only where the journal has no publisher text, publisher_id or institution_id and Mir@bel names
                  exactly one publisher
Nothing is overwritten: each field is written only if it is still NULL now (publisher also needs publisher_id and
institution_id NULL); anything else is skipped and counted. No merges, no ISSNs. None of these fields is copied into
works, so no work re-stamps.

    python handoff/oxjob2598-mirabel-fill-2026-12-10.py              # dry run: counts, rolled back
    python handoff/oxjob2598-mirabel-fill-2026-12-10.py --execute    # writes + receipt file
    python handoff/oxjob2598-mirabel-fill-2026-12-10.py --undo handoff/oxjob2598-mirabel-fill-2026-12-10-receipt.json [--execute]
Undo sets a written field back to NULL only where it still holds the value this run wrote.
"""
import argparse
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from psycopg2.extras import execute_values  # noqa: E402
from sqlalchemy import text  # noqa: E402
from db import engine  # noqa: E402

MANIFEST = os.path.join(HERE, "oxjob2598-mirabel-fill-2026-12-10.json")
RECEIPT = os.path.join(HERE, "oxjob2598-mirabel-fill-2026-12-10-receipt.json")
FIELDS = ("wikidata_id", "homepage_url", "country_code", "publisher")


class DryRun(Exception):
    pass


def write(conn, field, pairs):
    if pairs:
        execute_values(conn.connection.dbapi_connection.cursor(),
                       f"UPDATE sources s SET {field} = v.val, updated_date = now() FROM (VALUES %s) AS v(id, val) "
                       f"WHERE s.id = v.id", pairs, page_size=1000)


def fill(conn, entries):
    ids = [e["source_id"] for e in entries]
    now = {r.id: r for r in conn.execute(text(
        "SELECT id, wikidata_id, homepage_url, country_code, publisher, publisher_id, institution_id "
        "FROM sources WHERE id = ANY(:ids) FOR UPDATE"), {"ids": ids})}
    todo, c, actions = {f: [] for f in FIELDS}, Counter(), []
    for e in entries:
        row = now.get(e["source_id"])
        if row is None:
            c["source gone (merged or deleted)"] += 1
            continue
        for f, v in e["set"].items():
            empty = getattr(row, f) is None and (f != "publisher" or (row.publisher_id is None and row.institution_id is None))
            if not empty:
                c[f"{f}: no longer empty, skipped"] += 1
                continue
            todo[f].append((e["source_id"], v))
            actions.append({"source_id": e["source_id"], "field": f, "new": v})
            c[f"{f}: filled"] += 1
    for f in FIELDS:
        write(conn, f, todo[f])
    return actions, c


def undo(conn, receipt):
    c = Counter()
    for f in FIELDS:
        pairs = [(a["source_id"], a["new"]) for a in receipt["actions"] if a["field"] == f]
        if not pairs:
            continue
        cur = conn.connection.dbapi_connection.cursor()
        execute_values(cur, f"UPDATE sources s SET {f} = NULL, updated_date = now() FROM (VALUES %s) AS v(id, val) "
                            f"WHERE s.id = v.id AND s.{f} = v.val", pairs, page_size=1000)
        c[f"{f}: emptied"] += cur.rowcount
        c[f"{f}: changed since, left"] += len(pairs) - cur.rowcount
    return c


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--undo", metavar="RECEIPT")
    args = ap.parse_args()
    try:
        with engine.begin() as conn:
            if args.undo:
                c = undo(conn, json.load(open(args.undo)))
                print(json.dumps({"undo": args.undo, "execute": args.execute, **c}, ensure_ascii=False))
            else:
                entries = json.load(open(MANIFEST))["entries"]
                actions, c = fill(conn, entries)
                print(json.dumps({"journals_in_manifest": len(entries), "execute": args.execute, **c}, ensure_ascii=False))
                if args.execute:
                    json.dump({"oxjob": 2598, "ran_at": datetime.now(timezone.utc).isoformat(), "counts": c,
                               "actions": actions}, open(RECEIPT, "w"), ensure_ascii=False, indent=0)
                    print("RECEIPT", RECEIPT)
            if not args.execute:
                raise DryRun
    except DryRun:
        print("dry run: rolled back")


if __name__ == "__main__":
    main()
