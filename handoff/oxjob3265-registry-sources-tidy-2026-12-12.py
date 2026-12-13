"""Tidy the source records of the two biggest trial registries before the trials launch (oxjob #3265, asked by #3244).

About 30,000 ISRCTN and 615,000 ClinicalTrials.gov registrations link to these records from launch.
  S4363604101 'http://isrctn.com/'   the ISRCTN registry, named after what Crossref sends as the container of its DOIs
              -> 'ISRCTN', homepage https://www.isrctn.com
  S4363604094 'http://isrctn.org/>'  the same registry under its old address, a broken name, 0 works -> merged into it
  S4306506416 'ClinicalTrials.gov'   typed journal, no homepage, 49 works -> repository (as ISRCTN and the registries
              minted on 12 Dec), homepage https://clinicaltrials.gov

THE TRAP: 16,128 Crossref locations reach S4363604101 only because their container title equals its name (walden
CreateLocationsWithSources, name tiers). After the rename they reach it through the merged-name tier instead, which reads one
row of openalex.sources.merged_source_names by the merged twin's id. So it takes two nights, the old name working until the
new route is proven:
  1. `--step merge`: first the row below (it does nothing while a live source has that name), then the twin's merge, the
     homepage, and ClinicalTrials.gov's record.
       INSERT INTO openalex.sources.merged_source_names (loser_id, loser_name, name_from, rule, cls, tier_provenances, built_at)
       VALUES (4363604094, 'http://isrctn.com/', 'receipt_3265', 'oxjob3265_isrctn_rename', 'rename_3265', array('crossref'), current_timestamp())
     It is a made-up alias, the winner's old name on the loser's id: a rebuild of that table from the merge ledger must keep it
     until the ISRCTN copy works have left the works index (#3317).
  2. The next day, once openalex.sources.merged_source_ids has 4363604094 -> 4363604101: `--step rename`.
Neither between 19:30 and 21:30 CT, while the nightly copies the registry and its merges.

Run on desk from an openalex-sources checkout (rehearsal by default, one transaction, rolled back):
    run-registry handoff/oxjob3265-registry-sources-tidy-2026-12-12.py --step merge|rename [--execute]
    ... --roundtrip rehearses every step and its revert in one transaction
Revert, newest first: `--step rename --revert --execute`; after the next nightly copy has the old name again,
`--step merge --revert --execute`; after the one that follows, DELETE FROM openalex.sources.merged_source_names WHERE rule = 'oxjob3265_isrctn_rename'.
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402

RECEIPT_PATH = os.path.join(HERE, "oxjob3265-registry-sources-tidy-2026-12-12-receipt.json")
ISRCTN, TWIN, NCT = 4363604101, 4363604094, 4306506416
RULE = "oxjob3265_isrctn_rename"
CHANGES = {"merge": {ISRCTN: {"homepage_url": (None, "https://www.isrctn.com")},
                     NCT: {"type": ("journal", "repository"), "homepage_url": (None, "https://clinicaltrials.gov")}},
           "rename": {ISRCTN: {"display_name": ("http://isrctn.com/", "ISRCTN")}}}
TWIN_NAME = "http://isrctn.org/>"
# every table that points at a source by id: the twin must have nothing there
LINKS = (("source_issn", "source_id"), ("oai_pmh_endpoint", "source_id"), ("source_datacite_id", "source_id"),
         ("source_oa_override", "source_id"), ("ojs_beacon_mint", "source_id"), ("source_merge", "winner_id"),
         ("source_merge", "loser_id"))
COUNTS = ("source_works_count", "source_publication_years")   # derived rows, dropped with the twin and put back on a revert
KEY = "lower(regexp_replace(display_name, '[^[:alnum:]]', '', 'g'))"


class DryRun(Exception):
    pass


def need(ok, why):
    if not ok:
        raise RuntimeError(f"stopped, nothing written: {why}")


def full_rows(conn):
    """The three rows by id, every column in its own JSON type."""
    return {str(r.id): json.loads(r.j) for r in conn.execute(
        text("SELECT id, row_to_json(s)::text j FROM sources s WHERE id = ANY(:i) FOR UPDATE"), {"i": [ISRCTN, TWIN, NCT]})}


def write(conn, sql, **kw):
    n = conn.execute(text(sql), kw).rowcount
    need(n == 1, f"{n} rows instead of 1: {sql[:90]}")


def set_fields(conn, step, back=False):
    now = full_rows(conn)
    for sid, fields in CHANGES[step].items():
        old, new = {k: v[back] for k, v in fields.items()}, {k: v[not back] for k, v in fields.items()}
        need(all(now[str(sid)][k] == v for k, v in old.items()), f"S{sid} isn't {old}")
        write(conn, f"UPDATE sources SET {', '.join(f'{k} = :{k}' for k in new)}, updated_date = now() WHERE id = :id", **new, id=sid)
        print(f"S{sid}: {new}")


def apply(conn, step):
    before = full_rows(conn)
    if step == "merge":
        need(before[str(TWIN)]["display_name"] == TWIN_NAME and before[str(TWIN)]["override_timestamp"] is None, "the twin changed")
        for table, col in LINKS:
            n = conn.execute(text(f"SELECT count(*) FROM {table} WHERE {col} = :t"), {"t": TWIN}).scalar()
            need(n == 0, f"the twin has {n} rows in {table}.{col}")
        write(conn, "INSERT INTO source_merge (loser_id, winner_id, rule, detail) VALUES (:l, :w, :r, CAST(:d AS JSONB))", l=TWIN, w=ISRCTN, r=RULE,
              d=json.dumps({"oxjob": 3265, "loser_name": TWIN_NAME, "note": "the registry's old address; no works, no links"}))
        for table in COUNTS:
            before[table] = [json.loads(r.j) for r in conn.execute(text(f"SELECT row_to_json(t)::text j FROM {table} t WHERE source_id = :l"), {"l": TWIN})]
            conn.execute(text(f"DELETE FROM {table} WHERE source_id = :l"), {"l": TWIN})
        write(conn, "DELETE FROM sources WHERE id = :l", l=TWIN)
        print(f"S{TWIN} merged into S{ISRCTN}")
    else:
        need(str(TWIN) not in before, "the twin isn't merged yet")
        same = conn.execute(text(f"SELECT id, display_name FROM sources WHERE {KEY} IN ('isrctn', 'httpisrctncom') AND id <> :i"), {"i": ISRCTN}).all()
        need(not same, f"another source has that name: {same}")
    set_fields(conn, step)
    return before


def revert(conn, step, before):
    set_fields(conn, step, back=True)
    if step == "merge":
        write(conn, "INSERT INTO sources OVERRIDING SYSTEM VALUE SELECT * FROM json_populate_record(NULL::sources, CAST(:j AS JSON))",
              j=json.dumps(before[str(TWIN)]))
        write(conn, "UPDATE sources SET updated_date = now() WHERE id = :l", l=TWIN)
        for table in COUNTS:
            for row in before[table]:
                write(conn, f"INSERT INTO {table} SELECT * FROM json_populate_record(NULL::{table}, CAST(:j AS JSON))", j=json.dumps(row))
        write(conn, "DELETE FROM source_merge WHERE loser_id = :l AND winner_id = :w AND rule = :r", l=TWIN, w=ISRCTN, r=RULE)
    now = full_rows(conn)
    need(set(now) == set(before) - set(COUNTS), "a row is missing after the revert")
    changed = {s: [k for k in row if row[k] != before[s][k] and k != "updated_date"] for s, row in now.items()}
    need(not any(changed.values()), f"not as before: {changed}")
    print(f"{step}: every field but updated_date is as before")


def save(receipt):
    tmp = RECEIPT_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(receipt, f, ensure_ascii=False, indent=1)
    os.replace(tmp, RECEIPT_PATH)


def main():
    execute, back = "--execute" in sys.argv, "--revert" in sys.argv
    receipt = json.load(open(RECEIPT_PATH)) if os.path.exists(RECEIPT_PATH) else {"job": 3265}
    try:
        with engine.begin() as conn:
            if "--roundtrip" in sys.argv:
                done = {s: apply(conn, s) for s in ("merge", "rename")}
                for s in ("rename", "merge"):
                    revert(conn, s, done[s])
                raise DryRun()
            step = sys.argv[sys.argv.index("--step") + 1]
            need(step in CHANGES, f"no such step: {step}")
            mine = receipt.setdefault(step, {})
            if back:
                need("before" in mine, f"no receipt for {step}")
                revert(conn, step, mine["before"])
            else:
                mine["before"] = apply(conn, step)
            if not execute:
                raise DryRun()
            mine["reverting_at" if back else "writing_at"] = datetime.now(timezone.utc).isoformat()
            save(receipt)      # before the commit, so a committed change always has its way back on disk
    except DryRun:
        print("REHEARSAL - rolled back")
        return
    mine["reverted_at" if back else "written_at"] = datetime.now(timezone.utc).isoformat()
    save(receipt)
    print("COMMITTED; receipt:", RECEIPT_PATH)


if __name__ == "__main__":
    main()
