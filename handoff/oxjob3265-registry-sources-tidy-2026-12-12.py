"""Tidy the source records of the two biggest trial registries before the trials launch (oxjob #3265, asked by #3244).

About 30,000 ISRCTN and 615,000 ClinicalTrials.gov registrations link to these records from launch.
  S4363604101 'http://isrctn.com/'   the ISRCTN registry, named after what Crossref sends as the container of its DOIs
              -> 'ISRCTN', homepage https://www.isrctn.com
  S4363604094 'http://isrctn.org/>'  the same registry under its old address, a broken name, 0 works -> merged into it
  S4306506416 'ClinicalTrials.gov'   typed journal, no homepage, 49 works -> repository (as ISRCTN and the registries
              minted on 12 Dec), homepage https://clinicaltrials.gov

THE TRAP: about 16,100 Crossref works reach S4363604101 only because their container title equals its name (walden
CreateLocationsWithSources, name tiers). After the rename they reach it through the merged-name tier instead, which needs
one row in openalex.sources.merged_source_names with the merged twin's id. WRITE THAT ROW FIRST:
    INSERT INTO openalex.sources.merged_source_names VALUES (4363604094, 'http://isrctn.com/', 'receipt_3265',
      'oxjob3265_isrctn_rename', 'rename_3265', array('crossref'), current_timestamp())
It does nothing until the nightly mirror carries the merge, the same night as the rename.

Run on desk from an openalex-sources checkout (rehearsal by default, one transaction, rolled back):
    run-registry handoff/oxjob3265-registry-sources-tidy-2026-12-12.py [--execute]
Revert: ... --revert [--execute] puts the three rows back as the receipt's `before` has them and deletes the ledger row;
then DELETE FROM openalex.sources.merged_source_names WHERE rule = 'oxjob3265_isrctn_rename'.
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402

EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
RECEIPT_PATH = os.path.join(HERE, "oxjob3265-registry-sources-tidy-2026-12-12-receipt.json")
ISRCTN, TWIN, NCT = 4363604101, 4363604094, 4306506416
RULE = "oxjob3265_isrctn_rename"
EXPECT = {ISRCTN: ("http://isrctn.com/", "repository"), TWIN: ("http://isrctn.org/>", "repository"),
          NCT: ("ClinicalTrials.gov", "journal")}
CHANGES = {ISRCTN: {"display_name": "ISRCTN", "homepage_url": "https://www.isrctn.com"},
           NCT: {"type": "repository", "homepage_url": "https://clinicaltrials.gov"}}
# every table that points at a source by id: the twin must have nothing there
LINKS = (("source_issn", "source_id"), ("oai_pmh_endpoint", "source_id"), ("source_datacite_id", "source_id"),
         ("source_oa_override", "source_id"), ("ojs_beacon_mint", "source_id"), ("source_merge", "winner_id"),
         ("source_merge", "loser_id"))


class DryRun(Exception):
    pass


def full_rows(conn):
    """The three rows as JSON text by id, every column in its own type."""
    return {str(r.id): json.loads(r.j) for r in conn.execute(
        text("SELECT id, row_to_json(s)::text j FROM sources s WHERE id = ANY(:i) FOR UPDATE"), {"i": list(EXPECT)})}


def apply(conn, receipt):
    before = full_rows(conn)
    for sid, (name, typ) in EXPECT.items():
        row = before.get(str(sid))
        assert row and (row["display_name"], row["type"]) == (name, typ), (sid, row)
        assert row["homepage_url"] is None and row["override_timestamp"] is None and not row["alternate_titles"], (sid, row)
    for table, col in LINKS:
        n = conn.execute(text(f"SELECT count(*) FROM {table} WHERE {col} = :t"), {"t": TWIN}).scalar()
        assert n == 0, f"the twin has {n} rows in {table}.{col}"
    assert not conn.execute(text("SELECT 1 FROM sources WHERE lower(display_name) = 'isrctn'")).first()
    receipt["before"] = before
    for sid, fields in CHANGES.items():
        n = conn.execute(text(f"UPDATE sources SET {', '.join(f'{k} = :{k}' for k in fields)}, updated_date = now() WHERE id = :id"),
                         {**fields, "id": sid}).rowcount
        assert n == 1, sid
        print(f"S{sid}: {fields}")
    conn.execute(text("INSERT INTO source_merge (loser_id, winner_id, rule, detail) VALUES (:l, :w, :r, CAST(:d AS JSONB))"),
                 {"l": TWIN, "w": ISRCTN, "r": RULE, "d": json.dumps({"oxjob": 3265, "loser_name": EXPECT[TWIN][0],
                                                                      "note": "the registry's old address; no works, no links"})})
    for table in ("source_works_count", "source_publication_years"):
        conn.execute(text(f"DELETE FROM {table} WHERE source_id = :l"), {"l": TWIN})
    assert conn.execute(text("DELETE FROM sources WHERE id = :l"), {"l": TWIN}).rowcount == 1
    print(f"S{TWIN} merged into S{ISRCTN}")
    receipt["after"] = full_rows(conn)
    assert set(receipt["after"]) == {str(ISRCTN), str(NCT)}
    for sid, row in receipt["after"].items():
        print(sid, {k: v for k, v in row.items() if v != before[sid][k]})


def revert(conn, receipt):
    now = full_rows(conn)
    for sid, fields in CHANGES.items():
        assert all(now[str(sid)][k] == v for k, v in fields.items()), f"S{sid} changed since: look first"
        old = receipt["before"][str(sid)]
        conn.execute(text(f"UPDATE sources SET {', '.join(f'{k} = :{k}' for k in fields)}, updated_date = now() WHERE id = :id"),
                     {**{k: old[k] for k in fields}, "id": sid})
    conn.execute(text("INSERT INTO sources OVERRIDING SYSTEM VALUE SELECT * FROM json_populate_record(NULL::sources, CAST(:j AS JSON))"),
                 {"j": json.dumps(receipt["before"][str(TWIN)])})
    assert conn.execute(text("DELETE FROM source_merge WHERE loser_id = :l AND rule = :r"), {"l": TWIN, "r": RULE}).rowcount == 1
    changed = {sid: {k: (v, row[k]) for k, v in receipt["before"][sid].items() if v != row[k]} for sid, row in full_rows(conn).items()}
    print("differs from before:", changed)


def main():
    receipt = json.load(open(RECEIPT_PATH)) if os.path.exists(RECEIPT_PATH) else {"job": 3265}
    if "--roundtrip" in sys.argv:    # rehearsal of both ways in one transaction, always rolled back
        try:
            with engine.begin() as conn:
                apply(conn, receipt)
                revert(conn, receipt)
                raise DryRun()
        except DryRun:
            print("ROUND TRIP - rolled back")
        return
    assert REVERT or "executed_at" not in receipt or "reverted_at" in receipt, "already written: see the receipt"
    try:
        with engine.begin() as conn:
            (revert if REVERT else apply)(conn, receipt)
            if not EXECUTE:
                raise DryRun()
    except DryRun:
        print("DRY RUN - rolled back")
        return
    receipt["reverted_at" if REVERT else "executed_at"] = datetime.now(timezone.utc).isoformat()
    json.dump(receipt, open(RECEIPT_PATH, "w"), ensure_ascii=False, indent=1)
    print("COMMITTED; receipt:", RECEIPT_PATH)


if __name__ == "__main__":
    main()
