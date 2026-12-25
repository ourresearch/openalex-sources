"""Retype Nature Precedings (S48744551) from journal to repository (oxjob #3909, 25 Dec 2026).

Why: Nature Precedings was Nature's preprint server (2007-2012). The registry already flags it is_preprint_repository,
but types it journal. Every other preprint server we serve with works on it, SSRN Electronic Journal (S4210172589,
also an ISSN and Crossref journal-article DOIs) and bioRxiv (S4306402567) among them, is typed repository; help.openalex.org
counts preprint servers as repositories. Because the source reads journal, walden's host_type makes each Nature
Precedings Crossref copy (10.1038/npre.*) a publisher copy, and its OA status takes the source's is_oa: diamond. By the
30 Nov 2026 OA-evidence ruling (RULINGS.md, #2727: "If the only open copy is in a repository, the work is green. Gold or
diamond needs an open copy at the journal") these works should read green. Sized on openalex.works.openalex_works (night
2026-12-24, 25 Dec 02:55 CT; the emulation matched the served oa_status on all 3,673 works holding a S48744551 location):
3,357 works move to green (3,354 from diamond, 3 from hybrid); no other work changes colour.

What it does, in ONE transaction (dry run by default; rolls back unless --execute). Rows only, no DDL:
  UPDATE sources SET type = 'repository', updated_date = now() WHERE id = 48744551 AND type = 'journal'.
Expect exactly 1 row. The row keeps publisher_id 4310319908 (Nature Portfolio) and has no institution_id, so
host_organization stays Nature Portfolio (CreateSourcesApi, #2453: a repository with no institution falls through to its
publisher). is_preprint_repository (already true), is_oa, ISSN 1756-0357 do not change; walden's Crossref ISSN match
(existing_sources_for_other_works) is type-agnostic, so the Nature Precedings Crossref records keep this source.

Run from an openalex-sources checkout, NOT while the End 2 End is running (03:00 UTC until it publishes). Copy this
file to handoff/oxjob3909-nature-precedings-retype-2026-12-25.py first (it is saved in oxjobs as .py.txt).
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3909-nature-precedings-retype-2026-12-25.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3909-nature-precedings-retype-2026-12-25.py --execute
Save the JSON after RECEIPT as handoff/oxjob3909-nature-precedings-retype-2026-12-25-receipt.json and commit both files.
Revert: run_registry.py handoff/oxjob3909-nature-precedings-retype-2026-12-25.py --revert [--execute]
(puts type 'journal' back on S48744551 if it is still 'repository').
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text

from db import engine

EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
SOURCE_ID = 48744551


class DryRun(Exception):
    pass


def main():
    receipt = {"oxjob": 3909, "run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
               "revert": REVERT, "source_id": SOURCE_ID, "before": None, "after": None, "changed": 0}
    old, new = ("repository", "journal") if REVERT else ("journal", "repository")
    try:
        with engine.begin() as conn:
            row = conn.execute(text("SELECT id, display_name, type, is_preprint_repository, publisher_id, institution_id "
                                    "FROM sources WHERE id = :i"), {"i": SOURCE_ID}).mappings().first()
            if row is None:
                raise RuntimeError("S48744551 is missing (merged or deleted since 25 Dec): nothing done")
            receipt["before"] = dict(row)
            n = conn.execute(text("UPDATE sources SET type = :new, updated_date = now() WHERE id = :i AND type = :old"),
                             {"i": SOURCE_ID, "old": old, "new": new}).rowcount
            receipt["changed"] = n
            if n != 1:
                raise RuntimeError(f"changed {n} rows, expected 1 (type is {row['type']!r}, not {old!r}): rolled back")
            receipt["after"] = dict(conn.execute(text("SELECT id, type FROM sources WHERE id = :i"),
                                                 {"i": SOURCE_ID}).mappings().first())
            print(f"S{SOURCE_ID} {row['display_name']}: type {old} -> {receipt['after']['type']}", flush=True)
            if not EXECUTE:
                raise DryRun()
        print("COMMITTED")
    except DryRun:
        print("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
