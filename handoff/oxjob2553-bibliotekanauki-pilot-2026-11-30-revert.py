"""oxjob #2553 (support factory), 30 Nov 2026: revert of handoff/oxjob2553-bibliotekanauki-pilot-2026-11-30.py before
the 7 Biblioteka Nauki endpoints were ever harvested (checkpoint still NULL; the next daily harvest is 10:00 UTC 1 Dec).

Why: the desk apply lane's outside review (ask-gemini + ask-gpt, both FIX FIRST) and a code read found two problems.
(1) is_journal_host = true makes walden read every BN copy as a publisher copy and a primary-location candidate
(CreateWorksBase host_type, #1409), but BN is ICM's repository copy of journals that have their own sites. Jason's
30 Nov rule (#2727): a repository copy is green, never its journal's colour. (2) The title join is untested on BN's
records, which carry Polish and English titles in either order (41 of 60 sampled), so duplicate mints are likely.
Pauses exactly the 7 rows the pilot inserted: ready_to_run false (the daily harvest selects ready_to_run only,
openalex-ingest repositories.py), in_walden false, is_journal_host false, only while each is still unharvested
(most_recent_date_harvested NULL). Status stays 'active': the only other status is 'retired', and a DELETE or a
retirement needs a same-transaction audit receipt (migration 028). A paused, never-harvested row has no effect on works.
Re-use the rows when the fixed pilot runs (set the three flags it decides on).
Usage: run_registry.py handoff/oxjob2553-bibliotekanauki-pilot-2026-11-30-revert.py [--execute]
"""
import json
import os
import sys

from sqlalchemy import create_engine, text

EXECUTE = "--execute" in sys.argv
IDS = ["2v8bh655lqbbdk6qbze1", "4of7ld3qf69z4eatvaf4", "9g73phosizz7enmkndbc", "lz4jjch0cv6g0anykege",
       "cqauuuomopkdwdqu4m31", "t4n5ofmt3z0bbsizh2y8", "8jmka3pfipga35abyrc4"]
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql://", 1), future=True)
R = {"execute": EXECUTE, "job": 2553, "paused": []}


class DryRun(Exception):
    pass


try:
    with engine.begin() as c:
        for e in IDS:
            row = c.execute(text("SELECT id, pmh_url, pmh_set, source_id, most_recent_date_harvested FROM oai_pmh_endpoint "
                                 "WHERE id = :id"), {"id": e}).mappings().one()
            assert "bibliotekanauki.pl" in row["pmh_url"] and row["most_recent_date_harvested"] is None, dict(row)
            n = c.execute(text("UPDATE oai_pmh_endpoint SET ready_to_run = false, in_walden = false, "
                               "is_journal_host = false "
                               "WHERE id = :id AND most_recent_date_harvested IS NULL"), {"id": e}).rowcount
            assert n == 1, (e, n)
            R["paused"].append({k: (None if v is None else str(v)) for k, v in row.items()})
            print(f"PAUSED {e} set {row['pmh_set']} S{row['source_id']}")
        left = c.execute(text("SELECT count(*) FROM oai_pmh_endpoint WHERE pmh_url ILIKE '%bibliotekanauki.pl%' "
                              "AND ready_to_run")).scalar()
        R["bn_ready_rows_after"] = left
        print(f"BN ready_to_run rows after: {left}")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN: rolled back")
print(json.dumps(R, indent=1))
