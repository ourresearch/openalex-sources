"""oxjob #2571, 21 Dec 2026 (Casey's go): the source for ERIC's own records (US Department of Education, Institute of
Education Sciences; public domain; https://eric.ed.gov). ONE transaction, dry run by default (--execute to write).

walden's notebooks/ingest/Eric.py writes ERIC's records for MAG-only works with endpoint_id 'eric'; walden binds a repository
record to its endpoint's source (CreateLocationsWithSources: endpoint_to_source, built from oai_pmh_endpoint by CreateSources).
So: mint the repository source 'ERIC (Education Resources Information Center)' (host: Institute of Education Sciences,
I1303391909; homepage https://eric.ed.gov) and register 'eric' as an endpoint bound to it. The records come from ERIC's API
by a one-off read, not an OAI-PMH feed: ready_to_run and in_walden are false, so the harvester never tries to harvest it.

Revert: DELETE FROM oai_pmh_endpoint WHERE id = 'eric'; DELETE FROM sources WHERE id = <minted id>.
"""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EXECUTE = "--execute" in sys.argv
NAME = "ERIC (Education Resources Information Center)"
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql+psycopg2://", 1), future=True)
R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE}


class DryRun(Exception):
    pass


try:
    with engine.begin() as c:
        same = c.execute(text("SELECT id, display_name FROM sources WHERE "
                              "(lower(display_name) = lower(:n) OR lower(homepage_url) LIKE '%eric.ed.gov%')"),
                         {"n": NAME}).fetchall()
        assert not same, f"a source already exists: {same}"
        assert not c.execute(text("SELECT 1 FROM oai_pmh_endpoint WHERE id = 'eric'")).fetchone()
        sid = c.execute(text("INSERT INTO sources (display_name, type, institution_id, homepage_url, country_code, publisher, is_oa) "
                             "VALUES (:n, 'repository', 1303391909, 'https://eric.ed.gov', 'US', "
                             "'Institute of Education Sciences', false) RETURNING id"), {"n": NAME}).scalar()
        c.execute(text("INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
                       "source_id, is_journal_host, green_scrape, rand) "
                       "VALUES ('eric', 'https://api.ies.ed.gov/eric/', NULL, 'oai_dc', false, false, 'active', "
                       ":sid, false, false, random())"), {"sid": sid})
        R.update(source_id=sid, endpoint_id="eric")
        print(f"MINTED {sid} {NAME!r} (repository, I1303391909); REGISTERED endpoint eric -> {sid}")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT " + json.dumps(R))
