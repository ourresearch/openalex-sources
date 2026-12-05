"""oxjob #2989, 5 Dec 2026: the source for Hexagon's papers (hexagonmath.org, a repository for mathematics and theoretical
computer science run by the Hexagon Mathematics Foundation). ONE transaction, dry run by default (--execute to write).

walden's notebooks/ingest/Hexagon.py writes Hexagon's papers with endpoint_id 'hexagon'; walden binds a repository record
to its endpoint's source (CreateLocationsWithSources: endpoint_to_source, built from oai_pmh_endpoint by CreateSources). So:
mint the repository source 'Hexagon' (no ROR record for its foundation; homepage https://hexagonmath.org) and register
'hexagon' as an endpoint bound to it. The records come from Hexagon's JSON works API by a daily walden job, not OAI-PMH:
ready_to_run and in_walden are false, so the harvester (openalex-ingest repositories.py: ready_to_run AND in_walden) never
tries to harvest it. is_oa: every Hexagon paper is free to read.

Revert: DELETE FROM oai_pmh_endpoint WHERE id = 'hexagon'; DELETE FROM sources WHERE id = <minted id>.
"""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EXECUTE = "--execute" in sys.argv
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql+psycopg2://", 1), future=True)
R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE}


class DryRun(Exception):
    pass


try:
    with engine.begin() as c:
        assert not c.execute(text("SELECT 1 FROM sources WHERE lower(homepage_url) LIKE '%hexagonmath.org%' "
                                  "OR lower(display_name) = 'hexagon'")).fetchone()
        assert not c.execute(text("SELECT 1 FROM oai_pmh_endpoint WHERE id = 'hexagon'")).fetchone()
        sid = c.execute(text("INSERT INTO sources (display_name, type, institution_id, homepage_url, country_code, publisher, is_oa) "
                             "VALUES ('Hexagon', 'repository', NULL, 'https://hexagonmath.org', 'US', "
                             "'Hexagon Mathematics Foundation', true) RETURNING id")).scalar()
        c.execute(text("INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
                       "source_id, is_journal_host, green_scrape, rand) "
                       "VALUES ('hexagon', 'https://hexagonmath.org/api/v1/works', NULL, 'oai_dc', false, false, 'active', "
                       ":sid, false, false, random())"), {"sid": sid})
        R.update(source_id=sid, endpoint_id="hexagon")
        print(f"MINTED {sid} 'Hexagon' (repository); REGISTERED endpoint hexagon -> {sid}")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT " + json.dumps(R))
