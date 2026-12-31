"""oxjob #2571, 31 Dec 2026 (Casey's go for the loop, 21 Dec): the source for the US Geological Survey's own records of its publications
(the Publications Warehouse, https://pubs.usgs.gov; US government). ONE transaction, dry run by default (--execute to write).

walden binds a repository record to its endpoint's source (CreateLocationsWithSources: endpoint_to_source, built from oai_pmh_endpoint by
CreateSources). So: mint the repository source 'USGS Publications Warehouse' (host: United States Geological Survey, I1286329397) and
register 'usgs' as an endpoint bound to it. The job reads the records from the Warehouse's API by id and puts them in S3
(repositories/usgs/); it is not an OAI-PMH feed: ready_to_run and in_walden are false, so the harvester never tries to harvest it.

Revert: DELETE FROM oai_pmh_endpoint WHERE id = 'usgs'; DELETE FROM sources WHERE id = <minted id>.
"""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EXECUTE = "--execute" in sys.argv
NAME = "USGS Publications Warehouse"
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql+psycopg2://", 1), future=True)
R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE}


class DryRun(Exception):
    pass


try:
    with engine.begin() as c:
        same = c.execute(text("SELECT id, display_name FROM sources WHERE lower(display_name) LIKE '%publications warehouse%' "
                              "OR rtrim(lower(homepage_url), '/') = 'https://pubs.usgs.gov'")).fetchall()
        assert not same, f"a source already exists: {same}"
        assert not c.execute(text("SELECT 1 FROM oai_pmh_endpoint WHERE id = 'usgs'")).fetchone()
        sid = c.execute(text("INSERT INTO sources (display_name, type, institution_id, homepage_url, country_code, publisher, is_oa) "
                             "VALUES (:n, 'repository', 1286329397, 'https://pubs.usgs.gov', 'US', "
                             "'United States Geological Survey', false) RETURNING id"), {"n": NAME}).scalar()
        c.execute(text("INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
                       "source_id, is_journal_host, green_scrape, rand) "
                       "VALUES ('usgs', 'https://pubs.usgs.gov/pubs-services/publication/', NULL, 'oai_dc', false, false, 'active', "
                       ":sid, false, false, random())"), {"sid": sid})
        R.update(source_id=sid, endpoint_id="usgs")
        print(f"MINTED {sid} {NAME!r} (repository, I1286329397); REGISTERED endpoint usgs -> {sid}")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT " + json.dumps(R))
