"""oxjob #2943, 4 Dec 2026: the source for EU project deliverables loaded from CORDIS's bulk files (EU Open Data Portal).
ONE transaction, dry run by default (--execute to write).

walden's notebooks/ingest/CordisDeliverables.py writes these records with endpoint_id 'cordis_deliverables'; walden binds a
repository record to its endpoint's source (CreateLocationsWithSources: endpoint_to_source, built from oai_pmh_endpoint by
CreateSources). So: mint the repository source 'CORDIS' (host: the European Commission, I2800387288) and register
'cordis_deliverables' as an endpoint bound to it. It is a bulk file, not an OAI-PMH feed: ready_to_run and in_walden are
false, so the harvester (openalex-ingest repositories.py: ready_to_run AND in_walden) never tries to harvest it.

Ran 4 Dec 2026 18:49 CT: minted S7407155611.
Revert: DELETE FROM oai_pmh_endpoint WHERE id = 'cordis_deliverables'; DELETE FROM sources WHERE id = 7407155611.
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
        assert not c.execute(text("SELECT 1 FROM sources WHERE lower(display_name) = 'cordis'")).fetchone()
        assert not c.execute(text("SELECT 1 FROM oai_pmh_endpoint WHERE id = 'cordis_deliverables'")).fetchone()
        sid = c.execute(text("INSERT INTO sources (display_name, type, institution_id, homepage_url, country_code, publisher, is_oa) "
                             "VALUES ('CORDIS', 'repository', 2800387288, 'https://cordis.europa.eu', NULL, "
                             "'Publications Office of the European Union', false) RETURNING id")).scalar()
        c.execute(text("INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
                       "source_id, is_journal_host, green_scrape, rand) "
                       "VALUES ('cordis_deliverables', 'https://data.europa.eu/data/datasets/cordish2020projects', 'deliverables', "
                       "'cordis-xml', false, false, 'active', :sid, false, false, random())"), {"sid": sid})
        R.update(source_id=sid, endpoint_id="cordis_deliverables")
        print(f"MINTED {sid} 'CORDIS' (repository, I2800387288); REGISTERED endpoint cordis_deliverables -> {sid}")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT " + json.dumps(R))
