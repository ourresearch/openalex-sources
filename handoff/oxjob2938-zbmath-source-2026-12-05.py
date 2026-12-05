"""oxjob #2938, 5 Dec 2026: the source for zbMATH Open's bibliographic records (the mathematics OpenAlex lacked).
ONE transaction, dry run by default (--execute to write).

walden's notebooks/ingest/ZbmathOpen.py writes these records with endpoint_id 'zbmath_open'; walden binds a repository record
to its endpoint's source (CreateLocationsWithSources: endpoint_to_source, built from oai_pmh_endpoint by CreateSources). So:
mint the repository source 'zbMATH Open' (host: FIZ Karlsruhe, I158675288; homepage https://zbmath.org) and register
'zbmath_open' as an endpoint bound to it. The records come from zbMATH Open's REST API by a one-off harvest, not this
OAI-PMH feed: ready_to_run and in_walden are false, so the harvester (openalex-ingest repositories.py: ready_to_run AND
in_walden) never tries to harvest it (zbMATH's OAI-PMH answers a 100-record page in ~70 s).

Revert: DELETE FROM oai_pmh_endpoint WHERE id = 'zbmath_open'; DELETE FROM sources WHERE id = <minted id>.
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
        assert not c.execute(text("SELECT 1 FROM sources WHERE lower(display_name) LIKE '%zbmath%'")).fetchone()
        assert not c.execute(text("SELECT 1 FROM oai_pmh_endpoint WHERE id = 'zbmath_open'")).fetchone()
        sid = c.execute(text("INSERT INTO sources (display_name, type, institution_id, homepage_url, country_code, publisher, is_oa) "
                             "VALUES ('zbMATH Open', 'repository', 158675288, 'https://zbmath.org', 'DE', "
                             "'FIZ Karlsruhe', false) RETURNING id")).scalar()
        c.execute(text("INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
                       "source_id, is_journal_host, green_scrape, rand) "
                       "VALUES ('zbmath_open', 'https://oai.zbmath.org/v1/', NULL, 'oai_dc', false, false, 'active', "
                       ":sid, false, false, random())"), {"sid": sid})
        R.update(source_id=sid, endpoint_id="zbmath_open")
        print(f"MINTED {sid} 'zbMATH Open' (repository, I158675288); REGISTERED endpoint zbmath_open -> {sid}")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT " + json.dumps(R))
