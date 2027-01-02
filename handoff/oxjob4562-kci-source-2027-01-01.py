"""oxjob #4562, 1 Jan 2027: the source for the Korea Citation Index's own article records (Korean journal articles without a
DOI; Jason's yes, 1 Jan 2027 21:15 CT). ONE transaction, dry run by default (--execute to write).

walden's notebooks/ingest/KciOai.py writes these records with endpoint_id 'kci_oai'; walden binds a repository record to its
endpoint's source (CreateLocationsWithSources: endpoint_to_source), then moves it to its journal where
openalex.sources.article_page_journal_sources names one. So: mint the repository source 'Korea Citation Index' (host: National
Research Foundation of Korea, I27494661; homepage https://www.kci.go.kr) and register 'kci_oai' as an endpoint bound to it.
The records come from our own harvest of KCI's OAI-PMH feed (#1776, #2956), in KCI's own format: ready_to_run and in_walden
are false, so the harvester never tries it.

Revert: DELETE FROM oai_pmh_endpoint WHERE id = 'kci_oai'; DELETE FROM sources WHERE id = <minted id>.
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
        assert not c.execute(text("SELECT 1 FROM sources WHERE lower(display_name) IN ('korea citation index', 'kci')")).fetchone()
        assert not c.execute(text("SELECT 1 FROM oai_pmh_endpoint WHERE id = 'kci_oai'")).fetchone()
        sid = c.execute(text("INSERT INTO sources (display_name, type, institution_id, homepage_url, country_code, publisher, is_oa) "
                             "VALUES ('Korea Citation Index', 'repository', 27494661, 'https://www.kci.go.kr', 'KR', "
                             "'National Research Foundation of Korea', false) RETURNING id")).scalar()
        c.execute(text("INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
                       "source_id, is_journal_host, green_scrape, rand) "
                       "VALUES ('kci_oai', 'https://open.kci.go.kr/oai/request', 'ARTI', 'oai_kci', false, false, 'active', "
                       ":sid, false, false, random())"), {"sid": sid})
        R.update(source_id=sid, endpoint_id="kci_oai")
        print(f"MINTED {sid} 'Korea Citation Index' (repository, I27494661); REGISTERED endpoint kci_oai -> {sid}")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT " + json.dumps(R))
