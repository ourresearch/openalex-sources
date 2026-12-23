"""oxjob #3856, 23 Dec 2026: PsychArchives (S7407051534 'Psychology Archives', psycharchives.org, ZPID) is not a preprint repository. The flag came from a
name match to PsyArXiv ('Psychology Archive'), a different site. PsychArchives holds articles, tests, data and code: of ~6,900 works it
leads, DataCite's records call 299 a Preprint and ~3,000 a JournalArticle, and the flag types all of those articles 'preprint'. Its
real preprints keep that type from their own record. ONE transaction, dry run by default (--execute to write).
Revert: --revert (sets the flag back to true)."""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EXECUTE, REVERT = "--execute" in sys.argv, "--revert" in sys.argv
SID, OLD, NEW = 7407051534, REVERT is False, REVERT is True
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql+psycopg2://", 1), future=True)
R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "revert": REVERT, "job": 3856, "source_id": SID}


class DryRun(Exception):
    pass


def row(c):
    return dict(c.execute(text("SELECT display_name, type, homepage_url, is_preprint_repository FROM sources WHERE id = :id"), {"id": SID}).mappings().one())


try:
    with engine.begin() as c:
        before = row(c)
        if before["display_name"] != "Psychology Archives" or before["is_preprint_repository"] is not OLD:
            sys.exit(f"not the row this script was written for: {before}")
        n = c.execute(text("UPDATE sources SET is_preprint_repository = :new, updated_date = now() WHERE id = :id AND is_preprint_repository = :old"),
                      {"new": NEW, "old": OLD, "id": SID}).rowcount
        if n != 1:
            sys.exit(f"{n} rows, expected 1")
        R.update(before=before, after=row(c))
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT " + json.dumps(R))
