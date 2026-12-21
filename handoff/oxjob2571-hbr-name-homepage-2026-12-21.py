"""oxjob #2571, 21 Dec 2026: Harvard Business Publishing's own corrections to S41416626 (Van Morrill, permissions coordinator,
email of 21 Dec 2026 15:23 CT, Gmail thread 1a29a7d3c93b1f0a): the title is 'Harvard Business Review' (every word
capitalized; ours read 'Harvard business review') and the homepage is https://hbr.org (ours pointed at hbrarabic.com, a
licensed Arabic edition). ONE transaction, dry run by default (--execute to write). The source's type is not changed here.

Rename like rename() in handoff/26471-sources-2026-10-24.py: display_name_before_override keeps the old name and
override_timestamp marks a curator-set name.
Revert: UPDATE sources SET display_name = 'Harvard business review', display_name_before_override = NULL,
override_timestamp = NULL, homepage_url = 'https://hbrarabic.com' WHERE id = 41416626.
"""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EXECUTE = "--execute" in sys.argv
SID = 41416626
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql+psycopg2://", 1), future=True)
R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 2571, "source_id": SID}


class DryRun(Exception):
    pass


def row(c):
    r = c.execute(text("SELECT display_name, display_name_before_override, override_timestamp, homepage_url, type "
                       "FROM sources WHERE id = :id"), {"id": SID}).mappings().one()
    return {k: (str(v) if k == "override_timestamp" else v) for k, v in r.items()}


try:
    with engine.begin() as c:
        before = row(c)
        assert before["display_name"] == "Harvard business review" and before["homepage_url"] == "https://hbrarabic.com", before
        c.execute(text("UPDATE sources SET display_name = 'Harvard Business Review', display_name_before_override = :old, "
                       "override_timestamp = now(), homepage_url = 'https://hbr.org', updated_date = now() WHERE id = :id"),
                  {"old": before["display_name"], "id": SID})
        R.update(before=before, after=row(c))
        print(f"UPDATED S{SID}: {before['display_name']!r} -> 'Harvard Business Review'; homepage {before['homepage_url']} -> https://hbr.org")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT " + json.dumps(R))
