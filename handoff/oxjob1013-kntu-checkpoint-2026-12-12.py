"""oxjob #1013, 12 Dec 2026: dspace.kntu.kr.ua (WAVE3 part D). Set its harvest checkpoint from NULL to 2024-02-28.

Why: the full walk of 12 Dec died on page offset 20700 with a 500, every time: their server cannot render one record,
oai:dspace.kntu.kr.ua:123456789/2041 (datestamp 2024-02-27T18:29:32Z), in ListRecords. With a NULL checkpoint the feed
would be re-walked (20,700 records) and fail at the same page every day. from=2024-02-28 leaves that record out; its
list (9,769 records) answers 200 to the end, so the next daily run finishes and moves the checkpoint on by itself.
Dry run by default; --execute commits. Guard: id + source + host + status active + checkpoint still NULL.
Run: python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1013-kntu-checkpoint-2026-12-12.py [--execute]
"""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EID, SID, HOST, NEW = "03d275bd3ff03d48da7", 4406922243, "dspace.kntu.kr.ua", "2024-02-28"
EXECUTE = "--execute" in sys.argv
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql://", 1), future=True)
STATE = ["pmh_url", "source_id", "status", "most_recent_date_harvested", "last_record_count", "last_health_status", "error"]


class DryRun(Exception):
    pass


R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 1013, "set": [], "skipped": []}
try:
    with engine.begin() as c:
        row = c.execute(text(f"SELECT {', '.join(STATE)} FROM oai_pmh_endpoint WHERE id = :id"), {"id": EID}).mappings().one()
        before = {k: (None if v is None else str(v)) for k, v in row.items()}
        if (str(row["source_id"]) != str(SID) or HOST not in (row["pmh_url"] or "") or row["status"] != "active"
                or row["most_recent_date_harvested"] is not None):
            R["skipped"].append({"endpoint_id": EID, "before": before})
            print(f"SKIP {EID}: guard failed, {before}")
        else:
            n = c.execute(text("UPDATE oai_pmh_endpoint SET most_recent_date_harvested = :new "
                               "WHERE id = :id AND source_id = :sid AND most_recent_date_harvested IS NULL"),
                          {"new": NEW, "id": EID, "sid": SID}).rowcount
            assert n == 1
            R["set"].append({"endpoint_id": EID, "source_id": SID, "host": HOST, "before": before, "after": NEW,
                             "revert": f"UPDATE oai_pmh_endpoint SET most_recent_date_harvested = NULL WHERE id = '{EID}'"})
            print(f"SET {EID} ({HOST}): most_recent_date_harvested NULL -> {NEW}")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT")
print(json.dumps(R, default=str, ensure_ascii=False))
