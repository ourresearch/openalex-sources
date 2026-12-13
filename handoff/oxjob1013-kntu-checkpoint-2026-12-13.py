"""oxjob #1013, 13 Dec 2026 (off-desk wake 1013-1213-1240): dspace.kntu.kr.ua. Move its harvest checkpoint 2024-02-28 -> 2024-02-29.

Why: the harvester asks for records from one day BEFORE the checkpoint. The 12 Dec fix set the checkpoint to 2024-02-28,
so the 13 Dec walk asked from=2024-02-27 (error token oai_dc/2024-02-27T00:00:00Z/2026-12-13T00:00:00Z//20800). That list
has 20,912 records, and its page at offset 20,800 holds oai:dspace.kntu.kr.ua:123456789/2041 (datestamp 2024-02-27), which
their server can't render: 500, every time (13 Dec 18:47 UTC: offset 20,700 -> 200, 20,800 -> 500, 20,900 -> 200). The walk
fails, so the checkpoint never moves, and the endpoint misses new records daily (2 of the 25 unheld ids are dated Dec 2026).
With 2024-02-29 the walk asks from=2024-02-28: 9,947 records, all 100 ListRecords pages answer 200 (13 Dec 18:50 UTC, max
1.1 s), and 25 of those ids are not yet held. After it finishes, the daily run moves the checkpoint on by itself.
Dry run by default; --execute commits. Guard: id + source + host + status active + checkpoint still on 2024-02-28.
Run on desk from the openalex-sources checkout, outside ~04:00-07:40 CT:
    cp <this file> handoff/oxjob1013-kntu-checkpoint-2026-12-13.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1013-kntu-checkpoint-2026-12-13.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1013-kntu-checkpoint-2026-12-13.py --execute
Revert (before the daily run): UPDATE oai_pmh_endpoint SET most_recent_date_harvested = '2024-02-28' WHERE id = '03d275bd3ff03d48da7'.
"""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EID, SID, HOST, OLD, NEW = "03d275bd3ff03d48da7", 4406922243, "dspace.kntu.kr.ua", "2024-02-28", "2024-02-29"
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
        cur = before["most_recent_date_harvested"]
        if (str(row["source_id"]) != str(SID) or HOST not in (row["pmh_url"] or "") or row["status"] != "active"
                or cur is None or cur[:10] != OLD):
            R["skipped"].append({"endpoint_id": EID, "before": before})
            print(f"SKIP {EID}: guard failed (checkpoint {cur}; expected {OLD}), {before}")
        else:
            n = c.execute(text("UPDATE oai_pmh_endpoint SET most_recent_date_harvested = :new "
                               "WHERE id = :id AND source_id = :sid AND most_recent_date_harvested::date = :old"),
                          {"new": NEW, "old": OLD, "id": EID, "sid": SID}).rowcount
            assert n == 1
            R["set"].append({"endpoint_id": EID, "source_id": SID, "host": HOST, "before": before, "after": NEW,
                             "revert": f"UPDATE oai_pmh_endpoint SET most_recent_date_harvested = '{OLD}' WHERE id = '{EID}'"})
            print(f"SET {EID} ({HOST}): most_recent_date_harvested {cur} -> {NEW}")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT")
print(json.dumps(R, default=str, ensure_ascii=False))
