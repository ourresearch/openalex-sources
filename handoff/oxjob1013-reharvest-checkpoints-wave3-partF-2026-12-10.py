"""oxjob #1013 (support factory #2254), off-desk problem worker run-7ce4b91e00bb4703, 10 Dec 2026: WAVE3 part F (PLAN step 7d).
Same bug, guards, body and run steps as oxjob1013-reharvest-checkpoints-wave3-2026-12-08.py (parts A-E): clear the harvest
checkpoint so the next daily harvest re-reads the whole feed with the fixed code (openalex-ingest 3791279, 16 Sep 2026).
Dry run by default (rolled back); --execute commits; --part F is required.

Part F = the DSpace 7+ leftovers of the 8 Dec listing that confirm on a long-cap listing from Modal 10 Dec (ListIdentifiers
oai_dc, every resumptionToken, 110 min cap; ids compared on the item key after oai:<host>:) against openalex.repo.repo_items
UNION repo_items_backfill read 10 Dec 12:31 CT; same test as 4 and 8 Dec (>= 3 missing in the first walk, 90%+ in the old
loop's predicted-lost set, share > chance + 0.2). onu and cvut pass it (share 0.995 and 0.999, chance ~0.5).
repozytorium.uw.edu.pl is in for a sibling pre-fix loss with the same remedy: up to offset ~25,000 its missing records are
the bug's (351, 1-2% per 5,000), past it 70-78% of every 5,000 are missing, all dated before the first ingest: the 11 Sep
first walk (24,897 ids) stopped there and the old code's checkpoint moved past the unread rest (14 Sep run +8,557). A NULL
checkpoint re-walk with the fixed code re-reads both. Its host is slow (proxy 502s from Modal); if the re-walk stops short
again, its verify fails: read the registry's last_harvest and the harvest log before anything else.
  part F: 3 endpoints, 23,947 lost records, 163,081 feed records read (uw.edu.pl: 550 of 706 pages), ~161,999 S3 objects
  on those; ~177K with uw.edu.pl's whole feed (completeListSize 70,523)
Rows: #1013 work/class_wave3_partF_2026-12-10.json.

Run on desk from the openalex-sources checkout (lanes_registry login, rows only), outside the daily harvest window
(~04:00-07:40 CT), on a day no other WAVE3 part runs (~177K S3 objects with uw.edu.pl's full 70,523-record feed, under the ~230K a part may write in a day):
    cp <this file> handoff/oxjob1013-reharvest-checkpoints-wave3-partF-2026-12-10.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1013-reharvest-checkpoints-wave3-partF-2026-12-10.py --part F
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1013-reharvest-checkpoints-wave3-partF-2026-12-10.py --part F --execute
Revert (before the daily run): UPDATE oai_pmh_endpoint SET most_recent_date_harvested = '<receipt before>' WHERE id = '<id>'.
After the harvest the re-read records are real records of a registered feed; drop any only through location_denylist.
"""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

PART = sys.argv[sys.argv.index("--part") + 1] if "--part" in sys.argv else None
EXECUTE = "--execute" in sys.argv
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql://", 1), future=True)
R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 1013, "tickets": [],
     "wave": 3, "part": PART,
     "set": [], "skipped": []}

# (endpoint id, source id, host, checkpoint seen 10 Dec 2026 12:30 CT on user.openalex.org/oaipmh-sets/<id>, records the bug lost)
WAVE3 = {
    "F": [
        ("f825014788f0c7d6034", 4377196575, "dspace.onu.edu.ua", "2026-12-10", 2738),  # feed 43777, missing 2751, ~43677 S3 objects
        ("87189bf3082c4c49d5b", 4306400739, "dspace.cvut.cz", "2026-12-10", 2013),  # feed 69413, missing 2023, ~69412 S3 objects
        ("dbq38wticpjscxuomh54", 7407064745, "repozytorium.uw.edu.pl", "2026-12-10", 19196),  # feed 49891, missing 19196, ~48910 S3 objects, listing PARTIAL: 550 of 706 pages read by offset; pre-fix first walk cut off near offset 25,000 (11 Sep, 24,897 ids; 14 Sep +8,557): bug loss in the walked part plus the unread rest, every one dated before the first ingest; lost = all first-walk records missing
    ],
}
if PART not in WAVE3:
    sys.exit(f"--part is required: one of {sorted(WAVE3)} (one part per day)")
RESET = WAVE3[PART]
STATE = ["pmh_url", "source_id", "status", "most_recent_date_harvested", "last_harvest_started", "last_harvest_finished",
         "last_record_count", "last_health_status", "error"]


class DryRun(Exception):
    pass


try:
    with engine.begin() as c:
        for eid, sid, host, seen, missing in RESET:
            row = c.execute(text(f"SELECT {', '.join(STATE)} FROM oai_pmh_endpoint WHERE id = :id"), {"id": eid}).mappings().one()
            before = {k: (None if v is None else str(v)) for k, v in row.items()}
            ok = str(row["source_id"]) == str(sid) and host in (row["pmh_url"] or "") and row["status"] == "active"
            cur = before["most_recent_date_harvested"]
            if not ok or cur is None or cur[:10] < seen:  # daily runs move it forward; NULL or earlier = someone reset it
                why = "guard failed (source, host or status)" if not ok else f"checkpoint {cur} is NULL or before the {seen} seen on 10 Dec"
                R["skipped"].append({"endpoint_id": eid, "why": why, "before": before})
                print(f"SKIP {eid} ({host}): {why}")
                continue
            n = c.execute(text("UPDATE oai_pmh_endpoint SET most_recent_date_harvested = NULL "
                               "WHERE id = :id AND source_id = :sid AND most_recent_date_harvested IS NOT NULL"),
                          {"id": eid, "sid": sid}).rowcount
            assert n == 1, eid
            R["set"].append({"endpoint_id": eid, "source_id": sid, "host": host, "missing": missing, "before": before,
                             "revert": f"UPDATE oai_pmh_endpoint SET most_recent_date_harvested = '{cur}' WHERE id = '{eid}'"})
            print(f"SET {eid} ({host}, S{sid}): most_recent_date_harvested {cur} -> NULL ({missing} records to re-read)")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT")
print(json.dumps(R, default=str, ensure_ascii=False))
