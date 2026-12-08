"""oxjob #1013 (support factory #2254), off-desk problem worker run-ed1e2b5123aa4b77, 8 Dec 2026: WAVE3 (PLAN step 7).
Clear the harvest checkpoint of endpoints that lost records to the old out-of-order batching bug, so the next daily
harvest re-reads the whole feed with the fixed code. ONE transaction per part, dry run by default (rolled back);
--execute commits. --part A|B|... is required: one part per day.

Same bug, fix and method as WAVE1/WAVE2 (oxjob1013-reharvest-checkpoints-2026-12-04.py, ran 4 and 5 Dec, verified in
repo_items and on the API 5-7 Dec): openalex-ingest call_pmh_endpoint() before 3791279 (16 Sep 2026) dropped every
pending date batch on a backward datestamp step; the checkpoint moved past the lost records and their datestamps never
change, so only a NULL checkpoint (next daily run = first harvest, no 'from') re-reads them.

WAVE3 = the 4 Dec class audit's candidates with 20,001+ feed records (page-1 completeListSize vs held, gap >= 3, backward
steps on page 1), listed in full 8 Dec (ListIdentifiers, every resumptionToken, 55 min cap per feed) and compared with
openalex.repo.repo_items UNION repo_items_backfill; kept only where at least 3 records of the first walk are missing
and 90%+ of them sit in the set a replay of the old loop over the live order drops (share > chance + 0.2).
27 endpoints, 34,334 records the bug lost, 1,111,339 feed records to re-walk, ~958,590 S3 objects
(one per datestamp change in feed order; big DSpace feeds change datestamp on nearly every record), split so no part
writes more than about WAVE2 did in one day:
  part A: 6 endpoints, 9,968 lost records, 235,533 feed records, ~221,259 S3 objects
  part B: 9 endpoints, 9,732 lost records, 250,786 feed records, ~224,737 S3 objects
  part C: 3 endpoints, 5,499 lost records, 240,243 feed records, ~229,017 S3 objects
  part D: 4 endpoints, 4,765 lost records, 87,684 feed records, ~64,287 S3 objects
  part E: 5 endpoints, 4,370 lost records, 297,093 feed records, ~219,290 S3 objects
Rows: #1013 work/class_wave3_2026-12-08.json (and .parts.json next to this script).

Guards per endpoint: id + source_id + host in pmh_url + status 'active' + checkpoint not NULL and not before the value
seen on 8 Dec (daily runs move it forward; NULL or earlier means someone already reset it: SKIP and read why).
Receipt keeps every 'before' row.

Run on desk from the openalex-sources checkout (lanes_registry login, rows only), outside the daily harvest window
(~04:00-07:40 CT), one part per day, the next part only after the previous part's endpoints finished a harvest:
    cp <this file> handoff/oxjob1013-reharvest-checkpoints-wave3-2026-12-08.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1013-reharvest-checkpoints-wave3-2026-12-08.py --part A
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1013-reharvest-checkpoints-wave3-2026-12-08.py --part A --execute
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

# (endpoint id, source id, host, checkpoint seen 8 Dec 2026 14:15 CT on user.openalex.org/oaipmh-sets/<id>, records the bug lost)
WAVE3 = {
    "A": [
        ("3d6e590b02dfdc561fb", 4306400396, "ekmair.ukma.edu.ua", "2026-12-08", 4241),  # feed 39567, missing 4245, ~39523 S3 objects
        ("7cfa305e2119376f548", 4306400902, "ruor.uottawa.ca", "2026-12-08", 1922),  # feed 37257, missing 1931, ~34533 S3 objects
        ("6bxmu4ae8edbfvrti9hl", 7407055448, "rune.une.edu.au", "2026-12-08", 1852),  # feed 40496, missing 1891, ~40061 S3 objects
        ("ytw6cdmjbpxgvrucrsop", 7407055410, "ciencia.lasalle.edu.co", "2026-12-08", 976),  # feed 35541, missing 1013, ~32983 S3 objects
        ("8xa6cqgklv7kehzfalwy", 7407055377, "pure.kb.dk", "2026-12-08", 741),  # feed 42063, missing 746, ~35051 S3 objects
        ("1a942ddcfb1328e3627", 4377196270, "openknowledge.worldbank.org", "2026-12-08", 236),  # feed 40609, missing 244, ~39108 S3 objects
    ],
    "B": [
        ("hhbyjq2errmybhuhzetb", 7407055414, "repository.icesi.edu.co", "2026-11-09", 2802),  # feed 21668, missing 2807, ~19241 S3 objects
        ("566d089ad6b3cc1164d", 4306400275, "dspace.onua.edu.ua", "2026-12-08", 2613),  # feed 31037, missing 2646, ~29378 S3 objects
        ("bmrpw94jxjfxfuscvfc9", 7407055200, "ebuah.uah.es", "2026-12-06", 1105),  # feed 29725, missing 1125, ~25374 S3 objects
        ("5e3624fb5f3a911da3b", 4306400506, "rodin.uca.es", "2026-12-06", 849),  # feed 26813, missing 901, ~26795 S3 objects
        ("44fc014e7e2f58ce47b", 4406922607, "dspace.univ-tlemcen.dz", "2026-11-09", 798),  # feed 23432, missing 807, ~23360 S3 objects
        ("jqyjxblbnczracxzyyyb", 4306400430, "uwindsor.scholaris.ca", "2026-12-08", 786),  # feed 24316, missing 786, ~21424 S3 objects
        ("ru2ytutzhsvkygvwxydb", 7407063280, "repository.nie.edu.sg", "2026-12-06", 418),  # feed 23463, missing 435, ~21057 S3 objects
        ("6434cdf4054d6149e5f", 4377196357, "ir.canterbury.ac.nz", "2026-12-08", 353),  # feed 27263, missing 367, ~26426 S3 objects
        ("cfwsybg6gsrbujdp59m8", 7407055449, "noesis.uis.edu.co", "2026-12-08", 8),  # feed 43069, missing 75, ~31682 S3 objects
    ],
    "C": [
        ("7xztnyxjckrm9psuhf9n", 4306402521, "conservancy.umn.edu", "2026-12-08", 3971),  # feed 147667, missing 3975, ~136489 S3 objects
        ("26e7c3329bf6daa5d69", 4306400014, "qspace.qu.edu.qa", "2026-12-08", 1522),  # feed 68995, missing 1736, ~68947 S3 objects
        ("77e9b36b23aabf3b857", 4377196618, "edoc.ub.uni-muenchen.de", "2026-12-08", 6),  # feed 23581, missing 42, ~23581 S3 objects
    ],
    "D": [
        ("btwoq3ae5b6mtiaplqe2", 7407055352, "push-zb.helmholtz-munich.de", "2026-11-09", 3380),  # feed 20200, missing 3539, ~16926 S3 objects
        ("03d275bd3ff03d48da7", 4406922243, "dspace.kntu.kr.ua", "2026-12-06", 867),  # feed 20709, missing 954, ~14199 S3 objects
        ("cc7husce4ncyvrdcdtyz", 4306401778, "dspace.lib.cranfield.ac.uk", "2026-12-08", 490),  # feed 21375, missing 497, ~14556 S3 objects
        ("57bc39ececc376af960", 4377196483, "scholarworks.gvsu.edu", "2026-12-08", 28),  # feed 25400, missing 188, ~18606 S3 objects
    ],
    "E": [
        ("f8m7rmoomvckbjgnmuwt", 7407064432, "dal.scholaris.ca", "2026-12-07", 1567),  # feed 40393, missing 1568, ~40339 S3 objects
        ("7seh2wgyrjfbwrbahfq9", 4377196334, "bibliotecadigital.udea.edu.co", "2026-11-09", 1327),  # feed 49310, missing 1331, ~45180 S3 objects
        ("1a5f2f1f4a7a0f8e8f0", 4306400269, "repository.kpi.kharkov.ua", "2026-12-07", 754),  # feed 104873, missing 3752, ~42061 S3 objects
        ("af2d16b8f910fe6b3df", 4406922838, "dspace.nuft.edu.ua", "2026-12-07", 463),  # feed 52113, missing 1395, ~41515 S3 objects
        ("2628d8c1c3aa81f1d71", 4377196404, "repositorio.cepal.org", "2026-12-08", 259),  # feed 50404, missing 266, ~50195 S3 objects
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
                why = "guard failed (source, host or status)" if not ok else f"checkpoint {cur} is NULL or before the {seen} seen on 8 Dec"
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
