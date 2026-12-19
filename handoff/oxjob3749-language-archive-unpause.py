"""oxjob #3749: let the scheduled harvest take The Language Archive's endpoint (ready_to_run true), once the fold is done.

The endpoint registers paused (oxjob3749-language-archive-2026-12-19.py): its first harvest runs by hand into the held
folder, and a harvest between the fold's two nights would add records the fold did not plan. This script refuses
unless the fold's second night is written in production (merged_work_ids and the denylist hold its rows) and the
harvester's Heroku release rewrites the archive's records and no longer holds the endpoint; then it sets ready_to_run
= true on that one row.

Run on desk from an openalex-sources checkout or worktree (lanes_registry login, rows only):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3749-language-archive-unpause.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3749-language-archive-unpause.py --execute
Revert: UPDATE oai_pmh_endpoint SET ready_to_run = false WHERE id = 'vhz35xysfiosw3jk2ihs';
"""
import glob
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EXECUTE = "--execute" in sys.argv
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql://", 1), future=True)
ENDPOINT = "vhz35xysfiosw3jk2ihs"
FOLD = os.path.expanduser("~/ox/oxdata/language-archive-sessions-as-components/fold")
R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 3749, "endpoint": ENDPOINT}


class DryRun(Exception):
    pass


# 1. night B written and checked, in production (a rehearsal's state file is no proof)
states = sorted(glob.glob(os.path.join(FOLD, "nightb_*.state")))
done = [p for p in states if any(line.split(" CT ", 1)[-1].startswith("checked ") for line in open(p))]
out = subprocess.run(["dbsql", "--json", "-e", "-- oxjob 3749: is night B in production\n"
                      "SELECT (SELECT COUNT(*) FROM openalex.works.merged_work_ids WHERE source LIKE 'oxjob3749_la_fold_%') AS merges, "
                      "(SELECT COUNT(*) FROM openalex.works.location_denylist WHERE endpoint LIKE 'oxjob3749_la_fold_%' "
                      "AND endpoint NOT LIKE '%_suppress') AS denials"], capture_output=True, text=True, check=True).stdout
prod = json.loads(out.strip().splitlines()[-1])
if not (done and int(prod["merges"]) and int(prod["denials"])):
    sys.exit(f"refused: night B is not written in production (state files checked: {len(done)}; production rows {prod}); "
             f"la_fold.py night-b --run <stamp> --write first")
R["night_b"] = {"state": os.path.basename(done[-1]), **prod}

# 2. the harvester's current release no longer holds the endpoint
rel = json.loads(subprocess.run(["heroku", "releases", "-a", "openalex-ingest", "-n", "1", "--json"],
                                capture_output=True, text=True, check=True).stdout)[0]
m = re.match(r"Deploy ([0-9a-f]{7,40})", rel.get("description", ""))
if not (m and rel.get("status") == "succeeded"):
    sys.exit(f"refused: the current openalex-ingest release is not a deploy ({rel.get('description')})")
ingest = os.path.expanduser("~/ox/openalex-ingest")
subprocess.run(["git", "-C", ingest, "fetch", "-q", "origin", "main"], check=True)
src = subprocess.run(["git", "-C", ingest, "show", f"{m.group(1)}:repositories.py"], capture_output=True, text=True,
                     check=True).stdout
held = re.search(r"^HELD_ENDPOINTS = (.*)$", src, re.M)
if "language_archive.normalise(record_elem)" not in src:
    sys.exit(f"refused: release {m.group(1)} does not rewrite the archive's CMD records (ship the ingest first)")
if not held or ENDPOINT in held.group(1):
    sys.exit(f"refused: release {m.group(1)} still holds the endpoint ({held.group(0) if held else 'no HELD_ENDPOINTS'})")
R["ingest_release"] = m.group(1)

try:
    with engine.begin() as c:
        row = c.execute(text("SELECT ready_to_run, in_walden, status, source_id FROM oai_pmh_endpoint WHERE id = :id"),
                        {"id": ENDPOINT}).mappings().one_or_none()
        if row is None:
            sys.exit(f"refused: endpoint {ENDPOINT} is not registered")
        R["before"] = {k: str(v) for k, v in row.items()}
        if row["status"] != "active" or not row["in_walden"]:
            sys.exit(f"refused: the endpoint is not active and in walden: {dict(row)}")
        if row["ready_to_run"]:
            print("already ready_to_run; nothing to do")
        else:
            n = c.execute(text("UPDATE oai_pmh_endpoint SET ready_to_run = true WHERE id = :id AND ready_to_run = false"),
                          {"id": ENDPOINT}).rowcount
            assert n == 1, n
            print(f"UNPAUSED {ENDPOINT} (source S{row['source_id']})")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT")
print(json.dumps(R, default=str, ensure_ascii=False))
