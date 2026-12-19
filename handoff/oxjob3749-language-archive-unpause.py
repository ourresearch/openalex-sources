"""oxjob #3749: let the scheduled harvest take The Language Archive's endpoint (ready_to_run true), once the fold is done.

The endpoint registers paused (oxjob3749-language-archive-2026-12-19.py): its first harvest runs by hand into the held
folder, and a harvest before the fold's second night is published and checked would add records the fold did not plan.
This script refuses unless that night is verified as published (la_fold.py verify-b for the named night B run: the
live endpoint's locations are exactly night A's ledger, the losers gone, the denied copies gone, production holding the
run's rows, no fold write still in flight), and the harvester's Heroku release rewrites the archive's records with the
approved rewrite and no longer holds the endpoint; then it sets ready_to_run = true on that one row.

Run on desk from an openalex-sources checkout or worktree (lanes_registry login, rows only):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3749-language-archive-unpause.py --night-b STAMP
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3749-language-archive-unpause.py --night-b STAMP --execute
Revert: UPDATE oai_pmh_endpoint SET ready_to_run = false WHERE id = 'vhz35xysfiosw3jk2ihs';
"""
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


# 1. night B verified as published, by la_fold.py verify-b (review v7: a named production run, read again now)
APPROVED_REWRITE = "language-archive-dc-9"
args = sys.argv[1:]
bst = args[args.index("--night-b") + 1] if "--night-b" in args and args.index("--night-b") + 1 < len(args) else ""
if not re.fullmatch(r"\d{8}_\d{4}", bst):
    sys.exit("refused: name the night B run: --night-b STAMP (as night-b --write printed it)")
LA_FOLD = os.path.expanduser("~/ox/oxjobs/working/language-archive-sessions-as-components/work/la_fold.py")
v = subprocess.run([os.path.expanduser("~/.venvs/desk/bin/python3"), "-I", LA_FOLD, "verify-b", "--run", bst],
                   capture_output=True, text=True)
print(v.stdout[-2000:], v.stderr[-2000:])
okf = os.path.join(FOLD, f"verify_b_{bst}.ok")
if v.returncode or not os.path.exists(okf):
    sys.exit(f"refused: la_fold.py verify-b --run {bst} did not pass")
ok = json.load(open(okf))
age = (datetime.now(timezone.utc) - datetime.fromisoformat(ok["at"])).total_seconds()
if ok.get("target") != "prod" or any(int(x) for x in ok["checks"].values()) or age > 3600:
    sys.exit(f"refused: {okf} is not a fresh, clean production check ({ok}, {age:.0f} s old)")
R["night_b"] = ok

# 2. the harvester's current deploy rewrites with the approved rewrite and no longer holds the endpoint
rels = json.loads(subprocess.run(["heroku", "releases", "-a", "openalex-ingest", "-n", "20", "--json"],
                                 capture_output=True, text=True, check=True).stdout)
deploys = [r for r in rels if r.get("status") == "succeeded" and re.match(r"Deploy [0-9a-f]{7,40}", r.get("description", ""))]
if not deploys:
    sys.exit("refused: no succeeded deploy in the last 20 openalex-ingest releases")
sha = re.match(r"Deploy ([0-9a-f]{7,40})", deploys[0]["description"]).group(1)
ingest = os.path.expanduser("~/ox/openalex-ingest")
subprocess.run(["git", "-C", ingest, "fetch", "-q", "origin", "main"], check=True)
src = subprocess.run(["git", "-C", ingest, "show", f"{sha}:repositories.py"], capture_output=True, text=True,
                     check=True).stdout
la = subprocess.run(["git", "-C", ingest, "show", f"{sha}:language_archive.py"], capture_output=True, text=True).stdout
held = re.search(r"^HELD_ENDPOINTS = (.*)$", src, re.M)
if "language_archive.normalise(record_elem)" not in src or f'VERSION = "{APPROVED_REWRITE}"' not in la:
    sys.exit(f"refused: deploy {sha} does not rewrite the archive's CMD records with {APPROVED_REWRITE}")
if not held or ENDPOINT in held.group(1):
    sys.exit(f"refused: deploy {sha} still holds the endpoint ({held.group(0) if held else 'no HELD_ENDPOINTS'})")
R["ingest_release"] = sha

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
