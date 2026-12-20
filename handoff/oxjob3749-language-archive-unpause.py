"""oxjob #3749: let the scheduled harvest take The Language Archive's endpoint (ready_to_run true), once the fold is done.

The endpoint registers paused (oxjob3749-language-archive-2026-12-19.py): its first harvest runs by hand into the held
folder, and a harvest before the fold's second night is published and checked would add records the fold did not plan.
This script refuses unless that night is verified as published (la_fold.py verify-b for the named night B run: the
live endpoint's locations are exactly night A's ledger, the losers gone, the denied copies gone, production holding the
run's rows, no fold write still in flight), and the harvester's Heroku release rewrites the archive's records with the
approved rewrite and no longer holds the endpoint; then it sets ready_to_run = true on that one row.

Review v8: it holds the fold's lock (FOLD/LOCK) from re-reading verify-b's proof to the commit, and revert-b withdraws
that proof under the same lock, so a rollback and this unpause cannot both proceed; the harvester's commit is the
CURRENT Heroku release's slug (a rollback release is not a "Deploy"). On commit it writes FOLD/unpaused.json, and
la_fold.py's reverts then refuse until the endpoint is paused again with --pause-again (which writes
FOLD/repaused.json): the fold's rollback covers only the held first harvest.

Run on desk from an openalex-sources checkout or worktree (lanes_registry login, rows only):
    run-registry handoff/oxjob3749-language-archive-unpause.py --night-b STAMP
    run-registry handoff/oxjob3749-language-archive-unpause.py --night-b STAMP --execute
Revert (and before any fold rollback): the same with --pause-again [--execute] (ready_to_run = false).
Review v12: it also refuses without FOLD/acceptance_<night B>.json, the acceptance tests' receipt (every test passed;
Test 4 (b)'s sure copies at most 5 in 100 in the random 600 and in the mint stratum, the judged rows on disk).
Review v13: Test 4 (b) is recounted from the judged rows (JSONL: stratum, native_id, sure_copy), whose sha256 the
receipt names: exactly 600 random and 100 mint cards, each record once, the counts equal to the receipt's.
Review v9: --execute writes FOLD/unpause_intent.json (synced to disk) before its transaction, so a run that dies between
the commit and unpaused.json still leaves la_fold.py treating the endpoint as unpaused; --pause-again holds FOLD/LOCK;
--status prints the endpoint's ready_to_run and changes nothing (la_fold.py reads it before a rollback after unpause).
"""
import fcntl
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


APPROVED_REWRITE = "language-archive-dc-17"
args = sys.argv[1:]


def durable(path, obj):
    with open(path + ".tmp", "w") as f:
        json.dump(obj, f, indent=1, default=str)
        f.flush()
        os.fsync(f.fileno())
    os.replace(path + ".tmp", path)
    d = os.open(os.path.dirname(path), os.O_RDONLY)
    os.fsync(d)
    os.close(d)


if "--status" in args:
    with engine.connect() as c:
        row = c.execute(text("SELECT ready_to_run FROM oai_pmh_endpoint WHERE id = :id"), {"id": ENDPOINT}).one_or_none()
    print("STATUS " + json.dumps({"endpoint": ENDPOINT, "registered": row is not None,
                                  "ready_to_run": None if row is None else row[0]}))  # review v12: as stored, NULL too
    sys.exit(0)

if "--pause-again" in args:
    lockf = open(os.path.join(FOLD, "LOCK"), "w")
    try:
        fcntl.flock(lockf, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit("refused: a la_fold.py step is running (FOLD/LOCK)")
    with engine.begin() as c:
        n = c.execute(text("UPDATE oai_pmh_endpoint SET ready_to_run = false WHERE id = :id"), {"id": ENDPOINT}).rowcount
        row = c.execute(text("SELECT ready_to_run FROM oai_pmh_endpoint WHERE id = :id"), {"id": ENDPOINT}).one()
        if n != 1 or row[0] is not False:
            sys.exit(f"STOP: the endpoint did not pause ({n} rows, ready_to_run {row[0]})")
        if not EXECUTE:
            print("DRY RUN - rolled back (pause again)")
            sys.exit(0)
    durable(os.path.join(FOLD, "repaused.json"), {**R, "paused_again": True})
    print(f"PAUSED {ENDPOINT} again; {FOLD}/repaused.json written (a harvest already running finishes its pass: "
          f"la_fold.py's rollbacks wait until no file in the feed is newer than this pause)")
    sys.exit(0)

# 1. night B verified as published, by la_fold.py verify-b (review v7: a named production run, read again now)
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
lockf = open(os.path.join(FOLD, "LOCK"), "w")  # held to the end: no fold step (a revert-b) runs from here to the commit
try:
    fcntl.flock(lockf, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    sys.exit("refused: a la_fold.py step is running (FOLD/LOCK)")
if not os.path.exists(okf):  # revert-b withdraws it (under the lock) before its first write
    sys.exit(f"refused: {okf} was withdrawn since verify-b ran (a revert-b?)")
# review v10: no revert of this night B or of its night A may have begun (rehearsals' markers carry other stamps)
heads = [ln.split("night A run ", 1)[1].split()[0] for ln in open(os.path.join(FOLD, f"nightb_{bst}.state"))
         if "night A run " in ln]
begun = [f for f in (f"revert_b_{bst}.started", f"revert_b_{bst}.done") + tuple(
    f"revert_a_{x}.{y}" for x in heads[:1] for y in ("started", "done")) if os.path.exists(os.path.join(FOLD, f))]
if not heads or begun:
    sys.exit(f"refused: a fold revert has begun ({begun[:3]}); the endpoint stays paused")
ok = json.load(open(okf))
age = (datetime.now(timezone.utc) - datetime.fromisoformat(ok["at"])).total_seconds()
if ok.get("target") != "prod" or any(int(x) for x in ok["checks"].values()) or age > 3600:
    sys.exit(f"refused: {okf} is not a fresh, clean production check ({ok}, {age:.0f} s old)")
R["night_b"] = ok
# review v12: the acceptance tests passed (ACCEPTANCE.md Tests 1-5 and 7's redirect part; Test 4 (b) sure copies at most
# 5 in 100 in each judged stratum, never pooled); the session that ran them writes FOLD/acceptance_<night B>.json
acc_f = os.path.join(FOLD, f"acceptance_{bst}.json")
try:
    acc = json.load(open(acc_f))
except (OSError, ValueError):
    sys.exit(f"refused: no acceptance receipt {acc_f}; the endpoint stays paused until the tests pass")
need = {"1", "2", "3", "4a", "4b", "5", "7"}
if acc.get("night_b") != bst or not need <= set(acc.get("passed") or []):
    sys.exit(f"refused: {acc_f} does not show every acceptance test passed for {bst} "
             f"(missing {sorted(need - set(acc.get('passed') or []))}); the endpoint stays paused")
# review v13: Test 4 (b) is recounted here from the judged rows themselves (one JSON object a line: stratum "random" or
# "mint", native_id, sure_copy true or false), which must be a regular file whose sha256 the receipt names: exactly
# 600 random and 100 mint cards, each record once, and in each stratum at most 5 in 100 sure copies, matching the receipt
SIZES = {"random": 600, "mint": 100}
jr = str(acc.get("judged_rows") or "")
if not os.path.isfile(jr) or os.path.islink(jr):
    sys.exit(f"refused: the judged rows {jr!r} are not a regular file; the endpoint stays paused")
import hashlib
if hashlib.sha256(open(jr, "rb").read()).hexdigest() != acc.get("judged_rows_sha256"):
    sys.exit(f"refused: {jr} is not the file the receipt judged (sha256 differs); the endpoint stays paused")
seen, sure, label = {k: set() for k in SIZES}, {k: 0 for k in SIZES}, {}
for i, line in enumerate(open(jr), 1):
    if not line.strip():
        continue
    try:
        row = json.loads(line)
    except ValueError:
        sys.exit(f"refused: {jr} line {i} is not JSON; the endpoint stays paused")
    k, nid, sc = row.get("stratum"), row.get("native_id"), row.get("sure_copy")
    if k not in SIZES or not isinstance(nid, str) or not nid or not isinstance(sc, bool) or nid in seen[k]:
        sys.exit(f"refused: {jr} line {i} is not one judged card (stratum, native_id once, sure_copy true or false)")
    seen[k].add(nid)
    sure[k] += sc
    if label.setdefault(nid, sc) is not sc:  # review v15: a record in both strata carries one verdict
        sys.exit(f"refused: {nid} is judged both a sure copy and not; the endpoint stays paused")
# review v14: the cards judged are exactly the sample la_fold.py drew from this launch's night A before judging
# (FOLD/sample_<night A>.json, its sha256 named in the receipt), stratum by stratum
st_f = os.path.join(FOLD, f"nightb_{bst}.state")
m = re.search(r"night A run (\S+)", open(st_f).read()) if os.path.exists(st_f) else None
smp_f = os.path.join(FOLD, f"sample_{m.group(1)}.json") if m else ""
if not m or acc.get("night_a") != m.group(1) or not os.path.isfile(smp_f):
    sys.exit(f"refused: the receipt's night A ({acc.get('night_a')}) is not night B {bst}'s, or its sample is missing")
smp_b = open(smp_f, "rb").read()
smp = json.loads(smp_b)
if hashlib.sha256(smp_b).hexdigest() != acc.get("sample_sha256") or smp.get("night_a") != m.group(1):
    sys.exit(f"refused: {smp_f} is not the sample the receipt judged (sha256 differs); the endpoint stays paused")
off = [k for k in SIZES if seen[k] != set(smp.get(k) or [])]

if off:
    sys.exit(f"refused: the judged cards are not the sample in {off}; the endpoint stays paused")
dups = acc.get("sure_copies") or {}
bad = [k for k in SIZES if len(seen[k]) != SIZES[k] or 100 * sure[k] > 5 * SIZES[k]
       or dups.get(k) != [sure[k], SIZES[k]]]
if bad:
    sys.exit(f"refused: Test 4 (b) recounted from {jr}: " + ", ".join(
        f"{k} {sure[k]} sure of {len(seen[k])} cards (must be {SIZES[k]} cards, at most {SIZES[k] // 20} sure; receipt says "
        f"{dups.get(k)})" for k in bad) + "; the endpoint stays paused")
R["acceptance"] = acc

# 2. the harvester's CURRENT release (its slug's commit) rewrites with the approved rewrite and no longer holds the endpoint
def current_commit(app):
    import urllib.request
    rels = json.loads(subprocess.run(["heroku", "releases", "-a", app, "-n", "20", "--json"],
                                     capture_output=True, text=True, check=True).stdout)
    cur = [r for r in rels if r.get("current")]
    if len(cur) != 1 or cur[0].get("status") != "succeeded" or not (cur[0].get("slug") or {}).get("id"):
        sys.exit(f"refused: no single current, succeeded release with a slug for {app}")
    tok = subprocess.run(["heroku", "auth:token"], capture_output=True, text=True, check=True).stdout.strip()
    req = urllib.request.Request(f"https://api.heroku.com/apps/{app}/slugs/{cur[0]['slug']['id']}", headers={
        "Authorization": "Bearer " + tok, "Accept": "application/vnd.heroku+json; version=3"})
    commit = (json.load(urllib.request.urlopen(req, timeout=30)).get("commit") or "")
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        sys.exit(f"refused: the current {app} release's slug names no commit")
    return commit


sha = current_commit("openalex-ingest")
ingest = os.path.expanduser("~/ox/openalex-ingest")
subprocess.run(["git", "-C", ingest, "fetch", "-q", "origin", "main"], check=True)
src = subprocess.run(["git", "-C", ingest, "show", f"{sha}:repositories.py"], capture_output=True, text=True,
                     check=True).stdout
la = subprocess.run(["git", "-C", ingest, "show", f"{sha}:language_archive.py"], capture_output=True, text=True).stdout
held = re.search(r"^HELD_ENDPOINTS = (.*)$", src, re.M)
if "language_archive.normalise(record_elem)" not in src or f'VERSION = "{APPROVED_REWRITE}"' not in la:
    sys.exit(f"refused: deploy {sha} does not rewrite the archive's CMD records with {APPROVED_REWRITE}")
if not held or held.group(1).split("#")[0].strip() != "set()":
    # review v8: the line must read exactly `HELD_ENDPOINTS = set()` (a set spread over lines would pass a looser test)
    sys.exit(f"refused: deploy {sha} still holds an endpoint ({held.group(0) if held else 'no HELD_ENDPOINTS'})")
R["ingest_release"] = sha

if EXECUTE:  # review v9: before the transaction, so no commit can go unrecorded
    durable(os.path.join(FOLD, "unpause_intent.json"), R)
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
    durable(os.path.join(FOLD, "unpaused.json"), R)  # la_fold.py's reverts read it (and the intent)
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT")
print(json.dumps(R, default=str, ensure_ascii=False))
