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
Test 4 (b)'s sure copies at most 20 in the random 600 and 47 in the 1,200 new works, the judged rows on disk).
Review v13: Test 4 (b) is recounted from the judged rows (JSONL: stratum, native_id, sure_copy), whose sha256 the
receipt names: exactly 600 random and 1,200 mint cards, each record once, the counts equal to the receipt's.
Review v32: it also refuses unless names_watch.py --check, run now, finds no collection naming a person whom a record
below it marks anonymised (about 5 minutes; it needs a whole walk of the feed begun within 9 days).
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


APPROVED_REWRITE = "language-archive-dc-35"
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
# review v32 (GPT): from here on the archive's changes arrive unread, and the rewrite sees one record at a time. So the
# standing check of the collections (names_watch.py; the watch runs it twice a day) reads the feed as it is now, with the
# deployed rewrite, and (review v33, GPT) the titles and abstracts the API shows now: neither may name a person whom a
# record below marks anonymised. A correction only filed is not enough: --clean waits until the API shows it
nw = subprocess.run([os.path.expanduser("~/.venvs/desk/bin/python3"), "-I", os.path.join(os.path.dirname(LA_FOLD), "names_watch.py"),
                     "--clean"], capture_output=True, text=True)
print(nw.stdout[-2000:], nw.stderr[-500:])
read = re.search(r"the API's texts of (\d+) works read; \d+ records name one of them; open 0, waiting 0$", nw.stdout, re.M)
if nw.returncode != 0 or not read or not int(read.group(1)):
    sys.exit("refused: a collection still shows the name of a person its records hide, a correction is not live yet (the "
             "next nightly applies it), or the check did not finish (names_watch.py --read, then --hide); the endpoint "
             "stays paused")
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
# 20 of 600 random records and 47 of 1,200 new works, never pooled); the session that ran them writes FOLD/acceptance_<night B>.json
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
# 600 random and 1,200 mint cards, each record once, and at most 20 and 47 sure copies, matching the receipt
# RULINGS § 3, 17 Dec 2026: 95% confident of at most 5 in 100 (exact binomial: 3.2% and 4.5%)
SIZES, SURE_MAX = {"random": 600, "mint": 1200}, {"random": 20, "mint": 47}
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
bad = [k for k in SIZES if len(seen[k]) != SIZES[k] or sure[k] > SURE_MAX[k]
       or dups.get(k) != [sure[k], SIZES[k]]]
if bad:
    sys.exit(f"refused: Test 4 (b) recounted from {jr}: " + ", ".join(
        f"{k} {sure[k]} sure of {len(seen[k])} cards (must be {SIZES[k]} cards, at most {SURE_MAX[k]} sure; receipt says "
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
# review v17 (GPT): the release routes THIS endpoint to the rewrite, and the rewrite it ships does what was reviewed
eps = re.search(r"^LANGUAGE_ARCHIVE_ENDPOINTS = (.*)$", src, re.M)
if (not eps or eps.group(1).split("#")[0].strip() != '{"' + ENDPOINT + '"}'
        or "rewrite_cmd = self.state.id in LANGUAGE_ARCHIVE_ENDPOINTS" not in src):
    sys.exit(f"refused: deploy {sha} does not route {ENDPOINT} to the archive's rewrite "
             f"({eps.group(0) if eps else 'no LANGUAGE_ARCHIVE_ENDPOINTS'})")


def deployed_rewrite_ok(code):
    """the deployed language_archive.py, run on a made-up record: an anonymised person named nowhere (review v18: not
    even as a Researcher listed again under the same name), the other Researcher credited, the title the reviewed
    rewrite gives"""
    import importlib.util
    import tempfile
    import xml.etree.ElementTree as ET
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "language_archive_deployed.py")
        open(path, "w").write(code)
        spec = importlib.util.spec_from_file_location("language_archive_deployed", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    # a test record: every name in it is invented for the test and belongs to nobody
    rec = ET.fromstring(
        '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:www.mpi.nl:x_9</identifier>'
        '<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata><CMD xmlns="http://www.clarin.eu/cmd/"><Header>'
        '<MdSelfLink>hdl:1839/00-0000-0000-0001-2345-9</MdSelfLink></Header><Components><Session><Name>...</Name>'
        '<Title>Ayla Quillon 岚波的录音</Title><Description>Interview with Ayla Quillon</Description><MDGroup><Actors>'
        '<Actor><Name>Ayla Quillon</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>'
        '<Actor><Name>Remi Bo</Name><FullName>Remi Bo</FullName><Role>Researcher</Role><Anonymized>false</Anonymized>'
        '</Actor><Actor><Name>Quillon, Ayla</Name><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>'
        '<Actor><GivenName>Zoë</GivenName><FamilyName>Ivo</FamilyName><Role>Speaker</Role><Anonymized>true</Anonymized>'
        '</Actor><Contributor><Name>Zoë Ivo</Name><Role>Researcher</Role></Contributor>'
        '<Actor><Name>Rémi Quillon</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>'
        '<Actor><Name>Rémi Quillon</Name><FullName>Dr Rémi Quillon</FullName><Role>Researcher</Role>'
        '<Anonymized>false</Anonymized></Actor>'
        '<Actor><Name>Sofia Quillon</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>'
        '<Actor><FullName>Prof. Sofia Quillon</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>'
        '<Actor><Name>Dr Ivo Bo</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>'  # dc-24: bare names
        '<Actor><FullName>Ivo Bo, PhD</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>'
        '<Actor><Name>Sofia Ivo Ph. D.</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>'  # dc-25: dots
        '<Actor><FullName>Ivo, Sofia, M.A.</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>'
        '<Actor><Name>岚波</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>'  # dc-25: written without spaces
        '<Actor><FullName>Dr 岚波</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>'  # dc-27: one word
        '<Actor><FamilyName>김</FamilyName><GivenName>민</GivenName><Role>Speaker</Role><Anonymized>true</Anonymized>'
        '</Actor><Actor><FullName>김민</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>'  # dc-28
        '<Actor><FullName>Dr 岚 波</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>'  # dc-29: a space
        '<Actor><Name>P03</Name><FullName>Bo Ivanka</FullName><Role>Researcher</Role></Actor>'  # dc-30: a code, no flag
        '<Actor><Name>Mother of Bo</Name><Role>Researcher</Role><Anonymized>Unspecified</Anonymized></Actor>'
        '<Contributor><Name>bo@example.org</Name><Role>Researcher</Role></Contributor>'
        '</Actors></MDGroup></Session></Components></CMD></metadata></record>')
    if not mod.normalise(rec):
        return False
    out = ET.tostring(rec, encoding="unicode")
    dc = "{http://purl.org/dc/elements/1.1/}"
    return ("Ayla" not in out and "Quillon" not in out and "Zoë" not in out and "Rémi" not in out and "Sofia" not in out
            and "Ivo Bo" not in out and "岚波" not in out and "김민" not in out and "岚 波" not in out
            and [e.text for e in rec.iter(dc + "title")] == ["Untitled session"]
            and [e.text for e in rec.iter(dc + "creator")] == ["Remi Bo"]
            # dc-26: a record that hides someone says so, so the nightly never fills a study's byline past it
            and [e.text for e in rec.iter(dc + "relation")] == ["participants: anonymised"]
            # dc-31: the collections named for a participant whom their sessions anonymise get a neutral title, or no
            # description (listed by hash of the record id: 334 titles, 16 descriptions)
            and {f: len(x) for f, x in getattr(mod, "NAMES_SOMEONE_BELOW", {}).items()} == {"title": 334, "description": 16}
            # dc-32 to dc-35: fourteen studies get no byline from their sessions; dc-35: two sessions credit no one
            and len(getattr(mod, "CREDITS_SOMEONE_BELOW", ())) == 14 and len(getattr(mod, "CREDITS_WITHHELD", ())) == 2)


if not deployed_rewrite_ok(la):
    sys.exit(f"refused: deploy {sha}'s language_archive.py does not rewrite a test record as {APPROVED_REWRITE} does")
if not held or held.group(1).split("#")[0].strip() != "set()":
    # review v8: the line must read exactly `HELD_ENDPOINTS = set()` (a set spread over lines would pass a looser test)
    sys.exit(f"refused: deploy {sha} still holds an endpoint ({held.group(0) if held else 'no HELD_ENDPOINTS'})")
R["ingest_release"] = sha

try:
    with engine.begin() as c:
        # review v18 (GPT): the row locked from this read to the commit, and its source the one the registration minted
        row = c.execute(text("SELECT e.ready_to_run, e.in_walden, e.status, e.source_id, e.pmh_url, e.pmh_set, "
                             "e.metadata_prefix, s.display_name, s.type FROM oai_pmh_endpoint e "
                             "LEFT JOIN sources s ON s.id = e.source_id WHERE e.id = :id FOR UPDATE OF e"),
                        {"id": ENDPOINT}).mappings().one_or_none()
        if row is None:
            sys.exit(f"refused: endpoint {ENDPOINT} is not registered")
        # review v17 (GPT): the row is still the one registered on 19 Dec (oxjob3749-language-archive-2026-12-19.py)
        reg = os.path.join(FOLD, "registration.json")
        minted = [e.get("source_id") for e in (json.load(open(reg)).get("endpoints") or [])] if os.path.exists(reg) else []
        if len(minted) != 1 or str(minted[0]) != str(row["source_id"]):
            sys.exit(f"refused: the endpoint's source {row['source_id']} is not the one the registration minted ({minted}, {reg})")
        if (row["pmh_url"] != "https://archive.mpi.nl/oai2" or row["pmh_set"] is not None or row["metadata_prefix"] != "cmd"
                or row["display_name"] != "The Language Archive (Max Planck Institute for Psycholinguistics)"
                or row["type"] != "repository"):
            sys.exit(f"refused: the endpoint's row is not the one registered: {dict(row)}")
        R["before"] = {k: str(v) for k, v in row.items()}
        if row["status"] != "active" or not row["in_walden"]:
            sys.exit(f"refused: the endpoint is not active and in walden: {dict(row)}")
        if row["ready_to_run"]:
            print("already ready_to_run; nothing to do")
        else:
            if EXECUTE:  # review v9: before the write, so no commit can go unrecorded; review v19 (Gemini): only once
                # every check has passed, so a refused run leaves no intent behind (it would start the 6-hour re-pause wait)
                durable(os.path.join(FOLD, "unpause_intent.json"), R)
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
