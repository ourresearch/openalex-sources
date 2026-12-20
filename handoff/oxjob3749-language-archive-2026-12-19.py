"""oxjob #3749, 19 Dec 2026: register The Language Archive (archive.mpi.nl, Max Planck Institute for Psycholinguistics)
as its own repository source with its own OAI-PMH feed, harvested in CMD (metadata_prefix cmd): the harvester rewrites
each CMD record into the Dublin Core walden reads (openalex-ingest language_archive.py; the endpoint id is fixed in
repositories.py LANGUAGE_ARCHIVE_ENDPOINTS). ONE transaction, dry run by default (rolled back); --execute commits.

Read live 19 Dec 2026 from desk: https://archive.mpi.nl/oai2 ListRecords cmd walked whole: 137,317 records (each
record's setSpec is its parent collection). API: no source named "Language Archive"; the institute is I4210089003 (ror
00671me87, NL). Its records are in OpenAlex today only as copies from three dead portals (OLAC, NARCIS, Americanae);
oxjob #3749 folds those onto one work per record around this first harvest.

Mint: repository source 'The Language Archive (Max Planck Institute for Psycholinguistics)', institution I4210089003,
homepage https://archive.mpi.nl/, country NL, is_oa FALSE (derived later); endpoint with a FIXED id (refuses if it
exists or is in endpoint_deletion_audit), metadata_prefix cmd, no set, flags copied from the KAR template except
ready_to_run, which starts FALSE: the scheduled harvest leaves the endpoint alone until the fold's night B is written
(the first harvest runs by hand, --endpoint-id, into the held folder); then ready_to_run = true. Checkpoint NULL (a
first harvest).

Run on desk from an openalex-sources checkout or worktree (lanes_registry login, rows only):
    run-registry handoff/oxjob3749-language-archive-2026-12-19.py
    run-registry handoff/oxjob3749-language-archive-2026-12-19.py --execute
Revert, before a harvest: DELETE FROM oai_pmh_endpoint WHERE id = 'vhz35xysfiosw3jk2ihs' AND source_id = <receipt
minted>; DELETE FROM sources WHERE id = <receipt minted>. After a harvest: the fold's recovery order (oxjobs #3749
work/LAUNCH.md: the endpoint paused again, then la_fold.py revert-b and revert-a), never a denylist on the endpoint's
ids: the dead portals' copies of these records carry the same ids, and a denial on one removes both.
"""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EXECUTE = "--execute" in sys.argv
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql://", 1), future=True)

TEMPLATE_ENDPOINT = "ebtzxk3edpxmkhanhokq"   # KAR, S4377196264, active: its flags (green_scrape, in_walden, ready_to_run)
TEMPLATE_SOURCE = 4377196264
NEW_ENDPOINT = "vhz35xysfiosw3jk2ihs"
HOST = "archive.mpi.nl"
URL = "https://archive.mpi.nl/oai2"
SET = None
PREFIX = "cmd"
NAME = "The Language Archive (Max Planck Institute for Psycholinguistics)"
INST = 4210089003
HOME = "https://archive.mpi.nl/"
COUNTRY = "NL"
FEED_RECORDS = 137317

R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 3749, "tickets": [],
     "template": None, "minted": [], "endpoints": [], "skipped": []}


class DryRun(Exception):
    pass


def s(v):
    return None if v is None else str(v)


try:
    with engine.begin() as c:
        t = c.execute(text("SELECT pmh_url, pmh_set, metadata_prefix, green_scrape, is_journal_host, in_walden, "
                           "ready_to_run, status, source_id FROM oai_pmh_endpoint WHERE id = :id"),
                      {"id": TEMPLATE_ENDPOINT}).mappings().one()
        assert str(t["source_id"]) == str(TEMPLATE_SOURCE) and "kar.kent.ac.uk" in (t["pmh_url"] or ""), dict(t)
        assert t["status"] == "active" and not t["is_journal_host"], dict(t)
        assert t["metadata_prefix"] == "oai_dc" and t["pmh_set"] is None and t["ready_to_run"] and t["in_walden"], dict(t)
        R["template"] = {k: s(v) for k, v in t.items()}
        ts = c.execute(text("SELECT type, institution_id, country_code, country FROM sources WHERE id = :id"),
                       {"id": TEMPLATE_SOURCE}).mappings().one()
        assert ts["type"] == "repository", dict(ts)
        country = c.execute(text("SELECT country FROM sources WHERE country_code = :cc AND country IS NOT NULL LIMIT 1"),
                            {"cc": COUNTRY}).scalar()

        taken = c.execute(text("SELECT id FROM oai_pmh_endpoint WHERE id = :id"), {"id": NEW_ENDPOINT}).fetchall()
        audited = c.execute(text("SELECT endpoint_id FROM endpoint_deletion_audit WHERE endpoint_id = :id"),
                            {"id": NEW_ENDPOINT}).fetchall()
        clash_ep = c.execute(text("SELECT id, source_id, pmh_url FROM oai_pmh_endpoint WHERE lower(pmh_url) LIKE :h"),
                             {"h": f"%{HOST}%"}).fetchall()
        clash_src = c.execute(text("SELECT id, display_name FROM sources WHERE lower(display_name) = lower(:n) "
                                   "OR lower(homepage_url) LIKE :h"), {"n": NAME, "h": f"%{HOST}%"}).fetchall()
        if taken or audited or clash_ep or clash_src:
            R["skipped"].append({"ticket": None, "endpoint_id_taken": bool(taken), "audited": bool(audited),
                                 "endpoints": [list(map(str, r)) for r in clash_ep],
                                 "sources": [list(map(str, r)) for r in clash_src]})
            print(f"SKIPPED {HOST}: already there (id taken {bool(taken)}, audited {bool(audited)}, "
                  f"endpoints {clash_ep}, sources {clash_src})")
        else:
            sid = c.execute(text("INSERT INTO sources (display_name, type, institution_id, homepage_url, country_code, "
                                 "country, is_oa) VALUES (:n, 'repository', :i, :h, :cc, :country, FALSE) RETURNING id"),
                            {"n": NAME, "i": INST, "h": HOME, "cc": COUNTRY, "country": country}).scalar()
            R["minted"].append({"source_id": sid, "name": NAME, "institution_id": INST, "host": HOST,
                                "repositoryName": "The Language Archive", "feed_records": FEED_RECORDS})
            print(f"MINTED {sid} {NAME!r} (repository, I{INST}, {COUNTRY})")
            c.execute(text("INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, "
                           "status, source_id, is_journal_host, green_scrape, most_recent_date_harvested, rand) "
                           "VALUES (:id, :u, :set, :mp, :rr, :iw, 'active', :sid, false, :gs, NULL, random())"),
                      {"id": NEW_ENDPOINT, "u": URL, "set": SET, "mp": PREFIX, "rr": False,
                       "iw": t["in_walden"], "sid": sid, "gs": t["green_scrape"]})
            back = c.execute(text("SELECT pmh_url, pmh_set, metadata_prefix, most_recent_date_harvested, status, source_id, ready_to_run "
                                  "FROM oai_pmh_endpoint WHERE id = :id"), {"id": NEW_ENDPOINT}).mappings().one()
            assert (back["pmh_url"] == URL and back["pmh_set"] is None and back["metadata_prefix"] == PREFIX and back["most_recent_date_harvested"] is None
                    and back["ready_to_run"] is False
                    and back["status"] == "active" and str(back["source_id"]) == str(sid)), dict(back)
            R["endpoints"].append({"endpoint_id": NEW_ENDPOINT, "pmh_url": URL, "pmh_set": SET, "source_id": sid,
                                   "checkpoint": None, "feed_records": FEED_RECORDS,
                                   "revert": f"DELETE FROM oai_pmh_endpoint WHERE id = '{NEW_ENDPOINT}' AND source_id = {sid}; "
                                             f"DELETE FROM sources WHERE id = {sid};"})
            print(f"REGISTERED endpoint {NEW_ENDPOINT} {URL} [{SET}] -> {sid}, checkpoint NULL (first harvest, "
                  f"{FEED_RECORDS} records)")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
    # review v18 (GPT): the minted source id, for the unpause to require exactly (written only after the commit)
    fold = os.path.expanduser("~/ox/oxdata/language-archive-sessions-as-components/fold")
    if R["endpoints"]:
        os.makedirs(fold, exist_ok=True)  # review v19 (Gemini): the fold folder may not exist yet on Day 1
        tmp = os.path.join(fold, "registration.json.tmp")
        with open(tmp, "w") as f:
            json.dump(R, f, default=str, ensure_ascii=False, indent=1)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, os.path.join(fold, "registration.json"))
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT")
print(json.dumps(R, default=str, ensure_ascii=False))
