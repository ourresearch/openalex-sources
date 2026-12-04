"""USENIX Security Symposium gets a feed endpoint for its own proceedings pages (oxjob #2674, step U1; ZD 4750).

Why: USENIX mints no DOIs and registers nothing with Crossref/DataCite, so after the MAG freeze no ingest lane reaches
its papers: S4306421123 (USENIX Security Symposium, a conference source) holds 865 works on 4 Dec 2026, the newest
from 2021. usenix.org lists every accepted paper on each year's technical-sessions page, and each presentation page
carries Highwire citation_* tags and a free PDF ("USENIX is committed to Open Access to the research presented at our
events. Papers and proceedings are freely available to everyone once the event begins."). The oxjob's
work/build_usenix_feed.py turns those pages into oai_dc records in the harvester's own file format, written to
s3://openalex-ingest/repositories/<this endpoint>/, where walden's Repo ingest reads every endpoint's files (the route
#2097 built for TMLR and #2100/#1496 used for ICLR, NeurIPS, PMLR, CEUR and CVF). This row binds the records to
S4306421123. They state conferenceObject + publishedVersion (USENIX is the publisher; these are the proceedings' own
copies), so is_journal_host is TRUE, as for ICLR's and NeurIPS's own sites (#2100).

What it does, in ONE transaction (dry run by default, rolled back):
  1. Guards: S4306421123 exists, unmerged, named 'USENIX Security Symposium', type conference; no endpoint is bound
     to it yet; no endpoint names usenix.org; the endpoint id is unused (and not in endpoint_deletion_audit).
  2. INSERT oai_pmh_endpoint lnawi0afpj4siqsb4ob6: pmh_url https://www.usenix.org/ (the site the records come from;
     NOT an OAI-PMH server), pmh_set usenixsecurity, ready_to_run false (the harvester never calls it: the builder
     writes the files), in_walden true, status active, is_journal_host true, green_scrape false (records carry the PDF).
  3. homepage_url https://www.usenix.org/conferences/byname/108 (USENIX's "USENIX Security Symposia" page) on
     S4306421123 when it is NULL.

Run on desk from the openalex-sources checkout (copy this file to handoff/ first):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob2674-usenix-feed-endpoint-2026-12-04.py
    ... the same with --execute
The receipt prints after RECEIPT and, with --execute, is written next to this file.

Revert: ... --revert [--execute]
  = DELETE FROM oai_pmh_endpoint WHERE id = 'lnawi0afpj4siqsb4ob6' AND source_id = 4306421123;
    UPDATE sources SET homepage_url = NULL WHERE id = 4306421123 AND homepage_url = '<HOMEPAGE>' (only if this script
    set it). Records already ingested stay until their native ids (oai:usenix.org:usenixsecurityNN/<slug>) are
    stub-deleted through openalex.repo.repo_works_backfill (#881 delete path).
Live after the next sources snapshot + End 2 End (the night after the write).
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402

EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
JOB = 2674
SOURCE = 4306421123
SOURCE_NAME = "usenix security symposium"
ENDPOINT = "lnawi0afpj4siqsb4ob6"
PMH_URL = "https://www.usenix.org/"
PMH_SET = "usenixsecurity"
HOMEPAGE = "https://www.usenix.org/conferences/byname/108"
NOTE = ("No OAI-PMH server: this is USENIX's own site (USENIX Security Symposium program and presentation pages). "
        "Records are written to S3 by oxjob #2674's work/build_usenix_feed.py; ready_to_run stays false so the "
        "harvester never calls it. Publisher's own copies: journal host.")
RECEIPT_PATH = os.path.join(HERE, "oxjob2674-usenix-feed-endpoint-2026-12-04-receipt.json")

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "mode": "revert" if REVERT else "apply", "job": JOB, "before": {}, "actions": [], "after": {}, "revert": []}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def jsonable(row):
    return {k: (None if v is None else v if isinstance(v, (list, dict, bool, int)) else str(v))
            for k, v in dict(row).items()}


def rows(conn, sql, **kw):
    return [jsonable(r) for r in conn.execute(text(sql), kw).mappings()]


def apply(conn):
    src = rows(conn, "SELECT id, display_name, type, homepage_url, is_oa FROM sources WHERE id = :id", id=SOURCE)
    assert len(src) == 1, f"S{SOURCE} not found"
    s = src[0]
    receipt["before"]["source"] = s
    assert (s["display_name"] or "").strip().lower() == SOURCE_NAME, s["display_name"]
    assert s["type"] == "conference", s["type"]
    assert not rows(conn, "SELECT winner_id FROM source_merge WHERE loser_id = :id", id=SOURCE), "S4306421123 merged"

    on_source = rows(conn, "SELECT id, pmh_url, pmh_set, status FROM oai_pmh_endpoint WHERE source_id = :id", id=SOURCE)
    receipt["before"]["endpoints_on_source"] = on_source
    assert not on_source, f"S{SOURCE} already has endpoint(s): {on_source}; look first"
    on_host = rows(conn, "SELECT id, pmh_url, pmh_set, source_id, status FROM oai_pmh_endpoint "
                         "WHERE pmh_url ILIKE '%usenix.org%'")
    receipt["before"]["endpoints_on_host"] = on_host
    assert not on_host, f"an endpoint already names usenix.org: {on_host}; look first"
    assert not rows(conn, "SELECT id FROM oai_pmh_endpoint WHERE id = :e", e=ENDPOINT), "endpoint id taken"
    assert not rows(conn, "SELECT endpoint_id FROM endpoint_deletion_audit WHERE endpoint_id = :e", e=ENDPOINT)

    conn.execute(text(
        "INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
        "source_id, is_journal_host, green_scrape, harvest_identify_response, rand) "
        "VALUES (:id, :u, :set, 'oai_dc', false, true, 'active', :sid, true, false, :note, random())"),
        {"id": ENDPOINT, "u": PMH_URL, "set": PMH_SET, "sid": SOURCE, "note": NOTE})
    log(f"REGISTERED endpoint {ENDPOINT} {PMH_URL} set {PMH_SET} -> S{SOURCE} is_journal_host true, "
        f"ready_to_run false (files, not harvest)")
    receipt["revert"].append(f"DELETE FROM oai_pmh_endpoint WHERE id = '{ENDPOINT}' AND source_id = {SOURCE};")

    receipt["homepage_set"] = False
    if s["homepage_url"] is None:
        n = conn.execute(text("UPDATE sources SET homepage_url = :h, updated_date = now() "
                              "WHERE id = :id AND homepage_url IS NULL"), {"h": HOMEPAGE, "id": SOURCE}).rowcount
        assert n == 1, n
        receipt["homepage_set"] = True
        log(f"S{SOURCE} homepage_url NULL -> {HOMEPAGE}")
        receipt["revert"].append(
            f"UPDATE sources SET homepage_url = NULL WHERE id = {SOURCE} AND homepage_url = '{HOMEPAGE}';")

    receipt["after"]["endpoint"] = rows(conn, "SELECT id, pmh_url, pmh_set, source_id, ready_to_run, in_walden, status, "
                                              "is_journal_host, green_scrape FROM oai_pmh_endpoint WHERE id = :e",
                                        e=ENDPOINT)
    receipt["after"]["source"] = rows(conn, "SELECT id, display_name, homepage_url FROM sources WHERE id = :id", id=SOURCE)
    assert len(receipt["after"]["endpoint"]) == 1


def revert(conn):
    r = json.load(open(RECEIPT_PATH))
    assert r.get("mode") == "apply" and r.get("execute"), "receipt is not an executed apply"
    n = conn.execute(text("DELETE FROM oai_pmh_endpoint WHERE id = :e AND source_id = :s"),
                     {"e": ENDPOINT, "s": SOURCE}).rowcount
    assert n == 1, f"guard: expected 1 endpoint row deleted, got {n}"
    log(f"deleted endpoint {ENDPOINT}")
    if r.get("homepage_set"):
        n = conn.execute(text("UPDATE sources SET homepage_url = NULL, updated_date = now() "
                              "WHERE id = :id AND homepage_url = :h"), {"id": SOURCE, "h": HOMEPAGE}).rowcount
        log(f"S{SOURCE} homepage_url -> NULL ({n} row)")


def main():
    try:
        with engine.begin() as conn:
            if REVERT:
                revert(conn)
            else:
                apply(conn)
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
        path = RECEIPT_PATH.replace("-receipt.json", "-revert-receipt.json") if REVERT else RECEIPT_PATH
        json.dump(receipt, open(path, "w"), ensure_ascii=False, indent=1, default=str)
        print("receipt:", path)
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
