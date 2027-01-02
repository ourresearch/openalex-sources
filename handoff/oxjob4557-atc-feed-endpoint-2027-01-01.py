"""USENIX ATC feed endpoint (oxjob #4557; ZD 31984): USENIX Annual Technical Conference S4306421113.

Why: USENIX publishes ATC papers with no DOI and runs no OAI-PMH server; S4306421113 has 0 endpoints
(https://user.openalex.org/oaipmh-sets?source_id=S4306421113, 1 Jan 2027) and stops at 2021 (MAG): 865 works, 1988-2021.
So ATC 2022-2025 papers exist only as arXiv preprints, repository copies or author deposits, or not at all: W7254508297
(CRISP, ATC '22, pp. 655-672) reads Zenodo with no pages (ZD 31984). The oxjob's work/build_atc_feed.py turns usenix.org's
program and presentation pages into oai_dc records in the harvester's file format, written to
s3://openalex-ingest/repositories/<endpoint>/ (the route #2674 used for USENIX Security, endpoint lnawi0afpj4siqsb4ob6 on
S4306421123 with the same pmh_url, and #4435 for JMLR). This row binds the records to S4306421113. usenix.org is the
conference's own publisher, so the records state conferenceObject + publishedVersion and is_journal_host is TRUE (as
lnawi0afpj4siqsb4ob6).

What it does, in ONE transaction (dry run by default, rolled back):
  1. Guards: S4306421113 exists unmerged, named "USENIX Annual Technical Conference", type conference; no endpoint on the
     source yet; no endpoint with pmh_url https://www.usenix.org/ and set 'atc'; the endpoint id is unused (and not in
     endpoint_deletion_audit). The USENIX Security endpoint on the same pmh_url is recorded, not refused.
  2. INSERT one oai_pmh_endpoint row: pmh_url https://www.usenix.org/ (the site the records come from; NOT an OAI-PMH
     server; pmh_set 'atc' labels the row), ready_to_run false (the harvester never calls it: the builder writes the
     files), in_walden true, status active, is_journal_host TRUE, green_scrape false (the records carry their PDF).
  3. homepage_url https://www.usenix.org/conferences/byname/131 on the source if it is NULL (as #2674 did for S4306421123).

Run on desk from the openalex-sources checkout (copy this file to handoff/ as .py first):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob4557-atc-feed-endpoint-2027-01-01.py
    ... the same with --execute
If a guard trips on the source name (the registry's display_name may differ from the API's), check the row and fix the
expected name, nothing else.
Revert: ... --revert [--execute] = DELETE FROM oai_pmh_endpoint WHERE id = 'exw9n5mrg32x3lyvrafx' AND pmh_url =
'https://www.usenix.org/' (and homepage_url back to NULL if this script set it). Records already ingested stay until their
native ids (oai:usenix.org:atc...) go into openalex.works.location_denylist.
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
JOB = 4557
PMH_URL = "https://www.usenix.org/"
PMH_SET = "atc"
HOMEPAGE = "https://www.usenix.org/conferences/byname/131"
# series: (endpoint id, source id, expected display_name (lowercased), expected type)
ENDPOINTS = {
    "ATC": ("exw9n5mrg32x3lyvrafx", 4306421113, "usenix annual technical conference", "conference"),
}
NOTE = ("No OAI-PMH server: this is usenix.org ({series} program and presentation pages; USENIX registers no DOIs). "
        "Records are written to S3 by oxjob #4557's work/build_atc_feed.py; ready_to_run stays false so the harvester "
        "never calls it. The conference's own publisher: a journal host.")
RECEIPT_PATH = os.path.join(HERE, "oxjob4557-atc-feed-endpoint-2027-01-01-receipt.json")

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
    on_host = rows(conn, "SELECT id, pmh_url, pmh_set, source_id, status FROM oai_pmh_endpoint "
                         "WHERE pmh_url ILIKE '%usenix.org%'")
    receipt["before"]["endpoints_on_host"] = on_host  # expect lnawi0afpj4siqsb4ob6 (usenixsecurity, #2674) only
    clash = [e for e in on_host if (e.get("pmh_set") or "").lower() == PMH_SET]
    assert not clash, f"an endpoint already names usenix.org set {PMH_SET}: {clash}; look first"
    ids = [e[0] for e in ENDPOINTS.values()]
    assert len(set(ids)) == len(ids)
    taken = rows(conn, "SELECT id FROM oai_pmh_endpoint WHERE id = ANY(:ids)", ids=ids)
    assert not taken, f"endpoint id(s) taken: {taken}"
    assert not rows(conn, "SELECT endpoint_id FROM endpoint_deletion_audit WHERE endpoint_id = ANY(:ids)", ids=ids)
    for series, (ep, sid, name, typ) in ENDPOINTS.items():
        src = rows(conn, "SELECT id, display_name, type, homepage_url, is_oa FROM sources WHERE id = :id", id=sid)
        assert len(src) == 1, f"S{sid} not found"
        s = src[0]
        on_source = rows(conn, "SELECT id, pmh_url, pmh_set, status, is_journal_host FROM oai_pmh_endpoint "
                               "WHERE source_id = :id", id=sid)
        receipt["before"][series] = {"source": s, "endpoints_on_source": on_source}
        assert not on_source, f"S{sid} already has endpoints: {on_source}; look first"
        assert (s["display_name"] or "").strip().lower() == name, (series, s["display_name"])
        assert s["type"] == typ, (series, s["type"])
        assert not rows(conn, "SELECT winner_id FROM source_merge WHERE loser_id = :id", id=sid), (series, "merged")
        conn.execute(text(
            "INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
            "source_id, is_journal_host, green_scrape, harvest_identify_response, rand) "
            "VALUES (:id, :u, :set, 'oai_dc', false, true, 'active', :sid, true, false, :note, random())"),
            {"id": ep, "u": PMH_URL, "set": PMH_SET, "sid": sid, "note": NOTE.format(series=series)})
        log(f"REGISTERED endpoint {ep} {PMH_URL} set {PMH_SET} -> S{sid} ({series}) is_journal_host true, "
            f"ready_to_run false (files, not harvest)")
        if not s["homepage_url"]:
            n = conn.execute(text("UPDATE sources SET homepage_url = :h WHERE id = :id AND homepage_url IS NULL"),
                             {"h": HOMEPAGE, "id": sid}).rowcount
            assert n == 1, f"guard: expected 1 source row for homepage_url, got {n}"
            log(f"homepage_url S{sid} NULL -> {HOMEPAGE}")
            receipt["revert"].append(f"UPDATE sources SET homepage_url = NULL WHERE id = {sid} AND homepage_url = '{HOMEPAGE}';")
    receipt["revert"].append("DELETE FROM oai_pmh_endpoint WHERE id IN (%s) AND pmh_url = '%s';"
                             % (", ".join(f"'{i}'" for i in ids), PMH_URL))
    receipt["after"]["endpoints"] = rows(
        conn, "SELECT id, pmh_url, pmh_set, source_id, ready_to_run, in_walden, status, is_journal_host, green_scrape "
              "FROM oai_pmh_endpoint WHERE id = ANY(:ids) ORDER BY source_id", ids=ids)
    assert len(receipt["after"]["endpoints"]) == len(ids)


def revert(conn):
    r = json.load(open(RECEIPT_PATH))
    assert r.get("mode") == "apply" and r.get("execute"), "receipt is not an executed apply"
    ids = [e[0] for e in ENDPOINTS.values()]
    n = conn.execute(text("DELETE FROM oai_pmh_endpoint WHERE id = ANY(:ids) AND pmh_url = :u"),
                     {"ids": ids, "u": PMH_URL}).rowcount
    assert n == len(ids), f"guard: expected {len(ids)} endpoint rows deleted, got {n}"
    log(f"deleted {n} endpoints")
    if any("homepage_url" in a for a in r.get("actions", [])):
        for series, (ep, sid, name, typ) in ENDPOINTS.items():
            m = conn.execute(text("UPDATE sources SET homepage_url = NULL WHERE id = :id AND homepage_url = :h"),
                             {"id": sid, "h": HOMEPAGE}).rowcount
            log(f"homepage_url S{sid} -> NULL ({m} row)")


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
