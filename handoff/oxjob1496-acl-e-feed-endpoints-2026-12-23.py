"""ACL Anthology feed endpoints for GEM and INLG (oxjob #1496 step ACL-e; ZD 30943).

Why: the ACL Anthology publishes several volumes with no registered DOI (GEM 2023 and 2025, INLG 2023 demos, INLG 2025
and 2026: 10.18653/v1/2025.gem-1.33 and 10.18653/v1/2026.inlg-long.17 are unregistered at Crossref), and OpenAlex has no
feed for the Anthology itself, so those papers exist only as arXiv preprints or not at all: GEM S7407106858 has no 2025
works, INLG S4306419715 one 2026 work (an arXiv preprint). ZD 30943's two papers (W4399837631, W7154478672) are
examples. The oxjob's work/acl/build_acl_feed.py turns the Anthology's own XML into oai_dc records in the harvester's
file format, written to s3://openalex-ingest/repositories/<endpoint>/ (the route #2097 built for TMLR and #1496 used for
PMLR, CEUR and CVF). These rows bind the records to the two sources. The Anthology is ACL's own proceedings site, so the
records state conferenceObject + publishedVersion and is_journal_host is TRUE, as for the PMLR endpoints (22 Nov).

What it does, in ONE transaction (dry run by default, rolled back):
  1. Guards: each source exists unmerged with the expected name and type; no endpoint mentions aclanthology.org; the
     endpoint ids are unused (and not in endpoint_deletion_audit). Endpoints already on the sources are recorded.
  2. INSERT two oai_pmh_endpoint rows: pmh_url https://aclanthology.org/ (the site the records come from; NOT an
     OAI-PMH server; pmh_set labels the row), ready_to_run false (the harvester never calls it: the builder writes the
     files), in_walden true, status active, is_journal_host TRUE, green_scrape false (the records carry their PDF).

Run on desk from the openalex-sources checkout (copy this file to handoff/ as .py first):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1496-acl-e-feed-endpoints-2026-12-23.py
    ... the same with --execute
Revert: ... --revert [--execute] = DELETE FROM oai_pmh_endpoint WHERE id IN (the two ids) AND pmh_url =
'https://aclanthology.org/'. Records already ingested stay until their native ids (oai:aclanthology.org:...) go into
openalex.works.location_denylist.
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
JOB = 1496
PMH_URL = "https://aclanthology.org/"
# series: (endpoint id, source id, expected display_name (lowercased), expected type)
ENDPOINTS = {
    "GEM": ("dob3bsr5f1y317i8xm79", 7407106858, "workshop on generation, evaluation and metrics (gem)", "conference"),
    "INLG": ("u0ry0zzkss8evyilkgm9", 4306419715, "international conference on natural language generation", "conference"),
}
NOTE = ("No OAI-PMH server: this is the ACL Anthology ({series} volumes with no registered DOI). Records are written "
        "to S3 by oxjob #1496's work/acl/build_acl_feed.py from the Anthology's own XML (github acl-org/acl-anthology); "
        "ready_to_run stays false so the harvester never calls it. ACL's own proceedings: a journal host.")
RECEIPT_PATH = os.path.join(HERE, "oxjob1496-acl-e-feed-endpoints-2026-12-23-receipt.json")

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
                         "WHERE pmh_url ILIKE '%aclanthology%'")
    receipt["before"]["endpoints_on_host"] = on_host
    assert not on_host, f"an endpoint already names aclanthology: {on_host}; look first"
    ids = [e[0] for e in ENDPOINTS.values()]
    assert len(set(ids)) == len(ids)
    taken = rows(conn, "SELECT id FROM oai_pmh_endpoint WHERE id = ANY(:ids)", ids=ids)
    assert not taken, f"endpoint id(s) taken: {taken}"
    assert not rows(conn, "SELECT endpoint_id FROM endpoint_deletion_audit WHERE endpoint_id = ANY(:ids)", ids=ids)
    for series, (ep, sid, name, typ) in ENDPOINTS.items():
        src = rows(conn, "SELECT id, display_name, type, homepage_url, is_oa FROM sources WHERE id = :id",
                   id=sid)
        assert len(src) == 1, f"S{sid} not found"
        s = src[0]
        receipt["before"][series] = {"source": s, "endpoints_on_source": rows(
            conn, "SELECT id, pmh_url, pmh_set, status, is_journal_host FROM oai_pmh_endpoint WHERE source_id = :id",
            id=sid)}
        assert (s["display_name"] or "").strip().lower() == name, (series, s["display_name"])
        assert s["type"] == typ, (series, s["type"])
        assert not rows(conn, "SELECT winner_id FROM source_merge WHERE loser_id = :id", id=sid), (series, "merged")
        conn.execute(text(
            "INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
            "source_id, is_journal_host, green_scrape, harvest_identify_response, rand) "
            "VALUES (:id, :u, :set, 'oai_dc', false, true, 'active', :sid, true, false, :note, random())"),
            {"id": ep, "u": PMH_URL, "set": series.lower(), "sid": sid, "note": NOTE.format(series=series)})
        log(f"REGISTERED endpoint {ep} {PMH_URL} set {series.lower()} -> S{sid} ({series}) is_journal_host true, "
            f"ready_to_run false (files, not harvest)")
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
