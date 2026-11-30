"""CVPR 2026 (CVF open access) gets two feed endpoints: main track on the CVPR source S4210176548, workshops on CVPRW
S4363607748 (oxjob #1496 step V1; ZD 24867, TIB: dblp as the map of DOI-less CS output).

Why: CVPR 2026's 4,042 main-track and 1,161 workshop papers have no DOIs (on 30 Nov 2026 Crossref holds IEEE's CVPR
2026 FINDINGS track only), so OpenAlex has them only as arXiv preprints (~3,400) or not at all (~1,600): the CVPR source
has 0 works for 2026 (2,867 for 2025). CVF publishes every paper at openaccess.thecvf.com with a BibTeX block and a
free PDF. The oxjob's work/cvf/build_cvf_feed.py turns those into oai_dc records in the harvester's own file format,
written to s3://openalex-ingest/repositories/<endpoint>/ (the route #2097 built for TMLR and #1496 used for PMLR and
CEUR). These rows bind the records to the two sources. CVF says its copies are "identical to the accepted versions; the
final published version of the proceedings is available on IEEE Xplore", so the records state conferenceObject +
acceptedVersion and is_journal_host stays FALSE: they land as repository, accepted-version copies (green), ahead of an
arXiv preprint (sort 5 vs 7) and behind IEEE's Crossref record whenever IEEE registers the DOIs (sort 0).

What it does, in ONE transaction (dry run by default, rolled back):
  1. Guards: each source exists unmerged with the expected name and type; no endpoint mentions thecvf.com; the endpoint
     ids are unused (and not in endpoint_deletion_audit). Endpoints already on the sources are recorded, not changed.
  2. INSERT two oai_pmh_endpoint rows: pmh_url https://openaccess.thecvf.com/ (the site the records come from; NOT an
     OAI-PMH server; pmh_set labels the row), ready_to_run false (the harvester never calls it: the builder writes the
     files), in_walden true, status active, is_journal_host FALSE, green_scrape false (the records carry their PDF).

Run on desk from the openalex-sources checkout (copy this file to handoff/ first):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1496-cvf-feed-endpoints-2026-11-30.py
    ... the same with --execute
Revert: ... --revert [--execute] = DELETE FROM oai_pmh_endpoint WHERE id IN (the two ids) AND pmh_url =
'https://openaccess.thecvf.com/'. Records already ingested stay until their native ids
(oai:openaccess.thecvf.com:CVPR2026/...) are stub-deleted through openalex.repo.repo_works_backfill (#881 delete path).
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
PMH_URL = "https://openaccess.thecvf.com/"
# series: (endpoint id, source id, expected display_name (lowercased), expected type)
ENDPOINTS = {
    "CVPR2026": ("lh4zcxxkt7ljxqasdi1m", 4210176548,
                 "ieee computer society conference on computer vision and pattern recognition/proceedings - ieee "
                 "computer society conference on computer vision and pattern recognition/proceedings", "conference"),
    "CVPR2026W": ("n8dbf8v56y5e8tvdgst6", 4363607748,
                  "ieee/cvf conference on computer vision and pattern recognition workshops (cvprw)", "conference"),
}
NOTE = ("No OAI-PMH server: this is the Computer Vision Foundation's open-access site ({series}). Records are written "
        "to S3 by oxjob #1496's work/cvf/build_cvf_feed.py from the conference's listing pages; ready_to_run stays false "
        "so the harvester never calls it. Accepted-version copies: not a journal host.")
RECEIPT_PATH = os.path.join(HERE, "oxjob1496-cvf-feed-endpoints-2026-11-30-receipt.json")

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
                         "WHERE pmh_url ILIKE '%thecvf.com%'")
    receipt["before"]["endpoints_on_host"] = on_host
    assert not on_host, f"an endpoint already names thecvf.com: {on_host}; look first"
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
            "VALUES (:id, :u, :set, 'oai_dc', false, true, 'active', :sid, false, false, :note, random())"),
            {"id": ep, "u": PMH_URL, "set": series.lower(), "sid": sid, "note": NOTE.format(series=series)})
        log(f"REGISTERED endpoint {ep} {PMH_URL} set {series.lower()} -> S{sid} ({series}) is_journal_host false, "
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
