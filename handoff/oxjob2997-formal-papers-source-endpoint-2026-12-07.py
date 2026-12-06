"""Google DeepMind's Formal Papers gets a repository source and a plain feed endpoint (oxjob #2997).

Why: Formal Papers (https://github.com/google-deepmind/formal-papers) is an open collection of Lean 4 formalizations of
published papers, one folder per paper across the formal-papers-<period> repositories, each folder described by a
formalization.yaml that names the paper it formalizes. OpenAlex brings each formalization in as its own work (type
software), linked to its paper by the `formalization` link type. GitHub has no OAI-PMH server, so oxjob #2997's
build_formal_papers_feed.py writes the records as oai_dc files to s3://openalex-ingest/repositories/<endpoint>/ and
walden's Repo.py reads them like any harvested feed. A repository record takes its source from its endpoint, so the
endpoint needs a source. Witness for the new source: its own site (the GitHub organization's umbrella repository) and
press coverage cited in the job. No registry source names it, and there is no generic GitHub source (research software
in general is the software-citation work's, not this one's), so the source is named for the collection itself.

What it does, in ONE transaction (dry run by default, rolled back):
  1. Guards: no source names Formal Papers or points at google-deepmind on GitHub; no endpoint sits on that host; the new
     endpoint id is unused and was never deleted.
  2. Mint source 'Formal Papers' (type repository, publisher Google DeepMind, host institution Google DeepMind
     I4210090411, homepage https://github.com/google-deepmind/formal-papers, country GB as its host).
  3. INSERT oai_pmh_endpoint tgqj0vawuto674hpfrwn: pmh_url = the homepage (NOT an OAI-PMH server), ready_to_run false
     (no harvester ever calls it), in_walden true, status active, is_journal_host FALSE (a repository: records are not
     read as a publisher's published version), green_scrape false.

Run on desk from an openalex-sources checkout:
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob2997-formal-papers-source-endpoint-2026-12-07.py
    ... the same with --execute
Revert: ... --revert [--execute] = DELETE the endpoint row, then the source row (refused if anything else now points at
the source). The records themselves are reverted by the job (S3 files removed, native ids stub-deleted).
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
from sources_lib import MatchContext, mint_source  # noqa: E402

EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
JOB = 2997
NAME = "Formal Papers"
PUBLISHER = "Google DeepMind"
INSTITUTION_ID = 4210090411  # Google DeepMind (ROR 00971b260)
HOMEPAGE = "https://github.com/google-deepmind/formal-papers"
ENDPOINT = "tgqj0vawuto674hpfrwn"
PMH_URL = HOMEPAGE
# The table has no free-text note column; harvest_identify_response says what an Identify call would: there is none.
NOTE = ("No OAI-PMH server: GitHub repositories google-deepmind/formal-papers-*. One record per formalization folder, "
        "written to S3 by oxjob #2997's build_formal_papers_feed.py; ready_to_run stays false.")
RECEIPT_PATH = os.path.join(HERE, "oxjob2997-formal-papers-source-endpoint-2026-12-07-receipt.json")

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "mode": "revert" if REVERT else "apply", "job": JOB, "before": {}, "actions": [], "after": {}}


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
    named = rows(conn, "SELECT id, display_name, type FROM sources WHERE display_name ILIKE '%formal papers%' "
                       "OR alternate_titles::text ILIKE '%formal papers%' OR homepage_url ILIKE '%github.com/google-deepmind%'")
    receipt["before"]["sources_naming_it"] = named
    assert not named, f"a source already names Formal Papers: {named}; look first"
    on_host = rows(conn, "SELECT id, pmh_url, source_id, status FROM oai_pmh_endpoint "
                         "WHERE pmh_url ILIKE '%github.com/google-deepmind%'")
    receipt["before"]["endpoints_on_host"] = on_host
    assert not on_host, f"an endpoint already sits on google-deepmind's GitHub: {on_host}; look first"
    assert not rows(conn, "SELECT id FROM oai_pmh_endpoint WHERE id = :e", e=ENDPOINT), "endpoint id taken"
    assert not rows(conn, "SELECT endpoint_id FROM endpoint_deletion_audit WHERE endpoint_id = :e", e=ENDPOINT)

    ctx = MatchContext(conn)
    sid = mint_source(conn, ctx, NAME, source_type="repository", publisher=PUBLISHER, homepage_url=HOMEPAGE,
                      country_code="GB", country="United Kingdom")
    conn.execute(text("UPDATE sources SET institution_id = :i WHERE id = :s"), {"i": INSTITUTION_ID, "s": sid})
    receipt["source_id"] = sid
    log(f"MINTED S{sid} '{NAME}' (repository, publisher {PUBLISHER}, institution I{INSTITUTION_ID}, homepage {HOMEPAGE})")

    conn.execute(text(
        "INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
        "source_id, is_journal_host, green_scrape, harvest_identify_response, rand) "
        "VALUES (:id, :u, NULL, 'oai_dc', false, true, 'active', :sid, false, false, :note, random())"),
        {"id": ENDPOINT, "u": PMH_URL, "sid": sid, "note": NOTE})
    log(f"REGISTERED endpoint {ENDPOINT} {PMH_URL} -> S{sid} not a journal host, ready_to_run false (files, not harvest)")

    receipt["after"]["source"] = rows(conn, "SELECT id, display_name, type, publisher, institution_id, homepage_url, "
                                            "country_code, alternate_titles, is_oa FROM sources WHERE id = :id", id=sid)
    receipt["after"]["endpoint"] = rows(conn, "SELECT id, pmh_url, source_id, ready_to_run, in_walden, status, "
                                              "is_journal_host, green_scrape FROM oai_pmh_endpoint WHERE id = :e",
                                        e=ENDPOINT)
    assert len(receipt["after"]["source"]) == 1 and len(receipt["after"]["endpoint"]) == 1


def revert(conn):
    r = json.load(open(RECEIPT_PATH))
    assert r.get("mode") == "apply" and r.get("execute"), "receipt is not an executed apply"
    sid = r["source_id"]
    n = conn.execute(text("DELETE FROM oai_pmh_endpoint WHERE id = :e AND source_id = :s"),
                     {"e": ENDPOINT, "s": sid}).rowcount
    assert n == 1, f"guard: expected 1 endpoint row deleted, got {n}"
    log(f"deleted endpoint {ENDPOINT}")
    others = rows(conn, "SELECT id FROM oai_pmh_endpoint WHERE source_id = :s", s=sid)
    merged = rows(conn, "SELECT loser_id FROM source_merge WHERE winner_id = :s OR loser_id = :s", s=sid)
    assert not others and not merged, f"S{sid} gained links since the mint ({others}, {merged}); look first"
    n = conn.execute(text("DELETE FROM sources WHERE id = :s AND display_name = :n"), {"s": sid, "n": NAME}).rowcount
    assert n == 1, f"guard: expected 1 source row deleted, got {n}"
    log(f"deleted source S{sid}")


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
        log("DRY RUN - rolled back (the source id above is not reserved)")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
