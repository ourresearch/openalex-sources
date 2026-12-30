"""IRIS - University of Eastern Piedmont gets one repository source and its OAI-PMH feed (oxjob #4299, ZD 31614),
written off desk 30 Dec 2026 (#2263, problem worker run-ab03f160c31a4868). Adapted from #954's UniPegaso IRIS add
(work/oxjob954-unipegaso-iris-2026-12-14.py.txt, executed 14 Dec, live 17 Dec): same code, new constants and guards.

Why: ZD 31614's 2016 article (Evidence-Based Psychiatric Care 2(4):123-126, no DOI) is only in UPO's IRIS,
oai:iris.uniupo.it:11579/82170 (hdl 11579/82170). OpenAlex harvests no UPO IRIS feed: 0 of the registry's 29,335
rows (user.openalex.org/oaipmh-sets, read whole 30 Dec) is on a uniupo or unipmn host, and 0 works hold that handle.
Support told the requester on 30 Dec 09:46 UTC that a harvest of the IRIS feed "is logged for a fix".
Rule: #954's SOP (repository adds by support ticket go in as a repository: source type 'repository' with its
institution, feed is_journal_host false; Casey 25 Oct, #1822) and D4 (RULINGS § 3, 15 Nov: harvest university
research-information systems; DOI-less, metadata-only records are the point). Same shape as #2939's and #954's IRIS
adds ('IRIS - University of Salerno' S7407155780, Verona, Catania, 'IRIS - Pegaso University' S7407161606):
name 'IRIS - <institution>', institution set, endpoint settings copied from the live IRIS Sassari endpoint.

Not reused: S7407051010 'Universita del Piemonte orientale "Amedeo Avogadro"' (repository, no institution, no
homepage, no endpoint) is DataCite client crui.uniupo: 546 IRIS thesis DOIs (10.20373/uniupo/openthesis/..., DOIs
that land on IRIS handles) and 241 DOIs of UPO's own journals (10.20373/2283-3102, /2384-9398, /2785-4264). A DOI
registrar's client, not the IRIS feed: as Kent (ZD 29011, #2306) and Muenster (ZD 30354, #2306), the feed gets its
own source beside it. The guard below reads S7407051010, records it, and refuses if it has gained an endpoint.

The feed, read whole 30 Dec 2026 ~09:57-10:10 UTC from the cloud lane (receipt work/feed_summary_2026-12-30.json):
Identify 200, repositoryName 'IRIS - UNIPMN - prod', baseURL https://iris.uniupo.it/oai/request, repositoryIdentifier
iris.uniupo.it, earliestDatestamp 2015-06-16T07:17:34Z, deletedRecord transient; formats oai_dc, ore, didl.
ListRecords oai_dc: 616 pages, completeListSize 61,535, 60,308 distinct records: 58,608 live + 1,700 deleted headers.
24,033 live records carry a DOI (23,722 distinct); 34,575 carry none. article 38,606, bookPart 9,110,
conferenceObject 5,946, other 1,987, book 1,734, conferencePoster 554, doctoralThesis 522, patent 149; 14,451 from
2020 on; 7,324 say openAccess. 51 sets: IRIS's type communities and collections (com_11579_68249 'Catalogo Ricerca
UNIPMN' is the whole catalogue), so no set: the whole feed, as every other IRIS endpoint in the registry.
The ticket's record is in it (article, 2016, journal:EVIDENCE-BASED PSYCHIATRIC CARE, closedAccess); no other record
has its title (the requester's same-title poster is not in the feed, so nothing can fold the two together).
D4 guard, before the harvest: (1) non-works: the 54 unpublished conference talks (collection 5.17), exhibitions
(5.05, 5.06) and one performance (5.04) went on openalex.works.location_denylist on 30 Dec 10:10 UTC, label
oxjob4299_iris_upo_nonworks (table version 329 -> 330). (2) duplicates: of 80 random DOI-less live records, 28 have
a same-title work in OpenAlex within a year (15 of them DOI works; several are University of Turin IRIS copies of
papers UPO co-authored), the same rate as UniPegaso before its harvest (21 of 60), whose new works then showed
2 of 50 with an older twin. The 17 Dec limit (at most 20 sure copies in a fresh 600 of the new works, two models)
is checked after the first night (ACCEPTANCE test 4). Existing works on UPO IRIS pages: 15 MAG-era works only.
Institution: I123338534 Universita degli Studi del Piemonte Orientale "Amedeo Avogadro" (ROR 04387x656, IT;
alternative 'University of Eastern Piedmont').

What it does, in ONE transaction (dry run by default, rolled back; --execute commits):
  1. Guards: the template endpoint (IRIS Sassari ibpmolhl8udt8zbrzou3) is active, oai_dc, ready_to_run, in_walden, not a
     journal host, on a repository source; no endpoint has 'uniupo' or 'unipmn' in its URL; no source names the
     repository (any source with uniupo or unipmn in name, alternate titles or homepage, the exact new name, or any
     repository source naming Piemonte Orientale or Eastern Piedmont or hosted by I123338534), S7407051010 excepted
     and required to still carry no endpoint.
  2. Mints 'IRIS - University of Eastern Piedmont' (type repository, institution 123338534, homepage
     https://iris.uniupo.it, IT / Italy, alternate title 'IRIS - UNIPMN', is_oa false).
  3. Inserts one oai_pmh_endpoint row: pmh_url https://iris.uniupo.it/oai/request, no set, oai_dc, ready_to_run true,
     in_walden true, status active, is_journal_host false, green_scrape as the template, checkpoint NULL (a plain
     first harvest at the next daily run, ~10:00 UTC), and reads both rows back.
  4. Writes the receipt (work dir of this script, -receipt.json) and fsyncs it inside the transaction, before COMMIT.
     A '.pending' receipt with no final one beside it after a failure = commit unknown: reconcile with
     SELECT id, source_id FROM oai_pmh_endpoint WHERE pmh_url ILIKE '%uniupo%'.
Tested off desk 30 Dec against PostgreSQL 16.2 (pgserver) built by openalex-sources' own migrate.py (all 56
migrations; 034's and 042's data-state guards turned into notices for an empty database): dry run, execute, a second
execute refused, revert dry run and execute, and five traps refused (endpoint on iris.unipmn.it, source with an
iris.uniupo.it homepage, repository source on I123338534, S7407051010 with an endpoint, revert after a harvest).
Log: work/mint_test_2026-12-30.txt.

Run on desk from an openalex-sources checkout (lanes_registry login, rows only):
    cp ~/ox/oxjobs/todo/register-iris-upo-universit-del-piemonte-zd31614/work/oxjob4299-iris-upo-2026-12-30.py.txt \
       ~/ox/openalex-sources/handoff/oxjob4299-iris-upo-2026-12-30.py && cd ~/ox/openalex-sources && \
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py \
      handoff/oxjob4299-iris-upo-2026-12-30.py [--execute]
Size: 58,608 live records (54 denylisted); about 24,000 DOI records join their DOI works as a new location and up
to about 34,500 DOI-less records join same-title works or mint new ones: pre-clear the night that carries the first
harvest with --add 70,000 (58,608 x 1.2).
Revert, by state: ... --revert [--execute]
  - before any harvest (last_health_check, most_recent_date_harvested and last_record_count all NULL): writes the
    endpoint_deletion_audit receipt migration 034's trigger asks for, DELETEs the endpoint, then the source (refused if
    anything else now points at the source), in one transaction.
  - after a harvest has started: --revert refuses. Do instead: UPDATE oai_pmh_endpoint SET ready_to_run = false
    WHERE id = '<receipt endpoint_id>' (status allows only 'active' or 'retired', and 'retired' needs migration 028's
    retirement receipt; the harvester lists only ready_to_run AND in_walden rows); then insert every record the endpoint
    delivered (openalex.repo.repo_works WHERE endpoint_id = '<receipt endpoint_id>') into openalex.works.location_denylist
    under one label, e.g. 'oxjob4299_iris_upo_revert', and let the End 2 End run (the #2939 wave 1 revert text): works
    whose only location is denied drop out; works with another location just lose this copy.
"""
import json
import os
import secrets
import string
import sys
import uuid
import hashlib
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
JOB = 4299
TICKETS = [31614]
APPROVED = ("#954 SOP: repository adds by support ticket (Jason 2026-09-01); repository as repository (Casey "
            "2026-10-25, #1822); D4 CRIS harvest (RULINGS § 3, 2026-11-15); support factory #2254 (Jason 2026-11-15)")
NAME = "IRIS - University of Eastern Piedmont"
ALT = ["IRIS - UNIPMN"]
INSTITUTION_ID = 123338534           # Universita degli Studi del Piemonte Orientale "Amedeo Avogadro", ROR 04387x656
HOMEPAGE = "https://iris.uniupo.it"
COUNTRY_CODE, COUNTRY = "IT", "Italy"
PMH_URL = "https://iris.uniupo.it/oai/request"
HOST_LIKES = ["%uniupo%", "%unipmn%"]
# The DataCite client source crui.uniupo: read, recorded, must still carry no endpoint; never written here.
KNOWN_DATACITE_SOURCE = 7407051010
TEMPLATE_ENDPOINT = "ibpmolhl8udt8zbrzou3"   # https://iris.uniss.it/oai/request (IRIS Sassari), #2939's template
HERE = os.path.dirname(os.path.abspath(__file__))
RECEIPT_PATH = os.path.join(HERE, "oxjob4299-iris-upo-2026-12-30-receipt.json")

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "mode": "revert" if REVERT else "apply", "job": JOB, "tickets": TICKETS, "approved": APPROVED,
           "before": {}, "actions": [], "after": {}}
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql://", 1), future=True)


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def jsonable(row):
    return {k: (None if v is None else v if isinstance(v, (list, dict, bool, int, float)) else str(v))
            for k, v in dict(row).items()}


def rows(conn, sql, **kw):
    return [jsonable(r) for r in conn.execute(text(sql), kw).mappings()]


def write_receipt(path):
    with open(path, "w") as fh:
        json.dump(receipt, fh, ensure_ascii=False, indent=1, default=str)
        fh.flush()
        os.fsync(fh.fileno())


def apply(conn):
    t = rows(conn, "SELECT e.id, e.pmh_url, e.metadata_prefix, e.green_scrape, e.in_walden, e.ready_to_run, e.status, "
                   "e.is_journal_host, e.source_id, s.type AS source_type FROM oai_pmh_endpoint e "
                   "JOIN sources s ON s.id = e.source_id WHERE e.id = :id", id=TEMPLATE_ENDPOINT)
    assert len(t) == 1, f"template endpoint {TEMPLATE_ENDPOINT} not found; look first"
    t = t[0]
    receipt["before"]["template"] = t
    assert t["status"] == "active" and t["metadata_prefix"] == "oai_dc" and t["ready_to_run"] and t["in_walden"] \
        and not t["is_journal_host"] and t["source_type"] == "repository", f"template endpoint changed: {t}; look first"

    on_host = rows(conn, "SELECT id, pmh_url, pmh_set, source_id, status FROM oai_pmh_endpoint "
                         "WHERE pmh_url ILIKE :h1 OR pmh_url ILIKE :h2", h1=HOST_LIKES[0], h2=HOST_LIKES[1])
    receipt["before"]["endpoints_on_host"] = on_host
    assert not on_host, f"an endpoint is already on the host: {on_host}; look first"

    named = rows(conn, "SELECT id, display_name, type, institution_id, homepage_url, alternate_titles FROM sources "
                       "WHERE display_name ILIKE :h1 OR display_name ILIKE :h2 OR alternate_titles::text ILIKE :h1 "
                       "OR alternate_titles::text ILIKE :h2 OR homepage_url ILIKE :h1 OR homepage_url ILIKE :h2 "
                       "OR lower(display_name) = lower(:n) "
                       "OR (type = 'repository' AND (display_name ILIKE '%piemonte orientale%' "
                       "OR alternate_titles::text ILIKE '%piemonte orientale%' OR display_name ILIKE '%eastern piedmont%' "
                       "OR institution_id = :inst))", h1=HOST_LIKES[0], h2=HOST_LIKES[1], n=NAME, inst=INSTITUTION_ID)
    receipt["before"]["sources_naming_it"] = named
    others = [r for r in named if r["id"] != KNOWN_DATACITE_SOURCE]
    assert not others, f"a source already names the repository: {others}; look first"
    # S7407051010 'Universita del Piemonte orientale "Amedeo Avogadro"' is the DataCite client crui.uniupo (546 IRIS
    # thesis DOIs under 10.20373/uniupo and 241 DOIs of UPO's own journals, 10.20373/2283-3102 and /2384-9398).
    # Not reused, as Kent (ZD 29011) and Muenster (ZD 30354): it is a DOI registrar's client, not the IRIS feed.
    dc = rows(conn, "SELECT id, display_name, type, institution_id, homepage_url FROM sources WHERE id = :s",
              s=KNOWN_DATACITE_SOURCE)
    dc_eps = rows(conn, "SELECT id, pmh_url, pmh_set, status FROM oai_pmh_endpoint WHERE source_id = :s",
                  s=KNOWN_DATACITE_SOURCE)
    receipt["before"]["datacite_client_source"] = {"row": dc, "endpoints": dc_eps}
    assert not dc_eps, f"S{KNOWN_DATACITE_SOURCE} now carries an endpoint {dc_eps}; look first (attach there instead?)"

    alnum = string.ascii_lowercase + string.digits
    while True:
        eid = "".join(secrets.choice(alnum) for _ in range(20))
        taken = rows(conn, "SELECT id FROM oai_pmh_endpoint WHERE id = :e", e=eid) + \
            rows(conn, "SELECT endpoint_id FROM endpoint_deletion_audit WHERE endpoint_id = :e", e=eid)
        if not taken:
            break

    sid = conn.execute(text(
        "INSERT INTO sources (display_name, type, institution_id, homepage_url, country_code, country, is_oa, "
        "alternate_titles) VALUES (:n, 'repository', :i, :h, :cc, :c, FALSE, CAST(:alts AS JSONB)) RETURNING id"),
        {"n": NAME, "i": INSTITUTION_ID, "h": HOMEPAGE, "cc": COUNTRY_CODE, "c": COUNTRY,
         "alts": json.dumps(ALT, ensure_ascii=False)}).scalar()
    receipt["source_id"] = sid
    log(f"MINTED S{sid} {NAME!r} (repository, I{INSTITUTION_ID}, homepage {HOMEPAGE}, {COUNTRY_CODE}, alt {ALT}) "
        f"tickets {TICKETS}")

    conn.execute(text(
        "INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
        "source_id, is_journal_host, green_scrape, most_recent_date_harvested, rand) "
        "VALUES (:id, :u, NULL, 'oai_dc', true, true, 'active', :sid, false, :gs, NULL, random())"),
        {"id": eid, "u": PMH_URL, "sid": sid, "gs": bool(t["green_scrape"])})
    receipt["endpoint_id"] = eid
    log(f"REGISTERED endpoint {eid} {PMH_URL} [-] -> S{sid} (oai_dc, ready_to_run, in_walden, not a journal host, "
        f"green_scrape {bool(t['green_scrape'])}); first harvest: the next daily run (~10:00 UTC), ~61,500 records")

    src = rows(conn, "SELECT id, display_name, type, institution_id, homepage_url, country_code, country, "
                     "alternate_titles, is_oa FROM sources WHERE id = :id", id=sid)
    ep = rows(conn, "SELECT id, pmh_url, pmh_set, metadata_prefix, source_id, ready_to_run, in_walden, status, "
                    "is_journal_host, green_scrape, most_recent_date_harvested FROM oai_pmh_endpoint WHERE id = :e",
              e=eid)
    receipt["after"] = {"source": src, "endpoint": ep}
    assert len(src) == 1 and src[0]["type"] == "repository" and src[0]["institution_id"] == INSTITUTION_ID, src
    assert len(ep) == 1 and ep[0]["source_id"] == sid and ep[0]["status"] == "active" and ep[0]["ready_to_run"] \
        and ep[0]["in_walden"] and not ep[0]["is_journal_host"] and ep[0]["most_recent_date_harvested"] is None, ep


def revert(conn):
    r = json.load(open(RECEIPT_PATH))
    assert r.get("mode") == "apply" and r.get("execute"), "receipt is not an executed apply"
    sid, eid = r["source_id"], r["endpoint_id"]
    ep = rows(conn, "SELECT id, pmh_url, pmh_set, source_id, last_record_count, last_health_check, "
                    "most_recent_date_harvested FROM oai_pmh_endpoint WHERE id = :e AND source_id = :s AND pmh_url = :u "
                    "FOR UPDATE", e=eid, s=sid, u=PMH_URL)
    assert len(ep) == 1, f"endpoint {eid} on S{sid} at {PMH_URL} not found: {ep}"
    receipt["before"]["endpoint"] = ep[0]
    assert ep[0]["last_health_check"] is None and ep[0]["most_recent_date_harvested"] is None \
        and ep[0]["last_record_count"] is None, \
        f"a harvest has started on {eid} ({ep[0]}): no DELETE; deactivate + denylist instead (see the header)"
    # migration 034's trigger refuses an endpoint DELETE without a same-transaction deletion receipt
    conn.execute(text(
        "INSERT INTO endpoint_deletion_audit (run_id, endpoint_id, pmh_url, pmh_set, source_id_at_delete, "
        "legacy_source_endpoint_source_id, repo_record_count_at_delete, reason, manifest_hash, review_ref, executed_by) "
        "VALUES (CAST(:run AS UUID), :e, :u, NULL, :s, NULL, 0, :why, :hash, :ref, :by)"),
        {"run": str(uuid.uuid4()), "e": eid, "u": PMH_URL, "s": sid,
         "why": "revert of oxjob #4299 IRIS UPO add (ZD 31614), before any harvest",
         "hash": hashlib.sha256(json.dumps(r, sort_keys=True, default=str).encode()).hexdigest(),
         "ref": "oxjob #4299 handoff/oxjob4299-iris-upo-2026-12-30.py --revert", "by": "run_registry.py"})
    n = conn.execute(text("DELETE FROM oai_pmh_endpoint WHERE id = :e AND source_id = :s AND pmh_url = :u"),
                     {"e": eid, "s": sid, "u": PMH_URL}).rowcount
    assert n == 1, f"guard: expected 1 endpoint row deleted, got {n}"
    log(f"deleted endpoint {eid}")
    others = rows(conn, "SELECT id FROM oai_pmh_endpoint WHERE source_id = :s", s=sid)
    issns = rows(conn, "SELECT issn FROM source_issn WHERE source_id = :s", s=sid)
    merged = rows(conn, "SELECT loser_id FROM source_merge WHERE winner_id = :s OR loser_id = :s", s=sid)
    assert not others and not issns and not merged, \
        f"S{sid} gained links since the mint ({others}, {issns}, {merged}); look first"
    n = conn.execute(text("DELETE FROM sources WHERE id = :s AND display_name = :n AND type = 'repository'"),
                     {"s": sid, "n": NAME}).rowcount
    assert n == 1, f"guard: expected 1 source row deleted, got {n}"
    log(f"deleted source S{sid}")


def main():
    final = RECEIPT_PATH.replace("-receipt.json", "-revert-receipt.json") if REVERT else RECEIPT_PATH
    pending = final + ".pending"
    try:
        with engine.begin() as conn:
            if REVERT:
                revert(conn)
            else:
                apply(conn)
            if not EXECUTE:
                raise DryRun()
            write_receipt(pending)      # durable before the commit
        log("COMMITTED")
        write_receipt(final)
        os.remove(pending)
        print("receipt:", final)
    except DryRun:
        log("DRY RUN - rolled back (the ids above are not reserved)")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
