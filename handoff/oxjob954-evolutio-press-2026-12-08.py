"""Evolutio Press gets an ebook platform source and its own OAI-PMH feed (oxjob #954, ZD 29492), written off desk
2026-12-08 (#2263, problem worker run-b545383769b54544).

Why: ZD 29492 asks us to harvest Evolutio Press's feed https://www.evolutio.ar/oai-press. Evolutio Press is "the
publishing imprint of the EVOLUTIO Research Center" (Argentina), whose journal we already harvest (Evolutio Journal
S7407122735, endpoint hfsic6mywjcwqfu2bbi7 on https://www.evolutio.ar/oai-pmh, ZD 8394). The feed walked whole on
8 Dec 2026 23:38 UTC holds 3 records, no resumptionToken, all dc:type info:eu-repo/semantics/book, dc:publisher
'Evolutio Press', dc:rights openAccess, each with an ISBN (978-631-9142-10-5, -11-2, -12-9: valid check digits,
Argentina's 978-631 range), native ids oai:evolutio.ar:press_*. None of the 3 books is in OpenAlex as a book.
Rules: D5 (RULINGS § 3, 16 Nov: a new book press on no list is added once a third party confirms it; its own site is
the ideal witness) and #1528 POLICY 2026-10-03 (a book's source is its series, else the publisher's ebook platform; a
platform's publisher is just the publisher). Witness: https://www.evolutio.ar/press (200 from the cloud 8 Dec 2026,
lists the same 3 books with aims, scope and submission guidelines; #954 work/witness_evolutio_press_2026-12-08.md).
Precedent for this house: Evolutio Journal, added under D5 on 16-17 Nov (same founder, flagged single-author venue).

What it does, in ONE transaction (dry run by default, rolled back):
  1. Guards: no source already names Evolutio Press (display_name or alternate_titles) and no ebook platform has an
     Evolutio publisher; no endpoint already harvests https://www.evolutio.ar/oai-press; the journal's endpoint
     hfsic6mywjcwqfu2bbi7 still sits on .../oai-pmh (a different feed: its records are post_*, the press's press_*).
  2. Mint 'Evolutio Press eBooks' (type ebook platform, publisher 'Evolutio Press', alternate title 'Evolutio Press',
     homepage https://www.evolutio.ar/press, AR). No host institution: EVOLUTIO Research Center has no ROR record.
  3. INSERT one oai_pmh_endpoint row: pmh_url https://www.evolutio.ar/oai-press, no set (its one set, 'driver', is on
     every record), oai_dc, ready_to_run true, in_walden true, status active, is_journal_host TRUE (the feed is the
     publisher's own platform, one press, as add_journal flags a journal's own feed), green_scrape true. Today walden
     reads a flagged feed's copies as the publisher's only on a journal or conference source, so these 3 land as
     repository copies on the platform until that gate also takes ebook platforms (logged on #954).
The next daily openalex-ingest harvest (10:00 UTC) takes the 3 records; the night after carries them. The platform's
is_oa flag is a users-api curation once the source answers on the API (16 Nov rule), never source_oa_override.

Run on desk from an openalex-sources checkout:
    cp ~/ox/oxjobs/working/resolve-repo-add-request-backlog/work/oxjob954-evolutio-press-2026-12-08.py.txt \
       ~/ox/openalex-sources/handoff/oxjob954-evolutio-press-2026-12-08.py && cd ~/ox/openalex-sources && \
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py \
      handoff/oxjob954-evolutio-press-2026-12-08.py [--execute]
Revert: the same + --revert [--execute] = write the endpoint_deletion_audit receipt migration 034's trigger asks for,
DELETE the endpoint row, then the source row (refused if anything else now points at the source), in one transaction.
Records already ingested stay until their native ids (oai:evolutio.ar:press_*) are stub-deleted (#881 delete path).
"""
import hashlib
import json
import os
import secrets
import string
import sys
import uuid
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402
from sources_lib import MatchContext, mint_source  # noqa: E402

EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
JOB = 954
TICKETS = [29492]
APPROVED = ("support factory #2254 (Jason 2026-11-15 yes); D5 2026-11-16 (RULINGS.md § 3); "
            "#1528 book rule (Jason 2026-10-03)")
NAME = "Evolutio Press eBooks"
ALT = ["Evolutio Press"]
PUBLISHER = "Evolutio Press"
HOMEPAGE = "https://www.evolutio.ar/press"
PMH_URL = "https://www.evolutio.ar/oai-press"
JOURNAL_ENDPOINT = "hfsic6mywjcwqfu2bbi7"   # Evolutio Journal S7407122735, https://www.evolutio.ar/oai-pmh
RECEIPT_PATH = os.path.join(HERE, "oxjob954-evolutio-press-2026-12-08-receipt.json")

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "mode": "revert" if REVERT else "apply", "job": JOB, "tickets": TICKETS, "approved": APPROVED,
           "before": {}, "actions": [], "after": {}}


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
    named = rows(conn, "SELECT id, display_name, type, publisher FROM sources "
                       "WHERE display_name ILIKE '%evolutio press%' OR alternate_titles::text ILIKE '%evolutio press%' "
                       r"OR (type = 'ebook platform' AND publisher ~* '\mevolutio\M') "  # whole word: not Evolution/Revolution
                       "OR homepage_url ILIKE '%evolutio.ar/press%'")
    receipt["before"]["sources_naming_it"] = named
    assert not named, f"a source already names Evolutio Press: {named}; look first"
    on_host = rows(conn, "SELECT id, pmh_url, pmh_set, source_id, status, is_journal_host FROM oai_pmh_endpoint "
                         "WHERE pmh_url ILIKE '%evolutio.ar%'")
    receipt["before"]["endpoints_on_host"] = on_host
    press_rows = [e for e in on_host if "oai-press" in e["pmh_url"].lower()]
    assert not press_rows, f"an endpoint already harvests the press feed: {press_rows}; look first"
    journal = [e for e in on_host if e["id"] == JOURNAL_ENDPOINT]
    assert len(journal) == 1 and journal[0]["pmh_url"].rstrip("/").lower().endswith("evolutio.ar/oai-pmh"), \
        f"Evolutio Journal's endpoint {JOURNAL_ENDPOINT} is not on .../oai-pmh any more ({journal}); look first"
    alnum = string.ascii_lowercase + string.digits
    while True:
        eid = "".join(secrets.choice(alnum) for _ in range(20))
        taken = rows(conn, "SELECT id FROM oai_pmh_endpoint WHERE id = :e", e=eid) + \
            rows(conn, "SELECT endpoint_id FROM endpoint_deletion_audit WHERE endpoint_id = :e", e=eid)
        if not taken:
            break

    ctx = MatchContext(conn)
    sid = mint_source(conn, ctx, NAME, source_type="ebook platform", publisher=PUBLISHER, homepage_url=HOMEPAGE,
                      country_code="AR", country="Argentina")
    conn.execute(text("UPDATE sources SET alternate_titles = CAST(:alts AS JSONB) WHERE id = :s"),
                 {"alts": json.dumps(ALT, ensure_ascii=False), "s": sid})
    receipt["source_id"] = sid
    log(f"MINTED S{sid} {NAME!r} (ebook platform, publisher {PUBLISHER}, alt {ALT}, homepage {HOMEPAGE}, AR) "
        f"tickets {TICKETS}")

    conn.execute(text(
        "INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, status, "
        "source_id, is_journal_host, green_scrape, rand) "
        "VALUES (:id, :u, NULL, 'oai_dc', true, true, 'active', :sid, true, true, random())"),
        {"id": eid, "u": PMH_URL, "sid": sid})
    receipt["endpoint_id"] = eid
    log(f"REGISTERED endpoint {eid} {PMH_URL} [-] -> S{sid} publisher's own feed (is_journal_host), "
        f"{len(on_host)} other row(s) on evolutio.ar, none on oai-press; first harvest: the next daily run")

    receipt["after"]["source"] = rows(conn, "SELECT id, display_name, type, publisher, institution_id, homepage_url, "
                                            "country_code, country, alternate_titles, is_oa FROM sources WHERE id = :id",
                                      id=sid)
    receipt["after"]["endpoint"] = rows(conn, "SELECT id, pmh_url, pmh_set, metadata_prefix, source_id, ready_to_run, "
                                              "in_walden, status, is_journal_host, green_scrape FROM oai_pmh_endpoint "
                                              "WHERE id = :e", e=eid)
    assert len(receipt["after"]["source"]) == 1 and len(receipt["after"]["endpoint"]) == 1


def revert(conn):
    r = json.load(open(RECEIPT_PATH))
    assert r.get("mode") == "apply" and r.get("execute"), "receipt is not an executed apply"
    sid, eid = r["source_id"], r["endpoint_id"]
    ep = rows(conn, "SELECT id, pmh_url, pmh_set, source_id, last_record_count FROM oai_pmh_endpoint "
                    "WHERE id = :e AND source_id = :s AND pmh_url = :u", e=eid, s=sid, u=PMH_URL)
    assert len(ep) == 1, f"endpoint {eid} on S{sid} at {PMH_URL} not found: {ep}"
    receipt["before"]["endpoint"] = ep[0]
    # migration 034's trigger refuses an endpoint DELETE without a same-transaction deletion receipt
    conn.execute(text(
        "INSERT INTO endpoint_deletion_audit (run_id, endpoint_id, pmh_url, pmh_set, source_id_at_delete, "
        "legacy_source_endpoint_source_id, repo_record_count_at_delete, reason, manifest_hash, review_ref, executed_by) "
        "VALUES (CAST(:run AS UUID), :e, :u, NULL, :s, NULL, :n, :why, :hash, :ref, :by)"),
        {"run": str(uuid.uuid4()), "e": eid, "u": PMH_URL, "s": sid, "n": int(ep[0]["last_record_count"] or 0),
         "why": "revert of oxjob #954 Evolutio Press add (ZD 29492)",
         "hash": hashlib.sha256(json.dumps(r, sort_keys=True, default=str).encode()).hexdigest(),
         "ref": "oxjob #954 handoff/oxjob954-evolutio-press-2026-12-08.py --revert", "by": "run_registry.py"})
    n = conn.execute(text("DELETE FROM oai_pmh_endpoint WHERE id = :e AND source_id = :s AND pmh_url = :u"),
                     {"e": eid, "s": sid, "u": PMH_URL}).rowcount
    assert n == 1, f"guard: expected 1 endpoint row deleted, got {n}"
    log(f"deleted endpoint {eid}")
    others = rows(conn, "SELECT id FROM oai_pmh_endpoint WHERE source_id = :s", s=sid)
    issns = rows(conn, "SELECT issn FROM source_issn WHERE source_id = :s", s=sid)
    merged = rows(conn, "SELECT loser_id FROM source_merge WHERE winner_id = :s OR loser_id = :s", s=sid)
    assert not others and not issns and not merged, \
        f"S{sid} gained links since the mint ({others}, {issns}, {merged}); look first"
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
        log("DRY RUN - rolled back (the ids above are not reserved)")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
