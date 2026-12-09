"""Mint the IJOPEC Publication eBooks ebook platform for oxjob #1223 (ZD 26192 ask 2), written off desk 2026-12-08
(#2263, problem worker run-579f672efa1b4f95).

Why: IJOPEC Publication (London, ROR 05psjby27 = OpenAlex institution I4405287625, which already hosts its journal CUDES
S4210221904) publishes its books only as Zenodo deposits (DataCite publisher 'IJOPEC Publication'). In OpenAlex they sit
on the Zenodo repository S4306400562 alone, so nothing ties them to IJOPEC. Rule: a book's source is its series, else
the publisher's ebook platform (#1528 POLICY.md, Jason 2026-10-03); a platform's publisher is just the publisher.
Witness (D5, RULINGS § 3): https://www.ijopec.co.uk/ (200 from the cloud 8 Dec 12:40 CT) 'IJOPEC Publication is an
independent academic publisher based in the United Kingdom, publishing scholarly books ...', newest title ISBN
978-1-913809-59-1, DOI 10.5281/zenodo.19438610 (= W7151056932, the ticket's example); links zenodo.org/communities/ijopec.
Host = the ROR institution, no publisher mint: as CUDES, and Kyle's 29 Oct decision (4) on #1899 (a real publisher that is
an OpenAlex entity with a ROR id).

Step 2 (not this script): the night after this source answers on the API, users-api location curations move each book's
primary Zenodo location to it (#1223 work/ijopec_books_26192_2026-12-08.tsv, 134 works), and a sources is_oa curation.

Guards: no source already named 'IJOPEC Publication eBooks' (normalize_name) or typed ebook platform with an IJOPEC
publisher; CUDES S4210221904 must carry institution_id 4405287625 (proves the host id). Dry run by default, ONE transaction.

Run on desk:
    cp ~/ox/oxjobs/working/source-metadata-corrections-path/work/oxjob1223-ijopec-ebooks-2026-12-08.py.txt \
       ~/ox/openalex-sources/handoff/oxjob1223-ijopec-ebooks-2026-12-08.py && cd ~/ox/openalex-sources && \
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py \
      handoff/oxjob1223-ijopec-ebooks-2026-12-08.py [--execute]
Save the JSON after RECEIPT as handoff/oxjob1223-ijopec-ebooks-2026-12-08-receipt.json and in #1223's work/.

Revert: DELETE FROM sources WHERE id = <receipt minted.id> AND display_name = 'IJOPEC Publication eBooks';
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text

from db import engine
from sources_lib import normalize_name

EXECUTE = "--execute" in sys.argv[1:]
JOB = 1223
APPROVED = "support factory #2254 (Jason 2026-11-15 yes); #1528 book rule (Jason 2026-10-03); D5 2026-11-16 (RULINGS.md § 3)"
HOST_INSTITUTION = 4405287625   # IJOPEC Publication Limited, ROR 05psjby27
CUDES = 4210221904
ROW = {
    "display_name": "IJOPEC Publication eBooks",
    "type": "ebook platform",
    "publisher": "IJOPEC Publication",
    "institution_id": HOST_INSTITUTION,
    "homepage_url": "https://www.ijopec.co.uk/",
    "country_code": "GB",
    "country": "United Kingdom",
    "alternate_titles": ["IJOPEC Publication Limited eBooks"],
}

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": JOB, "approved": APPROVED,
           "tickets": [26192], "row": ROW, "checks": {}, "minted": None, "actions": []}


class DryRun(Exception):
    pass


def log(msg):
    receipt["actions"].append(msg)
    print(msg)


def main():
    try:
        with engine.begin() as conn:
            cudes = conn.execute(text("SELECT institution_id, country FROM sources WHERE id = :id"), {"id": CUDES}).fetchone()
            assert cudes is not None and cudes.institution_id == HOST_INSTITUTION, \
                f"CUDES S{CUDES} institution_id is {cudes and cudes.institution_id}, not {HOST_INSTITUTION}: wrong host id?"
            receipt["checks"]["cudes_country"] = cudes.country
            key = normalize_name(ROW["display_name"])
            dupes = [dict(r) for r in conn.execute(text(
                "SELECT id, display_name, type, publisher FROM sources "
                "WHERE (type = 'ebook platform' AND (publisher ILIKE '%ijopec%' OR display_name ILIKE '%ijopec%')) "
                "OR display_name ILIKE '%ijopec%ebook%'")).mappings()]
            dupes += [{"id": r.id, "display_name": r.display_name} for r in conn.execute(text(
                "SELECT id, display_name FROM sources WHERE type = 'ebook platform'")) if normalize_name(r.display_name) == key
                and r.id not in {d["id"] for d in dupes}]
            receipt["checks"]["duplicates"] = dupes
            assert not dupes, f"an IJOPEC ebook platform already exists: {dupes}"
            sid = conn.execute(text(
                "INSERT INTO sources (display_name, type, publisher, institution_id, homepage_url, country_code, country, "
                "alternate_titles, is_oa) VALUES (:dn, :t, :pub, :inst, :url, :cc, :country, CAST(:alts AS JSONB), FALSE) "
                "RETURNING id"),
                {"dn": ROW["display_name"], "t": ROW["type"], "pub": ROW["publisher"], "inst": ROW["institution_id"],
                 "url": ROW["homepage_url"], "cc": ROW["country_code"], "country": ROW["country"],
                 "alts": json.dumps(ROW["alternate_titles"], ensure_ascii=False)}).scalar()
            after = conn.execute(text("SELECT id, display_name, type, publisher, publisher_id, institution_id, homepage_url, "
                                      "country_code, country, alternate_titles, is_oa FROM sources WHERE id = :id"),
                                 {"id": sid}).mappings().one()
            receipt["minted"] = {k: (None if v is None else (v if isinstance(v, (int, bool, list)) else str(v)))
                                 for k, v in after.items()}
            log(f"MINTED S{sid} {ROW['display_name']!r} type {ROW['type']!r} host I{HOST_INSTITUTION} (tickets [26192])")
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
