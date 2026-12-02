"""Mint Journal of Environmental and Bioanalytical Electrochemistry (JEBE; online ISSN 3092-6262, print 3150-4256) for
Zendesk 23665 (oxjob #1776, step M4 for one journal, one support system problem worker run-63a6382181c54e15, off desk),
under card D5's ruling (RULINGS.md § 3 Coverage, 16 Nov 2026): add a journal on no list we load once a third party
outside OpenAlex and the work confirms it exists; build its details from the venue's own site. Host: the publisher
record P4404679334 'Sami Publishing Company' (made 18 Nov under D12), named by the journal's site and by mEDRA's record.

Also (found along the way): Journal of Chemical Reviews S4210217968 has publisher text 'Sami Publishing Company' but no
publisher_id, so it shows no host. Its own site and Crossref both name Sami Publishing Company (D12 / D43, 30 Nov):
fill publisher_id = 4404679334 (only while publisher_id and institution_id are both NULL).

Witness (receipts: #1776 work/witness_jebe_2026-12-01.md, read 1 Dec 2026 ~21:50 CT): https://jebe.samipubco.com/
(title "Journal of Environmental and Bioanalytical Electrochemistry", "Print ISSN 3150-4256 Online ISSN 3092-6262",
"Publisher Sami Publishing Company", launched 2025, editorial board with EIC Prof. Hadi Beitollahi, Kerman, Iran);
its OAI-PMH feed (47 articles 2025-2026); mEDRA's ONIX for 10.48309/jebe.2025.497248.1000 (serial title and publisher
the same, country IR); ISSN Portal confirmed record (ISSN-L 3092-6262, print 3150-4256). No OpenAlex source holds
either ISSN or the name (live API and the openalex.sources.sources mirror, 1 Dec 21:55 CT).

Works: none move tonight. JEBE's DOIs are mEDRA's (10.48309), which OpenAlex doesn't ingest yet (#1776 M5); the
source shows with 0 works after the night that publishes the registry (sources with works_count 0 are on the API).
Journal of Chemical Reviews: its 65 works get host_organization P4404679334 on the next night.
Not here: the is_oa curation (the site says fee-free diamond OA). A source minted today takes no curation until the
night publishes it, so POST it after: entity sources, the new id, property is_oa, value 'true'.

Run on desk (rehearsal by default, one transaction):
    cp <this file> ~/ox/openalex-sources/handoff/oxjob1776-jebe-mint-2026-12-01.py
    cd ~/ox/openalex-sources && python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1776-jebe-mint-2026-12-01.py [--execute]
Revert (ids are in the receipt): DELETE FROM source_issn WHERE source_id = <minted id>; DELETE FROM sources WHERE id =
<minted id>; UPDATE sources SET publisher_id = NULL WHERE id = 4210217968; (no endpoint, merge or override is made).
"""
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.getcwd())
from sqlalchemy import text

from db import engine
from sources_lib import MatchContext, mint_source, normalize_name, recompute_listed_in

EXECUTE = "--execute" in sys.argv
SAMI = 4404679334
MINT = dict(ticket=23665, name="Journal of Environmental and Bioanalytical Electrochemistry",
            issns=["3092-6262", "3150-4256"], issn_l="3092-6262", type="journal",
            publisher="Sami Publishing Company", publisher_id=SAMI, homepage="https://jebe.samipubco.com/",
            cc="IR", country="Iran, Islamic Republic of", alt=["J. Environ. Bioanal. Electrochem."])  # not "JEBE": S4210188704 already holds it (#1831 sweep, 2 Dec)
HOST = dict(source_id=4210217968, expect_name="Journal of Chemical Reviews", expect_publisher="Sami Publishing Company",
            publisher_id=SAMI)
receipt = {"written": "off-desk problem worker 1 Dec 2026 (oxjob #1776, run-63a6382181c54e15)",
           "run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 1776,
           "approved": "card D5 ruling (RULINGS § 3 Coverage, 16 Nov 2026); hosts D12 (17 Nov) and D43 (30 Nov)",
           "actions": [], "minted": [], "host": None}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def main():
    try:
        with engine.begin() as conn:
            # P4404679334 lives in Walden's publishers (no registry table); checked live 1 Dec: 4 sources host on it
            ctx = MatchContext(conn, name_link=True)
            m = MINT
            owned = conn.execute(text("SELECT issn, source_id FROM source_issn WHERE issn = ANY(:i)"),
                                 {"i": m["issns"]}).fetchall()
            assert not owned, f"ISSN already on a source {owned}: mint nothing; add the missing fields there"
            namesakes = sorted({t for n in [m["name"]] + m["alt"]
                                for t, _ in ctx.name_index.get(normalize_name(n), [])})
            assert not namesakes, f"same-named source(s) {namesakes}: check them first; add the ISSNs there if it is JEBE"
            sid = mint_source(conn, ctx, m["name"], source_type=m["type"], issns=m["issns"], publisher=m["publisher"],
                              homepage_url=m["homepage"], country_code=m["cc"], country=m["country"])
            conn.execute(text("UPDATE sources SET alternate_titles = CAST(:a AS JSONB), publisher_id = :p "
                              "WHERE id = :id AND publisher_id IS NULL AND institution_id IS NULL"),
                         {"a": json.dumps(m["alt"], ensure_ascii=False), "p": m["publisher_id"], "id": sid})
            row = conn.execute(text("SELECT id, display_name, type, issn_l, issns, publisher, publisher_id, "
                                    "institution_id, homepage_url, country_code, country, is_oa, alternate_titles "
                                    "FROM sources WHERE id = :id"), {"id": sid}).mappings().one()
            issns = conn.execute(text("SELECT issn, is_issn_l FROM source_issn WHERE source_id = :id ORDER BY issn"),
                                 {"id": sid}).fetchall()
            assert row["publisher_id"] == SAMI, dict(row)
            assert sorted(x[0] for x in issns) == sorted(m["issns"]), [list(x) for x in issns]
            assert row["issn_l"] == m["issn_l"], f"issn_l {row['issn_l']} (ISSN Portal says {m['issn_l']}): check the map"
            receipt["minted"].append({"source_id": sid, "row": dict(row), "source_issn": [list(x) for x in issns],
                                      "ticket": m["ticket"]})
            log(f"MINTED S{sid} journal {m['name']!r} {m['issns']} issn_l {row['issn_l']} host publisher P{SAMI} "
                f"alt {m['alt']} (ZD {m['ticket']})")

            h = HOST
            before = conn.execute(text("SELECT id, display_name, publisher, publisher_id, institution_id FROM sources "
                                       "WHERE id = :id"), {"id": h["source_id"]}).mappings().one()
            receipt["host"] = {"source_id": h["source_id"], "before": dict(before)}
            if (before["display_name"] == h["expect_name"] and before["publisher"] == h["expect_publisher"]
                    and before["publisher_id"] is None and before["institution_id"] is None):
                n = conn.execute(text("UPDATE sources SET publisher_id = :p, updated_date = now() WHERE id = :id "
                                      "AND publisher_id IS NULL AND institution_id IS NULL"),
                                 {"p": h["publisher_id"], "id": h["source_id"]}).rowcount
                assert n == 1, n
                log(f"HOST S{h['source_id']} {h['expect_name']!r}: publisher_id NULL -> {h['publisher_id']}")
            else:
                log(f"HOST S{h['source_id']} SKIPPED: not as read 1 Dec ({dict(before)})")
            receipt["host"]["after"] = dict(conn.execute(text(
                "SELECT id, display_name, publisher, publisher_id, institution_id FROM sources WHERE id = :id"),
                {"id": h["source_id"]}).mappings().one())

            log(f"listed_in rows changed {recompute_listed_in(conn)}")
            receipt["revert"] = [f"DELETE FROM source_issn WHERE source_id = {sid};",
                                 f"DELETE FROM sources WHERE id = {sid};",
                                 f"UPDATE sources SET publisher_id = NULL, updated_date = now() WHERE id = {h['source_id']};  "
                                 "(only if the HOST line above changed it)"]
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
    except DryRun:
        log("DRY RUN: rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
