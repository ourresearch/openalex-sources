"""Mint Close Relationships (e-ISSN 3153-3507) for Zendesk 29219 (oxjob #2999, support problem worker #2363), under
card D5's ruling (RULINGS.md § 3 Coverage, 16 Nov 2026: add a journal on no list we load once a third party outside
OpenAlex and the work confirms it exists; build its details from the venue's own site) and the 30 Nov precedent
new_journal_witnessed_is_added_doi_less_and_new_too. Same recipe as #2805's JSPS mint (S7407155448, 2 Dec) and #2467's
IJJPS mint (S7407155085), plus a host as #2467 set one.

Witness (receipt: #2999 work/witness_close_relationships_2026-12-05.md, read 5 Dec 2026 ~15:45 CT):
- The journal's own site https://closerelationships.eu/index.php/home: 'ISSN 3153-3507' badge linking the ISSN Portal;
  peer-reviewed (double-blind) open-access journal, CC BY 4.0; editorial board with names and affiliations (Suceava,
  Timisoara, Arad, Montpellier, Johannesburg, Katowice, ...); Vol. 1 No. 1 (2026), six articles; article pages carry
  citation_journal_title 'Close Relationships', citation_issn 3153-3507, volume, issue, pages and the Zenodo DOI.
- ISSN Portal (publishers.issn.org/resource/ISSN-L/3153-3507): CONFIRMED record, key-title 'Close Relationships',
  publisher 'Craiova: Sitech, 2026-', annual, journal, English, Romania, indexed by ROAD. The print ISSN 3153-5720 the
  editor and the OAI feed give is 'not yet reported to the ISSN Register', so it is left out here (add it once the
  Portal shows it).
- Publisher: OpenAlex P4310314689 'Editura Sitech' (RO, Wikidata Q52661686; already hosts S4306530292), read live on
  the API 5 Dec: publisher_id is set to it.
No OpenAlex source holds 3153-3507 or 3153-5720 (sources?filter=issn:3153-3507|3153-5720 count 0; title search 0,
5 Dec). All 12 DataCite records (concept + version DOI of each of the 6 articles) name IsPartOf ISSN 3153-3507 (updated
at DataCite 5 Dec 21:12-21:15 UTC; the next daily ingest carries it into superlocations), so walden's DataCite
container-ISSN tier (CreateLocationsWithSources datacite_issn_journal_map) moves them off Zenodo S4306400562 onto this
source on the first night after the mint, as for JSPS (#2805, night 2026-12-03). Any it misses get location source_id
curations once the source answers on the API. No OA override here: the is_oa curation follows once the source is live.

Run on desk (rehearsal by default, one transaction):
    cd ~/ox/openalex-sources && python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py <this file> [--execute]
Revert: DELETE FROM source_issn WHERE source_id = <minted id>; DELETE FROM sources WHERE id = <minted id>;
(no endpoint, no merge, no override; the DataCite tier then leaves the 12 DOI locations on Zenodo again the next night).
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
MINT = dict(ticket=29219, name="Close Relationships", issns=["3153-3507"], type="journal",
            publisher="Editura Sitech", publisher_id=4310314689,
            homepage="https://closerelationships.eu/index.php/home", cc="RO", country="Romania", alt=[])
receipt = {"written": "off-desk lane 5 Dec 2026 (oxjob #2999, run-b84798d08a9f4460)",
           "run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 2999,
           "approved": "card D5 ruling (oxjob #2254 RULINGS, 16 Nov 2026)", "actions": [], "minted": []}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def main():
    try:
        with engine.begin() as conn:
            ctx = MatchContext(conn, name_link=True)
            m = MINT
            owned = conn.execute(text("SELECT issn, source_id FROM source_issn WHERE issn = ANY(:i)"),
                                 {"i": m["issns"] + ["3153-5720"]}).fetchall()
            assert not owned, f"ISSN already on a source {owned}: add nothing, bind there"
            namesakes = sorted({t for n in [m["name"]] + m["alt"] for t, _ in ctx.name_index.get(normalize_name(n), [])})
            assert not namesakes, f"same-named source(s) {namesakes}: check them first, add the ISSN there if it is this journal"
            sid = mint_source(conn, ctx, m["name"], source_type=m["type"], issns=m["issns"], publisher=m["publisher"],
                              homepage_url=m["homepage"], country_code=m["cc"], country=m["country"])
            n = conn.execute(text("UPDATE sources SET publisher_id = :p, updated_date = now() "
                                  "WHERE id = :id AND publisher_id IS NULL AND institution_id IS NULL"),
                             {"p": m["publisher_id"], "id": sid}).rowcount
            log(f"S{sid} publisher_id NULL -> {m['publisher_id']} ({m['publisher']}): {n} row(s)")
            row = conn.execute(text("SELECT id, display_name, type, issn_l, publisher, publisher_id, institution_id, "
                                    "homepage_url, country_code, is_oa, alternate_titles FROM sources WHERE id = :id"),
                               {"id": sid}).mappings().one()
            issns = conn.execute(text("SELECT issn, is_issn_l FROM source_issn WHERE source_id = :id"), {"id": sid}).fetchall()
            assert "3153-3507" in [x[0] for x in issns] and row["type"] == "journal", dict(row)
            assert row["publisher_id"] == m["publisher_id"], dict(row)
            receipt["minted"].append({"source_id": sid, "row": dict(row), "source_issn": [list(x) for x in issns],
                                      "ticket": m["ticket"]})
            log(f"MINTED S{sid} journal {m['name']!r} {m['issns']} publisher {m['publisher']!r} "
                f"P{m['publisher_id']} (ZD {m['ticket']})")
            log(f"listed_in rows changed {recompute_listed_in(conn)}")
            receipt["revert"] = [f"DELETE FROM source_issn WHERE source_id = {sid};", f"DELETE FROM sources WHERE id = {sid};"]
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
    except DryRun:
        log("DRY RUN: rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
