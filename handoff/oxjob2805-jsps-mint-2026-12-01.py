"""Mint Journal of Social Perspective Studies (e-ISSN 3023-7408) for Zendesk 28792 (oxjob #2805, support problem worker
#2363), under card D5's ruling (RULINGS.md § 3 Coverage, 16 Nov 2026: add a journal on no list we load once a third
party outside OpenAlex and the work confirms it exists; build its details from the venue's own site) and the 30 Nov
precedent new_journal_witnessed_is_added_doi_less_and_new_too. Same recipe as #2467's IJJPS mint (S7407155085).

Witness (receipt: #2805 work/witness_jsps_2026-12-01.md): the journal's own site https://spsjournal.com/index.php/pub
(read 1 Dec 2026 ~22:55 CT): 'e-ISSN 3023-7408' on every page; About > Journal Information: publisher 'Scientific
Research and Innovation Association (Bilimsel Araştırma ve İnovasyon Derneği)', start year 2024, twice a year, Turkish
and English, double-blind review, CC BY 4.0, immediate OA, no fees, DOI via Zenodo; editorial board with names,
affiliations and ORCIDs (EIC at United Arab Emirates University; Turkish universities; Syracuse); 6 issues (Vol. 1
No. 1 2024 to Vol. 3 No. 2 2026); article pages carry citation_issn 3023-7408 and the Zenodo DOI as citation_doi.
No OpenAlex source holds 3023-7408 (sources?filter=issn:3023-7408 count 0, 1 Dec); no publisher or institution
record for the association (searched English and Turkish names), so no host is set.
22 of the journal's 26 works hold DataCite locations naming IsPartOf ISSN 3023-7408 (46 locations in
openalex.works.superlocations, 1 Dec), so walden's DataCite container-ISSN tier (CreateLocationsWithSources
datacite_issn_journal_map) moves them off Zenodo S4306400562 onto this source on the first night after the mint, as
for IJJPS (#2467, night 2026-11-28). The other 4 (Vol. 1 No. 1) get location source_id curations once it is live.
No OA override here: the is_oa curation follows once the source answers on the API.

Run on desk (rehearsal by default, one transaction):
    cd ~/ox/openalex-sources && python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py <this file> [--execute]
Revert: DELETE FROM source_issn WHERE source_id = <minted id>; DELETE FROM sources WHERE id = <minted id>;
(no endpoint, no merge, no override; the DataCite tier then leaves the 46 DOI locations on Zenodo again the next night).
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
MINT = dict(ticket=28792, name="Journal of Social Perspective Studies", issns=["3023-7408"], type="journal",
            publisher="Scientific Research and Innovation Association",
            homepage="https://spsjournal.com/index.php/pub", cc="TR", country="Turkey",
            alt=["Sosyal Perspektif Çalışmalar Dergisi"])  # not "JSPS": S4210186511 already holds it
receipt = {"written": "off-desk lane 1 Dec 2026 (oxjob #2805)", "run_at": datetime.now(timezone.utc).isoformat(),
           "execute": EXECUTE, "job": 2805, "approved": "card D5 ruling (oxjob #2254 RULINGS, 16 Nov 2026)",
           "actions": [], "minted": []}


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
                                 {"i": m["issns"]}).fetchall()
            assert not owned, f"ISSN already on a source {owned}: add nothing, bind there"
            namesakes = sorted({t for n in [m["name"]] + m["alt"] for t, _ in ctx.name_index.get(normalize_name(n), [])})
            assert not namesakes, f"same-named source(s) {namesakes}: check them first, add the ISSN there if it is this journal"
            sid = mint_source(conn, ctx, m["name"], source_type=m["type"], issns=m["issns"], publisher=m["publisher"],
                              homepage_url=m["homepage"], country_code=m["cc"], country=m["country"])
            conn.execute(text("UPDATE sources SET alternate_titles = CAST(:a AS JSONB) WHERE id = :id"),
                         {"a": json.dumps(m["alt"], ensure_ascii=False), "id": sid})
            row = conn.execute(text("SELECT id, display_name, type, issn_l, publisher, publisher_id, institution_id, "
                                    "homepage_url, country_code, is_oa, alternate_titles FROM sources WHERE id = :id"),
                               {"id": sid}).mappings().one()
            issns = conn.execute(text("SELECT issn, is_issn_l FROM source_issn WHERE source_id = :id"), {"id": sid}).fetchall()
            assert "3023-7408" in [x[0] for x in issns] and row["type"] == "journal", dict(row)
            receipt["minted"].append({"source_id": sid, "row": dict(row), "source_issn": [list(x) for x in issns],
                                      "ticket": m["ticket"]})
            log(f"MINTED S{sid} journal {m['name']!r} {m['issns']} publisher {m['publisher']!r} alt {m['alt']} "
                f"(ZD {m['ticket']})")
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
