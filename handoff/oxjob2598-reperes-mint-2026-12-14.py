"""oxjob #2598 (Casey's go 14 Dec 2026, "finish this project"): 10 Repères journals OpenAlex lacked, minted with their
own OAI feed set registered as the journal's host endpoint. Manifest: handoff/oxjob2598-reperes-mint-2026-12-14.json.

Repères is Mir@bel's cluster of French/Belgian open-access journal incubators (grappe 2). Of its 228 journals, 35 had no
OpenAlex source; 10 of those have a working OAI-PMH set on their own platform (checked 13 Dec, ~2,500 records):
PoPuPS (Université de Liège, https://popups.uliege.be/oai/oai2.php, set = the journal's ISSN) 6, Épi-revel (Université
Côte d'Azur, Omeka /oai-pmh-repository/request, set = collection id) 3, Prairial (Lyon, set journals:larhra) 1.
Each journal: minted with Mir@bel's title, valid ISSNs, homepage, country (one non-ZZ ISSN country) and publisher (when
Mir@bel names one), then one oai_pmh_endpoint row: its set, oai_dc, ready_to_run, in_walden, is_journal_host = true (the
set serves exactly one journal on its publisher's own platform), green_scrape as the template, checkpoint NULL so the
first daily harvest walks the whole set. Settings copied at run time from template endpoint i4koy7u1a37pd6b90zib
(Biblioteka Nauki journal set, #2553 / DDH mint). The journals' OA flags are posted as users-api curations afterwards
(#1224 pattern), not here.

Guards (any failure = STOP, nothing written): a source already owns one of the ISSNs; the (pmh_url, pmh_set) pair or
the endpoint id exists. Note: an older set-less row for PoPuPS (fcl7p8jj2ojsk7layyhq, https://popups.uliege.be/oai, source
S7407055393) has never finished a harvest (error: failed after 3 retries), so these set rows overlap no harvested record.

    python handoff/oxjob2598-reperes-mint-2026-12-14.py [--execute]
Receipt: handoff/oxjob2598-reperes-mint-2026-12-14-receipt.json (source ids, endpoint ids).
Revert: before the next daily harvest (~10:00 UTC): DELETE FROM oai_pmh_endpoint WHERE id IN (<receipt endpoints>);
DELETE FROM source_issn WHERE source_id IN (<receipt sources>); DELETE FROM sources WHERE id IN (<receipt sources>).
After a harvest: UPDATE oai_pmh_endpoint SET status = 'inactive' WHERE id IN (...), and deny their records by endpoint in
openalex.works.location_denylist.
"""
import json
import os
import random
import string
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402
from db import engine  # noqa: E402
from sources_lib import MatchContext, mint_source  # noqa: E402

EXECUTE = "--execute" in sys.argv
MANIFEST = os.path.join(HERE, "oxjob2598-reperes-mint-2026-12-14.json")
RECEIPT = os.path.join(HERE, "oxjob2598-reperes-mint-2026-12-14-receipt.json")
TEMPLATE_ENDPOINT = "i4koy7u1a37pd6b90zib"
R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 2598, "journals": []}


class DryRun(Exception):
    pass


def new_endpoint_id(conn):
    while True:
        e = "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(20))
        if not conn.execute(text("SELECT 1 FROM oai_pmh_endpoint WHERE id = :id"), {"id": e}).fetchone():
            return e


try:
    with engine.begin() as c:
        t = c.execute(text("SELECT metadata_prefix, green_scrape, ready_to_run, in_walden, is_journal_host, status "
                           "FROM oai_pmh_endpoint WHERE id = :id"), {"id": TEMPLATE_ENDPOINT}).mappings().one()
        assert t["status"] == "active" and t["is_journal_host"] and t["ready_to_run"] and t["in_walden"], dict(t)
        ctx = MatchContext(c)
        for j in json.load(open(MANIFEST)):
            owned = [i for i in j["issns"] if i in ctx.issn_to_sid]
            if owned:
                raise SystemExit(f"STOP: {j['display_name']!r} ISSN(s) {owned} already owned by "
                                 f"{[ctx.issn_to_sid[i] for i in owned]}; rolled back")
            if c.execute(text("SELECT 1 FROM oai_pmh_endpoint WHERE pmh_url = :u AND pmh_set = :s"),
                         {"u": j["pmh_url"], "s": j["pmh_set"]}).fetchone():
                raise SystemExit(f"STOP: feed {j['pmh_url']} set {j['pmh_set']} already registered; rolled back")
            sid = mint_source(c, ctx, j["display_name"], "journal", issns=j["issns"], publisher=j["publisher"],
                              homepage_url=j["homepage_url"], country_code=j["country_code"])
            e = new_endpoint_id(c)
            c.execute(text("INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, "
                           "status, source_id, is_journal_host, green_scrape, most_recent_date_harvested, rand) "
                           "VALUES (:id, :u, :s, :mp, :rr, :iw, 'active', :sid, true, :gs, NULL, random())"),
                      {"id": e, "u": j["pmh_url"], "s": j["pmh_set"], "mp": t["metadata_prefix"], "rr": t["ready_to_run"],
                       "iw": t["in_walden"], "sid": sid, "gs": t["green_scrape"]})
            back = c.execute(text("SELECT s.id, s.display_name, s.issns, e.pmh_set, e.is_journal_host FROM sources s "
                                  "JOIN oai_pmh_endpoint e ON e.source_id = s.id WHERE e.id = :e"), {"e": e}).mappings().one()
            assert back["pmh_set"] == j["pmh_set"] and back["is_journal_host"], dict(back)
            R["journals"].append({"revue": j["revue"], "source_id": sid, "endpoint_id": e, "display_name": j["display_name"],
                                  "issns": j["issns"], "pmh_url": j["pmh_url"], "pmh_set": j["pmh_set"], "oa_from": j["oa_from"]})
            print(f"MINTED S{sid} {j['display_name']!r} {j['issns']} + endpoint {e} [{j['pmh_set']}]")
        if not EXECUTE:
            raise DryRun()
    json.dump(R, open(RECEIPT, "w"), ensure_ascii=False, indent=1)
    print("COMMITTED; RECEIPT", RECEIPT)
except DryRun:
    print("DRY RUN: rolled back")
