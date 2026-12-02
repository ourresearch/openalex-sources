"""oxjob #1410 (support problem worker #2363, off-desk lane #2263), 1 Dec 2026: register SciELO Bolivia's OAI feed.

Why: DOI-less articles in SciELO Bolivia's journals are missing from OpenAlex (#1410, TICKETS.md). They are in SciELO
Bolivia's open OAI-PMH feed (oai_dc: title, creator, date, the scielo.php landing page, openAccess), and no SciELO
Bolivia record has ever been harvested: openalex.repo.native_id_to_endpoint_id holds none of its ids, and no source
carries 'SciELO Bolivia' (sources?search=SciELO%20Bolivia -> 0).
Precedent: the other SciELO national sites are registered the same way, one whole-site endpoint (no set,
is_journal_host false) bound to a repository source: SciELO Colombia endpoint 1c3a3466c4c46353123 -> S7407064115
(9,357 records in repo_items, first harvest 2 Sep 2026; it mints DOI-less works, e.g. W7205137120), SciELO Spain
5a892bb39d12298a27d -> S4306402135, SciELO Brazil (FAPESP) 6139ccbd634576da38e -> S4306402308. Size: 13,870 records in 43
journal sets (#1410 work/scielo_bolivia_feed_2026-12-01.json, ListIdentifiers per set, 1 Dec); pre-clear ~16,700.

What it does, in ONE transaction (dry run by default, rolled back):
  1. Template: SciELO Colombia's endpoint 1c3a3466c4c46353123 (guards: bound to 7407064115, active, no set,
     is_journal_host false, pmh_url on scielo.org.co). Copies metadata_prefix, ready_to_run, in_walden, green_scrape.
  2. STOP if any endpoint row already has pmh_url on scielo.org.bo (then find out why it never harvested; hand back).
  3. Source: reuse a repository source whose homepage is on scielo.org.bo or whose name starts 'SciELO Bolivia'
     (exactly one, type repository), else mint 'SciELO Bolivia - Scientific Electronic Library Online' (the feed's
     Identify name), type repository, homepage http://www.scielo.org.bo/, country BO, is_oa false (as SciELO
     Colombia: each record's own openAccess flag decides each copy), no institution.
  4. Insert endpoint ENDPOINT_ID: pmh_url http://www.scielo.org.bo/oai/scielo-oai.php, pmh_set NULL, status active,
     is_journal_host false, most_recent_date_harvested SEED = 2015-06-21 (the first run sends from=2015-06-20).

Changed on desk 2 Dec 2026 (apply lane) from the off-desk package, which never wrote anything:
  a. The reuse query looks at repository sources only. It matched 6 SciELO Bolivia JOURNAL sources by homepage and
     stopped the 1 Dec dry run.
  b. The checkpoint is seeded instead of NULL. With NULL, openalex-ingest walks the feed undated and saves no
     checkpoint until that walk completes; this feed's undated ListRecords answers HTTP 500 after ~1,170 records
     (token HR__S1012-29662014000200005, seen twice on 2 Dec), so every daily run would have died there. Dated ListRecords windows page in date order (DTH__ tokens), so a run checkpoints as it goes. Walked by
     year on 2 Dec: every year clean except two bad pages, at datestamps 2011-02-04 and 2015-05-21 to mid-June 2015
     (500 on every start date 2015-05-22 .. 2015-06-15; 2015-06-20 answers 200), so the seed sits just after them.
     Left out: records stamped before 20 Jun 2015, about 2,800 of 13,870; #1410's Handoff has the routes for them.

Run on desk from the openalex-sources checkout (lanes_registry login, rows only):
    cp <this file> ~/ox/openalex-sources/handoff/ && cd ~/ox/openalex-sources && \
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py \
        handoff/oxjob1410-scielo-bolivia-feed-2026-12-01.py [--execute]
Night: the next daily harvest (~10:00 UTC) walks the feed; repo_items loads ~18:10 UTC; it rides that night's End 2 End.
Pre-clear: records walked x 1.2 if the night's line doesn't cover it (`preclear_e2e.py --list`).
Watch: the feed answers HTTP 500 on one resumption token (see the JSON's errors); if the first harvest stalls there,
the per-journal-set route (one endpoint per set, Biblioteka Nauki pattern, oxjob2553) is the fallback.
Revert (from the receipt): before the first harvest: DELETE FROM oai_pmh_endpoint WHERE id = ENDPOINT_ID; and
DELETE FROM sources WHERE id = <minted id> if minted and nothing else is bound. After a harvest: UPDATE
oai_pmh_endpoint SET status = 'inactive' WHERE id = ENDPOINT_ID, and add its records to
openalex.works.location_denylist by endpoint (works whose only location is denied drop with it).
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
JOB = 1410
TICKETS = [25736]
WHY = "reversible registry row, revert written; same pattern as the SciELO Colombia/Spain/Brazil feeds (oxjob #1410)"
TEMPLATE_ENDPOINT = "1c3a3466c4c46353123"   # SciELO Colombia
TEMPLATE_SOURCE = 7407064115
ENDPOINT_ID = "k58tdummtaphqn33ghn2"
PMH_URL = "http://www.scielo.org.bo/oai/scielo-oai.php"
NAME = "SciELO Bolivia - Scientific Electronic Library Online"
HOMEPAGE = "http://www.scielo.org.bo/"
SEED = datetime(2015, 6, 21)  # run_start = the day before: from=2015-06-20, just after the feed's last broken page
RECEIPT_PATH = os.path.join(HERE, "oxjob1410-scielo-bolivia-feed-2026-12-01-receipt.json")

R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": JOB, "tickets": TICKETS,
     "why": WHY, "template": None, "source": None, "minted_source": False, "endpoint": None, "revert": []}


class DryRun(Exception):
    pass


def js(row):
    return {k: (None if v is None else v if isinstance(v, (bool, int)) else str(v)) for k, v in dict(row).items()}


try:
    with engine.begin() as c:
        t = c.execute(text("SELECT pmh_url, pmh_set, metadata_prefix, green_scrape, is_journal_host, in_walden, "
                           "ready_to_run, status, source_id FROM oai_pmh_endpoint WHERE id = :id"),
                      {"id": TEMPLATE_ENDPOINT}).mappings().one()
        assert str(t["source_id"]) == str(TEMPLATE_SOURCE) and "scielo.org.co" in (t["pmh_url"] or ""), dict(t)
        assert t["status"] == "active" and not t["pmh_set"] and not t["is_journal_host"], dict(t)
        R["template"] = js(t)
        print(f"TEMPLATE {TEMPLATE_ENDPOINT}: {R['template']}")

        already = c.execute(text("SELECT id, pmh_url, pmh_set, status, source_id FROM oai_pmh_endpoint "
                                 "WHERE pmh_url ILIKE '%scielo.org.bo%' OR id = :id"), {"id": ENDPOINT_ID}).fetchall()
        if already:
            raise SystemExit(f"STOP: a scielo.org.bo endpoint (or id {ENDPOINT_ID}) exists {already}; rolled back. "
                             "Find out why it never harvested; hand back to #1410.")

        cands = c.execute(text("SELECT id, display_name, type, homepage_url, country_code, is_oa FROM sources "
                               "WHERE type = 'repository' AND (homepage_url ILIKE '%scielo.org.bo%' "
                               "OR display_name ILIKE 'SciELO Bolivia%') "
                               "ORDER BY id")).mappings().all()
        if cands:
            assert len(cands) == 1 and cands[0]["type"] == "repository", f"look first: {[js(x) for x in cands]}"
            src = js(cands[0])
            print(f"REUSE source {src['id']} {src['display_name']!r}")
        else:
            src = js(c.execute(text(
                "INSERT INTO sources (display_name, type, homepage_url, country_code, is_oa) "
                "VALUES (:n, 'repository', :h, 'BO', false) "
                "RETURNING id, display_name, type, homepage_url, country_code, is_oa"),
                {"n": NAME, "h": HOMEPAGE}).mappings().one())
            R["minted_source"] = True
            print(f"MINTED source {src['id']} {NAME!r} (repository, BO)")
        R["source"] = src
        sid = int(src["id"])

        c.execute(text("INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, "
                       "status, source_id, is_journal_host, green_scrape, most_recent_date_harvested, rand) "
                       "VALUES (:id, :u, NULL, :mp, :rr, :iw, 'active', :sid, false, :gs, :seed, random())"),
                  {"id": ENDPOINT_ID, "u": PMH_URL, "mp": t["metadata_prefix"], "rr": t["ready_to_run"],
                   "iw": t["in_walden"], "sid": sid, "gs": t["green_scrape"], "seed": SEED})
        back = c.execute(text("SELECT id, pmh_url, pmh_set, status, source_id, is_journal_host, metadata_prefix, "
                              "ready_to_run, in_walden, green_scrape, most_recent_date_harvested "
                              "FROM oai_pmh_endpoint WHERE id = :id"), {"id": ENDPOINT_ID}).mappings().one()
        assert back["pmh_set"] is None and back["status"] == "active" and int(back["source_id"]) == sid \
            and not back["is_journal_host"] and back["most_recent_date_harvested"] == SEED, dict(back)
        R["endpoint"] = js(back)
        print(f"REGISTERED {ENDPOINT_ID} {PMH_URL} (no set) -> S{sid}")
        R["revert"] = [f"DELETE FROM oai_pmh_endpoint WHERE id = '{ENDPOINT_ID}';  -- before the first harvest"]
        if R["minted_source"]:
            R["revert"].append(f"DELETE FROM sources WHERE id = {sid};  -- only if nothing else is bound to it")
        R["revert"].append(f"after a harvest: UPDATE oai_pmh_endpoint SET status = 'inactive' WHERE id = '{ENDPOINT_ID}'; "
                           "plus location_denylist rows by endpoint")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
    with open(RECEIPT_PATH, "w") as f:
        json.dump(R, f, indent=1, ensure_ascii=False)
except DryRun:
    print("DRY RUN: rolled back")
print("RECEIPT")
print(json.dumps(R, indent=1, ensure_ascii=False))
