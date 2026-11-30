"""oxjob #2553 (support factory #2254), off-desk lane #2263, 30 Nov 2026: Biblioteka Nauki PILOT, 7 journal sets.

Why: yadda.icm.edu.pl (ICM's BazTech/AGRO/BazEkon/CEJSH/PSJD host) answers 404 since mid-Nov 2026; its full-text
articles moved to Biblioteka Nauki (bibliotekanauki.pl, also ICM; 646,881 articles). openalex_works 30 Nov: 702,142
visible works are closed and their ONLY copies are dead yadda / infona.pl BazTech records (#2553 work/
class_size_2026-11-30.md). Biblioteka Nauki's own OAI feed is not harvested except 5 journal sets registered one by one
(DDH mint 22 Oct, handoff/ddh-mint-2026-10-22.py: e.g. Didaskalia set 1221 -> S7407089961, 685 works, all is_oa,
publishedVersion, 66 joined to MAG works). Rule: D9 (#952, 17 Nov): a moved repository's records follow it to the new
home; the README of #2553 and the national-homes survey (#mag-only-works-find-another-source, homes_national
2026-11-23 row 'yadda / CEJSH') name this job for the Biblioteka Nauki harvest.

What this registers: one oai_pmh_endpoint row per Biblioteka Nauki journal set (pmh_set = BN journal id), same settings
as the DDH mint's BN rows (copied at run time from template endpoint i4koy7u1a37pd6b90zib, Didaskalia): pmh_url
https://bibliotekanauki.pl/api/oai/articles, oai_dc, ready_to_run, in_walden, green_scrape, is_journal_host = true
(each set serves exactly one journal, migration 042's condition), checkpoint NULL (first harvest walks the whole set;
BN datestamps are migration/update dates 2020-2026, so a date window would not help). No source is minted: each set is
bound to the journal's existing OpenAlex source, matched by ISSN on the live API 30 Nov (#2553 work/
bn_journal_map_2026-11-30.json: 1,447 of 1,803 BN journals map to exactly one source), except Geodezja (below).

Pilot sets (BN id, journal, OpenAlex source, closed works whose only copy is dead yadda, BN coverage years, sampled share
of those dead-copy works found on Biblioteka Nauki by title 30 Nov, #2553 work/pilot_sample_bn_2026-11-30.json):
   277 Geodezja (AGH)                 -> S2764669602 GaEE*      (177 left after 30 Nov curations)  2005-2006  ZD 5210
   373 Geomatics and Env. Engineering -> S2764669602 GaEE        (3; 161 curated 21 Nov)           2007-2026  ZD 5210
  1193 Zeszyty Problemowe PNR         -> S4210201658             4,816                             1988-2020   9/20
   207 Pomiary Automatyka Kontrola    -> S4306522812             3,825                             1998-2014  17/20
  1194 Sylwan                         -> S47857099               2,768                             1820-2020  18/20
   297 Inzynieria Rolnicza            -> S4210223152             2,314                             2005-2013  17/20
   315 Autobusy                       -> S4306503848             2,505                             2008-2019  19/20
  * Geodezja (ISSN 1234-6608, ceased 2006) has no source of its own: OpenAlex files its MAG records under GaEE, whose
    alternate title is 'Geodezja / Akademia Gorniczo-Hutnicza'; GaEE's publisher (AGH) says GaEE continues its topics.
    So set 277 binds to S2764669602, where its works already are.
Expected: ~12,000 of the ~16,200 dead-copy works on these 5 journals gain an open Biblioteka Nauki location (80/100
sampled were on BN), plus GaEE's/Geodezja's BN copies natively (the 30 Nov location curations stay valid: same URL).
Records: BN gives no completeListSize; walked by ListIdentifiers 30 Nov (#2553 work/bn_pilot_counts_2026-11-30.json):
277: 86, 373: 636, 1193: 5,169, 207: 3,430, 1194: 7,878, 297: 2,707, 315: 3,570 = 23,476 records (~1-2 s a 20-record page
from the cloud: Sylwan took 13 min). Pre-clear x1.2 = 28,200.

Pilot's check (the next step, after the night the records ride): per set, records in openalex.repo.repo_items
(repository_id = the endpoint id) = the walked count; joined vs minted: of the works carrying a location from these
endpoints, how many also carry a mag/crossref location (joined) vs only this endpoint (new); each source's works_count
must not jump by more than its minted share (duplicate check, #2026); dead-copy-only closed works on the 6 sources drop
by >= 70% of the sampled expectation. Only then the next wave (the remaining ~740 BN journals with dead-copy works).

Gate (desk): (a) none of these (pmh_url, pmh_set) rows exist (the script checks; any active row on the same host
without a set = a whole-install harvest = STOP and hand back, RUNBOOK step 4); (b) each source id still resolves to itself
on the live API (checked 30 Nov; this login can't see merge_into_id).

Tested 30 Nov on SQLite with sqlalchemy 2.1 (ILIKE -> LIKE in the test copy only): dry run rolls back, --execute
registers 7/7 with checkpoint NULL and is_journal_host true, a second run STOPs on the existing ids.

Run on desk (lanes_registry login, rows only):
    cp <this file> ~/ox/openalex-sources/handoff/ && cd ~/ox/openalex-sources && \
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py \
        handoff/oxjob2553-bibliotekanauki-pilot-2026-11-30.py [--execute]
Night: the next daily harvest (~10:00 UTC) walks the 7 sets; repo_items loads ~18:10 UTC; they ride that night's End 2 End.
Pre-clear: (walked records) x 1.2 on that night if its line doesn't cover it (`preclear_e2e.py --list`).
Revert (from the receipt): before the next daily harvest: DELETE FROM oai_pmh_endpoint WHERE id IN (<receipt endpoints>).
After a harvest: UPDATE oai_pmh_endpoint SET status = 'inactive' WHERE id IN (...), and add their records to
openalex.works.location_denylist by endpoint (hides the locations; works whose only location is denied drop with it).
"""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EXECUTE = "--execute" in sys.argv
JOB = 2553
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql://", 1), future=True)
R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": JOB, "ticket": 5210, "wave": "pilot",
     "template": None, "endpoints": [], "skipped": []}

TEMPLATE_ENDPOINT = "i4koy7u1a37pd6b90zib"   # Didaskalia. Gazeta Teatralna, BN set 1221 (DDH mint 22 Oct)
TEMPLATE_SOURCE = 7407089961
BN_URL = "https://bibliotekanauki.pl/api/oai/articles"

# (BN journal id = OAI set, fixed endpoint id, OpenAlex source id, journal name for the receipt)
PILOT = [
    ("277", "2v8bh655lqbbdk6qbze1", 2764669602, "Geodezja / Akademia Gorniczo-Hutnicza (filed under GaEE)"),
    ("373", "4of7ld3qf69z4eatvaf4", 2764669602, "Geomatics and Environmental Engineering"),
    ("1193", "9g73phosizz7enmkndbc", 4210201658, "Zeszyty Problemowe Postepow Nauk Rolniczych"),
    ("207", "lz4jjch0cv6g0anykege", 4306522812, "Pomiary Automatyka Kontrola"),
    ("1194", "cqauuuomopkdwdqu4m31", 47857099, "Sylwan"),
    ("297", "t4n5ofmt3z0bbsizh2y8", 4210223152, "Inzynieria Rolnicza / Agricultural Engineering"),
    ("315", "8jmka3pfipga35abyrc4", 4306503848, "Autobusy: technika, eksploatacja, systemy transportowe"),
]


class DryRun(Exception):
    pass


try:
    with engine.begin() as c:
        t = c.execute(text("SELECT pmh_url, pmh_set, metadata_prefix, green_scrape, is_journal_host, in_walden, "
                           "ready_to_run, status, source_id FROM oai_pmh_endpoint WHERE id = :id"),
                      {"id": TEMPLATE_ENDPOINT}).mappings().one()
        assert str(t["source_id"]) == str(TEMPLATE_SOURCE) and "bibliotekanauki.pl/api/oai/articles" in (t["pmh_url"] or ""), dict(t)
        assert t["status"] == "active" and t["is_journal_host"] and t["pmh_set"] == "1221", dict(t)
        assert t["metadata_prefix"] == "oai_dc" and t["ready_to_run"] and t["in_walden"], dict(t)
        R["template"] = {k: (None if v is None else str(v)) for k, v in t.items()}
        print(f"TEMPLATE {TEMPLATE_ENDPOINT}: {R['template']}")
        # a whole-install row (no set) on the host would overlap every set: stop (RUNBOOK step 4)
        whole = c.execute(text("SELECT id, pmh_url, status, source_id FROM oai_pmh_endpoint "
                               "WHERE pmh_url ILIKE '%bibliotekanauki.pl%' AND pmh_set IS NULL AND status = 'active'")).fetchall()
        if whole:
            raise SystemExit(f"STOP: a set-less Biblioteka Nauki endpoint exists {whole}; rolled back, hand back to #2553")
        existing = c.execute(text("SELECT id, pmh_set, status, source_id FROM oai_pmh_endpoint "
                                  "WHERE pmh_url ILIKE '%bibliotekanauki.pl%' ORDER BY pmh_set")).fetchall()
        R["bn_rows_before"] = [list(map(str, r)) for r in existing]
        print(f"BN rows before: {len(existing)} {R['bn_rows_before']}")
        for bn_set, e, sid, name in PILOT:
            if c.execute(text("SELECT 1 FROM oai_pmh_endpoint WHERE id = :id"), {"id": e}).fetchall():
                raise SystemExit(f"STOP: endpoint id {e} already exists; rolled back")
            clash = c.execute(text("SELECT id, status, source_id FROM oai_pmh_endpoint "
                                   "WHERE pmh_url ILIKE '%bibliotekanauki.pl%' AND pmh_set = :s"), {"s": bn_set}).fetchall()
            if clash:
                R["skipped"].append({"set": bn_set, "name": name, "rows": [list(map(str, r)) for r in clash]})
                print(f"SKIPPED set {bn_set} {name}: already registered {clash}")
                continue
            src = c.execute(text("SELECT id, display_name, type FROM sources WHERE id = :id"), {"id": sid}).mappings().one_or_none()
            assert src is not None and src["type"] == "journal", (sid, src)
            c.execute(text("INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, "
                           "status, source_id, is_journal_host, green_scrape, most_recent_date_harvested, rand) "
                           "VALUES (:id, :u, :s, :mp, :rr, :iw, 'active', :sid, true, :gs, NULL, random())"),
                      {"id": e, "u": t["pmh_url"], "s": bn_set, "mp": t["metadata_prefix"], "rr": t["ready_to_run"],
                       "iw": t["in_walden"], "sid": sid, "gs": t["green_scrape"]})
            back = c.execute(text("SELECT pmh_set, status, source_id, is_journal_host, most_recent_date_harvested "
                                  "FROM oai_pmh_endpoint WHERE id = :id"), {"id": e}).mappings().one()
            assert back["pmh_set"] == bn_set and back["status"] == "active" and str(back["source_id"]) == str(sid) \
                and back["is_journal_host"] and back["most_recent_date_harvested"] is None, dict(back)
            R["endpoints"].append({"endpoint_id": e, "pmh_url": t["pmh_url"], "pmh_set": bn_set, "source_id": sid,
                                   "source_name": src["display_name"], "journal": name})
            print(f"REGISTERED {e} {t['pmh_url']} [set {bn_set}] -> S{sid} {src['display_name']!r} ({name})")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN: rolled back")
print("RECEIPT")
print(json.dumps(R, indent=1, ensure_ascii=False))
