"""oxjob #1899 (one support system #2363, problem worker run-684ae9ac601344b0, off desk 31 Dec 2026), ZD 31842 ask 2 (the
ticket worker's step): S32498267 'Journal of Applied Linguistics' pools two journals with the same title.

  UK journal, keeps S32498267: Journal of Applied Linguistics, ISSN 1479-7887 (the record's ISSN-L) + 1743-1743. ISSN Portal
  (read 31 Dec 14:1x CT, no key): both Country UNITED KINGDOM. On the record: Equinox's 10.1558 DOIs (33 primary, 34 more whose
  primary is S4210231479), plus MAG-era works (ERIC 1985-87, AUTH Thessaloniki, jal.iaut.ac.ir). Nothing else on it changes
  here: its homepage (jals.aliabadiau.ac.ir), host P4310319109 and GB are out of this step (leads in #1899's Handoff).
  Indonesian journal, minted here: Journal of Applied Linguistics (JoAL), p-ISSN 2809-1914, e-ISSN 2809-1922, published by the
  English Lecturers and Teachers Association (ELTA), Jl. M. Idris No. 45 B, Medan; https://journal.eltaorganization.org/index.php/joal
  (read 31 Dec: 'e-ISSN 2809 - 1922 p-ISSN 2809 - 1914 Published By : English Lecturers and Teachers Association (ELTA)';
  'Journal of Applied Linguistics (JoAL) first launching is published in July 2021 by ... ELTA Medan- Indonesia'; its Open
  Access Policy page: 'immediate open access', CC BY-SA 4.0). ISSN Portal: 2809-1914 and 2809-1922 Country INDONESIA (the ticket
  worker read ISSN-L 2809-1922 and key title 'Journal of Applied Linguistics (Medan)'). Crossref /journals/2809-1922 (read 31 Dec):
  publisher 'Yayasan Penelitian dan Inovasi Sumatera' (member 30459, prefix 10.52622), 149 DOIs. On the record: 132 works, every
  one a 10.52622/joal.* DOI (2021-2026, all diamond), whose Crossref records carry 2809-1914/2809-1922; they bind by Crossref ISSN,
  so they follow the two ISSNs to the new source on the night (as Folia's on 27 Dec and JoVE's on 26 Dec did).
  Which journal keeps the id: the one holding the record's ISSN-L (1479-7887), as in the Folia and JoVE moves.

What it does, ONE transaction, dry run by default (--execute to commit):
  1. Guards: S32498267 is 'Journal of Applied Linguistics' with issn_l 1479-7887 and exactly the ISSNs {1479-7887, 1743-1743,
     2809-1914, 2809-1922}; no other source has that exact name; no source has the JoAL homepage.
  2. Detach 2809-1914 and 2809-1922 from S32498267 (DELETE 2 source_issn rows; re-derive its issns cache) and drop its
     alternate title 'JoAL' (the Medan journal's abbreviation). Its issn_l stays 1479-7887.
  3. Mint 'Journal of Applied Linguistics' (journal, ID, Indonesia, publisher text 'English Lecturers and Teachers Association
     (ELTA)', no host: no OpenAlex publisher record exists for ELTA or for the Crossref member, as for its sister journals on the
     same platform, S4220651366 and S4387291029, host null; homepage https://journal.eltaorganization.org/index.php/joal;
     alternate_titles ['JoAL', 'Journal of Applied Linguistics (Medan)']) holding 2809-1922 (issn_l) and 2809-1914.
  4. Re-derive, for these two rows only and with the registry's own code, what the split changes: listed_in (sinta-s4 follows
     the ISSNs), is_ojs, the OA flags (jobs.apply_oa_flags.apply scoped to the two ids) and is_oa (recompute_is_oa's formula).
     Without it the mint reads is_oa false and no listed_in until the weekly jobs run, and its 132 diamond works would read
     not-OA for days. The receipt shows each flag before and after. If the mint's is_oa comes out false (the OA tables hold
     neither ISSN), work/curations_planned_after_joal_mint.json is posted once the mint is public.
  Policy: the ISSN Portal decides what an ISSN is; D5 (RULINGS § 3 Coverage: a venue a third party confirms gets its own source);
  D12/D43 for the host (none minted: publisher mints are desk's, and not asked). Same steps as the Folia split (26 Dec, 30434).

Revert (receipt names the minted id and S32498267's before row): work/revert_2026-12-31_joal_split.sql.txt.
Run on desk:  cp <this file> ~/ox/openalex-sources/handoff/oxjob1899-joal-split-2026-12-31.py && cd ~/ox/openalex-sources &&
  python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1899-joal-split-2026-12-31.py [--execute]
Save the JSON after RECEIPT as handoff/oxjob1899-joal-split-2026-12-31-receipt.json and in #1899's work/.
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402
from db import engine  # noqa: E402
from sources_lib import insert_issns, sync_issn_l_flags  # noqa: E402
from jobs.apply_oa_flags import apply as apply_oa_flags, PUBLISHER_OA_RULE  # noqa: E402,F401

EXECUTE = "--execute" in sys.argv
OLD = 32498267
OLD_NAME = "Journal of Applied Linguistics"
OLD_ISSN_L = "1479-7887"
KEEP = {"1479-7887", "1743-1743"}
MOVE = ["2809-1922", "2809-1914"]
OLD_ALT_DROP = "JoAL"
NEW = dict(display_name="Journal of Applied Linguistics", type="journal", issn_l="2809-1922",
           publisher="English Lecturers and Teachers Association (ELTA)",
           homepage_url="https://journal.eltaorganization.org/index.php/joal", country_code="ID", country="Indonesia",
           alternate_titles=["JoAL", "Journal of Applied Linguistics (Medan)"])
COLS = ("id, display_name, type, issn_l, issns, publisher_id, publisher, institution_id, homepage_url, country_code, country, "
        "alternate_titles, override_timestamp, listed_in, is_ojs, is_oa, is_in_doaj, is_oa_high_oa_rate, high_oa_rate_start_year, "
        "is_fully_open_in_jstage, is_in_scielo")


class DryRun(Exception):
    pass


def row(conn, sid):
    r = conn.execute(text(f"SELECT {COLS} FROM sources WHERE id = :id"), {"id": sid}).mappings().fetchone()
    return None if r is None else {k: (None if v is None else (v if isinstance(v, (int, list, bool)) else str(v))) for k, v in r.items()}


def scoped_listed_in(conn, ids):
    """sources_lib.recompute_listed_in's query, limited to these rows."""
    return conn.execute(text("""
        WITH file_lists AS (
            SELECT si.source_id, ARRAY_AGG(DISTINCT m.list_id) AS ids
            FROM source_issn si JOIN source_list_member m ON m.issn = si.issn AND m.active
            WHERE si.source_id = ANY(:ids) GROUP BY si.source_id
        ), computed AS (
            SELECT s.id, (SELECT ARRAY_AGG(DISTINCT x ORDER BY x) FROM UNNEST(
                       ARRAY_REMOVE(ARRAY[CASE WHEN s.is_core THEN 'cwts-core' END,
                                          CASE WHEN s.is_in_doaj THEN 'doaj' END], NULL) || COALESCE(f.ids, '{}')) AS x) AS v
            FROM sources s LEFT JOIN file_lists f ON f.source_id = s.id WHERE s.id = ANY(:ids)
        )
        UPDATE sources s SET listed_in = c.v FROM computed c WHERE c.id = s.id AND s.listed_in IS DISTINCT FROM c.v
    """), {"ids": ids}).rowcount


def scoped_is_ojs(conn, ids):
    """sources_lib.recompute_is_ojs's rule (any ISSN in ojs_beacon_issn), limited to these rows; left alone while the
    beacon table is empty, as recompute_is_ojs does."""
    if not conn.execute(text("SELECT 1 FROM ojs_beacon_issn LIMIT 1")).first():
        return "ojs_beacon_issn empty: is_ojs left as is"
    return conn.execute(text("""
        UPDATE sources s SET is_ojs = EXISTS (SELECT 1 FROM source_issn si JOIN ojs_beacon_issn b ON b.issn = si.issn
                                              WHERE si.source_id = s.id)
        WHERE s.id = ANY(:ids) AND s.is_ojs IS DISTINCT FROM EXISTS (
            SELECT 1 FROM source_issn si JOIN ojs_beacon_issn b ON b.issn = si.issn WHERE si.source_id = s.id)
    """), {"ids": ids}).rowcount


def scoped_is_oa(conn, ids):
    """sources_lib.recompute_is_oa's formula, limited to these rows."""
    return conn.execute(text("""
        UPDATE sources SET is_oa = (COALESCE(is_in_doaj, FALSE) OR COALESCE(is_fully_open_in_jstage, FALSE)
                                    OR COALESCE(is_in_scielo, FALSE) OR COALESCE(is_oa_high_oa_rate, FALSE)),
                           updated_date = now()
        WHERE id = ANY(:ids) AND is_oa IS DISTINCT FROM (COALESCE(is_in_doaj, FALSE) OR COALESCE(is_fully_open_in_jstage, FALSE)
                                    OR COALESCE(is_in_scielo, FALSE) OR COALESCE(is_oa_high_oa_rate, FALSE))
    """), {"ids": ids}).rowcount


receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 1899, "tickets": [31842],
           "before": {}, "after": {}, "minted": None, "derived": {}}
try:
    with engine.begin() as conn:
        old = row(conn, OLD)
        receipt["before"][str(OLD)] = old
        assert old is not None, "S32498267 missing"
        assert old["display_name"] == OLD_NAME, f"identity: {old['display_name']!r}"
        assert old["issn_l"] == OLD_ISSN_L, f"issn_l {old['issn_l']!r}"
        own = {r[0] for r in conn.execute(text("SELECT issn FROM source_issn WHERE source_id = :id FOR UPDATE"), {"id": OLD})}
        assert own == KEEP | set(MOVE), f"S32498267 ISSNs {sorted(own)}, expected {sorted(KEEP | set(MOVE))}"
        clash = conn.execute(text("SELECT id FROM sources WHERE (lower(display_name) = lower(:n) OR "
                                  "lower(rtrim(homepage_url, '/')) LIKE '%eltaorganization.org/index.php/joal') AND id <> :old"),
                             {"n": NEW["display_name"], "old": OLD}).fetchall()
        assert not clash, f"another source already has the new name or homepage (a re-run?): {clash}"
        n = conn.execute(text("DELETE FROM source_issn WHERE source_id = :id AND issn = ANY(:i) AND NOT is_issn_l"),
                         {"id": OLD, "i": MOVE}).rowcount
        assert n == 2, f"detach rowcount {n}"
        sync_issn_l_flags(conn, OLD)
        alts = [t for t in (old["alternate_titles"] or []) if (t or "").strip().lower() != OLD_ALT_DROP.lower()]
        conn.execute(text("UPDATE sources SET alternate_titles = CAST(:a AS JSONB), updated_date = now() WHERE id = :id"),
                     {"a": json.dumps(alts, ensure_ascii=False), "id": OLD})
        held = conn.execute(text("SELECT issn, source_id FROM source_issn WHERE issn = ANY(:i)"), {"i": MOVE}).fetchall()
        assert not held, f"still held: {held}"
        sid = conn.execute(text(
            "INSERT INTO sources (display_name, type, publisher, homepage_url, country_code, country, is_oa, alternate_titles) "
            "VALUES (:dn, :t, :pub, :url, :cc, :co, FALSE, CAST(:alt AS JSONB)) RETURNING id"),
            {"dn": NEW["display_name"], "t": NEW["type"], "pub": NEW["publisher"], "url": NEW["homepage_url"],
             "cc": NEW["country_code"], "co": NEW["country"],
             "alt": json.dumps(NEW["alternate_titles"], ensure_ascii=False)}).scalar()
        insert_issns(conn, sid, MOVE, NEW["issn_l"])
        receipt["minted"] = sid
        ids = [OLD, sid]
        receipt["derived"]["listed_in_rows"] = scoped_listed_in(conn, ids)
        receipt["derived"]["is_ojs_rows"] = scoped_is_ojs(conn, ids)
        receipt["derived"]["oa_flag_rows"] = apply_oa_flags(conn, source_ids=ids)
        receipt["derived"]["is_oa_rows"] = scoped_is_oa(conn, ids)
        receipt["after"][str(OLD)] = row(conn, OLD)
        receipt["after"][str(sid)] = row(conn, sid)
        a_old, a_new = receipt["after"][str(OLD)], receipt["after"][str(sid)]
        assert sorted(a_old["issns"]) == sorted(KEEP) and a_old["issn_l"] == OLD_ISSN_L, a_old
        assert a_old["display_name"] == OLD_NAME and a_old["publisher_id"] == old["publisher_id"], a_old
        assert a_old["homepage_url"] == old["homepage_url"] and a_old["country_code"] == old["country_code"], a_old
        assert sorted(a_new["issns"]) == sorted(MOVE) and a_new["issn_l"] == NEW["issn_l"], a_new
        assert a_new["publisher_id"] is None and a_new["institution_id"] is None, a_new
        receipt["mint_is_oa"] = a_new["is_oa"]
        if not a_new["is_oa"]:
            receipt["note"] = ("mint is_oa false: the OA tables hold neither 2809 ISSN; post work/curations_planned_after_joal_mint.json "
                               "once the mint is public")
        print(f"S{OLD}: ISSNs {sorted(own)} -> {a_old['issns']}, alternate_titles {old['alternate_titles']} -> {a_old['alternate_titles']}, "
              f"listed_in {old['listed_in']} -> {a_old['listed_in']}, is_oa {old['is_oa']} -> {a_old['is_oa']}, is_ojs {old['is_ojs']} -> "
              f"{a_old['is_ojs']}; minted S{sid} {NEW['display_name']!r} with {a_new['issns']} (issn_l {a_new['issn_l']}), "
              f"listed_in {a_new['listed_in']}, is_oa {a_new['is_oa']}, is_ojs {a_new['is_ojs']}; derived {receipt['derived']}")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT")
print(json.dumps(receipt, ensure_ascii=False, default=str))
