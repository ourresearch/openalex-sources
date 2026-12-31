"""A country for 11455 journals that have none (oxjob #4196, 30 Dec 2026). Third fill of its kind, after #2185 (DOAJ) and
#2208 / #2513 (the publisher's other titles).

Why: 45,767 journals with works have no country, BMJ and Physics Letters A among them, so country, continent and global
south filters on sources miss them. Definition, unchanged (jobs/doaj.py fill_country): a journal's country is its home
country, typically its publisher's.

What: open registers name the country, joined by ISSN: Wikidata's country of origin, the ISSN Centre's open access list (posted
by Maddi et al., zenodo 14389358), the US National Library of Medicine's catalogue (only as a second witness). On journals whose
country we already hold they agree 97.0-99.6%. Left out: any conflict between them, DOAJ journals (#2185 held those),
data/host_country_holds.csv, 24 marked 'International organization', a publisher in another country, 80%+ of authors in one other country.
Blind check (100 random journals, home country found by web search without seeing ours; bar 95%, set first): 100 of 100.
Works don't store a source's country (the API joins it at query time): 0 works re-stamped.

Only a NULL country_code is filled, and only while the source still has the ISSN-L and publisher the list was made from.
A source with a country name but no code is left alone too.

Run from this checkout, dry run first:
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob4196-journal-country-2026-12-30.py [--execute]
Expect "countries: 11455 of 11455 written; skipped 0", or a few skipped because someone edited them since; under 98% it stops.
A second run after --execute stops and writes nothing.
Revert (only rows still carrying the code written here; the name only where this run filled it):
    ... handoff/oxjob4196-journal-country-2026-12-30.py --revert <receipt.json> [--execute]
"""
import csv
import hashlib
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402

EXECUTE = "--execute" in sys.argv
REVERT = sys.argv[sys.argv.index("--revert") + 1] if "--revert" in sys.argv else None
CSV = os.path.join(HERE, "oxjob4196-journal-country-2026-12-30.csv")
CSV_SHA256 = "3370cdfc669b822479728c24b45ca1572b07f5b3e33f9ce477e1a0aec76a34f1"
EXPECT = 11455
STAMP = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
RECEIPT = os.path.join(HERE, f"oxjob4196-journal-country-receipt-{STAMP}.json")
with open(os.path.join(os.path.dirname(HERE), "data", "iso3166_country_names.json"), encoding="utf-8") as f:
    NAMES = {code: name for name, code in json.load(f).items()}


def need(ok, why):
    if not ok:
        raise RuntimeError(f"stopped, nothing written: {why}")


conn = engine.connect()
tx = conn.begin()
try:
    if REVERT:
        rows = json.load(open(REVERT))["filled"]
        done = conn.execute(text(
            "UPDATE sources s SET country_code = NULL, country = CASE WHEN r.named AND s.country = r.name THEN NULL "
            "ELSE s.country END, updated_date = now() "
            "FROM jsonb_to_recordset(CAST(:rows AS JSONB)) AS r(id BIGINT, code TEXT, name TEXT, named BOOLEAN) "
            "WHERE s.id = r.id AND s.country_code = r.code RETURNING s.id"), {"rows": json.dumps(rows)}).fetchall()
        kept = sorted({r["id"] for r in rows} - {i for i, in done})
        print(f"revert: {len(done)} of {len(rows)} put back; {len(kept)} left alone (country changed since) {kept[:20]}")
    else:
        need(hashlib.sha256(open(CSV, "rb").read()).hexdigest() == CSV_SHA256, "the CSV is not the reviewed one")
        L = [{"id": int(r["source_id"]), "code": r["country_code"], "name": NAMES.get(r["country_code"]),
              "issn_l": r["issn_l"] or None, "publisher_id": int(r["publisher_id"]) if r["publisher_id"] else None}
             for r in csv.DictReader(open(CSV, encoding="utf-8"))]
        need(len(L) == len({r["id"] for r in L}) == EXPECT and all(r["name"] for r in L), "wrong list")
        done = conn.execute(text(
            "WITH v AS (SELECT * FROM jsonb_to_recordset(CAST(:rows AS JSONB)) "
            "           AS v(id BIGINT, code TEXT, name TEXT, issn_l TEXT, publisher_id BIGINT)), "
            "old AS (SELECT s.id, v.code, v.name, s.country IS NULL AS named FROM sources s JOIN v ON v.id = s.id "
            "        WHERE s.country_code IS NULL AND s.country IS NULL AND s.type = 'journal' AND s.issn_l IS NOT DISTINCT FROM v.issn_l "
            "          AND s.publisher_id IS NOT DISTINCT FROM v.publisher_id ORDER BY s.id FOR UPDATE OF s) "
            "UPDATE sources s SET country_code = old.code, country = COALESCE(s.country, old.name), updated_date = now() "
            "FROM old WHERE s.id = old.id RETURNING s.id, old.code, old.name, old.named"), {"rows": json.dumps(L)}).fetchall()
        filled = [{"id": r.id, "code": r.code, "name": r.name, "named": r.named} for r in done]
        skipped = sorted({r["id"] for r in L} - {r["id"] for r in filled})
        print(f"countries: {len(filled)} of {len(L)} written; skipped {len(skipped)} {skipped[:20]}")
        print("top codes:", Counter(r["code"] for r in filled).most_common(8))
        print("country name already there:", sum(not r["named"] for r in filled))
        need(len(filled) >= 0.98 * EXPECT, "too many rows changed since the list was made (or it already ran)")
        if EXECUTE:  # the undo record is on disk before the commit
            with open(RECEIPT, "w") as f:
                json.dump({"run_at": STAMP, "job": "oxjob #4196 journal countries", "filled": filled, "skipped": skipped}, f)
                f.flush()
                os.fsync(f.fileno())
            print("receipt written:", RECEIPT)
    if EXECUTE:
        tx.commit()
        print("committed")
    else:
        tx.rollback()
        print("dry run: rolled back (pass --execute to write)")
except BaseException:
    if tx.is_active:
        tx.rollback()
    raise
finally:
    conn.close()
