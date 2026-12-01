"""Registry fix for ZD 21929 on oxjob #1193 (folded into #1223), written off-desk 2026-12-01 14:50 CT (#2263, run-80fb20d95dbb42e8).

S2764668310 Population & Sociétés (INED) serves homepage https://www.ined.fr/fr/publications/population-et-societes,
a retired URL. The requester (filed 15 Jun 2026) gives the journal's current page:
https://www.ined.fr/fr/collection-publication/population-societes
  - Wayback CDX: the requested URL answered 200 on 2026-03-04, 04-13, 04-15 and 08-13, title "Population & Sociétés | INED".
  - The URL we serve has answered 301 since at least 2024-02 (May 2025 -> /fr/publications/editions/population-et-societes/,
    July 2026 -> .../population-et-societes/population-et-societes): it is a retired address.
  - Since about mid-October 2026 all of www.ined.fr (root included, old and new URL alike) answers 503 with INED's notice:
    "Les infrastructures de l'Ined ... sont indisponibles pour une période indéterminée" (container fetch 1 Dec 14:38 CT;
    Wayback 503 on 29 Nov). Holding the change protects nothing (the old URL is just as down); the new one is the page
    INED itself designates. Policy choice: follows RULINGS § 3 "Upstream is the source of truth" and D5's witness rule
    (the venue's own site is the authority on its details).
Sets: homepage_url only. Works are not re-stamped (a work's source object carries no homepage_url); /sources shows it
after the next Sync Sources (02:00 UTC from the 23:00 UTC registry mirror).

Run on desk (dry run by default; ONE transaction):
    cp <this file> ~/ox/openalex-sources/handoff/ && cd ~/ox/openalex-sources && \
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1193-ined-homepage-2026-12-01.py [--execute]
Dry run expect: "HOMEPAGE 2764668310 https://www.ined.fr/fr/publications/population-et-societes -> https://www.ined.fr/fr/collection-publication/population-societes",
"DRY RUN - rolled back". Receipt: the JSON after RECEIPT -> handoff/oxjob1193-ined-homepage-2026-12-01-receipt.json and #1193 work/.
Revert: UPDATE sources SET homepage_url = '<before homepage_url>', updated_date = now() WHERE id = 2764668310
(the before value is in the receipt's `before`).
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text

from db import engine

EXECUTE = "--execute" in sys.argv
JOB = 1193
APPROVED = "support factory #2254 (Jason 2026-11-15 yes); per-ticket source record fix (#1899 manifest rules); RULINGS § 3 upstream/witness"

SID = 2764668310
EXPECT_NAME_PREFIX = "Population"
WAS = "https://www.ined.fr/fr/publications/population-et-societes"
NEW = "https://www.ined.fr/fr/collection-publication/population-societes"
COLS = ("id", "display_name", "type", "publisher_id", "institution_id", "homepage_url", "issn_l")

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": JOB, "approved": APPROVED,
           "tickets": [21929], "before": {}, "actions": [], "after": {}}


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def norm(u):
    return None if u is None else u.strip().rstrip("/").replace("http://", "https://")


def row(conn):
    r = conn.execute(text(f"SELECT {', '.join(COLS)} FROM sources WHERE id = :id"), {"id": SID}).mappings().fetchone()
    assert r is not None, f"source {SID} missing (merged away?)"
    return {k: (None if v is None else str(v)) for k, v in r.items()}


class DryRun(Exception):
    pass


def main():
    try:
        with engine.begin() as conn:
            before = row(conn)
            receipt["before"][str(SID)] = before
            assert before["display_name"].startswith(EXPECT_NAME_PREFIX), before["display_name"]
            assert before["issn_l"] == "0184-7783", before["issn_l"]
            cur = norm(before["homepage_url"])
            if cur == norm(NEW):
                log(f"HOMEPAGE {SID} already {NEW}, left")
            else:
                assert cur == norm(WAS), f"{SID}: homepage drifted: registry {before['homepage_url']!r}, expected {WAS!r}"
                n = conn.execute(text("UPDATE sources SET homepage_url = :n, updated_date = now() "
                                      "WHERE id = :id AND homepage_url = :w"),
                                 {"n": NEW, "w": before["homepage_url"], "id": SID}).rowcount
                assert n == 1, n
                log(f"HOMEPAGE {SID} {before['homepage_url']} -> {NEW}")
            after = row(conn)
            receipt["after"][str(SID)] = after
            assert after["homepage_url"] == NEW or norm(after["homepage_url"]) == norm(NEW), after["homepage_url"]
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
