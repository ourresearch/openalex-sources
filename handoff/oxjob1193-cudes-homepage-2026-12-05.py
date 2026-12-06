"""Registry fix for ZD 28928 on oxjob #1193 (folded into #1223), written off-desk 2026-12-05 (#2263, run-3b400cba7784445c).

S4210221904 Journal of Current Debates in Social Sciences (CUDES, ISSN 2632-1734, host I4405287625 IJOPEC Publication
Limited) serves homepage https://cudesjournal.com/. The publisher (IJOPEC, the journal's editor writing from
info@ijopec.co.uk, ZD 28928, 2 Dec 2026) says the journal has moved to https://cudes.org.uk/ and asks us to change it.
  - Container fetch 5 Dec 2026: https://cudesjournal.com/ answers 301 -> https://cudes.org.uk/ (http://cudesjournal.com/index.html
    too); https://cudes.org.uk/ answers 302 -> /index.php/cudes, 200, title "Journal of Current Debates in Social Sciences",
    meta "CUDES, e-ISSN 2632-1734 ... published biannually by IJOPEC Publication Limited, London", schema.org Periodical
    {"issn": "2632-1734", "url": "https://cudes.org.uk", publisher IJOPEC Publication Limited}.
  - Policy choice: follows RULINGS § 3 "Upstream is the source of truth" and D5's witness rule (the venue's own site is the
    authority on its details): the journal's own site names https://cudes.org.uk as its URL, and the old one redirects there.
Sets: homepage_url only. Works are not re-stamped (a work's source object carries no homepage_url); /sources shows it after
the next openalex.sources.sources rebuild (07:00, 11:00, 17:00, 21:00 CT) and the Sync Sources after it (20:00 CT).

Run on desk (dry run by default; ONE transaction):
    cp <this file> ~/ox/openalex-sources/handoff/ && cd ~/ox/openalex-sources && \
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1193-cudes-homepage-2026-12-05.py [--execute]
Dry run expect: "HOMEPAGE 4210221904 https://cudesjournal.com/ -> https://cudes.org.uk/", "DRY RUN - rolled back".
Receipt: the JSON after RECEIPT -> handoff/oxjob1193-cudes-homepage-2026-12-05-receipt.json and #1193 work/.
Revert: UPDATE sources SET homepage_url = '<before homepage_url>', updated_date = now() WHERE id = 4210221904
(the before value is in the receipt's `before`; expected https://cudesjournal.com/).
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

SID = 4210221904
EXPECT_NAME = "journal of current debates in social sciences"
EXPECT_ISSN_L = "2632-1734"
WAS = "https://cudesjournal.com/"
NEW = "https://cudes.org.uk/"
COLS = ("id", "display_name", "type", "publisher_id", "institution_id", "homepage_url", "issn_l")

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": JOB, "approved": APPROVED,
           "tickets": [28928], "before": {}, "actions": [], "after": {}}


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def norm(u):
    """Compare URLs loosely: scheme, a trailing slash and a trailing /index.html don't count as drift."""
    if u is None:
        return None
    u = u.strip().replace("http://", "https://").rstrip("/")
    return u[: -len("/index.html")] if u.endswith("/index.html") else u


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
            assert (before["display_name"] or "").strip().lower() == EXPECT_NAME, before["display_name"]
            assert before["issn_l"] == EXPECT_ISSN_L, before["issn_l"]
            cur = norm(before["homepage_url"])
            if cur == norm(NEW):
                log(f"HOMEPAGE {SID} already {before['homepage_url']}, left")
            else:
                assert cur == norm(WAS), f"{SID}: homepage drifted: registry {before['homepage_url']!r}, expected {WAS!r}"
                n = conn.execute(text("UPDATE sources SET homepage_url = :n, updated_date = now() "
                                      "WHERE id = :id AND homepage_url = :w"),
                                 {"n": NEW, "w": before["homepage_url"], "id": SID}).rowcount
                assert n == 1, n
                log(f"HOMEPAGE {SID} {before['homepage_url']} -> {NEW}")
            after = row(conn)
            receipt["after"][str(SID)] = after
            assert norm(after["homepage_url"]) == norm(NEW), after["homepage_url"]
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
