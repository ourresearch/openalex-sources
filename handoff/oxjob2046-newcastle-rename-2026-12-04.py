"""Newcastle University's repository source takes the name of its new Figshare repository (oxjob #2046, ZD 28540).

Why: Newcastle University moved its repository from ePrints (eprint.ncl.ac.uk) to Figshare, https://outputs.ncl.ac.uk/.
#2046 switched endpoint bat7kjmq3jvy3bqwnkle to https://api.figshare.com/v2/oai set portal_561 on 3 Dec; night 12-04
bound 170,855 records. The source still reads 'Newcastle University ePrints (Newcastle Univesity)': the old platform,
and a typo in the host part. The repository's own name, read 4 Dec: the outputs.ncl.ac.uk page title is
'Browse - Newcastle University research repository - Figshare', and the library's pages use the same name (Figshare's
OAI Identify only says 'figshare', the shared platform; the portal_561 set is 'Newcastle University').

What it does, in ONE transaction (dry run by default, rolled back):
  S4306402485: display_name -> 'Newcastle University research repository', homepage_url NULL -> https://outputs.ncl.ac.uk/,
  publisher text 'Newcastle Univesity' -> 'Newcastle University' (the same typo). Host institution I84884186 Newcastle
  University, DataCite client figshare.ncl, alternate titles and the one endpoint stay as they are.

Run from the openalex-sources checkout or worktree:
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob2046-newcastle-rename-2026-12-04.py
    ... the same with --execute
Revert: ... --revert [--execute]: the three columns back to their before-values, only if they still hold what was written.
Live after the next Sources build + End 2 End (~172K works with a location on the source re-stamp).
"""
import json
import os
import sys
import unicodedata
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402

if not __debug__:
    sys.exit("refusing to run under python -O: the guards below are asserts")
EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
JOB = 2046
TICKETS = [28540]
APPROVED = "Casey, 4 Dec 2026 ~13:10 CT (via Chief of staff): rename + homepage for Newcastle's new repository"
RECEIPT_PATH = os.path.join(HERE, "oxjob2046-newcastle-rename-2026-12-04-receipt.json")

SRC = 4306402485
INSTITUTION = 84884186
EPS = {"bat7kjmq3jvy3bqwnkle": "https://api.figshare.com/v2/oai"}
COLS = ["display_name", "homepage_url", "publisher"]
BEFORE = {"display_name": "Newcastle University ePrints (Newcastle Univesity)", "homepage_url": None,
          "publisher": "Newcastle Univesity"}
NEW = {"display_name": "Newcastle University research repository", "homepage_url": "https://outputs.ncl.ac.uk/",
       "publisher": "Newcastle University"}
SRC_COLS = ("id, display_name, type, issn_l, issns, datacite_ids, publisher, publisher_id, institution_id, homepage_url, "
            "country_code, is_oa, alternate_titles, updated_date")

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "mode": "revert" if REVERT else "apply", "job": JOB, "tickets": TICKETS, "approved_by": APPROVED,
           "before": {}, "actions": [], "after": {}, "renames": [], "revert": []}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def jsonable(row):
    return {k: (None if v is None else v if isinstance(v, (list, dict, bool, int)) else str(v))
            for k, v in dict(row).items()}


def rows(conn, sql, **kw):
    return [jsonable(r) for r in conn.execute(text(sql), kw).mappings()]


def norm(s):
    return " ".join(unicodedata.normalize("NFC", s or "").strip().lower().split())


def apply(conn):
    r = rows(conn, f"SELECT {SRC_COLS} FROM sources WHERE id = :id FOR UPDATE", id=SRC)
    assert len(r) == 1, f"S{SRC} not found"
    s = r[0]
    receipt["before"]["source"] = s
    assert s["type"] == "repository", s["type"]
    assert int(s["institution_id"]) == INSTITUTION, s["institution_id"]
    for c, v in BEFORE.items():
        assert s[c] == v, (c, "changed since the dry run was reviewed", s[c])
    assert not rows(conn, "SELECT winner_id FROM source_merge WHERE loser_id = :id", id=SRC), f"S{SRC} merged away"
    bound = {e["id"]: e["pmh_url"] for e in rows(conn, "SELECT id, pmh_url FROM oai_pmh_endpoint WHERE source_id = :id",
                                                  id=SRC)}
    receipt["before"]["endpoints"] = bound
    assert bound == EPS, ("bound endpoints changed", bound)
    dup = rows(conn, "SELECT id, display_name, homepage_url FROM sources WHERE id <> :id AND (lower(display_name) = "
                     "lower(:n) OR homepage_url ~* 'outputs\\.ncl\\.ac\\.uk')", id=SRC, n=NEW["display_name"])
    assert not dup, f"another source carries the name or homepage: look first: {dup}"

    sets = ", ".join(f"{c} = :{c}" for c in COLS)
    guard = " AND ".join(f"{c} IS NOT DISTINCT FROM :cur_{c}" for c in COLS)
    done = rows(conn, f"UPDATE sources SET {sets}, updated_date = now() WHERE id = :id AND {guard} RETURNING {SRC_COLS}",
                id=SRC, **NEW, **{f"cur_{c}": v for c, v in BEFORE.items()})
    assert len(done) == 1, f"guard: rename of S{SRC} hit {len(done)} rows"
    log(f"S{SRC} '{BEFORE['display_name']}' -> '{NEW['display_name']}', homepage {NEW['homepage_url']}, "
        f"publisher '{NEW['publisher']}'")
    receipt["renames"].append({"source": SRC, "before": BEFORE, "after": NEW})
    receipt["revert"] = ["run_registry.py handoff/oxjob2046-newcastle-rename-2026-12-04.py --revert --execute"]
    receipt["after"]["source"] = done[0]
    assert norm(done[0]["display_name"]) == norm(NEW["display_name"])


def revert(conn):
    with open(RECEIPT_PATH) as fh:
        r = json.load(fh)
    assert r.get("mode") == "apply" and r.get("execute"), "receipt is not an executed apply"
    for rn in r["renames"]:
        sets = ", ".join(f"{c} = :{c}" for c in COLS)
        guard = " AND ".join(f"{c} IS NOT DISTINCT FROM :cur_{c}" for c in COLS)
        n = conn.execute(text(f"UPDATE sources SET {sets}, updated_date = now() WHERE id = :id AND {guard}"),
                         {"id": rn["source"], **rn["before"], **{f"cur_{c}": v for c, v in rn["after"].items()}}).rowcount
        assert n == 1, f"guard: S{rn['source']} changed since it was written"
        log(f"S{rn['source']}: back to '{rn['before']['display_name']}'")


def main():
    try:
        with engine.begin() as conn:
            if REVERT:
                revert(conn)
            else:
                assert not os.path.exists(RECEIPT_PATH), "an executed receipt exists already: refusing to run twice"
                apply(conn)
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
        path = RECEIPT_PATH.replace("-receipt.json", "-revert-receipt.json") if REVERT else RECEIPT_PATH
        with open(path, "w") as fh:
            json.dump(receipt, fh, ensure_ascii=False, indent=1, default=str)
        print("receipt:", path)
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str)[:3000])


if __name__ == "__main__":
    main()
