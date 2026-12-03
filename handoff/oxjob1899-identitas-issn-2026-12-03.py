"""Registry fix for oxjob #1899 (ZD 28450): take the wrong ISSN 3123-6731 off Jurnal Identitas S7407055833.

Why: the ISSN Portal's record for 3123-6731 is 'Peduli : Indonesian Journal of Community Empowerment' (Online,
journal.unnes.ac.id), another university's journal. Crossref's title record for Jurnal Identitas
(api.crossref.org/journals/3025-5759) listed it until Crossref corrected it (it now lists 3025-5759 and 3123-6693);
jobs/sync_crossref_journals re-attaches every ISSN Crossref lists, which is why the job waited for Crossref.
The journal keeps 3025-5759 (issn_l) and 3123-6693.

Works: the 36 works stay. 24 of their 36 Crossref deposits still say [3123-6731, 3025-5759]; CreateLocationsWithSources
tries every ISSN of a deposit and keeps the ones a source owns, so they match through 3025-5759.
Derived flag: is_ojs is TRUE only because the PKP Beacon lists 3123-6731 (as Peduli). The weekly apply_oa_flags
(Mon 05:55 UTC) will set it FALSE. It is not an OA signal; the journal does run OJS, the Beacon has not seen it.

Later risk (not this script's): the ISSN centre's table still links 3123-6731 to ISSN-L 3025-5759, so a feed that ever
delivers 3123-6731 alone (Peduli registering with Crossref or DOAJ) would match this source and re-attach it; and if Peduli
gets its own source with it, the 24 deposits (eissn outranks pissn) would move there until re-deposited. No feed lists it
today (3 Dec 2026). The cure is upstream: ISSN Indonesia corrects the link, the journal re-deposits the 24 DOIs.

Guards (any failure aborts, nothing written): Crossref's live title record no longer lists the ISSN; the registry's own
Crossref and DOAJ staging tables don't either; the source's name, issn_l and exact ISSN set are the ones reviewed;
the ISSN is not its issn_l. One transaction. Outside review (Gemini, GPT: FIX FIRST, 3 Dec) acted on: the revert reads and
validates its receipt, derives `issns` from source_issn, and records itself.

Run on desk (dry run by default), from the openalex-sources checkout or a worktree:
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py \
        handoff/oxjob1899-identitas-issn-2026-12-03.py <receipt.json> [--execute | --revert]
The `before` rows and the revert SQL are saved to <receipt.json> BEFORE the delete. A receipt whose status is not a
dry run or a clean failure is never overwritten: STARTED or COMMIT UNCERTAIN means read source_issn first.

Revert: `--revert` with the executed receipt, or by hand the receipt's `revert` SQL (one transaction; it fails whole if
another source has taken the ISSN).
"""
import argparse
import json
import os
import sys
import urllib.request
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text

from db import engine
from sources_lib import refresh_issns_column

SID, NAME, ISSN_L, DROP = 7407055833, "Jurnal Identitas", "3025-5759", "3123-6731"
BEFORE, AFTER = ["3025-5759", "3123-6693", "3123-6731"], ["3025-5759", "3123-6693"]
REVERT_SQL = ("BEGIN; "
              f"INSERT INTO source_issn (source_id, issn, is_issn_l) VALUES ({SID}, '{DROP}', FALSE); "
              "UPDATE sources SET issns = (SELECT array_agg(issn ORDER BY is_issn_l DESC, issn) FROM source_issn "
              f"WHERE source_id = {SID}), updated_date = now() WHERE id = {SID}; COMMIT;")


class DryRun(Exception):
    pass


def need(ok, why):
    if not ok:
        raise SystemExit(f"GUARD: {why}")


def read(conn, lock=False):
    fu = " FOR UPDATE" if lock else ""
    row = conn.execute(text("SELECT * FROM sources WHERE id = :i" + fu), {"i": SID}).mappings().one()
    issns = conn.execute(text("SELECT source_id, issn, is_issn_l FROM source_issn WHERE source_id = :i ORDER BY issn" + fu),
                         {"i": SID}).mappings().all()
    return {"sources": {k: (None if v is None else str(v)) for k, v in row.items()},
            "source_issn": [dict(r) for r in issns]}


def check(state, issns, what):
    s = state["sources"]
    need(s["display_name"] == NAME and s["issn_l"] == ISSN_L, (what, "identity", s["display_name"], s["issn_l"]))
    need([r["issn"] for r in state["source_issn"]] == issns, (what, "ISSNs", state["source_issn"]))
    need([r["issn"] for r in state["source_issn"] if r["is_issn_l"]] == [ISSN_L], (what, "ISSN-L flag", state["source_issn"]))


def save(path, receipt):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(receipt, f, ensure_ascii=False, indent=1, default=str)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def load(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def crossref_issns():
    req = urllib.request.Request(f"https://api.crossref.org/journals/{ISSN_L}", headers={"User-Agent": "openalex-sources"})
    with urllib.request.urlopen(req, timeout=60) as r:
        m = json.load(r)["message"]
    return m["title"], sorted(m["ISSN"])


def revert(path):
    rec = load(path)
    need(rec.get("job") == 1899 and rec.get("status") in ("EXECUTED", "STARTED", "COMMIT UNCERTAIN"),
         f"{path}: not a receipt of a run that could have committed (status {rec.get('status')})")
    need(rec["before"]["sources"]["id"] == str(SID), "receipt is for another source")
    with engine.begin() as conn:
        check(read(conn, lock=True), AFTER, "revert")
        owner = conn.execute(text("SELECT source_id FROM source_issn WHERE issn = :x"), {"x": DROP}).scalar()
        need(owner is None, f"{DROP} now belongs to S{owner}; not taking it back")
        conn.execute(text("INSERT INTO source_issn (source_id, issn, is_issn_l) VALUES (:i, :x, FALSE)"),
                     {"i": SID, "x": DROP})
        refresh_issns_column(conn, SID)
        conn.execute(text("UPDATE sources SET updated_date = now() WHERE id = :i"), {"i": SID})
        rec["reverted_state"] = read(conn)
        check(rec["reverted_state"], BEFORE, "after revert")
    rec["status"], rec["reverted_at"] = "REVERTED", datetime.now(timezone.utc).isoformat()
    save(path, rec)
    print("REVERTED and recorded in", path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("receipt")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--execute", action="store_true")
    g.add_argument("--revert", action="store_true")
    a = ap.parse_args()
    if a.revert:
        return revert(a.receipt)
    if os.path.exists(a.receipt):
        st = load(a.receipt).get("status")
        need(st in ("DRY RUN - rolled back", "FAILED - nothing written"), f"{a.receipt} has status {st}: not overwriting it")
    receipt = {"job": 1899, "ticket": 28450, "started_at": datetime.now(timezone.utc).isoformat(), "execute": a.execute,
               "status": "STARTED", "revert": REVERT_SQL}
    title, live = crossref_issns()
    receipt["crossref_live"] = {"title": title, "issn": live}
    need(DROP not in live and ISSN_L in live, ("Crossref title record", live))
    in_commit = False
    try:
        with engine.begin() as conn:
            for t in ("crossref_journal", "doaj_journal"):
                n = conn.execute(text(f"SELECT COUNT(*) FROM {t} WHERE CAST(:x AS text) = ANY(issns)"), {"x": DROP}).scalar()
                need(n == 0, f"{t} still lists {DROP}: the next sync would put it back")
            receipt["before"] = read(conn, lock=True)
            check(receipt["before"], BEFORE, "before")
            save(a.receipt, receipt)
            print(f"before rows + revert SQL saved to {a.receipt}", flush=True)
            n = conn.execute(text("DELETE FROM source_issn WHERE source_id = :i AND issn = :x AND NOT is_issn_l"),
                             {"i": SID, "x": DROP}).rowcount
            need(n == 1, f"deleted {n} rows")
            refresh_issns_column(conn, SID)
            conn.execute(text("UPDATE sources SET updated_date = now() WHERE id = :i"), {"i": SID})
            receipt["after"] = read(conn)
            check(receipt["after"], AFTER, "after")
            b, c = receipt["before"]["sources"], receipt["after"]["sources"]
            receipt["changed_columns"] = {k: [b[k], v] for k, v in c.items() if b[k] != v}
            need(set(receipt["changed_columns"]) <= {"issns", "updated_date"}, receipt["changed_columns"])
            print(f"DELETE 1 source_issn row; sources columns changed: {receipt['changed_columns']}", flush=True)
            if not a.execute:
                raise DryRun()
            in_commit = True
        receipt["status"] = "EXECUTED"
        print("COMMITTED", flush=True)
    except DryRun:
        receipt["status"] = "DRY RUN - rolled back"
        print(receipt["status"], flush=True)
    except BaseException as e:
        receipt["status"] = "COMMIT UNCERTAIN" if in_commit else "FAILED - nothing written"
        receipt["error"] = repr(e)
        save(a.receipt, receipt)
        raise
    save(a.receipt, receipt)


if __name__ == "__main__":
    main()
