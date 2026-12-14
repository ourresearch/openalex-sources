"""Point each source's issn_l at the ISSN-L the ISSN International Centre assigns (oxjob #2154).

The ISSN IC designates one linking ISSN (ISSN-L) per continuing resource; `jobs/issn_to_issnl`
reloads its table. `sources_lib` reads that table only when a source is minted or merged, and
`insert_issns` never overwrites a stored issn_l, so legacy rows kept a first-ISSN guess and later
table changes never reached the registry: 5,402 sources (2.53M works) on 2026-11-11. Example:
Journal of Materials Chemistry A stored 2050-7488 while the ISSN IC gives 2050-7496, so
`/sources?filter=issn_l:2050-7496` found nothing.

A source is in scope when its own ISSNs map to exactly ONE ISSN-L in the table and its issn_l is
not that ISSN-L. Two actions:

  repoint  the ISSN-L is already one of the source's ISSNs: set issn_l to it. Moves no work
           (walden matches works to sources by the whole ISSN list, never by issn_l), so it is
           safe after every table reload; jobs/issn_to_issnl runs it.
  adopt    no source owns the ISSN-L: add it to the source's ISSNs, then repoint. Adding an ISSN
           can pull works that carry it onto the source (walden's Crossref and DataCite ISSN
           tiers), so only ids listed in --adopt-ids, vetted against those tiers, are adopted.

Never written: a source whose ISSNs map to two or more ISSN-Ls (one record holding two journals,
#1726), an ISSN-L another source owns (a merge question), and an ISSN-L two sources would both adopt.

Siblings (oxjob #3432, --siblings): the other ISSNs of the same family (print, online, other media;
same ISSN-L in the table) that no source owns. 8,337 such ISSNs on 8,136 sources (3.4M works) on
2026-12-14, so `/sources/issn:2694-0604` (IEEE EMBC's other ISSN) answered 404. Like adopt, adding
one can pull works onto the source, so only (source_id, issn) pairs listed in --sibling-pairs, vetted
against walden's ISSN tiers, are written; the scheduled run only counts the rest ("sibling_unvetted").
A sibling two sources would both take is never written ("sibling_shared"). Adopting a sibling that is
itself the ISSN-L also re-points issn_l to it. The write and its revert are each one transaction under a lock on
source_issn, all rows or none: a pair that is no longer free, or a receipt row changed since, stops the run.

  python -m jobs.reconcile_issn_l --siblings --sibling-pairs PAIRS.tsv [--report FILE.tsv]   # dry run
  python -m jobs.reconcile_issn_l --siblings --sibling-pairs PAIRS.tsv --apply --receipt FILE.csv --max-changes N
  python -m jobs.reconcile_issn_l --revert FILE.csv [--apply]          # sibling receipts revert too

  python -m jobs.reconcile_issn_l                                 # dry run: counts by class
  python -m jobs.reconcile_issn_l --report FILE.tsv               # every candidate with its class
  python -m jobs.reconcile_issn_l --apply --receipt FILE.csv [--adopt-ids FILE] [--max-changes N]
  python -m jobs.reconcile_issn_l --revert FILE.csv [--apply]     # put every receipt row back
"""
import argparse
import csv
import os
from collections import Counter

from sqlalchemy import text

from sources_lib import sync_issn_l_flags

DEFAULT_MAX_CHANGES = 500  # guard for the scheduled run after a table reload

# MATERIALIZED: tl is read four times below; without it Postgres may re-run the subquery each time
CANDIDATES_SQL = """
WITH s AS MATERIALIZED (
  SELECT s.id, s.issn_l,
         (SELECT array_agg(si.issn ORDER BY si.issn) FROM source_issn si WHERE si.source_id = s.id) AS own,
         (SELECT array_agg(DISTINCT m.issn_l ORDER BY m.issn_l) FROM source_issn si
            JOIN issn_to_issnl m ON m.issn = si.issn WHERE si.source_id = s.id) AS tl
  FROM sources s WHERE s.issn_l IS NOT NULL
)
SELECT s.id, s.issn_l, s.own, s.tl,
       (SELECT o.source_id FROM source_issn o
         WHERE cardinality(s.tl) = 1 AND o.issn = s.tl[1] AND o.source_id <> s.id) AS true_l_owner
FROM s
WHERE s.tl IS NOT NULL AND NOT (s.issn_l = ANY(s.tl))
ORDER BY s.id
"""

# oxjob #3432: free siblings. fam = the one ISSN-L a source's own ISSNs map to; a sibling is any ISSN of that
# family no source owns. wanted_by counts every source holding an ISSN of the family, mixed (multi-family) ones too.
# No merge filter: a merged source's row is deleted (merge_into_id was dropped by migration 021).
SIBLINGS_SQL = """
WITH s AS MATERIALIZED (
  SELECT s.id, s.issn_l,
         (SELECT array_agg(DISTINCT m.issn_l) FROM source_issn si
            JOIN issn_to_issnl m ON m.issn = si.issn WHERE si.source_id = s.id) AS tl
  FROM sources s
),
fam AS (SELECT id, issn_l, tl[1] AS fam_l FROM s WHERE cardinality(tl) = 1),
holders AS (SELECT m.issn_l, count(DISTINCT si.source_id) AS n
            FROM source_issn si JOIN issn_to_issnl m ON m.issn = si.issn GROUP BY m.issn_l)
SELECT f.id AS source_id, f.issn_l, f.fam_l, m.issn, h.n AS wanted_by
FROM fam f JOIN issn_to_issnl m ON m.issn_l = f.fam_l JOIN holders h ON h.issn_l = f.fam_l
WHERE NOT EXISTS (SELECT 1 FROM source_issn o WHERE o.issn = m.issn)
ORDER BY f.id, m.issn
"""

WRITE_ACTIONS = ("repoint", "adopt")


def classify(source_id, issn_l, own, tl, true_l_owner, adopt_ids=frozenset()):
    """(class, new issn_l or None) for one disagreeing source. Pure: no database."""
    if len(tl) != 1:
        return "multi_family", None
    new = tl[0]
    if new in own:
        return "repoint", new
    if true_l_owner is not None:
        return "owned_elsewhere", new
    return ("adopt" if source_id in adopt_ids else "missing"), new


def plan(conn, adopt_ids=frozenset()):
    out = []
    for r in conn.execute(text(CANDIDATES_SQL)):
        cls, new = classify(r.id, r.issn_l, r.own, r.tl, r.true_l_owner, adopt_ids)
        out.append({"source_id": r.id, "class": cls, "old_issn_l": r.issn_l, "new_issn_l": new,
                    "own": ",".join(r.own), "table_issn_l": ",".join(r.tl),
                    "true_l_owner": r.true_l_owner})
    # an unowned ISSN-L two sources would both adopt is a merge question, not an adoption
    unowned = Counter(r["new_issn_l"] for r in out if r["class"] in ("adopt", "missing"))
    for r in out:
        if r["class"] in ("adopt", "missing") and unowned[r["new_issn_l"]] > 1:
            r["class"] = "shared_missing"
    return out


def classify_sibling(source_id, issn, wanted_by, pairs=frozenset()):
    """Class of one free sibling. Pure: no database."""
    if wanted_by > 1:
        return "sibling_shared"
    return "sibling" if (source_id, issn) in pairs else "sibling_unvetted"


def plan_siblings(conn, pairs=frozenset()):
    out = []
    for r in conn.execute(text(SIBLINGS_SQL)):
        out.append({"source_id": r.source_id, "issn": r.issn, "class": classify_sibling(r.source_id, r.issn, r.wanted_by, pairs),
                    "old_issn_l": r.issn_l, "fam_issn_l": r.fam_l, "wanted_by": r.wanted_by})
    return out


def _sync_many(conn, sids):
    """sources_lib.sync_issn_l_flags for many sources in one go, plus updated_date."""
    conn.execute(text(
        "UPDATE source_issn si SET is_issn_l = (si.issn IS NOT DISTINCT FROM s.issn_l) FROM sources s "
        "WHERE s.id = si.source_id AND s.id = ANY(CAST(:sids AS bigint[])) "
        "AND si.is_issn_l IS DISTINCT FROM (si.issn IS NOT DISTINCT FROM s.issn_l)"), {"sids": sids})
    conn.execute(text(
        "UPDATE sources s SET updated_date = now(), issns = (SELECT array_agg(issn ORDER BY is_issn_l DESC, issn) "
        "FROM source_issn WHERE source_id = s.id) WHERE s.id = ANY(CAST(:sids AS bigint[]))"), {"sids": sids})


def _must_change(conn, sql, n, what, **params):
    """Run one statement that has to change exactly n rows; else abort, which rolls the whole transaction back."""
    got = conn.execute(text(sql), params).rowcount
    if got != n:
        raise SystemExit(f"reconcile_issn_l siblings: {what}: {got:,} rows, expected {n:,}; nothing written")


def _lock_issns(conn):
    """Hold off other ISSN writers (mints, merges, syncs) until commit; readers carry on."""
    conn.execute(text("SET LOCAL lock_timeout = '60s'"))
    conn.execute(text("LOCK TABLE source_issn IN SHARE ROW EXCLUSIVE MODE"))


REPOINT_SQL = ("UPDATE sources s SET issn_l = v.new FROM unnest(CAST(:sids AS bigint[]), CAST(:olds AS text[]), "
               "CAST(:news AS text[])) v(sid, old, new) WHERE s.id = v.sid AND s.issn_l = v.old")


def run_siblings(engine, pairs, apply=False, max_changes=DEFAULT_MAX_CHANGES, receipt=None, report=None, log=print):
    """Plan free siblings; with apply=True add every vetted pair in ONE transaction, all or nothing. Returns the count."""
    if apply and not receipt:
        raise SystemExit("reconcile_issn_l siblings: --apply needs --receipt, the only way to revert")
    with engine.begin() as conn:
        if apply:
            _lock_issns(conn)
        rows = plan_siblings(conn, pairs)
        counts = Counter(r["class"] for r in rows)
        todo = [r for r in rows if r["class"] == "sibling"]
        log(f"reconcile_issn_l siblings: {len(rows):,} free (source, ISSN) pairs; "
            + ", ".join(f"{k} {v:,}" for k, v in sorted(counts.items()))
            + f"; vetted pairs not (or no longer) free siblings: {len(pairs) - len(todo):,}")
        if report:
            with open(report, "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0]) if rows else ["source_id"], delimiter="\t")
                w.writeheader()
                w.writerows(rows)
        if not apply:
            log(f"dry run: would write {len(todo):,}")
            return 0
        if len(todo) != len(pairs):
            raise SystemExit("reconcile_issn_l siblings: the registry moved since the pairs were vetted; nothing written "
                             "(look at the missing pairs, then drop them from the file)")
        if len(todo) > max_changes:
            raise SystemExit(f"reconcile_issn_l siblings: {len(todo):,} changes > --max-changes {max_changes:,}; nothing written")
        for r in todo:  # adopting the family's ISSN-L moves issn_l to it; a source with no issn_l keeps none
            r["new_issn_l"] = r["issn"] if r["issn"] == r["fam_issn_l"] and r["old_issn_l"] else r["old_issn_l"]
        moved = [r for r in todo if r["new_issn_l"] != r["old_issn_l"]]
        _must_change(conn, "INSERT INTO source_issn (source_id, issn, is_issn_l) SELECT sid, i, FALSE FROM "
                           "unnest(CAST(:sids AS bigint[]), CAST(:issns AS text[])) v(sid, i)", len(todo), "ISSNs added",
                     sids=[r["source_id"] for r in todo], issns=[r["issn"] for r in todo])
        _must_change(conn, REPOINT_SQL, len(moved), "issn_l re-pointed", sids=[r["source_id"] for r in moved],
                     olds=[r["old_issn_l"] for r in moved], news=[r["new_issn_l"] for r in moved])
        _sync_many(conn, sorted({r["source_id"] for r in todo}))
        with open(receipt, "x", newline="") as f:  # "x": never over an earlier receipt; on disk before the commit
            w = csv.writer(f)
            w.writerow(["source_id", "old_issn_l", "new_issn_l", "action", "written", "issn"])
            for r in todo:
                w.writerow([r["source_id"], r["old_issn_l"], r["new_issn_l"], "sibling", True, r["issn"]])
            f.flush()
            os.fsync(f.fileno())
    log(f"reconcile_issn_l siblings: wrote {len(todo):,} of {len(todo):,}, {len(moved):,} with a new issn_l (DONE)")
    return len(todo)


def revert_siblings(conn, rows, apply=False):
    """Undo a sibling receipt, all rows or none: issn_l back where it was re-pointed, then the added ISSNs out."""
    sids, issns = [int(r["source_id"]) for r in rows], [r["issn"] for r in rows]
    moved = [r for r in rows if r["new_issn_l"] != r["old_issn_l"]]
    if apply:
        _lock_issns(conn)
    # every row must still be as the write left it: the source owns the ISSN, and its issn_l is the receipt's
    still = conn.execute(text(
        "SELECT v.sid, v.i FROM unnest(CAST(:sids AS bigint[]), CAST(:issns AS text[]), CAST(:ls AS text[])) v(sid, i, l) "
        "JOIN source_issn si ON si.source_id = v.sid AND si.issn = v.i JOIN sources s ON s.id = v.sid "
        "WHERE v.l IS NULL OR s.issn_l = v.l"),
        {"sids": sids, "issns": issns,
         "ls": [r["new_issn_l"] if r["new_issn_l"] != r["old_issn_l"] else None for r in rows]}).all()
    gone = set(zip(sids, issns)) - {(r[0], r[1]) for r in still}
    if gone:
        raise SystemExit(f"revert: {len(gone):,} receipt rows changed since the write, e.g. {sorted(gone)[:5]}; nothing "
                         "reverted (check them, then drop them from a copy of the receipt)")
    if not apply:
        return
    _must_change(conn, REPOINT_SQL, len(moved), "issn_l put back", sids=[int(r["source_id"]) for r in moved],
                 olds=[r["new_issn_l"] for r in moved], news=[r["old_issn_l"] for r in moved])
    _sync_many(conn, sorted(set(sids)))  # clears is_issn_l on the ISSNs about to go
    _must_change(conn, "DELETE FROM source_issn si USING unnest(CAST(:sids AS bigint[]), CAST(:issns AS text[])) v(sid, i) "
                       "WHERE si.source_id = v.sid AND si.issn = v.i AND NOT si.is_issn_l", len(rows), "ISSNs removed",
                 sids=sids, issns=issns)
    _sync_many(conn, sorted(set(sids)))


def _set_issn_l(conn, sid, frm, to):
    """issn_l frm -> to, only if it is still frm and the source owns to. True if written."""
    return conn.execute(text(
        "UPDATE sources SET issn_l = :to, updated_date = now() WHERE id = :sid AND issn_l = :frm "
        "AND EXISTS (SELECT 1 FROM source_issn WHERE source_id = :sid AND issn = :to)"),
        {"sid": sid, "frm": frm, "to": to}).rowcount == 1


def _drop_issn(conn, sid, issn):
    conn.execute(text("DELETE FROM source_issn WHERE source_id = :sid AND issn = :l"), {"sid": sid, "l": issn})


def write_one(conn, sid, old, new, action):
    """Repoint (after adopting, if asked). False, with nothing left behind, if the row moved meanwhile."""
    if action == "adopt" and conn.execute(text(
            "INSERT INTO source_issn (source_id, issn, is_issn_l) VALUES (:sid, :l, FALSE) "
            "ON CONFLICT (issn) DO NOTHING"), {"sid": sid, "l": new}).rowcount != 1:
        return False
    if not _set_issn_l(conn, sid, old, new):
        if action == "adopt":
            _drop_issn(conn, sid, new)
        return False
    sync_issn_l_flags(conn, sid)
    return True


def revert_one(conn, sid, old, new, action):
    """Undo one receipt row: issn_l back to old; an adopted ISSN is removed again."""
    if not _set_issn_l(conn, sid, new, old):
        return False
    if action == "adopt":
        _drop_issn(conn, sid, new)
    sync_issn_l_flags(conn, sid)
    return True


def run(engine, apply=False, adopt_ids=frozenset(), max_changes=DEFAULT_MAX_CHANGES,
        receipt=None, report=None, log=print):
    """Plan, and with apply=True write every repoint/adopt in ONE transaction. Returns the number written."""
    with engine.begin() as conn:
        rows = plan(conn, adopt_ids)
        counts = Counter(r["class"] for r in rows)
        todo = [r for r in rows if r["class"] in WRITE_ACTIONS]
        log(f"reconcile_issn_l: {len(rows):,} sources disagree with the ISSN-L table; "
            + ", ".join(f"{k} {v:,}" for k, v in sorted(counts.items())))
        if report:
            with open(report, "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0]) if rows else ["source_id"], delimiter="\t")
                w.writeheader()
                w.writerows(rows)
        if not apply:
            log(f"dry run: would write {len(todo):,}")
            return 0
        if len(todo) > max_changes:
            raise SystemExit(f"reconcile_issn_l: {len(todo):,} changes > --max-changes {max_changes:,}; "
                             "nothing written (a table reload this large needs a look first)")
        for r in todo:
            r["written"] = write_one(conn, r["source_id"], r["old_issn_l"], r["new_issn_l"], r["class"])
            if r["written"]:
                log(f"  {r['class']} S{r['source_id']} {r['old_issn_l']} -> {r['new_issn_l']}")
        if receipt:
            with open(receipt, "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(["source_id", "old_issn_l", "new_issn_l", "action", "written"])
                for r in todo:
                    w.writerow([r["source_id"], r["old_issn_l"], r["new_issn_l"], r["class"], r["written"]])
        written = sum(r["written"] for r in todo)
        log(f"reconcile_issn_l: wrote {written:,} of {len(todo):,} (DONE)")
        return written


def revert(engine, receipt, apply=False, log=print):
    rows = [r for r in csv.DictReader(open(receipt)) if r["written"] == "True"]
    sib = [r for r in rows if r["action"] == "sibling"]
    if sib:
        if len(sib) != len(rows):
            raise SystemExit("revert: a receipt holds siblings or issn_l rows, not both")
        with engine.begin() as conn:
            revert_siblings(conn, sib, apply=apply)
        log(f"reverted {len(rows):,} of {len(rows):,} (DONE)" if apply else f"dry run: would revert {len(rows):,}, all still as written")
        return
    if not apply:
        log(f"dry run: would revert {len(rows):,}")
        return
    with engine.begin() as conn:
        done = sum(revert_one(conn, int(r["source_id"]), r["old_issn_l"], r["new_issn_l"], r["action"])
                   for r in rows)
    log(f"reverted {done:,} of {len(rows):,} (DONE)")


def load_pairs(path):
    """(source_id, issn) pairs from a two-column TSV (header optional). A --report file has more columns and is refused:
    it lists held and unvetted ISSNs too."""
    out = set()
    for n, line in enumerate(open(path), 1):
        p = [x.strip() for x in line.rstrip("\n").split("\t")]
        if n == 1 and p == ["source_id", "issn"]:
            continue
        if len(p) != 2 or not p[0].lstrip("S").isdigit():
            raise SystemExit(f"{path} line {n}: expected source_id<TAB>issn, got {line[:80]!r}")
        out.add((int(p[0].lstrip("S")), p[1].upper()))
    return frozenset(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply", action="store_true", help="write (default: dry run)")
    ap.add_argument("--adopt-ids", help="file of source ids (one per line) allowed to adopt a missing ISSN-L")
    ap.add_argument("--max-changes", type=int, default=DEFAULT_MAX_CHANGES)
    ap.add_argument("--receipt", help="CSV of every planned write and whether it was written")
    ap.add_argument("--report", help="TSV of every disagreeing source with its class")
    ap.add_argument("--revert", help="a receipt CSV to undo")
    ap.add_argument("--siblings", action="store_true", help="free sibling ISSNs instead of issn_l (oxjob #3432)")
    ap.add_argument("--sibling-pairs", help="TSV of vetted source_id<TAB>issn pairs allowed to be added (header optional)")
    args = ap.parse_args()
    if args.sibling_pairs and not args.siblings:
        ap.error("--sibling-pairs goes with --siblings")

    from db import engine  # here, so tests can import this module without a database

    if args.revert:
        revert(engine, args.revert, apply=args.apply)
        return
    if args.siblings:
        run_siblings(engine, load_pairs(args.sibling_pairs) if args.sibling_pairs else frozenset(), apply=args.apply,
                     max_changes=args.max_changes, receipt=args.receipt, report=args.report)
        return
    adopt_ids = frozenset(int(x) for x in open(args.adopt_ids).read().split()) if args.adopt_ids else frozenset()
    run(engine, apply=args.apply, adopt_ids=adopt_ids, max_changes=args.max_changes,
        receipt=args.receipt, report=args.report)


if __name__ == "__main__":
    main()
