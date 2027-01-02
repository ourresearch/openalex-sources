"""Korean journals get the ISSN the Korea Citation Index (KCI) lists for them (oxjob #4562, 1 Jan 2027).

About 100,000 KCI articles are about to be loaded, each bound to its journal by ISSN. These 91 journals (36,208 of those
articles) already have a source here, but it has no ISSN, so their articles would find no journal. Each row of the CSV
is one source and the one or two ISSNs (print, online) it gets; 13 rows have two. Policy choice: follows ruling D5,
RULINGS.md § 3: a third party outside OpenAlex (KCI, National Research Foundation of Korea) names the journal and its ISSN.
A row is there only when ALL hold (votes: Databricks openalex.oxjobs.oxjob4562_kci_journal_votes):
  - of the journal's KCI articles that OpenAlex already holds, at least 3 and at least half sit on this source;
  - no second source has 30% or more of this source's votes, and this source is the top one of no other KCI journal;
  - the source has no ISSN;
  - every ISSN has a valid check digit, and no source holds it or an ISSN linked to it;
  - the ISSN International Centre's table (issn_to_issnl) links the row's ISSNs to one of them: that one is issn_l;
  - an agent read KCI's name and publisher against our name and had no doubt. Nine that passed the rules were left out: an
    umbrella record, a linking ISSN KCI doesn't list, generic names or two journals in one record, a changed title, and a same-named
    source that already has another ISSN.

    INSERT source_issn (source_id, issn, is_issn_l): true on exactly one row per source; UPDATE sources SET issn_l, issns
Fill only: a source that has any ISSN by now, or an ISSN any source holds by now, is skipped and listed in the receipt.
The run aborts if more than 5% of rows are skipped. Nothing else on the source changes.

WORKS RE-STAMP: works copy their journal's ISSN, so they follow on the next End 2 End.

Run from the openalex-sources checkout, outside the End 2 End window:
    run-registry handoff/oxjob4562-kr-issn-2027-01-01.py              # dry run, rolled back
    run-registry handoff/oxjob4562-kr-issn-2027-01-01.py --execute    # writes; receipt -> ...-receipt.json
    run-registry handoff/oxjob4562-kr-issn-2027-01-01.py --revert handoff/oxjob4562-kr-issn-2027-01-01-receipt.json [--execute]
Revert: per source, only where it still holds exactly the ISSNs this run wrote: issn_l and issns back to NULL, then the
source_issn rows go. A source whose ISSNs changed since is left alone and listed.
"""
import argparse
import csv
import hashlib
import io
import json
import os
import re
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402

if not __debug__:
    sys.exit("refusing to run under python -O: the guards below are asserts")
BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "oxjob4562-kr-issn-2027-01-01")
CSV, RECEIPT = BASE + ".csv", BASE + "-receipt.json"
MANIFEST_SHA256 = "21c560eda2e5c458b99ad5fc6b9d71d8bab7daa511302773e6999a80551e5184"
EXPECTED_ROWS = 91
MAX_SKIP_SHARE = 0.05


class DryRun(Exception):
    pass


def save(path, receipt):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(receipt, f, ensure_ascii=False, indent=1, default=str)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def valid(issn):
    if not re.fullmatch(r"\d{4}-\d{3}[\dX]", issn):
        return False
    d = issn.replace("-", "")
    c = (11 - sum(int(x) * (8 - k) for k, x in enumerate(d[:7])) % 11) % 11
    return d[7] == ("X" if c == 10 else str(c))


def load():
    raw = open(CSV, "rb").read()
    digest = hashlib.sha256(raw).hexdigest()
    assert digest == MANIFEST_SHA256, f"the CSV is not the reviewed one: sha256 {digest}"
    rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8"), newline="")))
    assert len(rows) == EXPECTED_ROWS, (len(rows), EXPECTED_ROWS)
    assert len({int(r["source_id"]) for r in rows}) == len(rows), "a source twice"
    for r in rows:
        r["issns"] = r["issns"].split(";")
        assert 1 <= len(r["issns"]) <= 2 and r["issns"][0] == r["issn_l"] and all(map(valid, r["issns"])), ("bad ISSNs", r)
        assert r["kci_journal"] and int(r["votes"]) >= 3 and int(r["votes"]) * 2 >= int(r["held_articles"]), ("weak evidence", r)
    every = [i for r in rows for i in r["issns"]]
    assert len(set(every)) == len(every), "an ISSN twice"
    return rows, digest


def fill(conn, receipt):
    rows, receipt["manifest_sha256"] = load()
    ids, issns = [int(r["source_id"]) for r in rows], [i for r in rows for i in r["issns"]]
    want = {int(r["source_id"]): r for r in rows}
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    conn.execute(text("SET LOCAL statement_timeout = '45s'"))
    # the ISSN table (2.6M rows, static) is read before any lock: each ISSN's linking ISSN, and every ISSN of that family
    linking = dict(conn.execute(text("SELECT issn, issn_l FROM issn_to_issnl WHERE issn = ANY(:x)"), {"x": issns}).fetchall())
    family = {i: i for i in issns}
    family.update(conn.execute(text("SELECT m.issn, m.issn_l FROM issn_to_issnl m JOIN unnest(CAST(:x AS text[])) v(l) ON v.l = m.issn_l"),
                               {"x": sorted(set(linking.values()))}).fetchall())
    # nobody else may add or move an ISSN from here until this commits (readers go on), so the checks below stay true
    conn.execute(text("LOCK TABLE source_issn IN SHARE ROW EXCLUSIVE MODE"))
    cur = {r.id: r for r in conn.execute(text(
        "SELECT id, display_name, type, issn_l, issns, override_timestamp FROM sources "
        "WHERE id = ANY(:i) ORDER BY id FOR UPDATE"), {"i": ids})}
    has = {r[0] for r in conn.execute(text("SELECT DISTINCT source_id FROM source_issn WHERE source_id = ANY(:i)"), {"i": ids})}
    # the ISSN itself, or any ISSN of its family, already on a source (its rows, or its own issns column)
    held = {}
    for i, sid in conn.execute(text(
            "SELECT si.issn, si.source_id FROM source_issn si JOIN unnest(CAST(:x AS text[])) v(i) ON v.i = si.issn "
            "UNION SELECT e.i, s.id FROM sources s CROSS JOIN LATERAL unnest(s.issns) e(i) JOIN unnest(CAST(:x AS text[])) v(i) ON v.i = e.i"),
            {"x": sorted(family)}):
        held.setdefault(family[i], sid)
    todo, receipt["skipped"], receipt["filled"] = [], {}, {}
    for sid, r in want.items():
        c = cur.get(sid)
        why = ("missing or merged away" if c is None else "not a journal" if c.type != "journal"
               else "curated" if c.override_timestamp else "has an ISSN now" if sid in has or c.issn_l is not None or c.issns is not None else
               "its ISSNs do not link to issn_l in the ISSN table" if any(linking.get(i) != r["issn_l"] for i in r["issns"]) else
               f"ISSN held by S{held[r['issn_l']]}" if r["issn_l"] in held else
               f"renamed to {c.display_name}" if c.display_name != r["display_name"] else None)
        if why:
            receipt["skipped"][str(sid)] = why
        else:
            todo.append(sid)
    assert len(receipt["skipped"]) <= MAX_SKIP_SHARE * len(rows), ("too many skipped", len(receipt["skipped"]), list(receipt["skipped"].items())[:10])
    pairs = [(s, i, i == want[s]["issn_l"]) for s in todo for i in want[s]["issns"]]
    # no ON CONFLICT: a race with another writer fails the whole run instead of leaving a half-filled source
    n1 = conn.execute(text("INSERT INTO source_issn (source_id, issn, is_issn_l) SELECT t.i, t.x, t.l "
                           "FROM unnest(CAST(:i AS bigint[]), CAST(:x AS text[]), CAST(:l AS boolean[])) t(i, x, l)"),
                      {"i": [p[0] for p in pairs], "x": [p[1] for p in pairs], "l": [p[2] for p in pairs]}).rowcount
    v = {"i": todo, "x": [";".join(want[s]["issns"]) for s in todo]}   # issn_l is the first
    done = {r[0] for r in conn.execute(text(
        "UPDATE sources s SET issn_l = split_part(t.x, ';', 1), issns = string_to_array(t.x, ';'), updated_date = now() "
        "FROM unnest(CAST(:i AS bigint[]), CAST(:x AS text[])) t(i, x) "
        "WHERE s.id = t.i AND s.issn_l IS NULL AND s.issns IS NULL RETURNING s.id"), v)}
    assert n1 == len(pairs) and done == set(todo), ("rows written differ from the plan", n1, len(pairs), len(done), len(todo))
    back = {r.id: (r.issn_l, list(r.issns), sorted(r.xs), list(r.ls)) for r in conn.execute(text(
        "SELECT s.id, s.issn_l, s.issns, array_agg(si.issn) xs, array_agg(si.issn) FILTER (WHERE si.is_issn_l) ls "
        "FROM sources s JOIN source_issn si ON si.source_id = s.id WHERE s.id = ANY(:i) GROUP BY s.id"), {"i": todo})}
    plan = {s: (want[s]["issn_l"], want[s]["issns"], sorted(want[s]["issns"]), [want[s]["issn_l"]]) for s in todo}
    assert back == plan, ("read back", [(s, back.get(s), plan[s]) for s in todo if back.get(s) != plan[s]][:5])
    receipt["filled"] = {str(s): want[s]["issns"] for s in todo}   # issn_l is the first
    receipt["before"] = "issn_l NULL, issns NULL, no source_issn row, on every filled source (checked under lock)"
    print(f"filled {len(todo)} of {len(rows)} ({len(pairs)} ISSNs); skipped {len(receipt['skipped'])}", flush=True)


def revert(conn, receipt, path):
    prior = json.load(open(path, encoding="utf-8"))
    assert prior.get("job") == 4562 and prior.get("execute") is True and prior.get("status") in ("committed", "pending") \
        and prior.get("filled"), "not an --execute receipt of this script"  # pending = died between commit and the last save; the swap below is safe either way
    v = {"i": [int(s) for s in prior["filled"]], "x": [";".join(x) for x in prior["filled"].values()]}
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    conn.execute(text("LOCK TABLE source_issn IN SHARE ROW EXCLUSIVE MODE"))   # nobody adds an ISSN between check and delete
    conn.execute(text("SELECT id FROM sources WHERE id = ANY(:i) ORDER BY id FOR UPDATE"), v)
    done = [r[0] for r in conn.execute(text(
        "UPDATE sources s SET issn_l = NULL, issns = NULL, updated_date = now() "
        "FROM unnest(CAST(:i AS bigint[]), CAST(:x AS text[])) t(i, x) "
        "WHERE s.id = t.i AND s.issn_l = split_part(t.x, ';', 1) AND s.issns = string_to_array(t.x, ';') "
        "AND (SELECT array_agg(si.issn ORDER BY si.issn) FROM source_issn si WHERE si.source_id = s.id) "
        "  = (SELECT array_agg(e.x ORDER BY e.x) FROM unnest(string_to_array(t.x, ';')) e(x)) RETURNING s.id"), v)]
    n = conn.execute(text("DELETE FROM source_issn WHERE source_id = ANY(:d)"), {"d": done}).rowcount   # exactly ours, checked above
    want = sum(len(prior["filled"][str(s)]) for s in done)
    assert n == want, (n, want)
    receipt["reverted"], receipt["skipped"] = len(done), sorted(set(v["i"]) - set(done))
    print(f"reverted {len(done)}; left alone (changed since) {len(receipt['skipped'])}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--revert", metavar="RECEIPT")
    a = ap.parse_args()
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": a.execute, "revert_of": a.revert, "job": 4562, "status": "dry-run"}
    out = RECEIPT.replace("-receipt", "-revert-receipt") if a.revert else RECEIPT
    assert not (a.execute and os.path.exists(out)), f"{out} exists: one receipt per write"
    try:
        with engine.begin() as conn:
            if a.revert:
                revert(conn, receipt, a.revert)
            else:
                fill(conn, receipt)
            if not a.execute:
                raise DryRun()
            receipt["status"] = "pending"
            save(out, receipt)   # on disk before the commit
        receipt["status"] = "committed"
        save(out, receipt)
        print(f"COMMITTED; receipt {out}")
    except DryRun:
        print("DRY RUN, rolled back")
    print(json.dumps({"filled": len(receipt.get("filled", {})), "skipped": receipt.get("skipped")}, ensure_ascii=False)[:1500])


if __name__ == "__main__":
    main()
