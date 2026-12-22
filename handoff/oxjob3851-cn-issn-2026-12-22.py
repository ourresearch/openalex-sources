"""Chinese journals get the ISSN their platform page prints (oxjob #3851, 22 Dec 2026).

10,365 journals whose works come mostly from cqvip or CNKI have no ISSN, so issn:1002-8331 finds nothing although
Jisuanji Gongcheng yu Yingyong (Computer Engineering and Applications) has 17,264 works. Each row of the CSV is one
journal with no ISSN and the one ISSN it gets. A row is there only when ALL hold (Policy choice: follows ruling D5,
RULINGS.md § 3: a third party outside OpenAlex confirms the journal; charter data-bugs 'What right means' 2026-10-26):
  - the journal's works carry the platform's journal code, and the platform's own page for that code prints the ISSN;
  - an outside record names the same journal under that ISSN: the German national serials catalogue (ZDB), China's
    National Library, Wikidata, NLM, the ISSN portal, or the ISSN printed in the journal's own DOIs;
  - our display name equals the title the ISSN is registered under today (not a former title, not the plain title when the
    ISSN is one edition's, nor the reverse);
  - no other journal's records print it, and Zenodo deposits do not claim it in bulk (3 hijacked ISSNs held);
  - the ISSN is its own linking ISSN in the ISSN International Centre's table (so issn_l = the ISSN, and two rows can't be
    one journal's print and online ISSNs), and no other source holds it or an ISSN linked to it;
  - no other journal of ours claims it (editions and duplicate records that share an ISSN are left for a merge step).
Bar (oxjob #3851 BAR.md, pre-registered): blind judge on 100 random rows 98 right, 100 rows of the weakest rule 100 right, the 40
biggest 40 right, 30 of 30 wrong ISSNs caught; both misses left with every row of their kind (108).

    INSERT source_issn (source_id, issn, is_issn_l true); UPDATE sources SET issn_l, issns = {issn}
Fill only: a source that has any ISSN by now, or an ISSN any source holds by now, is skipped and listed in the receipt.
The run aborts if more than 2% of rows are skipped. Nothing else on the source changes.

WORKS RE-STAMP: works copy their journal's ISSN, so they follow on the next End 2 End (rider 3851-cn-issn).

Run from the openalex-sources checkout, outside the End 2 End window:
    run_registry.py handoff/oxjob3851-cn-issn-2026-12-22.py              # dry run, rolled back
    run_registry.py handoff/oxjob3851-cn-issn-2026-12-22.py --execute    # writes; receipt -> ...-receipt.json
    run_registry.py handoff/oxjob3851-cn-issn-2026-12-22.py --revert handoff/oxjob3851-cn-issn-2026-12-22-receipt.json [--execute]
Revert: per row, only where the source still holds exactly the one ISSN this run wrote: issn_l and issns back to NULL,
then the source_issn row goes. A source that gained another ISSN since is left alone and listed.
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
BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "oxjob3851-cn-issn-2026-12-22")
CSV, RECEIPT = BASE + ".csv", BASE + "-receipt.json"
MANIFEST_SHA256 = "5f6f7a67e32717d67fdc12c9eda096cf5f0278f54ac12e0006d5d9248dbd3224"
EXPECTED_ROWS = 3033
MAX_SKIP_SHARE = 0.02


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
    assert len({r["issn"] for r in rows}) == len(rows), "an ISSN twice"
    assert all(valid(r["issn"]) and r["witness"] for r in rows), "a bad ISSN or a row without its witness"
    return rows, digest


def fill(conn, receipt):
    rows, receipt["manifest_sha256"] = load()
    ids, issns = [int(r["source_id"]) for r in rows], [r["issn"] for r in rows]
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
               f"ISSN held by S{held[r['issn']]}" if r["issn"] in held else
               "not its own linking ISSN in the ISSN table" if linking.get(r["issn"]) != r["issn"] else
               f"renamed to {c.display_name}" if c.display_name != r["display_name"] else None)
        if why:
            receipt["skipped"][str(sid)] = why
        else:
            todo.append(sid)
    assert len(receipt["skipped"]) <= MAX_SKIP_SHARE * len(rows), ("too many skipped", len(receipt["skipped"]), list(receipt["skipped"].items())[:10])
    v = {"i": todo, "x": [want[s]["issn"] for s in todo]}
    # no ON CONFLICT: a race with another writer fails the whole run instead of leaving a half-filled source
    n1 = conn.execute(text("INSERT INTO source_issn (source_id, issn, is_issn_l) SELECT t.i, t.x, TRUE "
                           "FROM unnest(CAST(:i AS bigint[]), CAST(:x AS text[])) t(i, x)"), v).rowcount
    done = {r[0] for r in conn.execute(text(
        "UPDATE sources s SET issn_l = t.x, issns = ARRAY[t.x], updated_date = now() "
        "FROM unnest(CAST(:i AS bigint[]), CAST(:x AS text[])) t(i, x) "
        "WHERE s.id = t.i AND s.issn_l IS NULL AND s.issns IS NULL RETURNING s.id"), v)}
    assert n1 == len(todo) and done == set(todo), ("rows written differ from the plan", n1, len(done), len(todo))
    back = conn.execute(text("SELECT count(*) FROM sources s JOIN source_issn si ON si.source_id = s.id AND si.issn = s.issn_l "
                             "AND si.is_issn_l AND s.issns = ARRAY[si.issn] WHERE s.id = ANY(:i)"), {"i": todo}).scalar()
    assert back == len(todo), ("read back", back, len(todo))
    receipt["filled"] = {str(s): want[s]["issn"] for s in todo}
    receipt["before"] = "issn_l NULL, issns NULL, no source_issn row, on every filled source (checked under lock)"
    print(f"filled {len(todo)} of {len(rows)}; skipped {len(receipt['skipped'])}", flush=True)


def revert(conn, receipt, path):
    prior = json.load(open(path, encoding="utf-8"))
    assert prior.get("job") == 3851 and prior.get("execute") is True and prior.get("status") in ("committed", "pending") \
        and prior.get("filled"), "not an --execute receipt of this script"  # pending = died between commit and the last save; the swap below is safe either way
    v = {"i": [int(s) for s in prior["filled"]], "x": list(prior["filled"].values())}
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    conn.execute(text("SELECT id FROM sources WHERE id = ANY(:i) ORDER BY id FOR UPDATE"), v)
    done = [r[0] for r in conn.execute(text(
        "UPDATE sources s SET issn_l = NULL, issns = NULL, updated_date = now() "
        "FROM unnest(CAST(:i AS bigint[]), CAST(:x AS text[])) t(i, x) "
        "WHERE s.id = t.i AND s.issn_l = t.x AND s.issns = ARRAY[t.x] "
        "AND (SELECT count(*) FROM source_issn si WHERE si.source_id = s.id) = 1 RETURNING s.id"), v)]
    n = conn.execute(text("DELETE FROM source_issn si USING unnest(CAST(:i AS bigint[]), CAST(:x AS text[])) t(i, x) "
                          "WHERE si.source_id = t.i AND si.issn = t.x AND si.source_id = ANY(:d)"), {**v, "d": done}).rowcount
    assert n == len(done), (n, len(done))
    receipt["reverted"], receipt["skipped"] = len(done), sorted(set(v["i"]) - set(done))
    print(f"reverted {len(done)}; left alone (changed since) {len(receipt['skipped'])}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--revert", metavar="RECEIPT")
    a = ap.parse_args()
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": a.execute, "revert_of": a.revert, "job": 3851, "status": "dry-run"}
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
