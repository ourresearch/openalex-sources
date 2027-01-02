"""Sources named with a NASA ADS filing code get the series' real name (oxjob #4158, 2 Jan 2027).

Microsoft Academic Graph named ~270 records with the journal code of an ADS bibcode: "AGUFM" holds 181K abstracts of the AGU Fall Meeting, which also has a
record under its real name. Each row of the manifest is one record that stays: the code records that go into it, or its new name when the code record is the only one.

Rules (sources charter plans/sources.md section 2): one series is one record; the old record of a renamed or translated journal goes into the journal; the record with
the ISSN stays, else the one with more works under its real name. The code stays searchable as an alternate title. Nothing else is carried over: not is_core (an edition of the
CWTS list names ids, and ids merged since are skipped, #2478), not a code record's country, publisher or Wikidata id (EGUGA said Tunisia).
Who decides: every pair read by hand, then by two outside models; bar in oxjob #4158 BAR.md.

The run stops when: a record is gone, renamed or curated (override_timestamp) since; a code record holds
an ISSN, an endpoint or any other row that hangs on a source; a new name is another live source's name. One skipped row stops the run: copies filed under the wrong code go to another row's record, so the rows stand or fall together.

Around it, outside the End 2 End window: oxjobs sources-named-with-ads-codes/work/sidetables.py stage (before), apply (after): the code records' copies follow them.

    run-registry handoff/oxjob4158-ads-code-names-2027-01-02.py               # dry run: apply, then revert, compare every row, roll back
    run-registry handoff/oxjob4158-ads-code-names-2027-01-02.py --execute     # writes; receipt -> ...-receipt.json
    run-registry handoff/oxjob4158-ads-code-names-2027-01-02.py --revert handoff/oxjob4158-ads-code-names-2027-01-02-receipt.json [--execute]
Revert, per row and only where the surviving record still reads as this run left it: the code records come back as they were, the survivor gets its old values, the
source_merge rows go. Rows changed since are left alone and listed.
"""
import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402
from sources_lib import clean_control_chars, normalize_name, recompute_listed_in  # noqa: E402

if not __debug__:
    sys.exit("refusing to run under python -O: the guards below are asserts")
BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "oxjob4158-ads-code-names-2027-01-02")
MANIFEST, RECEIPT = BASE + ".json", BASE + "-receipt.json"
MANIFEST_SHA256 = "96f611e24fed2a78981de0cbdb870b59169bef3c8f143249f49e026776714ba0"
JOB, RULE = 4158, "oxjob4158_ads_code_is_the_series"
WCOLS = ["display_name", "alternate_titles"]
DERIVED = ("source_works_count", "source_publication_years")   # rebuilt by jobs/refresh_source_stats.py; kept in the receipt all the same
NOT_HANGING = DERIVED + ("source_merge",)


class DryRun(Exception):
    pass


def save(path, receipt):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(receipt, f, ensure_ascii=False, default=str)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def load():
    raw = open(MANIFEST, "rb").read()
    digest = hashlib.sha256(raw).hexdigest()
    assert digest == MANIFEST_SHA256, f"the manifest is not the reviewed one: sha256 {digest}"
    rows = json.loads(raw)
    every = [i for g in rows for i in [g["winner"]] + [x["id"] for x in g["losers"]]]
    assert len(every) == len(set(every)), "a record in two rows"
    assert all(bool(g["losers"]) != bool(g["new_name"]) for g in rows), "a row is a merge or a rename"
    names = [normalize_name(g["new_name"]) for g in rows if g["new_name"]]
    assert len(names) == len(set(names)) and not set(names) & {normalize_name(g["name"]) for g in rows}, "a new name is another row's name"
    return rows, digest


def rows_of(conn, ids, lock=False):
    return {r[0]["id"]: r[0] for r in conn.execute(text(
        "SELECT to_jsonb(s) FROM sources s WHERE id = ANY(:i) ORDER BY id" + (" FOR UPDATE" if lock else "")), {"i": ids})}


def merged_values(w, g, losers):
    """the surviving record keeps all it has; the codes (and any other names of the code records) join its alternate titles"""
    v = {c: w[c] for c in WCOLS}
    if g["new_name"]:
        v["display_name"] = g["new_name"]
    alts, have = list(w["alternate_titles"] or []), {(t or "").strip() for t in (w["alternate_titles"] or []) + [v["display_name"]]}
    for t in ([w["display_name"]] if g["new_name"] else []) + [t for x in losers for t in [x["display_name"]] + list(x["alternate_titles"] or [])]:
        t = clean_control_chars((t or "").strip())
        if t and t not in have:
            alts.append(t)
            have.add(t)
    v["alternate_titles"] = alts
    return v


def write_winners(conn, recs):
    """set WCOLS on each record from a JSON row, typed by the table itself"""
    sets = ", ".join(f"{c} = t.{c}" for c in WCOLS)
    n = conn.execute(text(f"UPDATE sources s SET {sets}, updated_date = now() FROM jsonb_populate_recordset(NULL::sources, CAST(:j AS jsonb)) t "
                          "WHERE s.id = t.id"), {"j": json.dumps(recs, ensure_ascii=False)}).rowcount
    assert n == len(recs), ("winners written", n, len(recs))


def hanging(conn, lose):
    """code records that any other table points at (every base table with a source_id column this login can read), except derived counts and the merge ledger"""
    out = {}
    for t, readable in conn.execute(text(
            "SELECT c.table_name, has_table_privilege(quote_ident(c.table_schema) || '.' || quote_ident(c.table_name), 'SELECT') FROM information_schema.columns c "
            "JOIN information_schema.tables b USING (table_schema, table_name) WHERE c.column_name = 'source_id' AND c.table_schema = 'public' AND b.table_type = 'BASE TABLE' ORDER BY 1")).fetchall():
        if t in NOT_HANGING:
            continue
        assert readable, f"cannot read {t}: no way to tell what hangs on a code record"
        for (sid,) in conn.execute(text(f'SELECT DISTINCT source_id FROM "{t}" WHERE source_id::text = ANY(:i)'), {"i": [str(x) for x in lose]}):
            out.setdefault(int(sid), t)
    other = [x for x in conn.execute(text(
        "SELECT c.conrelid::regclass::text, a.attname FROM pg_constraint c JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey) "
        "WHERE c.contype = 'f' AND c.confrelid = 'sources'::regclass AND a.attname <> 'source_id'")).fetchall()]
    assert not other, ("tables that point at sources through another column", other)
    return out


def apply(conn, receipt):
    groups, receipt["manifest_sha256"] = load()
    ids = [i for g in groups for i in [g["winner"]] + [x["id"] for x in g["losers"]]]
    lose = [x["id"] for g in groups for x in g["losers"]]
    wanted = {normalize_name(g["new_name"]) for g in groups if g["new_name"]}
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    conn.execute(text("SET LOCAL statement_timeout = '60s'"))
    # slow reads first, before any lock: who else carries a new name, and what hangs on a code record
    taken = {}
    for sid, n in conn.execute(text("SELECT id, display_name FROM sources WHERE id <> ALL(:i)"), {"i": ids}):
        if normalize_name(n or "") in wanted:
            taken[normalize_name(n)] = sid
    cur = rows_of(conn, ids, lock=True)
    hangs = hanging(conn, lose)   # after the lock: a new row that points at a locked source waits for this to end
    todo, receipt["skipped"] = [], {}
    for g in groups:
        w, L = cur.get(g["winner"]), [cur.get(x["id"]) for x in g["losers"]]
        why = None
        if w is None or None in L:
            why = "a record is gone"
        elif any(x["override_timestamp"] for x in L) or (g["new_name"] and w["override_timestamp"]):
            why = "curated"
        elif w["display_name"] != g["name"] or [x["display_name"] for x in L] != [x["name"] for x in g["losers"]]:
            why = "renamed since"
        elif any(x["id"] in hangs or x["issn_l"] or x["issns"] for x in L):
            why = f"a code record has a row in {next((hangs[x['id']] for x in L if x['id'] in hangs), 'issns')}"
        elif g["new_name"] and normalize_name(g["new_name"]) in taken:
            why = f"S{taken[normalize_name(g['new_name'])]} has that name"
        if why:
            receipt["skipped"][str(g["winner"])] = why
        else:
            todo.append((g, w, L))
    assert not receipt["skipped"], ("rows that can't be written", len(receipt["skipped"]), list(receipt["skipped"].items())[:12])
    after = [dict(id=w["id"], **merged_values(w, g, L)) for g, w, L in todo]
    gone = [x["id"] for _, _, L in todo for x in L]
    receipt["before"] = {str(x["id"]): x for _, w, L in todo for x in [w] + L}
    receipt["groups"] = [dict(winner=g["winner"], losers=[x["id"] for x in L], new_name=g["new_name"]) for g, _, L in todo]
    write_winners(conn, after)
    n = conn.execute(text("INSERT INTO source_merge (loser_id, winner_id, rule, source_feed, detail) SELECT l, w, :r, 'nasa_ads', d "
                          "FROM jsonb_to_recordset(CAST(:j AS jsonb)) t(l bigint, w bigint, d jsonb)"), {"r": RULE, "j": json.dumps([
                              dict(l=x["id"], w=g["winner"], d=dict(oxjob=JOB, loser_name=x["display_name"]))
                              for g, _, L in todo for x in L], ensure_ascii=False)}).rowcount
    assert n == len(gone), ("merge rows", n, len(gone))
    receipt["derived"] = {}
    for t in DERIVED:
        receipt["derived"][t] = [r[0] for r in conn.execute(text(f"SELECT to_jsonb(t) FROM {t} t WHERE source_id = ANY(:i)"), {"i": gone})]
        conn.execute(text(f"DELETE FROM {t} WHERE source_id = ANY(:i)"), {"i": gone})
    n = conn.execute(text("DELETE FROM sources WHERE id = ANY(:i)"), {"i": gone}).rowcount
    assert n == len(gone), ("losers deleted", n, len(gone))
    now = rows_of(conn, [w["id"] for _, w, _ in todo])
    for a in after:
        assert all(now[a["id"]][c] == a[c] for c in WCOLS), ("read back differs", a["id"])
    receipt["after"] = {str(a["id"]): a for a in after}
    print(f"rows {len(todo)} of {len(groups)}; merged {len(gone)}, renamed {sum(bool(g['new_name']) for g, _, _ in todo)}; skipped {receipt['skipped']}", flush=True)


def revert(conn, prior, receipt):
    assert prior.get("job") == JOB and prior.get("groups"), "not a receipt of this script"
    before, after = prior["before"], prior["after"]
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    conn.execute(text("SET LOCAL statement_timeout = '60s'"))
    cur = rows_of(conn, [g["winner"] for g in prior["groups"]], lock=True)
    back = {r[0] for r in conn.execute(text("SELECT id FROM sources WHERE id = ANY(:i)"), {"i": [x for g in prior["groups"] for x in g["losers"]]})}
    todo, receipt["left_alone"] = [], []
    for g in prior["groups"]:
        w = cur.get(g["winner"])
        same = w is not None and not back & set(g["losers"]) and all(w[c] == after[str(g["winner"])][c] for c in WCOLS)
        (todo if same else receipt["left_alone"]).append(g)
    if not todo:
        print("nothing to revert")
        return
    lose = [x for g in todo for x in g["losers"]]
    write_winners(conn, [dict(id=g["winner"], **{c: before[str(g["winner"])][c] for c in WCOLS}) for g in todo])
    n = conn.execute(text("INSERT INTO sources OVERRIDING SYSTEM VALUE SELECT * FROM jsonb_populate_recordset(NULL::sources, CAST(:j AS jsonb))"),
                     {"j": json.dumps([before[str(x)] for x in lose], ensure_ascii=False)}).rowcount
    assert n == len(lose), ("losers back", n, len(lose))
    n = conn.execute(text("DELETE FROM source_merge WHERE rule = :r AND loser_id = ANY(:i)"), {"r": RULE, "i": lose}).rowcount
    assert n == len(lose), ("merge rows removed", n, len(lose))
    for t in DERIVED:
        conn.execute(text(f"INSERT INTO {t} SELECT * FROM jsonb_populate_recordset(NULL::{t}, CAST(:j AS jsonb))"),
                     {"j": json.dumps([x for x in prior["derived"][t] if x["source_id"] in set(lose)], ensure_ascii=False, default=str)})
    receipt["reverted"], receipt["groups"] = len(todo), todo   # sidetables.py --revert undoes exactly these
    print(f"reverted {len(todo)} rows, {len(lose)} records back; left alone {len(receipt['left_alone'])}", flush=True)


def round_trip(conn, receipt):
    """dry run: undo it again in the same transaction and compare every row with what it was"""
    r2 = {}
    revert(conn, dict(receipt, job=JOB), r2)
    assert not r2["left_alone"], ("the revert left groups alone", len(r2["left_alone"]))
    now = rows_of(conn, [int(i) for i in receipt["before"]])
    drop = ("updated_date", "listed_in")
    bad = [i for i, x in receipt["before"].items() if {k: v for k, v in x.items() if k not in drop} != {k: v for k, v in now[int(i)].items() if k not in drop}]
    assert not bad, ("rows differ after the revert", len(bad), bad[:5])
    for t in DERIVED:
        n = [r[0] for r in conn.execute(text(f"SELECT to_jsonb(t) FROM {t} t WHERE source_id = ANY(:i)"), {"i": [x for g in receipt["groups"] for x in g["losers"]]})]
        key = lambda x: json.dumps(x, sort_keys=True, default=str)
        assert sorted(map(key, n)) == sorted(map(key, receipt["derived"][t])), (t, "differs after the revert")
    js = [r[0] for r in conn.execute(text("SELECT column_name FROM information_schema.columns WHERE table_name = 'sources' AND data_type = 'jsonb'"))]
    nulls = conn.execute(text("SELECT count(*) FROM sources WHERE id = ANY(:i) AND (" + " OR ".join(f"{c} = 'null'::jsonb" for c in js) + ")"), {"i": [int(i) for i in receipt["before"]]}).scalar()
    assert not nulls, ("a NULL came back as a JSON null", nulls)
    conn.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
    print(f"round trip: {len(now)} of {len(receipt['before'])} rows as they were", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--revert", metavar="RECEIPT")
    a = ap.parse_args()
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": a.execute, "revert_of": a.revert, "job": JOB, "status": "dry-run"}
    out = RECEIPT.replace("-receipt", "-revert-receipt") if a.revert else RECEIPT
    assert not (a.execute and os.path.exists(out)), f"{out} exists: one receipt per write"
    try:
        with engine.begin() as conn:
            if a.revert:
                revert(conn, json.load(open(a.revert, encoding="utf-8")), receipt)
            else:
                apply(conn, receipt)
                conn.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
            print("listed_in changed", recompute_listed_in(conn), flush=True)
            if not a.execute:
                if not a.revert:
                    round_trip(conn, receipt)
                raise DryRun()
            receipt["status"] = "pending"
            save(out, receipt)   # on disk before the commit
        receipt["status"] = "committed"
        save(out, receipt)
        print(f"COMMITTED; receipt {out}")
    except DryRun:
        print("DRY RUN, rolled back")


if __name__ == "__main__":
    main()
