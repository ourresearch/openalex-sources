"""Chinese journals split over two or more records become one record, with their ISSN (oxjob #3897, 23 Dec 2026).

Two or more of our records carry the articles of one journal: Sichuan Water Power (S4306529946) and 四川水力发电 (S4306545769) are both
ISSN 1001-2184, so neither could get it (#3851 held them). Each row of the manifest is one ISSN: the record that stays, the
records that go into it, the ISSN if the record that stays has none, and its name when that has to change.

Rules (sources charter plans/sources.md § 2, D5 of 17 Jul 2026; text in oxjobs done/source-duplicate-merges/RULES-DRAFT.md):
  R10 one ISSN is one journal: an edition with no ISSN of its own goes into the journal; an edition that owns an ISSN stays apart;
  R3  a renamed journal's old record goes into the current one, which carries the current title; not when both ran side by side;
  R6  the record that holds the ISSN stays, else the one with more works; the loser's row is deleted, its id answers 301 (source_merge).
  ISSN fills: ruling D5 (RULINGS.md § 3), an outside record of the ISSN names the journal; checks as in #3851's fill.
Who decides: a blind judge per ISSN on the outside records and our records' articles; bar in oxjob #3897 BAR.md, passed before this file was pinned.

A group (one ISSN) is written whole or not at all. It is skipped, and listed in the receipt, when: a record is gone, renamed, curated
(override_timestamp) or no journal; a loser holds an ISSN, an endpoint, a DataCite id or any other row that hangs on a source; the ISSN
is held elsewhere, or is not its own linking ISSN; a new name is another live source's name. The run stops if over 3% of groups are skipped.

After it, before the night: oxjobs working/chinese-journals-we-hold-twice-under-one-issn/work/sidetables.py (the losers' copies follow them).

Run from the openalex-sources checkout, outside the End 2 End window:
    run-registry handoff/oxjob3897-chinese-journal-merges-2026-12-23.py               # dry run: apply, then revert, compare every row, roll back
    run-registry handoff/oxjob3897-chinese-journal-merges-2026-12-23.py --execute     # writes; receipt -> ...-receipt.json
    run-registry handoff/oxjob3897-chinese-journal-merges-2026-12-23.py --revert handoff/oxjob3897-chinese-journal-merges-2026-12-23-receipt.json [--execute]
Revert, per group and only where the surviving record still reads as this run left it: the losers' rows come back as they were, the
survivor gets its old values, the added ISSN and the source_merge rows go. Groups changed since are left alone and listed.
"""
import argparse
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402
from sources_lib import clean_control_chars, normalize_name, recompute_listed_in  # noqa: E402

if not __debug__:
    sys.exit("refusing to run under python -O: the guards below are asserts")
BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "oxjob3897-chinese-journal-merges-2026-12-23")
MANIFEST, RECEIPT = BASE + ".json", BASE + "-receipt.json"
MANIFEST_SHA256 = "40ad09c48756206f5734329b47eb744e006dbab756918f5a97219acbe54f6466"
JOB, RULE = 3897, "oxjob3897_one_issn_one_journal"
MAX_SKIP_SHARE = 0.03
UNITS = (("publisher", "publisher_id", "institution_id"), ("country", "country_code"), ("homepage_url",), ("wikidata_id",))
WCOLS = ["display_name", "alternate_titles", "issn_l", "issns"] + [c for u in UNITS for c in u]
DERIVED = ("source_works_count", "source_publication_years")   # rebuilt by jobs/refresh_source_stats.py; kept in the receipt all the same
HANGS_ON = ("source_issn", "oai_pmh_endpoint", "source_datacite_id", "source_oa_override", "host_check_queue", "ojs_beacon_mint",
            "source_crossref_publisher", "source_ndl_journal", "conference_retype_log", "mirabel_access")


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
    assert len(every) == len(set(every)), "a record in two groups"
    assert len({g["issn"] for g in rows}) == len(rows), "an ISSN twice"
    assert all(g["witness"] for g in rows if g["fill"]), "a fill without its outside witness"
    final = {}
    for g in rows:
        final.setdefault(normalize_name(g["new_name"] or g["name"]), []).append(g)
    assert not [n for n, x in final.items() if len(x) > 1 and any(g["new_name"] for g in x)], "a new name is another group's name"
    return rows, digest


def rows_of(conn, ids, lock=False):
    return {r[0]["id"]: r[0] for r in conn.execute(text(
        "SELECT to_jsonb(s) FROM sources s WHERE id = ANY(:i) ORDER BY id" + (" FOR UPDATE" if lock else "")), {"i": ids})}


def merged_values(w, g, losers):
    """the surviving record's new values: it keeps all it has; names of the losers join its alternate titles; empty units fill from the biggest loser"""
    v = {c: w[c] for c in WCOLS}
    if g["new_name"]:
        v["display_name"] = g["new_name"]
    alts, have = list(w["alternate_titles"] or []), {(t or "").strip().lower() for t in (w["alternate_titles"] or []) + [v["display_name"]]}
    for t in ([w["display_name"]] if g["new_name"] else []) + [t for x in losers for t in [x["display_name"]] + list(x["alternate_titles"] or [])]:
        t = clean_control_chars((t or "").strip())
        if t and t.lower() not in have:
            alts.append(t)
            have.add(t.lower())
    v["alternate_titles"] = alts
    for u in UNITS:
        if all(w[c] is None for c in u):
            src = next((x for x in losers if x[u[0]] is not None), None)
            if src:
                v.update({c: src[c] for c in u})
    if g["fill"]:
        v["issn_l"], v["issns"] = g["fill"], [g["fill"]]
    return v


def write_winners(conn, recs):
    """set WCOLS on each record from a JSON row, typed by the table itself"""
    sets = ", ".join(f"{c} = t.{c}" for c in WCOLS)
    n = conn.execute(text(f"UPDATE sources s SET {sets}, updated_date = now() FROM jsonb_populate_recordset(NULL::sources, CAST(:j AS jsonb)) t "
                          "WHERE s.id = t.id"), {"j": json.dumps(recs, ensure_ascii=False)}).rowcount
    assert n == len(recs), ("winners written", n, len(recs))


def apply(conn, receipt):
    groups, receipt["manifest_sha256"] = load()
    ids = [i for g in groups for i in [g["winner"]] + [x["id"] for x in g["losers"]]]
    lose = [x["id"] for g in groups for x in g["losers"]]
    fills = [g["fill"] for g in groups if g["fill"]]
    names = [normalize_name(g["new_name"]) for g in groups if g["new_name"]]
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    conn.execute(text("SET LOCAL statement_timeout = '60s'"))
    # slow reads first, before any lock: the ISSN table (2.6M rows, static) and who else carries a new name
    linking = dict(conn.execute(text("SELECT issn, issn_l FROM issn_to_issnl WHERE issn = ANY(:x)"), {"x": fills}).fetchall())
    family = {i: i for i in fills}
    family.update(conn.execute(text("SELECT m.issn, m.issn_l FROM issn_to_issnl m JOIN unnest(CAST(:x AS text[])) v(l) ON v.l = m.issn_l"),
                               {"x": sorted(set(linking.values()))}).fetchall())
    taken, wanted = {}, set(names)
    if names:
        for sid, n in conn.execute(text("SELECT id, display_name FROM sources WHERE id <> ALL(:i)"), {"i": ids}):
            n = normalize_name(n or "")
            if n in wanted:
                taken[n] = sid
    # nobody else may add or move an ISSN from here until this commits (readers go on), so the checks below stay true
    conn.execute(text("LOCK TABLE source_issn IN SHARE ROW EXCLUSIVE MODE"))
    receipt["locked"] = time.monotonic()
    cur = rows_of(conn, ids, lock=True)
    hangs = {}
    for t in HANGS_ON:
        for (sid,) in conn.execute(text(f"SELECT DISTINCT source_id FROM {t} WHERE source_id = ANY(:i)"), {"i": lose}):
            hangs.setdefault(sid, t)
    has = {r[0] for r in conn.execute(text("SELECT DISTINCT source_id FROM source_issn WHERE source_id = ANY(:i)"), {"i": ids})}
    held = {}
    for i, sid in conn.execute(text(
            "SELECT si.issn, si.source_id FROM source_issn si JOIN unnest(CAST(:x AS text[])) v(i) ON v.i = si.issn "
            "UNION SELECT e.i, s.id FROM sources s CROSS JOIN LATERAL unnest(s.issns) e(i) JOIN unnest(CAST(:x AS text[])) v(i) ON v.i = e.i WHERE s.issns && CAST(:x AS text[])"),
            {"x": sorted(family)}):
        held.setdefault(family[i], sid)
    todo, receipt["skipped"] = [], {}
    for g in groups:
        w, L = cur.get(g["winner"]), [cur.get(x["id"]) for x in g["losers"]]
        why = None
        if w is None or None in L:
            why = "a record is gone"
        elif any(x["type"] != "journal" for x in [w] + L):
            why = "not a journal"
        elif any(x["override_timestamp"] for x in L) or (g["new_name"] and w["override_timestamp"]):
            why = "curated"
        elif w["display_name"] != g["name"] or [x["display_name"] for x in L] != [x["name"] for x in g["losers"]]:
            why = "renamed since"
        elif any(x["id"] in hangs or x["issn_l"] or x["issns"] for x in L):
            why = f"a loser has a row in {next((hangs[x['id']] for x in L if x['id'] in hangs), 'issns')}"
        elif g["fill"] and (w["id"] in has or w["issn_l"] or w["issns"]):
            why = "the record that stays has an ISSN now"
        elif g["fill"] and g["fill"] in held:
            why = f"ISSN held by S{held[g['fill']]}"
        elif g["fill"] and linking.get(g["fill"]) != g["fill"]:
            why = "not its own linking ISSN in the ISSN table"
        elif not g["fill"] and (g["issn"] not in (w["issns"] or []) or sorted(w["issns"]) != g["win_issns"]):
            why = "the ISSNs of the record that stays changed"
        elif g["new_name"] and normalize_name(g["new_name"]) in taken:
            why = f"S{taken[normalize_name(g['new_name'])]} has that name"
        if why:
            receipt["skipped"][g["issn"]] = why
        else:
            todo.append((g, w, L))
    assert len(receipt["skipped"]) <= MAX_SKIP_SHARE * len(groups), ("too many skipped", len(receipt["skipped"]), list(receipt["skipped"].items())[:12])
    after = [dict(id=w["id"], **merged_values(w, g, L)) for g, w, L in todo]
    gone = [x["id"] for _, _, L in todo for x in L]
    filled = [(g["winner"], g["fill"]) for g, _, _ in todo if g["fill"]]
    receipt["before"] = {str(x["id"]): x for _, w, L in todo for x in [w] + L}
    receipt["groups"] = [dict(issn=g["issn"], winner=g["winner"], losers=[x["id"] for x in L], fill=g["fill"], new_name=g["new_name"]) for g, _, L in todo]
    n = conn.execute(text("INSERT INTO source_issn (source_id, issn, is_issn_l) SELECT t.i, t.x, TRUE FROM unnest(CAST(:i AS bigint[]), CAST(:x AS text[])) t(i, x)"),
                     {"i": [f[0] for f in filled], "x": [f[1] for f in filled]}).rowcount
    assert n == len(filled), ("ISSN rows", n, len(filled))
    write_winners(conn, after)
    n = conn.execute(text("INSERT INTO source_merge (loser_id, winner_id, rule, source_feed, detail) SELECT l, w, :r, 'cqvip_cnki', d "
                          "FROM jsonb_to_recordset(CAST(:j AS jsonb)) t(l bigint, w bigint, d jsonb)"), {"r": RULE, "j": json.dumps([
                              dict(l=x["id"], w=g["winner"], d=dict(oxjob=JOB, issn=g["issn"], role=m["role"], loser_name=x["display_name"]))
                              for g, _, L in todo for x, m in zip(L, g["losers"])], ensure_ascii=False)}).rowcount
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
    print(f"groups {len(todo)} of {len(groups)}; merged {len(gone)}, ISSNs added {len(filled)}, renamed {sum(bool(g['new_name']) for g, _, _ in todo)}; skipped {receipt['skipped']}", flush=True)


def revert(conn, prior, receipt):
    assert prior.get("job") == JOB and prior.get("groups"), "not a receipt of this script"
    before, after = prior["before"], prior["after"]
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    conn.execute(text("SET LOCAL statement_timeout = '60s'"))
    conn.execute(text("LOCK TABLE source_issn IN SHARE ROW EXCLUSIVE MODE"))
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
    fills = [(g["winner"], g["fill"]) for g in todo if g["fill"]]
    write_winners(conn, [dict(id=g["winner"], **{c: before[str(g["winner"])][c] for c in WCOLS}) for g in todo])
    n = conn.execute(text("DELETE FROM source_issn si USING unnest(CAST(:i AS bigint[]), CAST(:x AS text[])) t(i, x) WHERE si.source_id = t.i AND si.issn = t.x"),
                     {"i": [f[0] for f in fills], "x": [f[1] for f in fills]}).rowcount
    assert n == len(fills), ("ISSN rows removed", n, len(fills))
    n = conn.execute(text("INSERT INTO sources OVERRIDING SYSTEM VALUE SELECT * FROM jsonb_populate_recordset(NULL::sources, CAST(:j AS jsonb))"),
                     {"j": json.dumps([before[str(x)] for x in lose], ensure_ascii=False)}).rowcount
    assert n == len(lose), ("losers back", n, len(lose))
    n = conn.execute(text("DELETE FROM source_merge WHERE rule = :r AND loser_id = ANY(:i)"), {"r": RULE, "i": lose}).rowcount
    assert n == len(lose), ("merge rows removed", n, len(lose))
    for t in DERIVED:
        conn.execute(text(f"INSERT INTO {t} SELECT * FROM jsonb_populate_recordset(NULL::{t}, CAST(:j AS jsonb))"),
                     {"j": json.dumps([x for x in prior["derived"][t] if x["source_id"] in set(lose)], ensure_ascii=False, default=str)})
    receipt["reverted"], receipt["groups"] = len(todo), todo   # sidetables.py --revert undoes exactly these
    print(f"reverted {len(todo)} groups, {len(lose)} records back; left alone {len(receipt['left_alone'])}", flush=True)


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
            if not a.revert:
                print(f"source_issn locked for {time.monotonic() - receipt.pop('locked'):.1f} s so far", flush=True)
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
