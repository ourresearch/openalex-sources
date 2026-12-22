"""oxjob #3850 (data-bugs), wave 2: the Japanese journals whose CiNii articles sat on a foreign journal with a similar English name.
handoff/oxjob3850-journals-2026-12-22.py (wave 1) plus one operation, `moves`: an ISSN that sits on the wrong record goes to the right one.

Manifest (work/w2_registry_manifest.json in the job folder): {"entries": [...], "mints": [...], "moves": [{issn, frm, to}]}.
  moves:   first; refused unless the ISSN is on `frm` now. `frm` keeps its other ISSNs, its issn_l is re-derived from them (or NULL).
  entries: apply_entry() of handoff/oxjob1223-source-corrections-2026-12-07.py, unchanged (identity guard on expect_name;
           display_name, add_issns, alt_add; an ISSN on another source refuses the entry).
  mints:   refused when an ISSN is already on a source, or an ISSN-less source has the same normalised name.
All or nothing: one refusal rolls the whole transaction back.

  run-registry handoff/oxjob3850-journals-w2-2026-12-22.py <manifest.json> [--execute]     dry run by default
  run-registry handoff/oxjob3850-journals-w2-2026-12-22.py <manifest.json> --selftest      apply, revert, compare, roll back
  run-registry handoff/oxjob3850-journals-w2-2026-12-22.py --revert <receipt.json> [--skip-mints] [--execute]
Receipt: <manifest>.receipt.json, written as .pending.json before the commit and renamed after it; an existing one is never
overwritten. Revert compares each record with what this run left and refuses on drift; it deletes a mint only while nothing
else points at it. Run the mint half only after the job's wave 2 article_page_journal_sources rows are gone AND a night published.
"""
import importlib.util
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402
from sources_lib import (MatchContext, mint_source, normalize_name, recompute_listed_in, resolve_issn_l,  # noqa: E402
                         sync_issn_l_flags)

JOB = 3850
spec = importlib.util.spec_from_file_location("fixes1223", os.path.join(HERE, "oxjob1223-source-corrections-2026-12-07.py"))
fx = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fx)


class Rollback(Exception):
    pass


def need(ok, why):
    if not ok:
        raise SystemExit(f"STOP, rolled back: {why}")


def state(conn, ids):
    """Every field this job may change, as plain JSON values."""
    out = {}
    for r in conn.execute(text("SELECT id, display_name, type, alternate_titles, issn_l, display_name_before_override, "
                               "override_timestamp::text AS override_timestamp FROM sources WHERE id = ANY(:i) FOR UPDATE"),
                          {"i": ids}).mappings():
        d = dict(r)
        d["issns"] = sorted(x[0] for x in conn.execute(text("SELECT issn FROM source_issn WHERE source_id = :i"), {"i": r["id"]}))
        out[str(r["id"])] = d
    return out


def set_issns(conn, sid, issns, issn_l=None):
    """Leave source sid with exactly these ISSNs. issn_l goes to NULL first: it must always be one of the source's own (FK)."""
    conn.execute(text("UPDATE sources SET issn_l = NULL, updated_date = now() WHERE id = :i"), {"i": sid})
    conn.execute(text("DELETE FROM source_issn WHERE source_id = :i AND NOT (issn = ANY(:k))"), {"i": sid, "k": issns})
    for x in issns:
        conn.execute(text("INSERT INTO source_issn (source_id, issn, is_issn_l) VALUES (:i, :x, FALSE) ON CONFLICT (issn) DO NOTHING"), {"i": sid, "x": x})
    if issns:
        conn.execute(text("UPDATE sources SET issn_l = :l WHERE id = :i"), {"i": sid, "l": issn_l or resolve_issn_l(conn, issns, member_only=True)})
    sync_issn_l_flags(conn, sid)


def apply(conn, man):
    ids = [e["source_id"] for e in man["entries"]]
    need(len(set(ids)) == len(ids), "one entry per source")
    ids = sorted(set(ids) | {m[k] for m in man["moves"] for k in ("frm", "to")})
    rec = {"oxjob": JOB, "before": state(conn, ids), "changed": {}, "skipped": {}, "minted": [], "refused": []}
    for m in man["moves"]:
        for k in ("frm", "to"):
            b = rec["before"].get(str(m[k]))
            need(b and b["display_name"] == m["expect_" + k] and b["type"] == "journal", f"move {m}: {k} is {b}")
    for frm in sorted({m["frm"] for m in man["moves"]}):
        mv = [m["issn"] for m in man["moves"] if m["frm"] == frm]
        need(set(mv) <= set(rec["before"][str(frm)]["issns"]), f"{mv} not all on {frm}")
        set_issns(conn, frm, [i for i in rec["before"][str(frm)]["issns"] if i not in mv])
    for to in sorted({m["to"] for m in man["moves"]}):
        got = fx.add_issns(conn, to, [m["issn"] for m in man["moves"] if m["to"] == to])
        need(len(got) == sum(m["to"] == to for m in man["moves"]), f"moves to {to}: only {got}")
    for e in man["entries"]:
        try:
            rec["changed"][str(e["source_id"])] = fx.apply_entry(conn, e)
        except fx.Skip as s:
            need(False, f"{e['entry']}: {s}")
    ctx = MatchContext(conn, name_link=True)
    for m in man["mints"]:
        owned = conn.execute(text("SELECT issn, source_id FROM source_issn WHERE issn = ANY(:i)"), {"i": m["issns"]}).fetchall()
        twins = [t for t, _ in ctx.name_index.get(normalize_name(m["display_name"]), []) if not ctx.sid_to_issns.get(t)]
        need(not owned and not twins, f"mint {m['display_name']}: ISSN on {owned}, same name on {twins[:5]}")
        sid = mint_source(conn, ctx, m["display_name"], source_type="journal", issns=m["issns"], publisher=m["publisher"],
                          country_code=m["country_code"], country=m["country"])
        rec["minted"].append({"source_id": sid, "name": m["display_name"], "issns": m["issns"]})
    rec["after"] = state(conn, ids)
    for e in man["entries"]:
        a = rec["after"][str(e["source_id"])]
        need(set(e["add_issns"]) <= set(a["issns"]) and a["display_name"] == e["set"].get("display_name", e["expect_name"]),
             f"{e['entry']} did not take: {a}")
    for i in {str(m[k]) for m in man["moves"] for k in ("frm", "to")}:
        want = (set(rec["before"][i]["issns"]) | {m["issn"] for m in man["moves"] if str(m["to"]) == i}) - {m["issn"] for m in man["moves"] if str(m["frm"]) == i}
        got = rec["after"][i]
        need(set(got["issns"]) == want and (got["issn_l"] in want if want else got["issn_l"] is None), f"move endpoint {i}: {got}, wanted {want}")
    rec["mints_after"] = state(conn, [m["source_id"] for m in rec["minted"]])
    rec["manifest"] = man
    print("listed_in rows changed", recompute_listed_in(conn), "| entries", len(rec["changed"]), "| minted", len(rec["minted"]))
    return rec


def undo(conn, rec, mints=True):
    ids = [int(i) for i in rec["before"]]
    now = state(conn, ids)
    drift = {i: (now.get(i), rec["after"][i]) for i in rec["after"] if now.get(i) != rec["after"][i]}
    need(not drift, f"records changed since this run, settle them by hand: {drift}")
    for i, b in rec["before"].items():  # first drop what this run added, everywhere, then put back what it took
        set_issns(conn, int(i), [x for x in rec["after"][i]["issns"] if x in b["issns"]])
    for i, b in rec["before"].items():
        set_issns(conn, int(i), b["issns"], b["issn_l"])
        conn.execute(text("UPDATE sources SET display_name = :d, alternate_titles = CAST(:a AS JSONB), issn_l = :l, "
                          "display_name_before_override = :o, override_timestamp = CAST(:t AS timestamptz), updated_date = now() "
                          "WHERE id = :id"),
                     {"d": b["display_name"], "a": None if b["alternate_titles"] is None else json.dumps(b["alternate_titles"], ensure_ascii=False),
                      "l": b["issn_l"], "o": b["display_name_before_override"], "t": b["override_timestamp"], "id": int(i)})
        sync_issn_l_flags(conn, int(i))
    back = state(conn, ids)
    need(all(back[i]["issns"] == rec["before"][i]["issns"] and back[i]["issn_l"] == rec["before"][i]["issn_l"] for i in back), "ISSNs did not come back")
    if mints:
        have = state(conn, [m["source_id"] for m in rec["minted"]])
        changed = [i for i, a in rec["mints_after"].items() if have.get(i) != a]
        need(not changed, f"minted records changed since, keep them (--skip-mints): {changed}")
        for m in rec["minted"]:
            p = {"i": m["source_id"]}
            used = {t: conn.execute(text(q), p).scalar() for t, q in {
                "endpoints": "SELECT count(*) FROM oai_pmh_endpoint WHERE source_id = :i",
                "merges": "SELECT count(*) FROM source_merge WHERE winner_id = :i OR loser_id = :i",
                "datacite": "SELECT count(*) FROM source_datacite_id WHERE source_id = :i"}.items()}
            held = sorted(x[0] for x in conn.execute(text("SELECT issn FROM source_issn WHERE source_id = :i"), p))
            need(not any(used.values()) and held == sorted(m["issns"]), f"mint {m} now used: {used}, ISSNs {held}")
            conn.execute(text("UPDATE sources SET issn_l = NULL WHERE id = :i"), p)
            conn.execute(text("DELETE FROM source_issn WHERE source_id = :i"), p)
            need(conn.execute(text("DELETE FROM sources WHERE id = :i"), p).rowcount == 1, f"mint {m} not deleted")
    print("restored", len(ids), "records; mints deleted:", len(rec["minted"]) if mints else "left in place",
          "| listed_in rows changed", recompute_listed_in(conn))


def main(argv):
    flags = {a for a in argv if a.startswith("--")}
    path = [a for a in argv if not a.startswith("--")][0]
    execute = "--execute" in flags
    data = json.load(open(path, encoding="utf-8"))
    if "--revert" in flags:
        need(data.get("execute") and data.get("oxjob") == JOB and data.get("committed"), "not a committed oxjob 3850 receipt")
    out, pending = path + ".receipt.json", path + ".receipt.pending.json"
    if execute and "--revert" not in flags:
        need(not os.path.exists(out) and not os.path.exists(pending), "a receipt of an earlier run exists")
    try:
        with engine.begin() as conn:
            if "--revert" in flags:
                undo(conn, data, mints="--skip-mints" not in flags)
            else:
                rec = apply(conn, data)
                rec.update(run_at=datetime.now(timezone.utc).isoformat(), execute=execute, committed=False)
                if "--selftest" in flags:
                    undo(conn, json.loads(json.dumps(rec, default=str)))
                    after = state(conn, [int(i) for i in rec["before"]])
                    left = conn.execute(text("SELECT count(*) FROM sources WHERE id = ANY(:i)"), {"i": [m["source_id"] for m in rec["minted"]]}).scalar()
                    print("SELFTEST", "PASS" if after == rec["before"] and left == 0 else "FAIL",
                          {i: (after[i], rec["before"][i]) for i in after if after[i] != rec["before"][i]})
                    raise Rollback()
                if execute:
                    with open(pending, "w", encoding="utf-8") as fh:
                        json.dump(rec, fh, ensure_ascii=False, indent=1, default=str)
                        fh.flush()
                        os.fsync(fh.fileno())
            if not execute:
                raise Rollback()
        print("COMMITTED")
    except Rollback:
        print("DRY RUN - rolled back (ids above are not reserved)")
        return
    if "--revert" not in flags:
        rec["committed"] = True
        with open(out + ".tmp", "w", encoding="utf-8") as fh:  # the pending receipt stays whole until this one is on disk
            json.dump(rec, fh, ensure_ascii=False, indent=1, default=str)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(out + ".tmp", out)
        os.remove(pending)
        print("receipt:", out)


if __name__ == "__main__":
    main(sys.argv[1:])
