"""oxjob #3850 (data-bugs): the East Asian journals whose articles sat on a foreign journal with a similar English name.
Renames records still under a former title, fills ISSNs, and mints two journals OpenAlex does not hold.

Manifest (work/registry_manifest_3850.json in the job folder): {"entries": [...], "mints": [...]}.
  entries: apply_entry() of handoff/oxjob1223-source-corrections-2026-12-07.py, unchanged (identity guard on expect_name;
           display_name, add_issns, alt_add; an ISSN on another source refuses the entry).
  mints:   the refusals of handoff/oxjob2647-cnki-journals-2026-11-26.py: an ISSN already on a source, or an ISSN-less
           source of the same normalised name.
All or nothing: one entry skipped or one mint refused rolls the whole transaction back (outside reviews, 22 Dec).

  python3 run_registry.py handoff/oxjob3850-journals-2026-12-22.py <manifest.json> [--execute]     dry run by default
  python3 run_registry.py handoff/oxjob3850-journals-2026-12-22.py <manifest.json> --selftest      apply, revert, compare, roll back
  python3 run_registry.py handoff/oxjob3850-journals-2026-12-22.py --revert <receipt.json> [--skip-mints] [--execute]
Receipt: <manifest>.receipt.json, written as .pending.json before the commit and renamed after it; an existing one is never
overwritten. Revert compares each record with what this run left and refuses on drift; it deletes a mint only while nothing
else points at it. Run the mint half only after the job's article_page_journal_sources rows are gone AND a night published.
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
from sources_lib import (MatchContext, mint_source, normalize_name, recompute_listed_in,  # noqa: E402
                         refresh_issns_column, sync_issn_l_flags)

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
    for r in conn.execute(text("SELECT id, display_name, alternate_titles, issn_l, display_name_before_override, "
                               "override_timestamp::text AS override_timestamp FROM sources WHERE id = ANY(:i) FOR UPDATE"),
                          {"i": ids}).mappings():
        d = dict(r)
        d["issns"] = sorted(x[0] for x in conn.execute(text("SELECT issn FROM source_issn WHERE source_id = :i"), {"i": r["id"]}))
        out[str(r["id"])] = d
    return out


def apply(conn, man):
    ids = [e["source_id"] for e in man["entries"]]
    need(len(set(ids)) == len(ids), "one entry per source")
    rec = {"oxjob": JOB, "before": state(conn, ids), "changed": {}, "skipped": {}, "minted": [], "refused": []}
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
    print("listed_in rows changed", recompute_listed_in(conn), "| entries", len(rec["changed"]), "| minted", len(rec["minted"]))
    return rec


def undo(conn, rec, mints=True):
    ids = [int(i) for i in rec["before"]]
    now = state(conn, ids)
    drift = {i: (now.get(i), rec["after"][i]) for i in rec["after"] if now.get(i) != rec["after"][i]}
    need(not drift, f"records changed since this run, settle them by hand: {drift}")
    for i, b in rec["before"].items():
        added = sorted(set(rec["after"][i]["issns"]) - set(b["issns"]))
        conn.execute(text("UPDATE sources SET display_name = :d, alternate_titles = CAST(:a AS JSONB), issn_l = :l, "
                          "display_name_before_override = :o, override_timestamp = CAST(:t AS timestamptz), updated_date = now() "
                          "WHERE id = :id"),
                     {"d": b["display_name"], "a": None if b["alternate_titles"] is None else json.dumps(b["alternate_titles"], ensure_ascii=False),
                      "l": b["issn_l"], "o": b["display_name_before_override"], "t": b["override_timestamp"], "id": int(i)})
        n = conn.execute(text("DELETE FROM source_issn WHERE source_id = :id AND issn = ANY(:i)"), {"id": int(i), "i": added}).rowcount
        need(n == len(added), f"{i}: removed {n} of {added}")
        sync_issn_l_flags(conn, int(i))
        refresh_issns_column(conn, int(i))
    if mints:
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
        json.dump(rec, open(pending, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
        os.replace(pending, out)
        print("receipt:", out)


if __name__ == "__main__":
    main(sys.argv[1:])
