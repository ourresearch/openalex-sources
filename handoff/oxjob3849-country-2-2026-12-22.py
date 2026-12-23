"""Journals and meeting series with no country whose works come from one country's own article platform (cqvip, CNKI,
CiNii, J-STAGE, DBpia, yadda, CyberLeninka, ...) take that country (oxjob #3849, data-bugs charter, 22 Dec 2026).

Why: MAG-era sources were created without a country, so primary_location.source.country_code filters lose them:
language:zh journal articles 10,914,549, with country_code:CN 2,114,387. A source's country is its home country, typically its
publisher's (docs). Rule, holds, controls and the per-country bars: #3849 README ("Rule and bar") BEFORE running.
CSV columns: id, code, group, basis (reader | freed), works, name. APPROVED_ROWS lists only what passed.

FILL ONLY, in ONE transaction (dry run by default, rolled back): pre-image of every CSV row, then one
  UPDATE sources SET country_code = code, country = COALESCE(country, ISO name), updated_date = now()
  WHERE id = :id AND country_code IS NULL AND display_name = name
A row is skipped (listed in the receipt) when it is gone, was renamed, or got a country since. Aborts if more than 5% skip.
Works don't embed a source's country (the API joins it): 0 works re-stamped.

Run on desk from the openalex-sources checkout:
    run-registry handoff/oxjob3849-country-2-2026-12-22.py            # dry run
    run-registry handoff/oxjob3849-country-2-2026-12-22.py --execute
Receipt: handoff/oxjob3849-country-2-2026-12-22-receipt.json
Revert: ... --revert [--execute]: country_code back to NULL (and country, where this run filled it), only on rows that still
hold the code this run wrote.
"""
import csv
import hashlib
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402
from sources_lib import ISO_CODE_TO_NAME  # noqa: E402

if not __debug__:
    sys.exit("refusing to run under python -O: the guards below are asserts")
EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
JOB = 3849
APPROVED = ("Jason's standing authority for data-bugs (charter plans/data-bugs.md rule 3: reversible, bar passed on a fresh "
            "sample, under the cap)")
BASE = os.path.join(HERE, "oxjob3849-country-2-2026-12-22")
CSV_PATH = BASE + ".csv"
RECEIPT_PATH = BASE + "-receipt.json"
PREIMAGE_PATH = BASE + "-preimage.json"
REVERT_RECEIPT_PATH = BASE + "-revert-receipt.json"
APPROVED_ROWS = {("CN", "freed"): 15, ("CyberLeninka", "reader"): 550, ("KR", "reader"): 1515}
# (group, basis) -> rows: only these passed the bar. see README, second write
CODE_OF = {"CN": "CN", "JP": "JP", "KR": "KR", "CyberLeninka": "RU"}
# On the hold list because their publisher on record was a foreign namesake; #3851 removed it on 22 Dec, and the journal's page and China's
# National Library print the same mainland serial number.
HOLD_CLEARED = {2764375101, 2764510291, 2764591071, 2764599426, 2764978371}
# the foreign namesake publisher #3851 took off each freed journal: if one is back, stop
FREED_OLD_PUBLISHER = {140643119: 4310320595, 2764375101: 4320800547, 2764469928: 4327988817, 2764492700: 4310320990, 2764510291: 4310315882, 2764527519: 4324147902, 2764534996: 4323867245, 2764591071: 4310317839, 2764595429: 4310320259, 2764599426: 4310316364, 2764805055: 4320800628, 2764876134: 4310316229, 2764934493: 4310319869, 2764978371: 4310319389, 2765023810: 4366736682}
CSV_SHA256 = "e85d25fe254c16854d595b8a1c6171b2f4fa81ca04225756efbae85c84d5cdd4"
HOLDS_CSV = os.path.join(os.path.dirname(HERE), "data", "host_country_holds.csv")
MAX_SKIP_SHARE = 0.05

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "mode": "revert" if REVERT else "apply",
           "job": JOB, "approved_by": APPROVED, "counts": {}, "skipped": [], "filled": [], "actions": []}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def write_json_atomic(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False, indent=1, default=str)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def load_plan():
    with open(CSV_PATH, "rb") as fh:
        assert hashlib.sha256(fh.read()).hexdigest() == CSV_SHA256, "the CSV is not the reviewed one"
    with open(CSV_PATH, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    by = Counter((r["group"], r["basis"]) for r in rows)
    assert APPROVED_ROWS and dict(by) == APPROVED_ROWS, f"rows per group and basis: {dict(by)}"
    assert all(r["code"] == CODE_OF[r["group"]] for r in rows), "a code doesn't match its group"
    with open(HOLDS_CSV, newline="", encoding="utf-8") as fh:
        held = {int(r["source_id"]) for r in csv.DictReader(fh)}
    plan = [(int(r["id"]), r["code"], r["name"]) for r in rows]
    assert len({p[0] for p in plan}) == len(plan), "duplicate ids in the CSV"
    assert held & {p[0] for p in plan} == HOLD_CLEARED, "a held source is in the CSV"
    assert all(p[1] in ISO_CODE_TO_NAME for p in plan), "not an ISO 3166-1 code"
    receipt["rows_by_basis"], receipt["csv_sha256"] = {" ".join(k): v for k, v in by.items()}, CSV_SHA256
    return plan


def apply(conn):
    plan = load_plan()
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    cur = {r.id: r for r in conn.execute(text(
        "SELECT id, display_name, country_code, country, updated_date FROM sources WHERE id = ANY(:i) ORDER BY id FOR UPDATE"),
        {"i": [p[0] for p in plan]})}
    if EXECUTE:
        write_json_atomic(PREIMAGE_PATH, [dict(r._mapping) for r in cur.values()])
    pubs = dict(conn.execute(text("SELECT id, publisher_id FROM sources WHERE id = ANY(:i)"), {"i": list(FREED_OLD_PUBLISHER)}).fetchall())
    assert set(pubs) == set(FREED_OLD_PUBLISHER) and not [i for i, p in pubs.items() if p == FREED_OLD_PUBLISHER[i]], "a foreign publisher is back"
    todo = []
    for sid, code, name in plan:
        row = cur.get(sid)
        why = ("gone (merged or deleted)" if row is None else
               f"has a country now: {row.country_code}" if row.country_code is not None else
               f"country text is another country: {row.country!r}" if row.country and row.country != ISO_CODE_TO_NAME[code] else
               f"renamed since: {row.display_name!r}" if row.display_name != name else None)
        if why:
            receipt["skipped"].append({"id": sid, "code": code, "why": why})
        else:
            todo.append((sid, code, not row.country, row.country))
    log(f"plan {len(plan)}, to write {len(todo)}, skipped {len(receipt['skipped'])}")
    assert len(receipt["skipped"]) <= MAX_SKIP_SHARE * len(plan), "more than 5% skipped: the registry moved, look first"
    total0 = conn.execute(text("SELECT count(*) FROM sources WHERE country_code IS NOT NULL")).scalar()
    got = conn.execute(text(
        "UPDATE sources s SET country_code = v.code, country = COALESCE(NULLIF(s.country, ''), v.cname), updated_date = now() "
        "FROM unnest(CAST(:ids AS bigint[]), CAST(:codes AS text[]), CAST(:cnames AS text[])) AS v(id, code, cname) "
        "WHERE s.id = v.id AND s.country_code IS NULL RETURNING s.id, s.country_code, s.country, s.updated_date"),
        {"ids": [t[0] for t in todo], "codes": [t[1] for t in todo],
         "cnames": [ISO_CODE_TO_NAME[t[1]] for t in todo]}).fetchall()
    assert {r.id: r.country_code for r in got} == {t[0]: t[1] for t in todo}, "guard: the UPDATE hit other rows than planned"
    total1 = conn.execute(text("SELECT count(*) FROM sources WHERE country_code IS NOT NULL")).scalar()
    if total1 - total0 != len(todo):  # another writer can move this count meanwhile; the RETURNING guard above is the real one
        log(f"note: sources with a country rose by {total1 - total0}, rows written {len(todo)}")
    post = {r.id: r for r in got}
    assert all(post[t[0]].country == ISO_CODE_TO_NAME[t[1]] for t in todo), "guard: country text and code disagree"
    receipt["filled"] = [{"id": s, "code": c, "country_filled": n, "country_before": b, "country_written": post[s].country, "updated": post[s].updated_date}
                         for s, c, n, b in todo]
    receipt["counts"] = {"planned": len(plan), "written": len(todo), "skipped": len(receipt["skipped"]),
                         "with_country_before": total0, "with_country_after": total1,
                         "by_code": dict(Counter(t[1] for t in todo))}
    log(f"filled {len(todo)}: {receipt['counts']['by_code']}")


def revert(conn):
    with open(RECEIPT_PATH, encoding="utf-8") as fh:
        r = json.load(fh)
    assert r.get("mode") == "apply" and r.get("execute"), "receipt is not an executed apply"
    assert "COMMITTED" in r["actions"], "receipt says PREPARED only: check by hand whether the write landed before reverting"
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    f = r["filled"]
    conn.execute(text("SELECT id FROM sources WHERE id = ANY(:i) ORDER BY id FOR UPDATE"), {"i": [x["id"] for x in f]}).fetchall()
    got = {x.id for x in conn.execute(text(
        "UPDATE sources s SET country_code = NULL, country = CASE WHEN v.named THEN v.was ELSE s.country END, updated_date = now() "
        "FROM unnest(CAST(:ids AS bigint[]), CAST(:codes AS text[]), CAST(:named AS boolean[]), CAST(:was AS text[]), "
        "CAST(:cnames AS text[])) AS v(id, code, named, was, cname) "
        "WHERE s.id = v.id AND s.country_code = v.code AND s.country = v.cname RETURNING s.id"),
        {"ids": [x["id"] for x in f], "codes": [x["code"] for x in f], "named": [x["country_filled"] for x in f],
         "was": [x["country_before"] for x in f], "cnames": [x["country_written"] for x in f]})}
    receipt["skipped"] = [{"id": x["id"], "why": "no longer holds the country this run wrote"} for x in f if x["id"] not in got]
    receipt["counts"] = {"reverted": len(got), "left": len(f) - len(got)}
    log(f"reverted {len(got)} of {len(f)}")


def main():
    path = REVERT_RECEIPT_PATH if REVERT else RECEIPT_PATH
    assert not os.path.exists(path), "an executed receipt exists already: refusing to run twice"
    try:
        with engine.begin() as conn:
            revert(conn) if REVERT else apply(conn)
            if not EXECUTE:
                raise DryRun()
            write_json_atomic(path, dict(receipt, actions=receipt["actions"] + ["PREPARED (commit next)"]))
        receipt["actions"].append("COMMITTED")
        write_json_atomic(path, receipt)
        print("COMMITTED; receipt:", path, flush=True)
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT " + json.dumps({k: (v if k != "skipped" else v[:40]) for k, v in receipt.items() if k != "filled"},
                                  ensure_ascii=False, default=str)[:6000])


if __name__ == "__main__":
    main()
