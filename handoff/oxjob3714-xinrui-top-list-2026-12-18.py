"""Register and load the XinRui Journal Ranking's Top journals as a public source list (oxjob #3714, ZD 28239).
Written off desk 2026-12-18 by the one support system's problem worker (run-2cd3952588454b47), from
handoff/oxjob1205-canadian-journals-list-2026-11-24.py (the last list load, run on desk 24 Nov), for a desk lane to
review and run from the openalex-sources checkout.

Why: XinRui Scholar (https://www.xr-scholar.com/), which publishes the XinRui Journal Ranking (22,299 journals, launched
2026-03-24 as the successor of the CAS journal ranking team's work), asked to have its Top Journal designation carried
in listed_in (ZD 28239, 23 Nov). The desk accepted it (Kyle OK, 30 Nov, comment 3; acceptance reply comment 4). The
maintainer confirmed CC0 publication of the Top list, the 2026 edition and yearly updates (comment 5, 1 Dec) and sent
the file on 18 Dec (comment 9: Xinrui_2026_Top_OpenAlex_EN_ZH_checked_v4.csv). One flat list (Top only; the four tiers
may follow later, comment 5), id xinrui-top (desk note, comment 3).
list_version 2026-03-24: the 2026 edition's release day (www.caam.cn/article/3477, xjlas.ac.cn 2026-04-22 notice,
#1205 EXPLORE "launched 2026-03-24").

Data file: data/source_lists/xinrui-top-2026-03-24.csv, made from the attachment by convert_xinrui_top.py
(oxjob #3714 work/): one row per journal (rows sharing an ISSN merged), columns name, issns, active, withdrawn_date,
withdrawal_reason, research_areas.

What it does, in ONE transaction (dry run by default; rolls back unless --execute). Rows only, no DDL, so it runs on
the lanes_registry login:
  1. INSERT the source_list row (ON CONFLICT DO NOTHING).
  2. The same full-replace load as jobs.load_source_list.run(): DELETE + INSERT source_list_member from the CSV,
     list_version = 2026-03-24, loaded_at = now().
  3. recompute_listed_in() once (the single writer of sources.listed_in; it recomputes every list).
  4. Reports, for the job's files: journals whose ISSNs match no registry source, and journals whose ISSNs match two
     or more sources (both in the RECEIPT).
Guards: refuses to commit if any other list's (source, list) pair moves; refuses --execute until EXPECT below holds
the counts the rehearsal printed (csv_rows = journals, member_rows = distinct ISSNs; convert_xinrui_top.py prints the
same two numbers), so the file that runs is the file that was reviewed.

Desk apply lane (#3324 sweep, 19 Dec 2026 ~16:15 CT), after outside reviews (GPT-6.3 Astra blockers): EXPECT now pins the
rehearsed counts AND the data file's SHA-256; the list's own result is checked before commit (2,629 sources, the set
from the membership join, 0 unmatched, 0 on 2+ sources, recompute changed exactly those rows); the source_list INSERT is
create-only (a unique violation aborts); --revert refuses unless exactly the 2026-03-24 row goes and 0 memberships remain;
guards raise RuntimeError, not assert (python -O safe); scope wording follows the maintainer's own definition (ZD 28239 c5).

Run on desk, NOT while the End 2 End is running (03:00 UTC until it publishes; the registry is read live by federation):
    cd ~/ox/openalex-sources
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3714-xinrui-top-list-2026-12-18.py
    (fill EXPECT from its output, then)
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3714-xinrui-top-list-2026-12-18.py --execute
Save the JSON after RECEIPT as handoff/oxjob3714-xinrui-top-list-2026-12-18-receipt.json and commit both files and the
data file.
Revert (one transaction): the same command with --revert --execute (deletes the source_list row; members go by
ON DELETE CASCADE; then recompute_listed_in()). The id then leaves downstream data the same way it arrived: the
Databricks Sources job + Sync Sources to Elasticsearch (sources), the next End 2 End (works Delta), then a works ES
re-send of the works that carried it (listed_in is outside the works content hash). Save those work ids before the
revert. Then remove the id from elastic-api config/source-lists.yaml and openalex-gui src/listedIn.js.
"""
import csv
import hashlib
import json
import os
import re
import sys
from datetime import date, datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text

from db import engine
from sources_lib import normalize_issns, recompute_listed_in

EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
JOB, TICKETS = 3714, [28239]
VERSION = date(2026, 3, 24)
CSV_DIR = os.path.join(os.path.dirname(HERE), "data", "source_lists")

LISTS = [
    ("xinrui-top", "XinRui Journal Ranking, Top journals", "XinRui Scholar", "https://www.xr-scholar.com/",
     "Journals marked Top in at least one research area of the XinRui Journal Ranking (China), 2026 edition, all "
     "fields. A journal is Top if it is in Tier 1 (the top 5 percent within its research area), or if it is in Tier 2, "
     "in the top half of Tier 2 journals by citation impact (FNCSI) and, within those, in the top half by publication "
     "volume."),
]
IDS = [lid for lid, *_ in LISTS]
# Fill from the rehearsal (or convert_xinrui_top.py's summary line) before --execute; None refuses --execute.
EXPECT = {"xinrui-top": {"csv_rows": 2629, "member_rows": 4902, "sources": 2629,
                         "sha256": "0c36cd4557f2fc324eb449f4aff00f311cf18c2e04bd938981121bd2baf5e5a8"}}
# the raw attachment (ZD 28239 comment 9, Xinrui_2026_Top_OpenAlex_EN_ZH_checked_v4.csv, 193,766 bytes), for provenance
RAW_SHA256 = "5cad76f251b59fac51dd59892afd82d04d69d292397698132a94dc48037b3cf4"


def guard(ok, msg):
    if not ok:
        raise RuntimeError(msg)
for lid, name, maint, url, scope in LISTS:
    guard("%" not in name + maint + url + scope, "literal % in list text")  # a literal % broke a release once (045 gotcha); keep it out

ISSN_RE = re.compile(r"^\d{4}-\d{3}[\dX]$")


def read_rows(path):
    """jobs.load_source_list.read_rows, inlined: importing the jobs package loads sentry_sdk, which run_registry's uv
    environment does not install."""
    rows = []
    with open(path, newline="", encoding="utf-8") as f:
        for i, r in enumerate(csv.DictReader(f), start=2):
            issns = [x for x in normalize_issns(re.split(r"[;,\s]+", r.get("issns") or "")) if x]
            bad = [x for x in issns if not ISSN_RE.match(x)]
            if bad:
                print(f"  {os.path.basename(path)} line {i}: skipping malformed ISSN(s) {bad} for {r.get('name')!r}")
                issns = [x for x in issns if ISSN_RE.match(x)]
            if not issns:
                continue
            active = (r.get("active") or "true").strip().lower() in ("true", "1", "yes", "y")
            wd = (r.get("withdrawn_date") or "").strip() or None
            rows.append({"name": (r.get("name") or "").strip() or None, "issns": issns, "active": active,
                         "withdrawn_date": date.fromisoformat(wd) if wd else None,
                         "withdrawal_reason": (r.get("withdrawal_reason") or "").strip() or None,
                         "research_areas": (r.get("research_areas") or "").strip()})
    return rows


receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "revert": REVERT, "job": JOB,
           "tickets": TICKETS, "before": {}, "lists": {}, "after": {}}


def pairs(conn):
    """Every (source id, list id) pair outside the lists this script loads: compared before and after, so a swap
    between two sources that leaves a count unchanged still stops the run."""
    return set(conn.execute(text("SELECT id, x FROM sources, UNNEST(listed_in) x WHERE NOT (x = ANY(:ids))"),
                            {"ids": IDS}).fetchall())


def counts(conn):
    rows = conn.execute(text("SELECT x, COUNT(*) FROM sources, UNNEST(listed_in) x GROUP BY x")).fetchall()
    return {k: v for k, v in rows}


def match_report(conn, rows):
    """Journals (CSV rows) whose ISSNs reach no registry source, or two or more."""
    issns = sorted({x for r in rows if r["active"] for x in r["issns"]})
    hit = conn.execute(text("""SELECT si.issn, s.id, s.display_name FROM source_issn si JOIN sources s
                               ON s.id = si.source_id WHERE si.issn = ANY(:issns)"""), {"issns": issns}).fetchall()
    by_issn = {}
    for issn, sid, dn in hit:
        by_issn.setdefault(issn, []).append((f"S{sid}", dn))
    unmatched, multi, title_diff = [], [], []

    def nt(t):
        return re.sub(r"[^a-z0-9]", "", (t or "").lower().replace("&", "and"))
    for r in rows:
        if not r["active"]:
            continue
        srcs = sorted({s for x in r["issns"] for s in by_issn.get(x, [])})
        if not srcs:
            unmatched.append({"name": r["name"], "issns": r["issns"], "research_areas": r["research_areas"]})
        elif len(srcs) > 1:
            multi.append({"name": r["name"], "issns": r["issns"], "sources": [list(s) for s in srcs]})
        elif nt(srcs[0][1]) != nt(r["name"]):
            title_diff.append({"name": r["name"], "issns": r["issns"], "source": list(srcs[0])})
    return unmatched, multi, title_diff


conn = engine.connect()
trans = conn.begin()
try:
    # Fail fast instead of queueing behind another registry writer's locks (sources.listed_in is rewritten for all lists).
    conn.execute(text("SET LOCAL lock_timeout = '30s'"))
    conn.execute(text("SET LOCAL statement_timeout = '300s'"))  # Gemini review: cap runtime too, not only lock waits
    existing = [r[0] for r in conn.execute(text("SELECT id FROM source_list WHERE id = ANY(:ids)"), {"ids": IDS})]
    before = counts(conn)
    before_pairs = pairs(conn)
    if not REVERT:
        guard(not existing, f"{existing} already registered: this script adds a new list; reload with a new handoff")
        unfilled = [lid for lid in IDS if None in EXPECT[lid].values()]
        guard(not (EXECUTE and unfilled), f"EXPECT not filled for {unfilled}: rehearse first, copy its counts in")
    receipt["before"] = {"registered": existing, "listed_in_counts": before,
                         "sources_with_any_list": conn.execute(text(
                             "SELECT COUNT(*) FROM sources WHERE listed_in IS NOT NULL")).scalar()}
    print("BEFORE", json.dumps(receipt["before"]), flush=True)

    if REVERT:
        cur = conn.execute(text("SELECT id, list_version FROM source_list WHERE id = ANY(:ids) FOR UPDATE"),
                           {"ids": IDS}).fetchall()
        guard(len(cur) == len(IDS) and all(v == VERSION for _, v in cur),
              f"revert refused: expected {IDS} at list_version {VERSION}, found {cur} (a later reload? revert that one)")
        n = conn.execute(text("DELETE FROM source_list WHERE id = ANY(:ids)"), {"ids": IDS}).rowcount
        guard(n == len(IDS), f"revert deleted {n} rows, expected {len(IDS)}")
        receipt["lists"]["deleted_source_list_rows"] = n
    else:
        for lid, name, maint, url, scope in LISTS:
            conn.execute(text("""INSERT INTO source_list (id, display_name, maintainer, url, scope)
                                 VALUES (:id, :dn, :m, :u, :s)"""),  # create-only: a unique violation aborts
                         {"id": lid, "dn": name, "m": maint, "u": url, "s": scope})
            path = os.path.join(CSV_DIR, f"{lid}-{VERSION.isoformat()}.csv")
            digest = hashlib.sha256(open(path, "rb").read()).hexdigest()
            print(f"{lid}: data file sha256 {digest}")
            if EXPECT[lid]["sha256"] is not None:
                guard(digest == EXPECT[lid]["sha256"], f"{lid}: data file is not the reviewed one ({digest})")
            rows = read_rows(path)
            if EXPECT[lid]["csv_rows"] is not None:
                guard(len(rows) == EXPECT[lid]["csv_rows"], f"{lid}: csv_rows {len(rows)}")
            prior = conn.execute(text("SELECT COUNT(*) FROM source_list_member WHERE list_id = :id"),
                                 {"id": lid}).scalar()
            conn.execute(text("DELETE FROM source_list_member WHERE list_id = :id"), {"id": lid})
            members, seen = [], {}
            for r in rows:  # same dedupe as jobs.load_source_list.run(): an ISSN on two rows keeps the active one
                for issn in r["issns"]:
                    prev = seen.get(issn)
                    if prev is not None and (members[prev]["active"] or not r["active"]):
                        continue
                    rec = {"list_id": lid, "issn": issn, "name": r["name"], "active": r["active"],
                           "withdrawn_date": r["withdrawn_date"], "withdrawal_reason": r["withdrawal_reason"]}
                    if prev is not None:
                        members[prev] = rec
                    else:
                        seen[issn] = len(members)
                        members.append(rec)
            if EXPECT[lid]["member_rows"] is not None:
                guard(len(members) == EXPECT[lid]["member_rows"], f"{lid}: member_rows {len(members)}")
            # One statement per list (desk apply lane, 16 Nov): executemany sent one round trip per row.
            conn.execute(text("""INSERT INTO source_list_member
                                   (list_id, issn, name, active, withdrawn_date, withdrawal_reason)
                                 SELECT list_id, issn, name, active, withdrawn_date, withdrawal_reason
                                 FROM json_to_recordset(CAST(:j AS json)) AS x(list_id text, issn text, name text,
                                      active boolean, withdrawn_date date, withdrawal_reason text)"""),
                         {"j": json.dumps(members, default=str)})
            conn.execute(text("UPDATE source_list SET list_version = :v, loaded_at = now() WHERE id = :id"),
                         {"v": VERSION, "id": lid})
            matched = conn.execute(text("""SELECT COUNT(DISTINCT si.source_id) FROM source_list_member m
                                           JOIN source_issn si ON si.issn = m.issn
                                           WHERE m.list_id = :id AND m.active"""), {"id": lid}).scalar()
            unmatched, multi, title_diff = match_report(conn, rows)
            receipt["lists"][lid] = {"csv": os.path.basename(path), "csv_sha256": digest, "raw_sha256": RAW_SHA256,
                                     "csv_rows": len(rows),
                                     "csv_active": sum(r["active"] for r in rows), "members_before": prior,
                                     "member_rows": len(members), "active_issns": sum(m["active"] for m in members),
                                     "registry_sources_matched": matched,
                                     "journals_matching_no_source": len(unmatched),
                                     "journals_matching_2plus_sources": len(multi)}
            print(lid, json.dumps(receipt["lists"][lid]), flush=True)
            print(f"EXPECT to fill: {{'{lid}': {{'csv_rows': {len(rows)}, 'member_rows': {len(members)}}}}}")
            for x in unmatched[:40]:
                print("  no source:", json.dumps(x, ensure_ascii=False))
            for x in multi[:40]:
                print("  2+ sources:", json.dumps(x, ensure_ascii=False))
            print(f"  journals whose one matched source has a different title (normalized): {len(title_diff)}")
            for x in title_diff:
                print("  title differs:", json.dumps(x, ensure_ascii=False))
            receipt["lists"][lid]["title_differs"] = title_diff
            if EXPECT[lid]["sources"] is not None:
                guard(matched == EXPECT[lid]["sources"], f"{lid}: registry_sources_matched {matched}")
                guard(not unmatched and not multi, f"{lid}: {len(unmatched)} unmatched, {len(multi)} on 2+ sources")
            receipt["lists"][lid]["unmatched"] = unmatched
            receipt["lists"][lid]["multi_source"] = multi

    changed = recompute_listed_in(conn)
    after = counts(conn)
    receipt["after"] = {"listed_in_rows_changed_all_lists": changed,
                        "new_list_counts": {k: after.get(k, 0) for k in IDS},
                        "other_lists_moved": {k: [before.get(k, 0), after.get(k, 0)]
                                              for k in sorted(set(before) | set(after))
                                              if k not in IDS and before.get(k, 0) != after.get(k, 0)}}
    if not REVERT:
        for lid in IDS:
            carrying = {r[0] for r in conn.execute(text(
                "SELECT id FROM sources WHERE :id = ANY(listed_in)"), {"id": lid})}
            joined = {r[0] for r in conn.execute(text("""SELECT DISTINCT si.source_id FROM source_list_member m
                         JOIN source_issn si ON si.issn = m.issn WHERE m.list_id = :id AND m.active"""), {"id": lid})}
            guard(carrying == joined, f"{lid}: listed_in set != membership join set "
                                      f"({len(carrying - joined)} extra, {len(joined - carrying)} missing)")
            if EXPECT[lid]["sources"] is not None:
                guard(len(carrying) == EXPECT[lid]["sources"], f"{lid}: {len(carrying)} sources carry it after recompute")
        guard(changed == sum(EXPECT[l]["sources"] or 0 for l in IDS) or None in [EXPECT[l]["sources"] for l in IDS],
              f"recompute changed {changed} rows, expected exactly the new list's sources")
    else:
        left = {k: after.get(k, 0) for k in IDS}
        guard(not any(left.values()), f"revert: memberships remain {left}")
    moved_pairs = before_pairs ^ pairs(conn)
    receipt["after"]["other_list_pairs_moved"] = len(moved_pairs)
    print("AFTER", json.dumps(receipt["after"]), flush=True)
    # Guard: loading this list must not move any other list. If it does, the registry drifted since its last
    # recompute; stop and look before committing. On --revert the drift only warns (Gemini review): an emergency
    # revert must not be blocked by another list's due recompute; the receipt records what moved.
    if REVERT:
        if moved_pairs or receipt["after"]["other_lists_moved"]:
            print(f"WARNING: other lists moved on revert: {receipt['after']['other_lists_moved']}")
    else:
        guard(not moved_pairs, f"{len(moved_pairs)} (source, list) pairs of other lists moved, e.g. {sorted(moved_pairs)[:5]}")
        guard(not receipt["after"]["other_lists_moved"], "other lists moved; investigate before --execute")
    if EXECUTE:
        trans.commit()
        print("committed")
    else:
        trans.rollback()
        print("DRY RUN: rolled back")
    print("RECEIPT", json.dumps(receipt, default=str, ensure_ascii=False))
except Exception:
    trans.rollback()
    raise
finally:
    conn.close()
