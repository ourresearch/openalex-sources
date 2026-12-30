"""Register and load the Open Access Journal Index (OAJ) as a public source list (oxjob #4229, ZD 31324).
Written off desk 2026-12-30 by the one support system's problem worker (run-b170dc76d39e4d85), from
handoff/oxjob3714-xinrui-top-list-2026-12-18.py (XinRui Top, run on desk 19 Dec 2026 after GPT and Gemini reviews),
for a desk lane to review and run from the openalex-sources checkout.

Why: the Open Access Journal Index (OAJ, https://oaj.com.cn/), developed by the National Science Library, Chinese
Academy of Sciences, and CEPIEC, offered its list of fully OA journals for listed_in (ZD 31324, 28 Dec). Its owners
agreed in writing to release OAJ membership in OpenAlex under CC0 (ZD 31324, 29 Dec 01:21 UTC: "We agree to release
the OAJ membership data under CC0.") and sent OAJdata_Openalex.xlsx, edition date 20261217 (29 Dec 03:47 and 03:57 UTC,
the same file twice). Decision: card C7a71a06758 (oxjob #3654) answered that a CC0 yes plus a file means a load of
#3714's shape. OAJ updates quarterly (https://oaj.com.cn/qa): a later edition is a new handoff of the same shape.
One flat list (the file has no levels or categories), id oaj. list_version 2026-12-17 (the edition date in the file's
covering message).

Data file: data/source_lists/oaj-2026-12-17.csv, made from the attachment by convert_oaj.py (oxjob #4229 work/):
898 journals (one row each; no two rows share an ISSN), 1,186 distinct ISSNs. Left out of the members: 127 repeats where
a row's ISSN and E-ISSN are the same, and two ISSNs that fail the check digit (0577-7403, the E-ISSN cell of
解放军医学杂志, which loads by 0577-7402; 2678-7295, the ISSN cell of ES FOOD & AGROFORESTRY, which loads by 2687-7309).

Expected from the Databricks copy of the registry (openalex.sources.sources, read 30 Dec 04:05 CT): 897 sources,
4 journals matching no source (应用力学学报 1000-4939, 空天技术 2097-0714, 中国机分析化学 2095-1035, 生物技术通报
1002-5464), 8 journals matching 2 sources. Five of the 8 are print ISSNs swapped between OAJ's own rows (iMeta and
Maternal and Child Nutrition; GCB Bioenergy, Health Expectations and SusMat): every source they reach is itself on the
list. The other three each reach one more source the file does not name: IJMST's 2212-6066 is on S27264443 Mining
Science and Technology (China), 西安交通大学学报（医学版）'s 0258-0659 on S4306557988 西安医科大学学报 (both predecessor titles),
and Space Weather's 1539-4964 on S4210217725 Space Weather Quarterly. Loaded as the file gives them, as every list
load has been (members are the maintainer's ISSNs; recompute_listed_in tags every source that holds one).

What it does, in ONE transaction (dry run by default; rolls back unless --execute). Rows only, no DDL, so it runs on
the lanes_registry login:
  1. INSERT the source_list row (create-only: a unique violation aborts).
  2. The same full-replace load as jobs.load_source_list.run(): DELETE + INSERT source_list_member from the CSV,
     list_version = 2026-12-17, loaded_at = now().
  3. recompute_listed_in() once (the single writer of sources.listed_in; it recomputes every list).
  4. Reports, for the job's files: journals whose ISSNs match no registry source, and journals whose ISSNs match two
     or more sources (both in the RECEIPT).
Guards: refuses to commit if any other list's (source, list) pair moves; EXPECT pins the data file's SHA-256, its
counts (csv_rows = journals, member_rows = distinct ISSNs; convert_oaj.py prints the same two numbers) and the result
predicted from Databricks (sources, unmatched, multi). If the rehearsal prints other numbers (the registry moved since
30 Dec), it stops: read the printed lists, and if they are right, copy the new numbers into EXPECT and rehearse again.

Desk apply lane, 30 Dec 2026, after outside reviews (GPT-6.3 Astra: ship; Gemini 4 Neon: fix the title check first): the
title comparison keeps Chinese characters (it had read any two Chinese-only titles as equal), and the edition date left
the public scope text (list_version carries it). The 54 journals without a Latin letter in their title were compared
with their sources by hand: 50 on the right journal, 4 without a source.

Run on desk, NOT while the End 2 End is running (03:00 UTC until it publishes; the registry is read live by federation):
    cp <oxjob 4229 run archive>/work/oaj-2026-12-17.csv data/source_lists/oaj-2026-12-17.csv
    cd ~/ox/openalex-sources
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob4229-oaj-list-2026-12-30.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob4229-oaj-list-2026-12-30.py --execute
Save the JSON after RECEIPT as handoff/oxjob4229-oaj-list-2026-12-30-receipt.json and commit both files and the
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
import unicodedata
from datetime import date, datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text

from db import engine
from sources_lib import normalize_issns, recompute_listed_in

EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
JOB, TICKETS = 4229, [31324]
VERSION = date(2026, 12, 17)
CSV_DIR = os.path.join(os.path.dirname(HERE), "data", "source_lists")

LISTS = [
    ("oaj", "Open Access Journal Index (OAJ)",
     "Open Access Journal Index (OAJ), National Science Library, Chinese Academy of Sciences, and CEPIEC",
     "https://oaj.com.cn/",
     "Fully open access journals selected for the Open Access Journal Index (OAJ), all "
     "fields. OAJ selects high-quality open access journals worldwide under its own published criteria, and recognizes "
     "both journal positioning (such as frontier science and sound science journals) and societal impact (such as "
     "academic, policy and economic impact)."),
]
IDS = [lid for lid, *_ in LISTS]
# Pinned off desk 30 Dec 2026 from convert_oaj.py (csv_rows, member_rows, sha256) and the Databricks copy of the
# registry (sources, unmatched, multi). A None refuses --execute; a rehearsal that prints other numbers stops.
EXPECT = {"oaj": {"csv_rows": 898, "member_rows": 1186, "sources": 897, "unmatched": 4, "multi": 8,
                  "sha256": "6a9f55e9145363e4ea266796815f50a8f923814cc88cf9b2c9be1b5337a3660c"}}
# the raw attachment (ZD 31324 comments of 29 Dec 03:47 and 03:57 UTC, OAJdata_Openalex.xlsx, 48,279 bytes), for provenance
RAW_SHA256 = "7e297cadf88cb4115475b5f65c12cea5026bd2ed5c45f5d6e545ec8be7f48863"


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
        return re.sub(r"[\W_]+", "", unicodedata.normalize("NFKC", t or "").casefold().replace("&", "and"))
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
            if EXPECT[lid]["unmatched"] is not None:
                guard(len(unmatched) == EXPECT[lid]["unmatched"] and len(multi) == EXPECT[lid]["multi"],
                      f"{lid}: {len(unmatched)} unmatched, {len(multi)} on 2+ sources; EXPECT says "
                      f"{EXPECT[lid]['unmatched']} and {EXPECT[lid]['multi']}")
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
