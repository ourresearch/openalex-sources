"""oxjob #3711 step 1 (Casey, 18 Dec 2026): the journals NDL's article index finds inside pooled MAG-era sources.

A pooled source is an ISSN-less MAG-era journal whose works belong to several journals that share a generic title
(研究紀要, 紀要, 研究報告 ...). Rule: a pooled source keeps the journal that holds more than half of the works NDL places
on it (it IS that journal), unless that journal already has its own source; every other NDL-placed work moves to its
own journal's source. This script does the registry half; the works move through
openalex.sources.article_page_journal_sources (platform 'ndl', oxjob 3711, replaces_source_id = the pool).

Manifest (one JSON object per line), built and bar-checked in oxjob #3711 (work/step1, BAR.md):
  {"action": "mint", "bib", "pool", "display_name", "alternate_titles", "issns", "publisher", "country_code"}
      a journal OpenAlex lacks, from its NDL record (ruling D5). When NDL's title is shared (by another NDL journal or a
      source), display_name carries the publisher in brackets, as ISSN key titles do: 研究紀要 (静岡県立大学短期大学部);
      the bare title goes into alternate_titles. Same refusals as #2384 (ISSN already on a source; ISSN-less namesake).
  {"action": "tie pool", "bib", "pool"}: the pool's main journal; tied to the pool.
Per run, ONE transaction: mint, drop any tie of a minted journal's NDL record to its pool (wrong: the pool is another
journal), then write the bind CSV (minted id or pool, bib, 'oxjob3711') for
  python -m jobs.ndl_journals --bind-csv data/ndl/oxjob3711-binds-2026-12-18.csv
which ties them and fills ISSN / ISSN-L / publisher / country JP on the pools (fill-only, its own receipt).

  python3 handoff/oxjob3711-pooled-sources-2026-12-18.py <manifest.ndjson> [--execute]
  python3 handoff/oxjob3711-pooled-sources-2026-12-18.py --revert <receipt.json> [--execute]
Dry run by default (rolls back). Receipt: <manifest>.receipt.json (execute) or .dryrun.json.
Revert: the ndl_journals receipt first (python -m jobs.ndl_journals --revert), then this one: deletes the oxjob3711
ties, puts back the dropped pool ties, deletes exactly the minted ids (refusing if they gained endpoint or merge rows).
"""
import csv
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402
from sources_lib import MatchContext, mint_source, normalize_name, recompute_listed_in  # noqa: E402

BINDS = os.path.join(os.path.dirname(HERE), "data", "ndl", "oxjob3711-binds-2026-12-18.csv")


class DryRun(Exception):
    pass


def run(manifest, execute):
    rows = [json.loads(l) for l in open(manifest, encoding="utf-8") if l.strip()]
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": execute, "manifest": os.path.basename(manifest),
               "oxjob": 3711, "minted": [], "refused": [], "dropped_ties": [], "binds": []}
    try:
        with engine.begin() as conn:
            ctx = MatchContext(conn, name_link=True)
            live = {r[0] for r in conn.execute(text("SELECT id FROM sources WHERE id = ANY(:i)"),
                                               {"i": sorted({r["pool"] for r in rows})})}
            for r in rows:
                if r["pool"] not in live:
                    receipt["refused"].append({"bib": r["bib"], "why": "pool gone", "detail": r["pool"]})
                    continue
                if r["action"] == "tie pool":
                    receipt["binds"].append([r["pool"], r["bib"]])
                    continue
                issns = [x.upper() for x in r.get("issns") or []]
                owned = conn.execute(text("SELECT issn, source_id FROM source_issn WHERE issn = ANY(:i)"),
                                     {"i": issns}).fetchall() if issns else []
                if owned:
                    receipt["refused"].append({"bib": r["bib"], "why": "issn_on_source", "detail": [list(map(str, o)) for o in owned]})
                    continue
                twins = [t for t, _ in ctx.name_index.get(normalize_name(r["display_name"]), []) if not ctx.sid_to_issns.get(t)]
                if twins:
                    receipt["refused"].append({"bib": r["bib"], "why": "issnless_namesake", "detail": twins[:5]})
                    continue
                sid = mint_source(conn, ctx, r["display_name"], source_type="journal", issns=issns,
                                  publisher=r.get("publisher"), country_code=r.get("country_code"),
                                  country="Japan" if r.get("country_code") == "JP" else None)
                if r.get("alternate_titles"):
                    conn.execute(text("UPDATE sources SET alternate_titles = CAST(:a AS JSONB) WHERE id = :id"),
                                 {"a": json.dumps(r["alternate_titles"], ensure_ascii=False), "id": sid})
                receipt["minted"].append({"bib": r["bib"], "pool": r["pool"], "source_id": sid})
                receipt["binds"].append([sid, r["bib"]])
                for pool, how in conn.execute(text("DELETE FROM source_ndl_journal WHERE bibid = :b AND source_id = :p "
                                                   "RETURNING source_id, matched_by"), {"b": r["bib"], "p": r["pool"]}).fetchall():
                    receipt["dropped_ties"].append({"bib": r["bib"], "source_id": pool, "matched_by": how})
            changed = recompute_listed_in(conn)
            print(f"minted {len(receipt['minted'])}, refused {len(receipt['refused'])}, pool ties dropped "
                  f"{len(receipt['dropped_ties'])}, binds {len(receipt['binds'])}; listed_in rows changed {changed}")
            if not execute:
                raise DryRun()
        print("COMMITTED")
    except DryRun:
        print("DRY RUN - rolled back (ids above are not reserved)")
    out = manifest + (".receipt.json" if execute else ".dryrun.json")
    json.dump(receipt, open(out, "w"), ensure_ascii=False)
    print("receipt:", out)
    if execute:
        with open(BINDS, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["source_id", "bibid", "matched_by"])
            w.writerows([[s, b, "oxjob3711"] for s, b in receipt["binds"]])
        print("bind csv:", BINDS)


def revert(receipt_path, execute):
    rec = json.load(open(receipt_path))
    ids = [m["source_id"] for m in rec["minted"]]
    try:
        with engine.begin() as conn:
            used = conn.execute(text("SELECT count(*) FROM oai_pmh_endpoint WHERE source_id = ANY(:i)"), {"i": ids}).scalar()
            merged = conn.execute(text("SELECT count(*) FROM source_merge WHERE winner_id = ANY(:i) OR loser_id = ANY(:i)"),
                                  {"i": ids}).scalar()
            if used or merged:
                raise SystemExit(f"refusing: {used} endpoint rows and {merged} merge rows now use these sources")
            n_tie = conn.execute(text("DELETE FROM source_ndl_journal WHERE matched_by = 'oxjob3711'")).rowcount
            for d in rec["dropped_ties"]:
                conn.execute(text("INSERT INTO source_ndl_journal (source_id, bibid, matched_by) VALUES (:s, :b, :m) "
                                  "ON CONFLICT DO NOTHING"), {"s": d["source_id"], "b": d["bib"], "m": d["matched_by"]})
            conn.execute(text("UPDATE sources SET issn_l = NULL WHERE id = ANY(:i)"), {"i": ids})
            n_issn = conn.execute(text("DELETE FROM source_issn WHERE source_id = ANY(:i)"), {"i": ids}).rowcount
            n_src = conn.execute(text("DELETE FROM sources WHERE id = ANY(:i)"), {"i": ids}).rowcount
            changed = recompute_listed_in(conn)
            print(f"deleted {n_tie} oxjob3711 ties, restored {len(rec['dropped_ties'])} pool ties, deleted {n_src} sources, "
                  f"{n_issn} source_issn rows; listed_in rows changed {changed}")
            if not execute:
                raise DryRun()
        print("COMMITTED")
    except DryRun:
        print("DRY RUN - rolled back")


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if a != "--execute"]
    if args[0] == "--revert":
        revert(args[1], "--execute" in sys.argv)
    else:
        run(args[0], "--execute" in sys.argv)
