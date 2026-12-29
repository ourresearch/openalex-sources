"""oxjob #1899 (one support system #2363, problem worker run-1aabb9af30944c92, off desk 29 Dec 2026): mint the journal ZD 31471
shows missing, from ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/add_journal_rows_2026-12-29_bionet.json:
  31471  BIONET: Journal of Biocentric Sciences (no ISSN; annual ISBN volumes; DE; publisher text Schibri-Verlag, no publisher entity)
Same code path as `python -m jobs.add_journal apply --json ...` (ONE transaction, dry run by default; no feed), as
oxjob1899-mint-sources-2026-12-25.py. Then, on --execute only, a second transaction sets the minted source's alternate_titles
(incl. the former title 'Biopsychological Basics of Life', Vols 1-3, 2012-2014), guarded on the minted id + name + an empty
alternate_titles + a null publisher_id. publisher_id stays NULL (D12: Schibri-Verlag has no Crossref membership and no ROR).
Policy choice: follows D5 (RULINGS § 3 Coverage, 16 Nov 2026). is_oa: not set (the volumes are sold).
Revert (the receipt gives <sid>): DELETE FROM source_issn WHERE source_id = <sid>; DELETE FROM sources WHERE id = <sid>;
Run on desk:  cp <this file> ~/ox/openalex-sources/handoff/oxjob1899-mint-bionet-2026-12-29.py && cd ~/ox/openalex-sources &&
  python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1899-mint-bionet-2026-12-29.py [--execute]
"""
import importlib.util
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
spec = importlib.util.spec_from_file_location("add_journal", os.path.join(os.path.dirname(HERE), "jobs", "add_journal.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

ROWS = os.environ.get("OXJOB1899_ROWS") or os.path.expanduser(
    "~/ox/oxjobs/working/source-record-corrections-from-tickets/work/add_journal_rows_2026-12-29_bionet.json")
rows = json.load(open(ROWS, encoding="utf-8"))
assert len(rows) == 1 and rows[0]["display_name"] == "BIONET: Journal of Biocentric Sciences", rows
EXECUTE = "--execute" in sys.argv
apply_rows = [{k: v for k, v in r.items() if k != "alt_titles"} for r in rows]
receipt = mod.apply("--json " + ROWS, execute=EXECUTE, rows=apply_rows)
if EXECUTE and receipt["minted"]:
    from sqlalchemy import text
    from db import engine
    extra = {r["display_name"]: r for r in rows}
    follow = []
    with engine.begin() as conn:
        for m in receipt["minted"]:
            r = extra[m["name"]]
            n = conn.execute(text("UPDATE sources SET alternate_titles = CAST(:alt AS JSONB), updated_date = now() "
                                  "WHERE id = :sid AND display_name = :dn AND publisher_id IS NULL "
                                  "AND (alternate_titles IS NULL OR alternate_titles = '[]'::jsonb)"),
                             {"alt": json.dumps(r["alt_titles"], ensure_ascii=False), "sid": m["source_id"],
                              "dn": m["name"]}).rowcount
            assert n == 1, (m, n)
            follow.append({"source_id": m["source_id"], "alternate_titles": r["alt_titles"], "publisher_id": None})
    print("FOLLOW-UP RECEIPT")
    print(json.dumps(follow, ensure_ascii=False))
