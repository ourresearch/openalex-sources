"""oxjob #1899 (one support system #2363, problem worker run-39d6f64453c24adf, off desk 30 Dec 2026): mint the journal ZD 31675
shows missing, from ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/add_journal_rows_2026-12-30_rdp.json:
  31675  Revista de Derecho Privado (Madrid; ISSN 0034-7922 print, 2695-7264 online, ISSN-L 0034-7922; ES; Editorial Reus)
Same code path as `python -m jobs.add_journal apply --json ...` (ONE transaction, dry run by default; no feed), as
oxjob1899-mint-bionet-2026-12-29.py. Then, on --execute only, a second transaction sets the minted source's publisher_id to
Editorial Reus (P4310321190, an existing publisher record that already hosts S4306527417) and its alternate_titles, guarded on the
minted id + name + an empty alternate_titles + a null publisher_id, and on P4310321190 already hosting a registry source.
Policy choice: follows D5 (RULINGS § 3 Coverage, 16 Nov 2026). is_oa: not set (subscription journal).
Revert (the receipt gives <sid>): DELETE FROM source_issn WHERE source_id = <sid>; DELETE FROM sources WHERE id = <sid>;
Run on desk:  cp ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/oxjob1899-mint-rdp-2026-12-30.py.txt \
  ~/ox/openalex-sources/handoff/oxjob1899-mint-rdp-2026-12-30.py && cd ~/ox/openalex-sources &&
  python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1899-mint-rdp-2026-12-30.py [--execute]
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
    "~/ox/oxjobs/working/source-record-corrections-from-tickets/work/add_journal_rows_2026-12-30_rdp.json")
rows = json.load(open(ROWS, encoding="utf-8"))
assert len(rows) == 1 and rows[0]["display_name"] == "Revista de Derecho Privado" and rows[0]["issns"] == "0034-7922;2695-7264", rows
EXECUTE = "--execute" in sys.argv
apply_rows = [{k: v for k, v in r.items() if k not in ("alt_titles", "publisher_id")} for r in rows]
receipt = mod.apply("--json " + ROWS, execute=EXECUTE, rows=apply_rows)
if EXECUTE and receipt["minted"]:
    from sqlalchemy import text
    from db import engine
    extra = {r["display_name"]: r for r in rows}
    follow = []
    with engine.begin() as conn:
        for m in receipt["minted"]:
            r = extra[m["name"]]
            used = conn.execute(text("SELECT COUNT(*) FROM sources WHERE publisher_id = :p"), {"p": r["publisher_id"]}).scalar()
            assert used > 0, f"P{r['publisher_id']} hosts no registry source: wrong id?"
            n = conn.execute(text("UPDATE sources SET publisher_id = :p, alternate_titles = CAST(:alt AS JSONB), updated_date = now() "
                                  "WHERE id = :sid AND display_name = :dn AND publisher_id IS NULL "
                                  "AND (alternate_titles IS NULL OR alternate_titles = '[]'::jsonb)"),
                             {"p": r["publisher_id"], "alt": json.dumps(r["alt_titles"], ensure_ascii=False), "sid": m["source_id"],
                              "dn": m["name"]}).rowcount
            assert n == 1, (m, n)
            follow.append({"source_id": m["source_id"], "alternate_titles": r["alt_titles"], "publisher_id": r["publisher_id"]})
    print("FOLLOW-UP RECEIPT")
    print(json.dumps(follow, ensure_ascii=False))
