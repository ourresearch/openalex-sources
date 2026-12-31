"""oxjob #1899 (one support system #2363, problem worker run-d63b6cdf38094fc1, off desk 31 Dec 2026): mint the journal ZD 31867
shows missing, from ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/add_journal_rows_2026-12-31_ukad.json:
  31867  Uluslararası Klinik Araştırmalar Dergisi (ISSN 2148-0281, ISSN-L 2148-0281; TR; Çanakkale Onsekiz Mart Üniversitesi;
         DergiPark slug 'ukad', 2013-2014, ceased)
Same code path as `python -m jobs.add_journal apply --json ...` (ONE transaction, dry run by default; no feed: its articles come
through the DergiPark feed), as oxjob1899-mint-rdp-2026-12-30.py. Then, on --execute only, a second transaction sets the minted
source's publisher_id to Çanakkale Onsekiz Mart University (P4310318335, an existing publisher record that already hosts
S4210229147 and S2738466504) and its alternate_titles ('International Journal of Clinical Research', 'IJCR'), guarded on the
minted id + name + an empty alternate_titles + a null publisher_id, and on P4310318335 already hosting a registry source.
Policy choice: follows D5 (RULINGS § 3 Coverage, 16 Nov 2026). is_oa: not set (not asked).
Revert (the receipt gives <sid>): DELETE FROM source_issn WHERE source_id = <sid>; DELETE FROM sources WHERE id = <sid>;
(after any location curation or dergipark_journal_sources row naming <sid> is taken back first.)
Run on desk:  cp ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/oxjob1899-mint-ukad-2026-12-31.py.txt \
  ~/ox/openalex-sources/handoff/oxjob1899-mint-ukad-2026-12-31.py && cd ~/ox/openalex-sources &&
  python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1899-mint-ukad-2026-12-31.py [--execute]
Save the output after RECEIPT (and FOLLOW-UP RECEIPT) as handoff/oxjob1899-mint-ukad-2026-12-31-receipt.json and in #1899's work/.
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
    "~/ox/oxjobs/working/source-record-corrections-from-tickets/work/add_journal_rows_2026-12-31_ukad.json")
rows = json.load(open(ROWS, encoding="utf-8"))
assert len(rows) == 1 and rows[0]["display_name"] == "Uluslararası Klinik Araştırmalar Dergisi" and rows[0]["issns"] == "2148-0281" and rows[0]["publisher_id"] == 4310318335, rows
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
