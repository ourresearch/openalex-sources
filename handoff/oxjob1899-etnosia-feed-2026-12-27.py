"""oxjob #1899 (one support system #2363, problem worker run-44ffcc2905954ddb, off desk 27 Dec 2026), ZD 31240: register
ETNOSIA's own OJS feed on the EXISTING source S4210227441 'ETNOSIA: Jurnal Etnografi Indonesia' (ISSNs 2527-9319 + 2548-9747),
from ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/add_journal_rows_2026-12-27_etnosia.json.
Same code path as `python -m jobs.add_journal apply --json ...` (ONE transaction, dry run by default): the source exists and owns
both ISSNs, so nothing is added to it; then one oai_pmh_endpoint row (https://journal.unhas.ac.id/index.php/index/oai, set
etnosia, is_journal_host, source_id 4210227441), which the next daily openalex-ingest harvest picks up (182 records, 175 live).
apply holds the feed if another row on journal.unhas.ac.id (or carrying ojs.unhas) could harvest the same records (#1418): the
34 sibling Unhas rows there are each one other journal's set, so none does.
Guard first (read-only, own connection): the source exists, is a journal, is still named 'ETNOSIA: Jurnal Etnografi Indonesia',
owns exactly 2527-9319 + 2548-9747, and has NO endpoint yet; any miss exits 2 before apply runs, so a re-run writes nothing.
Policy choice: follows Casey's 21 Dec 2026 rule in #1777 (register the feed, let the nightly location matcher bind its records;
pre-binding dropped). All 161 works on the source carry the DOI the feed prints (161/161 exact), so they bind by DOI.
Revert (endpoint id from the receipt): work/revert_2026-12-27_etnosia.txt (jobs.delete_endpoints; a plain DELETE is refused).
Run on desk:  cp <this file> ~/ox/openalex-sources/handoff/oxjob1899-etnosia-feed-2026-12-27.py && cd ~/ox/openalex-sources &&
  python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1899-etnosia-feed-2026-12-27.py [--execute]
Save the output after RECEIPT as handoff/oxjob1899-etnosia-feed-2026-12-27-receipt.json and as #1899's
work/oxjob1899-etnosia-feed-2026-12-27-receipt.json.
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
    "~/ox/oxjobs/working/source-record-corrections-from-tickets/work/add_journal_rows_2026-12-27_etnosia.json")
SID = 4210227441
NAME = "ETNOSIA: Jurnal Etnografi Indonesia"
ISSNS = {"2527-9319", "2548-9747"}
rows = json.load(open(ROWS, encoding="utf-8"))
assert len(rows) == 1 and rows[0]["source_id"] == str(SID) and rows[0]["pmh_set"] == "etnosia", rows
EXECUTE = "--execute" in sys.argv

from sqlalchemy import text  # noqa: E402
from db import engine  # noqa: E402

with engine.connect() as conn:
    src = conn.execute(text("SELECT id, type, display_name FROM sources WHERE id = :s"), {"s": SID}).fetchone()
    issns = {x[0] for x in conn.execute(text("SELECT issn FROM source_issn WHERE source_id = :s"), {"s": SID})}
    eps = [list(map(str, e)) for e in conn.execute(text("SELECT id, pmh_url, pmh_set FROM oai_pmh_endpoint WHERE source_id = :s"), {"s": SID})]
problems = []
if src is None:
    problems.append(f"source {SID} missing")
else:
    if src.type != "journal":
        problems.append(f"type {src.type!r}, not journal")
    if src.display_name != NAME:
        problems.append(f"display_name drifted: {src.display_name!r}")
if issns != ISSNS:
    problems.append(f"ISSNs drifted: {sorted(issns)}")
if eps:
    problems.append(f"source already has endpoint(s): {eps} (already done, or registered elsewhere: nothing to write)")
if problems:
    print("GUARD REFUSED, nothing written: " + "; ".join(problems))
    sys.exit(2)
print(f"GUARD OK: {SID} {NAME!r} journal, ISSNs {sorted(issns)}, 0 endpoints")
receipt = mod.apply("--json " + ROWS, execute=EXECUTE, rows=rows)
ok = len(receipt["endpoints"]) == 1 and not receipt["held"] and not receipt["refused"] and not receipt["minted"]
print("RESULT", "OK" if ok else "NOT AS EXPECTED (expect endpoints 1, held 0, refused 0, minted 0)")
sys.exit(0 if ok else 3)
