"""oxjob #3210 (one support system #2363, problem worker run-e4d167a5af2c49b8, off-desk lane 10 Dec 2026): mint IJCNAP and
register its OJS feed as the journal's own (journal-host) feed, from the one-row manifest
~/ox/oxjobs/working/international-journal-of-current-natural-science-zd29603/work/desk_add_journal_row_2026-12-10.json.
  29603  mint 'International Journal of Current Natural Science and Advanced Phytochemistry' (e-ISSN 2792-0305, TR,
         publisher as the ISSN Portal and the feed print it) + https://ijcnap.com/index.php/pub/oai set pub
         (oai_dc, 23 records 2021-2025, OJS, single-journal install)
Policy choice: follows D5 (RULINGS § 3 Coverage, 16 Nov) and precedent new_journal_witnessed_is_added_doi_less_and_new_too
(witness: work/witness_ijcnap_2026-12-10.md). Same code path as `python -m jobs.add_journal apply --json ...` (ONE
transaction, dry run by default), run through run_registry.py (lanes_registry login: rows only), exactly as #1226's
oxjob1226-add-journals-2026-12-07.py (NALARAYA, minted 8 Dec 11:49 CT).
on_lists empty: no source_oa_override row (the OA flag is a users-api curation once the source answers on the API).
Before (API 10 Dec 02:20 CT): sources?filter=issn:2792-0305 0; sources?search=Current Natural Science Advanced
Phytochemistry 0; registry mirror openalex.sources.sources has no row with the ISSN or the title; 0 harvested records
from oai:oai.ijcnap.com (openalex.repo.native_id_to_endpoint_id).
Revert (receipt lists the ids): DELETE FROM oai_pmh_endpoint WHERE id = '<eid>'; DELETE FROM source_issn WHERE
source_id = <sid>; DELETE FROM sources WHERE id = <sid>;
Run on desk:  cd ~/ox/openalex-sources && python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py ~/ox/oxjobs/working/international-journal-of-current-natural-science-zd29603/work/oxjob3210-ijcnap-add-journal-2026-12-10.py [--execute]
"""
import importlib.util
import json
import os
import sys

SOURCES = os.path.expanduser("~/ox/openalex-sources")
sys.path.insert(0, SOURCES)
# load jobs/add_journal.py by path: jobs/__init__.py imports sentry_sdk, which run_registry's env doesn't carry
spec = importlib.util.spec_from_file_location("add_journal", os.path.join(SOURCES, "jobs", "add_journal.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

ROWS = os.path.expanduser("~/ox/oxjobs/working/international-journal-of-current-natural-science-zd29603/work/desk_add_journal_row_2026-12-10.json")
mod.apply("--json " + ROWS, execute="--execute" in sys.argv, rows=json.load(open(ROWS, encoding="utf-8")))
