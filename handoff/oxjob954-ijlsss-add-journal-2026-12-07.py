"""oxjob #954 (one support system #2363, problem worker run-be2ba79aa3e54c4a, off-desk lane 7 Dec 2026): mint IJLSSS
(ZD 28442) + its own OAI-PMH feed, from the manifest in ~/ox/oxjobs/working/resolve-repo-add-request-backlog/work/
desk_add_journal_rows_2026-12-07.json. Policy choice: follows D5 (RULINGS § 3 Coverage, 16 Nov) and precedent
new_journal_witnessed_is_added_doi_less_and_new_too; witness work/witness_ijlsss_2026-12-07.md.
  28442  mint International Journal of Legal Studies and Social Sciences (ISSN 2584-1513, IJLSSS, IN)
         + https://ijlsss.com/?ijlsss_oai=1 (oai_dc, no set, 718 records; base URL has a query string)
Same code path as `python -m jobs.add_journal apply --json ...` (ONE transaction, dry run by default), run through
run_registry.py (lanes_registry login: rows only), as handoff/oxjob954-add-journal-2026-11-17.py and
oxjob2135-add-journal-2026-11-20.py. on_lists empty: no source_oa_override row (the OA flag is a users-api curation
once the source answers on the API, #1224 / 16 Nov rule).
Before: no OpenAlex source by ISSN 2584-1513, title or "IJLSSS" (API 7 Dec 09:05 CT); 0 repo_works on ijlsss.com.
Revert (receipt lists the ids): DELETE FROM oai_pmh_endpoint WHERE id = '<eid>'; DELETE FROM source_issn WHERE
source_id = <sid>; DELETE FROM sources WHERE id = <sid>;
Run on desk:  cd ~/ox/openalex-sources && python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob954-ijlsss-add-journal-2026-12-07.py [--execute]
"""
import importlib.util
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
# load jobs/add_journal.py by path: jobs/__init__.py imports sentry_sdk, which run_registry's env doesn't carry
spec = importlib.util.spec_from_file_location("add_journal", os.path.join(os.path.dirname(HERE), "jobs", "add_journal.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

ROWS = os.path.expanduser("~/ox/oxjobs/working/resolve-repo-add-request-backlog/work/desk_add_journal_rows_2026-12-07.json")
mod.apply("--json " + ROWS, execute="--execute" in sys.argv, rows=json.load(open(ROWS)))
