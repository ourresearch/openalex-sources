"""oxjob #2807 (support system #2363), desk apply lane: register JARH's own OJS feed on its existing source S7407059680
(ZD 25909), from the manifest the off-desk lane (#2263) wrote 2 Dec 2026 in
~/ox/oxjobs/working/register-jarh-s-own-ojs-oai-zd25909/work/desk_add_journal_rows_2026-12-02.json.
Same code path as `python -m jobs.add_journal apply --json ...` (ONE transaction, dry run by default), run through
run_registry.py (lanes_registry login: rows only). Run AFTER the 138 location_work_ids pre-bindings (desk_steps step 2).
Revert (receipt lists the id): DELETE FROM oai_pmh_endpoint WHERE id = '<eid>'.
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

ROWS = os.path.expanduser("~/ox/oxjobs/working/register-jarh-s-own-ojs-oai-zd25909/work/desk_add_journal_rows_2026-12-02.json")
mod.apply("--json " + ROWS, execute="--execute" in sys.argv, rows=json.load(open(ROWS)))
