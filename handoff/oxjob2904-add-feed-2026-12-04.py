"""oxjob #2904 (support system #2363), desk apply lane: register SDSSP's own OJS feed on Akademicka Platforma Czasopism
on its existing source S7407065712 (ZD 9070), from the manifest the off-desk lane (#2263) wrote 4 Dec 2026 in
~/ox/oxjobs/working/sdssp-s7407065712-register-the-journal-s-zd9070/work/desk_add_journal_rows_2026-12-04.json.
Same code path as `python -m jobs.add_journal apply --json ...` (ONE transaction, dry run by default), run through
run_registry.py (lanes_registry login: rows only). Run AFTER the 15 location_work_ids pre-bindings (desk_steps step 2).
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

ROWS = os.path.expanduser("~/ox/oxjobs/working/sdssp-s7407065712-register-the-journal-s-zd9070/work/desk_add_journal_rows_2026-12-04.json")
mod.apply("--json " + ROWS, execute="--execute" in sys.argv, rows=json.load(open(ROWS)))
