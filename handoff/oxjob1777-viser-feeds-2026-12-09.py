"""oxjob #1777 (support system #2363, ZD 29498), desk apply lane: register the OJS feeds of three Viser journals on their
existing sources (RAMS S4210184443, MES S4210170225, JSA S5407045061), set-scoped on the Viser install, from the manifest
the off-desk lane wrote 8 Dec 2026 in ~/ox/oxjobs/working/ojs-crossref-covered-tail-feeds/work/desk_add_journal_rows_2026-12-08.json.
Same code path as `python -m jobs.add_journal apply --json ...` (ONE transaction, dry run by default), run through
run_registry.py (lanes_registry login: rows only). Run AFTER the 34 unregistered_dois rows (desk_steps step 1).
Executed 05:24 CT 9 Dec 2026 via lanes_registry: endpoints n5tt0h866ldali5acb1a (rams), baemlx5s49jzmy3ip9wl (mes), 2qy7cl48w65c5usywdt3 (jsa).
Revert: DELETE FROM oai_pmh_endpoint WHERE id IN ('n5tt0h866ldali5acb1a', 'baemlx5s49jzmy3ip9wl', '2qy7cl48w65c5usywdt3').
"""
import importlib.util
import json
import os
import sys

P = os.path.expanduser("~/ox/openalex-sources/jobs/add_journal.py")
spec = importlib.util.spec_from_file_location("add_journal", P)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

ROWS = json.load(open(os.path.expanduser(
    "~/ox/oxjobs/working/ojs-crossref-covered-tail-feeds/work/desk_add_journal_rows_2026-12-08.json")))
mod.apply("--json oxjob1777-viser", execute="--execute" in sys.argv, rows=ROWS)
