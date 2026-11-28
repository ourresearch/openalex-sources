"""Retype 45 conference proceedings series and meeting-abstract records from journal to conference (oxjob #2702, 28 Nov 2026;
wave 2 of #2494, same rule and same script shape as handoff/oxjob2494-conference-retype-2026-11-20.py).

Why: these sources are typed `journal` although at least 90% of their visible works are conference papers or meeting
abstracts by OpenAlex's own work type: CEUR Workshop Proceedings (S4210204615, ceur-ws.org, "a publication service for
workshop and conference proceedings"), IATED's INTED and ICERI proceedings (S4220650861, S4220651900) and ICERI 2011,
Medical Imaging with Deep Learning and Learning for Dynamics and Control (PMLR volumes), CURAC, PRIME 2005, and 37 MAG
single-meeting records (European Congress of Endocrinology, ESPE, Society for Endocrinology BES / British Endocrine
Societies, AAPA annual meetings). They crossed #2494's line after 21 Nov, when other jobs typed more of their works as
conference papers / abstracts. help.openalex.org (Source types) defines `conference` as "Proceedings and abstracts from
academic conferences, like IEEE and IOP Conference Series".

Input: handoff/oxjob2702-conference-retype-2026-11-28.json (ids, names, visible works on night 2026-11-28). Built by
oxjob #2702 (work/q_list.sql = #2494's rule): journal-typed sources with >= 100 visible works, >= 90% conference papers or
abstracts, minus 34 exclusions (#2494's 27 plus 6 journal supplements / journals and ICOPEC S7407122595, which #875 set
to journal on 17 Nov for ZD 26794); every source read by hand with two sample works each (work/sample_titles_cand52.json).
Walden 26c57f6c (21 Nov) already reads conference series as journals in the OA / venue-copy rules.

What it does, in ONE transaction (dry run by default; rolls back unless --execute). Rows only, no DDL:
  UPDATE sources SET type = 'conference', updated_date = now() WHERE id = ANY(list) AND type = 'journal'.
A row whose type is no longer journal is skipped and listed. Expect 45 changed (tolerance 2).

Run from the openalex-sources checkout, NOT while the End 2 End is running (03:00 UTC until it publishes).
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob2702-conference-retype-2026-11-28.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob2702-conference-retype-2026-11-28.py --execute
Save the JSON after RECEIPT as handoff/oxjob2702-conference-retype-2026-11-28-receipt.json and commit both files.
Revert: run_registry.py handoff/oxjob2702-conference-retype-2026-11-28.py --revert handoff/oxjob2702-conference-retype-2026-11-28-receipt.json [--execute]
(puts type 'journal' back on every row this run changed that is still 'conference'); the next night re-stamps the works.
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text

from db import engine

EXECUTE = "--execute" in sys.argv
REVERT = sys.argv[sys.argv.index("--revert") + 1] if "--revert" in sys.argv else None
LIST_FILE = os.path.join(HERE, "oxjob2702-conference-retype-2026-11-28.json")
EXPECT, TOL = 45, 2


class DryRun(Exception):
    pass


def main():
    ids = [s["id"] for s in json.load(open(LIST_FILE, encoding="utf-8"))["sources"]]
    receipt = {"oxjob": 2702, "run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
               "revert_of": REVERT, "changed": [], "skipped": {}}
    try:
        with engine.begin() as conn:
            if REVERT:
                prior = json.load(open(REVERT, encoding="utf-8"))
                back = prior["changed"]
                rows = conn.execute(text("UPDATE sources SET type = 'journal', updated_date = now() "
                                         "WHERE id = ANY(:ids) AND type = 'conference' RETURNING id"),
                                    {"ids": back}).fetchall()
                receipt["changed"] = sorted(r.id for r in rows)
                for i in set(back) - set(receipt["changed"]):
                    receipt["skipped"][str(i)] = "no longer conference: edited since"
            else:
                before = {r.id: r.type for r in conn.execute(
                    text("SELECT id, type FROM sources WHERE id = ANY(:ids)"), {"ids": ids})}
                for i in ids:
                    if i not in before:
                        receipt["skipped"][str(i)] = "missing (merged or deleted since 28 Nov)"
                    elif before[i] != "journal":
                        receipt["skipped"][str(i)] = f"type is {before[i]!r}, not journal"
                rows = conn.execute(text("UPDATE sources SET type = 'conference', updated_date = now() "
                                         "WHERE id = ANY(:ids) AND type = 'journal' RETURNING id"),
                                    {"ids": ids}).fetchall()
                receipt["changed"] = sorted(r.id for r in rows)
                n = len(receipt["changed"])
                if abs(n - EXPECT) > TOL:
                    raise RuntimeError(f"changed {n}, expected {EXPECT} +/- {TOL}: rolled back")
            after = dict(conn.execute(text("SELECT type, count(*) FROM sources WHERE id = ANY(:ids) GROUP BY type"),
                                      {"ids": ids}).fetchall())
            print(f"changed {len(receipt['changed'])}, skipped {len(receipt['skipped'])}; list now by type: {after}",
                  flush=True)
            if not EXECUTE:
                raise DryRun()
        print("COMMITTED")
    except DryRun:
        print("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False))


if __name__ == "__main__":
    main()
