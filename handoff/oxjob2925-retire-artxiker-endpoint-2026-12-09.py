"""Retire the Artxiker oai_dc endpoint (oxjob #2925, Casey 2026-12-09: "yes let's retire it").

  9f8999c69276e768a12  http://artxiker.ccsd.cnrs.fr/oai/oai.php  (source: HAL S4306402512 since this morning's merge,
                       openalex-sources 51f0c36; before that HAL Portal Artxiker S4377196329)

Its URL has answered 404 since November 2021 (last harvest started 2021-11-05), yet it stayed `active` / ready_to_run, so
every daily run tried it and logged a connection error. #1786 retired 67 HAL oai_dc feeds on 2026-10-24 but missed this one
because it isn't on api.archives-ouvertes.fr. Retired the same way (status, ready_to_run, in_walden, reason, retired_at),
so its old copies keep their endpoint id and the HAL source.

Run (dry run by default; ONE transaction):
    cd ~/PycharmProjects/openalex-sources && python3 \
      ~/PycharmProjects/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py \
      handoff/oxjob2925-retire-artxiker-endpoint-2026-12-09.py [--execute] --owner
Save the JSON after RECEIPT as handoff/oxjob2925-retire-artxiker-endpoint-2026-12-09-receipt.json.

Revert: UPDATE oai_pmh_endpoint SET status = 'active', ready_to_run = TRUE, in_walden = TRUE, retirement_reason = NULL,
retired_at = NULL WHERE id = '9f8999c69276e768a12';
"""
import hashlib
import json
import os
import sys
import uuid
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text

from db import engine

EXECUTE = "--execute" in sys.argv[1:]
EP = "9f8999c69276e768a12"
URL = "http://artxiker.ccsd.cnrs.fr/oai/oai.php"
REASON = ("oxjob #2925 (Casey 2026-12-09): dead since November 2021 (404 on " + URL + "); all of HAL, Artxiker's records "
          "included, is harvested in xml-tei from https://api.archives-ouvertes.fr/oai/hal/ (endpoint hal_tei) since the "
          "#1786 cutover of 2026-10-23, which retired the other HAL oai_dc feeds but missed this one (not on "
          "api.archives-ouvertes.fr).")
receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 2925, "before": None,
           "after": None, "actions": []}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


COLS = "id, pmh_url, source_id, status, ready_to_run, in_walden, retirement_reason, retired_at, last_harvest_started"


def main():
    try:
        with engine.begin() as conn:
            row = conn.execute(text(f"SELECT {COLS} FROM oai_pmh_endpoint WHERE id = :i"), {"i": EP}).mappings().one()
            receipt["before"] = {k: (None if v is None else str(v)) for k, v in row.items()}
            assert row["pmh_url"] == URL, row["pmh_url"]
            if row["status"] == "retired":
                log(f"{EP} already retired")
            else:
                assert row["status"] == "active", row["status"]
                # migration 028/034: the same-transaction endpoint_retirement_audit receipt, as oxjob #227's ANET retirement
                run_id = str(uuid.uuid4())
                mh = hashlib.sha256(json.dumps(receipt["before"], sort_keys=True).encode()).hexdigest()
                ph = hashlib.sha256(open(os.path.abspath(__file__), "rb").read()).hexdigest()
                conn.execute(text("""
                    INSERT INTO endpoint_retirement_audit (
                        endpoint_id, run_id, pmh_url, pmh_set, source_id_before, legacy_source_endpoint_source_id,
                        legacy_sources_endpoint_source_ids_before, status_before, retirement_reason_before, retired_at_before,
                        ready_to_run_before, in_walden_before, status_after, retirement_reason, retired_at, reason,
                        database_name, schema_name, manifest_hash, plan_hash, review_ref, executed_by, executed_at)
                    SELECT e.id, CAST(:run AS UUID), e.pmh_url, e.pmh_set, e.source_id, NULL,
                           CAST(ARRAY[] AS BIGINT[]), e.status, e.retirement_reason, e.retired_at,
                           e.ready_to_run, e.in_walden, 'retired', :r, now(), :r,
                           current_database(), 'public', :mh, :ph, :ref, :by, now()
                    FROM oai_pmh_endpoint e WHERE e.id = :i AND e.status = 'active'"""),
                             {"run": run_id, "r": REASON, "mh": mh, "ph": ph, "i": EP,
                              "ref": "oxjob #2925; Casey 2026-12-09 \"yes let's retire it\"",
                              "by": "claude (Casey's HAL session) via run_registry.py --owner"})
                n = conn.execute(text("UPDATE oai_pmh_endpoint SET status = 'retired', ready_to_run = FALSE, in_walden = FALSE, "
                                      "retirement_reason = :r, retired_at = now() WHERE id = :i AND status = 'active'"),
                                 {"i": EP, "r": REASON}).rowcount
                assert n == 1
                log(f"RETIRED {EP} ({URL}); audit run_id {run_id}")
            after = conn.execute(text(f"SELECT {COLS} FROM oai_pmh_endpoint WHERE id = :i"), {"i": EP}).mappings().one()
            receipt["after"] = {k: (None if v is None else str(v)) for k, v in after.items()}
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
