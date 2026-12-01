"""Country for repositories that have none though their host institution has one (oxjob #2624, ZD 28402, 2026-11-30).

3,390 repository sources serve country_code null while their host institution carries a country (Columbia Academic
Commons S4306402601 under Columbia University, US; University of Debrecen Electronic Archive S4306402089, HU), so
country filters and facets on repositories miss them. Repositories are minted from OAI-PMH onboarding with no country,
and jobs.fill_country_from_host fills only journals, book series and ebook platforms.

handoff/oxjob2624-repository-host-country-2026-11-30.csv (built by oxjob #2624, work/build_manifest.py) lists per
source the host institution's country. Left out before the manifest (held list and bar in the oxjob): publisher-record
hosts, multinational and intergovernmental hosts (CERN, CGIAR, UN bodies, EU bodies ...), sources #2591 and #2572
rebound, regional servers on a platform host, and three wrong-host signals (homepage domain, works' author countries).

Only NULL country_codes are filled; no existing value changes. `country` (the name) is filled only where NULL.
Works don't embed a source's country (the API joins it at query time): 0 works re-stamped.
Guard per row, re-checked inside the UPDATE: still a repository, country_code still NULL, and still served under the
manifest's host (no publisher_id, institution_id unchanged).

    python handoff/oxjob2624-repository-host-country-2026-11-30.py              # dry run, rolled back
    python handoff/oxjob2624-repository-host-country-2026-11-30.py --execute    # write + print the receipt
    python handoff/oxjob2624-repository-host-country-2026-11-30.py --revert <receipt.json> [--execute]

Revert sets each receipt row back to NULL only if it still carries the code this run wrote (a later edit is kept),
and clears `country` only where this run filled it.
"""
import csv
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sqlalchemy import text

from db import engine
from sources_lib import ISO_CODE_TO_NAME

HERE = os.path.dirname(os.path.abspath(__file__))
CSV = os.path.join(HERE, "oxjob2624-repository-host-country-2026-11-30.csv")
EXECUTE = "--execute" in sys.argv
REVERT = sys.argv[sys.argv.index("--revert") + 1] if "--revert" in sys.argv else None
COUNTS = ("SELECT COUNT(*) FILTER (WHERE country_code IS NULL), COUNT(*) FILTER (WHERE country_code IS NOT NULL), "
          "COUNT(*) FILTER (WHERE type = 'repository' AND country_code IS NULL) FROM sources")


class DryRun(Exception):
    pass


def fill(conn, receipt):
    rows = list(csv.DictReader(open(CSV, encoding="utf-8")))
    ids = [int(r["source_id"]) for r in rows]
    assert len(set(ids)) == len(ids), "duplicate source ids in the manifest"
    unknown = sorted({r["country_code"] for r in rows if r["country_code"] not in ISO_CODE_TO_NAME})
    assert not unknown, f"not ISO 3166-1 alpha-2: {unknown}"
    hosts = [r["host_id"].rsplit("/", 1)[-1] for r in rows]
    assert all(h.startswith("I") for h in hosts), "every host must be an institution"
    done = {r.id: r.name_filled for r in conn.execute(text("""
        WITH v AS (SELECT * FROM unnest(CAST(:ids AS bigint[]), CAST(:codes AS text[]), CAST(:names AS text[]),
                                        CAST(:hids AS bigint[])) AS v(id, code, name, hid)),
        t AS (SELECT s.id, v.code, v.name, s.country IS NULL AS name_filled
              FROM sources s JOIN v ON v.id = s.id
              WHERE s.type = 'repository' AND s.country_code IS NULL
                AND s.publisher_id IS NULL AND s.institution_id = v.hid
              FOR UPDATE OF s)
        UPDATE sources s SET country_code = t.code, country = COALESCE(s.country, t.name), updated_date = now()
        FROM t WHERE s.id = t.id
        RETURNING s.id, t.name_filled
    """), {"ids": ids, "codes": [r["country_code"] for r in rows],
           "names": [ISO_CODE_TO_NAME[r["country_code"]] for r in rows], "hids": [int(h[1:]) for h in hosts]})}
    receipt["changed"] = {r["source_id"]: [None, r["country_code"]] for r in rows if int(r["source_id"]) in done}
    receipt["country_name_filled"] = sorted(str(sid) for sid, named in done.items() if named)
    receipt["skipped"] = {r["source_id"]: "missing, not a repository, country already set, or host changed"
                          for r in rows if int(r["source_id"]) not in done}
    print(f"filled {len(done)} of {len(rows)}; skipped {len(receipt['skipped'])}", flush=True)
    print("top codes:", Counter(r["country_code"] for r in rows if int(r["source_id"]) in done).most_common(10), flush=True)


def revert(conn, receipt):
    prior = json.load(open(REVERT, encoding="utf-8"))
    named = set(prior["country_name_filled"])
    wrote = {int(sid): code for sid, (_, code) in prior["changed"].items()}
    done = {r.id for r in conn.execute(text("""
        UPDATE sources s SET country_code = NULL, country = CASE WHEN v.named THEN NULL ELSE s.country END,
                             updated_date = now()
        FROM unnest(CAST(:ids AS bigint[]), CAST(:codes AS text[]), CAST(:named AS boolean[])) AS v(id, code, named)
        WHERE s.id = v.id AND s.country_code = v.code
        RETURNING s.id
    """), {"ids": list(wrote), "codes": list(wrote.values()), "named": [str(sid) in named for sid in wrote]})}
    receipt["skipped"] = {str(sid): f"no longer {code}" for sid, code in wrote.items() if sid not in done}
    receipt["reverted"] = len(done)
    print(f"reverted {len(done)} of {len(wrote)}; skipped {len(receipt['skipped'])} (edited since)", flush=True)


def main():
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "revert_of": REVERT,
               "manifest": os.path.basename(CSV)}
    try:
        with engine.begin() as conn:
            receipt["before"] = list(conn.execute(text(COUNTS)).fetchone())
            (revert if REVERT else fill)(conn, receipt)
            receipt["after"] = list(conn.execute(text(COUNTS)).fetchone())
            print(f"sources with NULL country_code {receipt['before'][0]} -> {receipt['after'][0]}; "
                  f"with a country_code {receipt['before'][1]} -> {receipt['after'][1]}; "
                  f"repositories with NULL country_code {receipt['before'][2]} -> {receipt['after'][2]}", flush=True)
            if not EXECUTE:
                raise DryRun()
        print("COMMITTED")
    except DryRun:
        print("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False))


if __name__ == "__main__":
    main()
