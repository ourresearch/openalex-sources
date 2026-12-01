"""Revista UGC's dead homepage (oxjob #805, support factory problem worker, 2026-12-01; first found 2026-11-16).

1 source, homepage_url only (nothing else changes; a homepage re-stamps no works). Written off desk; checked 1 Dec 2026
(receipts: ~/ox/oxjobs/done/journals-via-oai-pmh/work/recheck_2026-12-01.json; expected value read from the registry
mirror openalex.sources.sources, column webpage, 1 Dec, = the live API's homepage_url):
  - 25991 Revista UGC S7407065485 (ISSN 2448-8097, Universidad del Golfo de California): the requester gave the
    journal's current site; we harvest its OAI feed there (revistacientifica.ugc.mx/index.php/rugc/es/oai). New
    https://revistacientifica.ugc.mx/index.php/rugc answers 200 (lands on /rugc/es, title "Revista UGC", the page
    names ISSN 2448-8097 and the university). Was https://universidadugc.edu.mx/ojs/index.php/rugc, which answers 404.
    25991 is already solved; no reply is owed.

Do NOT set a host organization: no OpenAlex institution or publisher exists for Universidad del Golfo de California
(searched 16 Nov).

Guard per field, re-checked inside each UPDATE: the registry still holds the value read on 1 Dec ("expect").
A source whose field drifted is skipped and reported.

    python handoff/oxjob805-ugc-homepage-2026-12-01.py                         # dry run, rolled back
    python handoff/oxjob805-ugc-homepage-2026-12-01.py --execute               # write + print the receipt
    python handoff/oxjob805-ugc-homepage-2026-12-01.py --revert <receipt.json> [--execute]   # put the old value back

On desk run it through run_registry.py (lanes_registry login, #1831). Same code as
handoff/oxjob1177-homepages-2026-11-27.py; only EDITS, this docstring and the receipt's job name differ.
"""
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sqlalchemy import text

from db import engine

EXECUTE = "--execute" in sys.argv
REVERT = sys.argv[sys.argv.index("--revert") + 1] if "--revert" in sys.argv else None
FIELDS = {"homepage_url", "institution_id", "publisher_id", "display_name"}

EDITS = [
    # (source id, tickets, {field: (expected now, new)})
    (7407065485, [25991], {"homepage_url": ("https://universidadugc.edu.mx/ojs/index.php/rugc",
                                            "https://revistacientifica.ugc.mx/index.php/rugc")}),
]


class DryRun(Exception):
    pass


def apply(conn, receipt):
    assert len({e[0] for e in EDITS}) == len(EDITS), "duplicate source ids"
    receipt["changed"], receipt["skipped"] = {}, {}
    for sid, tickets, sets in EDITS:
        assert set(sets) <= FIELDS
        cur = conn.execute(text("SELECT display_name, homepage_url, institution_id, publisher_id, "
                                "display_name_before_override, CAST(override_timestamp AS text) AS override_ts "
                                "FROM sources WHERE id = :id"), {"id": sid}).mappings().fetchone()
        drift = {f: cur[f] for f, (old, _) in sets.items() if cur is None or cur[f] != old} if cur else {"row": None}
        if drift:
            receipt["skipped"][f"S{sid}"] = {"tickets": tickets, "registry_now": drift}
            continue
        entry = {"tickets": tickets}
        for f, (old, new) in sets.items():
            n = conn.execute(text(f"UPDATE sources SET {f} = :new, updated_date = now() "
                                  f"WHERE id = :id AND {f} IS NOT DISTINCT FROM :old"),
                             {"new": new, "old": old, "id": sid}).rowcount
            assert n == 1, (sid, f)
            entry[f] = [old, new]
        if "display_name" in sets:
            conn.execute(text("UPDATE sources SET display_name_before_override = :o, override_timestamp = now() "
                              "WHERE id = :id"), {"o": cur["display_name"], "id": sid})
            entry["override_before"] = [cur["display_name_before_override"], cur["override_ts"]]
        receipt["changed"][f"S{sid}"] = entry
    print(f"changed {len(receipt['changed'])} of {len(EDITS)}; skipped {len(receipt['skipped'])}", flush=True)
    for s, why in receipt["skipped"].items():
        print("SKIP", s, why, flush=True)


def revert(conn, receipt):
    prior = json.load(open(REVERT, encoding="utf-8"))
    receipt["reverted"], receipt["skipped"] = 0, {}
    for s, e in prior["changed"].items():
        sid, done = int(s.lstrip("S")), []
        for f in FIELDS & set(e):
            old, new = e[f]
            n = conn.execute(text(f"UPDATE sources SET {f} = :old, updated_date = now() "
                                  f"WHERE id = :id AND {f} IS NOT DISTINCT FROM :new"),
                             {"old": old, "new": new, "id": sid}).rowcount
            (done if n else receipt["skipped"].setdefault(s, [])).append(f)
        if "display_name" in done:
            dbo, ots = e.get("override_before", [None, None])
            conn.execute(text("UPDATE sources SET display_name_before_override = :dbo, override_timestamp = "
                              "CAST(:ots AS timestamptz) WHERE id = :id"), {"dbo": dbo, "ots": ots, "id": sid})
        receipt["reverted"] += bool(done)
    print(f"reverted {receipt['reverted']} of {len(prior['changed'])}; skipped {receipt['skipped']}", flush=True)


def main():
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "revert_of": REVERT,
               "job": "oxjob #805 (support factory problem worker, Revista UGC homepage)"}
    try:
        with engine.begin() as conn:
            if REVERT:
                revert(conn, receipt)
            else:
                apply(conn, receipt)
            if not EXECUTE:
                raise DryRun()
        print("COMMITTED")
    except DryRun:
        print("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
