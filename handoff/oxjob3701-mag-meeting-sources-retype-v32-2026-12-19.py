"""Retype 1,093 single-meeting MAG venue records from journal to conference (oxjob #3701, fix round 2 / v3.2, 19 Dec 2026).

Why: these are MAG-era venue records (S4306...) with no ISSN whose own names name one meeting or meeting series ("The 81st
Annual Meeting of the Society for American Archaeology", "11º Congresso Internacional da Rede Unida", "Seminar Nasional
Informatika", "2014 AGU Fall Meeting"), all registered as journals. help.openalex.org (Source types) defines `conference` as
"Proceedings and abstracts from academic conferences". oxjob #2494 / #2702's weekly rule retypes a source only once 90% of
its works are already conference papers or abstracts, so it never sees these (their ~241K works are typed article; the
same oxjob types the MAG-led ones by the venue's own name: rows in openalex.works.record_declared_types, platform
mag-venue-meeting). #2525 covered only Japanese and Korean names.

Input: handoff/oxjob3701-mag-meeting-sources-retype-v32-2026-12-19.json (ids, names, works). Built by oxjob #3701 fix round 2
(work/fix2/registry_v32.py, on fix round 1's shared name rule in work/fix1/gen_sql.py; manifest
oxjob3701-mag-meeting-sources-manifest-2026-12-19.tsv, v3.2 columns): every S4306
journal-typed source with no ISSN whose name names a meeting under the shared name rule (the same words finding 1 uses);
all 1,142 names with works read by hand (18 Dec); 49 left out (listed in the JSON with the reason): the 5 hand exclusions,
32 with serial evidence (name equals a journal's with an ISSN; Crossref / DOAJ title with an ISSN; an ISSN on the host page
of one of its works), and in fix round 2 (v3.2) 3 dropped by the narrow re-review (a journal supplement, a periodical, an
ISSN e-serial) and 9 held whose only works are Crossref-led, deposited as journal-article (8 GBM meetings, IASS). The same
ids build finding 2's record_declared_types rows (one list). The outside review (#2443, 19 Dec) asked for this registry check.

What it does, in ONE transaction (dry run by default; rolls back unless --execute). Rows only, no DDL:
  UPDATE sources SET type = 'conference', updated_date = now() WHERE id = ANY(list) AND type = 'journal'.
No tolerance (desk confirming review, GPT, 19 Dec): the list must be the approved 1,093 ids (sha256 of the sorted ids =
LIST_SHA256, the digest of openalex.oxlane.oxjob3701_regsrc_v32, checked equal by desk on the evening of 19 Dec CT); every id must exist and be
journal or already conference (an already-conference id is skipped and listed); after the UPDATE all 1,093 must be
conference. Anything else rolls the whole transaction back.
Receipt: with --execute the script writes handoff/oxjob3701-mag-meeting-sources-retype-v32-2026-12-19-receipt.json itself,
status 'pending-commit' just BEFORE the commit and 'committed' after it (a revert run writes ...-revert-receipt.json). It
refuses to run --execute again while that receipt exists.
Unknown outcome (the run errors, hangs or the connection drops after --execute; no 'COMMITTED' line): do NOT run the rows
revert blind. Run the dry run again: 'changed 0, skipped 1093; list now by type: {'conference': 1093}' = it committed (keep
the rows; the receipt file holds the changed ids for a later revert); 'changed 1093' with the list all journal before = it
rolled back (delete the receipt file, then run the finding-2 rows revert the same evening, or retry the registry); anything
else: stop and look, change neither side.
Walden 26c57f6c (oxjob #2494) already reads conference series as journals in the OA and venue-copy rules, so no work
loses its OA status or venue pick from this retype.

Run from an openalex-sources checkout, NOT while the End 2 End is running (03:00 UTC until it publishes), and only AFTER the
rows (work/fix2/write_live_v32.sql) have passed their assertions and MERGE the same evening (rows first, then this).
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3701-mag-meeting-sources-retype-v32-2026-12-19.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3701-mag-meeting-sources-retype-v32-2026-12-19.py --execute
Save the JSON after RECEIPT as handoff/oxjob3701-mag-meeting-sources-retype-v32-2026-12-19-receipt.json and commit both files.
Revert: run_registry.py handoff/oxjob3701-mag-meeting-sources-retype-v32-2026-12-19.py --revert handoff/oxjob3701-mag-meeting-sources-retype-v32-2026-12-19-receipt.json [--execute]
(puts type 'journal' back on every row this run changed that is still 'conference'); with it, DELETE FROM
openalex.works.record_declared_types WHERE platform = 'mag-venue-meeting' AND oxjob = 3701 AND declared_code LIKE 'source:%'.
"""
import hashlib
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
LIST_FILE = os.path.join(HERE, "oxjob3701-mag-meeting-sources-retype-v32-2026-12-19.json")
EXPECT = 1093
LIST_SHA256 = "a58599769f59651c0b538e9d4e3905b5419bb1e94a12ef3a1c91a9db1ed4113c"  # = openalex.oxlane.oxjob3701_regsrc_v32 (19 Dec)
RECEIPT_FILE = os.path.join(HERE, "oxjob3701-mag-meeting-sources-retype-v32-2026-12-19-receipt.json")


class DryRun(Exception):
    pass


def write_receipt(receipt):
    # atomic: a temp file beside it, fsync, os.replace, fsync the folder; a crash leaves the old receipt or the new one,
    # never a truncated file (desk fix check, GPT, 19 Dec)
    path = RECEIPT_FILE.replace("-receipt.json", "-revert-receipt.json") if REVERT else RECEIPT_FILE
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(receipt, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    dfd = os.open(os.path.dirname(path), os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
    print(f"receipt written ({receipt['status']}): {path}", flush=True)


def main():
    ids = [int(s["id"]) for s in json.load(open(LIST_FILE, encoding="utf-8"))["sources"]]
    digest = hashlib.sha256(",".join(map(str, sorted(ids))).encode()).hexdigest()
    if len(ids) != EXPECT or len(set(ids)) != EXPECT or digest != LIST_SHA256:
        raise SystemExit(f"list is not the approved {EXPECT} ids (n {len(ids)}, distinct {len(set(ids))}, sha256 {digest}): "
                         "nothing run")
    if EXECUTE and not REVERT and os.path.exists(RECEIPT_FILE):
        raise SystemExit(f"{RECEIPT_FILE} exists: this list was already executed (read it; see 'Unknown outcome'): nothing run")
    receipt = {"oxjob": 3701, "run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
               "revert_of": REVERT, "list_sha256": digest, "changed": [], "skipped": {}}
    try:
        with engine.begin() as conn:
            if REVERT:
                back = json.load(open(REVERT, encoding="utf-8"))["changed"]
                rows = conn.execute(text("UPDATE sources SET type = 'journal', updated_date = now() "
                                         "WHERE id = ANY(:ids) AND type = 'conference' RETURNING id"),
                                    {"ids": back}).fetchall()
                receipt["changed"] = sorted(r.id for r in rows)
                for i in set(back) - set(receipt["changed"]):
                    receipt["skipped"][str(i)] = "no longer conference: edited since"
            else:
                before = {r.id: r.type for r in conn.execute(
                    text("SELECT id, type FROM sources WHERE id = ANY(:ids)"), {"ids": ids})}
                missing = [i for i in ids if i not in before]
                other = {i: before[i] for i in ids if i in before and before[i] not in ("journal", "conference")}
                if missing or other:
                    raise RuntimeError(f"{len(missing)} ids missing (e.g. {missing[:5]}), {len(other)} neither journal nor "
                                       f"conference (e.g. {dict(list(other.items())[:5])}): rolled back")
                for i in ids:
                    if before[i] != "journal":
                        receipt["skipped"][str(i)] = f"type is {before[i]!r}, not journal"
                rows = conn.execute(text("UPDATE sources SET type = 'conference', updated_date = now() "
                                         "WHERE id = ANY(:ids) AND type = 'journal' RETURNING id"),
                                    {"ids": ids}).fetchall()
                receipt["changed"] = sorted(r.id for r in rows)
                now = dict(conn.execute(text("SELECT type, count(*) FROM sources WHERE id = ANY(:ids) GROUP BY type"),
                                        {"ids": ids}).fetchall())
                if now != {"conference": EXPECT}:
                    raise RuntimeError(f"after the update the list is {now}, not all {EXPECT} conference: rolled back")
            after = dict(conn.execute(text("SELECT type, count(*) FROM sources WHERE id = ANY(:ids) GROUP BY type"),
                                      {"ids": ids}).fetchall())
            print(f"changed {len(receipt['changed'])}, skipped {len(receipt['skipped'])}; list now by type: {after}",
                  flush=True)
            if not EXECUTE:
                raise DryRun()
            receipt["status"] = "pending-commit"
            write_receipt(receipt)
        receipt["status"] = "committed"
        write_receipt(receipt)
        print("COMMITTED")
    except DryRun:
        print("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False))


if __name__ == "__main__":
    main()
