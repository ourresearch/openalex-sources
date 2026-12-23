"""Journal names that lost their punctuation, wave 5b (oxjob #3431, 23 Dec 2026): the big journals wave 5's judges ran out of web searches for,
judged once more ('Geological Society, London, Special Publications', 'Journal of the Chemical Society, Dalton Transactions').
This is wave 5's script (handoff/oxjob3431-punct-w5-2026-12-22.py, both outside reviews, verified live 23 Dec: 132/132 names, 0 works moved
by the rename) with another CSV and its counts, hash and gap changes, and the dates in two messages. Its own notes:
Port of the wave-4 script (handoff/oxjob3431-punct-w4-2026-12-21.py, run 21 Dec after both outside reviews, verified live 22 Dec:
161/161 names, 0 works moved): same set-based compare-and-swap, case-insensitive live guards on new and old names, CSV SHA-256 pin,
pins file, atomic receipts, second-revert guard, check after the commit. What differs: the CSV and its counts, the list of gap changes
(this wave also adds hyphens and periods), the date in the messages, and GPT's fixes of 22 Dec: names are compared in any case by
Postgres on both sides (Python and Postgres can fold 'İ' differently), the pins must carry the approved number of copies for exactly these
journals, and the revert leaves a row alone when another source has taken its old name.

Rule: as waves 1-4 (Crossref's /journals list strips punctuation; the new name keeps every letter, digit and the case of
the registry name, and takes only the punctuation its works' commonest Crossref container-title prints).
Every written journal's MAG copies are listed in openalex.sources.renamed_source_mag_copies BEFORE this runs (#3431
  work/py/w5b_pin_copies.py.txt); 0 of these journals has a non-MAG exact-name copy.
Bar 5's re-judge (registered in the #3431 README Log before judging): bar 5's 29 budget skips with 5 new blind controls whose
  proposed name is wrong on purpose (one judged RIGHT would have stopped the write; 0 were). Only rows judged RIGHT that pass the code checks are in the CSV as wave "5b". Results: the README and bar5r_summary.json.

  UPDATE sources SET display_name = new_name, updated_date = now()
  WHERE id = :id AND display_name = old_name AND override_timestamp IS NULL   (set-based, RETURNING, locks in id order)
  alternate_titles and override_timestamp are not touched. A row is skipped (listed in the receipt) when its name changed
  since 23 Dec, a curator override holds it, another source carries the new name or the old name in any case. Aborts
  if more than 5% of rows are skipped.

Run on desk from the openalex-sources checkout, OUTSIDE the End 2 End window (03:00 UTC until the night publishes), and by
18:30 CT to ride that night:
    (first: the copies, #3431 work/py/w5b_pin_copies.py.txt --execute; it writes <this file's base>-pins.json, which --execute needs)
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3431-punct-w5b-2026-12-23.py            # dry run
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3431-punct-w5b-2026-12-23.py --execute
    (last, if the run skipped a journal: w5b_pin_copies.py.txt <csv> <pins.json> --cleanup-skipped <receipt> --execute)
Receipt: handoff/oxjob3431-punct-w5b-2026-12-23-receipt.json (before + after of every row written).
Revert: ... --revert [--execute]: display_name back to the receipt's before-value, only on rows that still hold the
name this run wrote and no override. Leave the listed MAG copies in place after a revert: each points
at the source it was already on, so it is harmless, and a row the revert leaves renamed still needs it (both reviews, 21 Dec).
"""
import csv
import hashlib
import json
import os
import re
import sys
from collections import Counter
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402
from sources_lib import clean_control_chars  # noqa: E402

if not __debug__:
    sys.exit("refusing to run under python -O: the guards below are asserts")
EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
JOB = 3431
APPROVED = ("Jason's standing authority for data-bugs (charter plans/data-bugs.md rule 3: reversible, bar passed on a "
            "fresh sample, under the cap); right = the publisher's own deposit (charter 'What right means' 2026-10-26); bar 5's re-judge: #3431 "
            "evidence/bar5r_summary.json")
BASE = os.path.join(HERE, "oxjob3431-punct-w5b-2026-12-23")
CSV_PATH = BASE + ".csv"
RECEIPT_PATH = BASE + "-receipt.json"
PREIMAGE_PATH = BASE + "-preimage.json"
PINS_PATH = BASE + "-pins.json"
EXPECT_ROWS = {"5b": 24}
WAVES = {"5b"}
EXPECT_COPIES = 3758   # MAG copies listed for these journals (w5b_copies_approved.json)
# A row a review asks to hold is dropped from the CSV (w5_score.py.txt --drop=), never listed here, so the copy listing and this script see the same rows.
HOLD = set()   # stays empty
assert not HOLD
EXPECT_PLAN = sum(EXPECT_ROWS.values()) - len(HOLD)
CSV_SHA256 = "06c0fdd1d678f0c4572d00a7e4e833af3999ab6adde48e1f2241fd78e5fb550f"
# every change the wave makes, as (gap between two letters before, after): nothing else may differ, and each one occurs
GAP_CHANGES = {(' ', ', '), (' ', '. '), (' ', ': ')}
MAX_SKIP_SHARE = 0.05

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "mode": "revert" if REVERT else "apply", "job": JOB, "approved_by": APPROVED,
           "counts": {}, "skipped": [], "renames": [], "actions": []}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def gaps(s):
    """the runs of non-alphanumerics around every letter/digit, in order."""
    out, cur = [], []
    for c in s:
        if c.isalnum():
            out.append("".join(cur)); cur = []
        else:
            cur.append(c)
    return out + ["".join(cur)]


def letters(s):
    """every letter and digit, case kept: the change may touch nothing else."""
    return "".join(c for c in (s or "") if c.isalnum())


def write_json_atomic(path, obj):
    """tmp file in the same folder, flushed and fsynced, then renamed over path: path is never half-written."""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False, indent=1, default=str)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def load_plan():
    with open(CSV_PATH, "rb") as fh:
        assert hashlib.sha256(fh.read()).hexdigest() == CSV_SHA256, "the CSV is not the reviewed one"
    with open(CSV_PATH, newline="", encoding="utf-8") as fh:
        allrows = list(csv.DictReader(fh))
    for wv, n in EXPECT_ROWS.items():
        assert sum(1 for r in allrows if r["wave"] == wv) == n, (wv, n)
    in_wave = {int(r["id"]) for r in allrows if r["wave"] in WAVES}
    assert HOLD <= in_wave, ("held ids missing from the CSV", sorted(HOLD - in_wave))
    plan = [(int(r["id"]), r["old_name"], r["new_name"]) for r in allrows if r["wave"] in WAVES and int(r["id"]) not in HOLD]
    assert len(plan) == EXPECT_PLAN, (len(plan), EXPECT_PLAN)
    receipt["waves"] = sorted(WAVES)
    receipt["held"] = sorted(HOLD)
    assert len({p[0] for p in plan}) == len(plan), "duplicate ids in the CSV"
    assert len({p[2] for p in plan}) == len(plan), "two rows share a new name"
    assert len({p[2].lower() for p in plan}) == len(plan), "two rows share a new name in another case"
    assert len({p[1].lower() for p in plan}) == len(plan), "two rows share an old name in another case"
    assert not ({p[1].lower() for p in plan} & {p[2].lower() for p in plan}), "a rename chain"
    seen = {(x, y) for _, old, new in plan for x, y in zip(gaps(old), gaps(new)) if x != y}
    assert seen == GAP_CHANGES, ("the wave's changes are not exactly the listed ones", seen ^ GAP_CHANGES)
    for sid, old, new in plan:
        assert new and new.strip() == new and old != new, (sid, old, new)
        assert letters(new) == letters(old), ("letters changed", sid, old, new)
        ch = {(x, y) for x, y in zip(gaps(old), gaps(new)) if x != y}   # same letters, so the gaps line up one to one
        assert len(gaps(old)) == len(gaps(new)) and ch and ch <= GAP_CHANGES, ("a change outside the listed kinds", sid, old, new, ch - GAP_CHANGES)
        removed = Counter(c for c in old if not c.isalnum()) - Counter(c for c in new if not c.isalnum())
        assert all(c.isspace() for c in removed), ("removes no mark (whitespace only)", sid, old, new)
        assert clean_control_chars(new, decode_mojibake=False) == new, (sid, new)
        for pat in (" ,", " .", " ;", " :", "  ", "\u00a0"):   # no spacing anomaly the name did not have (Gemini 16 Dec)
            assert new.count(pat) <= old.count(pat), ("spacing", sid, new)
    receipt["csv_sha256"] = CSV_SHA256
    return plan


def check_pins(plan):
    """Both reviews, 21 Dec: the write is safe only once the journals' MAG copies are listed in walden, so --execute needs the
    read-back that says they are, for exactly this CSV and these journals."""
    assert os.path.exists(PINS_PATH), "no pins file: list the MAG copies first (#3431 work/py/w5b_pin_copies.py.txt --execute)"
    with open(PINS_PATH, encoding="utf-8") as fh:
        p = json.load(fh)
    assert p.get("table") == "openalex.sources.renamed_source_mag_copies", ("the pins are not from the live table", p.get("table"))
    assert p["csv_sha256"] == CSV_SHA256, "the pins are for another CSV"
    assert {t[0] for t in plan} == set(p["sources"]), "the pins are for other journals"
    assert p["expected"] == EXPECT_COPIES and p["expected"] == p["listed_on_the_right_source"], ("copies not all listed", p["expected"], p["listed_on_the_right_source"])
    assert p["duplicate_native_ids_in_table"] == 0, "a duplicate native_id would abort the nightly MERGE"
    receipt["pins"] = {k: v for k, v in p.items() if k != "sources"}


def holders(conn, pairs):
    """{sid: [other sources whose name is this one in any case]}. Postgres folds the case on BOTH sides (GPT, 22 Dec)."""
    out = {}
    for r in conn.execute(text(
            "SELECT v.sid AS sid, s.id AS id FROM unnest(CAST(:ids AS bigint[]), CAST(:names AS text[])) AS v(sid, name) "
            "JOIN sources s ON lower(s.display_name) = lower(v.name) WHERE s.id <> v.sid"),
            {"ids": [p[0] for p in pairs], "names": [p[1] for p in pairs]}):
        out.setdefault(r.sid, set()).add(r.id)
    return out


def apply(conn):
    plan = load_plan()
    if EXECUTE:
        check_pins(plan)
    ids = [p[0] for p in plan]
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))   # a contested row fails the run fast (Gemini 16 Dec)
    cur = {r.id: r for r in conn.execute(text(
        "SELECT id, display_name, alternate_titles, override_timestamp, updated_date FROM sources "
        "WHERE id = ANY(:i) ORDER BY id FOR UPDATE"), {"i": ids})}
    if EXECUTE:
        write_json_atomic(PREIMAGE_PATH, [{"id": r.id, "display_name": r.display_name, "alternate_titles": r.alternate_titles,
                                           "override_timestamp": r.override_timestamp, "updated_date": r.updated_date}
                                          for r in cur.values()])
        log(f"pre-image of {len(cur)} rows: {PREIMAGE_PATH}")
    # every current holder of a new name in ANY case, planned rows included (GPT's review 15 Dec: a planned row that is
    # skipped could hold another row's new name; both reviews 16 Dec: walden's exact tier may fold case); a row is only
    # allowed to "collide" with itself
    taken = holders(conn, [(p[0], p[2]) for p in plan])
    # every holder of an old name in ANY case: if another source carries it, renaming this one would make that one the
    # unique exact-name holder for walden's ISSN-less copies (the reason for the first 12 holds; GPT 16 Dec: re-check live)
    shared = holders(conn, [(p[0], p[1]) for p in plan])
    todo = []
    for sid, old, new in plan:
        row = cur.get(sid)
        why = None
        if row is None:
            why = "missing (merged away or deleted)"
        elif row.override_timestamp is not None:
            why = "curator override holds the name"
        elif row.display_name != old:
            why = f"name changed since 23 Dec: {row.display_name!r}"
        elif taken.get(sid):
            why = f"another source now carries the new name (any case): {sorted(taken[sid])}"
        elif shared.get(sid):
            why = f"another source carries the old name (any case): {sorted(shared[sid])}"
        if why:
            receipt["skipped"].append({"id": sid, "old": old, "new": new, "why": why})
        else:
            todo.append((sid, old, new))
    skipped = len(receipt["skipped"])
    log(f"plan {len(plan)}, to write {len(todo)}, skipped {skipped}")
    assert skipped <= MAX_SKIP_SHARE * len(plan), f"{skipped} skipped (> 5%): the registry moved since 23 Dec, look first"

    # one set-based compare-and-swap, the same guard per row as before (Gemini and GPT 16 Dec: seconds of locks, not minutes)
    got = conn.execute(text(
        "UPDATE sources s SET display_name = v.new_name, updated_date = now() "
        "FROM unnest(CAST(:ids AS bigint[]), CAST(:olds AS text[]), CAST(:news AS text[])) AS v(id, old_name, new_name) "
        "WHERE s.id = v.id AND s.display_name = v.old_name AND s.override_timestamp IS NULL "
        "RETURNING s.id, s.display_name"),
        {"ids": [t[0] for t in todo], "olds": [t[1] for t in todo], "news": [t[2] for t in todo]}).fetchall()
    want = {sid: new for sid, old, new in todo}
    assert len(got) == len(todo) and {r.id: r.display_name for r in got} == want, \
        f"guard: the UPDATE hit {len(got)} rows, expected {len(todo)} with the planned names"
    for sid, old, new in todo:
        receipt["renames"].append({"id": sid, "before": {"display_name": old}, "after": {"display_name": new}})
    receipt["counts"] = {"planned": len(plan), "written": len(todo), "skipped": skipped}
    log(f"renamed {len(todo)} sources")
    back = {r.id: r.display_name for r in conn.execute(text("SELECT id, display_name FROM sources WHERE id = ANY(:i)"),
                                                       {"i": list(want)})}
    assert back == want, "read-back differs from the plan"
    for sid, old, new in todo[:5]:
        log(f"  S{sid}: {old!r} -> {back[sid]!r}")


def revert(conn):
    with open(RECEIPT_PATH, encoding="utf-8") as fh:
        r = json.load(fh)
    assert r.get("mode") == "apply" and r.get("execute") and r.get("job") == JOB and r.get("csv_sha256") == CSV_SHA256, "receipt is not this wave's executed apply"
    assert len({rn["id"] for rn in r["renames"]}) == len(r["renames"]), "duplicate ids in the receipt"
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    clash = {}   # GPT, 22 Dec: a revert must not make the collisions an apply refuses, on either name
    for side, what in (("before", "old"), ("after", "new")):
        for i, o in holders(conn, [(rn["id"], rn[side]["display_name"]) for rn in r["renames"]]).items():
            clash.setdefault(i, []).append(f"another source carries the {what} name (any case): {sorted(o)}")
    for i, why in sorted(clash.items()):
        receipt["skipped"].append({"id": i, "why": "; ".join(why) + "; left on the new name"})
    rns = sorted((rn for rn in r["renames"] if rn["id"] not in clash), key=lambda rn: rn["id"])
    got = conn.execute(text(
        "UPDATE sources s SET display_name = v.old_name, updated_date = now() "
        "FROM unnest(CAST(:ids AS bigint[]), CAST(:olds AS text[]), CAST(:news AS text[])) AS v(id, old_name, new_name) "
        "WHERE s.id = v.id AND s.display_name = v.new_name AND s.override_timestamp IS NULL "
        "RETURNING s.id"),
        {"ids": [rn["id"] for rn in rns], "olds": [rn["before"]["display_name"] for rn in rns],
         "news": [rn["after"]["display_name"] for rn in rns]}).fetchall()
    done = {x.id for x in got}
    for rn in rns:
        if rn["id"] not in done:
            receipt["skipped"].append({"id": rn["id"], "why": "changed since the write (name or override): left as it is"})
    back, held = len(done), len(r["renames"]) - len(done)
    receipt["counts"] = {"reverted": back, "left": held}
    receipt["reverted"] = [rn for rn in rns if rn["id"] in done]
    log(f"reverted {back}; left {held} (changed since the write, or another source carries one of its names)")


def after_commit():
    """Both reviews, 21 Dec: other registry writers are not locked out between the guards and the commit, so look again right after
    it, on a new connection: every written name in place, and no other source on a written new or old name in any case."""
    rows, now = (receipt["reverted"], "before") if REVERT else (receipt["renames"], "after")
    new = {r["id"]: r[now]["display_name"] for r in rows}
    with engine.begin() as conn:
        cur = {r.id: r.display_name for r in conn.execute(text("SELECT id, display_name FROM sources WHERE id = ANY(:i)"), {"i": list(new)})}
        others = sorted({(sid, o) for side in ("after", "before") for sid, os_ in holders(conn, [(r["id"], r[side]["display_name"]) for r in rows]).items() for o in os_})
    gone = sorted(i for i, n in new.items() if cur.get(i) != n)
    receipt["after_commit"] = {"in_place": len(new) - len(gone), "not_in_place": gone, "other_sources_on_a_written_name": others}
    print("AFTER COMMIT", json.dumps(receipt["after_commit"], ensure_ascii=False), flush=True)
    return not gone and not others


def main():
    clean = True
    try:
        with engine.begin() as conn:
            if REVERT:   # a second revert would overwrite the first one's receipt (Gemini's review 15 Dec)
                rp = RECEIPT_PATH.replace("-receipt.json", "-revert-receipt.json")
                if os.path.exists(rp):
                    with open(rp, encoding="utf-8") as fh:
                        assert "COMMITTED" not in json.load(fh)["actions"], "reverted already"
                    # Only PREPARED: that run died around its commit (GPT, 22 Dec). A retry is safe either way: the revert is a compare-and-swap,
                    # so if the commit landed no row still holds the new name and nothing changes; if it didn't, the retry does the work.
                    if EXECUTE:
                        os.replace(rp, rp.replace(".json", f"-died-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}.json"))
                revert(conn)
            else:
                assert not os.path.exists(RECEIPT_PATH), "an executed receipt exists already: refusing to run twice"
                apply(conn)
            if not EXECUTE:
                raise DryRun()
            # GPT's review 15 Dec: a prepared receipt on disk BEFORE the commit, so a kill between the commit and the final
            # write still leaves the revert its input (the revert is a compare-and-swap, so a receipt for a commit that
            # never happened reverts nothing that this run wrote); 16 Dec: the revert's receipt too (the second-revert
            # guard reads it), and both written atomically
            path = RECEIPT_PATH.replace("-receipt.json", "-revert-receipt.json") if REVERT else RECEIPT_PATH
            write_json_atomic(path, dict(receipt, actions=receipt["actions"] + ["PREPARED (commit next)"]))
        receipt["actions"].append("COMMITTED")
        write_json_atomic(path, receipt)   # the receipt first: it is the revert's input
        print("COMMITTED", flush=True)
        print("receipt:", path)
        clean = after_commit()
        write_json_atomic(path, receipt)
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps({k: v for k, v in receipt.items() if k != "renames"}, ensure_ascii=False, default=str)[:4000])
    if not clean:
        sys.exit("LOOK NOW: the names are written, but the check after the commit found the sources listed above")


if __name__ == "__main__":
    main()
