"""Journal names served in library-catalogue form: 4,556 S4404 batch sources take their own name (oxjob #3283, 11 Dec 2026).

Why: one batch of 5,818 journal records (ids S4404xxxxxx) took the ISSN register's catalogue key title as display_name:
a closing full stop or a dangling ' =' / ' :' / ' /', words after the first lowercased, the subtitle cut
('Next research.' for Elsevier's Next Research). 4,252 of them end in that punctuation, on 625,021 visible works
(11 Dec 2026, #3283 metric_isbd_names.sql).

The rule (built off desk in #3283, table openalex.oxlane.oxjob3283_renames, CSV handoff/oxjob3283-isbd-names-2026-12-11.csv):
  1. strip a closing ' =', ' :', ' /', ' ;', ',' or a lone '.' (kept: initialisms such as U.S.S.R. / e.V.; '...' titles);
  2. take the journal's own form when a witness equals the stripped name ignoring case (or loosely: '&' = 'and',
     a leading 'The', a trailing '(ACRONYM)') or extends it by the subtitle the catalogue cut, and only when it adds
     capitals or the subtitle (never an ALL CAPS form, never fewer title-cased words): witnesses in order = the most
     common Crossref container-title of the journal's DOIs (>= half of them), its own homepage title (sources ruling
     D5), Crossref's journal-list title (case only). (A DOAJ tier was dropped after bar A: it title-cased a right
     Croatian sentence-case name.);
  3. romanized / translated names are stripped only (a separate naming question);
  4. guards for walden's name tiers (CreateLocationsWithSources matches ISSN-less locations by exact display_name,
     then by a letters+digits key): no new name equals another source's name (127 held: duplicate records, a merge
     question, #3283 work/held_same_name_as_another_source.csv); a subtitle that would drop a name-linked location
     keeps the short name.
Waves and bars (blind judges against each journal's own site; #3283 README Log, evidence/):
  A = 3,398 sources / 433,489 visible works: the new name is a witness's own form. Bar A2 (seed 32831214) 58/60.
  B = 1,158 sources / 210,982 visible works: catalogue punctuation removed only (romanized, translated, renamed or
      unwitnessed names). Bar B (seed 32831213) 57/57 judged, 0 wrong (3 skipped: no page of the journal's own).

What it does, in ONE transaction (dry run by default, rolled back):
  for each CSV row (id, old_name, new_name): UPDATE sources SET display_name = new_name, alternate_titles += old_name
  (unless already there), updated_date = now() WHERE id = :id AND display_name = old_name AND override_timestamp IS
  NULL. override_timestamp is NOT set: a bulk clean like jobs/clean_source_names, so these records stay open to feed
  refreshes and auto-merges. A row is skipped (and listed in the receipt) when its name changed since 11 Dec, a curator
  override holds it, or another source now carries the new name (exact) or, for a key-changing rename, its key.
  Aborts if more than 5% of rows are skipped (the ground moved: look first).

Desk changes after the outside reviews (Gemini + GPT, 11 Dec 07:10-07:20 CT; #3283 README Log):
  C = 140 subtitle renames whose witness writes the main title in ALL CAPS ('AL-MASHADIR : Jurnal ...'): the main
      title keeps the catalogue's case, the subtitle is the witness's ('Al-Mashadir : Jurnal ...'); same walden key.
  D = 24 subtitle renames with a weak witness (< 5 works), a ' / ' or ' | ' joiner (parallel title or statement of
      responsibility) or catalogue apparatus ('Linguistische Studien / Akademie der ...'): written stripped only.
  R = 9 such rows with nothing to strip: left as they are.
  alternate_titles: the old name (closing mark stripped) is added only when the rename changes the walden key
  (subtitle / loose renames); a case- or punctuation-only rename adds no 'Next research.'-style alternate.
  revert: compare-and-swap on the after-state (display_name, alternate_titles, no curator override).
  Pre-image of every CSV row, read before the write: handoff/oxjob3283-isbd-names-2026-12-11-preimage.json.

Run on desk from the openalex-sources checkout, OUTSIDE the End 2 End window (05:00 UTC until the night publishes),
and by 18:30 CT to ride that night:
    cp ~/ox/oxjobs/working/journal-names-served-in-library-catalogue-form/work/oxjob3283-isbd-names-2026-12-11.py handoff/
    cp ~/ox/oxjobs/working/journal-names-served-in-library-catalogue-form/work/renames.csv handoff/oxjob3283-isbd-names-2026-12-11.csv
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3283-isbd-names-2026-12-11.py            # dry run
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3283-isbd-names-2026-12-11.py --execute
Receipt: handoff/oxjob3283-isbd-names-2026-12-11-receipt.json (before + after of every row written).
Revert: ... --revert [--execute]: display_name and alternate_titles back to the receipt's before-values, only on rows
that still hold the name this run wrote.
Live after the next Sources snapshot + End 2 End: 644,471 visible works served by these sources (663,928 with xpac;
669,192 works with any location on them) re-stamp the source name. Metric (#3283 metric_isbd_names.sql): S4404 sources
ending in catalogue punctuation 4,252 / 625,021 visible works -> 129 / 25,041 (127 held duplicates + 2 '...' titles).
"""
import csv
import json
import os
import re
import sys
import unicodedata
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
JOB = 3283
APPROVED = ("Jason's standing authority for data-bugs (charter plans/data-bugs.md rule 3: reversible, bar passed on a "
            "fresh sample, under the cap); sources ruling D5 (the venue's own site is the witness)")
CSV_PATH = os.path.join(HERE, "oxjob3283-isbd-names-2026-12-11.csv")
RECEIPT_PATH = os.path.join(HERE, "oxjob3283-isbd-names-2026-12-11-receipt.json")
EXPECT_ROWS = {"A": 3225, "B": 1158, "C": 140, "D": 24, "R": 9}   # rows per wave in the CSV (C, D, R: desk, after the outside reviews, 11 Dec)
# Waves written by this run. A = the new name is a witness's own form (Crossref / own site / DOAJ), bar A;
# B = catalogue punctuation removed only, bar B. Set by the bars in #3283's README Log; desk: do not widen it.
WAVES = {"A", "B", "C", "D"}
MAX_SKIP_SHARE = 0.05

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "mode": "revert" if REVERT else "apply", "job": JOB, "approved_by": APPROVED,
           "counts": {}, "skipped": [], "renames": [], "actions": []}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def key(s):
    """walden's name key: lowercase letters and digits only (CreateLocationsWithSources)."""
    return "".join(c for c in (s or "") if c.isalnum()).lower()


def strip_mark(s):
    """the closing catalogue mark off a name (the rule's step 1; initialisms and '...' titles kept)."""
    s = " ".join((s or "").split())
    if s.endswith("...") or re.search(r"(?:\b\w{1,2}\.){2,}$", s):
        return s
    if s.endswith(".."):
        return s[:-2].rstrip()
    return re.sub(r"\s*[=:/;,.]$", "", s).rstrip()


def fold(s):
    return " ".join(unicodedata.normalize("NFC", s or "").casefold().split())


def load_plan():
    with open(CSV_PATH, newline="", encoding="utf-8") as fh:
        allrows = list(csv.DictReader(fh))
    for wv, n in EXPECT_ROWS.items():
        assert sum(1 for r in allrows if r["wave"] == wv) == n, (wv, n)
    plan = [(int(r["id"]), r["old_name"], r["new_name"]) for r in allrows if r["wave"] in WAVES]
    receipt["waves"] = sorted(WAVES)
    assert len({p[0] for p in plan}) == len(plan), "duplicate ids in the CSV"
    for sid, old, new in plan:
        assert 4404000000 <= sid <= 4404999999, sid
        assert new and new.strip() == new and old != new, (sid, old, new)
        assert clean_control_chars(new, decode_mojibake=False) == new, (sid, new)
    return plan


def apply(conn):
    plan = load_plan()
    ids = [p[0] for p in plan]
    cur = {r.id: r for r in conn.execute(text(
        "SELECT id, display_name, alternate_titles, override_timestamp FROM sources WHERE id = ANY(:i) FOR UPDATE"),
        {"i": ids})}
    new_names = {p[2] for p in plan}
    new_keys = {key(p[2]) for p in plan if key(p[2]) != key(p[1])}
    # other sources that would share a new name (walden's exact tier) or a changed key (its key fallback)
    others = conn.execute(text("SELECT id, display_name FROM sources WHERE NOT (id = ANY(:i))"), {"i": ids}).fetchall()
    taken_name = {r.display_name: r.id for r in others if r.display_name in new_names}
    taken_key = {}
    for r in others:
        k = key(r.display_name)
        if k in new_keys:
            taken_key[k] = r.id
    todo = []
    for sid, old, new in plan:
        row = cur.get(sid)
        why = None
        if row is None:
            why = "missing (merged away or deleted)"
        elif row.override_timestamp is not None:
            why = "curator override holds the name"
        elif row.display_name != old:
            why = f"name changed since 11 Dec: {row.display_name!r}"
        elif new in taken_name:
            why = f"another source now carries the new name: S{taken_name[new]}"
        elif key(new) != key(old) and key(new) in taken_key:
            why = f"another source now carries the new name key: S{taken_key[key(new)]}"
        if why:
            receipt["skipped"].append({"id": sid, "old": old, "new": new, "why": why})
        else:
            todo.append((sid, old, new, row))
    skipped = len(receipt["skipped"])
    log(f"plan {len(plan)}, to write {len(todo)}, skipped {skipped}")
    assert skipped <= MAX_SKIP_SHARE * len(plan), f"{skipped} skipped (> 5%): the registry moved since 11 Dec, look first"

    n_alt = 0
    for sid, old, new, row in todo:
        alts = list(row.alternate_titles or [])
        have = {fold(t) for t in alts} | {fold(new)}
        old_alt = strip_mark(old)
        new_alts = alts + ([old_alt] if key(old) != key(new) and old_alt and fold(old_alt) not in have else [])
        n_alt += len(new_alts) > len(alts)
        n = conn.execute(text(
            "UPDATE sources SET display_name = :new, alternate_titles = CAST(:alts AS JSONB), updated_date = now() "
            "WHERE id = :id AND display_name = :old AND override_timestamp IS NULL"),
            {"new": new, "alts": json.dumps(new_alts, ensure_ascii=False), "id": sid, "old": old}).rowcount
        assert n == 1, f"guard: S{sid} hit {n} rows"
        receipt["renames"].append({"id": sid, "before": {"display_name": old, "alternate_titles": alts},
                                   "after": {"display_name": new, "alternate_titles": new_alts}})
    receipt["counts"] = {"planned": len(plan), "written": len(todo), "skipped": skipped, "alt_title_added": n_alt}
    log(f"renamed {len(todo)} sources; old name added to alternate_titles on {n_alt}")
    # spot check
    for sid, old, new, _ in todo[:5]:
        got = conn.execute(text("SELECT display_name FROM sources WHERE id = :id"), {"id": sid}).scalar()
        assert got == new, (sid, got, new)
        log(f"  S{sid}: {old!r} -> {got!r}")


def revert(conn):
    with open(RECEIPT_PATH, encoding="utf-8") as fh:
        r = json.load(fh)
    assert r.get("mode") == "apply" and r.get("execute"), "receipt is not an executed apply"
    back = held = 0
    for rn in r["renames"]:
        n = conn.execute(text(
            "UPDATE sources SET display_name = :old, alternate_titles = CAST(:alts AS JSONB), updated_date = now() "
            "WHERE id = :id AND display_name = :new AND override_timestamp IS NULL "
            "AND alternate_titles = CAST(:after_alts AS JSONB)"),
            {"old": rn["before"]["display_name"], "new": rn["after"]["display_name"], "id": rn["id"],
             "alts": json.dumps(rn["before"]["alternate_titles"], ensure_ascii=False),
             "after_alts": json.dumps(rn["after"]["alternate_titles"], ensure_ascii=False)}).rowcount
        if n == 1:
            back += 1
        else:
            held += 1
            receipt["skipped"].append({"id": rn["id"], "why": "changed since the write (name, alternates or override): left as it is"})
    receipt["counts"] = {"reverted": back, "left": held}
    log(f"reverted {back}; left {held} (changed since the write)")


def main():
    try:
        with engine.begin() as conn:
            if REVERT:
                revert(conn)
            else:
                assert not os.path.exists(RECEIPT_PATH), "an executed receipt exists already: refusing to run twice"
                apply(conn)
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
        path = RECEIPT_PATH.replace("-receipt.json", "-revert-receipt.json") if REVERT else RECEIPT_PATH
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(receipt, fh, ensure_ascii=False, indent=1, default=str)
        print("receipt:", path)
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps({k: v for k, v in receipt.items() if k != "renames"}, ensure_ascii=False, default=str)[:4000])


if __name__ == "__main__":
    main()
