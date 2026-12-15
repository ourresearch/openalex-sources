"""Journal names that lost their punctuation, wave 1 (apostrophes): 976 sources take back the punctuation their own
works print (oxjob #3431, 14 Dec 2026).

Why: Crossref's /journals list strips punctuation ('Alzheimer s & Dementia', 'Annales d Endocrinologie') and
openalex-sources minted / refreshed these names from it (jobs/crossref_journals.py -> sync_crossref_journals.py ->
sources_lib.enrich_journal / mint_source). The journals' own works print the title whole: their Crossref
container-title "Alzheimer's &amp; Dementia".

The rule (built off desk in #3431, table openalex.oxlane.oxjob3431_plan, CSV handoff/oxjob3431-punct-w1-2026-12-14.csv):
  the new name keeps every letter and digit of the registry's name, and its case; only the punctuation and spacing
  between them come from the commonest container-title of the source's Crossref-led works (carried by at least half
  of them, not tied), gap by gap, and only where that ADDS punctuation (a gap that would lose a registry mark holds
  the whole row). Apostrophe forms become the ASCII ' ; ' : ' becomes ': '. Letters identical on every row, checked
  in SQL (case-sensitive) and again here.
  Out: sources with a curator override or any users-api curation (14 Dec 04:00 CT: 1,021 sources, all is_oa /
  oa_flip_year), sources whose works disagree on the title, and four walden name-tier guards (CreateLocationsWithSources
  matches ISSN-less locations by exact unique display_name, then late by the letters+digits key): a new name that is
  another source's name or another rename's; a key another source shares while locations link by the exact old name;
  exact-name links (MAG copies) that a URL / DOI-prefix tier would take before the key fallback; other locations that
  would take the new name. Held: 94 apostrophe sources; after bar 1, 5 more: 3 with a space around an elision apostrophe
  ("EMC - Médecine d 'urgence", Crossref's own typo) and 2 with an odd '' (an opening quote whose closing mark the
  rule leaves off).
Wave 1 = 976 sources whose new name adds an apostrophe; 737,785 works carry them on some location.
Bar (#3431 README Log, evidence/bar1_verdicts_part*.json): fresh seeded 200 (seed 34311214), blind judges against the
journal's own site / PubMed J_Medline / ISSN portal: see the README for the result before running.

What it does, in ONE transaction (dry run by default, rolled back):
  pre-image of every CSV row (handoff/oxjob3431-punct-w1-2026-12-14-preimage.json), then for each row
  UPDATE sources SET display_name = new_name, updated_date = now()
  WHERE id = :id AND display_name = old_name AND override_timestamp IS NULL.
  alternate_titles are not touched (the walden key does not change, and 'Alzheimer s & Dementia' is no name).
  override_timestamp is NOT set (a bulk clean, like jobs/clean_source_names and #3283).
  A row is skipped (listed in the receipt) when its name changed since 14 Dec, a curator override holds it, or another
  source now carries the new name exactly. Aborts if more than 5% of rows are skipped (the ground moved: look first).

Run on desk from the openalex-sources checkout, OUTSIDE the End 2 End window (05:00 UTC until the night publishes),
and by 18:30 CT to ride that night:
    cp ~/ox/oxjobs/working/journal-names-lost-their-punctuation/work/oxjob3431-punct-w1-2026-12-14.py.txt handoff/oxjob3431-punct-w1-2026-12-14.py
    cp ~/ox/oxjobs/working/journal-names-lost-their-punctuation/work/oxjob3431-punct-w1-2026-12-14.csv handoff/
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3431-punct-w1-2026-12-14.py            # dry run
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3431-punct-w1-2026-12-14.py --execute
Receipt: handoff/oxjob3431-punct-w1-2026-12-14-receipt.json (before + after of every row written).
Revert: ... --revert [--execute]: display_name back to the receipt's before-value, only on rows that still hold the
name this run wrote and no override.
"""
import csv
import json
import os
import sys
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
            "fresh sample, under the cap); right = the publisher's own deposit (charter 'What right means' 2026-10-26)")
BASE = os.path.join(HERE, "oxjob3431-punct-w1-2026-12-14")
CSV_PATH = BASE + ".csv"
RECEIPT_PATH = BASE + "-receipt.json"
PREIMAGE_PATH = BASE + "-preimage.json"
EXPECT_ROWS = {"1": 974}   # 981 less 5 held after bar 1: 3 with a space around an elision apostrophe ("d 'urgence"), 2 with an odd '';
# less 2 held 15 Dec after GPT's review (#1857 desk pass): S4210181225 (bar 1 judged its '. ' joiner wrong: the site prints ': '),
# S4210175035 (its old name is shared with S4210198529, a different journal, which would become the unique exact-name holder)
WAVES = {"1"}
MAX_SKIP_SHARE = 0.05

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "mode": "revert" if REVERT else "apply", "job": JOB, "approved_by": APPROVED,
           "counts": {}, "skipped": [], "renames": [], "actions": []}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def letters(s):
    """every letter and digit, case kept: the change may touch nothing else."""
    return "".join(c for c in (s or "") if c.isalnum())


def load_plan():
    with open(CSV_PATH, newline="", encoding="utf-8") as fh:
        allrows = list(csv.DictReader(fh))
    for wv, n in EXPECT_ROWS.items():
        assert sum(1 for r in allrows if r["wave"] == wv) == n, (wv, n)
    plan = [(int(r["id"]), r["old_name"], r["new_name"]) for r in allrows if r["wave"] in WAVES]
    receipt["waves"] = sorted(WAVES)
    assert len({p[0] for p in plan}) == len(plan), "duplicate ids in the CSV"
    assert len({p[2] for p in plan}) == len(plan), "two rows share a new name"
    for sid, old, new in plan:
        assert new and new.strip() == new and old != new, (sid, old, new)
        assert letters(new) == letters(old), ("letters changed", sid, old, new)
        assert "'" in new, ("wave 1 adds an apostrophe", sid, new)
        assert clean_control_chars(new, decode_mojibake=False) == new, (sid, new)
    return plan


def apply(conn):
    plan = load_plan()
    ids = [p[0] for p in plan]
    cur = {r.id: r for r in conn.execute(text(
        "SELECT id, display_name, alternate_titles, override_timestamp, updated_date FROM sources "
        "WHERE id = ANY(:i) FOR UPDATE"), {"i": ids})}
    with open(PREIMAGE_PATH, "w", encoding="utf-8") as fh:
        json.dump([{"id": r.id, "display_name": r.display_name, "alternate_titles": r.alternate_titles,
                    "override_timestamp": r.override_timestamp, "updated_date": r.updated_date}
                   for r in cur.values()], fh, ensure_ascii=False, indent=0, default=str)
    log(f"pre-image of {len(cur)} rows: {PREIMAGE_PATH}")
    new_names = {p[2] for p in plan}
    # every current holder of a new name, planned rows included (GPT's review 15 Dec: a planned row that is skipped could
    # hold another row's new name); a row is only allowed to "collide" with itself
    taken = {}
    for r in conn.execute(text("SELECT id, display_name FROM sources WHERE display_name = ANY(:n)"), {"n": list(new_names)}):
        taken.setdefault(r.display_name, set()).add(r.id)
    todo = []
    for sid, old, new in plan:
        row = cur.get(sid)
        why = None
        if row is None:
            why = "missing (merged away or deleted)"
        elif row.override_timestamp is not None:
            why = "curator override holds the name"
        elif row.display_name != old:
            why = f"name changed since 14 Dec: {row.display_name!r}"
        elif taken.get(new, set()) - {sid}:
            why = f"another source now carries the new name: {sorted(taken[new] - {sid})}"
        if why:
            receipt["skipped"].append({"id": sid, "old": old, "new": new, "why": why})
        else:
            todo.append((sid, old, new))
    skipped = len(receipt["skipped"])
    log(f"plan {len(plan)}, to write {len(todo)}, skipped {skipped}")
    assert skipped <= MAX_SKIP_SHARE * len(plan), f"{skipped} skipped (> 5%): the registry moved since 14 Dec, look first"

    for sid, old, new in todo:
        n = conn.execute(text(
            "UPDATE sources SET display_name = :new, updated_date = now() "
            "WHERE id = :id AND display_name = :old AND override_timestamp IS NULL"),
            {"new": new, "id": sid, "old": old}).rowcount
        assert n == 1, f"guard: S{sid} hit {n} rows"
        receipt["renames"].append({"id": sid, "before": {"display_name": old}, "after": {"display_name": new}})
    receipt["counts"] = {"planned": len(plan), "written": len(todo), "skipped": skipped}
    log(f"renamed {len(todo)} sources")
    for sid, old, new in todo[:5]:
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
            "UPDATE sources SET display_name = :old, updated_date = now() "
            "WHERE id = :id AND display_name = :new AND override_timestamp IS NULL"),
            {"old": rn["before"]["display_name"], "new": rn["after"]["display_name"], "id": rn["id"]}).rowcount
        if n == 1:
            back += 1
        else:
            held += 1
            receipt["skipped"].append({"id": rn["id"], "why": "changed since the write (name or override): left as it is"})
    receipt["counts"] = {"reverted": back, "left": held}
    log(f"reverted {back}; left {held} (changed since the write)")


def main():
    try:
        with engine.begin() as conn:
            if REVERT:   # a second revert would overwrite the first one's receipt (Gemini's review 15 Dec)
                assert not os.path.exists(RECEIPT_PATH.replace("-receipt.json", "-revert-receipt.json")), "reverted already"
                revert(conn)
            else:
                assert not os.path.exists(RECEIPT_PATH), "an executed receipt exists already: refusing to run twice"
                apply(conn)
            if not EXECUTE:
                raise DryRun()
            if not REVERT:   # GPT's review 15 Dec: a prepared receipt on disk BEFORE the commit, so a kill between the commit
                # and the final write still leaves the revert its input (the revert is a compare-and-swap, so a receipt
                # for a commit that never happened reverts nothing)
                with open(RECEIPT_PATH, "w", encoding="utf-8") as fh:
                    json.dump(dict(receipt, actions=receipt["actions"] + ["PREPARED (commit next)"]), fh,
                              ensure_ascii=False, indent=1, default=str)
        receipt["actions"].append("COMMITTED")
        path = RECEIPT_PATH.replace("-receipt.json", "-revert-receipt.json") if REVERT else RECEIPT_PATH
        with open(path, "w", encoding="utf-8") as fh:   # the receipt first: it is the revert's input
            json.dump(receipt, fh, ensure_ascii=False, indent=1, default=str)
        print("COMMITTED", flush=True)
        print("receipt:", path)
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps({k: v for k, v in receipt.items() if k != "renames"}, ensure_ascii=False, default=str)[:4000])


if __name__ == "__main__":
    main()
