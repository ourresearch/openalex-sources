"""Journal and book-series names in library-catalogue case: sources take the letter case their own works' Crossref
deposits print, as 'Lecture notes in computer science' -> 'Lecture Notes in Computer Science' and 'PLANT PHYSIOLOGY' ->
'Plant Physiology' (oxjob #3764, off-desk lane, 20 Dec 2026). CASE ONLY: every character keeps its place, only the case
of letters changes (new.lower() == old.lower()). Port of #3431's final wave script (desk's wave-2 script after both
outside reviews, 16 Dec, and its 3b port): same set-based compare-and-swap, case-insensitive live guards, CSV SHA-256
pin, atomic receipts, second-revert guard. Only the CSV, the waves and the case asserts differ.

Why: the names are ISSN key titles (catalogue case), and openalex-sources' Crossref sync skips any source that already
holds its ISSNs, so no refresh ever cased them. Right = the publisher's own printed name (charter 'What right means',
2026-10-26; #3283's catalogue-form rule, done 12 Dec).
Rule (#3764 work/py/case_rule.py.txt, plan.py.txt): the source's commonest Crossref container-title (>= half its
Crossref-led works, >= 5 works) has the same letters+digits case-insensitively; the new name takes its case letter by
letter. Waves (CSV column wave), each with its own pre-registered bar (#3764 README Log):
  allcaps (489) = ALL-CAPS names; a second witness (the journal's own article pages' citation_journal_title or DOAJ)
    prints the new case and none prints another. Bar seed 37641221: 198 RIGHT / 2 WRONG / 0 WORSE of 200.
  enb (3,980) = English book series in catalogue sentence case that the title only raises (no capital lowered, no small
    word or camel-case capital, no word turned to ALL CAPS), with no page witness. Bar seed 37641227 (judge v3):
    199 RIGHT / 1 WRONG / 0 WORSE of 200.
Held before the bars (#3764 evidence/holds_2026-12-20.tsv, work/en_recut3_2026-12-20.json): overrides, #3431's pending
punctuation waves, names another source carries in some case, walden name-tier risks, NFD names, no witness; and the
tiers whose bars failed (English journals with a page witness, other-language sentence case).
Bars: see the README for the results BEFORE running. WAVES below lists only the waves whose bar passed.
BEFORE the write, the same day: desk INSERTs the renamed sources' MAG exact-name copies into
openalex.sources.renamed_source_mag_copies (#3764 PLAN Handoff, For desk), so walden's #2578 cell keeps them.

What it does, in ONE transaction (dry run by default, rolled back): pre-image of every CSV row, then one
  UPDATE sources SET display_name = new_name, updated_date = now()
  WHERE id = :id AND display_name = old_name AND override_timestamp IS NULL   (set-based, RETURNING, locks in id order)
  alternate_titles and override_timestamp are not touched. A row is skipped (listed in the receipt) when its name changed
  since 20 Dec, a curator override holds it, or another source carries the name in any case. Aborts if more than 5% of
  rows are skipped.

Run on desk from the openalex-sources checkout, OUTSIDE the End 2 End window (05:00 UTC until the night publishes),
and by 18:30 CT to ride that night:
    cp ~/ox/oxjobs/working/journal-names-in-catalogue-case/work/oxjob3764-case-2026-12-20.py.txt handoff/oxjob3764-case-2026-12-20.py
    cp ~/ox/oxjobs/working/journal-names-in-catalogue-case/work/oxjob3764-case-2026-12-20.csv handoff/
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3764-case-2026-12-20.py            # dry run
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3764-case-2026-12-20.py --execute
Receipt: handoff/oxjob3764-case-2026-12-20-receipt.json (before + after of every row written).
Revert: ... --revert [--execute]: display_name back to the receipt's before-value, only on rows that still hold the
name this run wrote and no override.
"""
import csv
import hashlib
import json
import os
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
JOB = 3764
APPROVED = ("Jason's standing authority for data-bugs (charter plans/data-bugs.md rule 3: reversible, bar passed on a "
            "fresh sample, under the cap); right = the publisher's own deposit (charter 'What right means' 2026-10-26)")
BASE = os.path.join(HERE, "oxjob3764-case-2026-12-20")
CSV_PATH = BASE + ".csv"
RECEIPT_PATH = BASE + "-receipt.json"
PREIMAGE_PATH = BASE + "-preimage.json"
EXPECT_ROWS = {"allcaps": 489, "enb": 3980}
# Desk apply lane 20 Dec 04:30 CT, after both outside reviews (Gemini 4 Neon + GPT-6.3 Astra: FIX FIRST): allcaps only.
# enb waits for a lane: both reviews read its bar's WORSE on the touched letters, where 'Acta Germanica iuvenum' ->
# 'Acta Germanica Iuvenum' (S4220651546; the Szeged pages print 'Acta germanica iuvenum') is a WORSE and the 0-WORSE
# line fails; also Latin/German series in the English test and 35% of its draws skipped (PLAN Handoff).
WAVES = {"allcaps"}
# The holds were taken out of the CSV before the bars were drawn (#3764 evidence/holds_2026-12-20.tsv). A row the outside
# reviews ask to hold goes here (its id must be in the CSV, in WAVES), and EXPECT_PLAN follows.
HOLD = {4210179028,   # bar WRONG: the journal's pages print 'Sport- és Egészségtudományi Füzetek'
        4210210187,   # bar WRONG: the pages print 'Jurnal Pijar MIPA' (and a minority citation_journal_title does too)
        4210193170,   # a minority citation_journal_title prints another case: 'AL-TANZIM: Jurnal Manajemen Pendidikan Islam'
        4210221223}   # a minority citation_journal_title prints another case: '... Media Pengabdian Kepada Masyarakat'
# (GPT: plan.py checked only the commonest citation_journal_title; desk re-checked every title in
# openalex.oxlane.oxjob3764_witness_meta for all 489 allcaps rows: these 3 have one that does not agree.)
# enb's S4210240992 'Ope\u202a\u202a\u202aning eyes' (U+202A marks) leaves with the enb wave.
EXPECT_PLAN = sum(EXPECT_ROWS[w] for w in WAVES) - len(HOLD)   # 485
CSV_SHA256 = "0c366e26fac7356eb3adacc8e7f9edb085c3c3b27bea6d1d73eea5a270b33a53"   # the 20 Dec lane's CSV, 4,470 lines
MAX_SKIP_SHARE = 0.05

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "mode": "revert" if REVERT else "apply", "job": JOB, "approved_by": APPROVED,
           "counts": {}, "skipped": [], "renames": [], "actions": []}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def case_only(old, new):
    """same length, every non-letter identical in place, every letter the same letter (case may differ)."""
    if len(old) != len(new) or old == new:
        return False
    for a, b in zip(old, new):
        if a == b:
            continue
        if not (a.isalpha() and b.isalpha() and a.lower() == b.lower() and len(a.lower()) == 1 and len(b.lower()) == 1):
            return False
    return True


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
    # no rename chain is possible: every row's old and new names are the same name case-insensitively, and no two rows
    # share one in any case (both asserts above)
    for sid, old, new in plan:
        assert new.strip() and old.strip(), (sid, old, new)   # an edge space the registry name has stays (case only)
        assert case_only(old, new), ("case only: every character in place, letters may change case only", sid, old, new)
        assert new.lower() == old.lower() and unicodedata.normalize("NFC", old) == old, (sid, old, new)
        assert unicodedata.normalize("NFC", new) == new, ("new name not NFC", sid, new)   # both reviews 20 Dec
        assert any(c.isupper() for c in new) and any(c.islower() for c in new), ("normal case", sid, new)
        assert clean_control_chars(new, decode_mojibake=False) == new, (sid, new)
        assert not any(unicodedata.category(c) in ("Cf", "Cc") for c in new), ("format or control character", sid, new)
    receipt["csv_sha256"] = CSV_SHA256
    return plan


def apply(conn):
    plan = load_plan()
    ids = [p[0] for p in plan]
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))   # a contested row fails the run fast (Gemini 16 Dec)
    cur = {r.id: r for r in conn.execute(text(
        "SELECT id, display_name, alternate_titles, override_timestamp, updated_date FROM sources "
        "WHERE id = ANY(:i) ORDER BY id FOR UPDATE"), {"i": ids})}
    write_json_atomic(PREIMAGE_PATH, [{"id": r.id, "display_name": r.display_name, "alternate_titles": r.alternate_titles,
                                       "override_timestamp": r.override_timestamp, "updated_date": r.updated_date}
                                      for r in cur.values()])
    log(f"pre-image of {len(cur)} rows: {PREIMAGE_PATH}")
    # every current holder of a new name in ANY case, planned rows included (GPT's review 15 Dec: a planned row that is
    # skipped could hold another row's new name; both reviews 16 Dec: walden's exact tier may fold case); a row is only
    # allowed to "collide" with itself
    taken = {}
    for r in conn.execute(text("SELECT id, lower(display_name) AS n FROM sources WHERE lower(display_name) = ANY(:n)"),
                          {"n": [p[2].lower() for p in plan]}):
        taken.setdefault(r.n, set()).add(r.id)
    # every holder of an old name in ANY case: if another source carries it, renaming this one would make that one the
    # unique exact-name holder for walden's ISSN-less copies (the reason for the first 12 holds; GPT 16 Dec: re-check live)
    shared = {}
    for r in conn.execute(text("SELECT id, lower(display_name) AS n FROM sources WHERE lower(display_name) = ANY(:o)"),
                          {"o": [p[1].lower() for p in plan]}):
        shared.setdefault(r.n, set()).add(r.id)
    todo = []
    for sid, old, new in plan:
        row = cur.get(sid)
        why = None
        if row is None:
            why = "missing (merged away or deleted)"
        elif row.override_timestamp is not None:
            why = "curator override holds the name"
        elif row.display_name != old:
            why = f"name changed since 20 Dec: {row.display_name!r}"
        elif taken.get(new.lower(), set()) - {sid}:
            why = f"another source now carries the new name (any case): {sorted(taken[new.lower()] - {sid})}"
        elif shared.get(old.lower(), set()) - {sid}:
            why = f"another source carries the old name (any case): {sorted(shared[old.lower()] - {sid})}"
        if why:
            receipt["skipped"].append({"id": sid, "old": old, "new": new, "why": why})
        else:
            todo.append((sid, old, new))
    skipped = len(receipt["skipped"])
    log(f"plan {len(plan)}, to write {len(todo)}, skipped {skipped}")
    assert skipped <= MAX_SKIP_SHARE * len(plan), f"{skipped} skipped (> 5%): the registry moved since 20 Dec, look first"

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
    assert r.get("mode") == "apply" and r.get("execute"), "receipt is not an executed apply"
    assert len({rn["id"] for rn in r["renames"]}) == len(r["renames"]), "duplicate ids in the receipt"
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    rns = sorted(r["renames"], key=lambda rn: rn["id"])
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
    back, held = len(done), len(rns) - len(done)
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
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps({k: v for k, v in receipt.items() if k != "renames"}, ensure_ascii=False, default=str)[:4000])


if __name__ == "__main__":
    main()
