"""Journal names that lost their punctuation, wave 3c (commas with a second witness): 1,508 sources take back the
commas their own works print AND a second, non-Crossref witness prints, as 'Peace Economics, Peace Science and Public
Policy' (oxjob #3431, off-desk lane for wake 3431-1220-0900, 20 Dec 2026). Port of the wave-3b script (itself a port of
desk's final wave-2 script, handoff/oxjob3431-punct-w2-2026-12-14.py, 16 Dec, after both outside reviews): same
set-based compare-and-swap, case-insensitive live guards on new and old names, CSV SHA-256 pin, atomic receipts,
second-revert guard, 'commas only, no mark removed' asserts. Only the CSV, the wave and its counts differ.

Why and the rule: as wave 2's docstring (Crossref's /journals list strips punctuation; the new name keeps every letter,
digit and the case of the registry name, and takes only the punctuation and spacing its works' commonest Crossref
container-title prints, where that ADDS punctuation).
Wave 3c = the comma rows of every class in openalex.oxlane.oxjob3431_plan (held IS NULL; walden name-tier holds
  applied; new name adds a comma, no colon or apostrophe count changes; #3431 work/sql/w3c_rows.sql.txt): 4,333
  sources, less 325 held (#3431 evidence/w3c_holds_2026-12-20.tsv: any other added mark, tot = 1, old name another
  source carries in any case, WRONG in bars 3/3a/3b, case twins, a new name taken, spacing, year range / issue / ISSN
  in the name) = 4,008, kept where a second witness agrees (#3431 work/py/second_witness.py.txt judge() == 'agree':
  a homepage span, J_Medline or NLM Catalog title with the same letters prints a comma in every gap the new name adds
  one, and none lacks one): 1,508 sources / 816,216 works with the source on any location (CSV
  handoff/oxjob3431-punct-w3c-2026-12-20.csv). Bars 3a (150/13) and 3b (195/5) FAILED on Crossref-only comma rows.
Bar: #3431 README Log, bar 3c (seed 34311224): see the README for the result BEFORE running. Do not run unless it passed.
Bar 3c as judged: 199/1 (draw 40 WRONG on its <title> tag); desk adjudication 20 Dec (evidence/bar3c_desk_adjudication_
  2026-12-20.txt, both outside reviews): the masthead decides, 200/0, passed. 8 rows held after the reviews (HOLD):
  1,500 sources / 813,699 works.

What it does, in ONE transaction (dry run by default, rolled back): pre-image of every CSV row, then one
  UPDATE sources SET display_name = new_name, updated_date = now()
  WHERE id = :id AND display_name = old_name AND override_timestamp IS NULL   (set-based, RETURNING, locks in id order)
  alternate_titles and override_timestamp are not touched. A row is skipped (listed in the receipt) when its name changed
  since 20 Dec, a curator override holds it, another source carries the new name or the old name in any case. Aborts
  if more than 5% of rows are skipped.

Run on desk from the openalex-sources checkout, OUTSIDE the End 2 End window (05:00 UTC until the night publishes),
and by 18:30 CT to ride that night:
    cp ~/ox/oxjobs/working/journal-names-lost-their-punctuation/work/oxjob3431-punct-w3c-2026-12-20.py.txt handoff/oxjob3431-punct-w3c-2026-12-20.py
    cp ~/ox/oxjobs/working/journal-names-lost-their-punctuation/work/oxjob3431-punct-w3c-2026-12-20.csv handoff/
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3431-punct-w3c-2026-12-20.py            # dry run
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3431-punct-w3c-2026-12-20.py --execute
Receipt: handoff/oxjob3431-punct-w3c-2026-12-20-receipt.json (before + after of every row written).
Revert: ... --revert [--execute]: display_name back to the receipt's before-value, only on rows that still hold the
name this run wrote and no override.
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
            "fresh sample, under the cap); right = the publisher's own deposit (charter 'What right means' 2026-10-26); bar 3c adjudicated: #3431 "
            "evidence/bar3c_desk_adjudication_2026-12-20.txt")
BASE = os.path.join(HERE, "oxjob3431-punct-w3c-2026-12-20")
CSV_PATH = BASE + ".csv"
RECEIPT_PATH = BASE + "-receipt.json"
PREIMAGE_PATH = BASE + "-preimage.json"
EXPECT_ROWS = {"3c": 1508}
WAVES = {"3c"}
# The holds were taken out of the CSV before the bar was drawn (#3431 evidence/w3c_holds_2026-12-20.tsv, and the rows without an agreeing second witness). A row the
# outside reviews ask to hold goes here (its id must be in the CSV), and EXPECT_PLAN follows.
# Desk, 20 Dec 2026 ~09:45 CT, after Gemini 4 Neon + GPT-6.3 Astra (both FIX FIRST; #3431 evidence/review_*_w3c_2026-12-20.md):
HOLD = {
    4210168239,   # 'Herz-,Thorax-': drops the space after the comma (both reviewers, blocker)
    5407049325,   # 'Journal of Management, and Development Research': lone comma before 'and' (both)
    5407052477,   # '... Mathematics, and Science Education': lone comma before 'and' (both)
    4210173246,   # 'Rudarski radovi, Bor': bar 3c draw 61, the publisher's PDF omits 'Bor' (both)
    7407059643,   # bar 3c draw 122: the about page prints the name with and without the comma (GPT)
    4387290381,   # '... Yearbook of [year]': template placeholder in the name (GPT; Gemini: flag)
    5407052474,   # 'JOURNAL OF SOCIAL, JUSTICE AND POLICY': splits 'social justice' (GPT)
    7407063051,   # '..., Inc': a corporate name, not a journal title (GPT; Gemini: flag)
}
EXPECT_PLAN = 1508 - len(HOLD)
CSV_SHA256 = "8e48e934ab2e3e21a1038079fccb87dd9c7a42017259cf8593c0418eef5dc931"   # the 20 Dec lane's CSV, 1,509 lines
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
    for sid, old, new in plan:
        assert new and new.strip() == new and old != new, (sid, old, new)
        assert letters(new) == letters(old), ("letters changed", sid, old, new)
        assert new.count(",") > old.count(","), ("wave 3c adds a comma", sid, new)
        added = Counter(c for c in new if not c.isalnum() and c != " ") - Counter(c for c in old if not c.isalnum() and c != " ")
        assert set(added) == {","}, ("wave 3c adds commas and nothing else", sid, old, new)
        removed = Counter(c for c in old if not c.isalnum()) - Counter(c for c in new if not c.isalnum())
        assert all(c.isspace() for c in removed), ("wave 3c removes no mark (whitespace only)", sid, old, new)
        assert clean_control_chars(new, decode_mojibake=False) == new, (sid, new)
        for pat in (" ,", " .", " ;", " :", "  ", "\u00a0"):   # no spacing anomaly the name did not have (Gemini 16 Dec)
            assert new.count(pat) <= old.count(pat), ("spacing", sid, new)
        # both reviewers, 20 Dec: a new comma keeps a space after it, and the commas are the whole change
        assert len(re.findall(r",\S", new)) <= len(re.findall(r",\S", old)), ("missing space after comma", sid, new)
        assert " ".join(new.replace(",", "").split()) == " ".join(old.replace(",", "").split()), ("not old + commas", sid, old, new)
        # GPT re-review, 20 Dec: insertion only; every character of the old name kept in place, a comma only before a space
        assert re.fullmatch(re.escape(old).replace(r"\ ", r",? "), new), ("not solely comma insertions at spaces", sid, old, new)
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
