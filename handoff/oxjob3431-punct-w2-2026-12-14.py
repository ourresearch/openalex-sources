"""Journal names that lost their punctuation, wave 2 (colons): 10,417 sources take back the punctuation their own
works print (oxjob #3431, 14 Dec 2026; 167 of the CSV's 10,584 held, desk 16 Dec after both outside reviews).

Why: Crossref's /journals list strips punctuation ('Alzheimer s & Dementia', 'Annales d Endocrinologie') and
openalex-sources minted / refreshed these names from it (jobs/crossref_journals.py -> sync_crossref_journals.py ->
sources_lib.enrich_journal / mint_source). The journals' own works print the title whole: their Crossref
container-title "Alzheimer's &amp; Dementia".

The rule (built off desk in #3431, table openalex.oxlane.oxjob3431_plan, CSV handoff/oxjob3431-punct-w2-2026-12-14.csv):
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
Wave 2 = 10,586 sources whose new name adds a colon and no apostrophe (wave 1 took those); 3,691,737 works carry
  them on some location. Same rule, holds and guards as wave 1 (no row with a space around an elision apostrophe or
  an odd ''). Held for walden name tiers in this class: 256 (156 URL/DOI-tier fallthrough, 71 name collisions inside
  or outside the set, 19 would take other locations, 9 shared key, 1 book/other).
Bar (#3431 README Log, evidence/bar2_verdicts_part*.json): fresh seeded 200 (seed 34311215), blind judges against the
journal's own site / PubMed J_Medline / ISSN portal: see the README for the result before running.

What it does, in ONE transaction (dry run by default, rolled back):
  pre-image of every CSV row (handoff/oxjob3431-punct-w2-2026-12-14-preimage.json), then for each row
  UPDATE sources SET display_name = new_name, updated_date = now()
  WHERE id = :id AND display_name = old_name AND override_timestamp IS NULL.
  alternate_titles are not touched (the walden key does not change, and 'Alzheimer s & Dementia' is no name).
  override_timestamp is NOT set (a bulk clean, like jobs/clean_source_names and #3283).
  A row is skipped (listed in the receipt) when its name changed since 14 Dec, a curator override holds it, or another
  source now carries the new name exactly. Aborts if more than 5% of rows are skipped (the ground moved: look first).

Run on desk from the openalex-sources checkout, OUTSIDE the End 2 End window (05:00 UTC until the night publishes),
and by 18:30 CT to ride that night:
    cp ~/ox/oxjobs/working/journal-names-lost-their-punctuation/work/oxjob3431-punct-w2-2026-12-14.py.txt handoff/oxjob3431-punct-w2-2026-12-14.py
    cp ~/ox/oxjobs/working/journal-names-lost-their-punctuation/work/oxjob3431-punct-w2-2026-12-14.csv handoff/
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3431-punct-w2-2026-12-14.py            # dry run
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3431-punct-w2-2026-12-14.py --execute
Receipt: handoff/oxjob3431-punct-w2-2026-12-14-receipt.json (before + after of every row written).

Desk changes 16 Dec 2026 after both outside reviews (#3431 work/review_gemini_w2_2026-12-16.md, review_gpt_w2_...):
  * 154 more rows held (HOLD_REVIEW_16DEC, HOLD_PAIRS_16DEC; evidence/w2_holds_review_2026-12-16.tsv): the 125 rows
    whose name rests on a single Crossref deposit (tot = 1: test deposits and article titles among them), 5 that also
    rewrite an apostrophe form (` or curly), the 5 Cherkasy University Bulletin series (bar 2: the site prints '. '),
    2 more bar-2 WRONG rows (Enliven, Zeitschrift fuer Immunitaetsforschung), 2 whose name carries an issue or ISSN,
    and 15 rows whose old name another planned row carries in another case (a pair must move together; held).
  * one set-based UPDATE ... FROM unnest(...) RETURNING id (same compare-and-swap per row) instead of 10K round
    trips: row locks held for seconds, not ~9 minutes; lock_timeout 10 s; locks taken in id order.
  * live guards case-insensitive: a new name another source carries in any case, or an old name another source
    carries in any case (the reason for the first 12 holds), skips the row.
  * the CSV is pinned by SHA-256; receipts are written atomically (tmp + fsync + rename), so a kill during the final
    write cannot leave an empty receipt.
Revert: ... --revert [--execute]: display_name back to the receipt's before-value, only on rows that still hold the
name this run wrote and no override.
"""
import csv
import hashlib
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
BASE = os.path.join(HERE, "oxjob3431-punct-w2-2026-12-14")
CSV_PATH = BASE + ".csv"
RECEIPT_PATH = BASE + "-receipt.json"
PREIMAGE_PATH = BASE + "-preimage.json"
EXPECT_ROWS = {"2": 10584}   # 10,586 less 2 held after bar 2: Crossref's " . Part A" joiner (a space before the period)
WAVES = {"2"}
# Held 16 Dec (off-desk lane for #3431, evidence/w2_holds_2026-12-16.tsv), the checks desk ran for wave 1 on 15 Dec:
# 12 rows whose stripped old name another source also carries (7 exact, 5 differing only in case), which would become
# the unique exact-name holder for walden's ISSN-less copies (S4210175035's reason in wave 1; Gemini's review item 3),
# and 1 whose new name another source carries already (S4387278940; S4363608397 holds it).
HOLD = {4387278940, 4210172860, 4210176291, 4210183600, 4210184666, 4210199890, 4210202786, 4210238365, 4387280020,
        4387282700, 4387284801, 4387998030, 5406996684}
HOLD_REVIEW_16DEC = {
    2898552245, 4210168233, 4210168897, 4210171557, 4210172981, 4210177596, 4210182706, 4210183290, 4210193632,
    4210193878, 4210194711, 4210195520, 4210195563, 4210196027, 4210196329, 4210197358, 4210202134, 4210204641,
    4210204893, 4210208589, 4210209177, 4210217058, 4210217665, 4210217776, 4210221242, 4210222292, 4210223589,
    4210223939, 4210224390, 4210224731, 4210226136, 4210227162, 4210232102, 4210232783, 4210233485, 4210236519,
    4210240126, 4306503695, 4387278693, 4387279221, 4387279450, 4387279451, 4387279514, 4387279891, 4387281384,
    4387282155, 4387282670, 4387282957, 4387285370, 4387286831, 4387287632, 4387288098, 4387291742, 4389157615,
    4389158136, 4404661822, 5406981550, 5406982511, 5407011206, 5407025189, 5407038306, 5407038422, 5407045398,
    5407045806, 5407048362, 5407048488, 5407048790, 5407049786, 5407050001, 5407050153, 5407050842, 5407050879,
    5407050956, 5407051571, 5407052533, 5407052564, 5407053706, 5407053995, 5407054607, 5407055022, 5407055173,
    5407055311, 5407055394, 5407055846, 5407055936, 5407055939, 5407055940, 5407055978, 5407056270, 7407056479,
    7407056920, 7407057272, 7407057327, 7407057619, 7407057634, 7407057819, 7407057942, 7407057954, 7407057955,
    7407057956, 7407057966, 7407058218, 7407058423, 7407058924, 7407058932, 7407059144, 7407059186, 7407059305,
    7407062390, 7407062837, 7407062856, 7407062865, 7407063362, 7407063665, 7407063669, 7407063982, 7407064058,
    7407064574, 7407064580, 7407064727, 7407065166, 7407065304, 7407068445, 7407068455, 7407089599, 7407089601,
    7407089698, 7407089769, 7407090061, 7407121655, 7407122476, 7407153543, 7407153544, 7407153872, 7407155398,
    7407155717, 7407156676, 7407161305, 7407161306,
}
HOLD_PAIRS_16DEC = {
    4210180590, 4210213370, 4210224470, 4387278726, 4387279004, 4387283145, 4387283715, 4387290214, 4390296631,
    5407044368, 5407050903, 5407053804, 7407056903, 7407063356, 7407089564,
}
HOLD = HOLD | HOLD_REVIEW_16DEC | HOLD_PAIRS_16DEC
assert len(HOLD) == 167, len(HOLD)
EXPECT_PLAN = 10584 - len(HOLD)   # 10,417
CSV_SHA256 = "207e260fcb73abe1bb8cb7f229ac47350354214a1f8bdfb798e90952052e8dd6"   # the 14 Dec lane's CSV, 10,585 lines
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
        assert ":" in new and new.count(":") > old.count(":"), ("wave 2 adds a colon", sid, new)
        assert clean_control_chars(new, decode_mojibake=False) == new, (sid, new)
        for pat in (" ,", " .", " ;", " :", "  ", "\u00a0"):   # no spacing anomaly the name did not have (Gemini 16 Dec)
            assert new.count(pat) <= old.count(pat), ("spacing", sid, new)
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
            why = f"name changed since 14 Dec: {row.display_name!r}"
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
    assert skipped <= MAX_SKIP_SHARE * len(plan), f"{skipped} skipped (> 5%): the registry moved since 14 Dec, look first"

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
