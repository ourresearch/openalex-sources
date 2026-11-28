"""Retype journal-typed proceedings series and meeting-abstract records to conference, weekly (oxjob #2702).

The rule (oxjob #2494): a source typed `journal` with >= 100 visible works, of which >= 90% are conference papers or
conference abstracts by OpenAlex's own work type, is a proceedings series or a meeting's abstract book (help.openalex.org
Source types: conference = "Proceedings and abstracts from academic conferences"). Two hand waves retyped 1,333 such
sources (#2494, #2702); other jobs' work-type fixes keep pushing more over the line, so this job re-runs the rule.

Counts come from the live API (what users see). A source over the line is retyped only when every guard in decide()
holds; otherwise it is logged 'held' with the reason and left for a person or a data-bugs wave. On waves 1-2's hand
reads (28 Nov 2026) the guards alone passed 1,241 of 1,307 retyped sources and held 31 of their 33 exclusions; the
'excluded' rows in conference_retype_log hold the rest. A run over MAX_RETYPES sources or MAX_WORKS works retypes
none: a mass crossing means a work-type change upstream, read by hand first.

Writes in one short transaction, never inside the End 2 End window (03:00-13:00 UTC): sources.type 'journal' ->
'conference' (only where still 'journal') and one conference_retype_log row per decision (a held source again only
when its reason changes; a source under an 'excluded' or 'reverted' row gets none). The works re-stamp in the next End 2 End. Scheduled Mondays 02:20 UTC.

    python -m jobs.conference_retype [--dry-run] [--json PATH]

Revert one retype: UPDATE sources SET type = 'journal', updated_date = now() WHERE id = <id> AND type = 'conference';
then INSERT INTO conference_retype_log (source_id, decision, type_before, type_after, reason) VALUES (<id>, 'reverted',
'conference', 'journal', '<why>'). A 'reverted' or 'excluded' row keeps the job off that source for good.
"""
import argparse
import json
import os
import re
from datetime import datetime, timezone

import requests
from sqlalchemy import text
from tenacity import retry, stop_after_attempt, wait_exponential

from db import engine

API = "https://api.openalex.org/works"
CONFERENCE_TYPES = "conference-paper|conference-abstract"
MIN_WORKS = 100
MIN_SHARE = 0.9
MAX_JOURNAL_LIKE_SHARE = 0.1
MAX_RETYPES = 100   # wave 2 was 45 sources / 120K works in a week of large work-type fixes
MAX_WORKS = 500_000
ID_BATCH = 50       # ids per OR filter; longer URLs fail
# A primary record that calls itself one of these is a journal's or a book's item, not a proceedings paper.
JOURNAL_LIKE_RAW_TYPES = ("journal-article", "book-chapter", "book", "book-part", "book-section", "monograph",
                          "edited-book", "reference-entry", "journal-issue", "journal")
JOURNAL_WORDS = re.compile(
    r"\b(journal|journals|review|reviews|revue|revista|rivista|zeitschrift|supplement|supplements|suppl|bulletin|"
    r"transactions|annals|annales|letters|acta|archives|archivos|magazine|monograph|monographs|lecture notes|series|"
    r"yearbook|newsletter|gazette|quarterly|cahiers|studies)\b", re.I)
# A name that says it is a meeting's proceedings. Many proceedings series register their papers at Crossref as journal
# articles (Procedia, ECS Transactions, Japanese society meeting proceedings): with such a name they still qualify.
# 'Abstracts' is not here: abstracting journals (Fuel and Energy Abstracts) carry it too.
# shortcut: names are a proxy, tested on waves 1-2 only (module docstring); re-test on each new wave's hand read.
CONFERENCE_WORDS = re.compile(
    r"\b(proceedings|proceeding|conference|conferences|congress|symposium|symposia|workshop|workshops|meeting|"
    r"meetings|colloquium|procedia|kouenkai|koenkai)\b|講演|大会", re.I)


@retry(wait=wait_exponential(multiplier=2, max=60), stop=stop_after_attempt(5))
def _get(params):
    key = os.environ.get("OPENALEX_UI_ADMIN_API_KEY") or os.environ.get("OPENALEX_API_KEY")
    r = requests.get(API, params={**params, **({"api_key": key} if key else {})}, timeout=120)
    r.raise_for_status()
    return r.json()


def _sid(key):
    return int(key.rsplit("/S", 1)[1])


def conference_counts():
    """source id -> (conference papers / abstracts it leads, API name), journal-typed sources with >= 90 of them."""
    out, cursor = {}, "*"
    base = {"filter": f"primary_location.source.type:journal,type:{CONFERENCE_TYPES}",
            "group_by": "primary_location.source.id", "per_page": 200}
    while cursor:
        d = _get({**base, "cursor": cursor})
        for g in d.get("group_by", []):
            if g["key"] and g["count"] >= MIN_SHARE * MIN_WORKS:
                out[_sid(g["key"])] = (g["count"], g.get("key_display_name") or "")
        cursor = d.get("meta", {}).get("next_cursor") if d.get("group_by") else None
    return out


def counts_by_source(ids, extra_filter=""):
    """source id -> visible works led by it (optionally narrowed by extra_filter), for the given ids."""
    out, ids = {}, sorted(ids)
    for i in range(0, len(ids), ID_BATCH):
        f = "primary_location.source.id:" + "|".join(f"S{x}" for x in ids[i:i + ID_BATCH])
        d = _get({"filter": f + (f",{extra_filter}" if extra_filter else ""), "group_by": "primary_location.source.id",
                  "per_page": 200})
        out.update({_sid(g["key"]): g["count"] for g in d.get("group_by", []) if g["key"]})
    return out


def fetch():
    """Candidates from the live API: every journal-typed source with >= 90 conference works, with its counts."""
    conf = conference_counts()
    works = counts_by_source(conf)
    jl = counts_by_source(conf, "primary_location.raw_type:" + "|".join(JOURNAL_LIKE_RAW_TYPES))
    return [{"source_id": sid, "works": works.get(sid, 0), "conference": c, "journal_like": jl.get(sid, 0),
             "name": name} for sid, (c, name) in conf.items()]


def decide(cand):
    """cand: works, conference, journal_like, name, registry_type, blocked (reason or None).
    -> ('retype' | 'held' | 'not_over', reason)."""
    n, c, name = cand["works"], cand["conference"], cand["name"]
    if n < MIN_WORKS or c < MIN_SHARE * n:
        return "not_over", f"{c} of {n} works conference: under the rule"
    if cand["registry_type"] is None:
        return "held", "not in the registry (merged or deleted)"
    if cand["registry_type"] != "journal":
        return "not_over", f"registry type is {cand['registry_type']!r}"
    if cand["blocked"]:
        return "held", cand["blocked"]
    m = JOURNAL_WORDS.search(name)
    if m:
        return "held", f"name has the journal-title word {m.group(0)!r}: read it by hand"
    if cand["journal_like"] >= MAX_JOURNAL_LIKE_SHARE * n and not CONFERENCE_WORDS.search(name):
        return "held", (f"{cand['journal_like']} of {n} works come from a record that calls itself a journal article or "
                        f"book item, and the name doesn't say proceedings / conference / meeting: a journal supplement, "
                        f"abstracting journal or book series? Read it by hand")
    return "retype", f"{c} of {n} works ({c / n:.1%}) conference papers / abstracts: #2494's rule"


def plan(conn, cands):
    """Join the API candidates to the registry and the log, decide each; cap the run."""
    ids = [c["source_id"] for c in cands]
    reg = {r.id: (r.type, r.display_name) for r in conn.execute(
        text("SELECT id, type, display_name FROM sources WHERE id = ANY(:ids)"), {"ids": ids})}
    latest = ("SELECT DISTINCT ON (source_id) source_id, decision, reason FROM conference_retype_log "
              "WHERE source_id = ANY(:ids) {} ORDER BY source_id, decided_at DESC, id DESC")
    last = {r.source_id: (r.decision, r.reason) for r in conn.execute(text(latest.format("")), {"ids": ids})}
    block = {r.source_id: f"{r.decision} by hand: {r.reason}" for r in conn.execute(
        text(latest.format("AND decision IN ('excluded', 'reverted')")), {"ids": ids})}
    rows = []
    for c in cands:
        rtype, rname = reg.get(c["source_id"], (None, None))
        cand = {**c, "name": rname or c["name"] or "", "registry_type": rtype,
                "previous": last.get(c["source_id"], (None, None)), "blocked": block.get(c["source_id"])}
        cand["decision"], cand["reason"] = decide(cand)
        if cand["decision"] != "not_over":
            rows.append(cand)
    retype = [r for r in rows if r["decision"] == "retype"]
    if len(retype) > MAX_RETYPES or sum(r["works"] for r in retype) > MAX_WORKS:
        why = (f"run would retype {len(retype)} sources / {sum(r['works'] for r in retype):,} works, over the "
               f"{MAX_RETYPES} / {MAX_WORKS:,} cap: a mass crossing, read by hand first")
        for r in retype:
            r["decision"], r["reason"] = "held", why
    return rows


def write(conn, rows):
    """Retype and log. Returns the ids retyped."""
    ids = [r["source_id"] for r in rows if r["decision"] == "retype"]
    retyped = set(x.id for x in conn.execute(text(
        "UPDATE sources SET type = 'conference', updated_date = now() WHERE id = ANY(:ids) AND type = 'journal' "
        "RETURNING id"), {"ids": ids})) if ids else set()
    log = [{"sid": r["source_id"], "d": "retyped" if r["decision"] == "retype" else "held", "tb": r["registry_type"],
            "ta": "conference" if r["decision"] == "retype" else r["registry_type"], "n": r["works"],
            "c": r["conference"], "jl": r["journal_like"], "reason": r["reason"], "name": r["name"]}
           for r in rows
           if (r["decision"] == "retype" and r["source_id"] in retyped)
           or (r["decision"] == "held" and not r["blocked"] and r["previous"] != ("held", r["reason"]))]
    if log:
        conn.execute(text(
            "INSERT INTO conference_retype_log (source_id, decision, type_before, type_after, works, conference_works, "
            "journal_like_works, reason, display_name) VALUES (:sid, :d, :tb, :ta, :n, :c, :jl, :reason, :name)"), log)
    return retyped


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--dry-run", action="store_true", help="decide and report; write nothing")
    ap.add_argument("--json", help="also write the decisions to this file")
    a = ap.parse_args()
    hour = datetime.now(timezone.utc).hour
    if not a.dry_run and 3 <= hour < 13:
        raise SystemExit(f"refused: {hour:02d}h UTC is inside the End 2 End window (03:00-13:00 UTC); run before 03:00")
    cands = fetch()   # API first: no transaction held open while it pages
    with engine.begin() as conn:
        rows = plan(conn, cands)
        retyped = {r["source_id"] for r in rows if r["decision"] == "retype"} if a.dry_run else write(conn, rows)
    for r in rows:
        print(f"{r['decision']:7} S{r['source_id']} {r['works']:>7} works {r['conference']:>7} conf "
              f"{r['journal_like']:>6} jl  {r['name'][:60]!r}: {r['reason']}", flush=True)
    print(f"{'DRY RUN: would retype' if a.dry_run else 'retyped'} {len(retyped)} sources "
          f"({sum(r['works'] for r in rows if r['source_id'] in retyped):,} works); "
          f"held {sum(1 for r in rows if r['decision'] == 'held')}", flush=True)
    if a.json:
        with open(a.json, "w") as f:
            json.dump({"run_at": datetime.now(timezone.utc).isoformat(), "dry_run": a.dry_run,
                       "retyped": sorted(retyped), "rows": rows}, f, ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
