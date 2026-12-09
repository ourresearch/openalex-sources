"""Merge the UPMC HAL portal source into HAL (oxjob #2925, Casey 2026-12-09: "Let's do both"), as this morning's
handoff/oxjob2925-hal-portal-merges-2026-12-09.py did for HAL AMU and HAL Portal Artxiker (openalex-sources 51f0c36).

  Universite Pierre et Marie CURIE (UPMC)  S4306400233  (feed http://api.archives-ouvertes.fr/oai/upmc, retired 24 Oct by
                                            #1786; 428 HAL copies on 409 works, 9 Dec)

The text below is the morning script's, kept for its steps:

  HAL AMU              S4406922393  (Aix-Marseille Universite's HAL portal; 46,825 HAL copies on ~20K works, 9 Dec)
  HAL Portal Artxiker  S4377196329  (a CCSD portal; 7,384 HAL copies, most of them not Artxiker's: its old oai_dc feed
                                     delivered records from all of HAL, e.g. bioemco-00175111)
  both -> HAL          S4306402512  (host CCSD I4405252976)

Same steps and ledger as ticket 26471's HAL portal merges (handoff/26471-sources-2026-10-24.py, Kyle, 24 Oct 2026: Inria,
CNAM, Universite Cote d'Azur): the portals are views of the same HAL records, hosted by CCSD; a source is whoever hosts
the copy (Jason, 27 Oct 2026). merge() is the one in handoff/oxjob1223-source-corrections-2026-12-07.py: the loser's
oai_pmh_endpoint rows move to HAL (so HAL TEI records walden still files under the AMU portal endpoint, and that endpoint's
old copies, take the HAL source), its ISSNs / DataCite ids / OA overrides move, its name becomes an alternate title of HAL,
a source_merge ledger row is written, and the loser row is deleted.

Guards: each loser must still carry its expected name and not be curator-overridden (except Artxiker's override of
22 Nov 2026, #1899's host fix to CCSD, named in ALLOW_OVERRIDDEN); HAL must still be named "HAL".

Run (dry run by default; ONE transaction; the owner login via `heroku config:get`):
    cd ~/PycharmProjects/openalex-sources && python3 \
      ~/PycharmProjects/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py \
      handoff/oxjob2925-hal-upmc-merge-2026-12-09.py [--execute] --owner
Save the JSON after RECEIPT as handoff/oxjob2925-hal-upmc-merge-2026-12-09-receipt.json.

Revert: the receipt's `before` holds both loser rows (with their ISSNs and endpoint ids) and HAL's row: re-insert the
loser rows, UPDATE oai_pmh_endpoint SET source_id = <loser> WHERE id IN (<its endpoints>), restore HAL's
alternate_titles, DELETE FROM source_merge WHERE rule = 'oxjob2925_hal_portal'.
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text

from db import engine
from sources_lib import refresh_datacite_column, refresh_issns_column, resolve_issn_l

EXECUTE = "--execute" in sys.argv[1:]
JOB = 2925
APPROVED = "Casey 2026-12-09 (\"Let's do both\"), oxjob #2925"
HAL = 4306402512
LOSERS = {4306400233: "Université Pierre et Marie CURIE (UPMC)"}
# a curator override that may be merged: Artxiker's is #1899's host fix (22 Nov 2026, Hindustan Aeronautics -> CCSD),
# which HAL's own host (CCSD) keeps; it is not a decision to keep the source apart
ALLOW_OVERRIDDEN = {}

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": JOB, "approved": APPROVED,
           "before": {}, "actions": [], "decisions": {}, "skipped": {}, "after": {}}


class DryRun(Exception):
    pass


class Skip(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def snapshot(conn, ids):
    for r in conn.execute(text("SELECT * FROM sources WHERE id = ANY(:i)"), {"i": list(ids)}).mappings():
        row = {k: (None if v is None else str(v)) for k, v in r.items()}
        row["_issns"] = [x[0] for x in conn.execute(text("SELECT issn FROM source_issn WHERE source_id = :i"), {"i": r["id"]})]
        row["_endpoints"] = [x[0] for x in conn.execute(text("SELECT id FROM oai_pmh_endpoint WHERE source_id = :i"), {"i": r["id"]})]
        receipt["before"][str(r["id"])] = row


def add_alt_titles(conn, sid, titles):
    row = conn.execute(text("SELECT display_name, alternate_titles FROM sources WHERE id = :id"), {"id": sid}).fetchone()
    alts = list(row.alternate_titles or [])
    have = {t.strip().lower() for t in alts + [row.display_name or ""]}
    gained = []
    for t in titles:
        if t and t.strip() and t.strip().lower() not in have:
            gained.append(t.strip())
            have.add(t.strip().lower())
    if gained:
        conn.execute(text("UPDATE sources SET alternate_titles = CAST(:a AS JSONB), updated_date = now() WHERE id = :id"),
                     {"a": json.dumps(alts + gained, ensure_ascii=False), "id": sid})
        log(f"alternate_titles {sid} += {gained}")
    return gained


def merge(conn, loser, winner, rule, detail):
    """Same steps as merge() in handoff/oxjob1223-source-corrections-2026-12-07.py."""
    rows = {r.id: r for r in conn.execute(
        text("SELECT id, display_name, alternate_titles, override_timestamp, issn_l FROM sources WHERE id IN (:l, :w)"),
        {"l": loser, "w": winner})}
    if winner not in rows:
        raise Skip(f"winner {winner} missing")
    if loser not in rows:
        done = conn.execute(text("SELECT winner_id FROM source_merge WHERE loser_id = :l"), {"l": loser}).scalar()
        if done == winner:
            log(f"MERGE {loser} -> {winner} already done")
            return "done"
        raise Skip(f"loser {loser} missing and not merged into {winner} (merged into {done})")
    if (rows[loser].display_name or "").strip() != LOSERS[loser]:
        raise Skip(f"loser {loser} is now named {rows[loser].display_name!r}, expected {LOSERS[loser]!r}")
    if (rows[winner].display_name or "").strip() != "HAL":
        raise Skip(f"winner {winner} is now named {rows[winner].display_name!r}")
    ov = rows[loser].override_timestamp
    if ov is not None and not (loser in ALLOW_OVERRIDDEN and str(ov).startswith(ALLOW_OVERRIDDEN[loser])):
        raise Skip(f"loser {loser} is curator-overridden ({ov})")
    conn.execute(text("UPDATE sources SET issn_l = NULL WHERE id = :l"), {"l": loser})
    moved = conn.execute(text("UPDATE source_issn SET source_id = :w, is_issn_l = FALSE WHERE source_id = :l"),
                         {"l": loser, "w": winner}).rowcount
    ep = conn.execute(text("UPDATE oai_pmh_endpoint SET source_id = :w WHERE source_id = :l"), {"l": loser, "w": winner}).rowcount
    dc = conn.execute(text("UPDATE source_datacite_id SET source_id = :w WHERE source_id = :l"), {"l": loser, "w": winner}).rowcount
    if dc:
        refresh_datacite_column(conn, winner)
    bm = conn.execute(text("INSERT INTO ojs_beacon_mint (source_id, edition, receipt, minted_at) "
                           "SELECT :w, edition, receipt, minted_at FROM ojs_beacon_mint WHERE source_id = :l "
                           "ON CONFLICT DO NOTHING"), {"l": loser, "w": winner}).rowcount
    conn.execute(text("INSERT INTO source_oa_override (source_id, curated_is_oa, curated_flip_year, note) "
                      "SELECT :w, curated_is_oa, curated_flip_year, note FROM source_oa_override WHERE source_id = :l "
                      "ON CONFLICT DO NOTHING"), {"l": loser, "w": winner})
    conn.execute(text("DELETE FROM source_oa_override WHERE source_id = :l"), {"l": loser})
    # not here: the loser's name is a university's, which must not become a name of HAL (source-name matching)
    issns = [r[0] for r in conn.execute(text("SELECT issn FROM source_issn WHERE source_id = :id"), {"id": winner})]
    if issns and rows[winner].issn_l is None:
        issn_l = resolve_issn_l(conn, issns, member_only=True)
        conn.execute(text("UPDATE sources SET issn_l = :l WHERE id = :id"), {"l": issn_l, "id": winner})
    conn.execute(text("UPDATE source_issn si SET is_issn_l = (si.issn IS NOT DISTINCT FROM s.issn_l) "
                      "FROM sources s WHERE s.id = :id AND si.source_id = :id"), {"id": winner})
    refresh_issns_column(conn, winner)
    conn.execute(text("INSERT INTO source_merge (loser_id, winner_id, rule, source_feed, detail) "
                      "VALUES (:l, :w, :r, 'zendesk', CAST(:d AS JSONB))"),
                 {"l": loser, "w": winner, "r": rule, "d": json.dumps({**detail, "loser_name": rows[loser].display_name},
                                                                        ensure_ascii=False)})
    for t in ("source_works_count", "source_publication_years"):
        conn.execute(text(f"DELETE FROM {t} WHERE source_id = :l"), {"l": loser})
    n = conn.execute(text("DELETE FROM sources WHERE id = :l"), {"l": loser}).rowcount
    assert n == 1
    conn.execute(text("UPDATE sources SET updated_date = now() WHERE id = :w"), {"w": winner})
    log(f"MERGED {loser} -> {winner} ({rule}): issns moved {moved}, endpoints {ep}, datacite {dc}, beacon {bm}")
    return {"issns": moved, "endpoints": ep, "datacite": dc, "beacon": bm}


def main():
    ids = set(LOSERS) | {HAL}
    try:
        with engine.begin() as conn:
            snapshot(conn, ids)
            for loser in LOSERS:
                key = f"merge S{loser}->S{HAL}"
                try:
                    with conn.begin_nested():
                        receipt["decisions"][key] = merge(conn, loser, HAL, "oxjob2925_hal_portal",
                                                          {"oxjob": JOB, "approved_by": APPROVED,
                                                           "note": "HAL portal: a view of the same HAL records, hosted by CCSD; folded into HAL as ticket 26471's portals were"})
                except Skip as s:
                    receipt["skipped"][key] = str(s)
                    log(f"SKIP {key}: {s}")
            for r in conn.execute(text("SELECT id, display_name, alternate_titles, institution_id FROM sources WHERE id = ANY(:i) ORDER BY id"),
                                  {"i": list(ids)}).mappings():
                receipt["after"][str(r["id"])] = {k: (None if v is None else str(v)) for k, v in r.items()}
            receipt["after"]["_hal_endpoints"] = [x[0] for x in conn.execute(
                text("SELECT id FROM oai_pmh_endpoint WHERE source_id = :i ORDER BY id"), {"i": HAL})]
            log(f"merges {len(LOSERS)}: skipped {len(receipt['skipped'])}")
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
