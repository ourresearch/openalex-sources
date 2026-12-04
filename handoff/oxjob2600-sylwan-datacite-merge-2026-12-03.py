"""Registry fix for Sylwan (oxjob #2600, ZD 28929), written and run on desk 2026-12-03 by the #2600 pull-loop session.
Same merge() steps as handoff/oxjob1496-ceur-merge-host-2026-11-17.py (CEUR-WS.org's DataCite client source merged
into CEUR Workshop Proceedings, executed 17 Nov), itself oxjob1580's and oxjob629's, with one difference: the loser's
name is a publisher's name, not a title, so it is NOT added to the winner's alternate titles.

1. Merge (loser -> winner): S7407052426 'Polskie Towarzystwo Leśne' (type repository, no ISSN, minted for DataCite
   client psnc.ptl; holds 2,003 works as primary, 2,106 with a location) -> S47857099 'Sylwan' (journal, ISSN
   0039-7660, host Polish Forestry Society = Polskie Towarzystwo Leśne). Why: DataCite client psnc.ptl deposits
   exactly Sylwan's articles: on 3 Dec all 2,106 of its DOIs are Text records, 2,105 named 10.26202/sylwan.* and the
   other (10.26202/327c-vb60) is a Sylwan 2003 article too; every one has container title 'Sylwan <vol> (<issue>):
   <pages>' and its URL on the journal's own sites (sylwan.lasy.gov.pl 1,818, sylwan-journal.pl 288). The client
   sends no ISSN, so sync_datacite_clients minted a repository source named after the publisher and Sylwan's own
   articles sit there, not on Sylwan (ZD 28929: "real articles missing"). The DataCite link moves to the winner
   (merge() re-points source_datacite_id and refreshes sources.datacite_ids), so the feed can't re-mint.
2. Winner homepage: http://sylwan.ibles.waw.pl/ (no answer from desk; ZD 28929 says 502) -> https://sylwan-journal.pl/
   (the editors' site, 'SYLWAN Home Page', prints ISSN 0039-7660; the old homepage sylwan.lasy.gov.pl redirects there).

Run on desk from an openalex-sources worktree (dry run by default; ONE transaction):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob2600-sylwan-datacite-merge-2026-12-03.py [--execute]
Receipt JSON prints after the RECEIPT marker: saved as handoff/oxjob2600-sylwan-datacite-merge-2026-12-03-receipt.json
and in #2600 work/. Must run before 21:00 CT to ride night 2026-12-04 (End 2 End's Sources_Snapshot reads the registry
at its start). Re-stamps the source of ~2,106 works (2,003 primary): far under the guardrail, no pre-clear.
Revert (from the receipt): re-insert the loser's `before` row into sources (INSERT ... OVERRIDING SYSTEM VALUE),
UPDATE source_datacite_id SET source_id = 7407052426 WHERE source_id = 47857099 AND datacite_id = 'psnc.ptl', refresh
sources.datacite_ids on both (sources_lib.refresh_datacite_column), DELETE FROM source_merge WHERE loser_id = 7407052426
AND rule = 'oxjob2600_datacite_client_is_the_journal', and set the winner's homepage_url back to its `before` value.
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text

from db import engine
from sources_lib import normalize_name, refresh_datacite_column, refresh_issns_column

EXECUTE = "--execute" in sys.argv
JOB = 2600
APPROVED = ("#2600 under standing authority (sources charter: a DataCite client that deposits one journal's articles is "
            "that journal, as #1496's CEUR merge 2026-11-17; ZD 28929)")
RULE = "oxjob2600_datacite_client_is_the_journal"

WINNER = 47857099
LOSER = 7407052426
EXPECT = {WINNER: "Sylwan", LOSER: "Polskie Towarzystwo Leśne"}
WINNER_ISSN = "0039-7660"
CLIENT = "psnc.ptl"
OLD_HOMEPAGE = "http://sylwan.ibles.waw.pl/"
HOMEPAGE = "https://sylwan-journal.pl/"

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": JOB,
           "before": {}, "actions": [], "after": {}}


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def snapshot(conn, ids):
    for r in conn.execute(text("SELECT * FROM sources WHERE id = ANY(:i)"), {"i": list(ids)}).mappings():
        row = {k: (None if v is None else str(v)) for k, v in r.items()}
        row["_issns"] = [x[0] for x in conn.execute(text("SELECT issn FROM source_issn WHERE source_id = :i"), {"i": r["id"]})]
        row["_endpoints"] = [x[0] for x in conn.execute(text("SELECT id FROM oai_pmh_endpoint WHERE source_id = :i"), {"i": r["id"]})]
        row["_datacite"] = [x[0] for x in conn.execute(text("SELECT datacite_id FROM source_datacite_id WHERE source_id = :i"),
                                                       {"i": r["id"]})]
        receipt["before"][str(r["id"])] = row


def expect_name(conn, sid, name):
    row = conn.execute(text("SELECT display_name FROM sources WHERE id = :id"), {"id": sid}).fetchone()
    assert row is not None, f"source {sid} missing"
    assert normalize_name(row.display_name) == normalize_name(name), (sid, row.display_name, name)


def merge(conn, loser, winner, rule, detail):
    """merge() of handoff/oxjob1496-ceur-merge-host-2026-11-17.py, minus add_alt_titles (the loser's name is the
    publisher's), plus refresh_datacite_column on the winner (#1496's template fix, 2026-11-20)."""
    rows = {r.id: r for r in conn.execute(
        text("SELECT id, display_name, alternate_titles, override_timestamp, issn_l FROM sources WHERE id IN (:l, :w)"),
        {"l": loser, "w": winner})}
    assert loser in rows and winner in rows, (loser, winner)
    assert rows[loser].override_timestamp is None, f"loser {loser} is curator-overridden"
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


class DryRun(Exception):
    pass


def main():
    ids = set(EXPECT)
    try:
        with engine.begin() as conn:
            # lock both rows and the client link before reading, so no other registry writer changes them mid-run
            conn.execute(text("SELECT id FROM sources WHERE id = ANY(:i) FOR UPDATE"), {"i": list(ids)})
            conn.execute(text("SELECT datacite_id FROM source_datacite_id WHERE datacite_id = :c OR source_id = ANY(:i) "
                              "FOR UPDATE"), {"c": CLIENT, "i": list(ids)})
            snapshot(conn, ids)
            for sid, name in EXPECT.items():
                expect_name(conn, sid, name)
            # guards: winner is the journal with Sylwan's ISSN and the old homepage; loser is a repository with no ISSN,
            # no OAI endpoint, and exactly one DataCite link, psnc.ptl; nothing else links psnc.ptl
            types = dict(conn.execute(text("SELECT id, type FROM sources WHERE id = ANY(:i)"), {"i": list(ids)}).fetchall())
            assert types == {WINNER: "journal", LOSER: "repository"}, types
            win_issns = {r[0] for r in conn.execute(text("SELECT issn FROM source_issn WHERE source_id = :s"), {"s": WINNER})}
            assert WINNER_ISSN in win_issns, win_issns
            assert conn.execute(text("SELECT count(*) FROM source_issn WHERE source_id = :s"), {"s": LOSER}).scalar() == 0
            assert conn.execute(text("SELECT count(*) FROM oai_pmh_endpoint WHERE source_id = :s"), {"s": LOSER}).scalar() == 0
            # the merge would carry these over (or drop them) and the receipt does not snapshot them: refuse instead
            for t in ("source_oa_override", "ojs_beacon_mint"):
                n = conn.execute(text(f"SELECT count(*) FROM {t} WHERE source_id = :s"), {"s": LOSER}).scalar()
                assert n == 0, (t, n)
            # nothing was merged into the loser earlier (its redirect chain would dangle), and the winner had no client
            assert conn.execute(text("SELECT count(*) FROM source_merge WHERE winner_id = :s"), {"s": LOSER}).scalar() == 0
            assert conn.execute(text("SELECT count(*) FROM source_datacite_id WHERE source_id = :s"), {"s": WINNER}).scalar() == 0
            links = conn.execute(text("SELECT datacite_id, source_id FROM source_datacite_id WHERE source_id = :s "
                                      "OR datacite_id = :c"), {"s": LOSER, "c": CLIENT}).fetchall()
            assert [tuple(r) for r in links] == [(CLIENT, LOSER)], links
            hp = conn.execute(text("SELECT homepage_url FROM sources WHERE id = :s"), {"s": WINNER}).scalar()
            assert hp == OLD_HOMEPAGE, hp

            merge(conn, LOSER, WINNER, RULE, {"tickets": [28929], "oxjob": JOB, "approved_by": APPROVED,
                                               "note": "DataCite client psnc.ptl deposits only Sylwan's articles "
                                                       "(2,106 of 2,106 DOIs, 3 Dec 2026)"})
            n = conn.execute(text("UPDATE sources SET homepage_url = :h, updated_date = now() WHERE id = :s "
                                  "AND homepage_url = :o"), {"h": HOMEPAGE, "s": WINNER, "o": OLD_HOMEPAGE}).rowcount
            assert n == 1, n
            log(f"UPDATE sources {WINNER}: homepage_url {OLD_HOMEPAGE} -> {HOMEPAGE}")

            for r in conn.execute(text("SELECT id, display_name, type, issn_l, issns, publisher_id, institution_id, "
                                       "homepage_url, alternate_titles, datacite_id, datacite_ids FROM sources "
                                       "WHERE id = ANY(:i) ORDER BY id"), {"i": list(ids)}).mappings():
                receipt["after"][str(r["id"])] = {k: (None if v is None else str(v)) for k, v in r.items()}
                print(f"  {r['id']}: {r['display_name']!r} type={r['type']} issns={r['issns']} hp={r['homepage_url']} "
                      f"datacite={r['datacite_ids']} alts={r['alternate_titles']}")
            gone = ids - {int(k) for k in receipt["after"]}
            log(f"merged-away sources gone: {sorted(gone)}")
            assert gone == {LOSER}, gone
            after = receipt["after"][str(WINNER)]
            assert after["issn_l"] == WINNER_ISSN, after
            assert CLIENT in (after["datacite_ids"] or ""), after
            assert after["homepage_url"] == HOMEPAGE, after
            links = conn.execute(text("SELECT source_id FROM source_datacite_id WHERE datacite_id = :c"), {"c": CLIENT}).fetchall()
            assert [r[0] for r in links] == [WINNER], links
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
