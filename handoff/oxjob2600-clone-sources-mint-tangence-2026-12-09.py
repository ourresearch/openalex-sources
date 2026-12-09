"""Mint the copy of Tangence (ISSN 1189-4563 / 1710-0305, Consortium Erudit) as its own source (oxjob #2600, the journal
owner's report to Kyle, 15 Jan and 9 Dec 2026; same recipe and rulings as the 24 copies minted 4 Dec and Power System
Technology 7 Dec: D37, sold-vs-stolen 30 Nov, field shape 4 Dec, migration 055).
Stolen, not sold: the journal's owner disowns the copy (never sold), and Crossref's journal record for both ISSNs still
belongs to Consortium Erudit (10.7202, 926 DOIs). The copy's 56 deposits come from Science Research Society (Crossref
member 30593, prefix 10.52783, the operator behind the Telematique and Power System Technology copies), carry container
title 'TANGENCE' and no ISSN, and resolve to revuetangence.com (55) and eksplorium.com (1, deposited as TANGENCE too).

A stolen title is two sources: the real journal keeps its record and its own works; the copy gets its own record,
"<Journal> (suspected hijacked)", with is_suspected_hijacked true. One clone source per impersonated title, whatever
channels the copy used (DOI prefixes, Crossref members, sites, OAI feeds; listed in the spec beside this script).
The clone carries no ISSN (the ISSN belongs to the real journal; a clone holding it would make the ISSN tier
ambiguous and cost the real journal its matches), no publisher, no homepage (several clone sites redirect to malware),
no alternate titles. Its name is unique by construction, so no name or title tier can match it: works reach it only by
the routing rule (walden CreateLocationsWithSources, its 10.52783 row for this title; no curations, as for PST).

Every clone's evidence (its witness and why the title counts as stolen, not sold) is in oxjob #2600's
work/clone_inventory.json; the spec here holds only the operation identifiers and witness URLs.

Run on desk (rehearsal by default, one transaction):
    cd <openalex-sources checkout> && python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py \
        handoff/oxjob2600-clone-sources-mint-tangence-2026-12-09.py [--execute]
Revert (after the clone curations are superseded and the works have moved back): DELETE FROM sources WHERE id IN
(<minted ids in the receipt>) AND is_suspected_hijacked; Sync Sources to Elasticsearch then drops their docs (stale-id
step).
"""
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.getcwd())
from sqlalchemy import text

from db import engine
from sources_lib import MatchContext, mint_source, normalize_name

EXECUTE = "--execute" in sys.argv
HERE = os.path.dirname(os.path.abspath(__file__))
SPEC = json.load(open(os.path.join(HERE, "oxjob2600-clone-sources-tangence-2026-12-09.json")))
SUFFIX = " (suspected hijacked)"
receipt = {"job": 2600, "run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "minted": [], "actions": []}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def main():
    try:
        with engine.begin() as conn:
            conn.execute(text("SET LOCAL lock_timeout = '30s'"))
            has_col = conn.execute(text(
                "SELECT 1 FROM information_schema.columns WHERE table_name = 'sources' "
                "AND column_name = 'is_suspected_hijacked'")).fetchone()
            assert has_col, "migration 055 has not run: no sources.is_suspected_hijacked"
            ctx = MatchContext(conn, name_link=True)
            names = [c["name"] for c in SPEC]
            assert len(names) == len(set(names)), "two clones share a name: one clone source per impersonated title"
            for c in SPEC:
                name, real = c["name"], int(c["real_source_id"].lstrip("S"))
                assert name.endswith(SUFFIX), name
                row = conn.execute(text("SELECT id, display_name, is_suspected_hijacked FROM sources WHERE id = :id"),
                                   {"id": real}).mappings().fetchone()
                assert row, f"real journal S{real} is not in the registry (merged or deleted?)"
                assert not row["is_suspected_hijacked"], f"S{real} is itself flagged"
                same = sorted({sid for sid, _ in ctx.name_index.get(normalize_name(name), [])})
                assert not same, f"{name!r} already exists as {same}: rerun? read the receipt first"
                sid = mint_source(conn, ctx, name, source_type="journal", issns=(), publisher=None, homepage_url=None)
                conn.execute(text("UPDATE sources SET is_suspected_hijacked = TRUE, updated_date = now() WHERE id = :id"),
                             {"id": sid})
                got = conn.execute(text(
                    "SELECT id, display_name, type, issn_l, publisher, publisher_id, homepage_url, is_oa, "
                    "is_suspected_hijacked FROM sources WHERE id = :id"), {"id": sid}).mappings().one()
                n_issn = conn.execute(text("SELECT COUNT(*) FROM source_issn WHERE source_id = :id"), {"id": sid}).scalar()
                assert got["is_suspected_hijacked"] and got["issn_l"] is None and n_issn == 0 and got["homepage_url"] is None \
                    and got["publisher"] is None and got["type"] == "journal", dict(got)
                receipt["minted"].append({"source_id": sid, "name": name, "real_source_id": f"S{real}",
                                          "real_name": row["display_name"], "locations_to_move": c["locations"],
                                          "operations": c["operations"], "witnesses": c["witnesses"]})
                log(f"MINTED S{sid} {name!r} (copy of S{real} {row['display_name']!r}; {c['locations']} locations to move)")
            ids = [m["source_id"] for m in receipt["minted"]]
            receipt["revert"] = f"DELETE FROM sources WHERE id IN ({', '.join(map(str, ids))}) AND is_suspected_hijacked;"
            log(f"{len(ids)} clone sources minted")
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
    except DryRun:
        log("DRY RUN: rolled back")
    out = os.path.join(HERE, "oxjob2600-clone-sources-mint-tangence-2026-12-09-receipt.json")
    if EXECUTE:
        json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
    print("RECEIPT")
    print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
