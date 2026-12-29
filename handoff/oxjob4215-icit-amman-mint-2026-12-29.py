"""Mint the conference SERIES 'International Conference on Information Technology (ICIT), Al-Zaytoonah University of
Jordan' for Zendesk 31153 (oxjob #4215, the one support system's problem worker run-b02105bc93f94e99, 29 Dec 2026).

Rules: #1528 POLICY.md (Jason 2026-10-03: a proceedings paper's source is its conference SERIES) and card D5's ruling
(RULINGS.md § 3 Coverage, 16 Nov 2026: add a venue once a party outside OpenAlex confirms it exists).

Why: IEEE publishes the proceedings of Al-Zaytoonah University of Jordan's biennial ICIT (Amman) with no ISSN, so all 627
works under its DOI stems serve source null (live 29 Dec 00:5x CT: 10.1109/icitech.2017 171, icit52682.2021 179,
icit58056.2023 155, icit64950.2025 122; 624 proceedings-article + 3 proceedings volumes). No record holds the series:
S4306419570 'International Conference on Information Technology' is MAG's catch-all (535 MAG copies of several
same-named conferences, 0 DOI works), and #1528's IEEE acronym tier left the reused acronyms 'icit' (IEEE Industrial
Technology, S4363608411) and 'icitech' (ICITech, S7407105010) out on purpose. The same name is also used by a
different series in Bhubaneswar, India (10.1109/icit.2006-2019, icit48102.2019): that is why the name is qualified.

Witness (read from the cloud lane 29 Dec 2026 00:5x CT):
  - The conference's own site https://icit.zuj.edu.jo/ (200): '13th International Conference on Information
    Technology (ICIT 2027) ... will be held on August 11-12, 2027, at Al-Zaytoonah University of Jordan, Amman,
    Jordan'; papers go to IEEE Xplore.
  - Crossref (member 263, IEEE) proceedings volume records: 10.1109/icit52682.2021 ISBN 9781665428705, '2021
    International Conference on Information Technology (ICIT)'; 10.1109/icit58056.2023 ISBN 9798350320060; 10.1109/
    icit64950.2025 ISBN 9798331508944 '2025 12th International Conference on Information Technology (ICIT)'. Paper
    records' event: location 'Amman, Jordan' (2021-07-14, 2023-08-09, 2025-05-27).
Host: P4310319808 IEEE (publisher of every edition's proceedings), as the #1528 IEEE series records carry it.
Type conference. No ISSN. is_oa stays derived.

After this mint (and the night that puts it in openalex.sources.sources), oxjob #4215 places the 627 works with a DOI-stem
rule in walden CreateLocationsWithSources (work/walden_icit_stem_tier_2026-12-29.txt), which needs the id this prints.

Run on desk from the openalex-sources checkout, after copying this file to handoff/oxjob4215-icit-amman-mint-2026-12-29.py
(rehearsal by default, ONE transaction, rolled back):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob4215-icit-amman-mint-2026-12-29.py
    ... the same with --execute
Revert: ... --revert [--execute] = DELETE the minted source row (refused if anything else now points at it). Before
reverting, remove the walden stem rows that name it.
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402
from sources_lib import MatchContext, mint_source, normalize_name  # noqa: E402

EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
JOB = 4215
NAME = "International Conference on Information Technology (ICIT), Al-Zaytoonah University of Jordan"
ALT = [
    "2017 8th International Conference on Information Technology (ICIT)",
    "2021 International Conference on Information Technology (ICIT)",
    "2023 International Conference on Information Technology (ICIT)",
    "2025 12th International Conference on Information Technology (ICIT)",
    "ICIT Amman",
]
HOMEPAGE = "https://icit.zuj.edu.jo/"
PUBLISHER = "IEEE"
PUBLISHER_ID = 4310319808
CATCHALL = 4306419570  # 'International Conference on Information Technology' (MAG-era catch-all, several conferences)
RECEIPT_PATH = os.path.join(HERE, "oxjob4215-icit-amman-mint-2026-12-29-receipt.json")

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "mode": "revert" if REVERT else "apply", "job": JOB, "ticket": 31153,
           "approved": "#1528 POLICY.md 2026-10-03 (the source is the series) and card D5 ruling (RULINGS § 3, 16 Nov "
                       "2026); standing authority (reversible)",
           "before": {}, "actions": [], "after": {}}


class DryRun(Exception):
    pass


def log(msg):
    print(msg, flush=True)
    receipt["actions"].append(msg)


def jsonable(row):
    return {k: (None if v is None else v if isinstance(v, (list, dict, bool, int)) else str(v))
            for k, v in dict(row).items()}


def rows(conn, sql, **kw):
    return [jsonable(r) for r in conn.execute(text(sql), kw).mappings()]


def apply(conn):
    named = rows(conn, "SELECT id, display_name, type FROM sources WHERE homepage_url ILIKE '%icit.zuj.edu.jo%' "
                       "OR display_name ILIKE '%Zaytoonah%Conference%' OR display_name ILIKE '%ICIT%Zaytoonah%' "
                       "OR alternate_titles::text ILIKE '%2021 International Conference on Information Technology (ICIT)%' "
                       "OR alternate_titles::text ILIKE '%12th International Conference on Information Technology (ICIT)%'")
    receipt["before"]["sources_naming_it"] = named
    assert not named, f"a source already names the Amman ICIT series: {named}; bind there"
    ctx = MatchContext(conn, name_link=True)
    twins = sorted({t for n in [NAME] + ALT for t, _ in ctx.name_index.get(normalize_name(n), [])})
    assert not twins, f"namesake(s) {twins}: look first"
    ieee = rows(conn, "SELECT count(*) AS n FROM sources WHERE publisher_id = :p AND type = 'conference'", p=PUBLISHER_ID)
    receipt["before"]["ieee_conference_sources"] = ieee
    assert ieee and int(ieee[0]["n"]) > 100, f"P{PUBLISHER_ID} is not the IEEE host the #1528 series carry: {ieee}"
    cat = rows(conn, "SELECT id, display_name, type FROM sources WHERE id = :i", i=CATCHALL)
    receipt["before"]["catchall"] = cat
    assert cat and cat[0]["display_name"] == "International Conference on Information Technology", cat

    sid = mint_source(conn, ctx, NAME, source_type="conference", publisher=PUBLISHER, homepage_url=HOMEPAGE,
                      country_code="JO", country="Jordan")
    conn.execute(text("UPDATE sources SET alternate_titles = CAST(:a AS JSONB), publisher_id = :p WHERE id = :id"),
                 {"a": json.dumps(ALT), "p": PUBLISHER_ID, "id": sid})
    receipt["source_id"] = sid
    log(f"MINTED S{sid} conference {NAME!r} alt {ALT} host P{PUBLISHER_ID} homepage {HOMEPAGE} (ZD 31153)")
    receipt["after"]["source"] = rows(conn, "SELECT id, display_name, type, publisher, publisher_id, homepage_url, "
                                            "alternate_titles, country_code, is_oa FROM sources WHERE id = :id", id=sid)
    assert len(receipt["after"]["source"]) == 1


def revert(conn):
    r = json.load(open(RECEIPT_PATH))
    assert r.get("mode") == "apply" and r.get("execute"), "receipt is not an executed apply"
    sid = r["source_id"]
    eps = rows(conn, "SELECT id FROM oai_pmh_endpoint WHERE source_id = :s", s=sid)
    merged = rows(conn, "SELECT loser_id FROM source_merge WHERE winner_id = :s OR loser_id = :s", s=sid)
    issns = rows(conn, "SELECT issn FROM source_issn WHERE source_id = :s", s=sid)
    assert not eps and not merged and not issns, f"S{sid} gained links since the mint ({eps}, {merged}, {issns}); look first"
    n = conn.execute(text("DELETE FROM sources WHERE id = :s AND display_name = :n"), {"s": sid, "n": NAME}).rowcount
    assert n == 1, f"guard: expected 1 source row deleted, got {n}"
    log(f"deleted source S{sid}")


def main():
    try:
        with engine.begin() as conn:
            if REVERT:
                revert(conn)
            else:
                apply(conn)
            if not EXECUTE:
                raise DryRun()
        log("COMMITTED")
        path = RECEIPT_PATH.replace("-receipt.json", "-revert-receipt.json") if REVERT else RECEIPT_PATH
        json.dump(receipt, open(path, "w"), ensure_ascii=False, indent=1, default=str)
        print("receipt:", path)
    except DryRun:
        log("DRY RUN - rolled back (the source id above is not reserved)")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
