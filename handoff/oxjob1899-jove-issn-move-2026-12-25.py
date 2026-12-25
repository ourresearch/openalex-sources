"""oxjob #1899 (25 Dec 2026): ISSN 2834-8400 is a separate serial, not the Journal of Visualized Experiments.

  ISSN Portal (read 4 and 18 Dec): 2834-8400 is a confirmed record with its
  own ISSN-L 2834-8400, key title 'JoVE encyclopedia of experiments. Biological techniques', online, US,
  www.jove.com/encyclopedia-of-experiments/biological-techniques. 1940-087X: key title 'Journal of visualized experiments',
  ISSN-L 1940-087X.
  Crossref (read 25 Dec): /journals/2834-8400 lists only 2834-8400 (743 DOIs, all issued 2026-09, MyJoVE Corporation, member
  2098); every one of the 743 works carries ISSN 2834-8400 alone and none carries 1940-087X; /journals/1940-087X lists only
  1940-087X (30,594 DOIs). OpenAlex: 713 of the 743 are works, 679 primary on S199738284, 34 on S7407054065.
  Our registry pairs them on S199738284 (likely a guarded name link from the Crossref journal record, whose title is
  'Journal of Visualized Experiments'), so Unpaywall records print journal_issns '1940-087X,2834-8400'.

What it does, ONE transaction, dry run by default (--execute to commit):
  1. Guards: S199738284 is 'Journal of Visualized Experiments' with issn_l 1940-087X and exactly the ISSNs {1940-087X,
     2834-8400}; no other source holds 2834-8400; no source is named the new name.
  2. Detach 2834-8400 from S199738284 (DELETE 1 source_issn row; re-derive its issns cache). issn_l stays 1940-087X.
  3. Mint 'JoVE Encyclopedia of Experiments: Biological Techniques' (journal, US, publisher_id 4310320416 MyJOVE, the host
     S199738284 uses) holding 2834-8400 as its issn_l, with override_timestamp set so the Crossref journals feed (title
     'Journal of Visualized Experiments') can't rename it, and the key title as an alternate title. Without a source that
     owns 2834-8400, the feed's name fallback would link the ISSN back or mint a fifth 'Journal of Visualized Experiments'.
  Policy: the ISSN Portal decides what an ISSN is; D5 (RULINGS § 3 Coverage, 16 Nov: a venue a third party confirms gets
  its own source). OA: is_oa false as minted (JoVE is subscription; no curation).

Revert (receipt names the minted id):
  BEGIN; DELETE FROM source_issn WHERE source_id = <sid>; DELETE FROM sources WHERE id = <sid>;
  INSERT INTO source_issn (source_id, issn, is_issn_l) VALUES (199738284, '2834-8400', FALSE);
  UPDATE sources SET issns = ARRAY['1940-087X', '2834-8400'], updated_date = now() WHERE id = 199738284; COMMIT;
Run on desk:  cp <this file> ~/ox/openalex-sources/handoff/oxjob1899-jove-issn-move-2026-12-25.py && cd ~/ox/openalex-sources &&
  python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1899-jove-issn-move-2026-12-25.py [--execute]
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402
from db import engine  # noqa: E402
from sources_lib import insert_issns, sync_issn_l_flags  # noqa: E402

EXECUTE = "--execute" in sys.argv
OLD = 199738284
OLD_NAME = "Journal of Visualized Experiments"
KEEP = {"1940-087X"}
MOVE = "2834-8400"
NEW = dict(display_name="JoVE Encyclopedia of Experiments: Biological Techniques", type="journal", issn_l=MOVE,
           publisher="MyJoVE Corporation", publisher_id=4310320416,
           homepage_url="https://www.jove.com/encyclopedia-of-experiments/biological-techniques",
           country_code="US", country="United States",
           alternate_titles=["JoVE encyclopedia of experiments. Biological techniques"],
           display_name_before_override="Journal of Visualized Experiments")


class DryRun(Exception):
    pass


def row(conn, sid):
    r = conn.execute(text("SELECT id, display_name, type, issn_l, issns, publisher_id, publisher, institution_id, homepage_url, "
                          "country_code, alternate_titles, override_timestamp, display_name_before_override "
                          "FROM sources WHERE id = :id"), {"id": sid}).mappings().fetchone()
    return None if r is None else {k: (None if v is None else (v if isinstance(v, (int, list)) else str(v))) for k, v in r.items()}


receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 1899, "tickets": [29027],
           "before": {}, "after": {}, "minted": None}
try:
    with engine.begin() as conn:
        old = row(conn, OLD)
        receipt["before"][str(OLD)] = old
        assert old is not None, "S199738284 missing"
        assert old["display_name"] == OLD_NAME, f"identity: {old['display_name']!r}"
        assert old["issn_l"] == "1940-087X", f"issn_l {old['issn_l']!r}"
        own = {r[0] for r in conn.execute(text("SELECT issn FROM source_issn WHERE source_id = :id FOR UPDATE"), {"id": OLD})}
        assert own == KEEP | {MOVE}, f"S199738284 ISSNs {sorted(own)}, expected {sorted(KEEP | {MOVE})}"
        p = conn.execute(text("SELECT count(*) FROM sources WHERE publisher_id = :p"), {"p": NEW["publisher_id"]}).scalar()
        assert p > 0, "P4310320416 hosts no source: wrong id?"
        clash = conn.execute(text("SELECT id FROM sources WHERE lower(display_name) = lower(:n)"), {"n": NEW["display_name"]}).fetchall()
        assert not clash, f"a source already has the new name: {clash}"
        n = conn.execute(text("DELETE FROM source_issn WHERE source_id = :id AND issn = :i AND NOT is_issn_l"),
                         {"id": OLD, "i": MOVE}).rowcount
        assert n == 1, f"detach rowcount {n}"
        sync_issn_l_flags(conn, OLD)
        conn.execute(text("UPDATE sources SET updated_date = now() WHERE id = :id"), {"id": OLD})
        held = conn.execute(text("SELECT source_id FROM source_issn WHERE issn = :i"), {"i": MOVE}).fetchall()
        assert not held, f"{MOVE} still held by {held}"
        sid = conn.execute(text(
            "INSERT INTO sources (display_name, type, issn_l, publisher, publisher_id, homepage_url, country_code, country, is_oa, "
            "alternate_titles, override_timestamp, display_name_before_override) "
            "VALUES (:dn, :t, :l, :pub, :pid, :url, :cc, :co, FALSE, CAST(:alt AS JSONB), now(), :dbo) RETURNING id"),
            {"dn": NEW["display_name"], "t": NEW["type"], "l": NEW["issn_l"], "pub": NEW["publisher"], "pid": NEW["publisher_id"],
             "url": NEW["homepage_url"], "cc": NEW["country_code"], "co": NEW["country"],
             "alt": json.dumps(NEW["alternate_titles"], ensure_ascii=False), "dbo": NEW["display_name_before_override"]}).scalar()
        insert_issns(conn, sid, [MOVE], MOVE)
        receipt["minted"] = sid
        receipt["after"][str(OLD)] = row(conn, OLD)
        receipt["after"][str(sid)] = row(conn, sid)
        a_old, a_new = receipt["after"][str(OLD)], receipt["after"][str(sid)]
        assert a_old["issns"] == ["1940-087X"] and a_old["issn_l"] == "1940-087X", a_old
        assert a_new["issns"] == [MOVE] and a_new["issn_l"] == MOVE and a_new["override_timestamp"], a_new
        print(f"S{OLD}: ISSNs {sorted(own)} -> {a_old['issns']}; minted S{sid} {NEW['display_name']!r} with {a_new['issns']}")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT")
print(json.dumps(receipt, ensure_ascii=False, default=str))
