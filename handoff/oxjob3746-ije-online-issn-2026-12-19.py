"""oxjob #3746 (support factory #2254, ZD 28927): add the online ISSN 2224-6304 to Israel Journal of Entomology
(S2764455000), which holds only its print ISSN 0075-1243.

Why: the journal's Zenodo DataCite records name 2224-6304 as their container (IsPartOf), so the works whose primary
location is a Zenodo DOI stay on Zenodo (S4306400562) or UnitusOpen (S4377196492) instead of the journal. With the ISSN
on the source, the DataCite container-ISSN tier binds those DOI locations to S2764455000 on the next night (precedent
#3639, BLJ: 1,090/1,090 Zenodo DOI locations bound the first night).
Evidence: https://portal.issn.org/resource/ISSN/2224-6304 = 'Israel journal of entomology (Online)', ISSN-L 0075-1243;
the journal's site prints 'ISSN (print) 0075-1243, ISSN (online) 2224-6304'; /sources?filter=issn:2224-6304 = 0.
Scope read on desk 19 Dec 17:40 CT: DataCite holds 350 Zenodo DOIs naming 2224-6304 (344 Text/JournalArticle, 6 image or
audiovisual); they are 184 OpenAlex works, 161 already primary on S2764455000, 20 on Zenodo, 2 on UnitusOpen, 1 on
another journal (W959661744, a pre-existing mismerge).

Guards (any failure aborts, nothing written):
  - S2764455000 exists, is named 'Israel journal of entomology' (case-insensitive), issn_l = 0075-1243;
  - no source_issn row holds 2224-6304 (on any source), unless it is already on S2764455000 (then: done, no write).
Writes (ONE transaction, dry run unless --execute): one source_issn row (2224-6304, is_issn_l false), sources.issns
re-derived (ISSN-L first: ['0075-1243', '2224-6304']), issn_l unchanged, updated_date = now().

Run on desk:
    cd ~/ox/openalex-sources && python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py \
      handoff/oxjob3746-ije-online-issn-2026-12-19.py [--execute]

Revert (one transaction):
    DELETE FROM source_issn WHERE source_id = 2764455000 AND issn = '2224-6304';
    then sources_lib.refresh_issns_column(conn, 2764455000) and UPDATE sources SET updated_date = now() WHERE id = 2764455000;
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text

from db import engine
from sources_lib import insert_issns, refresh_issns_column

EXECUTE = "--execute" in sys.argv[1:]
SOURCE_ID = 2764455000
NAME = "israel journal of entomology"
ISSN_L = "0075-1243"
ADD = "2224-6304"


def state(conn):
    row = conn.execute(text("SELECT display_name, issn_l, issns, updated_date FROM sources WHERE id = :id"),
                       {"id": SOURCE_ID}).mappings().fetchone()
    rows = conn.execute(text("SELECT issn, is_issn_l FROM source_issn WHERE source_id = :id ORDER BY issn"),
                        {"id": SOURCE_ID}).fetchall()
    return {"display_name": row["display_name"], "issn_l": row["issn_l"], "issns": list(row["issns"] or []),
            "updated_date": str(row["updated_date"]), "source_issn": [[r[0], r[1]] for r in rows]} if row else None


def main():
    receipt = {"job": 3746, "ticket": "ZD 28927", "source": f"S{SOURCE_ID}", "add_issn": ADD, "execute": EXECUTE,
               "run_at": datetime.now(timezone.utc).isoformat()}
    conn = engine.connect()
    tx = conn.begin()
    try:
        before = state(conn)
        receipt["before"] = before
        assert before, "source missing"
        assert before["display_name"].strip().lower() == NAME, f"name drift: {before['display_name']!r}"
        assert before["issn_l"] == ISSN_L, f"issn_l drift: {before['issn_l']!r}"
        holder = conn.execute(text("SELECT source_id FROM source_issn WHERE issn = :i"), {"i": ADD}).scalar()
        if holder == SOURCE_ID:
            receipt["result"] = "done already, no write"
        else:
            assert holder is None, f"{ADD} sits on S{holder}"
            insert_issns(conn, SOURCE_ID, [ADD], ISSN_L)
            refresh_issns_column(conn, SOURCE_ID)
            conn.execute(text("UPDATE sources SET updated_date = now() WHERE id = :id"), {"id": SOURCE_ID})
            receipt["result"] = "written" if EXECUTE else "rehearsal, rolled back"
        after = state(conn)
        receipt["after"] = after
        assert after["issn_l"] == ISSN_L
        assert after["issns"] == [ISSN_L, ADD], after["issns"]
        assert after["source_issn"] == [[ISSN_L, True], [ADD, False]], after["source_issn"]
        if EXECUTE:
            tx.commit()
        else:
            tx.rollback()
    except Exception as e:
        tx.rollback()
        receipt["result"] = f"aborted, nothing written: {e}"
        print("RECEIPT")
        print(json.dumps(receipt, indent=1, default=str))
        sys.exit(1)
    finally:
        conn.close()
    if EXECUTE:
        with engine.connect() as c:
            receipt["read_back"] = state(c)
    print("RECEIPT")
    print(json.dumps(receipt, indent=1, default=str))


if __name__ == "__main__":
    main()
