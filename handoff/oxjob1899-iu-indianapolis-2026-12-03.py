"""IU Indianapolis ScholarWorks records filed under IUScholarWorks (oxjob #1899, ZD 27175). Written by the #1899 session on desk
2026-12-03 from #2591's script (oxjob2591-feeds-on-wrong-sources-2026-11-24.py: REBIND + RENAME, same guards and revert).

Why: walden binds every repository record to its endpoint's source (CreateLocationsWithSources: endpoint_to_source). The
IU Indianapolis repository's OAI server is registered twice: endpoint 6ad02870b003b57b4b1 (http://scholarworks.iupui.edu/
oai/request) is bound to S4306400987 'IUScholarWorks (Indiana University)', which is Indiana University's OTHER repository
(scholarworks.iu.edu, handle prefix 2022, endpoint ee9a2f2e726c182cb8a); endpoint diwvguqxqjfwsvun4hru (https, same server)
is bound to S4306402593 'Purdue University Indianapolis (Indiana University)', a 2022-10-17 bulk-mint name, apparently cut
from 'Indiana University-Purdue University Indianapolis' (IUPUI, the campus before its 2024 split). The repository's library (ZD 27175, 9 Nov) says
neither name is theirs: they are IU Indianapolis ScholarWorks, https://scholarworks.indianapolis.iu.edu/ (the
OAI Identify's repositoryName, read 3 Dec), IUScholarWorks serves the other IU campuses, and asks that their records NOT be
filed under IUScholarWorks.

Bar (whole population, #1899 work/iu_indianapolis_27175/identity.tsv, openalex_works 3 Dec): every location endpoint
6ad02870b003b57b4b1 put on a work (41.7K locations, 40,075 works, 34,973 visible) carries OAI namespace
scholarworks.indianapolis.iu.edu or scholarworks.iupui.edu (the same repository before IUPUI's 2024 split): 100% IU
Indianapolis records, 0 IUScholarWorks (scholarworks.iu.edu) records. The IUScholarWorks feed ee9a2f2e726c182cb8a is 100%
scholarworks.iu.edu namespace and stays where it is. Every location on the rename target S4306402593 (41.8K locations,
28.7K works) comes from its one endpoint diwvguqxqjfwsvun4hru and carries the same IU Indianapolis namespaces (tgt_pop.sql). Neither source has is_oa true, so no work's is_oa changes through a
source flag. Institution I4388446366 'Indiana University Indianapolis' (ROR 03eftgw80, lineage I592451) checked live.

What it does, in ONE transaction (dry run by default, rolled back):
  RENAME in place S4306402593 (it holds nothing but this repository's https registration: no ISSN, no DataCite client, no
    publisher record, no alternate titles, only endpoint diwvguqxqjfwsvun4hru): name 'IU Indianapolis ScholarWorks',
    host institution I592451 -> I4388446366, homepage NULL -> https://scholarworks.indianapolis.iu.edu/, publisher text
    'Indiana University' -> 'Indiana University Indianapolis', country stays US.
  REBIND endpoint 6ad02870b003b57b4b1 S4306400987 -> S4306402593 (the http registration of the same server joins the https
    one; works that hold both copies then carry two locations on S4306402593, as #2591's rebinds did).
S4306400987 'IUScholarWorks (Indiana University)' itself is not touched. S7407051850 'IU Indianapolis University Library'
(the library's DataCite client iu.pui, 10.7912 DOIs) is not touched.

Run on desk from the openalex-sources checkout or worktree:
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1899-iu-indianapolis-2026-12-03.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1899-iu-indianapolis-2026-12-03.py --execute
Revert: ... --revert [--execute]: the endpoint back to S4306400987 (guarded on S4306402593 and its URL) and S4306402593 back
to its before-row (only if all five written columns still hold what was written); any conflict aborts the whole revert.
Live after the next Sources build + End 2 End.
"""
import json
import os
import sys
import unicodedata
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402

if not __debug__:
    sys.exit("refusing to run under python -O: the guards below are asserts")
EXECUTE = "--execute" in sys.argv
REVERT = "--revert" in sys.argv
JOB = 1899
TICKETS = [27175]
APPROVED = ("oxjob #1899 under standing authority (reversible registry edit; bar: 100% of the endpoint's locations carry the "
            "IU Indianapolis OAI namespace; the repository's own request on ZD 27175)")
RECEIPT_PATH = os.path.join(HERE, "oxjob1899-iu-indianapolis-2026-12-03-receipt.json")

EP, EP_URL = "6ad02870b003b57b4b1", "http://scholarworks.iupui.edu/oai/request"
OLD_SRC, OLD_NAME = 4306400987, "IUScholarWorks (Indiana University)"
OLD_SRC_KEEPS = {"ee9a2f2e726c182cb8a": "http://scholarworks.iu.edu/dspace-oai/request"}  # bound to OLD_SRC after the move
TGT, TGT_NAME = 4306402593, "Purdue University Indianapolis (Indiana University)"
TGT_EPS = {"diwvguqxqjfwsvun4hru": "https://scholarworks.iupui.edu/oai/request"}  # bound to TGT before the move
HOSTS_RE = "scholarworks\\.(indianapolis\\.iu|iupui)\\.edu"
RENAME_COLS = ["display_name", "institution_id", "homepage_url", "country_code", "publisher"]
BEFORE_EXPECTED = {"display_name": TGT_NAME, "institution_id": 592451, "homepage_url": None, "country_code": "US",
                   "publisher": "Indiana University"}
NEW = {"display_name": "IU Indianapolis ScholarWorks", "institution_id": 4388446366,
       "homepage_url": "https://scholarworks.indianapolis.iu.edu/", "country_code": "US",
       "publisher": "Indiana University Indianapolis"}
SRC_COLS = ("id, display_name, type, issn_l, issns, datacite_ids, publisher, publisher_id, institution_id, homepage_url, "
            "country_code, is_oa, alternate_titles, updated_date")

receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE,
           "mode": "revert" if REVERT else "apply", "job": JOB, "tickets": TICKETS, "approved_by": APPROVED,
           "before": {}, "actions": [], "after": {}, "moves": [], "renames": [], "revert": []}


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


def norm(s):
    return " ".join(unicodedata.normalize("NFC", s or "").strip().lower().split())


def source(conn, sid, name=None, typ=None):
    r = rows(conn, f"SELECT {SRC_COLS} FROM sources WHERE id = :id FOR UPDATE", id=sid)
    assert len(r) == 1, f"source S{sid} not found (merged?)"
    if name is not None:
        assert norm(r[0]["display_name"]) == norm(name), (sid, r[0]["display_name"])
    if typ is not None:
        assert r[0]["type"] == typ, (sid, r[0]["type"])
    return r[0]


def bound(conn, sid):
    return {r["id"]: r["pmh_url"] for r in rows(conn, "SELECT id, pmh_url FROM oai_pmh_endpoint WHERE source_id = :id", id=sid)}


def apply(conn):
    old = source(conn, OLD_SRC, OLD_NAME, "repository")
    tgt = source(conn, TGT, TGT_NAME, "repository")
    assert not tgt["issn_l"] and not tgt["issns"], (TGT, "has an ISSN: stop, look")
    assert not tgt["datacite_ids"], (TGT, "has a DataCite client: stop, look")
    assert tgt["publisher_id"] is None, (TGT, "linked to a publisher record: stop, look")
    assert not tgt["alternate_titles"], (TGT, "has alternate titles: stop, look", tgt["alternate_titles"])
    for c, v in BEFORE_EXPECTED.items():
        cur = int(tgt[c]) if c == "institution_id" and tgt[c] is not None else tgt[c]
        assert cur == v, (TGT, c, "changed since the dry run was reviewed", cur)
    assert bound(conn, TGT) == TGT_EPS, (TGT, "bound endpoints changed", bound(conn, TGT))
    assert bound(conn, OLD_SRC) == {EP: EP_URL, **OLD_SRC_KEEPS}, (OLD_SRC, "bound endpoints changed", bound(conn, OLD_SRC))
    er = rows(conn, "SELECT id, pmh_url, pmh_set, source_id, status, is_journal_host FROM oai_pmh_endpoint WHERE id = :id "
                    "FOR UPDATE", id=EP)
    assert len(er) == 1, f"endpoint {EP} not found"
    e = er[0]
    assert int(e["source_id"]) == OLD_SRC, f"{EP} is bound to {e['source_id']}, not S{OLD_SRC}: already moved? nothing written"
    assert e["pmh_url"] == EP_URL and not e["pmh_set"] and e["is_journal_host"] in (False, None), e
    for d in rows(conn, "SELECT id, pmh_set, is_journal_host FROM oai_pmh_endpoint WHERE id = ANY(:ids)", ids=list(TGT_EPS)):
        assert not d["pmh_set"] and d["is_journal_host"] in (False, None), d
    dup = rows(conn, "SELECT id, display_name, type, homepage_url FROM sources WHERE id <> :t AND (lower(display_name) = "
                     "lower(:n) OR homepage_url ~* :h)", t=TGT, n=NEW["display_name"], h=HOSTS_RE)
    assert not dup, f"a source already carries the name or homepage: look first: {dup}"
    eps = {r["id"]: r["pmh_url"] for r in rows(conn, "SELECT id, pmh_url FROM oai_pmh_endpoint WHERE pmh_url ~* :h", h=HOSTS_RE)}
    assert eps == {EP: EP_URL, **TGT_EPS}, f"another registration of this repository exists: look first: {eps}"
    receipt["before"] = {"endpoint": e, "old_source": old, "target": tgt, "old_source_endpoints": bound(conn, OLD_SRC),
                         "target_endpoints": bound(conn, TGT)}

    sets = ", ".join(f"{c} = :{c}" for c in RENAME_COLS)
    done = rows(conn, f"UPDATE sources SET {sets}, updated_date = now() WHERE id = :id AND display_name = :old "
                      f"AND type = 'repository' RETURNING {SRC_COLS}", id=TGT, old=tgt["display_name"], **NEW)
    assert len(done) == 1, f"guard: rename of S{TGT} hit {len(done)} rows"
    log(f"S{TGT} renamed '{TGT_NAME}' -> '{NEW['display_name']}' (I{NEW['institution_id']}, {NEW['homepage_url']})")
    receipt["renames"].append({"source": TGT, "before": {c: tgt[c] for c in RENAME_COLS}, "after": NEW})

    moved = rows(conn, "UPDATE oai_pmh_endpoint SET source_id = :new WHERE id = :ep AND source_id = :old AND pmh_url = :url "
                       "AND pmh_set IS NULL AND coalesce(is_journal_host, false) = false "
                       "RETURNING id, pmh_url, pmh_set, source_id, status", new=TGT, ep=EP, old=OLD_SRC, url=EP_URL)
    assert len(moved) == 1, f"guard: expected 1 row re-bound for {EP}, got {len(moved)}; nothing written"
    log(f"{EP} ({EP_URL}) S{OLD_SRC} '{OLD_NAME}' -> S{TGT} '{NEW['display_name']}'")
    receipt["moves"].append({"endpoint": EP, "pmh_url": EP_URL, "old_source": OLD_SRC, "new_source": TGT})
    receipt["revert"] = ["run_registry.py handoff/oxjob1899-iu-indianapolis-2026-12-03.py --revert --execute (guarded, one "
                         "transaction; reads this receipt, or the -pending one if the final write never happened)"]

    receipt["after"]["endpoints"] = rows(conn, "SELECT e.id, e.pmh_url, e.source_id, s.display_name, s.institution_id "
                                               "FROM oai_pmh_endpoint e JOIN sources s ON s.id = e.source_id "
                                               "WHERE e.source_id = ANY(:ids) ORDER BY e.id", ids=[OLD_SRC, TGT])
    receipt["after"]["sources"] = rows(conn, f"SELECT {SRC_COLS} FROM sources WHERE id = ANY(:ids) ORDER BY id",
                                       ids=[OLD_SRC, TGT])
    assert bound(conn, OLD_SRC) == OLD_SRC_KEEPS and bound(conn, TGT) == {**TGT_EPS, EP: EP_URL}
    for r in receipt["after"]["endpoints"]:
        log(f"after: {r['id']} {r['pmh_url']} -> S{r['source_id']} '{r['display_name']}' I{r['institution_id']}")


def revert(conn):
    src = RECEIPT_PATH if os.path.exists(RECEIPT_PATH) else RECEIPT_PATH.replace(".json", "-pending.json")
    with open(src) as fh:  # the pending copy is written inside the transaction, before the commit; the guards below
        r = json.load(fh)  # check the live rows, so a pending receipt of an apply that never committed reverts nothing
    log(f"revert reads {os.path.basename(src)}")
    assert r.get("mode") == "apply" and r.get("execute"), "receipt is not an executed apply"
    receipt["before"]["applied_receipt"] = {"run_at": r["run_at"], "moves": r["moves"], "renames": r["renames"]}
    for m in r["moves"]:
        back = rows(conn, "UPDATE oai_pmh_endpoint SET source_id = :o WHERE id = :ep AND source_id = :new AND pmh_url = :url "
                          "RETURNING id, source_id", o=m["old_source"], ep=m["endpoint"], new=m["new_source"], url=m["pmh_url"])
        assert len(back) == 1, f"guard: {m['endpoint']} is not on S{m['new_source']} any more"
        log(f"{m['endpoint']}: S{m['new_source']} -> S{m['old_source']}")
    for rn in r["renames"]:
        sets = ", ".join(f"{c} = :{c}" for c in RENAME_COLS)
        b = {c: (int(v) if c == "institution_id" and v is not None else v) for c, v in rn["before"].items()}
        guard = " AND ".join(f"{c} IS NOT DISTINCT FROM :cur_{c}" for c in RENAME_COLS)
        n = conn.execute(text(f"UPDATE sources SET {sets}, updated_date = now() WHERE id = :id AND {guard}"),
                         {"id": rn["source"], **b, **{f"cur_{c}": v for c, v in rn["after"].items()}}).rowcount
        assert n == 1, f"guard: S{rn['source']} changed since it was written: {rn['after']}"
        log(f"S{rn['source']}: back to '{b['display_name']}'")


def main():
    try:
        with engine.begin() as conn:
            if REVERT:
                revert(conn)
            else:
                apply(conn)
            if not EXECUTE:
                raise DryRun()
            # written before the commit, so the before-rows survive a crash between commit and the final receipt
            pend = RECEIPT_PATH.replace(".json", ("-revert" if REVERT else "") + "-pending.json")
            assert REVERT or not os.path.exists(RECEIPT_PATH), "an executed receipt exists already: refusing to run twice"
            with open(pend, "w") as fh:
                json.dump(receipt, fh, ensure_ascii=False, indent=1, default=str)
                fh.flush()
                os.fsync(fh.fileno())
        log("COMMITTED")
        path = RECEIPT_PATH.replace("-receipt.json", "-revert-receipt.json") if REVERT else RECEIPT_PATH
        with open(path + ".tmp", "w") as fh:
            json.dump(receipt, fh, ensure_ascii=False, indent=1, default=str)
        os.replace(path + ".tmp", path)
        os.remove(pend)
        print("receipt:", path)
    except DryRun:
        log("DRY RUN - rolled back")
    print("RECEIPT")
    print(json.dumps(receipt, ensure_ascii=False, default=str)[:3000])


if __name__ == "__main__":
    main()
