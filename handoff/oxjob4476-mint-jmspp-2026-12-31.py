"""oxjob #4476 (one support system #2363, problem worker run-6fe0ed07e5b446d2, off desk 31 Dec 2026), ZD 31881: mint
'The Journal of Multidisciplinary Studies in Professional Practice' (JMSPP; ISSN-less, SG, International Business Strategies
Pte Ltd) and register its own OJS OAI-PMH feed, from
~/ox/oxjobs/working/mint-source-the-journal-of-multidisciplinar-zd31881/work/desk_add_journal_row_31881_2026-12-31.json.

Step 1, same code path as `python -m jobs.add_journal apply --json ...` (ONE transaction, dry run by default): mint_source
(type journal, no ISSN, publisher text, homepage, SG) and REGISTER endpoint https://jmspp.com/index.php/jmspp/oai set jmspp
(oai_dc, journal_host). add_journal refuses it if an ISSN-less source with the same name appeared (issnless_namesake) and
holds the feed if a row on jmspp.com could harvest the same records (#1418). No source_oa_override (on_lists and
curated_is_oa blank on purpose: the OA flag is a users-api curation, LANE.md #1224).

Step 2, its own transaction (a dry run rolls it back too): on the source step 1 minted, set alternate_titles ['JMSPP'],
apc_usd 100 and apc_prices [USD 100] (the journal's own fee policy, https://jmspp.com/index.php/jmspp/about/submissions#apc:
US$100 invoiced after acceptance, with waivers). Guarded on: the name, type journal, no ISSN, no host, no APC and no
alternate titles yet. Prints the row before and after.
In a dry run the mint is rolled back and the id is not real, so step 2 is shown, not run; --execute runs both.

Policy choice: follows D5 (RULINGS § 3 Coverage, 16 Nov 2026), precedent new_journal_witnessed_is_added_doi_less_and_new_too
(BJEAS #3606, AXIONIS #4207) and the APC ruling (26 Nov 2026: outside the ScholCommLab dataset and DOAJ, the journal's own page
decides), as AIJITL #4097 (S7407165946, apc_usd 35). No card: 13 works, no paying customer.
Revert: jobs.delete_endpoints on <eid> (a plain DELETE is refused, migration 034); then DELETE FROM sources WHERE id = <sid>;
  after a harvest also the 13 native ids oai:ojs2.jmspp.com:article/{5,15,16,17,18,19,23,25,27,28,30,32,34} on
  openalex.works.location_denylist. Step 2 alone: UPDATE sources SET alternate_titles = NULL, apc_usd = NULL,
  apc_prices = NULL WHERE id = <sid>;
Run on desk:  cp <this file> ~/ox/openalex-sources/handoff/oxjob4476-mint-jmspp-2026-12-31.py && cd ~/ox/openalex-sources &&
  python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob4476-mint-jmspp-2026-12-31.py [--execute]
"""
import importlib.util
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
spec = importlib.util.spec_from_file_location("add_journal", os.path.join(ROOT, "jobs", "add_journal.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402

NAME = "The Journal of Multidisciplinary Studies in Professional Practice"
PMH_URL = "https://jmspp.com/index.php/jmspp/oai"
ROWS = os.environ.get("OXJOB4476_ROWS") or os.path.expanduser(
    "~/ox/oxjobs/working/mint-source-the-journal-of-multidisciplinar-zd31881/work/desk_add_journal_row_31881_2026-12-31.json")
EXTRA = ("alt_titles", "apc_usd", "apc_prices")
EXECUTE = "--execute" in sys.argv
COLS = ("id, display_name, type, issn_l, publisher, publisher_id, institution_id, homepage_url, country_code, country, "
        "apc_usd, apc_prices, alternate_titles, is_oa")

rows = json.load(open(ROWS, encoding="utf-8"))
assert len(rows) == 1, rows
r = rows[0]
assert r["display_name"] == NAME and r["issns"] == "" and not r.get("source_id"), r
assert r["pmh_url"] == PMH_URL and r["pmh_set"] == "jmspp", r
assert r["alt_titles"] == ["JMSPP"] and r["apc_usd"] == 100, r
assert r["apc_prices"] == [{"price": 100, "currency": "USD"}], r
assert not r.get("on_lists") and not r.get("curated_is_oa"), "no source_oa_override: is_oa is a curation"

receipt = mod.apply("--json " + ROWS, execute=EXECUTE, rows=[{k: v for k, v in r.items() if k not in EXTRA}])
if receipt["refused"] or receipt["held"] or len(receipt["minted"]) != 1 or receipt["updated"] or len(receipt["endpoints"]) != 1:
    print("STOP: step 1 did not mint exactly one source with its one feed; step 2 not run. Read the receipt above "
          "(a dry run wrote nothing; with --execute, anything it committed is in its COMMITTED receipt).")
    sys.exit(2)

follow = {"step1": "minted", "execute": EXECUTE, "endpoint": receipt["endpoints"][0]}
if not EXECUTE:
    follow["planned"] = {k: r[k] for k in EXTRA}
    follow["note"] = "dry run: the mint was rolled back, so step 2 runs only with --execute"
else:
    sid = int(receipt["minted"][0]["source_id"])
    with engine.connect() as conn:
        tx = conn.begin()
        before = dict(conn.execute(text(f"SELECT {COLS} FROM sources WHERE id = :sid FOR UPDATE"), {"sid": sid}).mappings().one())
        issns = [x[0] for x in conn.execute(text("SELECT issn FROM source_issn WHERE source_id = :sid"), {"sid": sid})]
        assert issns == [], ("the new source has ISSNs", issns)
        n = conn.execute(text(
            "UPDATE sources SET alternate_titles = CAST(:alt AS JSONB), apc_usd = :usd, "
            "apc_prices = CAST(:ap AS JSONB), updated_date = now() "
            "WHERE id = :sid AND display_name = :dn AND type = 'journal' AND issn_l IS NULL "
            "AND publisher_id IS NULL AND institution_id IS NULL AND apc_usd IS NULL "
            "AND (apc_prices IS NULL OR apc_prices = '[]'::jsonb) "
            "AND (alternate_titles IS NULL OR alternate_titles = '[]'::jsonb)"),
            {"alt": json.dumps(r["alt_titles"]), "usd": r["apc_usd"], "ap": json.dumps(r["apc_prices"]),
             "sid": sid, "dn": NAME}).rowcount
        if n != 1:
            tx.rollback()
            print("STOP: step 2 guard failed (the new source has another name, an ISSN, a host, an APC or alternate "
                  "titles already); nothing written by step 2. Step 1 is committed. Before:",
                  json.dumps(before, default=str, ensure_ascii=False))
            sys.exit(3)
        after = dict(conn.execute(text(f"SELECT {COLS} FROM sources WHERE id = :sid"), {"sid": sid}).mappings().one())
        tx.commit()
    follow.update({"source_id": sid, "before": before, "after": after, "committed": True})
print("FOLLOW-UP RECEIPT")
print(json.dumps(follow, default=str, ensure_ascii=False))
