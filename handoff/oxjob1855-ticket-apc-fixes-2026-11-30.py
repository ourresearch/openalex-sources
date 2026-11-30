"""Registry fixes for ZD 28445 and ZD 28499 (oxjob #1855, support factory #2254): two journals whose publisher wrote in
with the journal's APC. Written off desk 2026-11-30 (lane #2263); RUN ON DESK (sources-registry rows, lanes_registry
route, #1831), in the same sitting as oxjob1855-doaj-fee-fill-2026-11-26.py.

What and why (each value is the journal's own statement; RULINGS APC row 26 Nov: where sources disagree the journal's own
page decides; APC is not a users-api curation property, so registry rows as #188 / #1855 IHES / #1742 did):

  S63591620 Raumforschung und Raumordnung | Spatial Research and Planning (oekom; ZD 28445). The record shows Springer-era prices (USD 2,760 / EUR 2,240 / GBP 1,890, ScholCommLab 2019 only).
    - https://rur.oekom.de/index.php/rur/about (30 Nov 2026): "Since 2026, RuR has been published as a Diamond Open
      Access journal. It is freely accessible to all readers and does not charge publication fees."
    - Wayback 2024 of the same page: "article processing charges (APCs), of EUR 250 plus VAT are incurred."
    - DOAJ 1869-4179 (API 30 Nov): apc.has_apc false.
    apc_usd 2760 -> 0; apc_prices [USD 2760, EUR 2240, GBP 1890] -> [{"price": 0, "currency": "USD"}] (#188 / edge-fill
    explicit-zero convention). apc_usd_by_year {"2019": 2760} -> keeps 2019 (ScholCommLab's own observation, RULINGS:
    its observed years stand) + 2021-2025 = EUR 250 at the dataset's own yearly EUR->USD rates
    (scholcommlab_apc_dataset_2019_2025_conversion_rates: 1.18341, 1.05365, 1.08172, 1.08250, 1.12998 -> 296, 263,
    270, 271, 282) + 2026 = 0. apc_prices_by_year: 2019 kept; 2021-2025 [{"price": 250, "currency": "EUR"}]; 2026 the
    single USD 0 entry (butler_apc's zero convention).
    Effect, today's walden rule (oa_status reads the current apc_usd): 2,747 gold works -> diamond (all years; the year
    rule, #1855 Next Actions 1-2, later makes 2021-2025 gold again at EUR 250); apc_list: 2021-2025 works USD 263-296
    (exact-year hit), 2019 keeps 2760, other years 0 USD. ~2,812 works re-stamped.

  S4210169493 BRAIN. Broad Research in Artificial Intelligence and Neuroscience (EduSoft; ZD 28499). The record shows EUR 150 (USD 161), not the current fee.
    - https://brain.edusoft.ro/index.php/brain/about/submissions (30 Nov 2026), Author Fees: "This journal charges the
      following author fees. Open Access Fee: 1200.00 (EUR)". Not in DOAJ, not in the ScholCommLab dataset.
    apc_prices [EUR 150] -> [{"price": 1200, "currency": "EUR"}]; apc_usd 161 -> 1315 (ECB 27 Nov 2026 1.0957).
    Effect: oa_status unchanged (gold); apc_list / apc_paid EUR 150 -> EUR 1,200 on its ~1,426 works.

Guards: each source must still hold the BEFORE values below (else that source is skipped and reported, nothing written
for it); already at AFTER is reported "already done"; is_oa recomputes to no change.

Run on desk from the openalex-sources checkout (copy this file to handoff/oxjob1855-ticket-apc-fixes-2026-11-30.py):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-ticket-apc-fixes-2026-11-30.py [--execute]
Dry run by default (ONE transaction, rolled back); prints the RECEIPT. Expect "written 2 of 2; is_oa unchanged".
--execute writes handoff/oxjob1855-ticket-apc-fixes-receipt-<UTC>.json.
Timing: same as the DOAJ fill: after night 2026-11-30 published, before 17:00 CT (the 23:00 UTC mirror sync carries
it; the 03:00 UTC sync at the run's start also would), and never after 19:30 CT.
Revert (per source, from the receipt's before values):
    UPDATE sources SET apc_usd = <before>, apc_prices = '<before>'::jsonb, apc_usd_by_year = '<before>'::jsonb,
           apc_prices_by_year = '<before>'::jsonb WHERE id IN (63591620, 4210169493);
Gotcha: jobs.butler_apc (manual reruns only) rewrites apc_usd_by_year / apc_prices_by_year for every journal its dataset
covers: a rerun puts RuR's by-year series back to {"2019": 2760} (its apc_usd stays 0: RuR's rows end 2019, outside the
recency window). Re-apply after any butler_apc rerun until #1855 ships a guard.
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))


def prices(*pairs):
    return [{"price": p, "currency": c} for p, c in pairs]


RUR_2019 = prices((2760, "USD"), (2240, "EUR"), (1890, "GBP"))
FIXES = {
    63591620: {
        "note": "ZD 28445 RuR: diamond since 2026, EUR 250 + VAT 2021-2025 (rur.oekom.de/index.php/rur/about; "
                "Wayback 2024; DOAJ 1869-4179 has_apc false)",
        "before": {"apc_usd": 2760, "apc_prices": RUR_2019, "apc_usd_by_year": {"2019": 2760},
                   "apc_prices_by_year": {"2019": RUR_2019}},
        "after": {"apc_usd": 0, "apc_prices": prices((0, "USD")),
                  "apc_usd_by_year": {"2019": 2760, "2021": 296, "2022": 263, "2023": 270, "2024": 271, "2025": 282,
                                      "2026": 0},
                  "apc_prices_by_year": {"2019": RUR_2019,
                                         **{y: prices((250, "EUR")) for y in ("2021", "2022", "2023", "2024", "2025")},
                                         "2026": prices((0, "USD"))}},
    },
    4210169493: {
        "note": "ZD 28499 BRAIN: Open Access Fee EUR 1,200 (brain.edusoft.ro/index.php/brain/about/submissions, "
                "Author Fees); USD at ECB 27 Nov 2026 1.0957",
        "before": {"apc_usd": 161, "apc_prices": prices((150, "EUR")), "apc_usd_by_year": None,
                   "apc_prices_by_year": None},
        "after": {"apc_usd": 1315, "apc_prices": prices((1200, "EUR")), "apc_usd_by_year": None,
                  "apc_prices_by_year": None},
    },
}
KEYS = ["apc_usd", "apc_prices", "apc_usd_by_year", "apc_prices_by_year"]
COLS = ["id", "display_name", "is_oa", "is_in_doaj"] + KEYS


def _load(v):
    return json.loads(v) if isinstance(v, str) else v


def norm(k, v):
    """Comparable form of one column value (JSONB arrives as dict/list, or str through some drivers)."""
    v = _load(v)
    if v is None:
        return None
    if k == "apc_usd":
        return int(v)
    if k == "apc_usd_by_year":
        return sorted((str(y), int(round(float(p)))) for y, p in v.items()) or None
    if k == "apc_prices_by_year":
        return sorted((str(y), sorted((int(round(float(p["price"]))), p["currency"].upper()) for p in ps))
                      for y, ps in v.items()) or None
    if k == "apc_prices":
        return sorted((int(round(float(p["price"]))), p["currency"].upper()) for p in v) or None
    return v


def same(state, want):
    return all(norm(k, state[k]) == norm(k, want[k]) for k in KEYS)


def decide(sid, r):
    """'done' | 'write' | 'drift: ...' for one source (never raises on drift: that source is skipped)."""
    if r is None:
        return "drift: not in sources (merged or deleted)"
    if r["is_oa"] is not True:
        return f"drift: is_oa is {r['is_oa']}"
    fix = FIXES[sid]
    if same(r, fix["after"]):
        return "done"
    if same(r, fix["before"]):
        return "write"
    return "drift: " + json.dumps({k: _load(r[k]) for k in KEYS if norm(k, r[k]) != norm(k, fix["before"][k])},
                                  default=str)


def main():
    from sqlalchemy import text
    from db import engine
    from sources_lib import recompute_is_oa

    execute = "--execute" in sys.argv
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": execute,
               "job": "oxjob #1855, ZD 28445 + ZD 28499", "sources": []}

    def row(conn, sid):
        r = conn.execute(text(f"SELECT {', '.join(COLS)} FROM sources WHERE id = :id FOR UPDATE"),
                         {"id": sid}).mappings().fetchone()
        return None if r is None else {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in dict(r).items()}

    written = 0
    with engine.begin() as conn:
        stray = recompute_is_oa(conn)
        assert stray == 0, f"is_oa out of step on {stray} sources before this batch: stop and look"
        for sid, fix in FIXES.items():
            r = row(conn, sid)
            what = decide(sid, r)
            entry = {"id": sid, "note": fix["note"], "decision": what, "before": r, "after": None}
            if what == "write":
                a = fix["after"]
                n = conn.execute(text(
                    "UPDATE sources SET apc_usd = :u, apc_prices = CAST(:p AS JSONB), "
                    "apc_usd_by_year = CAST(:uy AS JSONB), apc_prices_by_year = CAST(:py AS JSONB), "
                    "updated_date = now() WHERE id = :id"),
                    {"u": a["apc_usd"], "p": json.dumps(a["apc_prices"]),
                     "uy": None if a["apc_usd_by_year"] is None else json.dumps(a["apc_usd_by_year"]),
                     "py": None if a["apc_prices_by_year"] is None else json.dumps(a["apc_prices_by_year"]),
                     "id": sid}).rowcount
                assert n == 1, n
                entry["after"] = row(conn, sid)
                assert decide(sid, entry["after"]) == "done", f"S{sid} after-state check failed"
                written += 1
            print(f"S{sid}: {what}  ({fix['note']})", flush=True)
            receipt["sources"].append(entry)
        changed = recompute_is_oa(conn)
        assert changed == 0, f"an APC write must not change is_oa (changed {changed})"
        print(f"written {written} of {len(FIXES)}; is_oa unchanged")
        print("RECEIPT")
        print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))
        if not execute:
            raise RuntimeError("dry run: rolled back (pass --execute to write)")

    out = os.path.join(HERE, f"oxjob1855-ticket-apc-fixes-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%MZ}.json")
    json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
    print("receipt written:", out)


if __name__ == "__main__":
    main()
