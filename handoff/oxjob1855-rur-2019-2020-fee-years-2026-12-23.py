"""Registry fee-year fix for Raumforschung und Raumordnung (RuR, S63591620; oxjob #1855, one support system #2363).
Written off desk 2026-12-23 (lane #2263); RUN ON DESK (one sources-registry row, lanes_registry route, #1831).

What: RuR's per-year fee data gets 2019 = EUR 250 and 2020 = EUR 250. Only apc_usd_by_year / apc_prices_by_year
change; apc_usd / apc_prices (the current price, USD 2,760) stay as they are until the year rule ships (owner's
decision of 8 Dec 2026). The 2021-2027 years written on 8 Dec are left exactly as they are.

  apc_usd_by_year     2019: 2760 -> 280      2020: (none) -> 281
  apc_prices_by_year  2019: [USD 2760, EUR 2240, GBP 1890] -> [EUR 250, USD 280]
                      2020: (none) -> [EUR 250, USD 281]
  USD at the dataset's own yearly EUR->USD rates, as the 8 Dec years were (2019 1.1200, 2020 1.1235; read off the
  registry's EUR-only dataset rows, the same method that gives 2021 1.1835 = the dataset's 1.18341): 250 x 1.1200 =
  280, 250 x 1.1235 = 280.9 -> 281. Same entry shape as the 8 Dec years ([EUR 250, USD n]).

Why (each checked 23 Dec 2026):
  - The 2019 value is Springer's old list price (USD 2,760 / EUR 2,240 / GBP 1,890, the ScholCommLab dataset's only
    RuR year). Springer did not publish RuR's 2019 or 2020 volumes: all 102 works of 2019-2020 on the API carry
    De Gruyter/Sciendo DOIs (10.2478/rara-*), none Springer's 10.1007.
  - OpenAPC's paid records for those years (apc_paid on the API): 11 of 12 are EUR 250 net or EUR 250 + German VAT
    (EUR 297 at 19%; EUR 290 at 16%, the rate of Jul-Dec 2020), e.g. W2951704139, W2927801570, W2952187502,
    W2928487522 EUR 250 (2019); W3025805910, W3096154134 EUR 297, W3044328518 EUR 290 (2020). None is near EUR 2,240.
  - The publisher's own history of the fee: 2019-2020 Gold OA with Sciendo/De Gruyter at EUR 250; 2021-2025 oekom
    EUR 250; diamond from 2026.
  Policy: the RULINGS APC row (26 Nov 2026) keeps the dataset's observed years by default; this one year is a list
  price of a publisher that no longer published the journal, contradicted by the paid records, so it is corrected
  with a dated amount, as the 8 Dec zero-year corrections were.

Effect (no code ships with it): apc_list on RuR's 102 works of 2019-2020 goes from USD 2,760 to USD 280 / 281 on the
night that reads the 23:00 UTC mirror after the write; oa_status unchanged (gold: it still reads apc_usd 2760).
apc_paid changes only where it falls back to apc_list (OpenAPC's 12 records stay). Works of other years: unchanged.

Guards: the row must hold exactly the BEFORE by-year maps below (the 8 Dec state) and is_oa true, else nothing is
written and the drift is reported; already at AFTER reports "done". apc_usd / apc_prices are read, never written.
is_oa must recompute to no change.

Run on desk from the openalex-sources checkout (copy to handoff/oxjob1855-rur-2019-2020-fee-years-2026-12-23.py):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1855-rur-2019-2020-fee-years-2026-12-23.py [--execute]
Dry run by default (ONE transaction, rolled back); prints the RECEIPT. Expect "S63591620: write" then "written 1 of 1;
is_oa unchanged". --execute writes handoff/oxjob1855-rur-2019-2020-fee-years-receipt-<UTC>.json.
Timing: before 17:00 CT on a weekday, so the 23:00 UTC mirror sync carries it that night.
Revert (guarded on the written values):
    UPDATE sources SET apc_usd_by_year = '<receipt before.apc_usd_by_year>'::jsonb,
           apc_prices_by_year = '<receipt before.apc_prices_by_year>'::jsonb, updated_date = now()
     WHERE id = 63591620 AND apc_usd_by_year->>'2019' = '280' AND apc_usd_by_year->>'2020' = '281';
Gotcha: jobs.butler_apc (manual reruns only) rewrites the by-year maps of every journal its dataset covers: a rerun
puts RuR back to {"2019": 2760}. Re-apply this and the 8 Dec years after any rerun until #1855 ships a guard.
"""
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

SID = 63591620
NOTE = ("RuR fee years 2019-2020 = EUR 250 (Sciendo/De Gruyter era; OpenAPC paid EUR 250 / 250 + VAT; publisher's "
        "fee history), USD at the dataset's yearly rates")


def prices(*pairs):
    return [{"price": p, "currency": c} for p, c in pairs]


EUR250 = lambda usd: prices((250, "EUR"), (usd, "USD"))
YEARS_2021_2027_USD = {"2021": 296, "2022": 263, "2023": 270, "2024": 271, "2025": 282, "2026": 0, "2027": 0}
YEARS_2021_2027_PRICES = {**{y: EUR250(YEARS_2021_2027_USD[y]) for y in ("2021", "2022", "2023", "2024", "2025")},
                          "2026": prices((0, "USD")), "2027": prices((0, "USD"))}
RUR_2019_SPRINGER = prices((2760, "USD"), (2240, "EUR"), (1890, "GBP"))

BEFORE = {"apc_usd_by_year": {"2019": 2760, **YEARS_2021_2027_USD},
          "apc_prices_by_year": {"2019": RUR_2019_SPRINGER, **YEARS_2021_2027_PRICES}}
AFTER = {"apc_usd_by_year": {"2019": 280, "2020": 281, **YEARS_2021_2027_USD},
         "apc_prices_by_year": {"2019": EUR250(280), "2020": EUR250(281), **YEARS_2021_2027_PRICES}}
KEYS = ["apc_usd_by_year", "apc_prices_by_year"]
COLS = ["id", "display_name", "is_oa", "is_in_doaj", "apc_usd", "apc_prices"] + KEYS


def _load(v):
    return json.loads(v) if isinstance(v, str) else v


def norm(k, v):
    """Comparable form (JSONB arrives as dict, or str through some drivers; prices as int, float or Decimal).
    A fractional price never equals a whole one, so a drifted 2760.4 is drift, not a match."""
    v = _load(v)
    if v is None:
        return None
    num = lambda p: float(p) if not isinstance(p, bool) else None
    if k == "apc_usd_by_year":
        return sorted((str(y), num(p)) for y, p in v.items())
    return sorted((str(y), sorted((num(p["price"]), str(p["currency"]).upper(), len(p)) for p in ps))
                  for y, ps in v.items())


def same(state, want):
    return all(norm(k, state[k]) == norm(k, want[k]) for k in KEYS)


def decide(r):
    """'done' | 'write' | 'drift: ...' (never raises on drift: nothing is written)."""
    if r is None:
        return "drift: not in sources (merged or deleted)"
    if r["is_oa"] is not True:
        return f"drift: is_oa is {r['is_oa']}"
    if same(r, AFTER):
        return "done"
    if same(r, BEFORE):
        return "write"
    return "drift: " + json.dumps({k: _load(r[k]) for k in KEYS if norm(k, r[k]) != norm(k, BEFORE[k])}, default=str)


def run(conn, text, recompute_is_oa):
    """One source; returns the receipt. conn: a SQLAlchemy connection inside a transaction."""
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "job": "oxjob #1855, RuR fee years 2019-2020",
               "id": SID, "note": NOTE}

    def row():
        r = conn.execute(text(f"SELECT {', '.join(COLS)} FROM sources WHERE id = :id FOR UPDATE"),
                         {"id": SID}).mappings().fetchone()
        return None if r is None else {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in dict(r).items()}

    stray = recompute_is_oa(conn)
    assert stray == 0, f"is_oa out of step on {stray} sources before this write: stop and look"
    r = row()
    what = decide(r)
    receipt.update({"decision": what, "before": r, "after": None, "written": 0})
    if what == "write":
        n = conn.execute(text(
            "UPDATE sources SET apc_usd_by_year = CAST(:uy AS JSONB), apc_prices_by_year = CAST(:py AS JSONB), "
            "updated_date = now() WHERE id = :id"),  # row locked FOR UPDATE and checked by decide() above
            {"uy": json.dumps(AFTER["apc_usd_by_year"]), "py": json.dumps(AFTER["apc_prices_by_year"]),
             "id": SID}).rowcount
        assert n == 1, n
        receipt["after"] = row()
        assert decide(receipt["after"]) == "done", "after-state check failed"
        for k in ("apc_usd", "apc_prices", "is_oa"):
            assert receipt["after"][k] == r[k], f"{k} moved"
        receipt["written"] = 1
    changed = recompute_is_oa(conn)
    assert changed == 0, f"an APC write must not change is_oa (changed {changed})"
    print(f"S{SID}: {what}  ({NOTE})", flush=True)
    print(f"written {receipt['written']} of 1; is_oa unchanged")
    return receipt


def main():
    from sqlalchemy import text
    from db import engine
    from sources_lib import recompute_is_oa

    execute = "--execute" in sys.argv
    with engine.begin() as conn:
        receipt = run(conn, text, recompute_is_oa)
        receipt["execute"] = execute
        print("RECEIPT")
        print(json.dumps(receipt, indent=1, ensure_ascii=False, default=str))
        if not execute:
            raise RuntimeError("dry run: rolled back (pass --execute to write)")
    out = os.path.join(HERE, f"oxjob1855-rur-2019-2020-fee-years-receipt-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json")
    json.dump(receipt, open(out, "w"), indent=1, ensure_ascii=False, default=str)
    print("receipt written:", out)


if __name__ == "__main__":
    main()
