"""Mint a repository source for each clinical-trial registry OpenAlex is about to read (oxjob #3265).

Why: every registration in the trials schema names its registry as a source, as ISRCTN (S4363604101) and
ClinicalTrials.gov (S4306506416) already do. These registries have no source: an API name search and a homepage search on
12 Dec 2026 found none, and the script looks again in the registry itself before each mint.

Witness for each: the registry's own public site, which is its homepage_url.
Type repository, as ISRCTN. No ISSN, no works yet. is_oa stays derived.

Run on desk from an openalex-sources checkout (rehearsal by default, one transaction, rolled back):
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob3265-trial-registries-mint-2026-12-12.py [--only drks,humres]
    ... the same with --execute
Safe to re-run: a registry already in the receipt is skipped.
Revert: ... --revert [--execute] = DELETE the minted rows, refused for a row that anything else points at.
Live after the next sources snapshot + Sync Sources (the source is 404 in the API until then).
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
ONLY = set(sys.argv[sys.argv.index("--only") + 1].split(",")) if "--only" in sys.argv else None
RECEIPT_PATH = os.path.join(HERE, "oxjob3265-trial-registries-mint-2026-12-12-receipt.json")

# key: (name, other names, homepage, country code, country, a pattern its site's address has)
REGISTRIES = {
    "drks": ("German Clinical Trials Register (DRKS)", ["Deutsches Register Klinischer Studien", "DRKS"],
             "https://drks.de", "DE", "Germany", "drks.de"),
    "eclaire": ("ECLAIRE", ["Essais Cliniques Accessibles Interconnectés pour la Recherche ouverts à l'Ecosystème", "API ECLAIRE"],
                "https://eclaire-api.sante.gouv.fr", "FR", "France", "eclaire-api.sante.gouv.fr"),
    "humres": ("HumRes (Human Research Switzerland)", ["HumRes", "Swiss National Clinical Trials Portal", "SNCTP"],
               "https://www.humanforschung-schweiz.ch", "CH", "Switzerland", "humanforschung-schweiz"),
    "renis": ("Registro Nacional de Investigaciones en Salud (RENIS)", ["RENIS", "ReNIS"],
              "https://sisa.msal.gov.ar/sisa/", "AR", "Argentina", "sisa.msal.gov.ar"),
    "healthcanada": ("Health Canada Clinical Trials Database", ["Base de données sur les essais cliniques de Santé Canada"],
                     "https://clinical-trials-search.canada.ca/en", "CA", "Canada", "clinical-trials-search.canada.ca"),
    "tfda": ("Taiwan FDA Drug Clinical Trials", ["台灣藥品臨床試驗現況資料集"],
             "https://data.gov.tw/dataset/177198", "TW", "Taiwan", "data.gov.tw/dataset/177198"),
}


class DryRun(Exception):
    pass


def jsonable(row):
    return {k: (None if v is None else v if isinstance(v, (list, dict, bool, int)) else str(v))
            for k, v in dict(row).items()}


def rows(conn, sql, **kw):
    return [jsonable(r) for r in conn.execute(text(sql), kw).mappings()]


def apply(conn, receipt):
    ctx = MatchContext(conn, name_link=True)
    for key, (name, alt, homepage, cc, country, site) in REGISTRIES.items():
        if (ONLY and key not in ONLY) or key in receipt["minted"]:
            continue
        there = rows(conn, "SELECT id, display_name, type, homepage_url FROM sources WHERE display_name = :n OR homepage_url ILIKE :h",
                     n=name, h=f"%{site}%")
        assert not there, f"{key}: a source already points there: {there}; use it"
        twins = sorted({t for n in [name] + alt for t, _ in ctx.name_index.get(normalize_name(n), [])})
        if twins:
            print(f"{key}: namesakes, look before --execute:", rows(
                conn, "SELECT id, display_name, type, homepage_url, country_code FROM sources WHERE id = ANY(:i)", i=twins))
        sid = mint_source(conn, ctx, name, source_type="repository", homepage_url=homepage, country_code=cc, country=country)
        conn.execute(text("UPDATE sources SET alternate_titles = CAST(:a AS JSONB) WHERE id = :id"),
                     {"a": json.dumps(alt, ensure_ascii=False), "id": sid})
        receipt["minted"][key] = rows(conn, "SELECT id, display_name, type, homepage_url, alternate_titles, country_code, "
                                            "is_oa FROM sources WHERE id = :id", id=sid)[0]
        print(f"{key}: MINTED S{sid} {name!r} {homepage}")


def revert(conn, receipt):
    for key, src in list(receipt["minted"].items()):
        if ONLY and key not in ONLY:
            continue
        sid = src["id"]
        links = {t: rows(conn, f"SELECT 1 FROM {t} WHERE {w} LIMIT 1", s=sid) for t, w in (
            ("oai_pmh_endpoint", "source_id = :s"), ("source_merge", "winner_id = :s OR loser_id = :s"),
            ("source_issn", "source_id = :s"))}
        assert not any(links.values()), f"S{sid} gained links since the mint: {links}; look first"
        n = conn.execute(text("DELETE FROM sources WHERE id = :s AND display_name = :n"),
                         {"s": sid, "n": src["display_name"]}).rowcount
        assert n == 1, f"{key}: expected 1 row deleted, got {n}"
        receipt["reverted"][key] = receipt["minted"].pop(key)
        print(f"{key}: deleted S{sid}")


def main():
    receipt = json.load(open(RECEIPT_PATH)) if os.path.exists(RECEIPT_PATH) else {"job": 3265, "minted": {}, "reverted": {}}
    try:
        with engine.begin() as conn:
            (revert if REVERT else apply)(conn, receipt)
            if not EXECUTE:
                raise DryRun()
    except DryRun:
        print("DRY RUN - rolled back (the ids above are not reserved)")
        return
    receipt["last_run_at"] = datetime.now(timezone.utc).isoformat()
    json.dump(receipt, open(RECEIPT_PATH, "w"), ensure_ascii=False, indent=1)
    print("COMMITTED; receipt:", RECEIPT_PATH)


if __name__ == "__main__":
    main()
