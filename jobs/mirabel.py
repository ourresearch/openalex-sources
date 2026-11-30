"""Mir@bel's online-access records -> mirabel_access (oxjob #2598).

Mir@bel (https://reseau-mirabel.info) records, for ~27K mostly French journals, where each one is online, free or paid,
for which years and behind what moving wall (e.g. Cairn: free full text 1999 on, P1Y). Open data under the Licence
Ouverte: name Mir@bel as the source wherever it is reused. Each run fetches every title (/titres, 1,000 a page) and
its accesses (/acces/titres, 200 titles a call), one request at a time, then replaces the table in one transaction and
ties each row to the one source that owns its ISSNs. It changes no source; walden rules may read it.

    python -m jobs.mirabel --dry-run     # fetch, load and count inside a transaction, then roll back
    python -m jobs.mirabel
"""
import argparse
import json
import re
import sys
import time
from pathlib import Path

import requests
from psycopg2.extras import execute_values
from sqlalchemy import text

sys.path.insert(0, str(Path(__file__).parents[1]))
from db import engine  # noqa: E402

API = "https://reseau-mirabel.info/api"
UA = {"User-Agent": "OpenAlex-sources/1.0 (+https://openalex.org; support@openalex.org)"}
MIN_ACCESSES = 40_000  # 55,512 on 2026-11-24; a short fetch must not empty the table
OPENALEX_LINK = re.compile(r"openalex\.org/(?:sources/)?S(\d+)", re.I)
COLUMNS = ["access_id", "titre_id", "revue_id", "title", "issns", "platform", "platform_id", "content", "diffusion",
           "start_date", "end_date", "embargo", "embargo_note", "is_incomplete", "is_selection", "url",
           "mirabel_source_id"]


class DryRun(Exception):
    pass


def get(session, path, **params):
    for attempt in range(5):
        r = session.get(API + path, params=params, timeout=60)
        if r.status_code == 200:
            return r.json()
        time.sleep(5 * (attempt + 1))
    r.raise_for_status()


def fetch(pause=0.3):
    s = requests.Session()
    s.headers.update(UA)
    titres, offset = [], 0
    while True:
        page = get(s, "/titres", offset=offset)
        titres += page
        if len(page) < 1000:
            break
        offset += 1000
        time.sleep(pause)
    ids = [t["id"] for t in titres]
    acces = []
    for i in range(0, len(ids), 200):
        acces += get(s, "/acces/titres", id=",".join(map(str, ids[i:i + 200])))
        time.sleep(pause)
    print(f"fetched {len(titres)} titles, {len(acces)} accesses", flush=True)
    return titres, acces


def rows(titres, acces):
    """One row per access, carrying its title's name, ISSNs and Mir@bel's OpenAlex link."""
    by_id = {}
    for t in titres:
        issns = []
        for x in t.get("issns") or []:
            issn = (x.get("issn") or "").strip().upper()
            if issn and issn not in issns:
                issns.append(issn)
        link = next((m.group(1) for l in t.get("liens") or [] if (m := OPENALEX_LINK.search(l or ""))), None)
        by_id[t["id"]] = (t.get("titre"), issns, int(link) if link else None)
    out = []
    for a in acces:
        title, issns, link = by_id.get(a["titreid"], (None, [], None))
        out.append({
            "access_id": a["id"], "titre_id": a["titreid"], "revue_id": a["revueid"], "title": title, "issns": issns,
            "platform": a["ressource"], "platform_id": a.get("ressourceid"), "content": a["contenu"],
            "diffusion": a["diffusion"], "start_date": a.get("datedebut") or None, "end_date": a.get("datefin") or None,
            "embargo": a.get("embargoinfo") or None, "embargo_note": a.get("dateinfo") or None,
            "is_incomplete": bool(a.get("lacunaire")), "is_selection": bool(a.get("selection")),
            "url": a.get("url") or None, "mirabel_source_id": link,
        })
    return out


def load(conn, recs):
    if len(recs) < MIN_ACCESSES:
        raise RuntimeError(f"only {len(recs)} accesses (< {MIN_ACCESSES}); keeping the table as it is")
    conn.execute(text("TRUNCATE mirabel_access"))
    execute_values(conn.connection.dbapi_connection.cursor(),
                   f"INSERT INTO mirabel_access ({', '.join(COLUMNS)}) VALUES %s",
                   [tuple(r[c] for c in COLUMNS) for r in recs], page_size=5000)
    conn.execute(text("""
        UPDATE mirabel_access m SET source_id = x.sid
        FROM (SELECT m.access_id, MIN(si.source_id) AS sid
              FROM mirabel_access m
              JOIN source_issn si ON si.issn = ANY(m.issns)
              GROUP BY m.access_id
              HAVING COUNT(DISTINCT si.source_id) = 1) x
        WHERE m.access_id = x.access_id"""))
    stats = conn.execute(text("""
        SELECT COUNT(*) AS accesses,
               COUNT(DISTINCT titre_id) AS titles,
               COUNT(source_id) AS tied,
               COUNT(*) FILTER (WHERE content = 'Intégral' AND diffusion = 'libre') AS free_full_text,
               COUNT(*) FILTER (WHERE content = 'Intégral' AND diffusion = 'libre' AND source_id IS NOT NULL)
                   AS free_full_text_tied,
               COUNT(*) FILTER (WHERE source_id IS NOT NULL AND mirabel_source_id IS NOT NULL
                                AND source_id <> mirabel_source_id) AS tie_differs_from_mirabel_link
        FROM mirabel_access""")).mappings().one()
    return dict(stats)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    recs = rows(*fetch())
    try:
        with engine.begin() as conn:
            stats = load(conn, recs)
            print(json.dumps({"job": "mirabel", "dry_run": args.dry_run, **stats}), flush=True)
            if args.dry_run:
                raise DryRun
    except DryRun:
        print("dry run: rolled back", flush=True)


if __name__ == "__main__":
    main()
