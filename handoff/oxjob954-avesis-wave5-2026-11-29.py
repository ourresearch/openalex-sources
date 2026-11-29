"""oxjob #954 (support factory #2254), off-desk lane #2263, 29 Nov 2026: AVESIS wave 5 for ZD 22329 (the client
universities' AVESIS research-information systems, submitted through the retired /repositories/add form).
ONE transaction, dry run by default (rolled back); --execute commits.

Rule: D4, 15 Nov 2026 (#2254): harvest university and national research-information systems (CRIS) such as Turkey's
AVESIS; DOI-less, metadata-only records are the point. Same code as waves 2-4 (openalex-sources
handoff/oxjob954-avesis-wave3-2026-11-27.py, fa0f536, outside-reviewed; wave 4 = #954 work/avesis_wave4_2026-11-28.py):
one repository source per university, name '<OpenAlex institution name> - AVESIS', institution = that university,
homepage https://avesis.<x>, country TR, is_oa copied from the template source; feed https://avesis.<x>/api/oai2 with
endpoint settings copied at run time from the live Bursa Uludag AVESIS endpoint fabemua4ms3k2icp35uy.

TWO CHANGES from wave 4 (both because these feeds are too big for one first harvest):
1. Each big feed is registered with a CHECKPOINT (most_recent_date_harvested = C) instead of NULL. The daily run then
   sends from = C - 1 day, until = yesterday (openalex-ingest repositories.py, read by desk 24 Nov), so it walks only the
   records AVESIS dates from C - 1 day on (AVESIS datestamps are publication dates): the "tail". Tails are ~50-60K on
   the four hosts that answer a page in 5.6-8.5 s (deu, marmara, gazi, hacettepe; ~3 h at the daily run's ~5-8
   records/s; ktu walked 101K in 3 h 27 min on 28 Nov). The two slow hosts (ankara 15-18 s a page, istanbul 23 s,
   Sunday from the cloud) get C = 2026-11-16, so their daily walk is a few pages: a slow Monday page there could hit the
   harvester's 60 s read timeout as Yildiz's did. Everything dated before C comes in by date-window runs at Turkish
   night (a Heroku step for #1831's sweep, #954 work/desk_steps_2026-11-29.md s2), as the mcbu window did on 27 Nov.
   METU Northern Cyprus Campus (2,364 records) is small: NULL, a plain first harvest.
2. Endpoint ids are fixed here (not random), so the Heroku window step can name them before this runs. The script
   refuses if any of these ids exists.

Sizes: ListIdentifiers completeListSize per date range, probed from the cloud 29 Nov 12:41-14:30 UTC, one request at a
time per host, and window ranges pre-walked end to end where time allowed (#954 work/avesis_wave5_probe_2026-11-29.json;
gazi has a bad record at 2005-07-01T00:00:00, as Lokman Hekim does, so its windows skip that day). Every institution id
was read on the API 29 Nov (all TR, none merged); no source exists for any of these hosts on the API (sources
?search=avesis: 45, none of these); the script re-checks endpoints and sources by host and name.
METU NCC has no institution of its own in OpenAlex (searched 'Northern Cyprus Campus', 'METU NCC', 'Kuzey Kıbrıs
Kampüsü': none); it is a campus of METU, so its source takes METU (I201799495), country TR, and a name that keeps the
campus. 1 of 20 sampled NCC GUIDs is also in METU's own feed (GetRecord on avesis.metu.edu.tr), so a few % of NCC's
records will sit under METU's source (the shared-GUID effect, #2705).

Gate (desk): (a) run after the wave 4 morning-after (desk wake 954-1129-1300) has read the 4 wave 4 first harvests; a
wave 4 feed that hit the 6 h deadline is not by itself a reason to hold (these tails are <= 60K; akdeniz is 137K).
(b) Confirm in openalex-ingest repositories.py that the first-harvest branch (no 'from', 6 h deadline) keys only on
most_recent_date_harvested IS NULL, not on an empty last_harvest_* (every earlier hand-set checkpoint was on an endpoint
with harvest history). If it keys on anything else, hold and hand back.

Night: the tails walk with the next daily harvest (~10:00 UTC) after this commits and ride the End 2 End after the
18:10 UTC repo_items load: ~218,000 records, pre-clear x1.2 = 262,000 (desk_steps_2026-11-29.md s1). The windows
(~995,000 records) ride the night after each lands: pre-clear x1.2 on that night (s2).

Run on desk (lanes_registry login, rows only):
    cd ~/ox/openalex-sources && python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py \
        handoff/oxjob954-avesis-wave5-2026-11-29.py [--execute]
Revert (from the receipt), by state:
  - before the next daily harvest starts (~10:00 UTC; it loads the active endpoint list at its start) and before any
    window run: DELETE FROM oai_pmh_endpoint WHERE id IN (<receipt endpoints>); DELETE FROM sources WHERE id IN
    (<receipt minted>).
  - first, if s2's window runs have started: stop their dynos (heroku ps -a openalex-ingest; heroku ps:stop run.N) and
    drop the windows not yet run (a window run may not check status).
  - after a harvest or window has run: keep the rows; UPDATE oai_pmh_endpoint SET status = 'inactive' for the receipt
    endpoints, and add their records to openalex.works.location_denylist by endpoint (hides those locations; works whose
    only location is denied drop out with it).
"""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EXECUTE = "--execute" in sys.argv
JOB = 954
TICKET = 22329
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql://", 1), future=True)
R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": JOB, "ticket": TICKET, "wave": 5,
     "template": None, "minted": [], "endpoints": [], "skipped": []}

TEMPLATE_ENDPOINT = "fabemua4ms3k2icp35uy"   # Bursa Uludag University - AVESIS, live since Feb 2026
TEMPLATE_SOURCE = 7407055210

# (host, fixed endpoint id, OpenAlex institution id, source name, Identify repositoryName, completeListSize 29 Nov,
#  checkpoint C or None, tail = records dated C - 1 day .. yesterday, approx.)
WAVE5 = [
    ("avesis.deu.edu.tr", "zwkf1r4vz8qph2xwpeuf", 193615760, "Dokuz Eylül University - AVESIS",
     "AVESIS - Dokuz Eylül Üniversitesi", 163317, "2019-07-16", 59700),
    ("avesis.marmara.edu.tr", "z2zr9irj3h46t40kdiw1", 74897591, "Marmara University - AVESIS",
     "AVESIS - Marmara Üniversitesi", 192551, "2020-07-16", 51000),
    ("avesis.gazi.edu.tr", "cvxouzfh9vw2grgvq3ce", 95634034, "Gazi University - AVESIS",
     "AVESIS - Gazi Üniversitesi", 206864, "2021-07-16", 54000),
    ("avesis.hacettepe.edu.tr", "2yk73xrjto477mc4iu1w", 66514158, "Hacettepe University - AVESIS",
     "AVESIS - Hacettepe Üniversitesi", 140836, "2019-07-16", 50300),
    ("avesis.ankara.edu.tr", "tdwtb02crzil020vd4wb", 149218525, "Ankara University - AVESIS",
     "AVESIS - Ankara Üniversitesi", 217448, "2026-11-16", 300),
    ("avesis.istanbul.edu.tr", "vhix8g98iakx41rk2gtz", 67581229, "Istanbul University - AVESIS",
     "AVESIS - İstanbul Üniversitesi", 291844, "2026-11-16", 300),
    ("avesis.ncc.metu.edu.tr", "b9l7ahtimn61dijt0388", 201799495,
     "Middle East Technical University Northern Cyprus Campus - AVESIS",
     "AVESIS - Orta Doğu Teknik Üniversitesi Kuzey Kıbrıs Kampüsü", 2364, None, 2364),
]


class DryRun(Exception):
    pass


try:
    with engine.begin() as c:
        t = c.execute(text("SELECT pmh_url, pmh_set, metadata_prefix, green_scrape, is_journal_host, in_walden, "
                           "ready_to_run, status, source_id FROM oai_pmh_endpoint WHERE id = :id"),
                      {"id": TEMPLATE_ENDPOINT}).mappings().one()
        assert str(t["source_id"]) == str(TEMPLATE_SOURCE) and "avesis.uludag.edu.tr" in (t["pmh_url"] or ""), dict(t)
        assert t["status"] == "active" and not t["is_journal_host"], dict(t)
        # the reviewed feed contract: oai_dc, no set, scheduled, in Walden (fail before any insert if the template drifted)
        assert t["metadata_prefix"] == "oai_dc" and t["pmh_set"] is None and t["ready_to_run"] and t["in_walden"], dict(t)
        R["template"] = {k: (None if v is None else str(v)) for k, v in t.items()}
        print(f"TEMPLATE {TEMPLATE_ENDPOINT}: {R['template']}")
        ts = c.execute(text("SELECT type, is_oa FROM sources WHERE id = :id"), {"id": TEMPLATE_SOURCE}).mappings().one()
        assert ts["type"] == "repository", dict(ts)

        for host, e, inst, name, repo_name, n, ckpt, tail in WAVE5:
            url = f"https://{host}/api/oai2"
            taken = c.execute(text("SELECT id FROM oai_pmh_endpoint WHERE id = :id"), {"id": e}).fetchall()
            if taken:
                raise SystemExit(f"STOP: endpoint id {e} already exists; rolled back")
            clash_ep = c.execute(text("SELECT id, source_id FROM oai_pmh_endpoint WHERE pmh_url ILIKE :h"),
                                 {"h": f"%{host}%"}).fetchall()
            clash_src = c.execute(text("SELECT id, display_name FROM sources WHERE lower(display_name) = lower(:n) "
                                       "OR homepage_url ILIKE :h"), {"n": name, "h": f"%{host}%"}).fetchall()
            if clash_ep or clash_src:
                R["skipped"].append({"host": host, "endpoints": [list(map(str, r)) for r in clash_ep],
                                     "sources": [list(map(str, r)) for r in clash_src]})
                print(f"SKIPPED {host}: already there (endpoints {clash_ep}, sources {clash_src})")
                continue
            sid = c.execute(text("INSERT INTO sources (display_name, type, institution_id, homepage_url, country_code, is_oa) "
                                 "VALUES (:n, 'repository', :i, :h, 'TR', :oa) RETURNING id"),
                            {"n": name, "i": inst, "h": f"https://{host}", "oa": bool(ts["is_oa"])}).scalar()
            R["minted"].append({"source_id": sid, "name": name, "institution_id": inst, "host": host,
                                "repositoryName": repo_name, "feed_records": n})
            print(f"MINTED {sid} {name!r} (repository, I{inst}, TR)")
            c.execute(text("INSERT INTO oai_pmh_endpoint (id, pmh_url, pmh_set, metadata_prefix, ready_to_run, in_walden, "
                           "status, source_id, is_journal_host, green_scrape, most_recent_date_harvested, rand) "
                           "VALUES (:id, :u, :s, :mp, :rr, :iw, 'active', :sid, false, :gs, :ck, random())"),
                      {"id": e, "u": url, "s": t["pmh_set"], "mp": t["metadata_prefix"], "rr": t["ready_to_run"],
                       "iw": t["in_walden"], "sid": sid, "gs": t["green_scrape"],
                       "ck": (f"{ckpt} 00:00:00" if ckpt else None)})
            back = c.execute(text("SELECT most_recent_date_harvested, status, source_id FROM oai_pmh_endpoint WHERE id = :id"),
                             {"id": e}).mappings().one()
            got = None if back["most_recent_date_harvested"] is None else str(back["most_recent_date_harvested"])[:10]
            assert got == ckpt and back["status"] == "active" and str(back["source_id"]) == str(sid), dict(back)
            R["endpoints"].append({"endpoint_id": e, "pmh_url": url, "pmh_set": t["pmh_set"], "source_id": sid,
                                   "host": host, "checkpoint": ckpt, "tail_records": tail, "feed_records": n})
            print(f"REGISTERED endpoint {e} {url} [{t['pmh_set'] or '-'}] -> {sid}, checkpoint {ckpt or 'NULL'}"
                  f" (daily run walks ~{tail:,} of {n:,})")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT")
print(json.dumps(R, default=str, ensure_ascii=False))
