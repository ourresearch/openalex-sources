"""Latin American repositories that only LA Referencia harvests get their own repository source (oxjob #2380, wave 2, 13 Dec 2026).

Why: LA Referencia's feed relays ~1.3M records of ~70 university repositories that have no endpoint of ours, so each of those copies is credited to
the aggregator. A work's source is whoever hosts it (policy 27 Oct 2026, #1877 / #2609). walden's openalex.sources.aggregator_source_overrides credits
such a record by the host in its OAI id, but it needs a source to point to. This script only makes the sources; no endpoint, no binding: until the
override rows are written (same day, oxjob #2380 work/), a minted source has 0 works.

Input: oxjob #2380 work/w2_write.tsv (copied beside this file as oxjob2380-latin-american-repositories-2026-12-13.tsv).
In ONE transaction (dry run by default, rolled back):
  1. mint   each row marked `mint`: type repository, the repository's own name and institution, homepage, country, institution_id, is_oa false. Refused if
            a source already has the name, or a repository source or an endpoint (any status) already sits on the homepage's host.
  2. fill   rows that name an existing source with an institution or homepage in the file: set institution_id, homepage_url, country only where NULL.
     Rows with empty cells (CONICET Digital, Arca, UNR ...) are only checked: still a repository, same name.
Run from the openalex-sources checkout:
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob2380-latin-american-repositories-2026-12-13.py [--execute]
Receipt: handoff/oxjob2380-latin-american-repositories-2026-12-13-receipt.json (ids minted, before-images).
Undo the CREDIT first, in Databricks: DELETE FROM openalex.sources.aggregator_source_overrides WHERE startswith(rule_id, 'oxjob2380_lar2:') (or one host's row), then let a night run.
Revert of this script: ... --revert [--keys k1,k2] [--execute]: puts filled cells back to NULL where they hold this script's value, and deletes a minted source ONLY if no endpoint,
no override row and no mapped copy points to it (asked of Databricks; any error refuses). A source the API has shown is better left in place with 0 works.
"""
import csv, json, os, subprocess, sys
from datetime import datetime, timezone
from urllib.parse import urlparse
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text  # noqa: E402
from db import engine  # noqa: E402
from sources_lib import country_iso  # noqa: E402
EXECUTE, REVERT = '--execute' in sys.argv, '--revert' in sys.argv
BASE = os.path.join(HERE, 'oxjob2380-latin-american-repositories-2026-12-13'); RECEIPT = BASE + '-receipt.json'
class DryRun(Exception): pass
host = lambda u: ((urlparse((u or '').strip()).hostname or '').lower().removeprefix('www.'))
js = lambda r: {k: (v if v is None or isinstance(v, (bool, int, list, dict)) else str(v)) for k, v in dict(r).items()}
def rows(c, q, **k): return [js(r) for r in c.execute(text(q), k).mappings()]
rec = {'run_at': datetime.now(timezone.utc).isoformat(), 'execute': EXECUTE, 'job': 2380, 'minted': [], 'filled': [], 'checked': []}
def apply(c):
    T = list(csv.DictReader(open(BASE + '.tsv'), delimiter='\t'))
    reps = {}
    for r in rows(c, "SELECT id, display_name, homepage_url FROM sources WHERE type = 'repository' AND homepage_url IS NOT NULL"): reps.setdefault(host(r['homepage_url']), []).append(r)
    eps = {}
    for r in rows(c, "SELECT id, pmh_url, source_id, status FROM oai_pmh_endpoint"): eps.setdefault(host(r['pmh_url']), []).append(r)
    bad = []
    for t in T:
        hosts = {host(t['homepage'])} | set(h.removeprefix('www.') for h in t['id_hosts'].split(','))
        if t['source_id'] == 'mint':
            cc, country = country_iso(t['country'])
            same = rows(c, "SELECT id, display_name, type FROM sources WHERE lower(display_name) = lower(:n)", n=t['display_name'])
            clash = [r for h in hosts for r in reps.get(h, [])] + [r for h in hosts for r in eps.get(h, [])]
            if same or clash: bad.append((t['key'], same, clash)); continue
            r = rows(c, "INSERT INTO sources (display_name, type, institution_id, homepage_url, country_code, country, is_oa) VALUES (:n, 'repository', :i, :h, :cc, :country, false) "
                        "RETURNING id, display_name, institution_id, homepage_url, country_code", n=t['display_name'], i=int(t['institution_id']) if t['institution_id'] else None, h=t['homepage'], cc=cc, country=country)[0]
            rec['minted'].append({'key': t['key'], **r})
        else:
            r = rows(c, 'SELECT id, display_name, type, institution_id, homepage_url, country_code, country FROM sources WHERE id = :i', i=int(t['source_id']))
            assert len(r) == 1 and r[0]['type'] == 'repository' and r[0]['display_name'].startswith(t['display_name'][:20]), (t, r)
            b = r[0]; new = {}
            if t['institution_id'] and not b['institution_id']: new['institution_id'] = int(t['institution_id'])
            if t['homepage'] and not b['homepage_url']: new['homepage_url'] = t['homepage']
            if t['country'] and not b['country_code']: new['country_code'], new['country'] = country_iso(t['country'])
            if new:
                n = c.execute(text(f"UPDATE sources SET {', '.join(f'{k} = :{k}' for k in new)} WHERE id = :id AND " + ' AND '.join(f'{k} IS NULL' for k in new)), {**new, 'id': b['id']}).rowcount
                assert n == 1, (t['key'], n); rec['filled'].append({'key': t['key'], 'before': b, 'new': new})
            else: rec['checked'].append({'key': t['key'], 'id': b['id'], 'display_name': b['display_name']})
    for b in bad: print('CLASH', b)
    if bad: raise SystemExit(f'{len(bad)} rows clash: nothing written')
def revert(c):
    R = json.load(open(RECEIPT)); K = set(sys.argv[sys.argv.index('--keys') + 1].split(',')) if '--keys' in sys.argv else None
    R = {k: [r for r in R[k] if not K or r['key'] in K] for k in ('minted', 'filled')}
    ids = ','.join(str(m['id']) for m in R['minted']) or '0'
    out = subprocess.run(['dbsql', '--json', '-e', f"SELECT source_id FROM openalex.sources.aggregator_source_overrides WHERE source_id IN ({ids}) UNION SELECT source_id FROM openalex.works.locations_mapped_curated WHERE source_id IN ({ids})"], capture_output=True, text=True)
    if out.returncode: raise SystemExit('cannot check references: nothing reverted')
    used = {int(json.loads(l)['source_id']) for l in out.stdout.splitlines() if l.startswith('{')}
    for m in R['minted']:
        if int(m['id']) in used: print('KEEP (still referenced)', m['id'], m['display_name']); continue
        n = c.execute(text("DELETE FROM sources WHERE id = :i AND display_name = :n AND NOT EXISTS (SELECT 1 FROM oai_pmh_endpoint e WHERE e.source_id = :i)"), {'i': int(m['id']), 'n': m['display_name']}).rowcount
        print('delete', m['id'], n)
    for f in R['filled']:
        n = c.execute(text(f"UPDATE sources SET {', '.join(f'{k} = NULL' for k in f['new'])} WHERE id = :id AND " + ' AND '.join(f'{k} = :{k}' for k in f['new'])), {**f['new'], 'id': int(f['before']['id'])}).rowcount
        print('restore', f['before']['id'], n)
try:
    with engine.begin() as c:
        (revert if REVERT else apply)(c)
        if not EXECUTE: raise DryRun
        if not REVERT:  # on disk before the commit, so a crash can't leave minted sources without their receipt
            with open(RECEIPT, 'w') as f: json.dump(rec, f, indent=1, ensure_ascii=False); f.flush(); os.fsync(f.fileno())
    print('COMMITTED')
except DryRun: print('DRY RUN, rolled back')
print('minted', len(rec['minted']), 'filled', len(rec['filled']), 'checked', len(rec['checked']))
for k in ('minted', 'filled', 'checked'):
    for r in rec[k]: print(k, json.dumps(r, ensure_ascii=False)[:260])
