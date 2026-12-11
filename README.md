# openalex-sources

The authoritative store for the OpenAlex **sources** entity (journals, repositories,
conference series, ebook platforms — ~281K rows). A Heroku app with a Postgres database
and scheduled background jobs; **no web server**. Databricks reads it through a federated
Unity Catalog connection and continues to build the API/Elasticsearch representations.

This app replaces the Databricks `CreateSources` DLT pipeline as the place where sources
are **created, deduplicated, enriched, merged, and curated** (oxjob #548).

## Design in one paragraph

Every feed (Crossref, DataCite, DOAJ, ISSN portal, ...) is a two-step job: **fetch** a
full snapshot into a staging table, then **sync** it against the registry through a match
cascade — ISSN first, then feed-native id, then mint. Dedup is enforced by write-time
invariants (`UNIQUE(issn)`, one-DataCite-client-one-source, a single id sequence) instead
of per-run cleanup. When a feed's identifiers match more than one source, nothing is
guessed: a **conflict row** is queued, and a resolver job auto-merges only exact-name
duplicates, parking everything else for a human.

## Tables

| table | what it is |
|---|---|
| `sources` | The registry AND the Databricks read contract (read directly via federation). PK = OpenAlex S-id (BIGINT). `id` is a `GENERATED ALWAYS AS IDENTITY` column — new ids auto-mint; explicit ids (backfill / walden-mint import only) require `OVERRIDING SYSTEM VALUE` + a `setval` resync to MAX(id). `issns` is a derived column refreshed from `source_issn` on every write (like `datacite_ids`). Merged sources stay as redirect rows (`merge_into_id`, `merge_into_date`); consumers filter `merge_into_id IS NULL`. |
| `source_issn` | Normalized ISSN membership. **UNIQUE(issn)** is the one-ISSN-one-source invariant. `is_issn_l` marks the linking ISSN. A composite FK (mig. 014) forces `sources.issn_l` to be one of the source's own ISSNs, so `issn_l` can never point at another source's ISSN. |
| `source_datacite_id` | DataCite client → source link. PK on the client id = one-client-one-source. `sources.datacite_ids` (JSONB) is derived from this table. |
| `source_endpoint` | OAI endpoint → source link (PK endpoint_id, FKs to `endpoint` + `sources`). Read daily by walden's CreateSources snapshot into `openalex.sources.endpoint_to_source` for CreateLocationsWithSources' repo-matching tier. `merge_source` re-points a loser's links to the winner. |
| `issn_to_issnl` | ISSN → ISSN-L map, reloaded weekly from the ISSN International Centre's daily file (~2.6M rows). |
| `source_type` | Controlled vocabulary for `sources.type`. |
| `source_merge` | Audit log of every merge (loser, winner, rule, detail JSONB). |
| `source_ingest_issue` | Conflict queue. One row per (feed, issue type, matched id-set) — ever; resolved rows keep their `resolution`. |
| `source_works_count`, `source_publication_years` | Per-source works counts + publication spans, refreshed weekly from the OpenAlex API (`jobs/refresh_source_stats`; `as_of`-stamped). Works counts drive merge winner selection; publication spans drive `is_fully_open_in_jstage`. |
| `crossref_journal`, `datacite_client`, `doaj_journal` | Full-snapshot staging tables (TRUNCATE + reload on each fetch). |
| `mirabel_access` | Mir@bel's online-access records (oxjob #2598): one row per journal x platform x kind of access (full text, abstract, contents), free (`libre`) or paid (`restreint`), with its years and moving wall (`embargo`, KBART: P1Y = free once a year old). `source_id` = the one source holding the title's ISSNs; `mirabel_source_id` = the source Mir@bel links it to. Full replace per run (`jobs/mirabel`). Open data, Licence Ouverte: credit Mir@bel wherever it is reused. Feeds `sources.free_to_read_*`. |
| `source_crossref_publisher`, `host_check_queue` | The publisher string(s) Crossref's journal record gives each source, and the sources whose string changed since the last sync, for `jobs/host_check` (mig. 050, oxjob #2693). Each queue row keeps `publisher_id_then` / `publisher_id_after`: a move's revert. |
| `jstage_journal`, `ojs_journal`, `high_oa_rate_issn` | OA-flag mapping tables, one-time imports from Databricks (2026-07-02); drive `jobs/apply_oa_flags`. `ojs_journal` now feeds only `is_oa_high_oa_rate` (its `is_oa` column); `is_ojs` comes from `ojs_beacon_issn`. Membership in `high_oa_rate_issn` IS the flag (mig. 019 — curator force-excludes were deleted rather than kept as false rows). Not refreshed — slated to be dropped once the registry's own flags fully supersede them. |
| `ojs_beacon_mint` | Journals minted from the PKP Beacon (`jobs/ojs_beacon mint`, plus the #805/#1417 pilot mints via `scripts/backfill_ojs_beacon_mint`). **Beacon-minted OJS journals are OA by default** (Casey, oxjob #1539): membership is the fifth input to `is_oa_high_oa_rate` in `apply_oa_flags`, and the mint path sets the flag at mint time. walden colours their articles from `is_oa_high_oa_rate` / `is_in_doaj`, never from `sources.is_oa`. Exceptions go in `source_oa_override`. |
| `ojs_beacon_issn` | ISSNs of journals the PKP Beacon has seen running Open Journal Systems (mig. 043, oxjob #1424). Drives `sources.is_ojs` via `sources_lib.recompute_is_ojs`. Reloaded by hand per Beacon edition (`jobs/load_ojs_beacon`). Not a source list: never in `listed_in`. |
| `dataset_watch`, `dataset_watch_run` | Memory of `jobs/watch_datasets` (mig. 056, oxjob #3308): per watched outside dataset the version loaded (release time, file checksums) and the version last seen; one run row per new version applied or held, with the dry-run summary and the receipt (the `revert` input). The list of watched datasets itself is `data/watched_datasets.json`. |
| `source_list`, `source_list_member` | External source lists exposed as `sources.listed_in` (oxjob #1205): list registry (id, maintainer, URL, loaded edition) + ISSN-keyed membership for file-loaded lists. `sources.listed_in` is DERIVED by `sources_lib.recompute_listed_in` = `is_core`→`cwts-core`, `is_in_doaj`→`doaj`, plus active members via `source_issn`. Non-normative: membership only. |

## Jobs

All run as `python -m jobs.<name>` on one-off dynos. Sync jobs accept `--dry-run`
(classify and report, write nothing) and `--limit N`.

| job | what it does |
|---|---|
| `crossref_journals` | Fetch api.crossref.org/journals → `crossref_journal` (~137K). |
| `sync_crossref_journals` | Reconcile staged journals via the shared match cascade (mint / enrich / conflict; no name fallback). Also derives the SciELO flag from the Crossref publisher prefix, then runs the host check below. |
| `host_check` | A journal that moves to another publisher keeps its old `publisher_id` (feeds only fill nulls), so a change in Crossref's journal-level publisher queues it (`watch`, after each sync) and `run` decides it: moves `publisher_id` only when Crossref's journal record names a publisher company in the reviewed map, the newest article and the majority of all the journal's DOIs are registered by that company, the newest DOI lands on its platform, the title matches, and the current host is another company (never a society, university or curated row). Else held with the reason. At most 25 moves a run (more = hold all, report to Sentry). oxjob #2693. |
| `datacite_clients` | Fetch api.datacite.org/clients + providers → `datacite_client` (~4.4K). |
| `sync_datacite_clients` | Shared cascade, ISSN-first: already linked → fill-NULLs; ISSN match → link; no ISSN → guarded name link; else mint (`periodical`→journal, else repository). |
| `doaj` | Fetch the public DOAJ CSV (~23K) and apply `is_in_doaj` / `doaj_license` / `is_in_doaj_start_year`, including delistings. Also fills a NULL `country_code` from DOAJ's 'Country of publisher' (never overwrites one; skips publishers DOAJ lists under several countries; oxjob #2185). `--mint` also adds journals the registry lacks (shared cascade: ISSN → guarded name link → mint). |
| `mirabel` | Reload every Mir@bel online-access record (reseau-mirabel.info open API: `/titres` + `/acces/titres`, ~34K titles, ~55K accesses, one request at a time, ~10 min) into `mirabel_access`, then tie each row to the source owning its ISSNs (refuses to load under 40K accesses); then set `sources.free_to_read_start_year` / `_end_year` / `_doi_prefix` for journals with one free full-text span on Cairn (10.3917) or Érudit (10.7202): the years their own platform's copies are free to read (bronze in walden's CreateWorksBase); a moving wall of N calendar years caps the end at this year - N - 1. `--skip-fetch` sets the years from the loaded table. `--dry-run` rolls back (oxjob #2598). |
| `ndl_journals` | Reload the National Diet Library's indexed-journal list (雑誌記事索引 採録誌一覧, ~27K Japanese journals, `sairokushi_YYYYMM.tsv`) into `ndl_journal`; tie every journal that owns one of a record's ISSNs (`source_ndl_journal`, plus checked one-off binds via `--bind-csv data/ndl/...`); fill, never overwriting, a tied journal's ISSNs + ISSN-L (only when it has none and no other source holds them), publisher text (when it has no publisher text or host) and country JP (when NULL and NDL's place of publication is in Japan). Receipt + `--revert` (oxjob #2547). An ISSN fill re-stamps the journal's works: a large bind needs a Guardrails pre-clear. |
| `issn_to_issnl` | Reload the ISSN→ISSN-L table from issn.org (atomic TRUNCATE + COPY), then run `reconcile_issn_l --apply` (repoint only, 500-change guard). |
| `reconcile_issn_l` | Set `sources.issn_l` to the ISSN IC's ISSN-L wherever the source owns it (oxjob #2154: 5,402 sources disagreed on 2026-11-11). Adds a missing ISSN-L only for ids in `--adopt-ids`; leaves two-family sources and ISSN-Ls another source owns alone. Receipt + `--revert`. |
| `resolve_conflicts` | Drain the conflict queue: auto-merge 2-way, exact-normalized-name, type-compatible, un-curated pairs (winner = more works, then lower id); mark the rest `needs_review`. |
| `fill_country_from_host` | Fill a NULL `country_code` from the source's host (publisher, else institution) when >= 3 of the host's other titles carry a country and all carry the same one (oxjobs #2208, #2513), so a journal that gets a host also gets its country. Holds: DOAJ journals, `data/host_country_holds.csv`, a publisher record or institution naming another country, China via a publisher host, works' authors >= 80% from one other country (OpenAlex API). Writes NULLs only, guarded on the host; prints a RECEIPT line; `--revert <receipt.json>`. |
| `apply_oa_flags` | Recompute `is_oa_high_oa_rate` (mapping tables + `ojs_beacon_mint`), `is_fully_open_in_jstage`, and `is_ojs` from `ojs_beacon_issn`. |
| `apply_source_curations` | Copy journals' OA corrections from users-api's central curations table (entity `sources`: `is_oa`, `oa_flip_year`; oxjob #1224) into `source_oa_override`, latest per source and field, then re-derive those sources' flags. Correct a journal's OA flag by POSTing a curation, never by editing `source_oa_override` (Jason, 14 Nov 2026: one corrections table). Needs `USERS_API_KEY`: a site curator's key (curation-bot), never an admin one. |
| `load_ojs_beacon` | Full-replace `ojs_beacon_issn` from a Beacon CSV, then recompute `is_ojs`. Run by `watch_datasets` when PKP publishes a new Beacon edition (Harvard Dataverse doi:10.7910/DVN/OCZNVY, yearly; by hand until oxjob #3308). Minting new journals from the Beacon stays by hand (`ojs_beacon`). |
| `butler_apc` | ScholCommLab's APC list prices by year (Harvard Dataverse doi:10.7910/DVN/AZ985C; oxjob #571) -> `apc_usd_by_year`, `apc_prices_by_year`, `apc_usd`, `apc_prices`. Run by `watch_datasets` in delta mode (`--base-file`): it writes only what the new version changed and the registry still holds as last loaded, so APC corrections made in the registry since (oxjobs #1855, #188) are kept and counted. Receipt + `--revert`. |
| `watch_datasets` | **Weekly.** Asks Harvard Dataverse and Zenodo for the latest version of each dataset in `data/watched_datasets.json`. On a new version: downloads the files it needs (by role, checksum-verified), checks their columns against the registry, runs the loader as a dry run, and applies only when the layout is unchanged and the change is inside the dataset's bounds. Otherwise the version is **held** with the reason, and a person applies it with `run --approve <key>@<version>` (a layout change needs a loader change first). `check` reports versions only; `run --dry-run` writes nothing; `revert --run <id>` undoes one load. One line per new version goes to Slack #bot from Kyle's Mac, or to Sentry on Heroku, where a newly held version also exits 1 (failure email). oxjob #3308. |
| `refresh_source_stats` | Reload `source_works_count` + `source_publication_years` from api.openalex.org/sources (~282K sources, ~1,400 cursor pages, one-transaction TRUNCATE+COPY). Uses `OPENALEX_UI_ADMIN_API_KEY` to run unthrottled. |
| `conference_retype` | Weekly re-run of the conference rule (oxjob #2494 / #2702): a journal-typed source with >= 100 visible works, >= 90% of them conference papers or abstracts (live API), becomes `conference` when every guard holds (registry still journal; no `excluded` / `reverted` row; no journal-title word in the name; its records don't call themselves journal articles or book items unless the name says proceedings / conference / meeting). The rest are logged `held` in `conference_retype_log` with the reason. Caps: 100 sources / 500K works a run, else none. `--dry-run`. Revert one: the module docstring. |
| `load_source_list` | Full-replace one external source list from a CSV in `data/source_lists/` into `source_list_member`, then `recompute_listed_in`. **By hand, on request** for lists on their maintainers' own websites (no schedule, by decision — oxjob #1205): run when a maintainer sends a new edition (email / support ticket). Lists and datasets published on Zenodo or Harvard Dataverse are different since 11 Dec 2026: `watch_datasets` watches them (oxjob #3308, below). |

## Source lists (`sources.listed_in`)

"Which external lists is this source on?" — a multivalued, non-normative column
(`listed_in text[]`, e.g. `{doyens,cwts-core}`) that replaces adding one
boolean per list. Lists live in `source_list`; ISSN-keyed membership for lists we
load from a file lives in `source_list_member`. `recompute_listed_in` is the single
writer of the column and is called by `jobs/doaj` and `jobs/load_source_list`.

**Updating a list from a maintainer's own website is a manual step, on purpose**
(oxjob #1205). Lists and datasets published on Zenodo or Harvard Dataverse are
watched instead: see "Watched datasets" below (oxjob #3308). For the rest there is no fetch job: the
maintainers email a new edition (or it arrives in a support ticket), someone
converts it to the CSV shape documented in `jobs/load_source_list.py`
(`name,issns,active,withdrawn_date,withdrawal_reason`), drops it in
`data/source_lists/<list>-<YYYY-MM-DD>.csv`, and runs:

```bash
python -m jobs.load_source_list --list doyens \
    --csv data/source_lists/doyens-2026-07-01.csv --version 2026-07-01 --dry-run
python -m jobs.load_source_list --list doyens \
    --csv data/source_lists/doyens-2026-07-01.csv --version 2026-07-01
```

Idempotent (re-running the same file changes nothing). Adding a brand-new list =
one `INSERT INTO source_list` (id is the public value users filter on; kebab-case)
plus a load. Walden mirrors the column verbatim (`CreateSources`) into the sources
API and the dehydrated source on work locations, and builds the `source-lists`
entity (`api.openalex.org/source-lists/<id>`) from `source_list` itself.

**A list is not live until four things outside this repo are done** (oxjob #1205):

1. **Works backfill in Elasticsearch.** `listed_in` is excluded from the works
   content hash (so a list load does not re-stamp ~100M works' `updated_date`),
   which also means the nightly ES sync never picks the affected works up. Run the
   Databricks job *Sync All Works to Elasticsearch* with `is_full_sync=false`,
   `listed_in=<id>` (or `*` for every list) after the next nightly end2end has
   rebuilt `openalex_works`. Until then `works?filter=primary_location.source.listed_in:<id>`
   is nearly empty while `sources?filter=listed_in:<id>` is complete.
2. **elastic-api `config/source-lists.yaml`**: add the id under `values:`. It is a
   closed vocabulary — OQL rejects `listed in is <id>` as `invalid_value` until it
   is there. (`PROPERTIES_VERSION` does not change for a new value.)
3. **openalex-gui `src/listedIn.js`**: a short label, or the site shows the bare id.
4. **Help center** `content/data/source-lists.md` Values table (+ `updated:`).

## Watched datasets (`jobs/watch_datasets`, oxjob #3308)

Kyle, 11 Dec 2026, after ScholCommLab posted version 2.0 of their APC dataset and told us by
email: "i wonder if we should instead set the ingest to watch for new versions posted online and
automatically draw those?", then "go ahead and make that tool and implement and yes to broader
coverage of other lists that are on zenodo". That changes #1205's "by hand, no schedule" for
anything published on Zenodo or Dataverse; lists on maintainers' own websites stay by hand.

The registry is `data/watched_datasets.json` (host, DOI or Zenodo concept id, loader, file roles
with expected columns, bounds, and `baseline` = the version loaded before the watcher existed):

| key | where | loader | on a new version |
|---|---|---|---|
| `scholcommlab-apc` | Dataverse doi:10.7910/DVN/AZ985C | `butler_apc` (delta mode) | applied when the columns are unchanged, under 10% of covered journals change, the changed journals hold under 7.5M works (the Guardrails size), and the file diff agrees with the maintainers' correction log; else held |
| `pkp-beacon` | Dataverse doi:10.7910/DVN/OCZNVY | `ojs_beacon` (`load_ojs_beacon`) | applied when the columns are unchanged and `is_ojs` moves by under 15% (under 3% lost); else held |
| `cwts-core` | Zenodo 10.5281/zenodo.10949670 | none (watch only) | always held: a 4.9 GB zip, a Guardrails pre-clear and a registry handoff script (oxjob #2478) |
| `vabb-shw` | Zenodo 10.5281/zenodo.1466956 | none (watch only) | always held: ECOOM's Zenodo record stops at 2020; the list we load is the newer one on ecoom.be |

```bash
python -m jobs.watch_datasets check                       # versions only; writes nothing (add --no-db off Heroku)
python -m jobs.watch_datasets run --dry-run               # download, check, summarise; writes nothing
heroku run -a openalex-sources --no-tty "python -m jobs.watch_datasets run --dataset scholcommlab-apc --approve scholcommlab-apc@2.0"
heroku run -a openalex-sources --no-tty "python -m jobs.watch_datasets revert --run <id>"
```

A hold is not a failure: the summary and the reason are in `dataset_watch_run`, and the weekly
run stays quiet about that version afterwards. To add a dataset: one entry in the JSON, and a
loader class in `jobs/watch_datasets.py` only if it should load without a person.

Outside this repo, already automatic: openalex-ingest `ror.py` reads the newest ROR data dump from
Zenodo's `ror-data` community. openalex-walden loads nothing from Zenodo or Dataverse (checked
11 Dec 2026: every match there is Zenodo as a repository).

Not watched, because the maintainer publishes on its own site (candidates if they ever move, or
if we build per-site checks): every `jobs/fetch_source_list` adapter (medline, norway, jufo,
erih-plus, scielo, latindex, jpps, ki-jl, abdc, tci, sinta, russia, poland, vabb-shw via ecoom.be,
fnege, tr-dizin, dhet, ft50, utd24, anvur, kci, ccf, fecyt-seal, nbra, publindex, dongbi, ddh via
its OAI feed), plus doyens and oarl (sent to us by email), NDL (`ndl_journals`) and Mir@bel
(`mirabel`), which already run on a schedule.

## Adding a journal from a support ticket (`jobs/add_journal`)

A journal (usually OJS) that asks to be indexed is added by harvesting its own OAI-PMH feed: the
#1417 RUNBOOK as one job, generalised from the 2026-10-05 Zendesk OJS fixes and the 2026-10-22 DDH
mints. `probe` is read-only and runs anywhere; `apply` writes, on the dyno, dry run first:

```bash
python -m jobs.add_journal probe https://journal.example/index.php/abc --issn 1234-5679 --ticket 26368 --out /tmp/j.csv
heroku run -a openalex-sources --no-tty "python -m jobs.add_journal apply --json '[<row>]'"            # dry run
heroku run -a openalex-sources --no-tty "python -m jobs.add_journal apply --json '[<row>]' --execute"
```

`apply` matches by ISSN (or mints a journal source), and registers one `oai_pmh_endpoint` row with
`is_journal_host` unless a row on the same install could harvest the same records (a #1418 split:
the feed is held). The daily openalex-ingest harvest picks the row up; verify the next day.

## Scheduling (Advanced Scheduler)

Triggers are managed via the Service API (`https://api.advancedscheduler.io/triggers`,
Bearer `ADVANCED_SCHEDULER_API_TOKEN`) — no dashboard clicking. Current schedule (UTC):

| when | job |
|---|---|
| Mon 05:00 | `issn_to_issnl` |
| Mon 05:15 | `refresh_source_stats` |
| Mon 05:30 | `datacite_clients && sync_datacite_clients` |
| Mon 05:45 | `doaj --mint` |
| Mon 05:55 | `apply_oa_flags` |
| Mon 06:05 | `ndl_journals` (trigger fba064a3; first run by hand 24 Nov 03:01 UTC, oxjob #2547) |
| Mon 06:20 | `watch_datasets run` (trigger 6ed60ae6; Basic dyno; oxjob #3308) |
| 1st of month 07:15 | `mirabel` (trigger c1bcf54e; first run by hand 30 Nov 17:25 UTC: 55,553 accesses, 43,331 tied; moving walls change each January, monthly keeps the load on Mir@bel light; oxjob #2598) |
| daily 02:00 | `apply_source_curations` (20:00 CT, so a curation posted by then rides that night's End 2 End) |
| daily 02:10 | `fill_country_from_host` (20:10 CT: a host bound during the day brings its country before the night) |
| Mon 02:20 | `conference_retype` (Sunday 20:20 CT, so a retype rides that night; trigger 082e03d5, oxjob #2702) |
| daily 06:00 | `crossref_journals && sync_crossref_journals` |
| daily 06:30 | `resolve_conflicts` |

Failure emails go to all app collaborators on the first failed execution per trigger per
day (exit-code based).

## Core library

`sources_lib.py` holds the primitives every feed shares:

- `MatchContext(conn, name_link=..., exclude_from_names=...)` + `match_source(...)` —
  THE match cascade, one implementation for every feed: direct ISSN match → ISSN-L
  expansion (incoming ISSNs are resolved through the `issn_to_issnl` map, catching
  print/online twins whose ISSN sets don't overlap) → guarded unique-name match
  (`name_link_guard`: ≥3 name tokens, no publisher contradiction, previously-parked
  sources stay parked) → no match. Ambiguous/refused outcomes park in the conflict queue.
- `mint_source(...)` / `enrich_journal(...)` — mint with an auto-minted S-id; feed-refresh
  a matched journal. Enrichment is override-guarded: a source touched by a curator
  (`override_timestamp`) never has its `display_name` overwritten by a feed.
- `recompute_is_oa(conn)` — the SINGLE writer of `is_oa` (any of the four OA signals);
  every feed job calls it at the end of its run instead of asserting `is_oa` itself.
- `merge_source(conn, loser_id, winner_id, rule, ...)` — first-class merge: ISSNs move to
  the winner, the loser becomes a redirect (`issn_l` cleared), the winner's ISSN-L is
  re-resolved over its own enlarged set, and the merge is audited.
- `normalize_issns`, `normalize_name`, `resolve_issn_l`, `insert_issns` — shared helpers.

## Migrations

Raw SQL in `migrations/NNN_*.sql`, applied in order by `migrate.py` (tracked in
`schema_migrations`, idempotent). Heroku runs `python migrate.py` automatically on every
deploy (release phase). `DATABASE_URL` points at the live Heroku Postgres, so running
`migrate.py` locally also migrates production — that is the intended workflow.

## Local development

```bash
source .venv/bin/activate           # Python 3.13; pip install -r requirements.txt
python -m jobs.sync_crossref_journals --dry-run --limit 2000
```

`.env` (gitignored) needs `DATABASE_URL`; `CROSSREF_API_KEY` and
`ADVANCED_SCHEDULER_API_TOKEN` are optional locally (both are set as Heroku config vars).

Prefer running fetch/sync jobs **on Heroku** (`heroku run:detached -a openalex-sources
"python -m jobs.X"`) — the dyno sits next to the database, so bulk writes are ~30× faster
than over the WAN, and long fetches aren't at the mercy of your laptop.

## Deploying

```bash
git push origin main          # code review / backup
git push heroku main          # deploy; release phase runs migrations
```

## Databricks side

- Federated catalog: `openalex_sources` (UC connection `postgres-sources`); read
  `openalex_sources.public.sources` directly (`issns` federates as a proper array;
  JSONB columns federate as strings — parse with `from_json`). Legacy column names are
  the consumer's job: `issn_l AS issn`, `homepage_url AS webpage`.
- Until the Phase-5 cutover, the walden `CreateSources` DLT still builds the production
  sources table from a frozen 2026-06-30 snapshot; changes made here become
  production-visible at cutover. See the parity audit + cutover checklist in
  oxjobs `working/sources-table-to-postgres/`.

## License

[MIT](LICENSE) © OurResearch
