-- 052 Mir@bel's online-access records as a registry feed (oxjob #2598, Casey 2026-11-30).
--
-- Mir@bel (https://reseau-mirabel.info, a French network of libraries) records, for ~27K journals, where each one is
-- online, free or paid, for which years and behind what moving wall. Open data under the Licence Ouverte (Etalab):
-- reuse requires naming Mir@bel as the source. jobs/mirabel reloads it whole each run from the public API
-- (/titres + /acces/titres). Nothing reads it yet; it changes no source.

CREATE TABLE IF NOT EXISTS mirabel_access (
    access_id         INT PRIMARY KEY,          -- Mir@bel access id
    titre_id          INT NOT NULL,             -- Mir@bel title id (a journal's successive titles each have one)
    revue_id          INT NOT NULL,             -- Mir@bel journal id: https://reseau-mirabel.info/revue/<revue_id>
    title             TEXT,
    issns             TEXT[] NOT NULL DEFAULT '{}',
    platform          TEXT NOT NULL,            -- Mir@bel ressource, e.g. 'Cairn.info', 'Érudit', 'Persée'
    platform_id       INT,
    content           TEXT NOT NULL,            -- contenu: Intégral (full text), Résumé, Sommaire, Indexation
    diffusion         TEXT NOT NULL,            -- libre (free) or restreint (paid)
    start_date        TEXT,                     -- as given: YYYY, YYYY-MM or YYYY-MM-DD
    end_date          TEXT,                     -- as given; NULL = still running
    embargo           TEXT,                     -- KBART embargo_info: P1Y = free once a year old, R1Y = only the last year
    embargo_note      TEXT,                     -- Mir@bel's dateinfo text for the wall
    is_incomplete     BOOLEAN NOT NULL,         -- lacunaire: gaps in the run
    is_selection      BOOLEAN NOT NULL,         -- selection: selected articles only
    url               TEXT,
    mirabel_source_id BIGINT,                   -- the OpenAlex source Mir@bel links the title to
    source_id         BIGINT,                   -- our source holding the title's ISSNs (NULL: none, or ISSNs on 2+ sources)
    loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS mirabel_access_source_idx ON mirabel_access (source_id);
CREATE INDEX IF NOT EXISTS mirabel_access_platform_idx ON mirabel_access (platform);
COMMENT ON TABLE mirabel_access IS
  'oxjob #2598: Mir@bel online-access records (source: Mir@bel, reseau-mirabel.info, Licence Ouverte). Full replace per run (jobs/mirabel).';
