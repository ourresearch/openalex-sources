-- 056 Dataset version watcher (oxjob #3308; Kyle, 11 Dec 2026).
--
-- jobs/watch_datasets checks Harvard Dataverse and Zenodo each week for a new
-- version of the outside datasets listed in data/watched_datasets.json (the
-- registry: host, persistent id, loader, file roles, bounds) and loads it when
-- the layout is unchanged and the change is inside the dataset's bounds;
-- otherwise it holds the version and records why. These two tables are its
-- memory. Nothing else reads them.
--
-- Down: DROP TABLE dataset_watch_run; DROP TABLE dataset_watch;

CREATE TABLE IF NOT EXISTS dataset_watch (
    key             TEXT PRIMARY KEY,        -- data/watched_datasets.json key
    loaded_version  TEXT,                    -- NULL = still the registry file's baseline
    loaded_released TIMESTAMPTZ,
    loaded_files    JSONB,                   -- [{role, name, checksum, size, file_id}]
    loaded_at       TIMESTAMPTZ,
    seen_version    TEXT,                    -- newest version a run acted on
    seen_outcome    TEXT,                    -- applied | held
    seen_reason     TEXT,
    checked_at      TIMESTAMPTZ
);
COMMENT ON TABLE dataset_watch IS
  'oxjob #3308: per watched outside dataset, the version loaded and the version last seen (jobs/watch_datasets).';

CREATE TABLE IF NOT EXISTS dataset_watch_run (
    id               BIGSERIAL PRIMARY KEY,
    key              TEXT NOT NULL,
    run_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    version          TEXT NOT NULL,
    released         TIMESTAMPTZ,
    previous_version TEXT,
    outcome          TEXT NOT NULL CHECK (outcome IN ('applied', 'held', 'reverted')),
    reason           TEXT,                   -- why held / when reverted
    summary          JSONB,                  -- the loader's dry-run summary + measures
    receipt          JSONB,                  -- before/after of what was written: the revert input
    files            JSONB
);
CREATE INDEX IF NOT EXISTS dataset_watch_run_key_idx ON dataset_watch_run (key, run_at DESC);
COMMENT ON TABLE dataset_watch_run IS
  'oxjob #3308: one row per new dataset version jobs/watch_datasets applied or held, with its summary and receipt.';
