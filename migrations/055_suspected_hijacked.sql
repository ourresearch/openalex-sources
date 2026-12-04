-- 055 Suspected hijacked journals (oxjob #2600, rulings D37 and sold-vs-stolen; shape approved 4 Dec 2026).
--
-- A stolen journal title is two sources: the real journal keeps its record and its own works; the copy gets its own
-- source, "<Journal> (suspected hijacked)", with this flag true, and the copy's works move to it. A sold title stays
-- one source: the test is sold vs stolen, never good vs bad. false means "not flagged", never "checked and clean".
-- walden's CreateSources / CreateSourcesApi / CreateWorksBase carry it to the API.
--
-- Down: ALTER TABLE sources DROP COLUMN is_suspected_hijacked;  (nothing else in the registry reads it)

-- A constant default is metadata-only on Postgres 11+; the lock wait is bounded so a busy feed job can't stall the release.
SET LOCAL lock_timeout = '10s';
ALTER TABLE sources ADD COLUMN IF NOT EXISTS is_suspected_hijacked BOOLEAN NOT NULL DEFAULT false;
