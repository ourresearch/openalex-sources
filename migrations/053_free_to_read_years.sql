-- 053 Free-to-read years on a journal's own platform (oxjob #2598, Casey 2026-11-30).
--
-- Copies whose DOI starts with free_to_read_doi_prefix and whose year falls in free_to_read_start_year ..
-- free_to_read_end_year are free to read on the journal's own platform (bronze: free, no licence). Not an OA-journal flag:
-- is_oa stays as it is. jobs/mirabel fills them from mirabel_access (Mir@bel's free full-text spans on Cairn and Érudit)
-- and recomputes the end year each run, so moving walls move. walden's CreateWorksBase opens the matching copies.

ALTER TABLE sources ADD COLUMN IF NOT EXISTS free_to_read_start_year INT;
ALTER TABLE sources ADD COLUMN IF NOT EXISTS free_to_read_end_year INT;
ALTER TABLE sources ADD COLUMN IF NOT EXISTS free_to_read_doi_prefix TEXT;
