-- 054: harvest_in_pieces on oai_pmh_endpoint (oxjob #2380 / #2627, Casey 2026-12-02).
-- openalex-ingest walks a window still going after 3 hours again one hour at a time (one day for
-- feeds that date records by day), saving most_recent_date_harvested after each finished piece.
-- This flag says such a walk is under way: the next run resumes exactly at the checkpoint and keeps
-- walking in pieces, instead of starting a day earlier with one request for the whole window. The
-- harvester clears it when a walk reaches its end. LA Referencia (xfaytpa8kuwx8d2xs2dz) listed
-- 3.18M records for 5 Oct - 2 Dec 2026 in no date order; every daily run was cut by the dyno
-- restart after about 1M records and started again from 5 Oct.
ALTER TABLE oai_pmh_endpoint
  ADD COLUMN IF NOT EXISTS harvest_in_pieces BOOLEAN NOT NULL DEFAULT false;
COMMENT ON COLUMN oai_pmh_endpoint.harvest_in_pieces IS
  'oxjob #2380/#2627: a walk too long for one run is under way in hour (or day) pieces; the next run resumes exactly at most_recent_date_harvested. Set and cleared by openalex-ingest.';
