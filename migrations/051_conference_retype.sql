-- 051 conference_retype_log: every decision of jobs/conference_retype (oxjob #2702), which re-runs #2494's rule weekly
-- (journal-typed source, >= 100 visible works, >= 90 percent conference papers / abstracts -> type conference).
-- 'retyped' and 'held' rows are the job's; 'excluded' and 'reverted' rows are hand decisions that keep the job off a
-- source for good. Seeded with the 34 real journals, book series and held sources #2494 and #2702 read by hand.
-- Down: DROP TABLE conference_retype_log;

CREATE TABLE IF NOT EXISTS conference_retype_log (
    id                 BIGSERIAL PRIMARY KEY,
    source_id          BIGINT NOT NULL,
    decided_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    decision           TEXT NOT NULL CHECK (decision IN ('retyped', 'held', 'excluded', 'reverted')),
    type_before        TEXT,
    type_after         TEXT,
    works              INTEGER,           -- visible works whose primary source it is (live API, that day)
    conference_works   INTEGER,           -- of those, typed conference-paper or conference-abstract
    journal_like_works INTEGER,           -- of those, whose primary record calls itself a journal article / book item
    reason             TEXT,
    display_name       TEXT
);
CREATE INDEX IF NOT EXISTS conference_retype_log_source ON conference_retype_log (source_id, decided_at DESC);

INSERT INTO conference_retype_log (source_id, decision, type_before, type_after, reason, display_name)
SELECT v.source_id, v.decision, v.type_before, v.type_after, v.reason, v.display_name FROM (VALUES
    (25739708, 'excluded', 'journal', 'journal', '#2494 hand read: real journal (IJRMMS & Geomechanics Abstracts); items mistyped', 'International Journal of Rock Mechanics and Mining Sciences & Geomechanics Abstracts'),
    (133353349, 'excluded', 'journal', 'journal', '#2494 hand read: abstracting journal (Fuel and Energy Abstracts)', 'Fuel and Energy Abstracts'),
    (59248909, 'excluded', 'journal', 'journal', '#2494 hand read: journal supplement (European Urology Supplements)', 'European Urology Supplements'),
    (4393917809, 'excluded', 'journal', 'journal', '#2494 hand read: book series (LNICST, like LNCS): book-series lead, not conference', 'Lecture notes of the Institute for Computer Sciences, Social Informatics and Telecommunications Engineering'),
    (145630249, 'excluded', 'journal', 'journal', '#2494 hand read: journal supplement (Neuroscience Research Supplements)', 'Neuroscience Research Supplements'),
    (4210210137, 'excluded', 'journal', 'journal', '#2494 hand read: abstracting journal (J Chem Soc Abstracts)', 'Journal of the Chemical Society Abstracts'),
    (4387287141, 'excluded', 'journal', 'journal', '#2494 hand read: real journal (Genetics in Medicine Open); items mistyped', 'Genetics in Medicine Open'),
    (4210216037, 'excluded', 'journal', 'journal', '#2494 hand read: real journal (History Workshop Journal); items mistyped', 'History Workshop Journal'),
    (4210202272, 'excluded', 'journal', 'journal', '#2494 hand read: real journal (Mesentery and Peritoneum)', 'Mesentery and Peritoneum'),
    (4220651212, 'excluded', 'journal', 'journal', '#2494 hand read: book series (Advanced Studies in Pure Mathematics)', 'Advanced studies in pure mathematics'),
    (4210167489, 'excluded', 'journal', 'journal', '#2494 hand read: abstracting serial of a journal (Abstracts of Papers Printed in Phil Trans)', 'Abstracts of the Papers Printed in the Philosophical Transactions of the Royal Society of London'),
    (188428354, 'excluded', 'journal', 'journal', '#2494 hand read: journal supplement (J Crohns Colitis Supplements)', 'Journal of Crohn s and Colitis Supplements'),
    (4306510356, 'excluded', 'journal', 'journal', '#2494 hand read: journal record (FASEB Journal MAG variant)', 'FASEB Journal (Federation of American Societies for Experimental Biology); (United States)'),
    (64068365, 'excluded', 'journal', 'journal', '#2494 hand read: journal supplement (Int J Med Microbiology Supplements)', 'International Journal of Medical Microbiology Supplements'),
    (4393913908, 'excluded', 'journal', 'journal', '#2494 hand read: law review (journal)', 'Supreme Court law review'),
    (4210173618, 'excluded', 'journal', 'journal', '#2494 hand read: journal supplement (International Affairs Review Supplement)', 'International Affairs Review Supplement'),
    (4210185593, 'excluded', 'journal', 'journal', '#2494 hand read: journal (Exercise Biochemistry Review)', 'Exercise Biochemistry Review'),
    (183310558, 'excluded', 'journal', 'journal', '#2494 hand read: book series (Geometry and Topology Monographs)', 'Geometry and topology monographs'),
    (4210177316, 'excluded', 'journal', 'journal', '#2494 hand read: journal supplement (Radiation Research Supplement)', 'Radiation Research Supplement'),
    (7407066911, 'excluded', 'journal', 'journal', '#2494 hand read: journal (J Int Soc Chinese Health Practices)', 'The Journal of the International Society of Chinese Health Practices'),
    (4220651422, 'excluded', 'journal', 'journal', '#2494 hand read: journal-named (J Robotics & Autonomous Systems)', 'Journal of robotics & autonomous systems'),
    (75900202, 'excluded', 'journal', 'journal', '#2494 hand read: real journal (Software - Concepts and Tools)', 'Software - Concepts and Tools / Structured Programming'),
    (2764412153, 'excluded', 'journal', 'journal', '#2494 hand read: journal supplement (Primate Research Supplement)', 'Primate Research Supplement International Primatological Society'),
    (4210211674, 'excluded', 'journal', 'journal', '#2494 hand read: monograph series (Hesperia Supplements)', 'Hesperia Supplements'),
    (4306500896, 'excluded', 'journal', 'journal', '#2494 hand read: journal (African Symposium: On-Line Educational Research Journal)', 'African Symposium: An On-Line African Educational Research Journal'),
    (4306529741, 'excluded', 'journal', 'journal', '#2494 hand read: journal-named (SFU Undergraduate Research Symposium Journal)', 'SFU Undergraduate Research Symposium Journal'),
    (4306500190, 'excluded', 'journal', 'journal', '#2494 hand read: book series (ACS Symposium Series, like LNCS): book-series lead; the one miss in the bar sample seed 24941', 'ACS Symposium series. American Chemical Society'),
    (120256695, 'excluded', 'journal', 'journal', '#2702 hand read: journal supplement (Atherosclerosis Supplements, Elsevier, ISSN 1567-5688): a real journal printing meeting abstracts; #2494 rule', 'Atherosclerosis Supplements'),
    (147586446, 'excluded', 'journal', 'journal', '#2702 hand read: journal supplement (Archives of Cardiovascular Diseases Supplements, Elsevier, ISSN 1878-6480); #2494 rule', 'Archives of Cardiovascular Diseases Supplements'),
    (58700017, 'excluded', 'journal', 'journal', '#2702 hand read: journal supplement (Clinical Nutrition Supplements, Elsevier, ISSN 1744-1161); #2494 rule', 'Clinical Nutrition Supplements'),
    (197844434, 'excluded', 'journal', 'journal', '#2702 hand read: journal supplement (Oral Oncology Supplement, Elsevier, ISSN 1744-7895); #2494 rule', 'Oral Oncology Supplement'),
    (80222136, 'excluded', 'journal', 'journal', '#2702 hand read: real journal (CVD Prevention and Control, Elsevier/World Heart Federation, ISSN 1875-4562) printing congress abstracts; items typed by content', 'CVD prevention and control'),
    (7407064091, 'excluded', 'journal', 'journal', '#2702 hand read: real journal (Archives of ISPRM, ISSN 3135-4920, Baycinar) whose first issues print the ISPRM congress abstracts', 'Archives of ISPRM'),
    (7407122595, 'excluded', 'journal', 'journal', '#2702 hand read: deliberately set journal by #875 (ZD 26794, 17 Nov; openalex-sources 7de9bed) so its DataCite deposits group; walden 26c57f6c has since widened that tier to conference, so #875 may revert it; left to #875 (178 works); resolution: the reason (DataCite ISSN tier read journal only) ended with walden 26c57f6c (tier reads journal or conference); retype to conference once #875 or the ticket owner agrees, or a later wave of this rule re-reads it', 'Abstracts & Proceedings (International Conference on Political Economy)')
) AS v(source_id, decision, type_before, type_after, reason, display_name)
WHERE NOT EXISTS (SELECT 1 FROM conference_retype_log l WHERE l.source_id = v.source_id AND l.decision = 'excluded');
