"""oxjob #1013 (support factory #2254), off-desk problem worker run-3bbcf4db4eb54e26, 4 Dec 2026: clear the harvest
checkpoint of endpoints that lost records to the old out-of-order batching bug, so the next daily harvest re-reads
the whole feed with the fixed code. ONE transaction, dry run by default (rolled back); --execute commits.

Why: openalex-ingest call_pmh_endpoint() before 3791279 (Casey, 16 Sep 2026, Heroku v147, #1118) kept one open batch
per datestamp and flushed it only when the next record's date was LATER; a backward step dropped the pending batch and
the end-of-run cleanup flushed only the last date. DSpace lists records in item order, so a first harvest (or any
wide-window harvest) before 16 Sep lost every batch the walk stepped back from. The fix is live (flush on any date
change, sweep every open bucket, 'Record loss:' warning; verified on run.2661 16 Sep), and save_batch keys objects on
record content since 01f1ef1 (19 Sep), so a re-walk lands the lost records at new keys and Auto Loader ingests them.
But the checkpoint (most_recent_date_harvested) moved past the lost records, and their datestamps never change, so no
daily run reads them again. A NULL checkpoint makes the next daily run a first harvest (no 'from'; openalex-ingest
b6e551b, 28 Sep; the #832 TEC reset, 15 Nov, is the precedent).

Endpoints (live feed vs openalex.repo.repo_items distinct identifiers, 4 Dec 2026 06:11 CT; every missing record is
dated before 16 Sep, none after; work/feed_gap_2026-12-04.json):
  kugtp755sa8djvcapceh  Rabdan Academy S7407064534  scholarlyworks.ra.ac.ae  feed 1,357, held 1,273, missing 84 (ZD 23778)
  kp69d68w7qtggbma6ftj  UNCW S7407055451           repository.uncw.edu      feed 1,172, held 999, missing 174 (ZD 28307)
  plus 76 more endpoints with the same confirmed gap (live feed listed in full; 90%+ of the missing records sit in the
  set a replay of the old loop over the live feed order drops; work/class_sample_2026-12-04.json): 78 endpoints,
  21,077 records in all, in two waves (WAVE1 22 endpoints incl. both examples; WAVE2 56, run with --wave2 once WAVE1
  has landed in repo_items).

Guards per endpoint: id + source_id + host in pmh_url + status 'active' + checkpoint not NULL and not before the value
seen on 4 Dec (daily runs move it forward; NULL or earlier means someone already reset it: SKIP and read why). Receipt keeps every 'before' row.

Run on desk from the openalex-sources checkout (lanes_registry login, rows only), any time; the next daily harvest
(~10:00-12:40 UTC) re-reads the feeds, the Repo job ingests them, and the End 2 End night after puts them on the API:
    cp <this file> handoff/oxjob1013-reharvest-checkpoints-2026-12-04.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1013-reharvest-checkpoints-2026-12-04.py
    python3 ~/ox/oxjobs/working/source-record-corrections-from-tickets/work/run_registry.py handoff/oxjob1013-reharvest-checkpoints-2026-12-04.py --execute
    (WAVE2 later: the same two lines with --wave2 added)
Revert (before the daily run): UPDATE oai_pmh_endpoint SET most_recent_date_harvested = '<receipt before>' WHERE id = '<id>'.
After the harvest the re-read records are real records of a registered feed; drop any only through location_denylist.
Tested off desk on SQLite with the oai_pmh_endpoint columns it touches (dry run, execute, re-run skips).
"""
import json
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

EXECUTE = "--execute" in sys.argv
engine = create_engine(os.environ["DATABASE_URL"].replace("postgres://", "postgresql://", 1), future=True)
R = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": EXECUTE, "job": 1013, "tickets": [28307, 23778],
     "wave": 2 if "--wave2" in sys.argv else 1,
     "set": [], "skipped": []}

# (endpoint id, source id, host, checkpoint seen 4 Dec 2026 on user.openalex.org/oaipmh-sets, records the bug lost)
# WAVE1: the seeded sample's 22 confirmed endpoints, incl. both ticket examples (Rabdan, UNCW): 53,519 feed records
# to re-walk, 2,412 lost, ~31K S3 objects (one per date change in feed order).
WAVE1 = [
    ("7319a19689eea74c487", 4306401133, "ir.dut.ac.za", "2026-11-25", 373),  # feed 6136, missing 381
    ("d7e90d109ef8b372006", 4306400366, "repository.ut.edu.co", "2025-11-18", 316),  # feed 2853, missing 317
    ("mzxxru3cmcp6j5r6tgxj", 7407055278, "repositorio.fucsalud.edu.co", "2026-12-03", 200),  # feed 3025, missing 289
    ("db52996f3300693a514", 4306400022, "repositorio.ismt.pt", "2026-12-01", 197),  # feed 1764, missing 198
    ("kp69d68w7qtggbma6ftj", 7407055451, "repository.uncw.edu", "2026-11-22", 171),  # feed 1172, missing 174
    ("wte4pfwvwwknyq8pczbh", 7407055455, "open-science.canada.ca", "2026-12-03", 163),  # feed 4598, missing 220
    ("npng8ddtxmmq4osaib4q", 7407063270, "proforis.phsg.ch", "2026-12-03", 150),  # feed 5178, missing 154
    ("mtlfpapo4fakseenvrjc", 4306401270, "eu04.alma.exlibrisgroup.com", "2026-12-02", 119),  # feed 4480, missing 126
    ("tf39qnc3qnot6cywxsdz", 7407063266, "repository.difu.de", "2026-11-18", 111),  # feed 4733, missing 114
    ("phpah89xsyq9dwwdyszc", 7407055374, "www.genderopen.de", "2026-12-02", 88),  # feed 3852, missing 108
    ("kugtp755sa8djvcapceh", 7407064534, "scholarlyworks.ra.ac.ae", "2026-07-06", 84),  # feed 1357, missing 84
    ("3y6pexxawqlysurazohd", 7407064435, "trentu.scholaris.ca", "2026-08-17", 71),  # feed 2284, missing 71
    ("umcncu6vpkxxelncszet", 7407063283, "repository.ust.edu.ye", "2026-11-02", 69),  # feed 2800, missing 71
    ("mpid3pagzimsshugdjf6", 7407055235, "repositorio.ecci.edu.co", "2026-11-27", 68),  # feed 4026, missing 93
    ("css5xyhdsxd4u8ov4nu8", 7407055435, "repository.uniagraria.edu.co", "2026-11-20", 62),  # feed 570, missing 62
    ("obkyjleh98b9msttxtnf", 7407055317, "dspace.aztidata.es", "2026-11-03", 52),  # feed 871, missing 52
    ("nlphbcc9sehopa5biakd", 7407055131, "iasc.hiberniacollege.com", "2026-11-12", 37),  # feed 206, missing 38
    ("cva37km5ovypz7aba8xe", 7407055183, "omorika.sfb.bg.ac.rs", "2026-12-03", 31),  # feed 2965, missing 34
    ("k2ne3mfqfntqormjnkny", 4306402590, "mta.scholaris.ca", "2026-12-01", 27),  # feed 372, missing 28
    ("3b98684bacaa9a7c0e8", 4306400056, "ifosslr.org", "2021-07-13", 13),  # feed 95, missing 13
    ("agokymyfmgr9nc7sxdd3", 7407061969, "ojs.weizenbaum-institut.de", "2026-12-02", 7),  # feed 110, missing 7
    ("pwtkq7gphstxfd4qbvx9", 7407055293, "reliam.ensam.eu", "2026-11-24", 3),  # feed 72, missing 4
]
# WAVE2 (--wave2; run it only after WAVE1 landed in repo_items): the class audit's 56 confirmed endpoints, 359,407 feed
# records to re-walk, 18,665 lost, ~224K S3 objects.
WAVE2 = [
    ("bfketiiaehrvbqcciebc", 7407055403, "repositorio.unicartagena.edu.co", "2026-12-03", 1583),  # feed 19149, missing 1623
    ("ca1ca02d8d22b5adefc", 4306400074, "cdigital.uv.mx", "2026-11-29", 1478),  # feed 18066, missing 1480
    ("bbfd8cf0ed14558bacf", 4377196607, "eir.nuos.edu.ua", "2026-12-04", 1445),  # feed 11820, missing 1456
    ("f62a3bce0a4ef002661", 4306400353, "oparu.uni-ulm.de", "2026-11-27", 1092),  # feed 13435, missing 1168
    ("8bpapxekgd7sy76p4ths", 7407055421, "repositorio.ucp.edu.co", "2026-12-04", 1003),  # feed 14906, missing 1037
    ("5bj6cjjhhvzlyphtitt3", 7407055239, "openscience.ub.uni-mainz.de", "2026-12-04", 840),  # feed 13023, missing 903
    ("xzpaav9hfj3ofx3bwfhi", 7407055415, "red.uao.edu.co", "2026-12-04", 787),  # feed 13178, missing 955
    ("w3rfedxuthzduvza3ifk", 7407055423, "alejandria.poligran.edu.co", "2026-12-02", 780),  # feed 7294, missing 789
    ("44341c5ff3a1c9b5e36", 4377196754, "dspace.unila.edu.br", "2026-12-04", 736),  # feed 8524, missing 744
    ("6srjub6jhzwqghuxfesk", 7407055340, "acikerisim.mu.edu.tr", "2026-10-08", 731),  # feed 5874, missing 738
    ("iuj8ppecucmybybpuk9u", 7407063275, "repositorio.ufro.cl", "2026-09-14", 721),  # feed 9465, missing 721
    ("k7w5pvwpmkpgtikzta92", 7407055436, "bdigital.uexternado.edu.co", "2026-12-03", 619),  # feed 19216, missing 665
    ("zjfbico9pdws3tbqjxm3", 7407055166, "oai.e-spacio.uned.es", "2026-12-04", 617),  # feed 18425, missing 663
    ("3b69d669d05c6585bea", 4306402241, "ruja.ujaen.es", "2026-12-03", 568),  # feed 7534, missing 596
    ("9663df6fb012160874d", 4306401039, "ruja.ujaen.es", "2026-12-03", 563),  # feed 7534, missing 588
    ("oj8ebu8w5crujf2hstdf", 7407055425, "digitk.areandina.edu.co", "2026-12-03", 530),  # feed 7466, missing 559
    ("edkx9788dpmxavadnhaf", 7407055416, "repository.udca.edu.co", "2026-12-01", 483),  # feed 6159, missing 493
    ("jictugghugk7wvs3vrnn", 7407063269, "open.uni-marburg.de", "2026-12-04", 381),  # feed 9204, missing 424
    ("5pxmzw3ehbeaqyhua28f", 7407052928, "openhsu.ub.hsu-hh.de", "2026-12-04", 367),  # feed 9529, missing 405
    ("r4xovzhssrsizpa8ga6a", 7407055420, "repository.ces.edu.co", "2026-11-17", 318),  # feed 8436, missing 319
    ("plnwhuges5uqjmq9nygv", 7407055422, "repositorio.uniajc.edu.co", "2026-12-04", 313),  # feed 3234, missing 346
    ("4csbhrj3m7zt3vydju5x", 7407055232, "repositorio.ucjc.edu", "2026-12-03", 305),  # feed 2053, missing 324
    ("tenqhpf4gqxkhgcuoeg8", 7407055250, "repositorio.accefyn.org.co", "2026-12-04", 224),  # feed 4110, missing 230
    ("gncjmd2wspmjb3mzu6j3", 7407055434, "repository.libertadores.edu.co", "2026-12-01", 209),  # feed 7814, missing 229
    ("l6r8fqxf84hg3xuqslkj", 4306402614, "eartharxiv.org", "2026-12-02", 191),  # feed 8209, missing 215
    ("2w2pg3mm8yka5absqfgf", 4306402488, "ecoevorxiv.org", "2026-12-02", 182),  # feed 4018, missing 206
    ("3wgj8mcgdtdkmy7xz3r2", 7407055394, "publikationsserver.phtg.ch", "2026-12-03", 118),  # feed 4072, missing 137
    ("jwvnn6jtqtnymlynsd7c", 7407055404, "repositorio.ufps.edu.co", "2026-12-03", 117),  # feed 11923, missing 453
    ("turtdbgbsjnhmbusimkx", 7407055367, "repositorio.cespu.pt", "2026-11-26", 112),  # feed 2805, missing 112
    ("5thty3vqm5xccmswen4m", 4377196647, "repositorio.ucundinamarca.edu.co", "2026-06-10", 109),  # feed 1433, missing 125
    ("9uvgm22drbryldv3gvok", 7407055286, "diposit.eina.cat", "2026-11-09", 104),  # feed 628, missing 104
    ("05e2809451251f4cd12", 4377196388, "repositorio.cuc.edu.co", "2026-12-04", 100),  # feed 13428, missing 357
    ("furepwux3zjjojwjcr9z", 7407055347, "ralf.ius.bg.ac.rs", "2026-10-13", 95),  # feed 2587, missing 95
    ("62gctsxoyynql72epvhs", 7407055382, "kartdok.staatsbibliothek-berlin.de", "2026-11-19", 88),  # feed 1890, missing 340
    ("ag7hwcgm9pgm2henccsc", 7407055306, "repff.fil.bg.ac.rs", "2026-12-04", 88),  # feed 3049, missing 93
    ("jnoed6eo8ps2h2ubqn8j", 7407055219, "epub.fir.de", "2026-12-04", 70),  # feed 2997, missing 81
    ("6smhxleyr8qknktcgmrf", 7407055426, "repositorio.ucn.edu.co", "2026-12-03", 70),  # feed 3163, missing 100
    ("exsrbsrxble4gvpc7fjn", 7407055316, "bdigital.uniquindio.edu.co", "2026-08-28", 68),  # feed 5644, missing 68
    ("lt7nacxevnfw74um4j48", 7407055406, "repositorio.unisucre.edu.co", "2026-12-04", 62),  # feed 1798, missing 65
    ("nqdjk8uvhfcm2i7ita3q", 7407055342, "digiuv.villanueva.edu", "2026-11-12", 52),  # feed 778, missing 53
    ("cdzhutkpwtmybeavynpr", 7407055424, "repositorio.ceipa.edu.co", "2026-12-04", 44),  # feed 2477, missing 54
    ("tmcjrqncuwgihw2hhvz5", 7407064433, "nscad.scholaris.ca", "2026-10-22", 43),  # feed 1512, missing 43
    ("zfvqa7cgrxj9yrhaztgb", 7407055267, "repository.ceibs.edu", "2026-12-02", 42),  # feed 4894, missing 52
    ("ed6ed0d7130b2560419", 4306402244, "ir.library.louisville.edu", "2026-11-25", 39),  # feed 7836, missing 55
    ("ppiwtovp35qiwyrfmk9g", 7407055355, "refri.institut-cacak.org", "2026-11-19", 34),  # feed 993, missing 34
    ("ecbe252f1a05e1d7d76", 7407064146, "repository.tml.nul.ls", "2026-11-28", 31),  # feed 992, missing 31
    ("2a16a1d589bb9c01ada", 115053721, "digitallibrary.amnh.org", "2026-12-02", 29),  # feed 7173, missing 32
    ("9bsbqdajwzhyy5yuqk22", 2739453174, "civilistica.emnuvens.com.br", "2026-10-01", 28),  # feed 704, missing 30
    ("357e2300235cc768f2b", 4306401533, "periodicos.ufes.br", "2026-10-14", 15),  # feed 568, missing 15
    ("wwjp7shmvsbgcbebarqs", 7407055121, "apioa.fins.uns.ac.rs", "2025-06-09", 10),  # feed 363, missing 10
    ("3jccqm72pqtrqemjhdaw", 7407055292, "acikerisim.kent.edu.tr", "2026-12-04", 9),  # feed 1904, missing 29
    ("ydehyexqv2cttblqt3qr", 7407055440, "journal.auditio.com", "2026-09-03", 8),  # feed 89, missing 8
    ("ep84xludsfec9e3mdhal", 7407055376, "lifesciences.datastations.nl", "2026-12-02", 4),  # feed 1126, missing 7
    ("4s4qdfqp742as2uacapz", 7407055371, "phys-techsciences.datastations.nl", "2026-12-02", 4),  # feed 910, missing 7
    ("a18010763e215e605f9", 4377196413, "openpub.fmach.it", "2026-12-04", 3),  # feed 13538, missing 17
    ("zc6ruwmjhq2gqphirxxr", 7407064431, "cbu.scholaris.ca", "2026-11-04", 3),  # feed 458, missing 3
]
RESET = WAVE2 if "--wave2" in sys.argv else WAVE1
STATE = ["pmh_url", "source_id", "status", "most_recent_date_harvested", "last_harvest_started", "last_harvest_finished",
         "last_record_count", "last_health_status", "error"]


class DryRun(Exception):
    pass


try:
    with engine.begin() as c:
        for eid, sid, host, seen, missing in RESET:
            row = c.execute(text(f"SELECT {', '.join(STATE)} FROM oai_pmh_endpoint WHERE id = :id"), {"id": eid}).mappings().one()
            before = {k: (None if v is None else str(v)) for k, v in row.items()}
            ok = str(row["source_id"]) == str(sid) and host in (row["pmh_url"] or "") and row["status"] == "active"
            cur = before["most_recent_date_harvested"]
            if not ok or cur is None or cur[:10] < seen:  # daily runs move it forward; NULL or earlier = someone reset it
                why = "guard failed (source, host or status)" if not ok else f"checkpoint {cur} is NULL or before the {seen} seen on 4 Dec"
                R["skipped"].append({"endpoint_id": eid, "why": why, "before": before})
                print(f"SKIP {eid} ({host}): {why}")
                continue
            n = c.execute(text("UPDATE oai_pmh_endpoint SET most_recent_date_harvested = NULL "
                               "WHERE id = :id AND source_id = :sid AND most_recent_date_harvested IS NOT NULL"),
                          {"id": eid, "sid": sid}).rowcount
            assert n == 1, eid
            R["set"].append({"endpoint_id": eid, "source_id": sid, "host": host, "missing": missing, "before": before,
                             "revert": f"UPDATE oai_pmh_endpoint SET most_recent_date_harvested = '{cur}' WHERE id = '{eid}'"})
            print(f"SET {eid} ({host}, S{sid}): most_recent_date_harvested {cur} -> NULL ({missing} records to re-read)")
        if not EXECUTE:
            raise DryRun()
    print("COMMITTED")
except DryRun:
    print("DRY RUN - rolled back")
print("RECEIPT")
print(json.dumps(R, default=str, ensure_ascii=False))
