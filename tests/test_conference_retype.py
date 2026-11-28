from jobs.conference_retype import decide


def cand(name, works=1000, conference=990, journal_like=0, registry_type="journal", blocked=None):
    return {"name": name, "works": works, "conference": conference, "journal_like": journal_like,
            "registry_type": registry_type, "blocked": blocked}


def test_retypes_a_proceedings_series_and_a_meeting_record():
    assert decide(cand("CEUR Workshop Proceedings"))[0] == "retype"
    assert decide(cand("58th Annual ESPE Meeting (ESPE 2019)", 1185, 1177))[0] == "retype"
    assert decide(cand("Medical Imaging with Deep Learning", 727, 661))[0] == "retype"


def test_under_the_rule():
    assert decide(cand("Some Conference", works=99, conference=99))[0] == "not_over"
    assert decide(cand("Some Conference", works=1000, conference=899))[0] == "not_over"


def test_registry_type_wins():
    assert decide(cand("CEUR Workshop Proceedings", registry_type="conference"))[0] == "not_over"
    assert decide(cand("Lecture Notes in X", registry_type="book series"))[0] == "not_over"
    assert decide(cand("Gone", registry_type=None))[0] == "held"


def test_a_hand_decision_holds():
    assert decide(cand("Software - Concepts and Tools", blocked="excluded by hand: real journal"))[0] == "held"


def test_journal_supplement_is_held():
    # supplements printing meeting abstracts: their Crossref records say journal-article
    assert decide(cand("Atherosclerosis Supplements", 13607, 12589, 13569))[0] == "held"
    assert decide(cand("Fuel and Energy Abstracts", 46587, 43807, 46537))[0] == "held"


def test_proceedings_registered_as_journal_articles_still_qualify():
    assert decide(cand("Procedia Computer Science", 50000, 49000, 49000))[0] == "retype"
    assert decide(cand("ECS Meeting Abstracts", 30000, 29900, 29000))[0] == "retype"


def test_journal_title_words_are_held():
    for name in ("History Workshop Journal", "ACS Symposium Series", "Bulletin of the American Physical Society",
                 "Journal of Physics: Conference Series", "Oral Oncology Supplement", "Lecture Notes in Physics"):
        assert decide(cand(name))[0] == "held", name
