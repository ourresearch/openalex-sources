"""oxjob #3764: a Crossref refresh never changes the case of a name we hold in mixed case.

Crossref's /journals list prints many titles in capitals or catalogue case; the registry holds the publisher's. Neither
direction refreshes, so a feed can't put in a capital that a later feed is then barred from taking out. An ALL-CAPS name
of ours still takes the feed's case, and a rename (other letters) still refreshes. Only the Crossref refresh passes keep_case."""
from collections import Counter

import pytest

from sources_lib import enrich_journal, recases
from tests.test_crossref_refresh_punctuation import _Conn, _refresh

PAIRS = [("Plant Physiology", "PLANT PHYSIOLOGY"), ("Plant Physiology", "PLANT Physiology"), ("Plant Physiology", "Plant physiology"),
         ("eLife", "ELife"), ("eLife", "Elife"), ("Lecture Notes in Computer Science", "Lecture Notes In Computer Science"),
         ("Archiv für katholisches Kirchenrecht", "Archiv für Katholisches Kirchenrecht"),
         ("Research: The Next Generation", "Research: the Next Generation"), ("Straße und Verkehr", "STRASSE UND VERKEHR"),
         ("Annales de l'École", "ANNALES DE L'E\u0301COLE"), ("Plant Physiology", "PLANT PHYSIOLOGY.")]


@pytest.mark.parametrize("ours,feed", PAIRS)
def test_mixed_case_name_is_kept(ours, feed):
    counts = Counter()
    assert recases(feed, ours)
    assert _refresh(ours, feed, keep_punctuation=True, keep_case=True, counts=counts) == ("unchanged", [])
    assert counts == Counter({"name_kept_case": 1})


def test_not_a_recase():
    assert not recases("Plant Physiology", "PLANT PHYSIOLOGY")            # ours ALL CAPS: the feed may case it
    assert not recases("Plant Physiology", "plant physiology")            # ours all lowercase: too
    assert not recases("New Name", "Old Name")                            # other letters: a rename
    assert not recases("Plant Physiology", "Plant Physiology")
    assert not recases("Alzheimer's & Dementia", "Alzheimer s & Dementia")  # only a mark added
    assert not recases("Women\u02bcs Health", "Women's Health")           # an apostrophe form is a mark, not a letter
    assert not recases("Annales de l'E\u0301cole", "Annales de l'École")  # NFD, same case
    assert not recases("", "Plant Physiology") and not recases("X", None)
    assert not recases("Annales de l'École", "Annales de l'Ecole")        # an accent we lack is another letter: refreshes


def test_no_ratchet_over_two_refreshes():
    for first, second in (("PLANT Physiology", "Plant Physiology"), ("ELife", "eLife")):
        name = second
        for feed in (first, second):
            _, new = _refresh(name, feed, keep_punctuation=True, keep_case=True)
            name = new[0] if new else name
        assert name == second


def test_what_still_refreshes():
    kw = dict(keep_punctuation=True, keep_case=True)
    assert _refresh("PLANT PHYSIOLOGY", "Plant Physiology", **kw) == ("updated", ["Plant Physiology"])
    assert _refresh("Old Name", "NEW NAME", **kw) == ("updated", ["NEW NAME"])
    assert _refresh("Alzheimer s & Dementia", "Alzheimer's & Dementia", **kw) == ("updated", ["Alzheimer's & Dementia"])


def test_punctuation_guard_first_other_feeds_and_positional_counts():
    counts = Counter()
    assert _refresh("Alzheimer's & Dementia", "ALZHEIMER S & DEMENTIA", keep_punctuation=True, keep_case=True,
                    counts=counts) == ("unchanged", [])
    assert counts == Counter({"name_kept_punctuation": 1})                # one count per kept name
    assert _refresh("Plant Physiology", "PLANT PHYSIOLOGY") == ("updated", ["PLANT PHYSIOLOGY"])   # other feeds as before
    with pytest.raises(TypeError):                                        # keep_case can't be taken for a positional counts
        enrich_journal(_Conn("X"), None, 1, ["1552-5260"], "x", None, None, None, None, None, True, Counter(), True)
