import pytest

from jobs.reconcile_issn_l import classify as c


def test_repoint_when_the_table_issn_l_is_owned():
    # Journal of Materials Chemistry A: stored the print ISSN, the ISSN IC gives the online one
    assert c(2764437742, "2050-7488", ["2050-7488", "2050-7496"], ["2050-7496"], None) == ("repoint", "2050-7496")


def test_two_families_never_written():
    assert c(1, "1111-1111", ["1111-1111", "2222-2222"], ["3333-3333", "4444-4444"], None) == ("multi_family", None)


def test_missing_issn_l_adopted_only_when_vetted():
    args = (7, "1052-3812", ["1052-3812"], ["1949-4645"], None)
    assert c(*args) == ("missing", "1949-4645")
    assert c(*args, adopt_ids=frozenset({7})) == ("adopt", "1949-4645")


def test_issn_l_owned_by_another_source_is_a_merge_question():
    assert c(7, "1052-3812", ["1052-3812"], ["1949-4645"], 99, adopt_ids=frozenset({7})) == ("owned_elsewhere", "1949-4645")


# oxjob #3432: free siblings
from jobs.reconcile_issn_l import classify_sibling as cs, load_pairs


def test_sibling_written_only_when_vetted():
    # IEEE EMBC S4363608786 holds 1557-170X; the ISSN IC files 2694-0604 in the same family, owned by no source
    assert cs(4363608786, "2694-0604", 1) == "sibling_unvetted"
    assert cs(4363608786, "2694-0604", 1, frozenset({(4363608786, "2694-0604")})) == "sibling"


def test_sibling_two_sources_would_take_is_never_written():
    assert cs(7, "1111-1111", 2, frozenset({(7, "1111-1111")})) == "sibling_shared"


def test_load_pairs_skips_header_and_strips_s(tmp_path):
    f = tmp_path / "p.tsv"
    f.write_text("source_id\tissn\nS7\t2694-0604\n8\t1234-567x\n")
    assert load_pairs(str(f)) == frozenset({(7, "2694-0604"), (8, "1234-567X")})


def test_load_pairs_refuses_a_report_file(tmp_path):
    # a --report TSV also starts source_id, issn, but lists the held and unvetted ISSNs too
    f = tmp_path / "r.tsv"
    f.write_text("source_id\tissn\tclass\n7\t2694-0604\tsibling_unvetted\n")
    with pytest.raises(SystemExit):
        load_pairs(str(f))
