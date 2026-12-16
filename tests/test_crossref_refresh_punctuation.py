"""oxjob #3431: a Crossref refresh never strips the punctuation of a name we hold.

Crossref's /journals list strips titles ('Alzheimer s & Dementia'); the registry holds the printed title. The guard is
gap by gap after NFC (an NFD feed or an equal-count swap can't slip past it) and only on the Crossref refresh."""
import importlib.util
import sys
import types
from collections import Counter, namedtuple
from pathlib import Path

import pytest

import sources_lib
from sources_lib import enrich_journal, loses_punctuation

ROOT = Path(__file__).parents[1]
APOSTROPHES = ["'", "\u2019", "\u2018", "\u02bc", "`", "\u00b4"]


def test_loses_punctuation():
    assert loses_punctuation("Alzheimer s & Dementia", "Alzheimer's & Dementia")
    assert loses_punctuation("Journal of Physics Conference Series", "Journal of Physics: Conference Series")
    assert loses_punctuation("ALZHEIMER S & DEMENTIA", "Alzheimer's & Dementia")          # case too
    assert loses_punctuation("Women s Health.", "Women's Health")                          # equal count, a swap
    assert loses_punctuation("Women s Health:", "Women's Health")
    assert loses_punctuation("Annales de l E\u0301cole", "Annales de l'École")        # NFD feed
    assert loses_punctuation("Journal A-B", "Journal: A-B")                                # from Crossref: kept
    assert loses_punctuation("Health Care", "Health-Care")
    assert loses_punctuation("Women s Health", "Women\u02bcs Health")                     # U+02BC is a Unicode letter
    assert loses_punctuation("Women s Health.", "Women\u02bcs Health")
    assert loses_punctuation("ZEITSCHRIFT FUR STRASSE NEUE FOLGE", "Zeitschrift fur Straße: Neue Folge")  # casefold
    assert loses_punctuation("STRASSE A", "Straße: A")
    assert loses_punctuation("Sur le fil", "Sur le: \ufb01l")                                 # a ligature folds whole
    assert loses_punctuation("A B", "A\u00a9\ufe0f B")                                       # a mark after a symbol stays in its gap


@pytest.mark.parametrize("ours", APOSTROPHES)
def test_every_apostrophe_form(ours):
    assert loses_punctuation("Women s Health", f"Women{ours}s Health")                    # stripped
    assert loses_punctuation("Womens Health", f"Women{ours}s Health")                     # dropped
    for feed in APOSTROPHES:                                                              # one form for another
        assert not loses_punctuation(f"Women{feed}s Health", f"Women{ours}s Health")


def test_not_a_loss():
    assert not loses_punctuation("Alzheimer's & Dementia", "Alzheimer s & Dementia")       # the feed adds the mark
    assert not loses_punctuation("Alzheimer’s & Dementia", "Alzheimer's & Dementia")  # apostrophe forms are one
    assert not loses_punctuation("Annales de l'E\u0301cole", "Annales de l'École")    # NFD, same marks
    assert not loses_punctuation("New Name", "Old Name")                                   # other letters: a rename
    assert not loses_punctuation("Journal of Crohns and Colitis", "Journal of Crohn's and Colitis Supplement")
    assert not loses_punctuation("Plain Title", "Plain Title")
    assert not loses_punctuation("", "Alzheimer's")
    assert not loses_punctuation("X", None)


class _Res:
    def __init__(self, rows):
        self.rows = rows
        self.rowcount = 1

    def __iter__(self):
        return iter(self.rows)

    def fetchone(self):
        return self.rows[0] if self.rows else None


class _Row:
    def __init__(self, **kw):
        self.__dict__.update(kw)


class _Conn:
    def __init__(self, name, override=None):
        self.name, self.override, self.updates = name, override, []

    def execute(self, sql, params=None):
        q = str(sql)
        if q.startswith("SELECT issn FROM source_issn"):
            return _Res([("1552-5260",)])
        if q.startswith("SELECT display_name, publisher"):
            return _Res([_Row(display_name=self.name, publisher="Wiley", publisher_id=1, crossref_id="x",
                              override_timestamp=self.override, homepage_url="h", country_code="US")])
        if q.startswith("UPDATE sources SET"):
            self.updates.append((q, params))
            return _Res([])
        raise AssertionError(q)


def _refresh(ours, feed, **kw):
    c = _Conn(ours)
    out = enrich_journal(c, None, 1, ["1552-5260"], display_name=feed, **kw)
    return out, [p.get("display_name") for _, p in c.updates]


def test_crossref_refresh_keeps_our_punctuation():
    counts = Counter()
    assert _refresh("Alzheimer's & Dementia", "Alzheimer s & Dementia", keep_punctuation=True, counts=counts) == ("unchanged", [])
    assert _refresh("Women's Health", "Women s Health.", keep_punctuation=True, counts=counts) == ("unchanged", [])
    assert _refresh("Annales de l'École", "Annales de l E\u0301cole", keep_punctuation=True, counts=counts) == ("unchanged", [])
    assert counts["name_kept_punctuation"] == 3


def test_crossref_refresh_still_refreshes():
    # a title that adds the mark, a real rename, and the other fields of a held name all still go through
    assert _refresh("Alzheimer s & Dementia", "Alzheimer's & Dementia", keep_punctuation=True) == ("updated", ["Alzheimer's & Dementia"])
    assert _refresh("Old Name", "New Name", keep_punctuation=True) == ("updated", ["New Name"])
    c = _Conn("Alzheimer's & Dementia")
    assert enrich_journal(c, None, 1, ["1552-5260"], display_name="Alzheimer s & Dementia", crossref_id="y",
                          homepage_url="h2", keep_punctuation=True) == "unchanged"   # fill-only fields already set
    c = _Conn("Alzheimer's & Dementia")
    c.execute = (lambda orig: lambda q, p=None: _Res([_Row(display_name=c.name, publisher=None, publisher_id=None,
                 crossref_id=None, override_timestamp=None, homepage_url=None, country_code=None)])
                 if str(q).startswith("SELECT display_name, publisher") else orig(q, p))(c.execute)
    assert enrich_journal(c, None, 1, ["1552-5260"], display_name="Alzheimer s & Dementia", publisher="Wiley",
                          keep_punctuation=True) == "updated"
    assert [p.get("display_name") for _, p in c.updates] == [None] and c.updates[0][1]["publisher"] == "Wiley"


def test_other_feeds_and_overrides_unchanged():
    # the guard is the Crossref refresh's: another feed's name refreshes as before (guts parity)
    assert _refresh("Alzheimer's & Dementia", "Alzheimer s & Dementia") == ("updated", ["Alzheimer s & Dementia"])
    c = _Conn("Alzheimer's & Dementia", override="2026-12-01")
    assert enrich_journal(c, None, 1, ["1552-5260"], display_name="Something Else", keep_punctuation=True) == "unchanged"


def test_refresh_that_attaches_an_issn_keeps_the_name(monkeypatch):
    # production's path: classify lets a row through only when it brings an ISSN the source lacks
    inserted, registered = [], []
    monkeypatch.setattr(sources_lib, "resolve_issn_l", lambda conn, issns, member_only=False: "1552-5260")
    monkeypatch.setattr(sources_lib, "insert_issns", lambda conn, sid, issns, issn_l: inserted.append(list(issns)))
    ctx = types.SimpleNamespace(register=lambda sid, issns: registered.append((sid, list(issns))))
    c = _Conn("Alzheimer's & Dementia")
    c.execute = (lambda orig: lambda q, p=None: _Res([_Row(display_name=c.name, publisher=None, publisher_id=None,
                 crossref_id="x", override_timestamp=None, homepage_url="h", country_code="US")])
                 if str(q).startswith("SELECT display_name, publisher") else orig(q, p))(c.execute)
    counts = Counter()
    out = enrich_journal(c, ctx, 1, ["1552-5260", "1552-5279"], display_name="Alzheimer s & Dementia",
                         publisher="Wiley", keep_punctuation=True, counts=counts)
    assert out == "updated" and counts["name_kept_punctuation"] == 1
    assert inserted == [["1552-5279"]] and registered == [(1, ["1552-5279"])]
    assert [p for _, p in c.updates] == [{"publisher": "Wiley", "id": 1}]


def _load_job():
    fake_db = types.ModuleType("db")
    fake_db.engine = None
    saved = sys.modules.get("db")
    sys.modules["db"] = fake_db
    try:
        spec = importlib.util.spec_from_file_location("sync_crossref_journals_t", ROOT / "jobs" / "sync_crossref_journals.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        if saved is None:
            sys.modules.pop("db", None)
        else:
            sys.modules["db"] = saved
    return mod


def test_the_crossref_job_passes_the_guard(monkeypatch, capsys):
    # the job itself: a staged row with a new ISSN and a stripped title keeps our name, attaches the ISSN
    mod = _load_job()
    Staged = namedtuple("Staged", "issns title publisher")
    staged = [Staged(["1552-5260", "1552-5279"], "Alzheimer s & Dementia", "Wiley")]
    write_conn = _Conn("Alzheimer's & Dementia")

    class _Trans:
        def commit(self):
            pass

        def rollback(self):
            pass

    class _ReadConn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql, params=None):
            return types.SimpleNamespace(fetchall=lambda: staged)

    conns = iter([_ReadConn(), write_conn])
    write_conn.begin = lambda: _Trans()
    write_conn.close = lambda: None
    mod.engine = types.SimpleNamespace(connect=lambda: next(conns))
    ctx = types.SimpleNamespace(issn_to_sid={"1552-5260": 1}, classify=lambda issns: "updated",
                                register=lambda sid, issns: None)
    monkeypatch.setattr(mod, "MatchContext", lambda conn: ctx)
    monkeypatch.setattr(mod, "match_source", lambda conn, ctx, issns, title, feed: ("issn", 1))
    monkeypatch.setattr(mod, "apply_scielo_flag", lambda: None)
    monkeypatch.setattr(mod, "check_moved_journals", lambda: None)
    monkeypatch.setattr(sources_lib, "resolve_issn_l", lambda conn, issns, member_only=False: "1552-5260")
    monkeypatch.setattr(sources_lib, "insert_issns", lambda conn, sid, issns, issn_l: None)
    counts = mod.run()
    assert dict(counts) == {"updated": 1}                                  # the outcome summary still partitions rows
    assert all("display_name" not in p for _, p in write_conn.updates)
    assert "names kept with their punctuation (Crossref's title lacks a mark ours prints): 1" in capsys.readouterr().out
