"""jobs/watch_datasets (oxjob #3308): fake Dataverse + Zenodo answers, roles,
layout holds, bounds, idempotence, notify; offline (no network, no database)."""
import hashlib
import json
import os
from unittest.mock import MagicMock

import pytest

os.environ.setdefault("DATABASE_URL", "postgresql://invalid.invalid/openalex")

from jobs import watch_datasets as w  # noqa: E402

DATA_V1 = "record_id,issn,price\n1,1234-5679,100\n2,2049-3630,200\n"
DATA_V2 = "record_id,issn,price\n1,1234-5679,150\n2,2049-3630,200\n"
DATA_V2_NEW_LAYOUT = "record_id,issn,price_usd,price_note\n1,1234-5679,150,x\n"


def md5(text):
    return hashlib.md5(text.encode()).hexdigest()


def dataverse_body(versions):
    """A Dataverse /versions answer: [(major, minor, state, [(id, stored, original, text, desc)])]."""
    return {"status": "OK", "data": [{
        "versionNumber": major, "versionMinorNumber": minor, "versionState": state,
        "releaseTime": f"2026-0{major}-01T00:00:00Z",
        "files": [{"label": stored, "description": desc, "dataFile": {
            "id": fid, "filename": stored, "originalFileName": original,
            "filesize": len(body), "md5": md5(body)}} for fid, stored, original, body, desc in files],
    } for major, minor, state, files in versions]}


def zenodo_record(rec_id, concept, key="list.csv", body=DATA_V1, version="2026aug"):
    return {"id": rec_id, "conceptrecid": str(concept), "created": "2026-11-04T09:08:52+00:00",
            "metadata": {"version": version, "publication_date": "2026-11-04", "title": "A list"},
            "files": [{"id": "f1", "key": key, "size": len(body), "checksum": "md5:" + md5(body),
                       "links": {"self": f"https://zenodo.test/api/records/{rec_id}/files/{key}/content"}}]}


class FakeResponse:
    def __init__(self, body):
        self.body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self.body

    def iter_content(self, n):
        yield self.body.encode() if isinstance(self.body, str) else self.body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def fake_get(routes):
    """requests.get stand-in: the first route whose key is in the URL answers."""
    calls = []

    def get(url, params=None, headers=None, timeout=None, stream=False):
        calls.append(url)
        for fragment, body in routes.items():
            if fragment in url:
                return FakeResponse(body)
        raise AssertionError(f"unexpected URL {url}")
    get.calls = calls
    return get


SPEC = {
    "key": "demo", "title": "Demo dataset", "host": "dataverse", "server": "https://dv.test",
    "persistent_id": "doi:10.7910/DVN/DEMO", "loader": "fake", "auto_apply": True,
    "files": {"data": {"match": r"demo_data(-\d+)?\.(csv|tab)$", "columns": ["record_id", "issn", "price"]}},
    "bounds": {"max_share_changed": 0.6, "min_rows": 2},
    "baseline": {"version": "1.0"},
}


class FakeLoader:
    calls = []
    measures = {"share_changed": 0.5, "rows": 2}

    def plan(self, ctx):
        FakeLoader.calls.append(("plan", ctx.version.version, ctx.previous and ctx.previous.version))
        return {"note": "dry run"}, dict(self.measures), {"p": 1}

    def apply(self, ctx, plan):
        FakeLoader.calls.append(("apply", ctx.version.version))
        return {"changes": [1]}


@pytest.fixture(autouse=True)
def fake_loader(monkeypatch):
    FakeLoader.calls = []
    FakeLoader.measures = {"share_changed": 0.5, "rows": 2}
    monkeypatch.setitem(w.LOADERS, "fake", FakeLoader)


def two_versions(new_body=DATA_V2, new_name="demo_data-4.tab", state="RELEASED"):
    return fake_get({
        "/versions": dataverse_body([
            (1, 0, "RELEASED", [(11, "demo_data-2.tab", "demo_data-2.csv", DATA_V1, "Annual data")]),
            (2, 0, state, [(21, new_name, new_name, new_body, "Data"),
                           (22, "readme-1.txt", None, "hello", "")]),
        ]),
        "datafile/11": DATA_V1, "datafile/21": new_body,
    })


# ---- hosts ---------------------------------------------------------------
def test_dataverse_versions_newest_first_and_original_names():
    versions = w.dataverse_versions(SPEC, two_versions())
    assert [v.version for v in versions] == ["2.0", "1.0"]
    assert versions[0].released.startswith("2026-02-01")
    old = versions[1].files[0]
    assert old.name == "demo_data-2.csv"                      # the name as uploaded, not Dataverse's .tab
    assert old.url == "https://dv.test/api/access/datafile/11?format=original"
    assert old.checksum == "md5:" + md5(DATA_V1)


def test_dataverse_draft_versions_are_ignored():
    versions = w.dataverse_versions(SPEC, two_versions(state="DRAFT"))
    assert [v.version for v in versions] == ["1.0"]


def test_zenodo_latest_version_of_a_concept():
    spec = {"key": "z", "host": "zenodo", "server": "https://zenodo.test",
            "persistent_id": "10.5281/zenodo.10949670"}
    get = fake_get({"/records/10949670/versions/latest": zenodo_record(23890190, 10949670)})
    (latest,) = w.zenodo_versions(spec, get)
    assert latest.version == "23890190" and latest.label == "2026aug"
    assert latest.files[0].name == "list.csv"
    assert latest.files[0].checksum == "md5:" + md5(DATA_V1)
    assert get.calls == ["https://zenodo.test/api/records/10949670/versions/latest"]


def test_zenodo_record_of_another_concept_is_refused():
    spec = {"key": "z", "host": "zenodo", "server": "https://zenodo.test", "persistent_id": "10949670"}
    get = fake_get({"/versions/latest": zenodo_record(5, 999)})
    with pytest.raises(RuntimeError, match="not a version of concept"):
        w.zenodo_versions(spec, get)


def test_version_order_is_numeric():
    assert w._version_key("10.0") > w._version_key("9.2")
    assert w._version_key("23890190") > w._version_key("17200868")


# ---- roles, layout, download ----------------------------------------------
def test_roles_follow_the_pattern_when_the_name_changes(tmp_path):
    versions = w.dataverse_versions(SPEC, two_versions())
    assert w.assign_roles(SPEC, versions[0])["data"].name == "demo_data-4.tab"
    assert w.assign_roles(SPEC, versions[1])["data"].name == "demo_data-2.csv"


def test_missing_or_ambiguous_role_holds():
    version = w.Version("3.0", "2026-03-01", [w.HostFile("other.csv", "u", "md5:")])
    with pytest.raises(w.Hold, match="no file for the 'data' role"):
        w.assign_roles(SPEC, version)
    version.files = [w.HostFile("demo_data.csv", "u", "md5:"), w.HostFile("demo_data-2.csv", "u", "md5:")]
    with pytest.raises(w.Hold, match="2 files match"):
        w.assign_roles(SPEC, version)


def test_optional_role_may_be_absent():
    spec = {**SPEC, "files": {**SPEC["files"], "log": {"match": "correction_log", "required": False}}}
    version = w.Version("3.0", "", [w.HostFile("demo_data.csv", "u", "md5:")])
    assert set(w.assign_roles(spec, version)) == {"data"}


def test_download_verifies_the_checksum(tmp_path):
    good = w.HostFile("demo_data.csv", "https://dv.test/datafile/21", "md5:" + md5(DATA_V2), file_id="21")
    path = w.download(good, tmp_path, fake_get({"datafile/21": DATA_V2}))
    assert path.read_text() == DATA_V2
    bad = w.HostFile("demo_data.csv", "https://dv.test/datafile/21", "md5:" + md5("other"), file_id="21")
    with pytest.raises(RuntimeError, match="checksum mismatch"):
        w.download(bad, tmp_path, fake_get({"datafile/21": DATA_V2}))


def test_year_in_column_names_is_not_a_layout_change(tmp_path):
    spec = {"files": {"data": {"match": "x", "year_in_column_names": True,
                               "columns": ["issn", "record_count_2025"]}}}
    path = tmp_path / "beacon.csv"
    path.write_text("issn,record_count_2026\n1234-5679,4\n")
    w.check_layout(spec, {"data": path})
    path.write_text("issn,records\n1234-5679,4\n")
    with pytest.raises(w.Hold, match="layout changed"):
        w.check_layout(spec, {"data": path})


# ---- process: apply, hold, idempotence -------------------------------------
def test_new_version_inside_bounds_is_applied(tmp_path):
    result = w.process(SPEC, {}, get=two_versions(), workdir=tmp_path)
    assert result["outcome"] == "applied" and result["version"] == "2.0"
    assert result["previous_version"] == "1.0" and result["notify"]
    assert FakeLoader.calls == [("plan", "2.0", "1.0"), ("apply", "2.0")]
    assert w.files_record(result["assigned"])[0]["checksum"] == "md5:" + md5(DATA_V2)


def test_layout_change_is_held_and_the_loader_never_runs(tmp_path):
    result = w.process(SPEC, {}, get=two_versions(new_body=DATA_V2_NEW_LAYOUT), workdir=tmp_path)
    assert result["outcome"] == "held"
    assert "layout changed" in result["reason"]
    assert "price_usd" in result["reason"] and "missing columns ['price']" in result["reason"]
    assert FakeLoader.calls == []


def test_layout_change_cannot_be_approved_through(tmp_path):
    result = w.process(SPEC, {}, approve="demo@2.0", get=two_versions(new_body=DATA_V2_NEW_LAYOUT),
                       workdir=tmp_path)
    assert result["outcome"] == "held" and FakeLoader.calls == []


def test_change_outside_bounds_is_held_until_approved(tmp_path):
    FakeLoader.measures = {"share_changed": 0.9, "rows": 2}
    held = w.process(SPEC, {}, get=two_versions(), workdir=tmp_path)
    assert held["outcome"] == "held" and "share_changed = 0.9" in held["reason"]
    assert ("apply", "2.0") not in FakeLoader.calls
    wrong = w.process(SPEC, {}, approve="demo@3.0", get=two_versions(), workdir=tmp_path)
    assert wrong["outcome"] == "held"
    ok = w.process(SPEC, {}, approve="demo@2.0", get=two_versions(), workdir=tmp_path)
    assert ok["outcome"] == "applied"
    assert "share_changed" in ok["summary"]["approved_over"]


def test_min_bound_and_unmeasured_bound_hold(tmp_path):
    FakeLoader.measures = {"share_changed": 0.1, "rows": 1}
    assert "rows = 1 (under" in w.process(SPEC, {}, get=two_versions(), workdir=tmp_path)["reason"]
    FakeLoader.measures = {"rows": 5}
    assert "was not measured" in w.process(SPEC, {}, get=two_versions(), workdir=tmp_path)["reason"]


def test_loaded_version_is_skipped_and_held_version_is_not_announced_twice(tmp_path):
    done = w.process(SPEC, {"loaded_version": "2.0"}, get=two_versions(), workdir=tmp_path)
    assert done["outcome"] == "up_to_date" and FakeLoader.calls == []
    FakeLoader.measures = {"share_changed": 0.9, "rows": 2}
    again = w.process(SPEC, {"seen_version": "2.0", "seen_outcome": "held"}, get=two_versions(),
                      workdir=tmp_path)
    assert again["outcome"] == "held" and again["notify"] is False


def test_dry_run_plans_but_never_applies(tmp_path):
    result = w.process(SPEC, {}, dry_run=True, get=two_versions(), workdir=tmp_path)
    assert result["outcome"] == "dry_run"
    assert FakeLoader.calls == [("plan", "2.0", "1.0")]


def test_watch_only_dataset_is_always_held(tmp_path):
    spec = {"key": "core", "title": "Core", "host": "zenodo", "server": "https://zenodo.test",
            "persistent_id": "10.5281/zenodo.10949670", "loader": None,
            "note": "needs a Guardrails pre-clear", "baseline": {"version": "17200868"}}
    get = fake_get({"/versions/latest": zenodo_record(23890190, 10949670),
                    "/records/17200868": zenodo_record(17200868, 10949670)})
    result = w.process(spec, {}, approve="core@23890190", get=get, workdir=tmp_path)
    assert result["outcome"] == "held"
    assert result["reason"] == "no automatic loader: needs a Guardrails pre-clear"
    assert not any("/files/" in url for url in get.calls)      # nothing downloaded


def test_pinned_version_needs_an_approval(tmp_path):
    with pytest.raises(RuntimeError, match="--approve demo@1.0"):
        w.process(SPEC, {"loaded_version": "2.0"}, pin="1.0", get=two_versions(), workdir=tmp_path)
    back = w.process(SPEC, {"loaded_version": "2.0"}, pin="1.0", approve="demo@1.0",
                     get=two_versions(), workdir=tmp_path)
    assert back["outcome"] == "applied" and FakeLoader.calls[0] == ("plan", "1.0", "2.0")


# ---- run: receipts, exit code, notify --------------------------------------
def run_with_fakes(monkeypatch, state, get, **kw):
    recorded, lines = [], []
    monkeypatch.setattr(w, "_engine", lambda: MagicMock())
    monkeypatch.setattr(w, "read_state", lambda conn, key: state)
    monkeypatch.setattr(w, "record_run", lambda conn, spec, version, prev, outcome, reason, summary,
                        receipt, assigned: recorded.append((spec["key"], version.version, outcome)) or 7)
    monkeypatch.setattr(w, "notify", lambda ls: lines.extend(ls) or "slack")
    code = w.run([SPEC], get=get, **kw)
    return code, recorded, lines


def test_run_applied_records_a_receipt_and_exits_0(monkeypatch, capsys):
    code, recorded, lines = run_with_fakes(monkeypatch, {}, two_versions())
    assert code == 0 and recorded == [("demo", "2.0", "applied")]
    assert len(lines) == 1 and "#3308" in lines[0] and "version 2.0" in lines[0] and "APPLIED" in lines[0]
    receipt = [l for l in capsys.readouterr().out.splitlines() if l.startswith("RECEIPT ")]
    assert json.loads(receipt[0][8:])["revert"] == "python -m jobs.watch_datasets revert --run 7"


def test_run_newly_held_exits_1_then_0_on_the_next_run(monkeypatch):
    get = two_versions(new_body=DATA_V2_NEW_LAYOUT)
    code, recorded, lines = run_with_fakes(monkeypatch, {}, get)
    assert code == 1 and recorded == [("demo", "2.0", "held")]
    assert "HELD" in lines[0] and "--approve demo@2.0" in lines[0]
    code, recorded, lines = run_with_fakes(monkeypatch, {"seen_version": "2.0", "seen_outcome": "held"}, get)
    assert code == 0 and recorded == [] and lines == []


def test_run_dry_run_writes_and_notifies_nothing(monkeypatch):
    code, recorded, lines = run_with_fakes(monkeypatch, {}, two_versions(), dry_run=True)
    assert code == 0 and recorded == [] and lines == []


def test_run_failure_on_one_dataset_exits_1(monkeypatch):
    def broken(url, **kw):
        raise ConnectionError("host down")
    code, recorded, lines = run_with_fakes(monkeypatch, {}, broken)
    assert code == 1 and recorded == []


def test_notify_uses_slack_on_the_mac_and_sentry_on_heroku(tmp_path, monkeypatch):
    script = tmp_path / "slack_post.py"
    script.write_text("")
    posted = []
    assert w.notify(["one line (#3308)"], slack_post=script,
                    run=lambda cmd, **kw: posted.append(cmd)) == "slack"
    assert posted[0][1:] == [str(script), "one line (#3308)"]
    monkeypatch.setenv("SENTRY_DSN", "https://key@sentry.invalid/1")
    import sentry_sdk
    sent = []
    monkeypatch.setattr(sentry_sdk, "capture_message", sent.append)
    assert w.notify(["held"], slack_post=tmp_path / "absent.py") == "sentry"
    assert sent == ["held"]
    assert w.notify([], slack_post=script) == "log"


# ---- the registry file -----------------------------------------------------
def test_registry_file_is_well_formed():
    specs = w.load_registry()
    by_key = {s["key"]: s for s in specs}
    assert {"scholcommlab-apc", "pkp-beacon", "cwts-core", "vabb-shw"} <= set(by_key)
    for s in specs:
        assert s["host"] in ("dataverse", "zenodo") and s["persistent_id"] and s["baseline"]["version"]
        assert s["loader"] is not None or s.get("note")           # watch-only says how it is loaded
    apc = by_key["scholcommlab-apc"]
    names = ["scholcommlab_apc_dataset_2019_2025-4.tab", "scholcommlab_apc_dataset_2019_2025-2.csv",
             "scholcommlab_apc_dataset_2019_2025_conversion_rates-3.csv",
             "scholcommlab_apc_dataset_2019_2025_correction_log.csv",
             "scholcommlab_apc_dataset_2019_2025_data_dictionary-1.pdf", "scholcommlab_apc_dataset_readme-1.txt"]
    for version_names in (names[0:1] + names[2:], names[1:3] + names[4:]):
        roles = w.assign_roles(apc, w.Version("x", "", [w.HostFile(n, "u", "md5:") for n in version_names]))
        assert roles["data"].name in names[:2] and "conversion_rates" in roles["conversion_rates"].name


# ---- loaders ---------------------------------------------------------------
def test_apc_file_diff_matches_the_correction_log(tmp_path):
    base, new, log = tmp_path / "base.csv", tmp_path / "new.tab", tmp_path / "log.csv"
    base.write_text("record_id,apc_usd,apc_eur,apc_source\n1,100,90,a\n2,200,180,b\n3,300,270,c\n")
    new.write_text("record_id\tapc_usd\tapc_eur\tsource_id\n1\t150\t90\ta\n2\t200\t185\tb\n")
    log.write_text("record_id,column,old_value,new_value,reason\n1,apc_usd,100,150,fixed\n"
                   "3,(record),,,removed\n9,source_url,,,new column\n")
    diff = w.ApcLoader.file_diff(base, new, log)
    assert diff["rows_removed"] == 1 and diff["rows_removed_in_log"] == 1
    assert diff["rows_changed"] == 2 and diff["cells_changed"] == 2
    assert diff["cells_changed_in_log"] == 1 and diff["cells_changed_not_in_log"] == 1
    assert diff["unlogged_change_share"] == 0.5 and diff["unlogged_by_column"] == {"apc_eur": 1}
    assert diff["row_count_change_share"] == round(1 / 3, 4)


def test_beacon_convert_keeps_journals_with_a_valid_issn(tmp_path):
    beacon, out = tmp_path / "beacon.csv", tmp_path / "out.csv"
    beacon.write_text("context_name,issn,oai_url\n"
                      "Zeta  Journal,\"2049-3630\n1234-5679\",u\n"
                      "No ISSN,,u\nBad Check Digit,1234-5678,u\nAlpha,0317-8471,u\n")
    assert w.BeaconLoader.convert(beacon, out) == 2
    assert out.read_text().splitlines() == [
        "name,issns,active,withdrawn_date,withdrawal_reason",
        "Alpha,0317-8471,true,,", "Zeta Journal,1234-5679;2049-3630,true,,"]
