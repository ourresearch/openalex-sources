"""Watch outside datasets for new versions and load them (oxjob #3308).

Kyle, 11 Dec 2026: "i wonder if we should instead set the ingest to watch for new
versions posted online and automatically draw those?" ... "go ahead and make that
tool and implement and yes to broader coverage of other lists that are on zenodo".

Some of what the registry loads is a dataset its maintainers publish on Harvard
Dataverse or Zenodo (ScholCommLab's APC prices, PKP's Beacon, CWTS's core
sources). Those used to be loaded by hand when someone noticed an email. This
job asks the host's version API each week and, when a watched dataset has a
version newer than the one loaded:

  1. downloads the files it needs (checksum-verified), found by ROLE (a pattern
     on the file name), not by exact name: names change between versions;
  2. checks the layout: each file's columns must equal the columns the loader
     was written for;
  3. runs the loader as a dry run and summarises what would change;
  4. applies only when the layout is unchanged and the change is inside the
     dataset's bounds (data/watched_datasets.json); otherwise HOLDS and records
     why. A held version is applied by a person, after reading the summary:
       python -m jobs.watch_datasets run --approve <key>@<version>
  5. records the run (dataset_watch_run: summary + receipt) and prints a
     RECEIPT line. Re-running changes nothing: a loaded version is skipped, a
     held version is reported once and then waits.

Where things live
  data/watched_datasets.json   the registry: host, persistent id, loader and its
                               arguments, file roles + expected columns, bounds,
                               and `baseline` = the version loaded before this
                               job existed. Reviewed like code.
  dataset_watch                (mig. 056) per dataset: version loaded, its
                               release time and file checksums; version last
                               seen and what happened to it.
  dataset_watch_run            (mig. 056) one row per load attempt: outcome,
                               reason, summary, receipt (the revert input).

A dataset with "loader": null is WATCH-ONLY: a new version is always held, with
the registry's note saying how it is loaded (e.g. CWTS core sources: a 4.9 GB
zip, a Guardrails pre-clear and a registry handoff script).

Telling people. One line per new version, applied or held:
  on Kyle's Mac (~/always-on/cos/slack_post.py exists)  -> Slack #bot;
  on Heroku -> a Sentry message, and the run exits 1 when a version was newly
  held or a dataset failed, so Advanced Scheduler sends its failure email to the
  app's collaborators (the repo's convention; README "Scheduling"). An applied
  version exits 0: the Sentry message and the run row are the record.

  python -m jobs.watch_datasets check [--dataset KEY] [--no-db]   # versions only, writes nothing
  python -m jobs.watch_datasets run [--dataset KEY] [--dry-run]   # weekly (Advanced Scheduler)
  python -m jobs.watch_datasets run --dataset KEY --approve KEY@VERSION
  python -m jobs.watch_datasets run --dataset KEY --version VERSION --approve KEY@VERSION   # pin (also: go back)
  python -m jobs.watch_datasets revert --run ID [--dry-run]
"""
import argparse
import csv
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import requests

REGISTRY = Path(__file__).resolve().parent.parent / "data" / "watched_datasets.json"
UA = "openalex-sources/watch_datasets (support@openalex.org)"
SLACK_POST = Path.home() / "always-on" / "cos" / "slack_post.py"
OXJOB = "#3308"
MAX_DOWNLOAD_BYTES = 500 * 1024 * 1024   # a role file larger than this is held, not fetched

csv.field_size_limit(10 ** 9)


# --------------------------------------------------------------------------
# Hosts: one normalised shape for a dataset version
# --------------------------------------------------------------------------
@dataclass
class HostFile:
    name: str
    url: str
    checksum: str            # "md5:<hex>"
    size: int = 0
    description: str = ""
    file_id: str = ""


@dataclass
class Version:
    version: str             # Dataverse "2.0"; Zenodo: the version's record id
    released: str            # ISO time
    files: list = field(default_factory=list)
    label: str = ""          # the maintainers' own label, when they give one


def _version_key(v):
    """Sortable: '2.0' -> (2, 0); a Zenodo record id -> (id,)."""
    return tuple(int(x) for x in re.findall(r"\d+", str(v))) or (0,)


def _get_json(url, params=None, get=None):
    r = (get or requests.get)(url, params=params, headers={"User-Agent": UA}, timeout=120)
    r.raise_for_status()
    return r.json()


def dataverse_versions(spec, get=None):
    """Every RELEASED version, newest first (the API's order is not relied on)."""
    server = spec.get("server", "https://dataverse.harvard.edu").rstrip("/")
    body = _get_json(f"{server}/api/datasets/:persistentId/versions",
                     {"persistentId": spec["persistent_id"]}, get)
    if body.get("status") != "OK":
        raise RuntimeError(f"Dataverse answered {body.get('status')!r} for {spec['persistent_id']}")
    out = []
    for v in body["data"]:
        if v.get("versionState") != "RELEASED":
            continue
        files = []
        for f in v.get("files", []):
            df = f["dataFile"]
            files.append(HostFile(
                # the name as uploaded: Dataverse renames tabular uploads to .tab
                name=df.get("originalFileName") or df.get("filename") or f.get("label") or "",
                # format=original: the file as uploaded (its md5 is the one the API gives)
                url=f"{server}/api/access/datafile/{df['id']}?format=original",
                checksum="md5:" + (df.get("md5") or ""),
                size=int(df.get("originalFileSize") or df.get("filesize") or 0),
                description=f.get("description") or df.get("description") or "",
                file_id=str(df["id"]),
            ))
        out.append(Version(
            version=f"{v['versionNumber']}.{v.get('versionMinorNumber', 0)}",
            released=v.get("releaseTime") or "",
            files=files,
        ))
    return sorted(out, key=lambda x: _version_key(x.version), reverse=True)


def _zenodo_version(rec):
    meta = rec.get("metadata") or {}
    return Version(
        version=str(rec["id"]),
        released=rec.get("created") or meta.get("publication_date") or "",
        label=str(meta.get("version") or meta.get("publication_date") or ""),
        files=[HostFile(
            name=f["key"],
            url=(f.get("links") or {}).get("self")
            or f"https://zenodo.org/api/records/{rec['id']}/files/{f['key']}/content",
            checksum=f.get("checksum") or "",
            size=int(f.get("size") or 0),
            file_id=str(f.get("id") or ""),
        ) for f in rec.get("files") or []],
    )


def zenodo_versions(spec, get=None, pinned=None):
    """The latest version of a concept record (and a pinned one when asked)."""
    server = spec.get("server", "https://zenodo.org").rstrip("/")
    concept = re.sub(r"^.*zenodo\.", "", str(spec["persistent_id"]))
    latest = _get_json(f"{server}/api/records/{concept}/versions/latest", get=get)
    if "id" not in latest:
        raise RuntimeError(f"Zenodo gave no record for concept {concept}")
    if str(latest.get("conceptrecid") or concept) != concept:
        raise RuntimeError(f"Zenodo record {latest['id']} is not a version of concept {concept}")
    out = [_zenodo_version(latest)]
    if pinned and str(pinned) != out[0].version:
        rec = _get_json(f"{server}/api/records/{pinned}", get=get)
        if str(rec.get("conceptrecid")) != concept:
            raise RuntimeError(f"Zenodo record {pinned} is not a version of concept {concept}")
        out.append(_zenodo_version(rec))
    return out


def host_versions(spec, get=None, pinned=None):
    if spec["host"] == "dataverse":
        return dataverse_versions(spec, get)
    if spec["host"] == "zenodo":
        return zenodo_versions(spec, get, pinned)
    raise RuntimeError(f"unknown host {spec['host']!r} for {spec['key']}")


# --------------------------------------------------------------------------
# Roles, layout, download
# --------------------------------------------------------------------------
class Hold(Exception):
    """A new version that must not be applied automatically; str(e) is the reason."""


def assign_roles(spec, version):
    """{role: HostFile}. Raises Hold when a required role has no file or two."""
    out = {}
    for role, rule in (spec.get("files") or {}).items():
        pattern = re.compile(rule["match"], re.IGNORECASE)
        hits = [f for f in version.files if pattern.search(f.name)]
        if len(hits) > 1:
            raise Hold(f"layout: {len(hits)} files match the '{role}' role "
                       f"({', '.join(f.name for f in hits)})")
        if not hits:
            if rule.get("required", True):
                raise Hold(f"layout: no file for the '{role}' role "
                           f"(files: {', '.join(f.name for f in version.files) or 'none'})")
            continue
        out[role] = hits[0]
    return out


def read_header(path):
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as f:
        first = f.readline()
    delimiter = "\t" if "\t" in first else ","
    return next(csv.reader([first], delimiter=delimiter)), delimiter


def _normalise_columns(columns, rule):
    if rule.get("year_in_column_names"):   # e.g. the Beacon's record_count_2025
        columns = [re.sub(r"(19|20)\d{2}", "YYYY", c) for c in columns]
    return [c.strip() for c in columns]


def check_layout(spec, paths):
    """Raises Hold when a role file's columns differ from the registry's."""
    problems = []
    for role, path in paths.items():
        rule = spec["files"][role]
        if "columns" not in rule:
            continue
        got = _normalise_columns(read_header(path)[0], rule)
        want = _normalise_columns(rule["columns"], rule)
        added = [c for c in got if c not in want]
        missing = [c for c in want if c not in got]
        if added or missing:
            problems.append(f"{role}: " + "; ".join(
                p for p in (f"new columns {added}" if added else "",
                            f"missing columns {missing}" if missing else "") if p))
    if problems:
        raise Hold("layout changed: " + " | ".join(problems))


def download(host_file, dest_dir, get=None):
    """Stream to dest_dir, verify the host's md5. -> Path."""
    if host_file.size and host_file.size > MAX_DOWNLOAD_BYTES:
        raise Hold(f"{host_file.name} is {host_file.size:,} bytes, over the download cap")
    dest = Path(dest_dir) / (host_file.file_id or "file")
    dest = dest.with_name(dest.name + "-" + re.sub(r"[^A-Za-z0-9._-]", "_", host_file.name)[-80:])
    md5 = hashlib.md5()
    with (get or requests.get)(host_file.url, headers={"User-Agent": UA}, stream=True, timeout=600) as r:
        r.raise_for_status()
        with open(dest, "wb") as f:
            for chunk in r.iter_content(1 << 20):
                md5.update(chunk)
                f.write(chunk)
    algo, _, want = host_file.checksum.partition(":")
    if algo == "md5" and want and md5.hexdigest() != want:
        raise RuntimeError(f"checksum mismatch on {host_file.name}: "
                           f"got {md5.hexdigest()}, host says {want}")
    return dest


def fetch_roles(spec, version, dest_dir, get=None, roles=None):
    assigned = assign_roles(spec, version)
    return {role: download(f, dest_dir, get) for role, f in assigned.items()
            if roles is None or role in roles}, assigned


def files_record(assigned):
    return [{"role": role, "name": f.name, "checksum": f.checksum, "size": f.size,
             "file_id": f.file_id} for role, f in sorted(assigned.items())]


def check_bounds(spec, measures):
    """Raises Hold listing every bound the summary breaks. Bounds are maxima
    unless the name starts with min_."""
    broken = []
    for name, limit in (spec.get("bounds") or {}).items():
        measure = name[4:]
        if measure not in measures:
            broken.append(f"{measure} was not measured (bound {limit})")
            continue
        value = measures[measure]
        if (name.startswith("min_") and value < limit) or (name.startswith("max_") and value > limit):
            broken.append(f"{measure} = {value:,} ({'under' if name.startswith('min_') else 'over'} "
                          f"the bound {limit:,})")
    if broken:
        raise Hold("outside bounds: " + "; ".join(broken))


# --------------------------------------------------------------------------
# Loaders. plan(ctx) is read-only and returns (summary, measures, plan object);
# apply(ctx, plan) writes and returns a receipt; revert(ctx, run) undoes it.
# --------------------------------------------------------------------------
@dataclass
class Ctx:
    spec: dict
    version: Version
    previous: object          # Version loaded last, or None
    workdir: str
    get: object = None        # injectable requests.get (tests)
    paths: dict = field(default_factory=dict)
    assigned: dict = field(default_factory=dict)


def _engine():
    from db import engine   # lazy: `check --no-db` and the tests need no database
    return engine


class ApcLoader:
    """ScholCommLab / Butler APC prices -> jobs.butler_apc in delta mode."""

    @staticmethod
    def _label(ctx, version):
        return f"{ctx.spec['loader_args']['dataset_version_prefix']}-{ctx.spec['host']}-{version.version}"

    @staticmethod
    def _reference(ctx):
        ref = ctx.spec["loader_args"].get("v1_reference")
        if not ref:
            return None
        return download(HostFile(name=ref["name"], url=ref["url"], checksum=ref["checksum"]),
                        ctx.workdir, ctx.get)

    @staticmethod
    def file_diff(base_path, new_path, log_path=None):
        """Cell-level diff of the two data files by record_id, cross-checked
        against the maintainers' correction log when there is one."""
        def rows(path):
            header, delimiter = read_header(path)
            with open(path, encoding="utf-8-sig", errors="replace", newline="") as f:
                reader = csv.reader(f, delimiter=delimiter)
                next(reader)
                for values in reader:
                    yield header, values

        # Kept small on purpose (a 512 MB dyno): base rows as tuples, changed
        # cells as one bitmask of column positions per record.
        base, base_header = {}, None
        for header, values in rows(base_path):
            base_header = header
            base[values[header.index("record_id")]] = tuple(values)
        new_header = read_header(new_path)[0]
        shared = [c for c in new_header if c in base_header and c != "record_id"]
        pairs = [(base_header.index(c), new_header.index(c)) for c in shared]
        rid_at = new_header.index("record_id")
        changed, new_ids, n_new = {}, set(), 0
        for _, values in rows(new_path):
            n_new += 1
            rid = values[rid_at]
            new_ids.add(rid)
            old = base.get(rid)
            if old is None:
                continue
            mask = 0
            for bit, (i_old, i_new) in enumerate(pairs):
                if (old[i_old] if i_old < len(old) else "") != (values[i_new] if i_new < len(values) else ""):
                    mask |= 1 << bit
            if mask:
                changed[rid] = mask
        removed = set(base) - new_ids
        n_cells = sum(bin(m).count("1") for m in changed.values())
        out = {
            "rows_in_base": len(base), "rows_in_new": n_new,
            "rows_removed": len(removed), "rows_added": len(new_ids - set(base)),
            "rows_changed": len(changed), "cells_changed": n_cells,
            "row_count_change_share": round(abs(n_new - len(base)) / max(len(base), 1), 4),
        }
        del base, new_ids
        if log_path:
            bit_of = {c: bit for bit, c in enumerate(shared)}
            logged, removed_logged = {}, set()
            log_header = read_header(log_path)[0]
            i_rid, i_col = log_header.index("record_id"), log_header.index("column")
            for _, values in rows(log_path):
                rid, column = values[i_rid], values[i_col]
                if rid in removed:
                    removed_logged.add(rid)
                bit = bit_of.get(column)
                if bit is not None and changed.get(rid, 0) >> bit & 1:
                    logged[rid] = logged.get(rid, 0) | 1 << bit
            logged_cells = sum(bin(m).count("1") for m in logged.values())
            unlogged = Counter()
            for rid, mask in changed.items():
                rest = mask & ~logged.get(rid, 0)
                for bit, column in enumerate(shared):
                    if rest >> bit & 1:
                        unlogged[column] += 1
            out.update({
                "cells_changed_in_log": logged_cells,
                "cells_changed_not_in_log": n_cells - logged_cells,
                "rows_changed_in_log": len(logged),
                "rows_removed_in_log": len(removed_logged),
                "unlogged_change_share": round((n_cells - logged_cells) / max(n_cells, 1), 4),
                "unlogged_by_column": dict(unlogged.most_common(8)),
            })
        return out

    def plan(self, ctx):
        from jobs import butler_apc
        if ctx.previous is None:
            raise Hold("no earlier version to compare with: the first load is by hand")
        base_paths, _ = fetch_roles(ctx.spec, ctx.previous, ctx.workdir, ctx.get,
                                    roles=("data", "conversion_rates"))
        reference = self._reference(ctx)
        diff = self.file_diff(base_paths["data"], ctx.paths["data"], ctx.paths.get("correction_log"))
        # one version's rows in memory at a time (a 512 MB dyno)
        base_rows = butler_apc.parse_file(
            str(base_paths["data"]), "base",
            v1_reference_file=str(reference) if reference else None,
            conversion_rates_file=str(base_paths["conversion_rates"]))
        with _engine().connect() as conn:
            base_outputs, _ = butler_apc.source_outputs(conn, base_rows)
        del base_rows
        new_rows = butler_apc.parse_file(
            str(ctx.paths["data"]), self._label(ctx, ctx.version),
            v1_reference_file=str(reference) if reference else None,
            conversion_rates_file=str(ctx.paths["conversion_rates"]))
        with _engine().connect() as conn:
            plan = butler_apc.plan_delta(conn, new_rows, base_outputs=base_outputs)
        del base_outputs
        counts = plan["counts"]
        summary = {"files": diff, "registry": counts,
                   "kept_registry_values_sample": plan["conflicts"][:10]}
        measures = {
            "row_count_change_share": diff["row_count_change_share"],
            "share_of_sources_changed": counts.get("share_of_sources_changed", 0),
            "works_on_changed_sources": counts.get("works_on_changed_sources", 0),
            "rows": len(new_rows),
        }
        if "unlogged_change_share" in diff:
            measures["unlogged_change_share"] = diff["unlogged_change_share"]
        plan["new_rows"] = new_rows
        return summary, measures, plan

    def apply(self, ctx, plan):
        from jobs import butler_apc
        label = self._label(ctx, ctx.version)
        with _engine().begin() as conn:
            receipt = butler_apc.apply_delta(conn, plan)
        butler_apc.stage(plan["new_rows"], label)   # bronze: full reload of the new version
        receipt["dataset_version"] = label
        return receipt

    def revert(self, run, dry_run=False):
        from jobs import butler_apc
        with _engine().begin() as conn:
            return butler_apc.revert_delta(conn, run["receipt"], dry_run=dry_run)


class BeaconLoader:
    """PKP Beacon -> ojs_beacon_issn + sources.is_ojs (jobs.load_ojs_beacon).
    Every Beacon journal with a valid ISSN is a member (Casey, 2026-09-29)."""

    @staticmethod
    def convert(beacon_path, out_path):
        from jobs.ojs_beacon import beacon_issns
        header, delimiter = read_header(beacon_path)
        rows = []
        with open(beacon_path, encoding="utf-8-sig", errors="replace", newline="") as f:
            for r in csv.DictReader(f, delimiter=delimiter):
                issns = beacon_issns(r.get("issn"))
                if issns:
                    name = re.sub(r"\s+", " ", r.get("context_name") or "").strip()
                    rows.append((name, ";".join(sorted(issns))))
        rows.sort()
        with open(out_path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["name", "issns", "active", "withdrawn_date", "withdrawal_reason"])
            w.writerows((name, issns, "true", "", "") for name, issns in rows)
        return len(rows)

    def plan(self, ctx):
        from jobs import load_ojs_beacon
        out = Path(ctx.workdir) / f"ojs-beacon-{ctx.version.released[:10] or ctx.version.version}.csv"
        journals = self.convert(ctx.paths["data"], out)
        stats = load_ojs_beacon.run(str(out), dry_run=True)
        measures = {
            "journals": journals,
            "share_of_is_ojs_changed": round(
                (stats["gained"] + stats["lost"]) / max(stats["is_ojs_before"], 1), 4),
            "share_of_is_ojs_lost": round(stats["lost"] / max(stats["is_ojs_before"], 1), 4),
        }
        return {"journals_with_issn": journals, "registry": stats}, measures, {"csv": str(out)}

    def apply(self, ctx, plan):
        from jobs import load_ojs_beacon
        stats = load_ojs_beacon.run(plan["csv"], dry_run=False)
        return {"job": "load_ojs_beacon", "stats": stats,
                "revert": "full replace: load the previous version again "
                          "(run --version <previous> --approve <key>@<previous>)"}

    def revert(self, run, dry_run=False):
        raise Hold("a Beacon load is a full replace: to undo it, load the previous version "
                   f"(run --dataset {run['key']} --version {run['previous_version']} "
                   f"--approve {run['key']}@{run['previous_version']})")


LOADERS = {"butler_apc": ApcLoader, "ojs_beacon": BeaconLoader}


# --------------------------------------------------------------------------
# State
# --------------------------------------------------------------------------
def load_registry(path=REGISTRY):
    with open(path, encoding="utf-8") as f:
        specs = json.load(f)["datasets"]
    keys = [s["key"] for s in specs]
    if len(keys) != len(set(keys)):
        raise RuntimeError("duplicate keys in the watched-datasets registry")
    for s in specs:
        if s.get("loader") is not None and s["loader"] not in LOADERS:
            raise RuntimeError(f"{s['key']}: unknown loader {s['loader']!r}")
    return specs


def read_state(conn, key):
    row = conn.execute(_text(
        "SELECT loaded_version, loaded_released, loaded_files, seen_version, seen_outcome "
        "FROM dataset_watch WHERE key = :k"), {"k": key}).mappings().first()
    return dict(row) if row else {}


def loaded_version(spec, state):
    """The version in the registry now: the watcher's own record, else the baseline."""
    return state.get("loaded_version") or (spec.get("baseline") or {}).get("version")


def _text(sql):
    from sqlalchemy import text
    return text(sql)


def record_run(conn, spec, version, previous_version, outcome, reason, summary, receipt, assigned):
    files = files_record(assigned)
    run_id = conn.execute(_text(
        "INSERT INTO dataset_watch_run (key, version, released, previous_version, outcome, reason, "
        "summary, receipt, files) VALUES (:k, :v, :rel, :prev, :o, :why, CAST(:s AS jsonb), "
        "CAST(:r AS jsonb), CAST(:f AS jsonb)) RETURNING id"), {
            "k": spec["key"], "v": version.version, "rel": version.released or None,
            "prev": previous_version, "o": outcome, "why": reason,
            "s": json.dumps(summary, ensure_ascii=False, default=str),
            "r": json.dumps(receipt, ensure_ascii=False, default=str) if receipt else None,
            "f": json.dumps(files)}).scalar()
    conn.execute(_text(
        "INSERT INTO dataset_watch (key, seen_version, seen_outcome, seen_reason, checked_at) "
        "VALUES (:k, :v, :o, :why, now()) ON CONFLICT (key) DO UPDATE SET "
        "seen_version = :v, seen_outcome = :o, seen_reason = :why, checked_at = now()"),
        {"k": spec["key"], "v": version.version, "o": outcome, "why": reason})
    if outcome == "applied":
        conn.execute(_text(
            "UPDATE dataset_watch SET loaded_version = :v, loaded_released = :rel, "
            "loaded_files = CAST(:f AS jsonb), loaded_at = now() WHERE key = :k"),
            {"k": spec["key"], "v": version.version, "rel": version.released or None,
             "f": json.dumps(files)})
    return run_id


# --------------------------------------------------------------------------
# Notify
# --------------------------------------------------------------------------
def notify(lines, slack_post=SLACK_POST, run=subprocess.run):
    """One line per new version. -> the channel used ("slack", "sentry" or "log")."""
    channel = "log"
    for line in lines:
        print("NOTIFY " + line, flush=True)
    if not lines:
        return channel
    if Path(slack_post).exists():
        channel = "slack"
        for line in lines:
            try:
                run([sys.executable, str(slack_post), line[:590]], check=False, timeout=60)
            except Exception as e:  # noqa: BLE001  a failed post must not fail the load
                print(f"  slack post failed: {e}", flush=True)
    elif os.environ.get("SENTRY_DSN"):
        channel = "sentry"
        try:
            import sentry_sdk
            for line in lines:
                sentry_sdk.capture_message(line)
        except Exception as e:  # noqa: BLE001
            print(f"  sentry message failed: {e}", flush=True)
    return channel


def _line(spec, version, outcome, detail):
    name = version.label and f"{version.version} ({version.label})" or version.version
    return (f"Dataset watcher ({OXJOB}): {spec['title']} version {name}, released "
            f"{version.released[:10]}: {outcome}. {detail}")[:590]


# --------------------------------------------------------------------------
# Modes
# --------------------------------------------------------------------------
def check(specs, use_db=True, get=None):
    """Report versions. Writes nothing. -> [(key, loaded, latest, is_new)]."""
    out = []
    conn = _engine().connect() if use_db else None
    try:
        for spec in specs:
            state = read_state(conn, spec["key"]) if conn is not None else {}
            have = loaded_version(spec, state)
            try:
                latest = host_versions(spec, get)[0]
            except Exception as e:  # noqa: BLE001
                print(f"{spec['key']}: could not read {spec['host']}: {e}", flush=True)
                out.append((spec["key"], have, None, False))
                continue
            is_new = have is None or _version_key(latest.version) > _version_key(have)
            held = state.get("seen_version") == latest.version and state.get("seen_outcome") == "held"
            print(f"{spec['key']}: loaded {have or 'nothing'}; latest on {spec['host']} "
                  f"{latest.version}{' (' + latest.label + ')' if latest.label else ''} "
                  f"released {latest.released[:10]}"
                  f"{' -> NEW' if is_new else ''}{' (held)' if is_new and held else ''}", flush=True)
            out.append((spec["key"], have, latest.version, is_new))
    finally:
        if conn is not None:
            conn.close()
    return out


def process(spec, state, dry_run=False, approve=None, pin=None, get=None, workdir=None):
    """One dataset. -> dict(outcome, version, reason, summary, receipt, notify)."""
    key = spec["key"]
    have = loaded_version(spec, state)
    versions = host_versions(spec, get, pinned=pin or have)
    by_number = {v.version: v for v in versions}
    target = by_number.get(pin) if pin else versions[0]
    if target is None:
        raise RuntimeError(f"{key}: version {pin} is not on {spec['host']}")
    result = {"key": key, "version": target.version, "previous_version": have, "target": target,
              "assigned": {}, "summary": {}, "receipt": None, "reason": None, "notify": False}
    if have is not None and (target.version == have or (
            not pin and _version_key(target.version) <= _version_key(have))):
        result["outcome"] = "up_to_date"
        return result
    approved = approve == f"{key}@{target.version}"
    if pin and not approved and not dry_run:
        raise RuntimeError(f"--version needs --approve {key}@{pin} (or --dry-run)")
    already_held = (state.get("seen_version") == target.version
                    and state.get("seen_outcome") == "held")
    result["notify"] = not already_held
    try:
        if spec.get("loader") is None:
            result["assigned"] = {}
            raise Hold("no automatic loader: " + spec.get("note", "loaded by hand"))
        loader = LOADERS[spec["loader"]]()
        ctx = Ctx(spec=spec, version=target, previous=by_number.get(have), workdir=workdir, get=get)
        ctx.paths, ctx.assigned = fetch_roles(spec, target, workdir, get)
        result["assigned"] = ctx.assigned
        check_layout(spec, ctx.paths)                      # a layout change always holds
        summary, measures, plan = loader.plan(ctx)
        result["summary"] = {**summary, "measures": measures}
        try:
            if not spec.get("auto_apply", True):
                raise Hold("auto_apply is off for this dataset")
            check_bounds(spec, measures)
        except Hold as e:
            if not approved:
                raise
            result["summary"]["approved_over"] = str(e)
        if dry_run:
            result["outcome"] = "dry_run"
            return result
        result["receipt"] = loader.apply(ctx, plan)
        result["outcome"] = "applied"
        result["notify"] = True
    except Hold as e:
        result["outcome"] = "held"
        result["reason"] = str(e)
        if dry_run:
            result["outcome"] = "dry_run_held"
    return result


def _detail(result):
    if result["outcome"] == "applied":
        measures = result["summary"].get("measures", {})
        return "; ".join(f"{k} {v:,}" if isinstance(v, int) else f"{k} {v}"
                         for k, v in measures.items()) or "loaded"
    return (result["reason"] or "") + f" To apply: run --dataset {result['key']} --approve " \
                                       f"{result['key']}@{result['version']}"


def run(specs, dry_run=False, approve=None, pin=None, get=None):
    """Every dataset in specs. -> exit code (1 when a version was newly held or a dataset failed)."""
    lines, failed, newly_held = [], [], []
    engine = _engine()
    for spec in specs:
        key = spec["key"]
        try:
            with engine.connect() as conn:
                state = read_state(conn, key)
            with tempfile.TemporaryDirectory(prefix=f"watch-{key}-") as workdir:
                result = process(spec, state, dry_run=dry_run, approve=approve, pin=pin,
                                 get=get, workdir=workdir)
        except Exception as e:  # noqa: BLE001  one dataset must not stop the others
            print(f"{key}: FAILED: {e!r}", flush=True)
            failed.append(key)
            try:
                import sentry_sdk
                sentry_sdk.capture_exception(e)
            except Exception:  # noqa: BLE001
                pass
            continue
        outcome, target = result["outcome"], result["target"]
        print(f"{key}: {outcome} (version {result['version']}, loaded before: "
              f"{result['previous_version']})"
              + (f": {result['reason']}" if result["reason"] else ""), flush=True)
        if result["summary"]:
            print("  summary " + json.dumps(result["summary"], ensure_ascii=False, default=str)[:4000],
                  flush=True)
        if outcome in ("up_to_date", "dry_run", "dry_run_held"):
            continue
        run_id = None
        if outcome == "applied" or result["notify"]:
            with engine.begin() as conn:
                run_id = record_run(conn, spec, target, result["previous_version"], outcome,
                                    result["reason"], result["summary"], result["receipt"],
                                    result["assigned"])
        if outcome == "applied":
            print("RECEIPT " + json.dumps({
                "job": "watch_datasets", "key": key, "version": result["version"],
                "previous_version": result["previous_version"], "run_id": run_id,
                "revert": f"python -m jobs.watch_datasets revert --run {run_id}"}), flush=True)
        if result["notify"]:
            lines.append(_line(spec, target, outcome.upper(), _detail(result)))
            if outcome == "held":
                newly_held.append(key)
    channel = notify(lines) if not dry_run else "log"
    print(f"watch_datasets: {len(specs)} datasets; new-version lines {len(lines)} via {channel}; "
          f"newly held {newly_held}; failed {failed}{' (dry run)' if dry_run else ''}", flush=True)
    return 1 if (failed or newly_held) and not dry_run else 0


def revert(run_id, dry_run=False):
    engine = _engine()
    with engine.connect() as conn:
        row = conn.execute(_text(
            "SELECT id, key, version, previous_version, outcome, receipt FROM dataset_watch_run "
            "WHERE id = :id"), {"id": run_id}).mappings().first()
    if row is None or row["outcome"] != "applied":
        raise SystemExit(f"run {run_id} is not an applied run")
    spec = {s["key"]: s for s in load_registry()}[row["key"]]
    counts = LOADERS[spec["loader"]]().revert(dict(row), dry_run=dry_run)
    print(f"revert of run {run_id} ({row['key']} {row['version']})"
          f"{' (dry run)' if dry_run else ''}: {counts}", flush=True)
    if dry_run:
        return
    with engine.begin() as conn:
        conn.execute(_text("UPDATE dataset_watch_run SET outcome = 'reverted', "
                           "reason = :why WHERE id = :id"),
                     {"id": run_id, "why": f"reverted {datetime.now(timezone.utc).isoformat()}: {counts}"})
        # back to the version before, and marked held so the weekly run does not re-apply it
        conn.execute(_text(
            "UPDATE dataset_watch SET loaded_version = :prev, loaded_released = NULL, "
            "loaded_files = NULL, seen_version = :v, seen_outcome = 'held', "
            "seen_reason = 'reverted by hand' WHERE key = :k"),
            {"k": row["key"], "prev": row["previous_version"], "v": row["version"]})
    print("RECEIPT " + json.dumps({"job": "watch_datasets", "reverted_run": run_id,
                                   "key": row["key"], "counts": counts}), flush=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="mode", required=True)
    c = sub.add_parser("check", help="report versions only; writes nothing")
    c.add_argument("--dataset")
    c.add_argument("--no-db", action="store_true", help="compare with the registry baselines only")
    r = sub.add_parser("run", help="load new versions (weekly)")
    r.add_argument("--dataset")
    r.add_argument("--dry-run", action="store_true", help="download, check, summarise; write nothing")
    r.add_argument("--approve", metavar="KEY@VERSION",
                   help="apply this held version although it is outside bounds (a person's yes)")
    r.add_argument("--version", help="load this version, not the latest (needs --dataset and --approve)")
    v = sub.add_parser("revert", help="undo one applied run")
    v.add_argument("--run", type=int, required=True)
    v.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)

    if args.mode == "revert":
        try:
            revert(args.run, dry_run=args.dry_run)
        except Hold as e:
            raise SystemExit(str(e))
        return 0
    specs = load_registry()
    if args.dataset:
        specs = [s for s in specs if s["key"] == args.dataset]
        if not specs:
            ap.error(f"unknown dataset {args.dataset!r}")
    if args.mode == "check":
        check(specs, use_db=not args.no_db)
        return 0
    if args.version and not args.dataset:
        ap.error("--version needs --dataset")
    return run(specs, dry_run=args.dry_run, approve=args.approve, pin=args.version)


if __name__ == "__main__":
    sys.exit(main())
