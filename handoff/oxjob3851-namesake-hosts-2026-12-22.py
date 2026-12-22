"""Asian and Russian journals credited to a foreign publisher with a similar name (oxjob #3851, 22 Dec 2026).

Baikal State University's journal S2764782360 shows Ball State University; Cailiao daobao S2764744338 shows Nature
Portfolio. An old name match set these publishers. Each of the 99 journals was read by hand (oxjob #3851
work/hosts_plan.py) against the sponsor its own platform page names, the serials catalogue ZDB's publisher for its ISSN
and the registry's publisher text. The CSV holds the 79 that change:
  set  (36): the journal's own sponsor or society has an OpenAlex record (publisher_id, or institution_id when only an
             institution record exists);
  null (43): the credited publisher is a stranger and the sponsor has no OpenAlex record, so the credit is cleared.
The other 20 stay: the credited publisher is right for the ISSN on the record, or the record mixes two journals or
carries another journal's name (S2764861327).
Policy choice: follows ruling D12 (RULINGS.md § 3 Publishers: a publisher record says who publishes a journal).

Compare and swap per row, one transaction: publisher_id must still be the namesake, institution_id NULL, no curator
override. The registry's publisher text is not touched. WORKS RE-STAMP: ~228K works (rider 3851-namesake-hosts).

    run_registry.py handoff/oxjob3851-namesake-hosts-2026-12-22.py              # dry run, rolled back
    run_registry.py handoff/oxjob3851-namesake-hosts-2026-12-22.py --execute    # writes; receipt -> ...-receipt.json
    run_registry.py handoff/oxjob3851-namesake-hosts-2026-12-22.py --revert handoff/oxjob3851-namesake-hosts-2026-12-22-receipt.json [--execute]
Revert: per row, only where the source still carries exactly the host this run wrote.
"""
import argparse
import csv
import hashlib
import io
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sqlalchemy import text  # noqa: E402

from db import engine  # noqa: E402

if not __debug__:
    sys.exit("refusing to run under python -O: the guards below are asserts")
BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "oxjob3851-namesake-hosts-2026-12-22")
CSV, RECEIPT = BASE + ".csv", BASE + "-receipt.json"
MANIFEST_SHA256 = "0ebde4f7424c37ffb38d5787169b0b8205c9fc643a169479fad35bf99f3b70d4"
EXPECTED = {"set": 36, "null": 43}


class DryRun(Exception):
    pass


def save(path, receipt):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(receipt, f, ensure_ascii=False, indent=1, default=str)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


num = lambda x: int(x) if x else None  # noqa: E731


def rehost(conn, receipt):
    raw = open(CSV, "rb").read()
    digest = receipt["manifest_sha256"] = hashlib.sha256(raw).hexdigest()
    assert digest == MANIFEST_SHA256, f"the CSV is not the reviewed one: sha256 {digest}"
    rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8"), newline="")))
    assert Counter(r["action"] for r in rows) == EXPECTED and len({r["id"] for r in rows}) == len(rows)
    for r in rows:
        targets = [r["new_publisher_id"], r["new_institution_id"]]
        assert sum(bool(t) for t in targets) == (1 if r["action"] == "set" else 0), r
        assert r["new_publisher_id"] != r["old_publisher_id"] and r["witness"], r
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    before = {r.id: r for r in conn.execute(text(
        "SELECT id, display_name, publisher_id, institution_id, publisher, override_timestamp FROM sources "
        "WHERE id = ANY(:i) ORDER BY id FOR UPDATE"), {"i": [int(r["id"]) for r in rows]})}
    done = {r[0] for r in conn.execute(text("""
        UPDATE sources s SET publisher_id = v.newp, institution_id = v.newi, updated_date = now()
        FROM unnest(CAST(:i AS bigint[]), CAST(:o AS bigint[]), CAST(:p AS bigint[]), CAST(:n AS bigint[]), CAST(:d AS text[]))
             AS v(id, oldp, newp, newi, name)
        WHERE s.id = v.id AND s.publisher_id = v.oldp AND s.institution_id IS NULL AND s.override_timestamp IS NULL
          AND s.display_name = v.name
        RETURNING s.id"""), {"i": [int(r["id"]) for r in rows], "o": [int(r["old_publisher_id"]) for r in rows],
                             "p": [num(r["new_publisher_id"]) for r in rows], "n": [num(r["new_institution_id"]) for r in rows],
                             "d": [r["name"] for r in rows]})}
    receipt["changed"], receipt["skipped"] = {}, {}
    for r in rows:
        sid = int(r["id"])
        b = before.get(sid)
        if sid in done:
            receipt["changed"][str(sid)] = {"name": b.display_name, "publisher_id": [b.publisher_id, num(r["new_publisher_id"])],
                                            "institution_id": [None, num(r["new_institution_id"])]}
        else:
            receipt["skipped"][str(sid)] = "missing" if b is None else f"publisher_id {b.publisher_id}, institution_id {b.institution_id}, or curated or renamed"
    assert len(receipt["skipped"]) <= 4, ("too many rows moved since the read", receipt["skipped"])
    print(f"changed {len(done)} of {len(rows)}; skipped {len(receipt['skipped'])}", flush=True)


def revert(conn, receipt, path):
    prior = json.load(open(path, encoding="utf-8"))
    assert prior.get("job") == 3851 and prior.get("part") == "hosts" and prior.get("execute") is True and prior.get("status") in ("committed", "pending"), \
        "not an --execute receipt of this script"
    receipt["reverted"], receipt["skipped"] = 0, []
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    for sid, c in sorted(prior["changed"].items(), key=lambda kv: int(kv[0])):
        n = conn.execute(text(
            "UPDATE sources SET publisher_id = :op, institution_id = NULL, updated_date = now() WHERE id = :id "
            "AND publisher_id IS NOT DISTINCT FROM :np AND institution_id IS NOT DISTINCT FROM :ni AND override_timestamp IS NULL"),
            {"id": int(sid), "op": c["publisher_id"][0], "np": c["publisher_id"][1], "ni": c["institution_id"][1]}).rowcount
        if n:
            receipt["reverted"] += 1
        else:
            receipt["skipped"].append(sid)
    print(f"reverted {receipt['reverted']}; left alone (edited since) {len(receipt['skipped'])}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--revert", metavar="RECEIPT")
    a = ap.parse_args()
    receipt = {"run_at": datetime.now(timezone.utc).isoformat(), "execute": a.execute, "revert_of": a.revert, "job": 3851, "part": "hosts", "status": "dry-run"}
    out = RECEIPT.replace("-receipt", "-revert-receipt") if a.revert else RECEIPT
    assert not (a.execute and os.path.exists(out)), f"{out} exists: one receipt per write"
    try:
        with engine.begin() as conn:
            if a.revert:
                revert(conn, receipt, a.revert)
            else:
                rehost(conn, receipt)
            if not a.execute:
                raise DryRun()
            receipt["status"] = "pending"
            save(out, receipt)   # on disk before the commit
        receipt["status"] = "committed"
        save(out, receipt)
        print(f"COMMITTED; receipt {out}")
    except DryRun:
        print("DRY RUN, rolled back")
    print(json.dumps({"changed": len(receipt.get("changed", {})), "skipped": receipt.get("skipped")}, ensure_ascii=False)[:1500])


if __name__ == "__main__":
    main()
