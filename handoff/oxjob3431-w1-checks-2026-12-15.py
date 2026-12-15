"""#3431 wave 1, read-only checks after GPT's review (15 Dec, #1857 desk pass). Never writes."""
import csv, os, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from sqlalchemy import text
from db import engine
rows = list(csv.DictReader(open(os.path.join(HERE, "oxjob3431-punct-w1-2026-12-14.csv"), encoding="utf-8")))
ids = [int(r["id"]) for r in rows]; olds = [r["old_name"] for r in rows]; news = [r["new_name"] for r in rows]
with engine.connect() as c:
    cols = [r[0] for r in c.execute(text("SELECT column_name FROM information_schema.columns WHERE table_name='sources'"))]
    print("merge cols:", [x for x in cols if "merge" in x])
    # 1. any holder (any id) of a new name, other than the row itself
    h = c.execute(text("SELECT id, display_name FROM sources WHERE display_name = ANY(:n)"), {"n": news}).fetchall()
    own = {int(r["id"]): r["new_name"] for r in rows}
    print("new-name holders:", len(h), "other than self:", [(x.id, x.display_name) for x in h if own.get(x.id) != x.display_name])
    # 2. old names shared by >1 source now (renaming one makes the other unique)
    sh = c.execute(text("SELECT display_name, array_agg(id) ids FROM sources WHERE display_name = ANY(:o) GROUP BY 1 HAVING count(*) > 1"), {"o": olds}).fetchall()
    print("old names shared by >1 source:", len(sh)); [print("  ", x.display_name, x.ids) for x in sh[:40]]
    # 3. lower-case / case-insensitive twins of old names (in case walden's exact tier folds case)
    shl = c.execute(text("SELECT lower(display_name) n, array_agg(id) ids FROM sources WHERE lower(display_name) = ANY(:o) GROUP BY 1 HAVING count(*) > 1"), {"o": [o.lower() for o in olds]}).fetchall()
    print("old names shared case-insensitively:", len(shl)); [print("  ", x.n, x.ids) for x in shl[:40]]
    # 4. merged rows among the 976
    mc = [x for x in cols if "merge" in x]
    for m in mc:
        n = c.execute(text(f"SELECT count(*) FROM sources WHERE id = ANY(:i) AND {m} IS NOT NULL"), {"i": ids}).scalar()
        print(f"rows with {m} set:", n)
    # 5. old names equal to some other row's new name (rename chains)
    print("old∩new:", len(set(olds) & set(news)))
