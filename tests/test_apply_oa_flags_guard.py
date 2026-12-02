"""apply_oa_flags' flip guard (oxjob #1224): a run that would change is_oa on more sources than --max-flips raises
inside the transaction, so nothing is written; a run under the limit commits as before."""
import os
import sys
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

os.environ.setdefault("DATABASE_URL", "postgresql://localhost/none")
sys.path.insert(0, str(Path(__file__).parents[1]))
from jobs import apply_oa_flags as f  # noqa: E402


class FakeEngine:
    """engine.begin() as a transaction that records whether it committed or rolled back."""
    def __init__(self):
        self.outcome = None

    @contextmanager
    def begin(self):
        try:
            yield object()
        except BaseException:
            self.outcome = "rolled back"
            raise
        self.outcome = "committed"


class FlipGuard(unittest.TestCase):
    def run_with(self, flips, **kw):
        eng = FakeEngine()
        with mock.patch.object(f, "engine", eng), mock.patch.object(f, "apply", return_value=0), \
                mock.patch.object(f, "recompute_is_oa", return_value=flips), \
                mock.patch.object(f, "recompute_is_ojs", return_value=0) as ojs:
            try:
                f.run(**kw)
            finally:
                self.ojs_called = ojs.called
        return eng.outcome

    def test_more_flips_than_the_limit_roll_back(self):
        with self.assertRaises(SystemExit) as e:
            self.run_with(672)
        self.assertIn("REFUSED: is_oa would change on 672 sources", str(e.exception))
        self.assertFalse(self.ojs_called)

    def test_under_the_limit_commits(self):
        self.assertEqual(self.run_with(117), "committed")

    def test_a_deliberate_bigger_run_passes_its_own_limit(self):
        self.assertEqual(self.run_with(672, max_flips=700), "committed")

    def test_the_default_is_200(self):
        self.assertEqual(f.MAX_FLIPS, 200)
        with self.assertRaises(SystemExit):
            self.run_with(201)
        self.assertEqual(self.run_with(200), "committed")


if __name__ == "__main__":
    unittest.main()
