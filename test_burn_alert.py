import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from burn_alert import Monitor, Window
from demo import POLICY, exercise


class AlertTests(unittest.TestCase):
    def test_missing_bucket_never_resolves_the_alert(self):
        with TemporaryDirectory() as temp:
            opened, missing, resolved, transitions = exercise(Path(temp) / 'slo.db')
            self.assertEqual((opened.short, opened.long), (Window(12, 200, 2), Window(12, 400, 4)))
            self.assertEqual((opened.status, missing.status, resolved.status), ('burning', 'unknown', 'healthy'))
            self.assertTrue(missing.active)
            self.assertEqual(transitions, ((4, 'open'), (9, 'resolve')))

    def test_short_spike_alone_does_not_open_and_closed_input_is_rejected(self):
        with TemporaryDirectory() as temp:
            monitor = Monitor(Path(temp) / 'slo.db', POLICY)
            for tick, errors in enumerate((0, 0, 0, 7)):
                monitor.record(tick, 100, errors)
            self.assertEqual(monitor.evaluate(4).status, 'healthy')
            with self.assertRaisesRegex(ValueError, 'sealed'):
                monitor.record(2, 100, 20)
            self.assertEqual(monitor.transitions(), ())
