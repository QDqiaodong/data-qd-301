import json
import sqlite3
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from burn_alert import Monitor, Policy, Window

PROJECT = Path(__file__).resolve().parent
POLICY = Policy(short=2, long=4, error_budget_ppm=10_000, multiplier=3)


def acceptance_setup(path):
    monitor = Monitor(path, POLICY)
    for tick, errors in ((0, 0), (1, 0), (2, 6), (3, 6)):
        monitor.record(tick, 100, errors)
    assert monitor.evaluate(4).transition == 'open'
    assert monitor.evaluate(5).status == 'unknown'
    monitor.record(5, 100, 0)
    assert monitor.evaluate(6).transition == ''
    for tick in (6, 7, 8):
        monitor.record(tick, 100, 0)
    assert monitor.evaluate(9).transition == 'resolve'
    assert monitor.evaluate(10).status == 'unknown'
    return monitor


def run_child(script, *args, timeout=30):
    result = subprocess.run([sys.executable, '-B', str(script), *map(str, args)],
                            capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise AssertionError(result.stderr)
    return json.loads(result.stdout)


class BackfillTests(unittest.TestCase):
    def test_correction_reconciled_for_existing_and_new_consumers(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = acceptance_setup(path)
            old = (1, (('add', 4, 'open'), ('add', 9, 'resolve')))
            self.assertEqual(monitor.poll('primary'), old)
            self.assertEqual(monitor.poll('hold'), old)

            self.assertEqual(monitor.backfill('r1', iter([(4, 100, 0)])), 1)
            self.assertEqual(monitor.backfill('r1', iter([])), 1)  # receipt, source untouched
            self.assertEqual(monitor.transitions(), ((4, 'open'), (9, 'resolve')))
            self.assertEqual(monitor.transitions(after=4), ((9, 'resolve'),))

            fresh = monitor.poll('fresh')
            self.assertEqual(fresh, (1, (('add', 4, 'open'), ('add', 6, 'resolve'))))

            # An outstanding batch keeps its original identity even after correction.
            self.assertEqual(monitor.poll('primary', limit=7), old)
            self.assertIsNone(monitor.ack('primary', 1))
            corrected = (2, (('retract', 9, 'resolve'), ('add', 6, 'resolve')))
            self.assertEqual(monitor.poll('primary', limit=1),
                             (2, (('retract', 9, 'resolve'),)))
            self.assertIsNone(monitor.ack('primary', 2))
            self.assertEqual(monitor.poll('primary', limit=1),
                             (3, (('add', 6, 'resolve'),)))
            self.assertIsNone(monitor.ack('primary', 3))
            self.assertIsNone(monitor.poll('primary'))
            with self.assertRaisesRegex(ValueError, 'token'):
                monitor.ack('primary', 4)  # never issued

    def test_hold_must_ack_old_batch_before_receiving_correction(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = acceptance_setup(path)
            old = monitor.poll('hold')
            monitor.backfill('r1', iter([(4, 100, 0)]))

            reopened = Monitor(path, POLICY)
            self.assertEqual(reopened.poll('hold'), old)
            self.assertIsNone(reopened.ack('hold', 1))
            self.assertEqual(reopened.poll('hold'),
                             (2, (('retract', 9, 'resolve'), ('add', 6, 'resolve'))))
            self.assertIsNone(reopened.ack('hold', 2))
            self.assertIsNone(reopened.poll('hold'))

            latest = reopened.evaluate(10)
            self.assertEqual(latest.status, 'unknown')
            self.assertFalse(latest.active)
            self.assertEqual(latest.transition, '')
            self.assertEqual(reopened.transitions(), ((4, 'open'), (9, 'resolve')))

    def test_os_error_leaves_no_record_or_receipt_and_retry_opens(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = acceptance_setup(path)

            def broken():
                yield (9, 100, 99)
                raise OSError('collector disconnected')

            with self.assertRaises(OSError):
                monitor.backfill('late', broken())
            self.assertEqual(monitor.evaluate(10).status, 'unknown')
            with sqlite3.connect(path) as db:
                self.assertIsNone(db.execute(
                    "SELECT 1 FROM reports WHERE report_id='late'").fetchone())

            self.assertEqual(monitor.backfill('late', iter([(9, 100, 99)])), 1)
            opened = monitor.evaluate(10)
            # The correction already re-evaluated boundary 10 and recorded the open.
            self.assertEqual((opened.status, opened.active, opened.transition),
                             ('burning', True, ''))
            self.assertEqual(
                (opened.short, opened.long),
                (Window(99, 200, 2), Window(99, 400, 4)))
            self.assertEqual(monitor.poll('late-consumer'),
                             (1, (('add', 4, 'open'), ('add', 9, 'resolve'), ('add', 10, 'open'))))
            advanced = monitor.evaluate(11)
            self.assertEqual((advanced.status, advanced.active, advanced.transition),
                             ('unknown', True, ''))
            # The legacy online-evaluation log is untouched by backfill.
            self.assertEqual(monitor.transitions(), ((4, 'open'), (9, 'resolve')))

    def test_poll_and_ack_commit_while_report_source_stalls(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            logic = acceptance_setup(path)
            old = logic.poll('primary')
            self.assertEqual(old, logic.poll('hold'))
            del logic

            stall = Path(temp) / 'stall.py'
            stall.write_text(
                'import sys, time\n'
                'sys.path.insert(0, sys.argv[4])\n'
                'from burn_alert import Monitor, Policy\n'
                'p = Policy(short=2, long=4, error_budget_ppm=10000, multiplier=3)\n'
                'm = Monitor(sys.argv[1], p)\n'
                'def rows():\n'
                '    yield (9, 100, 99)\n'
                '    open(sys.argv[3], "w").write("ready")\n'
                '    time.sleep(60)\n'
                '    yield (9, 100, 99)\n'
                'm.backfill(sys.argv[2], rows())\n')
            ready = Path(temp) / 'ready'
            proc = subprocess.Popen([sys.executable, '-B', str(stall), str(path), 'stalled',
                                     str(ready), str(PROJECT)],
                                    stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                deadline = time.time() + 15
                while not ready.exists():
                    if proc.poll() is not None or time.time() > deadline:
                        raise AssertionError('stalled backfill did not start')
                    time.sleep(0.02)

                worker = Path(temp) / 'worker.py'
                worker.write_text(
                    'import json, sys\n'
                    'sys.path.insert(0, sys.argv[3])\n'
                    'from burn_alert import Monitor, Policy\n'
                    'p = Policy(short=2, long=4, error_budget_ppm=10000, multiplier=3)\n'
                    'm = Monitor(sys.argv[1], p)\n'
                    'print(json.dumps({"ack": m.ack("primary", int(sys.argv[2])),\n'
                    '                  "primary": m.poll("primary"),\n'
                    '                  "hold": m.poll("hold")}))\n')
                outcome = run_child(worker, path, 1, PROJECT, timeout=10)
                self.assertIsNone(outcome['ack'])
                self.assertIsNone(outcome['primary'])
                self.assertEqual(outcome['hold'], [1, [['add', 4, 'open'], ['add', 9, 'resolve']]])
            finally:
                proc.kill()
                proc.wait(timeout=10)
                proc.stdout.close()
                proc.stderr.close()

            reopened = Monitor(path, POLICY)
            self.assertEqual(reopened.evaluate(10).status, 'unknown')
            with sqlite3.connect(path) as db:
                self.assertIsNone(db.execute('SELECT 1 FROM buckets WHERE tick=9').fetchone())
            self.assertIsNone(reopened.poll('primary'))
            self.assertEqual(reopened.poll('hold'),
                             (1, (('add', 4, 'open'), ('add', 9, 'resolve'))))
            self.assertIsNone(reopened.ack('hold', 1))
            self.assertEqual(reopened.backfill('stalled', iter([(4, 100, 0)])), 1)

    def test_conflict_during_read_applies_nothing(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = acceptance_setup(path)
            other = Monitor(path, POLICY)

            def rows():
                yield (4, 100, 0)
                other.evaluate(11)  # advances the seal after the snapshot
                yield (5, 100, 0)

            with self.assertRaisesRegex(ValueError, 'changed'):
                monitor.backfill('conflict', rows())
            self.assertEqual(monitor.transitions(), ((4, 'open'), (9, 'resolve')))
            self.assertEqual(monitor.poll('after-conflict'),
                             (1, (('add', 4, 'open'), ('add', 9, 'resolve'))))

    def test_report_validation_rejects_before_applying(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = acceptance_setup(path)
            bad = [
                [],
                [(10, 100, 0)],             # at or above the sealed boundary
                [(0, 100, 0)],              # already present
                [(8, 100, 0), (8, 100, 0)], # repeated tick inside the report
                [(-1, 0, 0)],
                [(8, True, 0)],
                [(8, 0, 1)],
                [(8, 100)],
                [(8, 100, 0, 0)],
            ]
            for index, rows in enumerate(bad):
                with self.subTest(rows=rows):
                    with self.assertRaises(ValueError):
                        monitor.backfill('bad%d' % index, iter(rows))
            with self.assertRaises(ValueError):
                monitor.backfill('bad-rows', 1)
            with self.assertRaises(ValueError):
                monitor.backfill('bad-rows', iter([(8, '100', 0)]))
            for name in ('', 'x' * 33, 'has space', 'é', 'ok_' * 11):
                with self.subTest(name=name):
                    with self.assertRaises(ValueError):
                        monitor.backfill(name, iter([(8, 100, 0)]))
            with self.assertRaises(ValueError):
                monitor.backfill(True, iter([(8, 100, 0)]))
            # Same ID may be retried after a failed submission, even with other content.
            self.assertEqual(monitor.backfill('bad0', iter([(4, 100, 0)])), 1)
            self.assertEqual(monitor.backfill('bad0', iter([])), 1)
            # Sealed writes through record stay rejected after a backfill.
            with self.assertRaisesRegex(ValueError, 'sealed'):
                monitor.record(8, 100, 0)

    def test_report_row_limit(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = Monitor(path, POLICY)
            monitor.evaluate(4)
            rows = [(0, 0, 0)] * 65_537
            with self.assertRaises(ValueError):
                monitor.backfill('big', iter(rows))

    def test_poll_ack_validation_and_consumer_capacity(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = acceptance_setup(path)
            for limit in (0, 33, True, 1.0, '1', None):
                with self.subTest(limit=limit):
                    with self.assertRaises(ValueError):
                        monitor.poll('primary', limit)
            for name in ('', 'x' * 33, 'bad name', 'é'):
                with self.assertRaises(ValueError):
                    monitor.poll(name)
            with self.assertRaises(ValueError):
                monitor.ack('unknown', 1)
            with self.assertRaisesRegex(ValueError, 'token'):
                monitor.ack('primary', 2)  # never issued
            monitor.poll('primary')
            for token in (True, 0, 1.0, '1', None):
                with self.subTest(token=token):
                    with self.assertRaises(ValueError):
                        monitor.ack('primary', token)
            self.assertIsNone(monitor.ack('primary', 1))
            self.assertIsNone(monitor.ack('primary', 1))  # repeated ack is harmless
            for index in range(31):
                batch = monitor.poll('c%d' % index)
                self.assertIsNotNone(batch)
            with self.assertRaisesRegex(ValueError, 'consumers'):
                monitor.poll('c31')

    def test_pending_batch_is_replayed_for_any_limit(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = acceptance_setup(path)
            first = monitor.poll('primary', limit=1)
            self.assertEqual(first, (1, (('add', 4, 'open'),)))
            self.assertEqual(monitor.poll('primary', limit=32), first)
            self.assertEqual(monitor.poll('primary'), first)

    def test_correction_boundary_capacity(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = Monitor(path, POLICY)
            with sqlite3.connect(path) as db:
                db.executemany('INSERT INTO history VALUES (?)', ((b,) for b in range(65_537)))
                db.execute('UPDATE settings SET boundary=70000')
            with self.assertRaisesRegex(ValueError, 'boundaries'):
                monitor.backfill('too-many', iter([(0, 0, 0)]))
            self.assertEqual(monitor.evaluate(70_001).status, 'unknown')

    def test_correction_sealed_bucket_capacity(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = Monitor(path, POLICY)
            with sqlite3.connect(path) as db:
                db.executemany('INSERT INTO buckets VALUES (?,100,0)', ((t,) for t in range(262_144)))
            monitor.evaluate(262_144)
            with self.assertRaisesRegex(ValueError, 'buckets'):
                monitor.backfill('too-many', iter([(0, 100, 0)]))
            self.assertEqual(monitor.evaluate(262_145).status, 'unknown')

    def test_upgrade_keeps_fixed_prefix_and_late_range(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = acceptance_setup(path)
            with sqlite3.connect(path) as db:
                for table in ('meta', 'history', 'prefix', 'expected', 'reports',
                              'consumers', 'batches', 'confirmed'):
                    db.execute('DROP TABLE ' + table)
                db.execute('UPDATE settings SET boundary=10, active=0')
            upgraded = Monitor(path, POLICY)
            self.assertEqual(upgraded.transitions(), ((4, 'open'), (9, 'resolve')))
            self.assertEqual(upgraded.evaluate(12).status, 'unknown')
            with self.assertRaisesRegex(ValueError, 'range'):
                upgraded.backfill('before', iter([(9, 100, 99)]))
            self.assertEqual(upgraded.backfill('at-base', iter([(10, 100, 99)])), 1)
            self.assertEqual(upgraded.evaluate(12).status, 'unknown')
            self.assertEqual(upgraded.transitions(), ((4, 'open'), (9, 'resolve')))
            self.assertEqual(upgraded.transitions(after=4), ((9, 'resolve'),))
            self.assertEqual(upgraded.poll('new'), (1, (('add', 4, 'open'), ('add', 9, 'resolve'))))
            self.assertIsNone(upgraded.ack('new', 1))
            self.assertIsNone(upgraded.poll('new'))

    def test_large_boundary_backfill_memory(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            script = Path(temp) / 'measure.py'
            script.write_text(
                'import json, sys, tracemalloc\n'
                'sys.path.insert(0, sys.argv[2])\n'
                'from burn_alert import Monitor, Policy\n'
                'p = Policy(short=2, long=4, error_budget_ppm=10000, multiplier=3)\n'
                'm = Monitor(sys.argv[1], p)\n'
                'm.evaluate(65536)\n'
                'rows = ((t, 100, 6) for t in range(65536))\n'
                'tracemalloc.start()\n'
                'added = m.backfill("bulk", rows)\n'
                'peak = tracemalloc.get_traced_memory()[1]\n'
                'tracemalloc.stop()\n'
                'reused = m.backfill("bulk", None)\n'
                'status = m.evaluate(65536)\n'
                'poll = m.poll("fresh")\n'
                'print(json.dumps({"added": added, "reused": reused, "peak": peak,\n'
                '                  "status": status.status, "active": status.active,\n'
                '                  "short": [status.short.errors, status.short.requests,\n'
                '                            status.short.observed],\n'
                '                  "long": [status.long.errors, status.long.requests,\n'
                '                           status.long.observed],\n'
                '                  "poll": poll}))\n')
            outcome = run_child(script, path, PROJECT, timeout=60)
            self.assertEqual(outcome['added'], 65_536)
            self.assertEqual(outcome['reused'], 65_536)
            self.assertLessEqual(outcome['peak'], 6 * 1024 * 1024)
            self.assertEqual(outcome['status'], 'burning')
            self.assertTrue(outcome['active'])
            self.assertEqual(outcome['short'], [12, 200, 2])
            self.assertEqual(outcome['long'], [24, 400, 4])
            self.assertEqual(outcome['poll'], [1, [['add', 65536, 'open']]])


if __name__ == '__main__':
    unittest.main()
