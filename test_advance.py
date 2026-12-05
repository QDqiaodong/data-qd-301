"""Acceptance tests for continuous advance evaluation and scheduling checkpoints."""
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
POLICY = Policy(short=1, long=2, error_budget_ppm=10_000, multiplier=2)
_MAX_SEGMENTS_PROBE = 4_097


def run_child(script, *args, timeout=30):
    result = subprocess.run([sys.executable, '-B', str(script), *map(str, args)],
                            capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise AssertionError(result.stderr)
    return json.loads(result.stdout)


def write_helper(path, name, body):
    script = path / (name + '.py')
    script.write_text('import json, sys\n'
                      'sys.path.insert(0, sys.argv[1])\n'
                      'from burn_alert import Monitor, Policy, Window\n'
                      'P = Policy(short=1, long=2, error_budget_ppm=10000, multiplier=2)\n'
                      + body)
    return script


def first_scenario(path):
    monitor = Monitor(path, POLICY)
    for tick in range(9):
        if tick == 6:
            continue
        monitor.record(tick, 100, 8 if tick in (3, 7) else 0)
    assert monitor.evaluate(2).status == 'healthy'
    return monitor


def second_scenario(path):
    monitor = Monitor(path, POLICY)
    monitor.record(0, 100, 0)
    monitor.record(1, 100, 8)
    monitor.record(2, 100, 0)
    opened = monitor.evaluate(2)
    assert (opened.status, opened.transition) == ('burning', 'open')
    resolved = monitor.evaluate(3)
    assert (resolved.status, resolved.transition) == ('healthy', 'resolve')
    monitor.record(3, 100, 8)
    return monitor


class AdvanceTests(unittest.TestCase):
    def test_advance_limits_leave_committed_state(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = Monitor(path, POLICY)
            monitor.evaluate(2)
            with sqlite3.connect(path) as db:
                db.executemany('INSERT INTO buckets VALUES (?,100,0)',
                               ((tick,) for tick in range(3, 3 + 262_146)))
            with self.assertRaisesRegex(ValueError, 'buckets'):
                monitor.advance(262_148)
            self.assertEqual(monitor.release_evidence()[0], 2)
            with sqlite3.connect(path) as db:
                db.execute('DELETE FROM buckets WHERE tick>=3')
                # 4097 non-adjacent fabricated ranges after the anchor.
                db.executemany('INSERT INTO adv_spans VALUES (?,?)',
                               ((10 + index * 10, 10 + index * 10)
                                for index in range(_MAX_SEGMENTS_PROBE)))
            with self.assertRaisesRegex(ValueError, 'segments'):
                monitor.advance(9)
            self.assertEqual(monitor.release_evidence()[0], 2)

    def test_wide_long_window_and_optional_checkpoint(self):
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            path = folder / 'wide.db'
            wide = Monitor(path, Policy(short=1, long=4096,
                                        error_budget_ppm=10_000, multiplier=2))
            for tick in range(4096):
                wide.record(tick, 100, 0)
            wide.evaluate(4096)
            self.assertEqual(wide.advance(4098).status, 'unknown')

            narrow = Monitor(folder / 'narrow.db', POLICY)
            for tick in range(8):
                narrow.record(tick, 100, 0)
            narrow.evaluate(2)
            # A checkpoint without a callback is legal and simply commits.
            self.assertEqual(narrow.advance(6, checkpoint_at=4).status, 'healthy')
            with self.assertRaises(ValueError):
                narrow.advance(8, on_checkpoint=lambda at, value: None)

    def test_continuous_advance_and_correction(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = first_scenario(path)
            end = monitor.advance(9)
            self.assertEqual((end.status, end.active, end.transition),
                             ('healthy', False, ''))
            self.assertEqual(monitor.transitions(), ((4, 'open'), (5, 'resolve')))
            old = monitor.poll('pager')
            self.assertEqual(old, (1, (('add', 4, 'open'), ('add', 5, 'resolve')))
            )
            hold = monitor.poll('hold')
            self.assertEqual(hold, old)
            self.assertIsNone(monitor.ack('pager', 1))

            self.assertEqual(monitor.backfill('r6', iter([(6, 100, 0)])), 1)
            self.assertEqual(monitor.transitions(), ((4, 'open'), (5, 'resolve')))
            self.assertEqual(monitor.poll('pager'),
                             (2, (('add', 8, 'open'), ('add', 9, 'resolve')))
            )
            self.assertEqual(monitor.poll('hold'), old)
            self.assertEqual(monitor.release_evidence()[0], 9)
            self.assertEqual(monitor.compact(8), 6)
            self.assertEqual(monitor.release_evidence()[0], 9)

            # A legacy evaluate crossing 8 without the registered advance
            # identity must not re-run backfill's correction nor allow reclaim.
            reference = first_scenario(Path(temp) / 'ref.db')
            reference.evaluate(9)
            reference.backfill('r6', iter([(6, 100, 0)]))
            self.assertEqual(reference.transitions(), ())
            self.assertIsNone(reference.poll('fresh'))
            with self.assertRaisesRegex(ValueError, 'evaluated'):
                reference.compact(8)

    def test_advance_noop_validation_and_boundaries(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = Monitor(path, POLICY)
            with self.assertRaises(ValueError):
                monitor.advance(0)                       # never evaluated
            monitor.evaluate(4)
            same = monitor.advance(4)
            self.assertEqual((same.status, same.transition), ('unknown', ''))
            self.assertEqual(monitor.transitions(), ())
            with self.assertRaises(ValueError):
                monitor.advance(3)
            for bad in (True, -1, 2 ** 63, 1.0, '4', None):
                with self.subTest(bad=bad):
                    with self.assertRaises(ValueError):
                        monitor.advance(bad)
            with self.assertRaises(ValueError):
                monitor.advance(8, checkpoint_at=4)     # absent stop range
            monitor.record(4, 100, 0)
            monitor.record(5, 100, 0)
            end = monitor.advance(6)
            self.assertEqual(end.status, 'healthy')
            for checkpoint in (4, 6, 7, True):
                with self.assertRaises(ValueError):
                    monitor.advance(7, checkpoint_at=checkpoint, on_checkpoint=lambda a, b: None)
            with self.assertRaises(ValueError):
                monitor.advance(7, checkpoint_at=5, on_checkpoint=1)

    def test_long_gap_is_sparse_in_storage_and_time(self):
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            path = folder / 'slo.db'

            def total_size():
                return sum(item.stat().st_size for item in folder.iterdir()
                           if item.is_file())

            monitor = Monitor(path, POLICY)
            big = 2 ** 62
            for tick in range(20):
                monitor.record(tick, big, 0)
            monitor.evaluate(2)
            far = 2 ** 50
            for tick in range(far, far + 20):
                if tick != far + 7:
                    monitor.record(tick, big, 0)
            baseline = total_size()
            started = time.time()
            monitor.advance(far + 12)
            monitor.backfill('far-gap', iter([(far + 7, big, big // 10)]))
            floor = monitor.compact(far + 9)
            evidence = monitor.release_evidence()
            events = monitor.poll('far-consumer')
            elapsed = time.time() - started
            self.assertEqual(floor, far + 7)
            self.assertEqual(evidence[0], far + 12)
            self.assertGreater(evidence[1].requests + evidence[2].requests, 2 ** 63 - 1)
            # The remote correction adds exactly one open/resolve pair, both
            # in the far interval.
            adds = [(boundary, action) for operation, boundary, action in events[1]
                    if operation == 'add']
            self.assertEqual([action for boundary, action in adds
                              if boundary >= far], ['open', 'resolve'])
            self.assertLessEqual(total_size() - baseline, 1024 * 1024)
            self.assertLess(elapsed, 8)

    def test_checkpoint_branch_prefix_committed_then_resume(self):
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            path = folder / 'slo.db'
            monitor = second_scenario(path)
            pager = monitor.poll('pager')
            self.assertEqual(pager, (1, (('add', 2, 'open'), ('add', 3, 'resolve')))
            )
            monitor.ack('pager', 1)
            for tick in (4, 5, 7, 8):
                monitor.record(tick, 100, 0)

            child = write_helper(folder, 'pause', (
                'path = sys.argv[2]\n'
                'ready = sys.argv[3]\n'
                'def checkpoint(at, assessment):\n'
                '    m = Monitor(path, P)\n'
                '    print(json.dumps({"committed": m.release_evidence()[0],\n'
                '                      "status": assessment.status,\n'
                '                      "short_errors": assessment.short.errors,\n'
                '                      "boundary_snapshot": m.release_evidence()[0]}))\n'
                '    open(ready, "w").write("paused")\n'
                '    import time\n'
                '    while True:\n'
                '        time.sleep(1)\n'
                'm = Monitor(path, P)\n'
                'm.advance(9, checkpoint_at=4, on_checkpoint=checkpoint)\n'))
            ready = folder / 'ready'
            proc = subprocess.Popen(
                [sys.executable, '-B', str(child), str(PROJECT), str(path), str(ready)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                deadline = time.time() + 15
                while not ready.exists():
                    if proc.poll() is not None or time.time() > deadline:
                        raise AssertionError('checkpoint did not pause')
                    time.sleep(0.02)
                other = Monitor(path, POLICY)
                self.assertEqual(other.release_evidence()[0], 4)
                self.assertEqual(other.poll('hold')[1],
                                 (('add', 2, 'open'), ('add', 3, 'resolve'),
                                  ('add', 4, 'open')))
                with self.assertRaisesRegex(ValueError, 'sealed'):
                    other.record(3, 100, 0)          # prefix already committed
                other.record(8, 100, 8)              # suffix still writable
            finally:
                proc.kill()
                proc.wait(timeout=10)
                proc.stdout.close()
                proc.stderr.close()

            reopened = Monitor(path, POLICY)
            self.assertEqual(reopened.release_evidence()[0], 4)
            self.assertEqual(reopened.transitions(),
                             ((2, 'open'), (3, 'resolve'), (4, 'open')))
            self.assertEqual(reopened.poll('hold'),
                             (1, (('add', 2, 'open'), ('add', 3, 'resolve'),
                                  ('add', 4, 'open')))
            )
            self.assertIsNone(reopened.ack('hold', 1))
            self.assertIsNone(reopened.poll('hold'))
            # The pager confirmed the original batch; only new events remain.
            end = reopened.advance(9)
            self.assertEqual(end.transition, 'open')
            self.assertEqual(reopened.transitions(),
                             ((2, 'open'), (3, 'resolve'), (4, 'open'),
                              (5, 'resolve'), (9, 'open')))
            self.assertEqual(reopened.poll('pager'),
                             (2, (('add', 4, 'open'), ('add', 5, 'resolve'),
                                  ('add', 9, 'open')))
            )

    def test_checkpoint_callback_exception_leaves_committed_prefix(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = second_scenario(path)
            monitor.poll('hold')
            for tick in (4, 5, 7, 8):
                monitor.record(tick, 100, 0)

            class Stop(Exception):
                pass

            def callback(at, assessment):
                self.assertEqual((at, assessment.status), (4, 'burning'))
                raise Stop()

            with self.assertRaises(Stop):
                monitor.advance(9, checkpoint_at=4, on_checkpoint=callback)
            reopened = Monitor(path, POLICY)
            self.assertEqual(reopened.release_evidence()[0], 4)
            self.assertEqual(reopened.transitions(),
                             ((2, 'open'), (3, 'resolve'), (4, 'open')))
            self.assertEqual(reopened.advance(9).transition, '')
            self.assertEqual(reopened.transitions(),
                             ((2, 'open'), (3, 'resolve'), (4, 'open'),
                              (5, 'resolve')))


if __name__ == '__main__':
    unittest.main()
