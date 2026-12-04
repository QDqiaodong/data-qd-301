"""Acceptance tests for collector handoff: clock calibration and replay switch."""
import json
import sqlite3
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from burn_alert import CollectorHandoff, Monitor, Policy, Window

PROJECT = Path(__file__).resolve().parent
POLICY = Policy(short=1, long=2, error_budget_ppm=10_000, multiplier=2)


def run_child(script, *args, timeout=30, expect_error=False):
    result = subprocess.run([sys.executable, '-B', str(script), *map(str, args)],
                            capture_output=True, text=True, timeout=timeout)
    if not expect_error and result.returncode:
        raise AssertionError(result.stderr)
    return result


class Upstream:
    """Replay rows that are deleted as soon as their prefix is acknowledged."""

    def __init__(self, rows, state=None):
        self.rows = list(rows)
        self.state = state
        self.present = set(range(len(self.rows)))
        self.acked = 0
        self.reads = []
        self.fail_full = False
        if state is not None and Path(state).exists():
            with open(self.state) as handle:
                stored = json.load(handle)
            self.present = set(stored['present'])
            self.acked = stored['acked']
        elif state is not None:
            self._save()

    def _save(self):
        if self.state is not None:
            Path(self.state).write_text(json.dumps(
                {'present': sorted(self.present), 'acked': self.acked}))

    def read(self, index):
        self.reads.append(index)
        if index not in self.present:
            raise OSError('confirmed rows were deleted upstream')
        return self.rows[index]

    def ack(self, count):
        if self.fail_full and count == len(self.rows):
            self.fail_full = False
            self.present -= set(range(count))
            self.acked = max(self.acked, count)
            self._save()
            raise OSError('upstream deleted the batch and then failed')
        self.acked = max(self.acked, count)
        self.present -= set(range(count))   # confirmed rows are gone permanently
        self._save()


def setup(temp):
    monitor = Monitor(Path(temp) / 'slo.db', POLICY)
    for tick in range(4):
        monitor.record(tick, 100, 0)
    assert monitor.evaluate(4).status == 'healthy'
    return monitor


class CalibrationTests(unittest.TestCase):
    def test_evidence_is_intersected_case_sensitively_and_durably(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'Primary', 'standby')
            self.assertEqual(handoff.clock_range(), None)
            self.assertEqual(handoff.owner(), 'Primary')
            self.assertEqual(handoff.calibrate(12, 2, 3), (-10, -9))
            self.assertEqual(handoff.calibrate(15, 4, 5), (-10, -10))
            self.assertEqual(handoff.clock_range(), (-10, -10))
            self.assertEqual(handoff.calibrate(15, 4, 5), (-10, -10))  # duplicate
            # Evidence that cannot coexist with the accepted range is rejected
            # and the accepted range survives.
            for evidence in ((12, 0, 1), (15, 3, 3), (14, 5, 9), (16, 7, 8)):
                with self.subTest(evidence=evidence):
                    with self.assertRaises(ValueError):
                        handoff.calibrate(*evidence)
                    self.assertEqual(handoff.clock_range(), (-10, -10))
            reopened = CollectorHandoff(monitor, 'Primary', 'standby')
            self.assertEqual(reopened.clock_range(), (-10, -10))
            # Further evidence after reopening keeps narrowing.
            self.assertEqual(reopened.calibrate(13, 3, 3), (-10, -10))
            with self.assertRaises(ValueError):
                reopened.calibrate(13, 4, 4)

    def test_constructor_validation_and_reopen_identity(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'old', 'new')
            with self.assertRaises(ValueError):
                CollectorHandoff(monitor, 'new', 'old')
            with self.assertRaises(ValueError):
                CollectorHandoff(monitor, 'old', 'old')
            for bad in ('', 'x' * 33, 'has space', 'café', True, 1, None):
                with self.subTest(bad=bad):
                    with self.assertRaises(ValueError):
                        CollectorHandoff(monitor, bad, 'new')
            wide = Monitor(Path(temp) / 'wide.db',
                           Policy(short=1, long=4097, error_budget_ppm=10_000, multiplier=2))
            with self.assertRaises(ValueError):
                CollectorHandoff(wide, 'old', 'new')
            with self.assertRaises(ValueError):
                CollectorHandoff(monitor.path, 'old', 'new')

    def test_calibrate_argument_validation(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'old', 'new')
            for values in ((True, 0, 1), (0, True, 1), (0, 0, True),
                           (-1, 0, 1), (0, -1, 1), (0, 0, 2 ** 63),
                           (0, 2, 1), (0, 1.0, 1), (0, 1, None)):
                with self.subTest(values=values):
                    with self.assertRaises(ValueError):
                        handoff.calibrate(*values)
            self.assertIsNone(handoff.clock_range())


class SwitchAcceptanceTests(unittest.TestCase):
    def test_mismatch_behind_and_deduplicated_success(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'primary', 'standby')
            handoff.calibrate(12, 2, 3)
            self.assertEqual(handoff.calibrate(15, 4, 5), (-10, -10))

            # Tick 3 on the standby reports one error while the online bucket is
            # clean; both remain healthy but the cut is refused at tick 3.
            rows = [(12, 100, 0), (13, 100, 1), (14, 100, 0), (15, 100, 8)]
            replay = Upstream(rows)
            self.assertEqual(handoff.switch(4, 'mismatch', replay, 4),
                             ('mismatch', 3))
            self.assertEqual(handoff.owner(), 'primary')
            self.assertEqual(replay.acked, 4)       # final result is durable first
            self.assertEqual(handoff.switch(4, 'mismatch', replay, 4), ('mismatch', 3))
            self.assertEqual(replay.reads, [0, 1, 2, 3])  # no reread on retry
            self.assertIsNone(handoff.record('primary', 4, 100, 0))
            self.assertEqual(monitor.evaluate(4).status, 'healthy')

            # A committed bucket past the cut cannot be left uncovered.
            self.assertIsNone(handoff.record('primary', 6, 100, 0))
            cover_four = Upstream([(12, 100, 0), (13, 100, 0), (14, 100, 0),
                                   (15, 100, 8)])
            self.assertEqual(handoff.switch(4, 'behind', cover_four, 4),
                             ('behind', 6))
            self.assertEqual(handoff.owner(), 'primary')

            # Covering the written tick-4 and tick-6 buckets succeeds without
            # counting the already present tick 4 twice.
            covering = Upstream([(12, 100, 0), (13, 100, 0), (14, 100, 0),
                                 (15, 100, 8), (16, 100, 0)])
            self.assertEqual(handoff.switch(4, 'switch', covering, 5),
                             ('switched', 4))
            self.assertEqual(handoff.owner(), 'standby')
            with sqlite3.connect(monitor.path) as db:
                self.assertEqual(db.execute(
                    'SELECT COUNT(*) FROM buckets WHERE tick=4').fetchone()[0], 1)
            opened = monitor.evaluate(6)
            self.assertEqual((opened.short, opened.long),
                             (Window(8, 100, 1), Window(8, 200, 2)))
            self.assertEqual((opened.status, opened.transition), ('burning', 'open'))
            self.assertEqual(monitor.transitions(), ((6, 'open'),))

    def test_prechecks_do_not_touch_the_source(self):
        with TemporaryDirectory() as temp:
            monitor = Monitor(Path(temp) / 'slo.db', POLICY)
            handoff = CollectorHandoff(monitor, 'primary', 'standby')

            class Unreadable:
                def read(self, index):
                    raise AssertionError('precheck must not read the source')

                def ack(self, count):
                    raise AssertionError('precheck must not confirm')
            rows = [(12, 100, 0), (13, 100, 0), (14, 100, 0)]
            # Uncalibrated: allowed to continue under the same id later.
            self.assertEqual(handoff.switch(4, 'early', Unreadable(), 3),
                             ('uncalibrated', None))
            handoff.calibrate(12, 2, 3)
            handoff.calibrate(14, 4, 4)
            self.assertEqual(handoff.clock_range(), (-10, -10))
            self.assertEqual(handoff.switch(4, 'early', Upstream(rows), 3),
                             ('stale', None))     # never evaluated

    def test_pending_capacity_and_already_switched(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'primary', 'standby')
            handoff.calibrate(12, 2, 3)
            handoff.calibrate(15, 4, 5)

            class BrokenRead:
                def read(self, index):
                    raise OSError('upstream paused')

                def ack(self, count):
                    raise AssertionError('nothing was confirmed')
            with self.assertRaises(OSError):
                handoff.switch(4, 'held', BrokenRead(), 4)
            with self.assertRaises(ValueError):
                handoff.switch(5, 'held', BrokenRead(), 4)      # other boundary
            with self.assertRaises(ValueError):
                handoff.switch(4, 'held', BrokenRead(), 3)      # other count
            self.assertEqual(handoff.switch(4, 'other', BrokenRead(), 4),
                             ('pending', None))
            self.assertEqual(handoff.owner(), 'primary')

        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'primary', 'standby')
            handoff.calibrate(12, 2, 3)
            handoff.calibrate(15, 4, 5)
            # Filling the 64 completed-ID slots reports capacity without reads.
            for index in range(64):
                self.assertEqual(
                    handoff.switch(4, 'done-%02d' % index,
                                   Upstream([(12, 100, 0), (13, 100, 0),
                                             (14, 100, 0), (16, 100, 0)]), 4),
                    ('invalid_replay', 3))

            class Unreadable:
                def read(self, index):
                    raise AssertionError('capacity must not read the source')

                def ack(self, count):
                    raise AssertionError('capacity must not confirm')
            self.assertEqual(handoff.switch(4, 'overflow', Unreadable(), 4),
                             ('capacity', None))
            # A completed rejected ID stays retryable with its own result.
            self.assertEqual(handoff.switch(4, 'done-00', Unreadable(), 4),
                             ('invalid_replay', 3))
            self.assertEqual(
                CollectorHandoff(Monitor(monitor.path, POLICY),
                                 'primary', 'standby').switch(
                                    4, 'done-00', Unreadable(), 4),
                ('invalid_replay', 3))

    def test_already_switched_after_success(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'primary', 'standby')
            handoff.calibrate(12, 2, 3)
            handoff.calibrate(14, 4, 4)
            replay = Upstream([(12, 100, 0), (13, 100, 0), (14, 100, 0)])
            self.assertEqual(handoff.switch(4, 'go', replay, 3), ('switched', 4))
            self.assertEqual(handoff.owner(), 'standby')

            class Unreadable:
                def read(self, index):
                    raise AssertionError('no second switch may read')

                def ack(self, count):
                    raise AssertionError('no second switch may confirm')
            self.assertEqual(handoff.switch(4, 'again', Unreadable(), 3),
                             ('already_switched', None))
            # A fresh ID sees the same terminal state.
            self.assertEqual(handoff.switch(4, 'fresh', Unreadable(), 3),
                             ('already_switched', None))
            # The successful ID is still an idempotent success, not a new switch.
            self.assertEqual(handoff.switch(4, 'go', Unreadable(), 3),
                             ('switched', 4))

    def test_partial_ack_failure_resumes_without_rereading(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'primary', 'standby')
            handoff.calibrate(12, 2, 3)
            handoff.calibrate(15, 4, 5)
            rows = [(12, 100, 0), (13, 100, 0), (14, 100, 0), (15, 100, 8)]
            upstream = Upstream(rows)

            class AckFails(Upstream):
                def ack(self, count):
                    Upstream.ack(self, count)
                    if count == 2:
                        raise OSError('confirmation channel stalled')

            failed = AckFails(rows)
            with self.assertRaises(OSError):
                handoff.switch(4, 'partial', failed, 4)
            # Rows 0 and 1 are staged and confirmed; row 0 upstream is gone.
            self.assertEqual(sorted(failed.present), [2, 3])
            self.assertEqual(handoff.owner(), 'primary')

            resumed = Upstream(rows)
            resumed.present = {2, 3}
            self.assertEqual(handoff.switch(4, 'partial', resumed, 4),
                             ('switched', 4))
            self.assertEqual(resumed.reads, [2, 3])
            self.assertEqual(handoff.owner(), 'standby')

    def test_invalid_switch_arguments(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'primary', 'standby')
            handoff.calibrate(12, 2, 3)
            handoff.calibrate(15, 4, 5)
            for boundary in (1, True, -1, 2 ** 63, 1.0, '4', None):
                with self.subTest(boundary=boundary):
                    with self.assertRaises(ValueError):
                        handoff.switch(boundary, 'x', Upstream([(12, 100, 0)] * 3), 3)
            for count in (2, 8193, True, 3.0, '3', None):
                with self.subTest(count=count):
                    with self.assertRaises(ValueError):
                        handoff.switch(4, 'x', Upstream([(12, 100, 0)] * 3), count)
            for bad in ('', 'x' * 33, 'has space', 'café', True, 1, None):
                with self.subTest(bad=bad):
                    with self.assertRaises(ValueError):
                        handoff.switch(4, bad, Upstream([(12, 100, 0)] * 3), 3)
            for broken in (None, object(), type('R', (), {'read': lambda s, i: None})()):
                with self.subTest(broken=broken):
                    with self.assertRaises(ValueError):
                        handoff.switch(4, 'x', broken, 3)

    def test_invalid_replay_and_coverage(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'primary', 'standby')
            handoff.calibrate(12, 2, 3)
            handoff.calibrate(15, 4, 5)
            # A malformed row is reported at its zero-based index.
            replay = Upstream([(12, 100, 0), (13, 100, 0), (13, 100, 0), (15, 100, 8)])
            self.assertEqual(handoff.switch(4, 'bad', replay, 4),
                             ('invalid_replay', 2))
            # Buckets outside [0, 2**63) after translation are invalid too.
            replay = Upstream([(0, 100, 0), (1, 100, 0), (2, 100, 0)])
            self.assertEqual(handoff.switch(4, 'under', replay, 3),
                             ('invalid_replay', 0))
            # Not covering [boundary - 2, boundary) gives coverage.
            replay = Upstream([(11, 100, 0), (12, 100, 0), (13, 100, 0)])
            self.assertEqual(handoff.switch(4, 'short-cover', replay, 3),
                             ('coverage', None))
            # A missing pre-cut bucket is reported with its tick.
            with sqlite3.connect(monitor.path) as db:
                db.execute('DELETE FROM buckets WHERE tick=2')
            replay = Upstream([(12, 100, 0), (13, 100, 0), (14, 100, 0)])
            self.assertEqual(handoff.switch(4, 'gone', replay, 3),
                             ('missing', 2))
            self.assertEqual(handoff.owner(), 'primary')

    def test_record_owner_translation_and_contract(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'primary', 'standby')
            handoff.calibrate(12, 2, 3)
            handoff.calibrate(15, 4, 5)
            self.assertIsNone(handoff.record('primary', 4, 100, 0))
            for source in ('standby', 'other'):
                with self.subTest(source=source):
                    with self.assertRaises(ValueError):
                        handoff.record(source, 14, 100, 0)
            for args in (('primary', True, 0, 0), ('primary', 0, True, 0),
                         ('primary', 0, 0, True), ('primary', -1, 100, 0),
                         ('primary', 0, 100, 101), ('primary', 0, 2 ** 63, 0),
                         (True, 0, 100, 0), ('primary', 0, 100.0, 0)):
                with self.subTest(args=args):
                    with self.assertRaises(ValueError):
                        handoff.record(*args)
            with self.assertRaises(ValueError):
                handoff.record('primary', 0, 100, 0)   # tick 0 is already sealed

            replay = Upstream([(12, 100, 0), (13, 100, 0), (14, 100, 0)])
            self.assertEqual(handoff.switch(4, 'go', replay, 3), ('switched', 4))
            self.assertEqual(handoff.owner(), 'standby')
            # The translated standby tick lands at monitor tick 5.
            self.assertIsNone(handoff.record('standby', 15, 100, 8))
            self.assertEqual(monitor.evaluate(6).status, 'burning')
            with self.assertRaises(ValueError):
                handoff.record('primary', 5, 100, 0)
            with self.assertRaises(ValueError):
                handoff.record('standby', 3, 100, 0)   # tick -7 or sealed
            # A standby tick whose translation is sealed is refused.
            with self.assertRaises(ValueError):
                handoff.record('standby', 5, 100, 0)


class ConcurrentHandoffTests(unittest.TestCase):
    def test_online_work_continues_while_replay_source_stalls(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'primary', 'standby')
            handoff.calibrate(12, 2, 3)
            handoff.calibrate(15, 4, 5)
            upstream = Upstream([(12, 100, 0), (13, 100, 0), (14, 100, 0),
                                 (15, 100, 8)])
            first_waits = threading.Event()
            release = threading.Event()
            outcome = []

            class Waiting:
                def read(self, index):
                    value = upstream.read(index)
                    if index == 1:
                        first_waits.set()
                        release.wait(5)
                    return value

                def ack(self, count):
                    upstream.ack(count)
            worker = threading.Thread(
                target=lambda: outcome.append(
                    handoff.switch(4, 'slow', Waiting(), 4)))
            worker.start()
            self.assertTrue(first_waits.wait(5))
            # Row 0 is already confirmed and deleted upstream; tick 4 is not
            # sealed, so the old collector may still commit it.
            self.assertEqual(sorted(upstream.present), [1, 2, 3])
            started = time.time()
            other = Monitor(monitor.path, POLICY)
            self.assertIsNone(other.record(4, 100, 0))
            self.assertEqual(other.evaluate(4).status, 'healthy')
            self.assertLess(time.time() - started, 1.0)
            release.set()
            worker.join(10)
            self.assertEqual(outcome, [('switched', 4)])
            self.assertEqual(handoff.owner(), 'standby')

    def test_old_collector_advancing_during_read_makes_the_cut_stale(self):
        with TemporaryDirectory() as temp:
            monitor = setup(temp)      # tick 4 stays missing
            handoff = CollectorHandoff(monitor, 'primary', 'standby')
            handoff.calibrate(12, 2, 3)
            handoff.calibrate(15, 4, 5)
            upstream = Upstream([(12, 100, 0), (13, 100, 0), (14, 100, 0),
                                 (15, 100, 8)])
            reading = threading.Event()
            release = threading.Event()
            outcome = []

            class Waiting:
                def read(self, index):
                    value = upstream.read(index)
                    if index == 2:
                        reading.set()
                        release.wait(5)
                    return value

                def ack(self, count):
                    upstream.ack(count)
            worker = threading.Thread(
                target=lambda: outcome.append(
                    handoff.switch(4, 'stale', Waiting(), 4)))
            worker.start()
            self.assertTrue(reading.wait(5))
            started = time.time()
            other = Monitor(monitor.path, POLICY)
            self.assertIsNone(other.record(5, 100, 0))
            assessed = other.evaluate(5)          # tick 4 is still absent
            self.assertEqual(assessed.status, 'unknown')
            self.assertLess(time.time() - started, 1.0)
            release.set()
            worker.join(10)
            self.assertEqual(outcome, [('stale', 5)])
            self.assertEqual(handoff.owner(), 'primary')
            self.assertIsNone(other.record(5, 100, 1))   # the old collector continues

    def test_process_crash_retry_and_full_ack_failure(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            monitor = setup(temp)
            handoff = CollectorHandoff(monitor, 'primary', 'standby')
            handoff.calibrate(12, 2, 3)
            handoff.calibrate(15, 4, 5)
            state = temp / 'upstream.json'
            Upstream([(12, 100, 0), (13, 100, 0), (14, 100, 0), (15, 100, 8)],
                     str(state))

            script = temp / 'handoff_child.py'
            script.write_text(
                'import json, sys, time, os\n'
                'sys.path.insert(0, sys.argv[5])\n'
                'from burn_alert import Monitor, Policy, CollectorHandoff\n'
                'db, state, mode = sys.argv[1], sys.argv[2], sys.argv[3]\n'
                'count, project = int(sys.argv[4]), sys.argv[5]\n'
                'rows = [(12, 100, 0), (13, 100, 0), (14, 100, 0), (15, 100, 8)]\n'
                'class Replay:\n'
                '    def __init__(self):\n'
                '        self.s = json.load(open(state))\n'
                '        self.fail = os.path.exists(state + ".fail")\n'
                '    def save(self):\n'
                '        json.dump(self.s, open(state, "w"))\n'
                '    def read(self, i):\n'
                '        if i not in self.s["present"]:\n'
                '            raise OSError("deleted")\n'
                '        if i == 1 and mode == "stall":\n'
                '            open(state + ".waiting", "w").write("ready")\n'
                '            time.sleep(60)\n'
                '        return rows[i]\n'
                '    def ack(self, n):\n'
                '        if self.fail and n == 4:\n'
                '            self.s["present"] = [x for x in self.s["present"] if x >= n]\n'
                '            self.s["acked"] = max(self.s["acked"], n)\n'
                '            self.save(); os.remove(state + ".fail")\n'
                '            raise OSError("full ack failed after deletion")\n'
                '        self.s["acked"] = max(self.s["acked"], n)\n'
                '        self.s["present"] = [x for x in self.s["present"] if x >= n]\n'
                '        self.save()\n'
                'm = Monitor(db, Policy(1, 2, 10000, 2))\n'
                'h = CollectorHandoff(m, "primary", "standby")\n'
                'print(repr(h.switch(4, "replay", Replay(), count)))\n')
            waiting = state.with_name(state.name + '.waiting')
            first = subprocess.Popen(
                [sys.executable, '-B', str(script), str(monitor.path), str(state),
                 'stall', '4', str(PROJECT)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                deadline = time.time() + 15
                while not waiting.exists():
                    if first.poll() is not None or time.time() > deadline:
                        raise AssertionError('handoff child did not stall')
                    time.sleep(0.02)
                self.assertNotIn(0, json.loads(state.read_text())['present'])
                started = time.time()
                other = Monitor(monitor.path, POLICY)
                self.assertIsNone(other.record(4, 100, 0))
                self.assertEqual(other.evaluate(4).status, 'healthy')
                self.assertLess(time.time() - started, 1.0)
                self.assertEqual(CollectorHandoff(other, 'primary', 'standby').owner(),
                                 'primary')
            finally:
                first.kill()
                first.wait(timeout=10)
                first.stdout.close()
                first.stderr.close()
            self.assertEqual(json.loads(state.read_text())['present'], [1, 2, 3])

            # The same id continues from row 1; the confirmed row 0 is gone.
            state.with_name(state.name + '.fail').write_text('fail')
            resumed = run_child(script, monitor.path, state, 'resume', 4, PROJECT,
                                expect_error=True)
            self.assertNotEqual(resumed.returncode, 0)
            self.assertIn('OSError', resumed.stderr)
            self.assertEqual(json.loads(state.read_text())['present'], [])

            reopened = CollectorHandoff(Monitor(monitor.path, POLICY),
                                        'primary', 'standby')
            self.assertEqual(reopened.owner(), 'standby')
            self.assertEqual(monitor.release_evidence()[0], 4)
            # The retry only repeats the full-batch acknowledgement: the rows
            # are gone, yet the switch result is already durable.
            retried = Upstream([(12, 100, 0), (13, 100, 0), (14, 100, 0),
                                (15, 100, 8)], str(state))
            self.assertEqual(retried.reads, [])
            self.assertEqual(reopened.switch(4, 'replay', retried, 4),
                             ('switched', 4))
            self.assertEqual(retried.reads, [])
            self.assertEqual(retried.acked, 4)

            # The retired collector may not write an unsealed bucket.
            with self.assertRaises(ValueError):
                reopened.record('primary', 4, 100, 1)
            opened = monitor.evaluate(6)
            self.assertEqual((opened.short, opened.long),
                             (Window(8, 100, 1), Window(8, 200, 2)))
            self.assertEqual((opened.status, opened.transition, opened.active),
                             ('burning', 'open', True))
            self.assertEqual(monitor.release_evidence()[3], 'burning')
            self.assertEqual(monitor.transitions(), ((6, 'open'),))
            notification = monitor.poll('pager')
            self.assertEqual(notification, (1, (('add', 6, 'open'),)))
            self.assertIsNone(monitor.ack('pager', 1))
            self.assertIsNone(monitor.poll('pager'))


if __name__ == '__main__':
    unittest.main()
