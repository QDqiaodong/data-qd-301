"""Acceptance tests for multi-target release admission and error-budget occupancy."""
import sqlite3
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from burn_alert import Monitor, Policy, ReleaseGate, Window

POLICY = Policy(short=2, long=4, error_budget_ppm=10_000, multiplier=3)


def healthy_monitor(path, boundary=4, requests=100, errors=0):
    monitor = Monitor(path, POLICY)
    for tick in range(boundary):
        monitor.record(tick, requests, errors)
    monitor.evaluate(boundary)
    return monitor


def unknown_monitor(path, boundary=4):
    """A monitor whose latest boundary is unknown because one bucket is absent."""
    monitor = Monitor(path, POLICY)
    for tick in range(boundary - 1):
        monitor.record(tick, 100, 0)
    assessment = monitor.evaluate(boundary)
    assert assessment.status == 'unknown'
    return monitor


class EvidenceTests(unittest.TestCase):
    def test_never_evaluated_and_read_only(self):
        with TemporaryDirectory() as temp:
            monitor = Monitor(Path(temp) / 'slo.db', POLICY)
            self.assertEqual(monitor.release_evidence(), (None, None, None, 'unknown'))
            healthy_monitor(Path(temp) / 'other.db')
            with sqlite3.connect(Path(temp) / 'slo.db') as db:
                db.execute('CREATE TABLE probe (x INTEGER)')  # database is untouched otherwise

    def test_evidence_uses_windows_and_keeps_unknown_status(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = Monitor(path, POLICY)
            for tick, errors in ((0, 0), (1, 0), (2, 6), (3, 6)):
                monitor.record(tick, 100, errors)
            opened = monitor.evaluate(4)
            boundary, short, long, status = monitor.release_evidence()
            self.assertEqual((boundary, status), (4, 'burning'))
            self.assertEqual((short, long), (opened.short, opened.long))
            self.assertEqual(short, Window(12, 200, 2))
            self.assertEqual(long, Window(12, 400, 4))

            missing = monitor.evaluate(5)
            self.assertTrue(missing.active)  # retained alert flag
            boundary, short, long, status = monitor.release_evidence()
            self.assertEqual((boundary, status), (5, 'unknown'))
            self.assertIsInstance(short, Window)
            self.assertIsInstance(long, Window)

            with sqlite3.connect(path) as db:
                history = db.execute('SELECT COUNT(*) FROM history').fetchone()[0]
                transitions = db.execute('SELECT COUNT(*) FROM transitions').fetchone()[0]
            for _ in range(3):
                monitor.release_evidence()
            with sqlite3.connect(path) as db:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM history').fetchone()[0], history)
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM transitions').fetchone()[0], transitions)

    def test_evidence_reflects_committed_bucket_changes(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = healthy_monitor(path)
            self.assertEqual(monitor.release_evidence()[3], 'healthy')
            # A second connection replaces a committed bucket; evidence follows the new view.
            with sqlite3.connect(path) as db:
                db.execute("UPDATE buckets SET errors='6' WHERE tick=2")
                db.execute("UPDATE buckets SET errors='6' WHERE tick=3")
            reopened = Monitor(path, POLICY)
            self.assertEqual(reopened.release_evidence()[3], 'burning')


class AdmissionTests(unittest.TestCase):
    def test_unknown_target_blocked_but_healthy_budget_remains_usable(self):
        with TemporaryDirectory() as temp:
            blue = healthy_monitor(Path(temp) / 'blue.db')
            green = unknown_monitor(Path(temp) / 'green.db')
            gate = ReleaseGate(Path(temp) / 'gate.db', {'blue': blue, 'green': green})

            decision = gate.begin('rollout', 4, {'blue': 1, 'green': 1})
            self.assertEqual(decision, ('blocked', (('green', 'unknown'),)))
            # The blocked change reserved nothing: blue still holds its full five-unit headroom.
            self.assertEqual(gate.begin('blue-only', 4, {'blue': 5}), ('granted', ()))

    def test_burning_evidence_blocks_with_its_own_reason(self):
        with TemporaryDirectory() as temp:
            blue = Monitor(Path(temp) / 'blue.db', POLICY)
            for tick, errors in ((0, 0), (1, 0), (2, 6), (3, 6)):
                blue.record(tick, 100, errors)
            blue.evaluate(4)
            gate = ReleaseGate(Path(temp) / 'gate.db', {'blue': blue})
            self.assertEqual(gate.begin('fire', 4, {'blue': 1}),
                             ('blocked', (('blue', 'burning'),)))

    def test_short_window_threshold_equality_then_release_after_finish(self):
        with TemporaryDirectory() as temp:
            blue = healthy_monitor(Path(temp) / 'blue.db')
            gate = ReleaseGate(Path(temp) / 'gate.db', {'blue': blue})
            # Short threshold at 200 requests is six errors; equality is insufficient.
            self.assertEqual(gate.begin('holder', 4, {'blue': 2}), ('granted', ()))
            self.assertEqual(gate.begin('newcomer', 4, {'blue': 4}),
                             ('blocked', (('blue', 'short_budget'),)))
            self.assertIsNone(gate.finish('holder'))
            self.assertEqual(gate.begin('newcomer', 4, {'blue': 4}), ('granted', ()))
            # One unit over the five-unit headroom is still rejected.
            self.assertEqual(gate.begin('extra', 4, {'blue': 2}),
                             ('blocked', (('blue', 'short_budget'),)))

    def test_long_window_threshold_reports_long_budget(self):
        with TemporaryDirectory() as temp:
            # Short window (ticks 2-3) has no errors; the long window holds eleven
            # errors in tick 0, one below its twelve-error threshold.
            target = Monitor(Path(temp) / 'target.db', POLICY)
            target.record(0, 100, 11)
            for tick in (1, 2, 3):
                target.record(tick, 100, 0)
            self.assertEqual(target.evaluate(4).status, 'healthy')
            gate = ReleaseGate(Path(temp) / 'gate.db', {'target': target})
            self.assertEqual(gate.begin('change', 4, {'target': 1}),
                             ('blocked', (('target', 'long_budget'),)))
            # The short window alone would have accepted the claim.
            evidence = target.release_evidence()
            self.assertEqual(evidence[1].errors, 0)

    def test_stale_boundary_is_the_first_failure_reason(self):
        with TemporaryDirectory() as temp:
            blue = healthy_monitor(Path(temp) / 'blue.db', boundary=4)
            for tick in range(4, 8):
                blue.record(tick, 100, 0)
            blue.evaluate(8)
            gate = ReleaseGate(Path(temp) / 'gate.db', {'blue': blue})
            self.assertEqual(gate.begin('late', 4, {'blue': 1}),
                             ('blocked', (('blue', 'stale'),)))

    def test_retry_finish_and_modification_of_used_ids(self):
        with TemporaryDirectory() as temp:
            blue = healthy_monitor(Path(temp) / 'blue.db')
            green = healthy_monitor(Path(temp) / 'green.db')
            path = Path(temp) / 'gate.db'
            gate = ReleaseGate(path, {'blue': blue, 'green': green})
            request = {'blue': 1, 'green': 2}
            self.assertEqual(gate.begin('change-1', 4, request), ('granted', ()))
            self.assertEqual(gate.begin('change-1', 4, request), ('granted', ()))
            with self.assertRaises(ValueError):
                gate.begin('change-1', 5, request)
            with self.assertRaises(ValueError):
                gate.begin('change-1', 4, {'blue': 1})
            self.assertIsNone(gate.finish('change-1'))
            self.assertEqual(gate.begin('change-1', 4, request), ('finished', ()))
            with self.assertRaises(ValueError):
                gate.finish('unknown-id')

            reopened = ReleaseGate(path, {'green': green, 'blue': blue})
            self.assertEqual(reopened.begin('change-1', 4, request), ('finished', ()))
            # A still-active change keeps billing across reopen.
            self.assertEqual(reopened.begin('change-2', 4, {'blue': 3}), ('granted', ()))
            again = ReleaseGate(path, {'blue': blue, 'green': green})
            self.assertEqual(again.begin('change-3', 4, {'blue': 3}),
                             ('blocked', (('blue', 'short_budget'),)))
            self.assertIsNone(again.finish('change-2'))
            self.assertEqual(again.begin('change-3', 4, {'blue': 3}), ('granted', ()))

    def test_blocked_change_leaves_no_record_and_can_take_the_id(self):
        with TemporaryDirectory() as temp:
            blue = healthy_monitor(Path(temp) / 'blue.db')
            gate = ReleaseGate(Path(temp) / 'gate.db', {'blue': blue})
            self.assertEqual(gate.begin('same', 4, {'blue': 99}),
                             ('blocked', (('blue', 'short_budget'),)))
            with self.assertRaises(ValueError):
                gate.finish('same')
            self.assertEqual(gate.begin('same', 4, {'blue': 1}), ('granted', ()))

    def test_capacity_limits(self):
        with TemporaryDirectory() as temp:
            # A large request volume keeps every unit claim within the budget so
            # the 64-change occupancy cap, not the short window, binds first.
            blue = healthy_monitor(Path(temp) / 'blue.db', requests=10 ** 9)
            gate_path = Path(temp) / 'gate.db'
            gate = ReleaseGate(gate_path, {'blue': blue})
            for index in range(64):
                self.assertEqual(gate.begin('active-%02d' % index, 4, {'blue': 1}),
                                 ('granted', ()))
            self.assertEqual(gate.begin('overflow', 4, {'blue': 1}), ('capacity', ()))
            gate.finish('active-00')
            self.assertEqual(gate.begin('overflow', 4, {'blue': 1}), ('granted', ()))
            for index in range(1, 64):
                gate.finish('active-%02d' % index)
            gate.finish('overflow')

            with sqlite3.connect(gate_path) as db:
                db.executemany('INSERT INTO changes VALUES (?,4,1)',
                               (('old-%04d' % index,) for index in range(4096 - 65)))
            self.assertEqual(gate.begin('history-full', 4, {'blue': 1}), ('capacity', ()))

    def test_exact_integer_math_beyond_signed_sqlite_range(self):
        with TemporaryDirectory() as temp:
            per_bucket = 2 ** 62                      # each bucket still fits int63
            target = Monitor(Path(temp) / 'target.db', POLICY)
            for tick in range(4):
                target.record(tick, per_bucket, 0)
            assessment = target.evaluate(4)
            # Window sums cross the SQLite signed-integer boundary; the long window
            # reaches 2**64 even though no individual bucket does.
            self.assertEqual(assessment.short.requests, 2 ** 63)
            self.assertEqual(assessment.long.requests, 2 ** 64)
            rhs_short = 30_000 * assessment.short.requests
            rhs_long = 30_000 * assessment.long.requests
            self.assertGreater(rhs_short, 2 ** 63 - 1)
            self.assertGreater(rhs_long, 2 ** 64 - 1)

            gate = ReleaseGate(Path(temp) / 'gate.db', {'target': target})
            # Sixty-two parallel text-stored claims are summed in Python, never by
            # SQLite, while admission compares against the over-int64 request product.
            # Two slots stay free for the exact-headroom and over-threshold attempts.
            claim = (rhs_short // 1_000_000) // 128
            occupancy = 0
            for index in range(62):
                self.assertEqual(
                    gate.begin('parallel-%02d' % index, 4, {'target': claim}),
                    ('granted', ()))
                occupancy += claim
            exact_headroom = (rhs_short - occupancy * 1_000_000 - 1) // 1_000_000
            self.assertGreater(exact_headroom, 0)
            self.assertLess((occupancy + exact_headroom) * 1_000_000, rhs_short)
            self.assertEqual(gate.begin('exact', 4, {'target': exact_headroom}),
                             ('granted', ()))
            # Keep the exact-headroom change active: one more error must now fail.
            self.assertGreaterEqual(
                (occupancy + exact_headroom + 1) * 1_000_000, rhs_short)
            self.assertEqual(gate.begin('over', 4, {'target': 1}),
                             ('blocked', (('target', 'short_budget'),)))
            gate.finish('exact')

    def test_input_validation(self):
        with TemporaryDirectory() as temp:
            blue = healthy_monitor(Path(temp) / 'blue.db')
            gate = ReleaseGate(Path(temp) / 'gate.db', {'blue': blue})
            for change_id in ('', 'x' * 33, 'has space', 'café', True, 1, None):
                with self.subTest(change_id=change_id):
                    with self.assertRaises(ValueError):
                        gate.begin(change_id, 4, {'blue': 1})
            for boundary in (-1, 2 ** 63, True, 1.0, '4', None):
                with self.subTest(boundary=boundary):
                    with self.assertRaises(ValueError):
                        gate.begin('change', boundary, {'blue': 1})
            for claims in ({}, {'blue': 0}, {'blue': 2 ** 63}, {'blue': True},
                           {'blue': 1.0}, {'unknown': 1}, {'blue': '1'}, None, []):
                with self.subTest(claims=claims):
                    with self.assertRaises(ValueError):
                        gate.begin('change', 4, claims)
            with self.assertRaises(ValueError):
                gate.finish(True)
            with self.assertRaises(ValueError):
                ReleaseGate(Path(temp) / 'blue.db', {'blue': blue})

    def test_gate_constructor_identity_and_policy_width(self):
        with TemporaryDirectory() as temp:
            first = healthy_monitor(Path(temp) / 'a.db')
            second = healthy_monitor(Path(temp) / 'b.db')
            other_policy = Monitor(
                Path(temp) / 'c.db',
                Policy(short=2, long=4, error_budget_ppm=20_000, multiplier=3))
            wide = Monitor(Path(temp) / 'wide.db',
                           Policy(short=8, long=4097, error_budget_ppm=10_000, multiplier=3))
            gate_path = Path(temp) / 'gate.db'
            ReleaseGate(gate_path, {'blue': first, 'green': second})
            ReleaseGate(gate_path, {'green': second, 'blue': first})
            with self.assertRaises(ValueError):
                ReleaseGate(gate_path, {'blue': other_policy, 'green': second})
            with self.assertRaises(ValueError):
                ReleaseGate(gate_path, {'blue': first})
            with self.assertRaises(ValueError):
                ReleaseGate(Path(temp) / 'wide-gate.db', {'wide': wide})


class ConcurrencyTests(unittest.TestCase):
    def test_external_write_locks(self):
        with TemporaryDirectory() as temp:
            blue = healthy_monitor(Path(temp) / 'blue.db')
            green = healthy_monitor(Path(temp) / 'green.db')
            gate = ReleaseGate(Path(temp) / 'gate.db',
                               {'blue': blue, 'green': green})

            gate_lock = sqlite3.connect(Path(temp) / 'gate.db')
            gate_lock.execute('PRAGMA journal_mode=WAL')
            gate_lock.execute('BEGIN IMMEDIATE')
            started = time.time()
            self.assertEqual(gate.begin('locked-gate', 4, {'blue': 1}), ('busy', ()))
            self.assertLess(time.time() - started, 1.0)
            gate_lock.rollback()
            gate_lock.close()
            self.assertEqual(gate.begin('locked-gate', 4, {'blue': 1}), ('granted', ()))
            gate.finish('locked-gate')

            blue_lock = sqlite3.connect(Path(temp) / 'blue.db')
            blue_lock.execute('PRAGMA journal_mode=WAL')
            blue_lock.execute('BEGIN IMMEDIATE')
            started = time.time()
            self.assertEqual(gate.begin('locked-blue', 4, {'blue': 1}), ('granted', ()))
            self.assertLess(time.time() - started, 1.0)
            blue_lock.rollback()
            blue_lock.close()
            gate.finish('locked-blue')

            green_lock = sqlite3.connect(Path(temp) / 'green.db')
            green_lock.execute('PRAGMA journal_mode=WAL')
            green_lock.execute('BEGIN IMMEDIATE')
            started = time.time()
            self.assertEqual(gate.begin('blue-only', 4, {'blue': 1}), ('granted', ()))
            self.assertLess(time.time() - started, 1.0)
            green_lock.rollback()
            green_lock.close()

    def test_parallel_publishers_cannot_double_spend(self):
        with TemporaryDirectory() as temp:
            blue = healthy_monitor(Path(temp) / 'blue.db')
            sources = {'blue': blue}
            gate_path = Path(temp) / 'gate.db'
            first = ReleaseGate(gate_path, sources)
            second = ReleaseGate(gate_path, sources)
            results = []
            release = threading.Event()

            def publish(gate, change_id):
                release.wait(5)
                results.append((change_id, gate.begin(change_id, 4, {'blue': 3})))

            threads = [threading.Thread(target=publish, args=(first, 'one')),
                       Thread(target=publish, args=(second, 'two'))]
            for thread in threads:
                thread.start()
            release.set()
            for thread in threads:
                thread.join(5)
            self.assertEqual(sorted(decision for _, (decision, _) in results),
                             ['busy', 'granted'])
            winner_id = next(change_id for change_id, (decision, _) in results
                             if decision == 'granted')
            loser = second if winner_id == 'one' else first
            loser_id = 'two' if winner_id == 'one' else 'one'
            # Three of five headroom units are now held; another three fail the short window.
            self.assertEqual(loser.begin(loser_id, 4, {'blue': 3}),
                             ('blocked', (('blue', 'short_budget'),)))

    def test_interleaved_evidence_never_forms_a_phantom_admission(self):
        with TemporaryDirectory() as temp:
            blue = Monitor(Path(temp) / 'blue.db', POLICY)
            green = Monitor(Path(temp) / 'green.db', POLICY)
            for tick in range(5):
                blue.record(tick, 100, 0)
            for tick in range(4):
                green.record(tick, 100, 0)
            blue.evaluate(5)
            green.evaluate(4)

            blue_seen = threading.Event()
            allow_blue = threading.Event()
            green_seen = threading.Event()
            allow_green = threading.Event()
            advances_done = threading.Event()

            class InstrumentedGate(ReleaseGate):
                def _observe(self, name, db):
                    if name == 'blue':
                        blue_seen.set()
                        allow_blue.wait(5)
                    else:
                        green_seen.set()
                        allow_green.wait(5)

            gate = InstrumentedGate(
                Path(temp) / 'gate.db', {'blue': blue, 'green': green})

            def advance():
                blue_seen.wait(5)
                blue.record(5, 100, 0)
                blue.evaluate(6)               # blue leaves boundary 5 first
                allow_blue.set()
                green_seen.wait(5)
                green.record(4, 100, 0)
                green.evaluate(5)              # green reaches boundary 5 only afterwards
                allow_green.set()
                advances_done.set()

            worker = threading.Thread(target=advance)
            worker.start()
            decision = gate.begin('rollout', 5, {'blue': 1, 'green': 1})
            worker.join(5)
            self.assertTrue(advances_done.is_set())
            self.assertIn(decision[0], ('busy', 'blocked'))
            self.assertNotEqual(decision, ('granted', ()))

            green.record(5, 100, 0)
            green.evaluate(6)
            self.assertEqual(gate.begin('rollout', 5, {'blue': 1, 'green': 1})[0], 'blocked')
            self.assertEqual(gate.begin('rollout', 6, {'blue': 1, 'green': 1}),
                             ('granted', ()))


if __name__ == '__main__':
    unittest.main()
