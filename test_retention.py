"""Acceptance tests for rolling raw-bucket retention and on-duty cases."""
import json
import sqlite3
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from burn_alert import Monitor, Policy

PROJECT = Path(__file__).resolve().parent
POLICY = Policy(short=1, long=3, error_budget_ppm=10_000, multiplier=2)


def run_child(script, *args, timeout=30):
    result = subprocess.run([sys.executable, '-B', str(script), *map(str, args)],
                            capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise AssertionError(result.stderr)
    return json.loads(result.stdout)


def run_script(script, *args, timeout=30):
    result = subprocess.run([sys.executable, '-B', str(script), *map(str, args)],
                            capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise AssertionError(result.stderr)
    return result.stdout


def build(path, *, fill_six_through_eight=True):
    """The shared acceptance scenario up to boundary 9."""
    monitor = Monitor(path, POLICY)
    for tick, errors in ((0, 0), (1, 0), (2, 8)):
        monitor.record(tick, 100, errors)
    opened = monitor.evaluate(3)
    assert opened.transition == 'open', opened
    # Ticks 3 and 5 stay missing; 4, 6, 7, 8 are healthy except tick 8.
    monitor.record(4, 100, 0)
    if fill_six_through_eight:
        for tick in (6, 7):
            monitor.record(tick, 100, 0)
        monitor.record(8, 100, 8)
    return monitor


def evaluate_through(monitor, start, stop):
    for boundary in range(start, stop + 1):
        monitor.evaluate(boundary)


class RetentionAcceptanceTests(unittest.TestCase):
    def test_scenario_anchor_cases_and_delivery(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = build(path)
            evaluate_through(monitor, 4, 9)
            # open@3 online; the corrected resolve@4/reopen@9 live only in the
            # correction-aware notification set.
            self.assertEqual(monitor.transitions(), ((3, 'open'),))
            self.assertEqual(monitor.poll('pager'), (1, (('add', 3, 'open'),)))
            self.assertIsNone(monitor.ack('pager', 1))

            # First case sees tick 3 as missing; then report it and capture again.
            first = monitor.capture(0, 6)
            self.assertEqual(monitor.backfill('r3', iter([(3, 100, 0)])), 1)
            second = monitor.capture(0, 6)
            self.assertEqual((first, second), (1, 2))
            self.assertEqual(monitor.evidence_page(first, 0),
                             (None, ((0, 100, 0), (1, 100, 0), (2, 100, 8),
                                     (3, None, None), (4, 100, 0), (5, None, None))))
            self.assertEqual(monitor.evidence_page(second, 0),
                             (None, ((0, 100, 0), (1, 100, 0), (2, 100, 8),
                                     (3, 100, 0), (4, 100, 0), (5, None, None))))

            self.assertEqual(monitor.compact(4), 1)          # 4 - long(3)
            self.assertEqual(monitor.compact(4), 1)          # idempotent retry
            with self.assertRaises(ValueError):
                monitor.capture(0, 6)                        # below the floor
            with self.assertRaises(ValueError):
                monitor.compact(3)                           # earlier anchor
            with self.assertRaises(ValueError):
                monitor.compact(2)                           # never evaluated
            for error in (True, -1, 2 ** 63, 1.0, '4'):
                with self.assertRaises(ValueError):
                    monitor.compact(error)
            # The raw bucket that overlaps the retired interval is gone; the
            # resident cases still read their private snapshots.
            with sqlite3.connect(path) as db:
                self.assertIsNone(db.execute('SELECT 1 FROM buckets WHERE tick=0').fetchone())
            self.assertEqual(monitor.evidence_page(first, 0)[1][3], (3, None, None))
            self.assertEqual(monitor.evidence_page(second, 0)[1][3], (3, 100, 0))

            # A second anchor after reporting tick 5 is 8 -> floor 5.
            self.assertEqual(monitor.backfill('r5', iter([(5, 100, 0)])), 1)
            self.assertEqual(monitor.compact(8), 5)
            with self.assertRaises(ValueError):
                monitor.capture(4, 6)

            # A page process may exit between pages; another resumes from the
            # saved (case_id, next_start) without any open transaction.
            pager = Path(temp) / 'pager.py'
            pager.write_text(
                'import json, sys\n'
                'sys.path.insert(0, sys.argv[4])\n'
                'from burn_alert import Monitor, Policy\n'
                'm = Monitor(sys.argv[1], Policy(1, 3, 10000, 2))\n'
                'nxt, rows = m.evidence_page(int(sys.argv[2]), int(sys.argv[3]), 2)\n'
                'print(json.dumps([nxt, rows]))\n')
            first_page = run_child(pager, path, first, 0, PROJECT)
            self.assertEqual(first_page[0], 2)
            self.assertEqual(first_page[1], [[0, 100, 0], [1, 100, 0]])
            resumed = run_child(pager, path, first, first_page[0], PROJECT)
            self.assertEqual(resumed[0], 4)
            self.assertEqual(resumed[1], [[2, 100, 8], [3, None, None]])
            reread = run_child(pager, path, first, 3, PROJECT)
            self.assertEqual(reread[0], 5)
            self.assertEqual(reread[1], [[3, None, None], [4, 100, 0]])
            # Asking at ``stop`` is the natural end.
            self.assertEqual(monitor.evidence_page(first, 6), (None, ()))
            for bad in (-1, 7, 8):
                with self.assertRaises(ValueError):
                    monitor.evidence_page(first, bad)
            for bad_limit in (0, 129, True, 1.0):
                with self.assertRaises(ValueError):
                    monitor.evidence_page(first, 0, bad_limit)

            # Release one case; the other overlapping case still reads.
            self.assertIsNone(monitor.release_capture(first))
            self.assertIsNone(monitor.release_capture(first))
            with self.assertRaises(ValueError):
                monitor.evidence_page(first, 0)
            self.assertEqual(monitor.evidence_page(second, 0)[1][3], (3, 100, 0))
            self.assertEqual(monitor.compact(8), 5)          # retry reclaims
            # A released id is never reused; a later case gets a fresh number.
            third = monitor.capture(5, 7)
            self.assertEqual(third, 3)

    def test_anchor_freezes_corrections_and_keeps_history(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = build(path)
            evaluate_through(monitor, 4, 9)
            # The online log has only open@3; the pager already holds that batch.
            self.assertEqual(monitor.transitions(), ((3, 'open'),))
            self.assertEqual(monitor.poll('pager'), (1, (('add', 3, 'open'),)))

            # Reporting the healthy tick 3 (still correctable) corrects the
            # history to resolve@4 then open@9, but not the online log.
            self.assertEqual(monitor.backfill('r3', iter([(3, 100, 0)])), 1)
            self.assertEqual(monitor.transitions(), ((3, 'open'),))
            corrected_active = monitor.evaluate(9)
            self.assertTrue(corrected_active.active)
            anchor_active = monitor.release_evidence()
            self.assertEqual(anchor_active[3], 'burning')
            # A fresh consumer sees the whole corrected sequence.
            self.assertEqual(monitor.poll('fresh'),
                             (1, (('add', 3, 'open'), ('add', 4, 'resolve'),
                                   ('add', 9, 'open'))))
            self.assertIsNone(monitor.ack('fresh', 1))

            # A replayed receipt returns its first count without reading the source.
            class _Unreadable:
                def __iter__(self):
                    raise AssertionError('successful receipt must not read the source')

            self.assertEqual(monitor.backfill('r3', _Unreadable()), 1)

            before = monitor.release_evidence()
            self.assertEqual(monitor.compact(4), 1)
            # Compaction never moves the latest evaluation boundary.
            self.assertEqual(monitor.release_evidence(), before)
            # Ticks at or before the anchor are frozen.
            with self.assertRaisesRegex(ValueError, 'range'):
                monitor.backfill('old', iter([(2, 100, 99)]))
            # The anchor's activity bit comes from the corrected history (resolve@4).
            with monitor._db() as db:
                anchor = db.execute(
                    'SELECT boundary, active FROM anchor').fetchone()
                expected = tuple(db.execute(
                    'SELECT boundary, action FROM expected ORDER BY boundary'))
            self.assertEqual(anchor, (4, 0))
            self.assertEqual(expected, ((3, 'open'), (4, 'resolve'), (9, 'open')))

            # Still-correctable tick 5 then a new anchor at 8.
            self.assertEqual(monitor.backfill('r5', iter([(5, 100, 0)])), 1)
            self.assertEqual(monitor.compact(8), 5)
            with self.assertRaisesRegex(ValueError, 'range'):
                monitor.backfill('tick5', iter([(5, 100, 1)]))

            # Advance to boundary 11; ticks 9 and 10 stay missing.
            self.assertEqual(monitor.evaluate(10).status, 'unknown')
            self.assertEqual(monitor.evaluate(11).status, 'unknown')
            before_11 = monitor.release_evidence()
            self.assertEqual(before_11[0], 11)
            self.assertEqual(monitor.compact(11), 8)
            with_anchor = monitor.release_evidence()
            self.assertEqual(with_anchor, before_11)
            with self.assertRaisesRegex(ValueError, 'range'):
                monitor.backfill('tick10', iter([(10, 100, 1)]))

            # The already-held batch is unchanged; after ack the pager receives
            # exactly resolve@4 and open@9, with no resolve@5.
            self.assertEqual(monitor.poll('pager', limit=7), (1, (('add', 3, 'open'),)))
            self.assertIsNone(monitor.ack('pager', 1))
            self.assertEqual(monitor.poll('pager'),
                             (2, (('add', 4, 'resolve'), ('add', 9, 'open'))))




    def test_release_evidence_stable_across_compaction(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = build(path)
            evaluate_through(monitor, 4, 9)
            ev = monitor.release_evidence()
            self.assertEqual(monitor.compact(4), 1)
            self.assertEqual(monitor.release_evidence(), ev)
            monitor.evaluate(10)
            monitor.evaluate(11)
            before = monitor.release_evidence()
            floor = monitor.compact(8)
            self.assertEqual(floor, 5)
            self.assertEqual(monitor.release_evidence(), before)
            # Ticks 9 and 10 stay missing through all of this.
            with sqlite3.connect(path) as db:
                missing = sorted(row[0] for row in
                                 db.execute('SELECT tick FROM buckets WHERE tick IN (9,10)'))
            self.assertEqual(missing, [])


class StorageReuseTests(unittest.TestCase):
    def test_rolling_retention_reuses_space(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            db = temp / 'slo.db'

            def total_size():
                return sum(path.stat().st_size for path in temp.iterdir()
                           if path.is_file())

            setup = temp / 'setup.py'
            setup.write_text(
                'import sys\n'
                'sys.path.insert(0, sys.argv[2])\n'
                'from burn_alert import Monitor, Policy\n'
                'm = Monitor(sys.argv[1], Policy(1, 3, 10000, 2))\n'
                'm.evaluate(65536)\n'
                'm.backfill("bulk", ((t, 2**60 + t, 0) for t in range(65536)))\n')
            run_script(setup, db, PROJECT, timeout=120)
            baseline = total_size()

            resident_script = temp / 'resident.py'
            resident_script.write_text(
                'import json, sys\n'
                'sys.path.insert(0, sys.argv[2])\n'
                'from burn_alert import Monitor, Policy\n'
                'm = Monitor(sys.argv[1], Policy(1, 3, 10000, 2))\n'
                'print(json.dumps(m.capture(0, 8192)))\n')
            resident = run_child(resident_script, db, PROJECT, timeout=120)
            after_resident = total_size()
            self.assertLessEqual(after_resident - baseline, 1.5 * 1024 * 1024)

            rounds = temp / 'rounds.py'
            rounds.write_text(
                'import json, sys\n'
                'sys.path.insert(0, sys.argv[3])\n'
                'from burn_alert import Monitor, Policy\n'
                'm = Monitor(sys.argv[1], Policy(1, 3, 10000, 2))\n'
                'resident = int(sys.argv[2])\n'
                'floors = [m.compact(65536)]\n'
                'case_ids = []\n'
                'for round_index in range(24):\n'
                '    previous = 65536 + round_index * 8192\n'
                '    boundary = previous + 8192\n'
                '    m.evaluate(boundary)\n'
                '    m.backfill("round-%d" % round_index,\n'
                '               ((t, 2**60 + t, 0) for t in range(previous, boundary)))\n'
                '    case_ids.append(m.capture(previous, boundary))\n'
                '    floors.append(m.compact(boundary))\n'
                '    m.release_capture(case_ids[-1])\n'
                'page = m.evidence_page(resident, 0, 3)\n'
                'print(json.dumps({"floors": floors, "cases": case_ids,\n'
                '                  "page": page}))\n')
            outcome = run_child(rounds, db, resident, PROJECT, timeout=600)
            self.assertEqual(outcome['floors'][0], 65533)
            self.assertEqual(outcome['floors'][-1], 24 * 8192 + 65536 - 3)
            self.assertEqual(outcome['cases'][0], 2)
            self.assertEqual(outcome['cases'][-1], 25)
            # The resident case still reads its earliest captured page.
            self.assertEqual(outcome['page'][0], 3)
            self.assertEqual(outcome['page'][1],
                             [[0, 2 ** 60, 0], [1, 2 ** 60 + 1, 0], [2, 2 ** 60 + 2, 0]])

            final = total_size()
            self.assertLessEqual(final - baseline, 2.5 * 1024 * 1024)
            print('storage: baseline=%d resident=%d final=%d delta=%d'
                  % (baseline, after_resident, final, final - baseline))


    def test_validation_and_capacity_leave_state_unchanged(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = build(path)
            evaluate_through(monitor, 4, 9)
            self.assertEqual(monitor.poll('pager'), (1, (('add', 3, 'open'),)))
            self.assertIsNone(monitor.ack('pager', 1))
            cases_before = monitor.capture(0, 2)
            self.assertEqual(cases_before, 1)
            monitor.capture(4, 6)                              # second resident case
            # Capacity: a third resident case is rejected before allocating an id.
            with self.assertRaisesRegex(ValueError, 'cases'):
                monitor.capture(6, 8)
            # Bad arguments are rejected, and the retained state is unchanged.
            for start, stop in ((0, 0), (2, 1), (True, 3), (0, 2 ** 63),
                                (-1, 4), (0, 9)):
                with self.subTest(start=start, stop=stop):
                    with self.assertRaises(ValueError):
                        monitor.capture(start, stop)
            for bad_case in (True, 0, 3, 2 ** 63, 1.0):
                with self.assertRaises(ValueError):
                    monitor.evidence_page(bad_case, 0)
                with self.assertRaises(ValueError):
                    monitor.release_capture(bad_case)
            # A compaction that changes nothing does not move the floor either.
            self.assertEqual(monitor.compact(4), 1)
            with self.assertRaisesRegex(ValueError, 'superseded'):
                monitor.compact(3)
            self.assertEqual(monitor.evidence_page(1, 0), (None, ((0, 100, 0), (1, 100, 0))))
            self.assertEqual(monitor.evidence_page(2, 4), (None, ((4, 100, 0), (5, None, None))))


if __name__ == '__main__':
    unittest.main()

