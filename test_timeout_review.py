"""Acceptance tests for late-timeout reconciliation at the review boundary."""
import tracemalloc
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from burn_alert import Monitor, Policy

POLICY = Policy(short=1, long=2, error_budget_ppm=10_000, multiplier=2)

GROUPS = (
    ('a', 1, ((2, 2),), ((1, 1), (3, 1))),
    ('b', 1, ((2, 1),), ((3, 1),)),
    ('c', 1, ((1, 1),), ((2, 1),)),
)


def build(path, errors=(0, 0, 0, 1)):
    monitor = Monitor(path, POLICY)
    for tick, count in enumerate(errors):
        monitor.record(tick, 100, count)
    monitor.evaluate(4)
    return monitor


def reader(answers, calls):
    def read(name):
        calls.append(name)
        return answers[name]
    return read


class TimeoutReviewTests(unittest.TestCase):
    def test_budget_and_adaptive_query_sequence(self):
        with TemporaryDirectory() as temp:
            monitor = build(Path(temp) / 'slo.db')
            calls = []
            self.assertEqual(monitor.review_timeouts(4, GROUPS, budget=1, read=reader(
                {'a': 0, 'b': 0, 'c': 1}, calls)), ('unknown', 'budget', 0, ()))
            self.assertEqual(calls, [])  # no remote call when no plan fits

            calls.clear()
            self.assertEqual(monitor.review_timeouts(4, GROUPS, budget=2, read=reader(
                {'a': 0, 'b': 0, 'c': 1}, calls)),
                ('healthy', None, 2, (('a', 0), ('b', 0))))
            self.assertEqual(calls, ['a', 'b'])

            calls.clear()
            self.assertEqual(monitor.review_timeouts(4, GROUPS, budget=2, read=reader(
                {'a': 1, 'b': 0, 'c': 1}, calls)),
                ('burning', None, 2, (('a', 1), ('c', 1))))
            self.assertEqual(calls, ['a', 'c'])

    def test_pre_window_candidate_rules_out_other_variant(self):
        with TemporaryDirectory() as temp:
            # Tick 1 is outside both windows but already carries 100 errors,
            # so attributing `a`'s errors there (variant 1) is impossible.
            monitor = build(Path(temp) / 'slo.db', (0, 100, 0, 1))
            calls = []
            result = monitor.review_timeouts(
                4, GROUPS, budget=1, read=reader({'a': 0, 'b': 1, 'c': 1}, calls))
            self.assertEqual(result, ('burning', None, 1, (('b', 1),)))
            self.assertEqual(calls, ['b'])

    def test_both_windows_may_cross_but_never_together(self):
        with TemporaryDirectory() as temp:
            monitor = build(Path(temp) / 'slo.db', (0, 0, 1, 1))
            group = [('a', 1, ((2, 1),), ((3, 1),))]
            self.assertEqual(monitor.review_timeouts(4, group, budget=0),
                             ('healthy', None, 0, ()))

    def test_joint_overflow_is_infeasible(self):
        with TemporaryDirectory() as temp:
            monitor = build(Path(temp) / 'slo.db', (0, 99, 2, 1))
            groups = [('x', 2, ((1, 1),), ((3, 1),)),
                      ('y', 2, ((1, 1),), ((3, 1),))]
            # Each batch alone maps tick 1 legally, but both cannot: the
            # attributions must be considered jointly.
            self.assertEqual(monitor.review_timeouts(4, groups, budget=0),
                             ('burning', None, 0, ()))

    def test_no_feasible_selection_raises_instead_of_healthy(self):
        with TemporaryDirectory() as temp:
            monitor = Monitor(Path(temp) / 'slo.db', POLICY)
            monitor.record(0, 100, 0)
            monitor.record(1, 100, 0)
            monitor.record(2, 100, 0)
            monitor.record(3, 3, 3)  # tick 3 is saturated
            monitor.evaluate(4)
            group = [('a', 1, ((3, 1), (1, 1)), ((3, 1), (2, 1)))]
            with self.assertRaisesRegex(ValueError, 'no feasible'):
                monitor.review_timeouts(4, group, budget=0)

    def test_remote_failures_propagate_and_stop(self):
        with TemporaryDirectory() as temp:
            monitor = build(Path(temp) / 'slo.db')
            calls = []
            with self.assertRaises(OSError):
                monitor.review_timeouts(4, GROUPS, budget=2, read=self._raising(calls))
            self.assertEqual(calls, ['a'])

            def bad_value(name):
                calls.append(name)
                return True

            calls.clear()
            with self.assertRaises(ValueError):
                monitor.review_timeouts(4, GROUPS, budget=2, read=bad_value)
            self.assertEqual(calls, ['a'])

    @staticmethod
    def _raising(calls):
        def read(name):
            calls.append(name)
            raise OSError('remote store unavailable')
        return read

    def test_reason_precedence_and_read_only(self):
        with TemporaryDirectory() as temp:
            monitor = build(Path(temp) / 'slo.db')
            self.assertEqual(monitor.review_timeouts(5, GROUPS),
                             ('unknown', 'stale', 0, ()))
            before = (monitor.release_evidence(), monitor.transitions())
            self.assertEqual(monitor.review_timeouts(4, [('a', 1, ((2, 2),), ((1, 1), (3, 1)))],
                             budget=0), ('healthy', None, 0, ()))
            self.assertEqual((monitor.release_evidence(), monitor.transitions()), before)

            missing = Monitor(Path(temp) / 'missing.db', POLICY)
            for tick in (0, 1, 3):
                missing.record(tick, 100, 1)
            missing.evaluate(4)
            self.assertEqual(missing.review_timeouts(4, GROUPS),
                             ('unknown', 'missing', 0, ()))

            low = Monitor(Path(temp) / 'low.db', Policy(
                short=1, long=2, error_budget_ppm=10_000, multiplier=2,
                minimum_requests=50))
            for tick in range(4):
                low.record(tick, 10, 1)
            low.evaluate(4)
            self.assertEqual(low.review_timeouts(4, GROUPS),
                             ('unknown', 'low_traffic', 0, ()))

    def test_concurrent_advance_does_not_change_the_open_review(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'slo.db'
            monitor = build(path)
            calls = []

            def read(name):
                calls.append(name)
                if name == 'a':
                    online = Monitor(path, POLICY)
                    online.record(4, 100, 8)
                    assessment = online.evaluate(5)
                    self.assertEqual((assessment.status, assessment.transition),
                                     ('burning', 'open'))
                return 0

            result = monitor.review_timeouts(4, GROUPS, budget=2, read=read)
            self.assertEqual(result, ('healthy', None, 2, (('a', 0), ('b', 0))))
            self.assertEqual(calls, ['a', 'b'])
            self.assertEqual(monitor.transitions(), ((5, 'open'),))
            self.assertEqual(monitor.release_evidence()[0], 5)
            self.assertEqual(monitor.review_timeouts(4, GROUPS, budget=0),
                             ('unknown', 'stale', 0, ()))

    def test_sixteen_groups_stay_within_memory_and_plan(self):
        with TemporaryDirectory() as temp:
            monitor = build(Path(temp) / 'slo.db')
            groups = list(GROUPS) + [
                ('g%02d' % i, 1, ((0, 1),), ((1, 1),)) for i in range(13)]
            self.assertEqual(len(groups), 16)
            calls = []
            # Warm module-level caches so only the call itself is measured.
            monitor.review_timeouts(4, groups, budget=2, read=reader(
                {'a': 0, 'b': 0, 'c': 0}, calls))
            calls.clear()
            tracemalloc.start()
            try:
                result = monitor.review_timeouts(4, groups, budget=2, read=reader(
                    {'a': 0, 'b': 0, 'c': 0}, calls))
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            self.assertEqual(result, ('healthy', None, 2, (('a', 0), ('b', 0))))
            self.assertEqual(calls, ['a', 'b'])
            self.assertLess(peak, 8 * 1024 * 1024)

    def test_fully_ambiguous_sixteen_groups_stay_within_memory(self):
        with TemporaryDirectory() as temp:
            monitor = build(Path(temp) / 'slo.db', (0, 0, 0, 0))
            # Every group decides the verdict, so no answer can be skipped; the
            # planner must stay small even with 2**16 patterns in play.
            groups = [('g%02d' % i, 1, ((3, 1),), ((2, 1),)) for i in range(16)]
            calls = []
            tracemalloc.start()
            try:
                result = monitor.review_timeouts(
                    4, groups, budget=4, read=lambda name: calls.append(name) or 0)
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            self.assertEqual(result, ('unknown', 'budget', 0, ()))
            self.assertEqual(calls, [])
            self.assertLess(peak, 8 * 1024 * 1024)

    def test_planner_picks_cheapest_worst_case_and_breaks_ties_by_name(self):
        with TemporaryDirectory() as temp:
            monitor = build(Path(temp) / 'slo.db', (0, 0, 0, 0))
            # Every group must land on tick 3 for a burning verdict. Group `c`
            # costs 3 while `a` and `b` cost 1: the cheapest worst case starts
            # with `a` (tied with `b`, ASCII order), then `c` only if needed.
            groups = [('c', 3, ((3, 2),), ((2, 2),)),
                      ('a', 1, ((3, 2),), ((2, 2),)),
                      ('b', 1, ((3, 1),), ((2, 1),))]
            calls = []
            self.assertEqual(monitor.review_timeouts(
                4, groups, budget=4, read=reader({'a': 0, 'b': 0, 'c': 0}, calls)),
                ('burning', None, 1, (('a', 0),)))
            self.assertEqual(calls, ['a'])

            calls.clear()
            self.assertEqual(monitor.review_timeouts(
                4, groups, budget=4, read=reader({'a': 1, 'b': 0, 'c': 1}, calls)),
                ('healthy', None, 4, (('a', 1), ('c', 1))))
            self.assertEqual(calls, ['a', 'c'])

            calls.clear()  # worst path needs 4, so a 3-unit budget reads nothing
            self.assertEqual(monitor.review_timeouts(
                4, groups, budget=3, read=reader({}, calls)),
                ('unknown', 'budget', 0, ()))
            self.assertEqual(calls, [])

    def test_validation_happens_before_any_read(self):
        with TemporaryDirectory() as temp:
            monitor = build(Path(temp) / 'slo.db')
            calls = []
            bad = [
                (True, GROUPS, 0),
                (4, GROUPS, True),
                (4, GROUPS, 5),
                (4, [('a', 1, ((2, 1),), ((2, 1),))], 0),               # identical
                (4, [('a', 1, ((2, 1),), ((1, 2),))], 0),               # unequal totals
                (4, [('a', 1, ((4, 1),), ((1, 1),))], 0),               # tick >= boundary
                (4, [('a', 1, ((-1, 1),), ((1, 1),))], 0),              # tick < lower
                (4, [('a', 1, ((2, True),), ((1, 1),))], 0),            # bool error
                (4, [('a', 1, ((2, 1), (2, 1)), ((1, 2),))], 0),        # repeated tick
                (4, [('a', True, ((2, 1),), ((1, 1),))], 0),            # bool cost
                (4, [('a', 1, ((2, 1),), ((1, 1),)), ('a', 1, ((2, 1),), ((1, 1),))], 0),
                (4, [('bad name!', 1, ((2, 1),), ((1, 1),))], 0),
                (4, [('a', 1, tuple((tick, 1) for tick in range(9)), ((1, 9),))], 0),
            ]
            for arguments in bad:
                with self.assertRaises(ValueError):
                    monitor.review_timeouts(*arguments, read=reader({}, calls))
            self.assertEqual(calls, [])


if __name__ == '__main__':
    unittest.main()
