"""Temporary-database example for rolling retention and on-duty cases."""
from pathlib import Path
from tempfile import TemporaryDirectory

from burn_alert import Monitor, Policy

POLICY = Policy(short=1, long=3, error_budget_ppm=10_000, multiplier=2)


def build(path):
    monitor = Monitor(path, POLICY)
    for tick, errors in ((0, 0), (1, 0), (2, 8)):
        monitor.record(tick, 100, errors)
    assert monitor.evaluate(3).transition == 'open'
    monitor.record(4, 100, 0)
    for tick in (6, 7):
        monitor.record(tick, 100, 0)
    monitor.record(8, 100, 8)
    for boundary in range(4, 10):
        monitor.evaluate(boundary)
    return monitor


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        path = Path(temp) / 'slo.db'
        monitor = build(path)

        # A case is a durable snapshot: tick 3 is still missing here.
        first = monitor.capture(0, 6)
        print('case %d captured [0,6)' % first)
        monitor.backfill('tick-3', iter([(3, 100, 0)]))
        second = monitor.capture(0, 6)
        print('case %d captured later; tick 3 reported' % second)

        # Reopen between pages to show no connection/cursor is needed.
        reader = Monitor(path, POLICY)
        next_start, rows = reader.evidence_page(first, 0, limit=2)
        print('case %d first page: next=%r rows=%r' % (first, next_start, rows))
        del reader
        reader = Monitor(path, POLICY)
        next_start, rows = reader.evidence_page(first, next_start, limit=2)
        print('case %d resumed page: next=%r rows=%r' % (first, next_start, rows))
        print('case %d still sees tick 3 missing; case %d sees it present'
              % (first, second))

        # Normal compaction retires raw content below boundary - long.
        floor = monitor.compact(4)
        print('compact(4): earliest new case tick = %d' % floor)
        try:
            monitor.capture(0, 6)
        except ValueError as error:
            print('capture(0,6) now rejected: %s' % error)

        # Releasing a case rejects its pages; overlapping cases keep reading.
        monitor.release_capture(first)
        print('case %d released; retry returns %r' % (first, monitor.release_capture(first)))
        try:
            monitor.evidence_page(first, 0, limit=2)
        except ValueError as error:
            print('case %d page rejected: %s' % (first, error))
        print('case %d still readable: row tick 3 = %r'
              % (second, monitor.evidence_page(second, 3, limit=1)[1][0]))
        monitor.release_capture(second)
        print('recompact reclaims released case space: floor = %d' % monitor.compact(4))
